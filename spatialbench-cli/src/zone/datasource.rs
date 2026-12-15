// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use anyhow::{Context, Result};
use arrow::array::{
    ArrayRef, AsArray, BinaryViewArray, BooleanArray, RecordBatch, StringArray, StringViewArray,
};
use arrow::compute::filter_record_batch;
use futures::{stream, StreamExt, TryStreamExt};
use log::info;
use object_store::{http::HttpBuilder, path::Path as ObjectPath};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::cache;
use super::stats::ZoneTableStats;
use super::transform::unnumbered_schema;

const OVERTURE_RELEASE_DATE: &str = "2025-08-20.1";
const HUGGINGFACE_URL: &str = "https://huggingface.co";
const COMMIT_HASH: &str = "67822daa2fbc0039681922f0d7fea4157f41d13f";
const PARQUET_PART_COUNT: usize = 4;
const PARQUET_UUID: &str = "c998b093-fa14-440c-98f0-bbdb2126ed22";

/// The columns of the source files that the zone table is built from.
const SOURCE_COLUMNS: [&str; 7] = [
    "id",
    "country",
    "region",
    "names.primary",
    "subtype",
    "geometry",
    "is_land",
];

/// Returns the zones of `scale_factor` in source order, with the columns of
/// [`unnumbered_schema`]. Reads up to `num_threads` row groups at a time.
pub async fn load_zones(scale_factor: f64, num_threads: usize) -> Result<Vec<RecordBatch>> {
    let hf_store = HttpBuilder::new().with_url(HUGGINGFACE_URL).build()?;
    let cache_dir = cache::cache_dir();
    let files = cache::cached_files(&hf_store, &parquet_paths(), &cache_dir).await?;
    info!(
        "Reading {} Parquet parts cached in {}",
        files.len(),
        cache_dir.display()
    );

    let subtypes = ZoneTableStats::new(scale_factor, Some(1)).subtypes();
    info!("Selected subtypes for SF {}: {:?}", scale_factor, subtypes);
    read_zones(&files, subtypes, num_threads).await
}

/// Paths of the source Parquet files under [`HUGGINGFACE_URL`].
fn parquet_paths() -> Vec<ObjectPath> {
    (0..PARQUET_PART_COUNT)
        .map(|i| {
            ObjectPath::from(format!(
                "datasets/apache-sedona/spatialbench/resolve/{}/omf-division-area-{}/part-{:05}-{}-c000.zstd.parquet",
                COMMIT_HASH, OVERTURE_RELEASE_DATE, i, PARQUET_UUID
            ))
        })
        .collect()
}

/// Reads the land zones of the given subtypes from `files`, up to `num_threads`
/// row groups at a time.
async fn read_zones(
    files: &[PathBuf],
    subtypes: Vec<&'static str>,
    num_threads: usize,
) -> Result<Vec<RecordBatch>> {
    let mut row_groups = Vec::new();
    for file in files {
        let metadata = ArrowReaderMetadata::load(&File::open(file)?, Default::default())?;
        for row_group in 0..metadata.metadata().num_row_groups() {
            row_groups.push((file.clone(), metadata.clone(), row_group));
        }
    }

    map_blocking(
        row_groups,
        num_threads,
        move |(file, metadata, row_group)| read_row_group(&file, metadata, row_group, &subtypes),
    )
    .await
}

/// Calls `f` on every item on blocking threads, up to `num_threads` at a time,
/// and returns the results in the order of the items.
async fn map_blocking<T, R>(
    items: Vec<T>,
    num_threads: usize,
    f: impl Fn(T) -> Result<R> + Send + Sync + 'static,
) -> Result<Vec<R>>
where
    T: Send + 'static,
    R: Send + 'static,
{
    // `buffered(0)` would wait forever.
    assert!(num_threads > 0);
    let f = Arc::new(f);
    stream::iter(items)
        .map(|item| {
            let f = Arc::clone(&f);
            async move { tokio::task::spawn_blocking(move || f(item)).await? }
        })
        .buffered(num_threads)
        .try_collect()
        .await
}

fn read_row_group(
    file: &Path,
    metadata: ArrowReaderMetadata,
    row_group: usize,
    subtypes: &[&str],
) -> Result<RecordBatch> {
    let rows = metadata.metadata().row_group(row_group).num_rows() as usize;
    let columns = ProjectionMask::columns(metadata.parquet_schema(), SOURCE_COLUMNS);
    let batch = ParquetRecordBatchReaderBuilder::new_with_metadata(File::open(file)?, metadata)
        .with_row_groups(vec![row_group])
        .with_projection(columns)
        .with_batch_size(rows)
        .build()?
        .next()
        .context("empty row group in the zone source files")??;

    let is_wanted: BooleanArray = strings(&batch, "subtype")?
        .iter()
        .zip(column(&batch, "is_land")?.as_boolean())
        .map(|(subtype, is_land)| {
            Some(is_land == Some(true) && subtype.is_some_and(|s| subtypes.contains(&s)))
        })
        .collect();
    let batch = filter_record_batch(&batch, &is_wanted)?;

    // The projection keeps only the `primary` field of `names`.
    let name = column(&batch, "names")?.as_struct().column(0).as_string();
    let boundary = column(&batch, "geometry")?.as_binary::<i32>();
    let text = |name| -> Result<ArrayRef> {
        Ok(Arc::new(StringViewArray::from_iter_values(without_nulls(
            strings(&batch, name)?,
        ))))
    };
    Ok(RecordBatch::try_new(
        unnumbered_schema(),
        vec![
            text("id")?,
            text("country")?,
            text("region")?,
            Arc::new(StringArray::from_iter_values(without_nulls(name))),
            text("subtype")?,
            Arc::new(BinaryViewArray::from(boundary)),
        ],
    )?)
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    batch
        .column_by_name(name)
        .with_context(|| format!("no column {name} in the zone source files"))
}

fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    Ok(column(batch, name)?.as_string())
}

/// Returns the strings with nulls replaced by empty strings.
fn without_nulls(strings: &StringArray) -> impl Iterator<Item = &str> {
    strings.iter().map(|s| s.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zone::transform::number_zones;
    use arrow::array::{BinaryArray, StructArray};
    use arrow::datatypes::{DataType, Field};
    use arrow::util::pretty::pretty_format_batches;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    /// Each item stands for a row group. Reading one takes a whole decoded row
    /// group of memory, so no more than `num_threads` may be read at once.
    #[tokio::test]
    async fn reads_num_threads_row_groups_at_once() {
        for num_threads in [1, 3] {
            let running = AtomicUsize::new(0);
            let most_running = Arc::new(AtomicUsize::new(0));
            let most = Arc::clone(&most_running);
            let read = move |row_group: usize| {
                let now_running = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now_running, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(10));
                running.fetch_sub(1, Ordering::SeqCst);
                Ok(row_group)
            };

            let row_groups: Vec<_> = (0..12).collect();
            let results = map_blocking(row_groups.clone(), num_threads, read).await;

            assert_eq!(results.unwrap(), row_groups);
            assert_eq!(most_running.load(Ordering::SeqCst), num_threads);
        }
    }

    /// Only land zones of the requested subtypes are kept, missing text becomes
    /// empty, and the rows of every file and row group are read.
    #[tokio::test]
    async fn reads_the_land_zones_of_the_subtypes() {
        let text =
            |values: [Option<&str>; 6]| -> ArrayRef { Arc::new(StringArray::from_iter(values)) };
        // `other` comes first, so the test fails if it is read as the name.
        let name = |field| Arc::new(Field::new(field, DataType::Utf8, true));
        let names = StructArray::from(vec![
            (name("other"), text([Some("x"); 6])),
            (
                name("primary"),
                text([Some("A"), None, Some("C"), Some("D"), Some("E"), Some("F")]),
            ),
        ]);
        let county = Some("county");
        let batch = |ids: [&str; 6]| {
            let boundaries = ids.map(|id| Some(id.as_bytes()));
            let is_land = [
                Some(true),
                Some(true),
                Some(true),
                Some(false),
                None,
                Some(true),
            ];
            RecordBatch::try_from_iter_with_nullable([
                ("id", text(ids.map(Some)), true),
                (
                    "geometry",
                    Arc::new(BinaryArray::from_iter(boundaries)) as _,
                    true,
                ),
                (
                    "country",
                    text([Some("US"), None, None, None, None, None]),
                    true,
                ),
                (
                    "subtype",
                    text([county, county, Some("country"), county, county, None]),
                    true,
                ),
                ("names", Arc::new(names.clone()) as _, true),
                (
                    "is_land",
                    Arc::new(BooleanArray::from_iter(is_land)) as _,
                    true,
                ),
                (
                    "region",
                    text([Some("US-WA"), None, None, None, None, None]),
                    true,
                ),
            ])
            .unwrap()
        };

        let dir = tempfile::tempdir().unwrap();
        let files = [
            ("0.parquet", batch(["b1", "a2", "b3", "b4", "b5", "b6"])),
            ("1.parquet", batch(["a1", "b2", "a3", "a4", "a5", "a6"])),
        ]
        .map(|(file, batch)| {
            let path = dir.path().join(file);
            let one_row_groups = WriterProperties::builder()
                .set_max_row_group_row_count(Some(1))
                .build();
            let out = File::create(&path).unwrap();
            let mut writer =
                ArrowWriter::try_new(out, batch.schema(), Some(one_row_groups)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            path
        });

        let zones = read_zones(&files, vec!["county", "microhood"], 2)
            .await
            .unwrap();
        let table = pretty_format_batches(&number_zones(&zones).unwrap()).unwrap();
        let expected = "\
+-----------+----------+-----------+----------+--------+-----------+------------+
| z_zonekey | z_gersid | z_country | z_region | z_name | z_subtype | z_boundary |
+-----------+----------+-----------+----------+--------+-----------+------------+
| 1         | a1       | US        | US-WA    | A      | county    | 6131       |
| 2         | a2       |           |          |        | county    | 6132       |
| 3         | b1       | US        | US-WA    | A      | county    | 6231       |
| 4         | b2       |           |          |        | county    | 6232       |
+-----------+----------+-----------+----------+--------+-----------+------------+";
        assert_eq!(table.to_string(), expected);
    }
}
