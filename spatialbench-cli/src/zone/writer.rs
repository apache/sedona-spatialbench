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

use crate::parquet::{geoparquet_metadata, geoparquet_schema};
use crate::s3_writer::S3Writer;
use anyhow::Result;
use arrow::{array::RecordBatch, datatypes::SchemaRef};
use log::{debug, info};
use parquet::{
    arrow::{arrow_writer::ArrowWriterOptions, ArrowWriter},
    file::properties::WriterProperties,
};
use std::{path::PathBuf, sync::Arc, time::Instant};

use super::config::ZoneDfArgs;
use super::stats::ZoneTableStats;

pub struct ParquetWriter {
    output_path: PathBuf,
    schema: SchemaRef,
    rows_per_group: usize,
    args: ZoneDfArgs,
}

impl ParquetWriter {
    pub fn new(args: &ZoneDfArgs, stats: &ZoneTableStats, schema: SchemaRef) -> Self {
        let rows_per_group =
            stats.compute_rows_per_group(args.parquet_row_group_bytes, 128 * 1024 * 1024);

        let schema = match args.geoparquet {
            Some(geo_type) => Arc::new(geoparquet_schema(&schema, geo_type)),
            None => schema,
        };

        debug!("Using row group size: {} rows", rows_per_group);

        Self {
            output_path: args.output_filename(),
            schema,
            rows_per_group,
            args: args.clone(),
        }
    }

    /// Returns the writer options for a file that holds `batches`.
    ///
    /// A GeoParquet file lists the geometry types present in `batches`. It also
    /// leaves out the embedded Arrow schema, as the other tables' files do,
    /// because that schema declares `z_boundary` as `geoarrow.wkb` over
    /// `BinaryView`, which readers such as GDAL reject.
    fn writer_options(&self, batches: &[RecordBatch]) -> ArrowWriterOptions {
        let key_value_metadata = self
            .args
            .geoparquet
            .and_then(|geo_type| geoparquet_metadata(&self.schema, geo_type, Some(batches)))
            .map(|kv| vec![kv]);
        let props = WriterProperties::builder()
            .set_compression(self.args.parquet_compression)
            .set_max_row_group_row_count(Some(self.rows_per_group))
            .set_key_value_metadata(key_value_metadata)
            .build();
        ArrowWriterOptions::new()
            .with_properties(props)
            .with_skip_arrow_metadata(self.args.geoparquet.is_some())
    }

    pub async fn write(&self, batches: &[RecordBatch]) -> Result<()> {
        if self.args.is_s3() {
            self.write_s3(batches).await
        } else {
            self.write_local(batches)
        }
    }

    /// Write batches to a local file using a temp-file + rename pattern.
    fn write_local(&self, batches: &[RecordBatch]) -> Result<()> {
        // Create parent directory of output file (handles both zone/ subdirectory and base dir)
        let parent_dir = self
            .output_path
            .parent()
            .ok_or_else(|| anyhow::anyhow!("Invalid output path: {:?}", self.output_path))?;

        std::fs::create_dir_all(parent_dir)?;
        debug!("Created output directory: {:?}", parent_dir);

        // Check if file already exists
        if self.output_path.exists() {
            info!(
                "{} already exists, skipping generation",
                self.output_path.display()
            );
            return Ok(());
        }

        // Write to temp file first
        let temp_path = self.output_path.with_extension("inprogress");
        let t0 = Instant::now();
        let file = std::fs::File::create(&temp_path)?;
        let mut writer = ArrowWriter::try_new_with_options(
            file,
            Arc::clone(&self.schema),
            self.writer_options(batches),
        )?;

        for batch in batches {
            writer.write(batch)?;
        }

        writer.close()?;

        // Rename temp file to final output
        std::fs::rename(&temp_path, &self.output_path).map_err(|e| {
            anyhow::anyhow!(
                "Failed to rename {:?} to {:?}: {}",
                temp_path,
                self.output_path,
                e
            )
        })?;

        let duration = t0.elapsed();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        info!(
            "Zone -> {} (part {:?}/{:?}). write={:?}, total_rows={}",
            self.output_path.display(),
            self.args.part,
            self.args.parts,
            duration,
            total_rows
        );

        Ok(())
    }

    /// Write batches to S3 using [`S3Writer`].
    ///
    /// S3 writes are atomic (via multipart upload `complete()`), so no
    /// temp-file or rename is needed.
    async fn write_s3(&self, batches: &[RecordBatch]) -> Result<()> {
        let uri = self.args.output_s3_uri();
        info!("Writing zone parquet to S3: {}", uri);

        let t0 = Instant::now();
        let s3_writer = S3Writer::new(&uri)?;
        let mut writer = ArrowWriter::try_new_with_options(
            s3_writer,
            Arc::clone(&self.schema),
            self.writer_options(batches),
        )?;

        for batch in batches {
            writer.write(batch)?;
        }

        let s3_writer = writer.into_inner()?;
        let size = s3_writer.finish().await?;

        let duration = t0.elapsed();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        info!(
            "Zone -> {} (part {:?}/{:?}). write={:?}, total_rows={}, bytes={}",
            uri, self.args.part, self.args.parts, duration, total_rows, size
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::GeoType;
    use arrow::array::BinaryViewArray;
    use arrow::datatypes::{DataType, Field, Schema};
    use parquet::basic::{Compression, EdgeInterpolationAlgorithm, LogicalType};
    use parquet::file::metadata::ParquetMetaDataReader;
    use std::fs::File;

    /// Geography zones have the same file metadata as geometry zones, apart from
    /// the Parquet type, the edges and the orientation.
    #[test]
    fn test_write_geography() {
        let output_dir = tempfile::tempdir().unwrap();
        let args = ZoneDfArgs::new(
            1.0,
            output_dir.path().to_path_buf(),
            None,
            None,
            None,
            128 * 1024 * 1024,
            Compression::SNAPPY,
            Some(GeoType::Geography),
        );
        let schema = Schema::new(vec![Field::new("z_boundary", DataType::BinaryView, true)]);
        let schema = Arc::new(schema);
        // A polygon without rings
        let zones = BinaryViewArray::from_iter_values([[1, 3, 0, 0, 0, 0, 0, 0, 0]]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(zones)]).unwrap();
        ParquetWriter::new(&args, &ZoneTableStats::new(1.0, None), schema)
            .write_local(&[batch])
            .unwrap();

        let mut reader = ParquetMetaDataReader::new();
        let file = File::open(output_dir.path().join("zone.parquet")).unwrap();
        reader.try_parse(&file).unwrap();
        let metadata = reader.finish().unwrap();
        let file_metadata = metadata.file_metadata();
        assert_eq!(
            file_metadata.schema_descr().column(0).logical_type_ref(),
            Some(&LogicalType::Geography {
                crs: None,
                algorithm: Some(EdgeInterpolationAlgorithm::SPHERICAL),
            })
        );
        // The embedded Arrow schema would hold a key that GeoArrow doesn't define.
        let [geo] = &file_metadata.key_value_metadata().unwrap()[..] else {
            panic!("expected only the geo metadata");
        };
        let geo: serde_json::Value = serde_json::from_str(geo.value.as_ref().unwrap()).unwrap();
        let expected = serde_json::json!({
            "encoding": "WKB", "geometry_types": ["Polygon"],
            "edges": "spherical", "orientation": "counterclockwise"
        });
        assert_eq!(geo["columns"]["z_boundary"], expected);
    }
}
