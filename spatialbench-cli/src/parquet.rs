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

//! Parquet output format

use crate::statistics::WriteStatistics;
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use clap::ValueEnum;
use futures::StreamExt;
use log::debug;
use parquet::arrow::arrow_writer::{compute_leaves, ArrowColumnChunk, ArrowRowGroupWriterFactory};
use parquet::arrow::ArrowSchemaConverter;
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use serde_json::json;
use spatialbench_arrow::RecordBatchIterator;
use std::collections::BTreeSet;
use std::io;
use std::io::Write;
use std::sync::Arc;
use tokio::sync::mpsc::{Receiver, Sender};

/// The Parquet type of the geometry columns in GeoParquet output
#[derive(Debug, Copy, Clone, PartialEq, Eq, ValueEnum)]
pub enum GeoType {
    /// `GEOMETRY`, with edges that are straight lines in longitude and latitude
    Geometry,
    /// `GEOGRAPHY`, with edges that are great circles on a sphere
    Geography,
}

/// Columns that hold WKB geometries in longitude/latitude, across all tables,
/// with their GeoParquet `geometry_types`. Zone geometries are Overture
/// division areas, which are always polygons or multipolygons, but each zone
/// file lists only the types it holds.
const GEOMETRY_COLUMNS: [(&str, &[&str]); 4] = [
    ("t_pickuploc", &["Point"]),
    ("t_dropoffloc", &["Point"]),
    ("b_boundary", &["Polygon"]),
    ("z_boundary", &["Polygon", "MultiPolygon"]),
];

/// Returns the geometry types of column `name`, or `None` if it is not a
/// geometry column.
fn geometry_types(name: &str) -> Option<&'static [&'static str]> {
    GEOMETRY_COLUMNS
        .iter()
        .find(|(column, _)| *column == name)
        .map(|(_, types)| *types)
}

/// GeoParquet names of the two-dimensional WKB geometry types, in WKB type
/// code order (Point is 1).
const WKB_GEOMETRY_TYPES: [&str; 7] = [
    "Point",
    "LineString",
    "Polygon",
    "MultiPoint",
    "MultiLineString",
    "MultiPolygon",
    "GeometryCollection",
];

/// Returns the GeoParquet names of the geometry types in WKB column `name` of
/// `batches`, in WKB type code order.
///
/// Returns an empty list, which GeoParquet reads as unknown types, if a value
/// is not two-dimensional WKB.
fn wkb_geometry_types(batches: &[RecordBatch], name: &str) -> Vec<&'static str> {
    let mut codes = BTreeSet::new();
    for column in batches
        .iter()
        .filter_map(|batch| batch.column_by_name(name))
    {
        let values: Box<dyn Iterator<Item = Option<&[u8]>>> = match column.data_type() {
            DataType::Binary => Box::new(column.as_binary::<i32>().iter()),
            DataType::BinaryView => Box::new(column.as_binary_view().iter()),
            _ => return vec![],
        };
        for wkb in values.flatten() {
            let code = match wkb {
                [0, a, b, c, d, ..] => u32::from_be_bytes([*a, *b, *c, *d]),
                [1, a, b, c, d, ..] => u32::from_le_bytes([*a, *b, *c, *d]),
                _ => return vec![],
            };
            if !(1..=7).contains(&code) {
                return vec![];
            }
            codes.insert(code);
        }
    }
    codes
        .into_iter()
        .map(|code| WKB_GEOMETRY_TYPES[code as usize - 1])
        .collect()
}

/// Returns `schema` with the `geoarrow.wkb` extension type on its geometry
/// columns.
///
/// The Parquet writer stores such columns with the Parquet logical type
/// `geo_type`, and writes geospatial statistics (bounding box and geometry
/// types) for `GEOMETRY` columns.
pub fn geoparquet_schema(schema: &Schema, geo_type: GeoType) -> Schema {
    // GeoArrow calls this key `edges`, but parquet 58 writes GEOMETRY for that
    // key and GEOGRAPHY only for `algorithm`. parquet 59 fixes this. Readers
    // never see the key, because GeoParquet files don't embed the Arrow schema.
    let extension_metadata = match geo_type {
        GeoType::Geometry => "{}",
        GeoType::Geography => r#"{"algorithm":"spherical"}"#,
    };
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| {
            if geometry_types(field.name()).is_none() {
                return Arc::clone(field);
            }
            let mut metadata = field.metadata().clone();
            metadata.insert("ARROW:extension:name".into(), "geoarrow.wkb".into());
            // The CRS is left out on purpose: an omitted Parquet CRS means
            // OGC:CRS84 (lon/lat). parquet 58 writes `{"crs":"OGC:CRS84"}` as
            // the quoted string `"OGC:CRS84"`, and parquet 59 reads `{}` as
            // `srid:0`, so check `test_write_geoparquet` on a parquet upgrade.
            metadata.insert("ARROW:extension:metadata".into(), extension_metadata.into());
            Arc::new(field.as_ref().clone().with_metadata(metadata))
        })
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// Returns the GeoParquet 2.0 `geo` file metadata for the geometry columns of
/// `schema`, or `None` if it has no geometry columns.
///
/// When `batches` holds every row of the file, each column lists the geometry
/// types present in those rows. Otherwise it lists the types in
/// [`GEOMETRY_COLUMNS`].
///
/// `bbox` is left out because the row-group geospatial statistics already
/// carry it, and `crs` is left out because the default (OGC:CRS84) applies.
pub fn geoparquet_metadata(
    schema: &Schema,
    geo_type: GeoType,
    batches: Option<&[RecordBatch]>,
) -> Option<KeyValue> {
    let geometry_fields: Vec<_> = schema
        .fields()
        .iter()
        .filter_map(|field| Some((field.name(), geometry_types(field.name())?)))
        .collect();
    let (primary_column, _) = geometry_fields.first()?;
    let columns: serde_json::Map<_, _> = geometry_fields
        .iter()
        .map(|(name, types)| {
            let types = match batches {
                Some(batches) => wkb_geometry_types(batches, name),
                None => types.to_vec(),
            };
            let mut column = json!({ "encoding": "WKB", "geometry_types": types });
            if geo_type == GeoType::Geography {
                column["edges"] = "spherical".into();
                // GeoParquet recommends this for spherical edges, where a ring
                // alone doesn't tell which side is inside. Overture's zones
                // have it, and buildings are generated with it.
                column["orientation"] = "counterclockwise".into();
            }
            (name.to_string(), column)
        })
        .collect();
    let metadata = json!({
        "version": "2.0.0",
        "primary_column": primary_column,
        "columns": columns,
    });
    Some(KeyValue::new("geo".into(), metadata.to_string()))
}

/// Finalize a writer after all Parquet data has been written.
///
/// This is called from the async context (outside `spawn_blocking`) so
/// that implementations like [`S3Writer`](crate::s3_writer::S3Writer) can
/// `.await` their upload without competing with the tokio runtime for
/// threads — avoiding deadlocks under concurrent plans.
///
/// For local files and stdout the implementation is trivially synchronous.
pub trait AsyncFinalize: Write + Send + 'static {
    /// Finalize the writer and return the total bytes written.
    fn finalize(self) -> impl std::future::Future<Output = Result<usize, io::Error>> + Send;
}

/// Converts a set of RecordBatchIterators into a Parquet file
///
/// Uses num_threads to generate the data in parallel
///
/// Note the input is an iterator of [`RecordBatchIterator`]; The batches
/// produced by each iterator is encoded as its own row group.
///
/// When `geoparquet` is set, the file is GeoParquet 2.0: geometry columns use
/// that Parquet logical type (see [`geoparquet_schema`]) and the file carries
/// `geo` metadata (see [`geoparquet_metadata`]).
pub async fn generate_parquet<W: AsyncFinalize, I>(
    writer: W,
    iter_iter: I,
    num_threads: usize,
    parquet_compression: Compression,
    geoparquet: Option<GeoType>,
) -> Result<(), io::Error>
where
    I: Iterator<Item: RecordBatchIterator> + 'static,
{
    debug!(
        "Generating Parquet with {num_threads} threads, using {parquet_compression} compression"
    );
    // Based on example in https://docs.rs/parquet/latest/parquet/arrow/arrow_writer/struct.ArrowColumnWriter.html
    let mut iter_iter = iter_iter.peekable();

    // get schema from the first iterator
    let Some(first_iter) = iter_iter.peek() else {
        return Ok(()); // no data shrug
    };
    let mut schema = Arc::clone(first_iter.schema());
    let mut key_value_metadata = None;
    if let Some(geo_type) = geoparquet {
        key_value_metadata = geoparquet_metadata(&schema, geo_type, None).map(|kv| vec![kv]);
        schema = Arc::new(geoparquet_schema(&schema, geo_type));
    }

    // Compute the parquet schema
    let writer_properties = WriterProperties::builder()
        .set_compression(parquet_compression)
        .set_key_value_metadata(key_value_metadata)
        .build();
    let writer_properties = Arc::new(writer_properties);
    let parquet_schema = Arc::new(
        ArrowSchemaConverter::new()
            .with_coerce_types(writer_properties.coerce_types())
            .convert(&schema)
            .unwrap(),
    );

    let root_schema = parquet_schema.root_schema_ptr();
    let writer = SerializedFileWriter::new(writer, root_schema, Arc::clone(&writer_properties))
        .map_err(io::Error::from)?;
    let row_group_factory = Arc::new(ArrowRowGroupWriterFactory::new(
        &writer,
        Arc::clone(&schema),
    ));

    // create a stream that computes the data for each row group
    let mut row_group_stream = futures::stream::iter(iter_iter)
        .enumerate()
        .map(async |(row_group_index, iter)| {
            let row_group_factory = Arc::clone(&row_group_factory);
            let schema = Arc::clone(&schema);
            // run on a separate thread
            tokio::task::spawn(async move {
                encode_row_group(row_group_factory, schema, row_group_index, iter)
            })
            .await
            .expect("Inner task panicked")
        })
        .buffered(num_threads); // generate row groups in parallel

    let mut statistics = WriteStatistics::new("row groups");

    // A blocking task that writes the row groups to the file
    // done in a blocking task to avoid having a thread waiting on IO
    // Now, read each completed row group and write it to the file
    let (tx, mut rx): (
        Sender<Vec<ArrowColumnChunk>>,
        Receiver<Vec<ArrowColumnChunk>>,
    ) = tokio::sync::mpsc::channel(num_threads);
    let writer_task = tokio::task::spawn_blocking(move || {
        let mut writer = writer;

        while let Some(chunks) = rx.blocking_recv() {
            // Start row group
            let mut row_group_writer = writer.next_row_group().map_err(io::Error::from)?;

            // Slap the chunks into the row group
            for chunk in chunks {
                chunk
                    .append_to_row_group(&mut row_group_writer)
                    .map_err(io::Error::from)?;
            }
            row_group_writer.close().map_err(io::Error::from)?;
            statistics.increment_chunks(1);
        }
        let inner = writer.into_inner().map_err(io::Error::from)?;
        Ok((inner, statistics)) as Result<(W, WriteStatistics), io::Error>
    });

    // now, drive the input stream and send results to the writer task
    while let Some(chunks) = row_group_stream.next().await {
        // send the chunks to the writer task
        if let Err(e) = tx.send(chunks).await {
            debug!("Error sending chunks to writer: {e}");
            break; // stop early
        }
    }
    // signal the writer task that we are done
    drop(tx);

    // Wait for the blocking writer task to return the underlying writer
    let (inner, mut statistics) = writer_task.await??;

    // Finalize in the async context so S3 uploads can .await without
    // competing for tokio runtime threads (prevents deadlock under
    // concurrent plans).
    let size = inner.finalize().await?;
    statistics.increment_bytes(size);

    Ok(())
}

/// Creates the data for a particular row group
///
/// Note at the moment it does not use multiple tasks/threads but it could
/// potentially encode multiple columns with different threads .
///
/// Returns an array of [`ArrowColumnChunk`]
/// `schema` must be the same schema the `row_group_factory` was built from, as
/// the leaf writers it creates are laid out according to that schema.
fn encode_row_group<I>(
    row_group_factory: Arc<ArrowRowGroupWriterFactory>,
    schema: SchemaRef,
    row_group_index: usize,
    iter: I,
) -> Vec<ArrowColumnChunk>
where
    I: RecordBatchIterator,
{
    // Create writers for each of the leaf columns
    let mut col_writers = row_group_factory
        .create_column_writers(row_group_index)
        .unwrap();

    // generate the data and send it to the tasks (via the sender channels)
    for batch in iter {
        let columns = batch.columns().iter();
        let col_writers = col_writers.iter_mut();
        let fields = schema.fields().iter();

        for ((col_writer, field), arr) in col_writers.zip(fields).zip(columns) {
            for leaves in compute_leaves(field.as_ref(), arr).unwrap() {
                col_writer.write(&leaves).unwrap();
            }
        }
    }
    // finish the writers and create the column chunks
    col_writers
        .into_iter()
        .map(|col_writer| col_writer.close().unwrap())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::BinaryViewArray;
    use arrow::datatypes::Field;

    fn batch(wkbs: &[&[u8]]) -> RecordBatch {
        let schema = Schema::new(vec![Field::new("z_boundary", DataType::BinaryView, true)]);
        let column = BinaryViewArray::from_iter_values(wkbs.iter().copied());
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(column)]).unwrap()
    }

    #[test]
    fn test_wkb_geometry_types() {
        // Little-endian MultiPolygon and Polygon, then a big-endian Point.
        let batches = [
            batch(&[&[1, 6, 0, 0, 0], &[1, 3, 0, 0, 0]]),
            batch(&[&[0, 0, 0, 0, 1]]),
        ];
        assert_eq!(
            wkb_geometry_types(&batches, "z_boundary"),
            ["Point", "Polygon", "MultiPolygon"]
        );

        // A Point Z (ISO code 1001) is not two-dimensional, so the types are unknown.
        let batches = [batch(&[&[1, 3, 0, 0, 0], &[1, 0xE9, 0x03, 0, 0]])];
        assert!(wkb_geometry_types(&batches, "z_boundary").is_empty());
    }
}
