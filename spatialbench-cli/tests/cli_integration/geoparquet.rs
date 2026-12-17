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

//! Checks GeoParquet output from `--geoparquet`.

use arrow::array::{ArrayRef, AsArray};
use assert_cmd::Command;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{EdgeInterpolationAlgorithm, LogicalType};
use parquet::file::metadata::ParquetMetaDataReader;
use serde_json::{json, Value};
use std::fs::File;
use std::path::Path;
use tempfile::tempdir;

/// `--geoparquet` writes GeoParquet 2.0: the geometry columns use the Parquet
/// GEOMETRY logical type with geospatial statistics, the file carries `geo`
/// metadata without `bbox` or `crs`, and tables without geometry are unchanged.
#[test]
fn test_write_geoparquet() {
    check_geoparquet("--geoparquet", LogicalType::Geometry { crs: None });
}

/// `--geoparquet=geography` writes the same values with the Parquet GEOGRAPHY
/// logical type, and the `geo` metadata gives their edges and orientation.
#[test]
fn test_write_geoparquet_geography() {
    let logical_type = LogicalType::Geography {
        crs: None,
        algorithm: Some(EdgeInterpolationAlgorithm::SPHERICAL),
    };
    check_geoparquet("--geoparquet=geography", logical_type);
}

fn check_geoparquet(flag: &str, expected_type: LogicalType) {
    let output_dir = tempdir().unwrap();
    let is_geography = matches!(expected_type, LogicalType::Geography { .. });

    // (table, scale factor, [(geometry column, WKB geometry type code)],
    // expected `geo` metadata of GEOMETRY columns). Building has no rows below
    // SF 0.5.
    let expected = [
        (
            "trip",
            "0.01",
            vec![("t_pickuploc", 1), ("t_dropoffloc", 1)],
            Some(json!({
                "version": "2.0.0",
                "primary_column": "t_pickuploc",
                "columns": {
                    "t_pickuploc": { "encoding": "WKB", "geometry_types": ["Point"] },
                    "t_dropoffloc": { "encoding": "WKB", "geometry_types": ["Point"] },
                },
            })),
        ),
        (
            "building",
            "1",
            vec![("b_boundary", 3)],
            Some(json!({
                "version": "2.0.0",
                "primary_column": "b_boundary",
                "columns": {
                    "b_boundary": { "encoding": "WKB", "geometry_types": ["Polygon"] },
                },
            })),
        ),
        ("customer", "0.01", vec![], None),
    ];
    for (table, scale_factor, geometry_columns, mut expected_geo) in expected {
        if let (true, Some(geo)) = (is_geography, &mut expected_geo) {
            for column in geo["columns"].as_object_mut().unwrap().values_mut() {
                column["edges"] = json!("spherical");
                column["orientation"] = json!("counterclockwise");
            }
        }
        let [plain_dir, geo_dir] = ["plain", "geo"].map(|name| output_dir.path().join(name));
        for (dir, flag) in [(&plain_dir, None), (&geo_dir, Some(flag))] {
            Command::cargo_bin("spatialbench-cli")
                .expect("Binary not found")
                // The flag's value is optional, and must not take the next argument.
                .args(flag)
                .args(["--tables", table])
                .args(["--scale-factor", scale_factor])
                .arg("--output-dir")
                .arg(dir)
                .assert()
                .success();
        }

        let [plain_file, geo_file] =
            [plain_dir, geo_dir].map(|dir| dir.join(format!("{table}.parquet")));
        assert!(
            read_columns(&geo_file) == read_columns(&plain_file),
            "{flag} changed the {table} rows"
        );
        let file = File::open(geo_file).expect("Failed to open parquet file");
        let mut metadata_reader = ParquetMetaDataReader::new();
        metadata_reader.try_parse(&file).unwrap();
        let metadata = metadata_reader.finish().unwrap();
        assert!(metadata.file_metadata().num_rows() > 0, "{table} is empty");

        let geo = metadata
            .file_metadata()
            .key_value_metadata()
            .and_then(|kvs| kvs.iter().find(|kv| kv.key == "geo"))
            .map(|kv| serde_json::from_str::<Value>(kv.value.as_deref().unwrap()).unwrap());
        assert_eq!(geo, expected_geo, "{table} geo metadata");

        let columns = metadata.file_metadata().schema_descr().columns();
        for (idx, column) in columns.iter().enumerate() {
            let logical_type = column.logical_type_ref();
            let Some((_, geometry_type)) = geometry_columns
                .iter()
                .find(|(name, _)| *name == column.name())
            else {
                assert!(
                    !matches!(
                        logical_type,
                        Some(LogicalType::Geometry { .. } | LogicalType::Geography { .. })
                    ),
                    "{table}.{} should not be GEOMETRY or GEOGRAPHY",
                    column.name()
                );
                continue;
            };
            assert_eq!(
                logical_type,
                Some(&expected_type),
                "{table}.{}",
                column.name()
            );
            if is_geography {
                continue;
            }
            for row_group in metadata.row_groups() {
                let stats = row_group
                    .column(idx)
                    .geo_statistics()
                    .expect("missing geospatial statistics");
                assert_eq!(stats.geospatial_types(), Some(&vec![*geometry_type]));
                assert!(stats.bounding_box().is_some());
            }
        }
    }
}

/// Returns the columns of each batch of a Parquet file.
fn read_columns(path: &Path) -> Vec<Vec<ArrayRef>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    let batches = reader.build().unwrap();
    batches
        .map(|batch| batch.unwrap().columns().to_vec())
        .collect()
}

/// A GeoParquet zone file lists only the geometry types its rows hold, and it
/// leaves out the embedded Arrow schema, which declares `z_boundary` as
/// `geoarrow.wkb` over `BinaryView` storage that readers such as GDAL reject.
#[test]
#[ignore = "downloads zones from Hugging Face"]
fn test_write_geoparquet_zone_part() {
    let output_dir = tempdir().unwrap();
    // At SF 1, each of the 156,095 parts holds one zone.
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--tables", "zone", "--scale-factor", "1"])
        .args(["--parts", "156095", "--part", "1"])
        .arg("--output-dir")
        .arg(output_dir.path())
        .arg("--geoparquet")
        .assert()
        .success();

    let path = output_dir.path().join("zone").join("zone.1.parquet");
    let mut metadata_reader = ParquetMetaDataReader::new();
    metadata_reader
        .try_parse(&File::open(&path).unwrap())
        .unwrap();
    let metadata = metadata_reader.finish().unwrap();
    let key_value_metadata = metadata.file_metadata().key_value_metadata().unwrap();
    assert!(
        key_value_metadata.iter().all(|kv| kv.key != "ARROW:schema"),
        "zone file embeds the Arrow schema"
    );
    let geo = key_value_metadata
        .iter()
        .find(|kv| kv.key == "geo")
        .unwrap();
    let geo: Value = serde_json::from_str(geo.value.as_deref().unwrap()).unwrap();

    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let mut types = vec![];
    for batch in reader {
        let batch = batch.unwrap();
        let boundaries = batch
            .column_by_name("z_boundary")
            .unwrap()
            .as_binary::<i32>();
        for wkb in boundaries.iter().flatten() {
            let code = wkb[1..5].try_into().unwrap();
            let code = match wkb[0] {
                0 => u32::from_be_bytes(code),
                _ => u32::from_le_bytes(code),
            };
            let geometry_type = match code {
                3 => "Polygon",
                6 => "MultiPolygon",
                code => panic!("unexpected WKB geometry type {code}"),
            };
            if !types.contains(&geometry_type) {
                types.push(geometry_type);
            }
        }
    }
    assert_eq!(types.len(), 1, "zone part should hold one geometry type");
    assert_eq!(geo["columns"]["z_boundary"]["geometry_types"], json!(types));
}
