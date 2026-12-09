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

//! Checks the contents and row groups of Parquet output.
//!
//! The zone tests download zone data from Hugging Face.

use assert_cmd::Command;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::file::metadata::ParquetMetaDataReader;
use spatialbench::generators::TripGenerator;
use spatialbench_arrow::{RecordBatchIterator, TripArrow};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use tempfile::tempdir;

#[test]
fn test_write_parquet_trips() {
    // Run the CLI command to generate parquet data
    let output_dir = tempdir().unwrap();
    let output_path = output_dir.path().join("trip.parquet");
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--tables", "trip"])
        .args(["--scale-factor", "0.1"])
        .arg("--output-dir")
        .arg(output_dir.path())
        .assert()
        .success();

    let batch_size = 4000;

    // Create the reference Arrow data using TripArrow
    let generator = TripGenerator::new(0.1, 1, 1);
    let mut arrow_generator = TripArrow::new(generator).with_batch_size(batch_size);

    // Read the generated parquet file
    let file = File::open(&output_path).expect("Failed to open parquet file");
    let options = ArrowReaderOptions::new().with_schema(Arc::clone(arrow_generator.schema()));

    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options)
        .expect("Failed to create ParquetRecordBatchReaderBuilder")
        .with_batch_size(batch_size)
        .build()
        .expect("Failed to build ParquetRecordBatchReader");

    // Compare the record batches
    for batch in reader {
        let parquet_batch = batch.expect("Failed to read record batch from parquet");
        let arrow_batch = arrow_generator
            .next()
            .expect("Failed to generate record batch from TripArrow");
        assert_eq!(
            parquet_batch, arrow_batch,
            "Mismatch between parquet and arrow record batches"
        );
    }
}

#[test]
fn test_write_parquet_row_group_size_default() {
    // Run the CLI command to generate parquet data with default settings
    let output_dir = tempdir().unwrap();
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--scale-factor", "1"])
        .args(["--tables", "trip,driver,vehicle,customer,building"])
        .arg("--output-dir")
        .arg(output_dir.path())
        .assert()
        .success();

    expect_row_group_sizes(
        output_dir.path(),
        vec![
            RowGroups {
                table: "customer",
                row_group_bytes: vec![2599669],
            },
            RowGroups {
                table: "trip",
                row_group_bytes: vec![123493205, 123460055, 123449607, 123465483],
            },
            RowGroups {
                table: "driver",
                row_group_bytes: vec![41361],
            },
            RowGroups {
                table: "vehicle",
                row_group_bytes: vec![5214],
            },
            RowGroups {
                table: "building",
                row_group_bytes: vec![2492359],
            },
        ],
    );
}

#[test]
fn test_zone_write_parquet_row_group_size_default() {
    // Run the CLI command to generate parquet data with default settings
    let output_dir = tempdir().unwrap();
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--format", "parquet"])
        .args(["--scale-factor", "1"])
        .args(["--tables", "zone"])
        .arg("--output-dir")
        .arg(output_dir.path())
        .args(["--parts", "10"])
        .args(["--part", "1"])
        .assert()
        .success();

    expect_row_group_sizes(
        output_dir.path(),
        vec![RowGroups {
            table: "zone/zone.1",
            row_group_bytes: vec![86288517],
        }],
    );
}

#[test]
fn test_write_parquet_row_group_size_20mb() {
    // Run the CLI command to generate parquet data with larger row group size
    let output_dir = tempdir().unwrap();
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--scale-factor", "1"])
        .args(["--tables", "trip,driver,vehicle,customer,building"])
        .arg("--output-dir")
        .arg(output_dir.path())
        .arg("--parquet-row-group-bytes")
        .arg("20000000") // 20 MB
        .assert()
        .success();

    expect_row_group_sizes(
        output_dir.path(),
        vec![
            RowGroups {
                table: "customer",
                row_group_bytes: vec![2599669],
            },
            RowGroups {
                table: "trip",
                row_group_bytes: vec![
                    24356144, 24356407, 24345650, 24343404, 24348327, 24330535, 24353663, 24337733,
                    24340689, 24356034, 24332349, 24340694, 24343446, 24356122, 24356250, 24340986,
                    24345859, 24333134, 24343026, 24356402, 24346155,
                ],
            },
            RowGroups {
                table: "driver",
                row_group_bytes: vec![41361],
            },
            RowGroups {
                table: "vehicle",
                row_group_bytes: vec![5214],
            },
            RowGroups {
                table: "building",
                row_group_bytes: vec![2492359],
            },
        ],
    );
}

#[test]
fn test_zone_write_parquet_row_group_size_20mb() {
    // Run the CLI command to generate parquet data with larger row group size
    let output_dir = tempdir().unwrap();
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--format", "parquet"])
        .args(["--scale-factor", "1"])
        .args(["--tables", "zone"])
        .arg("--output-dir")
        .arg(output_dir.path())
        .arg("--parquet-row-group-bytes")
        .arg("20000000") // 20 MB
        .args(["--parts", "10"])
        .args(["--part", "1"])
        .assert()
        .success();

    expect_row_group_sizes(
        output_dir.path(),
        vec![RowGroups {
            table: "zone/zone.1",
            row_group_bytes: vec![15428592, 17250042, 19338201, 17046885, 17251978],
        }],
    );
}

#[derive(Debug, PartialEq)]
struct RowGroups {
    table: &'static str,
    /// total bytes in each row group
    row_group_bytes: Vec<i64>,
}

/// For each table in tables, check that the parquet file in output_dir has
/// a file with the expected row group sizes.
fn expect_row_group_sizes(output_dir: &Path, expected_row_groups: Vec<RowGroups>) {
    let mut actual_row_groups = vec![];
    for table in &expected_row_groups {
        let output_path = output_dir.join(format!("{}.parquet", table.table));
        assert!(
            output_path.exists(),
            "Expected parquet file {:?} to exist",
            output_path
        );
        // read the metadata to get the row group size
        let file = File::open(&output_path).expect("Failed to open parquet file");
        let mut metadata_reader = ParquetMetaDataReader::new();
        metadata_reader.try_parse(&file).unwrap();
        let metadata = metadata_reader.finish().unwrap();
        let row_groups = metadata.row_groups();
        let actual_row_group_bytes: Vec<_> =
            row_groups.iter().map(|rg| rg.total_byte_size()).collect();
        actual_row_groups.push(RowGroups {
            table: table.table,
            row_group_bytes: actual_row_group_bytes,
        })
    }
    // compare the expected and actual row groups debug print actual on failure
    // for better output / easier comparison
    let expected_row_groups = format!("{expected_row_groups:#?}");
    let actual_row_groups = format!("{actual_row_groups:#?}");
    assert_eq!(actual_row_groups, expected_row_groups);
}
