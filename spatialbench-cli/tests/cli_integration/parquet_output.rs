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

/// Building has no rows below SF 0.5. It still gets a valid file in every
/// format, also when the row groups are small.
#[test]
fn test_write_empty_building() {
    for (format, scale_factor, row_group_bytes) in [
        ("parquet", "0.01", Some("10485760")),
        ("parquet", "0.001", Some("4194304")),
        ("csv", "0.01", None),
        ("tbl", "0.01", None),
    ] {
        let output_dir = tempdir().unwrap();
        let mut command = Command::cargo_bin("spatialbench-cli").expect("Binary not found");
        command
            .args(["--tables", "building", "--scale-factor", scale_factor])
            .args(["--format", format])
            .arg("--output-dir")
            .arg(output_dir.path());
        if let Some(bytes) = row_group_bytes {
            command.args(["--parquet-row-group-bytes", bytes]);
        }
        command.assert().success();

        let path = output_dir.path().join(format!("building.{format}"));
        if format == "parquet" {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
            assert_eq!(reader.metadata().file_metadata().num_rows(), 0);
        } else {
            let header_lines = usize::from(format == "csv");
            let content = std::fs::read_to_string(&path).unwrap();
            assert_eq!(content.lines().count(), header_lines, "{format}");
        }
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

    expect_row_group_counts(
        output_dir.path(),
        vec![
            RowGroups {
                table: "customer",
                row_groups: 1,
            },
            RowGroups {
                table: "trip",
                row_groups: 4,
            },
            RowGroups {
                table: "driver",
                row_groups: 1,
            },
            RowGroups {
                table: "vehicle",
                row_groups: 1,
            },
            RowGroups {
                table: "building",
                row_groups: 1,
            },
        ],
    );
}

#[test]
#[ignore = "downloads zones from Hugging Face"]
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

    expect_row_group_counts(
        output_dir.path(),
        vec![RowGroups {
            table: "zone/zone.1",
            row_groups: 1,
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

    expect_row_group_counts(
        output_dir.path(),
        vec![
            RowGroups {
                table: "customer",
                row_groups: 1,
            },
            RowGroups {
                table: "trip",
                row_groups: 21,
            },
            RowGroups {
                table: "driver",
                row_groups: 1,
            },
            RowGroups {
                table: "vehicle",
                row_groups: 1,
            },
            RowGroups {
                table: "building",
                row_groups: 1,
            },
        ],
    );
}

#[test]
#[ignore = "downloads zones from Hugging Face"]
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

    expect_row_group_counts(
        output_dir.path(),
        vec![RowGroups {
            table: "zone/zone.1",
            row_groups: 5,
        }],
    );
}

#[derive(Debug, PartialEq)]
struct RowGroups {
    table: &'static str,
    /// number of row groups in the file
    row_groups: usize,
}

/// For each table in tables, check that the parquet file in output_dir has
/// the expected number of row groups.
///
/// The number of row groups comes from the row count and the row group size
/// option. Byte sizes aren't checked, because they change with the parquet
/// crate version even when every row is the same.
fn expect_row_group_counts(output_dir: &Path, expected_row_groups: Vec<RowGroups>) {
    let mut actual_row_groups = vec![];
    for table in &expected_row_groups {
        let output_path = output_dir.join(format!("{}.parquet", table.table));
        assert!(
            output_path.exists(),
            "Expected parquet file {:?} to exist",
            output_path
        );
        // read the metadata to get the number of row groups
        let file = File::open(&output_path).expect("Failed to open parquet file");
        let mut metadata_reader = ParquetMetaDataReader::new();
        metadata_reader.try_parse(&file).unwrap();
        let metadata = metadata_reader.finish().unwrap();
        actual_row_groups.push(RowGroups {
            table: table.table,
            row_groups: metadata.num_row_groups(),
        })
    }
    // compare the expected and actual row groups debug print actual on failure
    // for better output / easier comparison
    let expected_row_groups = format!("{expected_row_groups:#?}");
    let actual_row_groups = format!("{actual_row_groups:#?}");
    assert_eq!(actual_row_groups, expected_row_groups);
}
