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

//! Checks that the CLI skips output files that already exist.
//!
//! The zone test downloads zone data from Hugging Face.

use assert_cmd::Command;
use std::fs;
use tempfile::tempdir;

/// Test that when creating output, if the file already exists it is not overwritten
#[test]
fn test_spatialbench_cli_tbl_no_overwrite() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");
    let expected_file = temp_dir.path().join("trip.tbl");

    let run_command = || {
        Command::cargo_bin("spatialbench-cli")
            .expect("Binary not found")
            .args(["--scale-factor", "0.001"])
            .args(["--format", "tbl"])
            .args(["--tables", "trip"])
            .arg("--output-dir")
            .arg(temp_dir.path())
            .assert()
            .success()
    };

    run_command();
    let original_metadata =
        fs::metadata(&expected_file).expect("Failed to get metadata of generated file");
    assert_eq!(original_metadata.len(), 826317);

    // Run the spatialbench-cli command again with the same parameters and expect the
    // file to not be overwritten
    run_command();
    let new_metadata =
        fs::metadata(&expected_file).expect("Failed to get metadata of generated file");
    assert_eq!(original_metadata.len(), new_metadata.len());
    assert_eq!(
        original_metadata
            .modified()
            .expect("Failed to get modified time"),
        new_metadata
            .modified()
            .expect("Failed to get modified time")
    );
}

#[test]
fn test_zone_parquet_no_overwrite() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");
    let expected_file = temp_dir.path().join("zone/zone.1.parquet");

    let run_command = || {
        Command::cargo_bin("spatialbench-cli")
            .expect("Binary not found")
            .args(["--scale-factor", "1"])
            .args(["--tables", "zone"])
            .args(["--parts", "100"])
            .args(["--part", "1"])
            .arg("--output-dir")
            .arg(temp_dir.path())
            .assert()
            .success()
    };

    run_command();
    let original_metadata =
        fs::metadata(&expected_file).expect("Failed to get metadata of generated file");
    assert_eq!(original_metadata.len(), 25400203);

    // Run the spatialbench-cli command again with the same parameters and expect the
    // file to not be overwritten
    run_command();

    let new_metadata =
        fs::metadata(&expected_file).expect("Failed to get metadata of generated file");
    assert_eq!(original_metadata.len(), new_metadata.len());
    assert_eq!(
        original_metadata
            .modified()
            .expect("Failed to get modified time"),
        new_metadata
            .modified()
            .expect("Failed to get modified time")
    );
}

/// Test that when creating Parquet output, an existing file is not overwritten
#[test]
fn test_spatialbench_cli_parquet_no_overwrite() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");
    let expected_file = temp_dir.path().join("building.parquet");

    let run_command = || {
        Command::cargo_bin("spatialbench-cli")
            .expect("Binary not found")
            .args(["--scale-factor", "0.001"])
            .args(["--tables", "building"])
            .arg("--output-dir")
            .arg(temp_dir.path())
            .assert()
            .success()
    };

    run_command();
    let original_metadata =
        fs::metadata(&expected_file).expect("Failed to get metadata of generated file");
    assert_eq!(original_metadata.len(), 412);

    // Run the spatialbench-cli command again with the same parameters and expect the
    // file to not be overwritten
    run_command();

    let new_metadata =
        fs::metadata(&expected_file).expect("Failed to get metadata of generated file");
    assert_eq!(original_metadata.len(), new_metadata.len());
    assert_eq!(
        original_metadata
            .modified()
            .expect("Failed to get modified time"),
        new_metadata
            .modified()
            .expect("Failed to get modified time")
    );
}
