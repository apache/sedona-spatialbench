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

//! Checks that invalid option combinations fail, and that options that don't
//! apply to the chosen format print a warning.

use assert_cmd::Command;
use tempfile::tempdir;

#[test]
fn test_spatialbench_cli_part_no_parts() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    // CLI Error test --part but not --parts
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .arg("--output-dir")
        .arg(temp_dir.path())
        .args(["--part", "42"])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "The --part option requires the --parts option to be set",
        ));
}

#[test]
fn test_spatialbench_cli_too_many_parts() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    // This should fail because --part is 42 which is more than the --parts 10
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .arg("--output-dir")
        .arg(temp_dir.path())
        .args(["--part", "42"])
        .args(["--parts", "10"])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "Invalid --part. Expected at most the value of --parts (10), got 42",
        ));
}

#[test]
fn test_spatialbench_cli_zero_part() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .arg("--output-dir")
        .arg(temp_dir.path())
        .args(["--part", "0"])
        .args(["--parts", "10"])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "Invalid --part. Expected a number greater than zero, got 0",
        ));
}

#[test]
fn test_spatialbench_cli_zero_part_zero_parts() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .arg("--output-dir")
        .arg(temp_dir.path())
        .args(["--part", "0"])
        .args(["--parts", "0"])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "Invalid --part. Expected a number greater than zero, got 0",
        ));
}

/// Test specifying Parquet options when writing csv output
#[test]
fn test_incompatible_options_warnings() {
    let output_dir = tempdir().unwrap();
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--format", "csv"])
        .args(["--tables", "trip"])
        .args(["--scale-factor", "0.0001"])
        .arg("--output-dir")
        .arg(output_dir.path())
        // pass in parquet options that are incompatible with csv
        .args(["--parquet-compression", "zstd(1)"])
        .args(["--parquet-row-group-bytes", "8192"])
        .arg("--geoparquet")
        .assert()
        // still success, but should see warnings
        .success()
        .stderr(predicates::str::contains(
            "Warning: Parquet compression option set but not generating Parquet files",
        ))
        .stderr(predicates::str::contains(
            "Warning: Parquet row group size option set but not generating Parquet files",
        ))
        .stderr(predicates::str::contains(
            "Warning: --geoparquet option set but not generating Parquet files",
        ));
}

#[test]
fn test_zone_generation_tbl_fails() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--format", "tbl"])
        .args(["--scale-factor", "1"])
        .args(["--tables", "zone"])
        .arg("--output-dir")
        .arg(temp_dir.path())
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "Zone table is only supported in --format=parquet",
        ));
}

#[test]
fn test_zone_file_size_conflicts_with_parts() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    // Should fail when both --mb-per-file and --parts are specified
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--format", "parquet"])
        .args(["--scale-factor", "1"])
        .args(["--tables", "zone"])
        .arg("--output-dir")
        .arg(temp_dir.path())
        .args(["--mb-per-file", "50"])
        .args(["--parts", "10"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("cannot be used with"));
}
