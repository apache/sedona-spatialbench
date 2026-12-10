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

//! Checks that `--mb-per-file` splits output into files no larger than the
//! limit.

use assert_cmd::Command;
use std::fs;
use tempfile::tempdir;

#[test]
fn test_trip_output_file_size() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    // Generate Trip table with max file size of 2MB
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--format", "parquet"])
        .args(["--scale-factor", "0.01"])
        .args(["--tables", "trip"])
        .arg("--output-dir")
        .arg(temp_dir.path())
        .args(["--mb-per-file", "2"])
        .assert()
        .success();

    let trip_dir = temp_dir.path().join("trip");
    let output_file_size_mb = 2 * 1024 * 1024; // 2MB in bytes

    // Verify all files are under the max size
    for entry in fs::read_dir(&trip_dir).expect("Failed to read trip directory") {
        let entry = entry.expect("Failed to read directory entry");
        let metadata = entry.metadata().expect("Failed to get file metadata");
        let file_size = metadata.len();

        assert!(
            file_size <= output_file_size_mb,
            "File {} size ({} bytes) exceeds max size ({} bytes)",
            entry.file_name().to_string_lossy(),
            file_size,
            output_file_size_mb
        );
    }

    // Verify multiple files were created
    let file_count = fs::read_dir(&trip_dir)
        .expect("Failed to read trip directory")
        .count();
    assert!(file_count > 1, "Expected multiple files with 2MB limit");
}

#[test]
fn test_customer_output_file_size() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    // Generate Customer table with approx file size of 1MB
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--format", "parquet"])
        .args(["--scale-factor", "1"])
        .args(["--tables", "customer"])
        .arg("--output-dir")
        .arg(temp_dir.path())
        .args(["--mb-per-file", "1"])
        .assert()
        .success();

    let customer_dir = temp_dir.path().join("customer");
    let output_file_size_mb = 1024 * 1024; // 1MB in bytes

    // Verify all files are under the max size
    for entry in fs::read_dir(&customer_dir).expect("Failed to read customer directory") {
        let entry = entry.expect("Failed to read directory entry");
        let metadata = entry.metadata().expect("Failed to get file metadata");
        let file_size = metadata.len();

        assert!(
            file_size <= output_file_size_mb,
            "File {} size ({} bytes) exceeds max size ({} bytes)",
            entry.file_name().to_string_lossy(),
            file_size,
            output_file_size_mb
        );
    }

    // Verify multiple files were created
    let file_count = fs::read_dir(&customer_dir)
        .expect("Failed to read trip directory")
        .count();
    assert!(file_count > 1, "Expected multiple files with 1MB limit");
}
