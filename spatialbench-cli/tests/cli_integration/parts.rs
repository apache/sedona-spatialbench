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

//! Checks that output split with `--parts` and `--part` matches the same table
//! generated in one piece.

use assert_cmd::Command;
use std::fs;
use std::path::Path;
use tempfile::tempdir;

/// Test generating the trip table using 4 parts implicitly
#[test]
fn test_spatialbench_cli_parts() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    // generate 4 parts of the trip table with scale factor 0.001 and let
    // spatialbench-cli generate the multiple files

    let num_parts = 4;
    let output_dir = temp_dir.path().to_path_buf();
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--scale-factor", "0.001"])
        .args(["--format", "tbl"])
        .arg("--output-dir")
        .arg(&output_dir)
        .arg("--parts")
        .arg(num_parts.to_string())
        .args(["--tables", "trip"])
        .assert()
        .success();

    verify_table(temp_dir.path(), "trip", num_parts, "0.001");
}

/// Test generating the trip table with one invocation per part, using --parts and
/// --part
#[test]
fn test_spatialbench_cli_parts_explicit() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    // generate 4 parts of the trip table with scale factor 0.001
    // use threads to run the command concurrently to minimize the time taken
    let num_parts = 4;
    let mut threads = vec![];
    for part in 1..=num_parts {
        let output_dir = temp_dir.path().to_path_buf();
        threads.push(std::thread::spawn(move || {
            // Run the spatialbench-cli command for each part
            // output goes into `output_dir/trip/trip.{part}.tbl`
            Command::cargo_bin("spatialbench-cli")
                .expect("Binary not found")
                .args(["--scale-factor", "0.001"])
                .args(["--format", "tbl"])
                .arg("--output-dir")
                .arg(&output_dir)
                .arg("--parts")
                .arg(num_parts.to_string())
                .arg("--part")
                .arg(part.to_string())
                .args(["--tables", "trip"])
                .assert()
                .success();
        }));
    }
    // Wait for all threads to finish
    for thread in threads {
        thread.join().expect("Thread panicked");
    }
    verify_table(temp_dir.path(), "trip", num_parts, "0.001");
}

/// Create all tables using --parts option and verify the output layouts
#[test]
fn test_spatialbench_cli_parts_all_tables() {
    let temp_dir = tempdir().expect("Failed to create temporary directory");

    let num_parts = 8;
    let output_dir = temp_dir.path().to_path_buf();
    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--scale-factor", "0.51"])
        .args(["--format", "tbl"])
        .args(["--tables", "building,driver,vehicle,customer"])
        .arg("--output-dir")
        .arg(&output_dir)
        .arg("--parts")
        .arg(num_parts.to_string())
        .assert()
        .success();

    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(["--scale-factor", "0.001"])
        .args(["--format", "tbl"])
        .args(["--tables", "trip"])
        .arg("--output-dir")
        .arg(&output_dir)
        .arg("--parts")
        .arg(num_parts.to_string())
        .assert()
        .success();

    verify_table(temp_dir.path(), "trip", num_parts, "0.001");
    verify_table(temp_dir.path(), "customer", num_parts, "0.51");
    // Note, building, vehicle and driver have only a single part regardless of --parts
    verify_table(temp_dir.path(), "building", 1, "0.51");
    verify_table(temp_dir.path(), "vehicle", 1, "0.51");
    verify_table(temp_dir.path(), "driver", 1, "0.51");
}

/// Read the N files from `output_dir/table_name/table_name.part.tbl` into a
/// single buffer and compare them to the same table generated in one piece
fn verify_table(output_dir: &Path, table_name: &str, parts: usize, scale_factor: &str) {
    let mut output_contents = Vec::new();
    for part in 1..=parts {
        let generated_file = output_dir
            .join(table_name)
            .join(format!("{table_name}.{part}.tbl"));
        assert!(
            generated_file.exists(),
            "File {:?} does not exist",
            generated_file
        );
        let generated_contents =
            fs::read_to_string(generated_file).expect("Failed to read generated file");
        output_contents.append(&mut generated_contents.into_bytes());
    }
    let output_contents =
        String::from_utf8(output_contents).expect("Failed to convert output contents to string");

    // generate the same table without parts
    let unsplit = Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .arg("--scale-factor")
        .arg(scale_factor)
        .args(["--format", "tbl"])
        .arg("--tables")
        .arg(table_name)
        .arg("--stdout")
        .output()
        .expect("Failed to run spatialbench-cli");
    assert!(unsplit.status.success(), "spatialbench-cli failed");
    let unsplit = String::from_utf8(unsplit.stdout).expect("Failed to convert output to string");
    assert_eq!(output_contents, unsplit);
}
