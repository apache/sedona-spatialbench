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
use std::path::Path;
use tempfile::tempdir;

/// Test that when creating tbl output, an existing file is not overwritten
#[test]
fn test_spatialbench_cli_tbl_no_overwrite() {
    assert_existing_file_is_kept(
        "trip.tbl",
        "--scale-factor 0.001 --format tbl --tables trip",
    );
}

/// Test that when creating zone output, an existing file is not overwritten
#[test]
#[ignore = "downloads zones from Hugging Face"]
fn test_zone_parquet_no_overwrite() {
    assert_existing_file_is_kept(
        "zone/zone.1.parquet",
        "--scale-factor 1 --tables zone --parts 100 --part 1",
    );
}

/// Test that when creating Parquet output, an existing file is not overwritten
#[test]
fn test_spatialbench_cli_parquet_no_overwrite() {
    assert_existing_file_is_kept("building.parquet", "--scale-factor 0.001 --tables building");
}

const PLACEHOLDER: &[u8] = b"existing file";

/// Writes a placeholder to `file` in an empty output directory and runs the
/// CLI with `args`, a whitespace-separated argument list. Checks that the
/// placeholder is unchanged and that the CLI wrote no other file, which also
/// shows that `file` is the path it would have written.
fn assert_existing_file_is_kept(file: &str, args: &str) {
    let temp_dir = tempdir().expect("Failed to create temporary directory");
    let path = temp_dir.path().join(file);
    fs::create_dir_all(path.parent().expect("Output file has no parent directory"))
        .expect("Failed to create output directory");
    fs::write(&path, PLACEHOLDER).expect("Failed to write placeholder file");

    Command::cargo_bin("spatialbench-cli")
        .expect("Binary not found")
        .args(args.split_whitespace())
        .arg("--output-dir")
        .arg(temp_dir.path())
        .assert()
        .success();

    assert_eq!(
        fs::read(&path).expect("Failed to read output file"),
        PLACEHOLDER,
        "{file} was overwritten"
    );
    assert_eq!(files_under(temp_dir.path(), temp_dir.path()), vec![file]);
}

/// Returns the paths of all files under `dir`, relative to `root` and sorted.
fn files_under(dir: &Path, root: &Path) -> Vec<String> {
    let mut files = vec![];
    for entry in fs::read_dir(dir).expect("Failed to read directory") {
        let path = entry.expect("Failed to read directory entry").path();
        if path.is_dir() {
            files.extend(files_under(&path, root));
        } else {
            let relative = path.strip_prefix(root).expect("Path is under root");
            files.push(relative.to_string_lossy().into_owned());
        }
    }
    files.sort();
    files
}
