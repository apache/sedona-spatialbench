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

//! Checks that the generated rows match the digests recorded for the current
//! data version ([`spatialbench::DATA_VERSION`]).
//!
//! A digest is a table's row count and the sha256 of its rows in primary key
//! order, written in the tbl text format. Any change to a row value changes the
//! digest. Changes to file layout, such as Parquet encoding, row groups or
//! compression, do not. The digests live in `tests/data-digests-v<N>.txt`.
//!
//! The repeatability tests generate the same Parquet files twice, with 1 and 8
//! threads, and check that the bytes are identical. They compare two runs of
//! one build only, because a dependency upgrade may change the bytes without
//! changing any row.
//!
//! The tests generate full tables, so they are ignored by default. Run them in
//! release mode:
//!
//! ```shell
//! cargo test --release -p spatialbench-cli --test data_digests -- --ignored
//! ```
//!
//! The digests were recorded on Linux. On macOS the SF1 and SF10 trip digests
//! fail, because the system math library rounds a few coordinates the other
//! way.
//!
//! The zone tests download zones from Hugging Face. If a change to the rows is
//! intended, bump `DATA_VERSION`, record the new digests in a new file and
//! regenerate the query answers.

use arrow::array::{ArrayRef, AsArray, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Int64Type};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sha2::{Digest, Sha256};
use spatialbench::DATA_VERSION;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use tempfile::tempdir;

/// Tables computed by the generator, in the order of the digest file.
const GENERATED_TABLES: [&str; 5] = ["vehicle", "driver", "customer", "trip", "building"];

/// Zone columns that are hashed as text, in this order.
const ZONE_TEXT_COLUMNS: [&str; 5] = ["z_gersid", "z_country", "z_region", "z_name", "z_subtype"];

#[test]
#[ignore = "generates full tables; run in release mode"]
fn sf1_digests() {
    check_generated_tables("1");
}

#[test]
#[ignore = "generates full tables; run in release mode"]
fn sf10_digests() {
    check_generated_tables("10");
}

#[test]
#[ignore = "downloads zones from Hugging Face"]
fn zone_sf1_digest() {
    check_zone("1");
}

#[test]
#[ignore = "downloads zones from Hugging Face"]
fn zone_sf10_digest() {
    check_zone("10");
}

#[test]
#[ignore = "generates full tables; run in release mode"]
fn sf1_parquet_is_repeatable() {
    assert_parquet_repeatable(&GENERATED_TABLES, "1");
}

#[test]
#[ignore = "downloads zones from Hugging Face"]
fn zone_sf1_parquet_is_repeatable() {
    assert_parquet_repeatable(&["zone"], "1");
}

fn check_generated_tables(scale_factor: &str) {
    let actual = GENERATED_TABLES
        .iter()
        .map(|table| {
            let (rows, sha) = tbl_digest(table, scale_factor);
            format!("{table} {scale_factor} {rows} {sha}")
        })
        .collect();
    assert_digests(&GENERATED_TABLES, scale_factor, actual);
}

/// Hashes the tbl output of one table, in the order the CLI writes it, which is
/// primary key order when the table is not split into parts.
fn tbl_digest(table: &str, scale_factor: &str) -> (u64, String) {
    // The CLI reads spatialbench-config.yml from its working directory, so run
    // it in an empty one to get the default configuration.
    let work_dir = tempdir().expect("failed to create a temporary directory");
    let mut child = Command::new(env!("CARGO_BIN_EXE_spatialbench-cli"))
        .current_dir(work_dir.path())
        .args(["--scale-factor", scale_factor, "--tables", table])
        .args(["--format", "tbl", "--stdout"])
        .stdout(Stdio::piped())
        .spawn()
        .expect("failed to start spatialbench-cli");
    let digest = hash_stream(child.stdout.take().unwrap());
    let status = child.wait().expect("spatialbench-cli did not exit");
    assert!(
        status.success(),
        "spatialbench-cli failed for {table} at SF{scale_factor}"
    );
    digest
}

/// Generates the tables as Parquet with 1 thread and with 8, and checks that
/// both runs write the same files with the same bytes.
fn assert_parquet_repeatable(tables: &[&str], scale_factor: &str) {
    let one_thread = parquet_file_hashes(tables, scale_factor, "1");
    let eight_threads = parquet_file_hashes(tables, scale_factor, "8");
    assert!(!one_thread.is_empty(), "no Parquet files were written");
    assert_eq!(
        one_thread, eight_threads,
        "Parquet bytes at SF{scale_factor} differ between runs"
    );
}

/// Returns the relative path and sha256 of every Parquet file one run writes,
/// sorted by path.
fn parquet_file_hashes(
    tables: &[&str],
    scale_factor: &str,
    threads: &str,
) -> Vec<(PathBuf, String)> {
    let work_dir = tempdir().expect("failed to create a temporary directory");
    let status = Command::new(env!("CARGO_BIN_EXE_spatialbench-cli"))
        .current_dir(work_dir.path())
        .args([
            "--scale-factor",
            scale_factor,
            "--tables",
            &tables.join(","),
        ])
        .args([
            "--num-threads",
            threads,
            "--format",
            "parquet",
            "--output-dir",
        ])
        .arg(work_dir.path())
        .status()
        .expect("failed to start spatialbench-cli");
    assert!(
        status.success(),
        "spatialbench-cli failed at SF{scale_factor}"
    );

    let mut hashes: Vec<_> = parquet_files(work_dir.path())
        .into_iter()
        .map(|path| {
            let file = File::open(&path).expect("failed to open Parquet file");
            let (_, sha) = hash_stream(file);
            let name = path.strip_prefix(work_dir.path()).unwrap().to_path_buf();
            (name, sha)
        })
        .collect();
    hashes.sort();
    hashes
}

/// Returns the number of newlines in the stream and the sha256 of its bytes.
fn hash_stream(reader: impl Read) -> (u64, String) {
    let mut reader = BufReader::with_capacity(1 << 20, reader);
    let mut hasher = Sha256::new();
    let mut lines = 0;
    loop {
        let buf = reader.fill_buf().expect("failed to read the stream");
        if buf.is_empty() {
            break;
        }
        lines += buf.iter().filter(|&&b| b == b'\n').count() as u64;
        hasher.update(buf);
        let len = buf.len();
        reader.consume(len);
    }
    (lines, hex(&hasher.finalize()))
}

/// Hashes the zone table, one line per row in `z_zonekey` order. Each line holds
/// the key, the text columns and the sha256 of `z_boundary`, separated by `|`.
fn check_zone(scale_factor: &str) {
    let work_dir = tempdir().expect("failed to create a temporary directory");
    let status = Command::new(env!("CARGO_BIN_EXE_spatialbench-cli"))
        .current_dir(work_dir.path())
        .args(["--scale-factor", scale_factor, "--tables", "zone"])
        .args(["--format", "parquet", "--output-dir"])
        .arg(work_dir.path())
        .status()
        .expect("failed to start spatialbench-cli");
    assert!(
        status.success(),
        "spatialbench-cli failed for zone at SF{scale_factor}"
    );

    let mut lines = Vec::new();
    for path in parquet_files(work_dir.path()) {
        let file = File::open(&path).expect("failed to open zone file");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .and_then(|builder| builder.build())
            .expect("failed to read zone file");
        for batch in reader {
            let batch = batch.expect("failed to read zone rows");
            let keys = column(&batch, "z_zonekey", &DataType::Int64);
            let keys = keys.as_primitive::<Int64Type>();
            let text = ZONE_TEXT_COLUMNS.map(|name| column(&batch, name, &DataType::Utf8));
            let boundaries = column(&batch, "z_boundary", &DataType::Binary);
            let boundaries = boundaries.as_binary::<i32>();
            for row in 0..batch.num_rows() {
                let mut line = format!("{}|", keys.value(row));
                for values in &text {
                    line.push_str(values.as_string::<i32>().value(row));
                    line.push('|');
                }
                line.push_str(&hex(&Sha256::digest(boundaries.value(row))));
                line.push_str("|\n");
                lines.push((keys.value(row), line));
            }
        }
    }
    lines.sort_by_key(|(key, _)| *key);

    let mut hasher = Sha256::new();
    for (_, line) in &lines {
        hasher.update(line.as_bytes());
    }
    let actual = vec![format!(
        "zone {scale_factor} {} {}",
        lines.len(),
        hex(&hasher.finalize())
    )];
    assert_digests(&["zone"], scale_factor, actual);
}

/// Compares digest lines with the ones recorded for the given tables and scale
/// factor, in file order.
fn assert_digests(tables: &[&str], scale_factor: &str, actual: Vec<String>) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("tests/data-digests-v{DATA_VERSION}.txt"));
    let recorded = fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    let expected: Vec<String> = recorded
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .filter(|line| {
            let mut fields = line.split_whitespace();
            fields.next().is_some_and(|table| tables.contains(&table))
                && fields.next() == Some(scale_factor)
        })
        .map(str::to_string)
        .collect();
    assert_eq!(
        actual,
        expected,
        "The rows differ from data version {DATA_VERSION} in {}. If the change is \
         intended, bump DATA_VERSION and record these digests in a new file:\n{}",
        path.display(),
        actual.join("\n")
    );
}

fn column(batch: &RecordBatch, name: &str, data_type: &DataType) -> ArrayRef {
    let array = batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("zone file has no {name} column"));
    cast(array, data_type).unwrap_or_else(|e| panic!("cannot read {name} as {data_type}: {e}"))
}

fn parquet_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).expect("failed to list output directory") {
        let path = entry.expect("failed to list output directory").path();
        if path.is_dir() {
            files.extend(parquet_files(&path));
        } else if path.extension().is_some_and(|ext| ext == "parquet") {
            files.push(path);
        }
    }
    files
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
