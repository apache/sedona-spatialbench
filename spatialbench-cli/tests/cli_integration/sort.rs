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

//! Checks `--sort hilbert` output against unsorted output.

use arrow::array::{AsArray, RecordBatch, RecordBatchReader, UInt32Array};
use arrow::compute::{concat_batches, sort_to_indices, take_record_batch};
use arrow::datatypes::Int64Type;
use assert_cmd::Command;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use predicates::prelude::*;
use spatialbench::spatial::utils::lonlat_to_hilbert;
use std::fs::{self, File};
use std::path::Path;
use tempfile::tempdir;

#[test]
fn test_sorted_trip_holds_the_same_rows_in_hilbert_order() {
    check_sorted_table("trip", "0.001", "t_tripkey", "t_pickuploc", 3);
}

#[test]
fn test_sorted_building_holds_the_same_rows_in_hilbert_order() {
    check_sorted_table("building", "0.51", "b_buildingkey", "b_boundary", 2);
}

/// Building has no rows below SF 0.5. It still gets one row group, also when
/// the row groups are small.
#[test]
fn test_sorted_empty_building_matches_unsorted() {
    for (scale_factor, row_group_bytes) in [("0.01", "10485760"), ("0.001", "4194304")] {
        let output_dir = tempdir().unwrap();
        let [sorted, unsorted] = ["hilbert", "none"].map(|sort| {
            let dir = output_dir.path().join(sort);
            generate(
                &dir,
                &["--tables", "building", "--scale-factor", scale_factor],
            )
            .args(["--parquet-row-group-bytes", row_group_bytes])
            .args(["--sort", sort, "--parts", "1"])
            .assert()
            .success();
            read_parquet(&dir.join("building").join("building.1.parquet"))
        });
        assert_eq!(sorted.num_rows(), 0);
        // This compares the schemas too.
        assert_eq!(sorted, unsorted);
    }
}

#[test]
fn test_sorted_geoparquet_has_a_box_for_each_row_group() {
    let output_dir = tempdir().unwrap();
    let sorted_trip = |flag: Option<&str>| {
        let dir = output_dir.path().join(flag.unwrap_or("plain"));
        generate(&dir, &["--tables", "trip", "--scale-factor", "0.001"])
            .args(["--sort", "hilbert", "--parquet-row-group-bytes", "100000"])
            .args(flag)
            .assert()
            .success();
        dir.join("trip").join("trip.1.parquet")
    };
    let plain_file = sorted_trip(None);
    for flag in ["--geoparquet", "--geoparquet=geography"] {
        let geo_file = sorted_trip(Some(flag));
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&geo_file).unwrap()).unwrap();
        let row_groups = reader.metadata().row_groups();
        assert!(row_groups.len() > 1, "expected several row groups");
        for row_group in row_groups {
            for name in ["t_pickuploc", "t_dropoffloc"] {
                let mut columns = row_group.columns().iter();
                let column = columns
                    .find(|column| column.column_descr().name() == name)
                    .unwrap();
                let statistics = column.geo_statistics().expect("geospatial statistics");
                assert!(statistics.bounding_box().is_some(), "{name} has no box");
            }
        }
        assert_eq!(
            read_parquet(&geo_file).columns(),
            read_parquet(&plain_file).columns(),
            "{flag} changed the rows or their order"
        );
    }
}

#[test]
fn test_sorted_part_matches_the_full_run() {
    let full = tempdir().unwrap();
    generate(
        full.path(),
        &["--tables", "trip", "--scale-factor", "0.001"],
    )
    .args(["--sort", "hilbert", "--parts", "3", "--num-threads", "1"])
    .assert()
    .success();
    let part = tempdir().unwrap();
    generate(
        part.path(),
        &["--tables", "trip", "--scale-factor", "0.001"],
    )
    .args(["--sort", "hilbert", "--parts", "3", "--part", "2"])
    .args(["--num-threads", "4"])
    .assert()
    .success();

    let written: Vec<_> = fs::read_dir(part.path().join("trip")).unwrap().collect();
    assert_eq!(written.len(), 1, "--part 2 should write one file");
    let file = Path::new("trip").join("trip.2.parquet");
    assert_eq!(
        fs::read(full.path().join(&file)).unwrap(),
        fs::read(part.path().join(&file)).unwrap(),
        "--part 2 differs from file 2 of the full run"
    );
}

#[test]
fn test_sort_requires_parquet() {
    for format in ["tbl", "csv"] {
        let output_dir = tempdir().unwrap();
        generate(
            output_dir.path(),
            &["--tables", "trip", "--scale-factor", "0.001"],
        )
        .args(["--sort", "hilbert", "--format", format])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "The --sort option requires --format parquet",
        ));
    }
}

#[test]
fn test_sort_rejects_a_part_count_below_one() {
    for table in ["trip", "building", "zone"] {
        for parts in ["--parts=0", "--parts=-1"] {
            let output_dir = tempdir().unwrap();
            generate(
                output_dir.path(),
                &["--tables", table, "--scale-factor", "0.001"],
            )
            .args(["--sort", "hilbert", parts])
            .assert()
            .failure()
            .stderr(predicate::str::contains(
                "InvalidInput, error: \"Invalid --parts. Expected a number greater than zero",
            ));
        }
    }
}

#[test]
fn test_sort_writes_one_file_to_stdout() {
    let output_dir = tempdir().unwrap();
    let trip = ["--tables", "trip", "--scale-factor", "0.001"];
    generate(output_dir.path(), &trip)
        .args(["--sort", "hilbert", "--parts", "3"])
        .assert()
        .success();
    let file = fs::read(output_dir.path().join("trip").join("trip.2.parquet")).unwrap();
    generate(output_dir.path(), &trip)
        .args(["--sort", "hilbert", "--parts", "3", "--part", "2"])
        .arg("--stdout")
        .assert()
        .success()
        .stdout(file);

    for files in [["--parts", "3"], ["--mb-per-file", "0.1"]] {
        generate(output_dir.path(), &trip)
            .args(["--sort", "hilbert", "--stdout"])
            .args(files)
            .assert()
            .failure()
            .stdout("")
            .stderr(predicate::str::contains(
                "can only write one file to stdout",
            ));
    }
}

/// Generates a table sorted into `parts` files and unsorted, and checks that
/// both hold the same rows, that each file is in sort order and that each file
/// starts after the previous one ends.
fn check_sorted_table(table: &str, scale_factor: &str, key: &str, geometry: &str, parts: usize) {
    let output_dir = tempdir().unwrap();
    let sorted_dir = output_dir.path().join("sorted");
    generate(
        &sorted_dir,
        &["--tables", table, "--scale-factor", scale_factor],
    )
    .args(["--sort", "hilbert", "--parts", &parts.to_string()])
    .assert()
    .success();
    generate(
        output_dir.path(),
        &["--tables", table, "--scale-factor", scale_factor],
    )
    .assert()
    .success();

    let mut files = Vec::new();
    let mut previous_last = None;
    for part in 1..=parts {
        let batch = read_parquet(
            &sorted_dir
                .join(table)
                .join(format!("{table}.{part}.parquet")),
        );
        let pairs = sort_pairs(&batch, geometry, key);
        assert!(!pairs.is_empty(), "file {part} is empty");
        assert!(pairs.is_sorted(), "file {part} is not in sort order");
        assert!(
            previous_last < pairs.first().copied(),
            "file {part} starts before the previous file ends"
        );
        previous_last = pairs.last().copied();
        files.push(batch);
    }

    let sorted = concat_batches(files[0].schema_ref(), &files).unwrap();
    let unsorted = read_parquet(&output_dir.path().join(format!("{table}.parquet")));
    assert_eq!(
        by_key(&sorted, key),
        unsorted,
        "the sorted rows differ from the unsorted rows"
    );
}

fn generate(output_dir: &Path, args: &[&str]) -> Command {
    let mut command = Command::cargo_bin("spatialbench-cli").expect("Binary not found");
    command.args(args).arg("--output-dir").arg(output_dir);
    command
}

fn read_parquet(path: &Path) -> RecordBatch {
    let file = File::open(path).unwrap_or_else(|e| panic!("cannot open {path:?}: {e}"));
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    let schema = reader.schema();
    let batches: Vec<_> = reader.map(Result::unwrap).collect();
    concat_batches(&schema, &batches).unwrap()
}

/// Returns the rows of the batch in primary key order.
fn by_key(batch: &RecordBatch, key: &str) -> RecordBatch {
    let order = sort_to_indices(batch.column_by_name(key).unwrap(), None, None).unwrap();
    take_record_batch(batch, &UInt32Array::from(order.values().to_vec())).unwrap()
}

/// Returns the (Hilbert key, primary key) pair of each row.
fn sort_pairs(batch: &RecordBatch, geometry: &str, key: &str) -> Vec<(u32, i64)> {
    let geometries = batch.column_by_name(geometry).unwrap().as_binary::<i32>();
    let keys = batch
        .column_by_name(key)
        .unwrap()
        .as_primitive::<Int64Type>();
    geometries
        .iter()
        .zip(keys.values())
        .map(|(wkb, &key)| {
            let (x, y) = bbox_center(wkb.unwrap());
            (lonlat_to_hilbert(x, y), key)
        })
        .collect()
}

/// Returns the center of the bounding box of a little endian 2D WKB point or
/// polygon.
fn bbox_center(wkb: &[u8]) -> (f64, f64) {
    let u32_at = |offset: usize| u32::from_le_bytes(wkb[offset..offset + 4].try_into().unwrap());
    let f64_at = |offset: usize| f64::from_le_bytes(wkb[offset..offset + 8].try_into().unwrap());
    let coordinates: Vec<(f64, f64)> = match u32_at(1) {
        1 => vec![(f64_at(5), f64_at(13))],
        3 => {
            let mut offset = 9;
            let mut coordinates = Vec::new();
            for _ in 0..u32_at(5) {
                let count = u32_at(offset) as usize;
                offset += 4;
                for _ in 0..count {
                    coordinates.push((f64_at(offset), f64_at(offset + 8)));
                    offset += 16;
                }
            }
            coordinates
        }
        other => panic!("unexpected WKB type {other}"),
    };
    let xs = coordinates.iter().map(|c| c.0);
    let ys = coordinates.iter().map(|c| c.1);
    let (min_x, max_x) = (
        xs.clone().fold(f64::MAX, f64::min),
        xs.fold(f64::MIN, f64::max),
    );
    let (min_y, max_y) = (
        ys.clone().fold(f64::MAX, f64::min),
        ys.fold(f64::MIN, f64::max),
    );
    ((min_x + max_x) / 2.0, (min_y + max_y) / 2.0)
}
