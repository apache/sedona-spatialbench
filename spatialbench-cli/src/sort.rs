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

//! Writes the spatial tables sorted by the Hilbert curve position of their
//! geometry, across all of their files (`--sort hilbert`).
//!
//! Rows are ordered by the sort pair (Hilbert key, primary key), which is
//! unique, so the order does not depend on the sort algorithm. File b of K
//! holds the b-th of K ranges of sort pairs, so each file covers one area and
//! each of its row groups covers part of that area.
//!
//! Building and zone are small at every scale factor, so they are generated
//! whole, sorted in memory and cut into K files of the same size.
//!
//! Trip is too large for that. Each trip column is computed from the trip key
//! alone, so the trip path:
//! 1. computes the sort pairs of an evenly spaced sample of keys and takes the
//!    K - 1 split pairs from it, which gives the same files on every machine;
//! 2. computes the sort pair of every key from its pickup location only, and
//!    writes the pairs of the files it builds to a temporary file. Neighbouring
//!    output files form at most [`MAX_GROUPS`] groups, and each block of the
//!    temporary file holds [`BLOCK_PAIRS`] pairs of one group;
//! 3. reads the pairs of one group at a time and splits them by output file,
//!    then sorts the pairs of each file and generates the rows of those keys in
//!    that order.
//!
//! Besides the rows being written, the trip path needs this memory:
//! - Choosing the split pairs takes 64 MiB for the sample of [`SAMPLE_SIZE`]
//!   keys.
//! - The scan holds at most one block per group, so 768 MiB in total, and a few
//!   chunks of pairs per thread. The memory allocator can keep the freed blocks,
//!   so up to 768 MiB can stay allocated while the files are written.
//! - Writing holds the pairs of the files written at once, 16 bytes per row. Up
//!   to [`MAX_GROUPS`] files, a group is a single file, so this depends on the
//!   file size and not on the scale factor.
//! - With more files, the pairs of one whole group are read together. A group
//!   then has at most `2 / MAX_GROUPS` of the files and about that share of the
//!   rows, so this part grows in proportion to the number of rows.
//! - The positions of the blocks take 8 bytes per [`BLOCK_PAIRS`] rows, and each
//!   output file needs a split pair and an output plan. Both are small, and grow
//!   in proportion to the number of rows and files.
//!
//! The temporary file takes 12 bytes per row of the files it builds.

use crate::output_plan::{OutputLocation, OutputPlan};
use crate::runner::write_parquet;
use crate::Table;
use arrow::array::{Array, AsArray, RecordBatch, UInt32Array};
use arrow::compute::{concat_batches, take_record_batch};
use arrow::datatypes::{DataType, Int64Type, SchemaRef};
use futures::{StreamExt, TryStreamExt};
use log::info;
use parquet_geospatial::bounding::GeometryBounder;
use parquet_geospatial::interval::IntervalTrait;
use spatialbench::generators::{BuildingGenerator, TripGenerator};
use spatialbench::spatial::utils::lonlat_to_hilbert;
use spatialbench_arrow::{BuildingArrow, RecordBatchIterator, TripArrow};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// The target size of each file of a sorted table when neither `--parts` nor
/// `--mb-per-file` is given, so that each file of a large table covers a small
/// area.
pub const DEFAULT_MB_PER_FILE: f32 = 256.0;

/// The number of trip keys whose sort pairs give the split pairs. A larger
/// sample makes the file sizes closer to each other.
const SAMPLE_SIZE: usize = 1 << 22;

/// (Hilbert key, primary key)
type SortPair = (u32, i64);

/// A [`SortPair`] in the temporary file.
type PairBytes = [u8; 12];

/// The largest number of groups that the output files of one run form. More
/// groups need more memory during the scan, which holds a block for each, and
/// fewer groups need more memory to read a group back.
const MAX_GROUPS: usize = 4096;

/// The number of pairs in a block of the temporary file. A block is 192 KiB, so
/// that reading the blocks of a group takes few seeks, and it holds whole pairs
/// and whole 4 KiB pages.
const BLOCK_PAIRS: usize = 1 << 14;

/// The files of one table to write in sort order.
pub struct SortedTable {
    /// The number of files the whole table is split into
    pub file_count: usize,
    /// The number of row groups in each file
    pub row_groups_per_file: usize,
    /// The files to write, with their position (0-based) among the
    /// `file_count` files
    pub files: Vec<(usize, OutputPlan)>,
}

/// Returns true for the tables that this module writes in sort order. Zone is
/// sorted too, by its own writer.
pub fn is_sorted(table: Table) -> bool {
    matches!(table, Table::Trip | Table::Building)
}

/// Writes the files of a trip or building table in sort order.
pub async fn write_sorted_table(sorted: SortedTable, num_threads: usize) -> io::Result<()> {
    let Some((_, first)) = sorted.files.first() else {
        return Ok(());
    };
    match first.table() {
        Table::Trip => write_trip(sorted, num_threads).await,
        Table::Building => write_building(sorted, num_threads).await,
        table => unreachable!("{table} is not written by the sort module"),
    }
}

/// Generates the whole building table, sorts it and writes each file.
async fn write_building(sorted: SortedTable, num_threads: usize) -> io::Result<()> {
    let scale_factor = sorted.files[0].1.scale_factor();
    let source = BuildingArrow::new(BuildingGenerator::new(scale_factor, 1, 1));
    let schema = Arc::clone(source.schema());
    let batches: Vec<RecordBatch> = source.collect();
    let table = concat_batches(&schema, &batches).map_err(io::Error::other)?;
    let table = sort_by_hilbert(&table, "b_boundary", "b_buildingkey");

    for (file, plan) in sorted.files {
        let rows = even_range(table.num_rows(), sorted.file_count, file);
        let sources = even_ranges(rows.len(), sorted.row_groups_per_file)
            .map(|group| BatchSource {
                schema: Arc::clone(&schema),
                batch: Some(table.slice(rows.start + group.start, group.len())),
            })
            .collect::<Vec<_>>();
        info!("Writing {plan} with {} rows in Hilbert order", rows.len());
        write_parquet(plan, num_threads, sources.into_iter()).await?;
    }
    Ok(())
}

/// Sorts the rows of a batch by the sort pair of the given WKB geometry and
/// Int64 primary key columns. Polygons use the center of their bounding box.
pub fn sort_by_hilbert(batch: &RecordBatch, geometry: &str, key: &str) -> RecordBatch {
    let geometry = batch.column_by_name(geometry).expect("geometry column");
    let centers: Vec<_> = match geometry.data_type() {
        DataType::Binary => geometry
            .as_binary::<i32>()
            .iter()
            .map(|wkb| wkb.and_then(wkb_bbox_center))
            .collect(),
        DataType::BinaryView => geometry
            .as_binary_view()
            .iter()
            .map(|wkb| wkb.and_then(wkb_bbox_center))
            .collect(),
        other => unimplemented!("cannot sort by a {other} geometry column"),
    };
    let keys = batch.column_by_name(key).expect("key column");
    let keys = keys.as_primitive::<Int64Type>();

    // A row without a geometry, or with an empty one, sorts first.
    let pairs: Vec<SortPair> = centers
        .iter()
        .zip(keys.values())
        .map(|(center, &key)| match center {
            Some((x, y)) => (lonlat_to_hilbert(*x, *y), key),
            None => (0, key),
        })
        .collect();
    let mut order: Vec<u32> = (0..pairs.len() as u32).collect();
    order.sort_unstable_by_key(|&row| pairs[row as usize]);
    take_record_batch(batch, &UInt32Array::from(order)).expect("valid row indices")
}

/// Writes the trip files: computes the split pairs, scans every key once, then
/// generates the rows of each file in sort order.
async fn write_trip(sorted: SortedTable, num_threads: usize) -> io::Result<()> {
    let SortedTable {
        file_count,
        row_groups_per_file,
        files,
    } = sorted;
    let scale_factor = files[0].1.scale_factor();
    let generator = TripGenerator::new(scale_factor, 1, 1);
    let row_count = TripGenerator::calculate_row_count(scale_factor, 1, 1);
    // The files are either all K files or a single one.
    let file_range = files[0].0..files[files.len() - 1].0 + 1;
    let temp_dir = temp_dir(files[0].1.output_location());

    let start = Instant::now();
    let order = tokio::task::spawn_blocking(move || {
        let splits = split_pairs(&generator, row_count, file_count, num_threads);
        let mut pairs = PairFile::create(&temp_dir, file_range, MAX_GROUPS, BLOCK_PAIRS)?;
        scan_trip_keys(&generator, row_count, &splits, &mut pairs, num_threads)?;
        io::Result::Ok((splits, pairs))
    })
    .await??;
    info!(
        "Computed the Hilbert order of {row_count} trips in {:?}",
        start.elapsed()
    );

    // Write several files at once when each has too few row groups to keep
    // every thread busy.
    let threads_per_file = num_threads.min(row_groups_per_file).max(1);
    let files_at_once = (num_threads / threads_per_file).max(1);
    // Read the pairs of one group at a time, and sort each file in its own task.
    let order = Arc::new(order);
    futures::stream::iter(0..order.1.groups.len())
        .then(|group| {
            let order = Arc::clone(&order);
            async move {
                tokio::task::spawn_blocking(move || {
                    let (splits, pairs) = &*order;
                    pairs.read_group(group, splits)
                })
                .await?
            }
        })
        .map_ok(|group| futures::stream::iter(group.into_iter().map(io::Result::Ok)))
        .try_flatten()
        .zip(futures::stream::iter(files))
        .map(|(pairs, (_, plan))| async move {
            let mut pairs = pairs?;
            let pairs = tokio::task::spawn_blocking(move || {
                pairs.sort_unstable();
                Arc::new(pairs)
            })
            .await?;
            let sources = even_ranges(pairs.len(), row_groups_per_file)
                .map(|rows| {
                    let pairs = Arc::clone(&pairs);
                    TripArrow::new(TripGenerator::new(plan.scale_factor(), 1, 1))
                        .with_keys(rows.map(move |row| pairs[row].1))
                })
                .collect::<Vec<_>>();
            info!("Writing {plan} with {} rows in Hilbert order", pairs.len());
            write_parquet(plan, threads_per_file, sources.into_iter()).await
        })
        .buffer_unordered(files_at_once)
        .try_collect::<()>()
        .await
}

/// Returns the sort pair of a trip, from its pickup location.
fn trip_sort_pair(generator: &TripGenerator, trip_key: i64) -> SortPair {
    let pickup = generator.pickup_location(trip_key);
    (lonlat_to_hilbert(pickup.x(), pickup.y()), trip_key)
}

/// Returns the K - 1 split pairs of the trip table: the sort pairs of an evenly
/// spaced sample of keys are sorted, and split j is entry j * S / K of the S
/// pairs. File b holds the pairs from split b - 1 (included) to split b.
fn split_pairs(
    generator: &TripGenerator,
    row_count: i64,
    file_count: usize,
    num_threads: usize,
) -> Vec<SortPair> {
    let sample_size = SAMPLE_SIZE.min(row_count as usize);
    let sample_key = |i: usize| 1 + (i as u128 * row_count as u128 / sample_size as u128) as i64;
    let chunks = chunk_ranges(sample_size, num_threads);
    let mut sample = Vec::with_capacity(sample_size);
    parallel_chunks(
        chunks.len(),
        num_threads,
        |chunk| {
            chunks[chunk]
                .clone()
                .map(|i| trip_sort_pair(generator, sample_key(i)))
                .collect::<Vec<_>>()
        },
        |pairs| {
            sample.extend(pairs);
            Ok(())
        },
    )
    .expect("collecting the sample cannot fail");
    sample.sort_unstable();
    (1..file_count)
        .map(|split| {
            // Only an empty table has an empty sample.
            let pair = sample.get(split * sample.len() / file_count);
            pair.copied().unwrap_or_default()
        })
        .collect()
}

/// Computes the sort pair of every trip and stores the pairs that fall in the
/// files of `pairs`.
fn scan_trip_keys(
    generator: &TripGenerator,
    row_count: i64,
    splits: &[SortPair],
    pairs: &mut PairFile,
    num_threads: usize,
) -> io::Result<()> {
    let chunks = chunk_ranges(row_count as usize, num_threads);
    let files = pairs.files.clone();
    let files_per_group = pairs.files_per_group;
    let group_count = pairs.groups.len();
    parallel_chunks(
        chunks.len(),
        num_threads,
        |chunk| {
            let mut kept = vec![Vec::new(); group_count];
            for row in chunks[chunk].clone() {
                let pair = trip_sort_pair(generator, row as i64 + 1);
                let file = splits.partition_point(|split| *split <= pair);
                if files.contains(&file) {
                    kept[(file - files.start) / files_per_group].push(encode_pair(pair));
                }
            }
            kept
        },
        |kept| {
            kept.iter()
                .enumerate()
                .try_for_each(|(group, kept)| pairs.append(group, kept))
        },
    )?;
    pairs.flush()
}

/// A temporary file of the sort pairs of a range of output files. Groups of
/// neighbouring output files share blocks of a fixed size, so the number of
/// blocks depends on the number of pairs and not on the number of files.
struct PairFile {
    file: Mutex<File>,
    /// The number of bytes written to the file
    written: u64,
    block_pairs: usize,
    /// The output files whose pairs are stored
    files: Range<usize>,
    /// The number of output files in each group. The last group can have fewer.
    files_per_group: usize,
    groups: Vec<PairGroup>,
}

/// The sort pairs of one group of output files.
#[derive(Clone, Default)]
struct PairGroup {
    /// The pairs that are not in the file yet, fewer than a block
    buffer: Vec<PairBytes>,
    /// Where each block starts in the file. Only the last block can be partly
    /// filled.
    blocks: Vec<u64>,
    /// The number of pairs in the blocks
    pair_count: usize,
}

impl PairFile {
    fn create(
        temp_dir: &Path,
        files: Range<usize>,
        max_groups: usize,
        block_pairs: usize,
    ) -> io::Result<Self> {
        let files_per_group = files.len().div_ceil(max_groups);
        Ok(Self {
            file: Mutex::new(tempfile::tempfile_in(temp_dir)?),
            written: 0,
            block_pairs,
            groups: vec![PairGroup::default(); files.len().div_ceil(files_per_group)],
            files,
            files_per_group,
        })
    }

    /// Adds pairs to a group and writes each block that they fill.
    fn append(&mut self, group: usize, mut pairs: &[PairBytes]) -> io::Result<()> {
        while !pairs.is_empty() {
            let buffer = &mut self.groups[group].buffer;
            let room = self.block_pairs - buffer.len();
            let (head, tail) = pairs.split_at(room.min(pairs.len()));
            buffer.reserve_exact(room);
            buffer.extend_from_slice(head);
            if buffer.len() == self.block_pairs {
                self.write_block(group)?;
            }
            pairs = tail;
        }
        Ok(())
    }

    /// Writes the partly filled blocks and frees the buffers.
    fn flush(&mut self) -> io::Result<()> {
        for group in 0..self.groups.len() {
            if !self.groups[group].buffer.is_empty() {
                self.write_block(group)?;
            }
            self.groups[group].buffer = Vec::new();
        }
        Ok(())
    }

    /// Writes the buffer of a group to the end of the file.
    fn write_block(&mut self, group: usize) -> io::Result<()> {
        let group = &mut self.groups[group];
        let bytes = group.buffer.as_flattened();
        self.file.get_mut().unwrap().write_all(bytes)?;
        group.blocks.push(self.written);
        group.pair_count += group.buffer.len();
        self.written += bytes.len() as u64;
        group.buffer.clear();
        Ok(())
    }

    /// Reads the sort pairs of a group and returns the pairs of each of its
    /// output files, in no particular order.
    fn read_group(&self, group: usize, splits: &[SortPair]) -> io::Result<Vec<Vec<SortPair>>> {
        let first_file = self.files.start + group * self.files_per_group;
        let file_count = self.files_per_group.min(self.files.end - first_file);
        // The split pairs between the files of this group
        let splits = &splits[first_file..first_file + file_count - 1];
        let file_of = |pair| splits.partition_point(|split| *split <= pair);

        // Count the pairs of each file first, because a vector that grows while
        // it is filled can take twice the memory of its pairs.
        let mut counts = vec![0; file_count];
        if file_count == 1 {
            counts[0] = self.groups[group].pair_count;
        } else {
            self.for_each_pair(group, |pair| counts[file_of(pair)] += 1)?;
        }
        let mut files: Vec<_> = counts.into_iter().map(Vec::with_capacity).collect();
        self.for_each_pair(group, |pair| files[file_of(pair)].push(pair))?;
        Ok(files)
    }

    /// Reads the blocks of a group and passes each sort pair to `consume`.
    fn for_each_pair(&self, group: usize, mut consume: impl FnMut(SortPair)) -> io::Result<()> {
        let group = &self.groups[group];
        let mut remaining = group.pair_count;
        let mut buffer = vec![PairBytes::default(); self.block_pairs.min(remaining)];
        let mut file = self.file.lock().unwrap();
        for &start in &group.blocks {
            let block = &mut buffer[..self.block_pairs.min(remaining)];
            file.seek(SeekFrom::Start(start))?;
            file.read_exact(block.as_flattened_mut())?;
            remaining -= block.len();
            block.iter().map(decode_pair).for_each(&mut consume);
        }
        Ok(())
    }
}

fn encode_pair((hilbert, key): SortPair) -> PairBytes {
    let mut bytes = PairBytes::default();
    bytes[..4].copy_from_slice(&hilbert.to_le_bytes());
    bytes[4..].copy_from_slice(&key.to_le_bytes());
    bytes
}

fn decode_pair(bytes: &PairBytes) -> SortPair {
    let (hilbert, key) = bytes.split_at(4);
    (
        u32::from_le_bytes(hilbert.try_into().unwrap()),
        i64::from_le_bytes(key.try_into().unwrap()),
    )
}

/// Returns the directory for temporary files: next to a local output file, and
/// the system's temporary directory otherwise.
fn temp_dir(location: &OutputLocation) -> PathBuf {
    match location {
        OutputLocation::File(path) => path.parent().map(PathBuf::from).unwrap_or_default(),
        OutputLocation::Stdout | OutputLocation::S3 { .. } => std::env::temp_dir(),
    }
}

/// Splits `0..len` into ranges for [`parallel_chunks`]: enough to keep every
/// thread busy, and small enough to bound the memory of each result.
fn chunk_ranges(len: usize, num_threads: usize) -> Vec<Range<usize>> {
    let chunk_len = (len / (num_threads * 4)).clamp(1 << 16, 1 << 18);
    (0..len)
        .step_by(chunk_len)
        .map(|start| start..(start + chunk_len).min(len))
        .collect()
}

/// Runs `work` for each chunk number on `num_threads` threads, and passes each
/// result to `consume` on the calling thread, in the order they finish.
fn parallel_chunks<R: Send>(
    chunk_count: usize,
    num_threads: usize,
    work: impl Fn(usize) -> R + Sync,
    consume: impl FnMut(R) -> io::Result<()>,
) -> io::Result<()> {
    let next_chunk = AtomicUsize::new(0);
    let (sender, receiver) = std::sync::mpsc::sync_channel(num_threads);
    std::thread::scope(|scope| {
        for _ in 0..num_threads.min(chunk_count) {
            let sender = sender.clone();
            let (next_chunk, work) = (&next_chunk, &work);
            scope.spawn(move || loop {
                let chunk = next_chunk.fetch_add(1, Ordering::Relaxed);
                // Stop when every chunk is taken, or when `consume` failed.
                if chunk >= chunk_count || sender.send(work(chunk)).is_err() {
                    break;
                }
            });
        }
        drop(sender);
        receiver.into_iter().try_for_each(consume)
    })
}

/// Returns part `index` of `0..len` split into `count` parts whose sizes differ
/// by at most one.
fn even_range(len: usize, count: usize, index: usize) -> Range<usize> {
    index * len / count..(index + 1) * len / count
}

/// Returns `0..len` split into `count` parts whose sizes differ by at most one.
fn even_ranges(len: usize, count: usize) -> impl Iterator<Item = Range<usize>> {
    (0..count).map(move |index| even_range(len, count, index))
}

/// Returns the center of the bounding box of a WKB geometry, or `None` when it
/// has no coordinates.
fn wkb_bbox_center(wkb: &[u8]) -> Option<(f64, f64)> {
    let mut bounds = GeometryBounder::empty();
    bounds.update_wkb(wkb).expect("valid WKB geometry");
    // Without a wraparound hint, x is the range from the lowest to the highest x.
    let (x, y) = (bounds.x(), bounds.y());
    (!x.is_empty()).then(|| ((x.lo() + x.hi()) / 2.0, (y.lo() + y.hi()) / 2.0))
}

/// One row group of an in-memory batch.
struct BatchSource {
    schema: SchemaRef,
    batch: Option<RecordBatch>,
}

impl Iterator for BatchSource {
    type Item = RecordBatch;

    fn next(&mut self) -> Option<RecordBatch> {
        self.batch.take()
    }
}

impl RecordBatchIterator for BatchSource {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BinaryArray, Int64Array};
    use arrow::datatypes::{Field, Schema};

    fn point(x: f64, y: f64) -> Vec<u8> {
        let mut wkb = vec![1, 1, 0, 0, 0];
        wkb.extend(x.to_le_bytes());
        wkb.extend(y.to_le_bytes());
        wkb
    }

    fn multipoint(points: &[(f64, f64)]) -> Vec<u8> {
        let mut wkb = vec![1, 4, 0, 0, 0];
        wkb.extend((points.len() as u32).to_le_bytes());
        wkb.extend(points.iter().flat_map(|&(x, y)| point(x, y)));
        wkb
    }

    #[test]
    fn test_wkb_bbox_center() {
        let points = multipoint(&[(1.0, 5.0), (0.0, 0.0), (4.0, 2.0)]);
        assert_eq!(wkb_bbox_center(&points), Some((2.0, 2.5)));

        // The box does not wrap around the antimeridian.
        let points = multipoint(&[(-179.0, 10.0), (-170.0, 10.0), (175.0, 10.0)]);
        assert_eq!(wkb_bbox_center(&points), Some((-2.0, 10.0)));

        assert_eq!(wkb_bbox_center(&point(f64::NAN, f64::NAN)), None);
        assert_eq!(wkb_bbox_center(&multipoint(&[])), None);
    }

    #[test]
    fn test_sort_by_hilbert_breaks_ties_by_key() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("geometry", DataType::Binary, false),
        ]));
        // Keys 2 and 1 share a Hilbert cell, and key 3 is in the south west
        // corner, where the curve starts.
        let rows = [
            (2, point(8.0, 50.0)),
            (3, point(-179.0, -89.0)),
            (1, point(8.0, 50.0)),
        ];
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(BinaryArray::from_iter_values(rows.iter().map(|row| &row.1))),
            ],
        )
        .unwrap();

        let sorted = sort_by_hilbert(&batch, "geometry", "key");
        let keys = sorted.column(0).as_primitive::<Int64Type>().values();
        assert_eq!(keys.as_ref(), [3, 1, 2]);
    }

    #[test]
    fn test_pair_file_returns_the_pairs_of_each_file() {
        let generator = TripGenerator::new(0.001, 1, 1);
        let row_count = TripGenerator::calculate_row_count(0.001, 1, 1);
        let mut splits = split_pairs(&generator, row_count, 12, 2);
        // Files 4 to 7 are empty, because the splits around them are equal.
        let split = splits[3];
        splits[4..8].fill(split);
        let mut expected = vec![Vec::new(); 12];
        for key in 1..=row_count {
            let pair = trip_sort_pair(&generator, key);
            let file = splits.iter().filter(|split| **split <= pair).count();
            expected[file].push(pair);
        }
        expected.iter_mut().for_each(|pairs| pairs.sort());

        // (output files, group limit, pairs per block, expected groups)
        for (files, max_groups, block_pairs, group_count) in [
            // Groups of four files with many blocks. The second one is empty.
            (0..12, 3, 64, 3),
            // The last group has fewer files than the others.
            (0..12, 5, 1, 4),
            (0..10, 4, 7, 4),
            // The files do not start at the first one.
            (2..12, 4, 64, 4),
            // One file per group
            (0..12, 4096, 64, 12),
            // No block is full
            (0..12, 1, 1 << 14, 1),
            // A single file, as with --part
            (2..3, 4096, 64, 1),
            (5..6, 4096, 64, 1),
        ] {
            let case = format!("{files:?}, {max_groups} groups, {block_pairs} pairs");
            let temp_dir = tempfile::tempdir().unwrap();
            let mut pairs =
                PairFile::create(temp_dir.path(), files.clone(), max_groups, block_pairs).unwrap();
            scan_trip_keys(&generator, row_count, &splits, &mut pairs, 3).unwrap();
            assert_eq!(pairs.groups.len(), group_count, "{case}");
            for group in &pairs.groups {
                let block_count = group.pair_count.div_ceil(block_pairs);
                assert_eq!(group.blocks.len(), block_count, "{case}");
                assert_eq!(group.buffer.capacity(), 0, "{case}");
            }

            let mut actual: Vec<_> = (0..group_count)
                .flat_map(|group| pairs.read_group(group, &splits).unwrap())
                .collect();
            // No file takes more memory than its pairs.
            assert!(actual.iter().all(|p| p.capacity() == p.len()), "{case}");
            actual.iter_mut().for_each(|pairs| pairs.sort());
            assert_eq!(actual, expected[files], "{case}");
        }
    }

    #[test]
    fn test_pair_bytes_round_trip() {
        for pair in [(0, 1), (u32::MAX, i64::MAX), (0x0102_0304, 600_000_000_000)] {
            assert_eq!(decode_pair(&encode_pair(pair)), pair);
        }
    }

    #[test]
    fn test_even_ranges_cover_every_row_once() {
        let ranges: Vec<_> = even_ranges(10, 4).collect();
        assert_eq!(ranges, [0..2, 2..5, 5..7, 7..10]);
        assert_eq!(even_ranges(0, 2).collect::<Vec<_>>(), [0..0, 0..0]);
    }
}
