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

//! * [`OutputLocation`]: where to output the generated data
//! * [`OutputPlan`]: an output file that will be generated
//! * [`OutputPlanGenerator`]: plans the output files to be generated

use crate::parquet::GeoType;
use crate::plan::{GenerationPlan, OutputSize};
use crate::s3_writer::{build_s3_client, parse_s3_uri};
use crate::sort::{SortedTable, DEFAULT_MB_PER_FILE};
use crate::{OutputFormat, Table};
use log::debug;
use object_store::ObjectStore;
use parquet::basic::Compression;
use std::collections::HashSet;
use std::fmt::{Display, Formatter};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

/// Where a partition will be output
#[derive(Debug, Clone)]
pub enum OutputLocation {
    /// Output to a file
    File(PathBuf),
    /// Output to stdout
    Stdout,
    /// Output to S3 with a shared client
    S3 {
        /// The full S3 URI for this object (e.g. `s3://bucket/path/to/file.parquet`)
        uri: String,
        /// The object path within the bucket (e.g. `path/to/file.parquet`)
        path: String,
        /// Shared S3 client for the bucket
        client: Arc<dyn ObjectStore>,
    },
}

impl Display for OutputLocation {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            OutputLocation::File(path) => {
                let Some(file) = path.file_name() else {
                    return write!(f, "{}", path.display());
                };
                // Display the file name only, not the full path
                write!(f, "{}", file.to_string_lossy())
            }
            OutputLocation::Stdout => write!(f, "Stdout"),
            OutputLocation::S3 { uri, .. } => write!(f, "{}", uri),
        }
    }
}

/// Describes an output partition (file) that will be generated
#[derive(Debug, Clone)]
pub struct OutputPlan {
    /// The table
    table: Table,
    /// The scale factor
    scale_factor: f64,
    /// The output format (TODO don't depend back on something in main)
    output_format: OutputFormat,
    /// If the output is parquet, what compression level to use
    parquet_compression: Compression,
    /// If the output is GeoParquet, the Parquet logical type of the geometry
    /// columns
    geoparquet: Option<GeoType>,
    /// Where to output
    output_location: OutputLocation,
    /// Plan for generating the table
    generation_plan: GenerationPlan,
}

impl OutputPlan {
    pub fn new(
        table: Table,
        scale_factor: f64,
        output_format: OutputFormat,
        parquet_compression: Compression,
        geoparquet: Option<GeoType>,
        output_location: OutputLocation,
        generation_plan: GenerationPlan,
    ) -> Self {
        Self {
            table,
            scale_factor,
            output_format,
            parquet_compression,
            geoparquet,
            output_location,
            generation_plan,
        }
    }

    /// Return the table this partition is for
    pub fn table(&self) -> Table {
        self.table
    }

    /// Return the scale factor for this partition
    pub fn scale_factor(&self) -> f64 {
        self.scale_factor
    }

    /// Return the output format for this partition
    pub fn output_format(&self) -> OutputFormat {
        self.output_format
    }

    /// return the output location
    pub fn output_location(&self) -> &OutputLocation {
        &self.output_location
    }

    /// Return the parquet compression level for this partition
    pub fn parquet_compression(&self) -> Compression {
        self.parquet_compression
    }

    /// Return the Parquet logical type of the geometry columns, if the output is
    /// GeoParquet
    pub fn geoparquet(&self) -> Option<GeoType> {
        self.geoparquet
    }

    /// Return the number of chunks part(ition) count (the number of data chunks
    /// in the underlying generation plan)
    pub fn chunk_count(&self) -> usize {
        self.generation_plan.chunk_count()
    }

    /// return the generation plan for this partition
    pub fn generation_plan(&self) -> &GenerationPlan {
        &self.generation_plan
    }
}

impl Display for OutputPlan {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "table {} (SF={}, {} chunks) to {}",
            self.table,
            self.scale_factor,
            self.chunk_count(),
            self.output_location
        )
    }
}

/// Plans the creation of output files
pub struct OutputPlanGenerator {
    format: OutputFormat,
    scale_factor: f64,
    parquet_compression: Compression,
    parquet_row_group_bytes: i64,
    geoparquet: Option<GeoType>,
    stdout: bool,
    output_dir: PathBuf,
    /// The generated output plans
    output_plans: Vec<OutputPlan>,
    /// Output directories that have been created so far
    /// (used to avoid creating the same directory multiple times)
    created_directories: HashSet<PathBuf>,
    /// Shared S3 client, lazily created on first S3 output location
    s3_client: Option<Arc<dyn ObjectStore>>,
}

impl OutputPlanGenerator {
    pub fn new(
        format: OutputFormat,
        scale_factor: f64,
        parquet_compression: Compression,
        parquet_row_group_bytes: i64,
        geoparquet: Option<GeoType>,
        stdout: bool,
        output_dir: PathBuf,
    ) -> Self {
        Self {
            format,
            scale_factor,
            parquet_compression,
            parquet_row_group_bytes,
            geoparquet,
            stdout,
            output_dir,
            output_plans: Vec::new(),
            created_directories: HashSet::new(),
            s3_client: None,
        }
    }

    /// Generate the output plans for the given table and partition options
    pub fn generate_plans(
        &mut self,
        table: Table,
        cli_part: Option<i32>,
        cli_part_count: Option<i32>,
        output_file_size_mb: Option<f32>,
    ) -> io::Result<()> {
        // Calculate part_count from output_file_size_mb if specified
        let calculated_part_count = if let Some(max_size_mb) = output_file_size_mb {
            Some(self.calculate_parts_from_file_size(table, max_size_mb))
        } else {
            cli_part_count
        };

        // If the user specified only a part count, automatically create all
        // partitions for the table
        if let (None, Some(part_count)) = (cli_part, calculated_part_count) {
            if GenerationPlan::partitioned_table(table) {
                debug!("Generating all partitions for table {table} with part count {part_count}");
                for part in 1..=part_count {
                    self.generate_plan_inner(table, Some(part), Some(part_count))?;
                }
            } else {
                // there is only one partition for this table (e.g nation or region)
                debug!("Generating single partition for table {table}");
                self.generate_plan_inner(table, Some(1), Some(1))?;
            }
        } else {
            self.generate_plan_inner(table, cli_part, calculated_part_count)?;
        }
        Ok(())
    }

    /// Plans the files of a table that is sorted across its files (see
    /// [`crate::sort`]): file `cli_part` of the file count, or all of them.
    ///
    /// The file count comes from `--parts` or `--mb-per-file`, and otherwise
    /// from [`DEFAULT_MB_PER_FILE`], or is one on stdout. Several files on
    /// stdout are an error, because joined Parquet files are not a valid file.
    pub fn generate_sorted_plans(
        &mut self,
        table: Table,
        cli_part: Option<i32>,
        cli_part_count: Option<i32>,
        output_file_size_mb: Option<f32>,
    ) -> io::Result<SortedTable> {
        let part_count = match (cli_part, cli_part_count) {
            (Some(_), None) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "The --part option requires the --parts option to be set",
                ))
            }
            (_, Some(part_count)) => part_count,
            (None, None) if self.stdout && output_file_size_mb.is_none() => 1,
            (None, None) => self.calculate_parts_from_file_size(
                table,
                output_file_size_mb.unwrap_or(DEFAULT_MB_PER_FILE),
            ),
        };
        if self.stdout && cli_part.is_none() && part_count > 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("The --sort option can only write one file to stdout, but table {table} has {part_count}"),
            ));
        }
        let parts = match cli_part {
            Some(part) => part..=part,
            None => 1..=part_count,
        };
        let files = parts
            .map(|part| {
                let plan = self.plan(table, Some(part), Some(part_count))?;
                Ok((part as usize - 1, plan))
            })
            .collect::<io::Result<_>>()?;
        let row_groups_per_file = OutputSize::new(
            table,
            self.scale_factor,
            self.format,
            self.parquet_row_group_bytes,
        )
        .with_scaled_row_count(part_count)
        .part_count();
        Ok(SortedTable {
            file_count: part_count as usize,
            row_groups_per_file: row_groups_per_file as usize,
            files,
        })
    }

    /// Calculate the number of parts needed to approximate output file size
    fn calculate_parts_from_file_size(&self, table: Table, max_size_mb: f32) -> i32 {
        let output_size = OutputSize::new(
            table,
            self.scale_factor,
            self.format,
            self.parquet_row_group_bytes,
        );

        let total_size_bytes = output_size.total_size_bytes();
        let output_file_size_mb = max_size_mb * (1024 * 1024) as f32;

        // Calculate parts needed
        let parts = ((total_size_bytes as f64 / output_file_size_mb as f64).round() as i32).max(1);

        debug!(
            "Calculated {parts} parts for table {table} (total size: {}MB, max size: {}MB)",
            total_size_bytes / (1024 * 1024),
            max_size_mb
        );

        parts
    }

    fn generate_plan_inner(
        &mut self,
        table: Table,
        cli_part: Option<i32>,
        cli_part_count: Option<i32>,
    ) -> io::Result<()> {
        let plan = self.plan(table, cli_part, cli_part_count)?;
        self.output_plans.push(plan);
        Ok(())
    }

    fn plan(
        &mut self,
        table: Table,
        cli_part: Option<i32>,
        cli_part_count: Option<i32>,
    ) -> io::Result<OutputPlan> {
        let generation_plan = GenerationPlan::try_new(
            table,
            self.format,
            self.scale_factor,
            cli_part,
            cli_part_count,
            self.parquet_row_group_bytes,
        )
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        let output_location = self.output_location(table, cli_part)?;

        Ok(OutputPlan::new(
            table,
            self.scale_factor,
            self.format,
            self.parquet_compression,
            self.geoparquet,
            output_location,
            generation_plan,
        ))
    }

    /// Return the output location for the given table
    ///
    /// * if part of is None, the output location is `{output_dir}/{table}.{extension}`
    ///
    /// * if part is Some(part), then the output location
    ///   will be `{output_dir}/{table}/{table}table.{part}.{extension}`
    ///   (e.g. orders/orders.1.tbl, orders/orders.2.tbl, etc.)
    fn output_location(&mut self, table: Table, part: Option<i32>) -> io::Result<OutputLocation> {
        if self.stdout {
            Ok(OutputLocation::Stdout)
        } else {
            let extension = match self.format {
                OutputFormat::Tbl => "tbl",
                OutputFormat::Csv => "csv",
                OutputFormat::Parquet => "parquet",
            };

            // Check if output_dir is an S3 URI
            let output_dir_str = self.output_dir.to_string_lossy();
            if output_dir_str.starts_with("s3://") {
                // Handle S3 path
                let base_uri = output_dir_str.trim_end_matches('/');
                let s3_uri = if let Some(part) = part {
                    format!("{base_uri}/{table}/{table}.{part}.{extension}")
                } else {
                    format!("{base_uri}/{table}.{extension}")
                };

                // Lazily build the S3 client on first use, then reuse it
                let client = if let Some(ref client) = self.s3_client {
                    Arc::clone(client)
                } else {
                    let (bucket, _) = parse_s3_uri(&s3_uri)?;
                    let client = build_s3_client(&bucket)?;
                    self.s3_client = Some(Arc::clone(&client));
                    client
                };

                let (_, path) = parse_s3_uri(&s3_uri)?;

                Ok(OutputLocation::S3 {
                    uri: s3_uri,
                    path,
                    client,
                })
            } else {
                // Handle local filesystem path
                let mut output_path = self.output_dir.clone();
                if let Some(part) = part {
                    // If a partition is specified, create a subdirectory for it
                    output_path.push(table.to_string());
                    self.ensure_directory_exists(&output_path)?;
                    output_path.push(format!("{table}.{part}.{extension}"));
                } else {
                    // No partition specified, output to a single file
                    output_path.push(format!("{table}.{extension}"));
                }
                Ok(OutputLocation::File(output_path))
            }
        }
    }

    /// Ensure the output directory exists, creating it if necessary
    fn ensure_directory_exists(&mut self, dir: &PathBuf) -> io::Result<()> {
        if self.created_directories.contains(dir) {
            return Ok(());
        }
        std::fs::create_dir_all(dir).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Error creating directory {}: {}", dir.display(), e),
            )
        })?;
        self.created_directories.insert(dir.clone());
        Ok(())
    }

    /// Return the output plans generated so far
    pub fn build(self) -> Vec<OutputPlan> {
        self.output_plans
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::DEFAULT_PARQUET_ROW_GROUP_BYTES;

    #[test]
    fn test_sorted_table_is_one_file_on_stdout_by_default() {
        let file_count = |stdout| {
            let mut generator = OutputPlanGenerator::new(
                OutputFormat::Parquet,
                1.0,
                Compression::SNAPPY,
                DEFAULT_PARQUET_ROW_GROUP_BYTES,
                None,
                stdout,
                tempfile::tempdir().unwrap().path().to_path_buf(),
            );
            let sorted = generator.generate_sorted_plans(Table::Trip, None, None, None);
            sorted.unwrap().files.len()
        };
        assert_eq!(file_count(false), 2);
        assert_eq!(file_count(true), 1);
    }
}
