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

use crate::parquet::GeoType;
use log::info;
use parquet::basic::Compression as ParquetCompression;
use std::io;
use std::path::PathBuf;

use super::config::ZoneDfArgs;

/// Generates zone table in the requested format
#[allow(clippy::too_many_arguments)]
pub async fn generate_zone(
    format: OutputFormat,
    scale_factor: f64,
    output_dir: PathBuf,
    parts: Option<i32>,
    part: Option<i32>,
    max_file_size_mb: Option<f32>,
    parquet_row_group_bytes: i64,
    parquet_compression: ParquetCompression,
    sort: bool,
    geoparquet: Option<GeoType>,
    num_threads: usize,
) -> io::Result<()> {
    match format {
        OutputFormat::Parquet if sort => {
            // The sorted path needs every zone to find each part's rows, so
            // it always loads the whole table.
            if part.is_some() && parts.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "The --part option requires the --parts option to be set",
                ));
            }
            let max_file_size_mb = match parts {
                Some(_) => None,
                None => max_file_size_mb.or(Some(crate::sort::DEFAULT_MB_PER_FILE)),
            };
            let args = ZoneDfArgs::new(
                1.0f64.max(scale_factor),
                output_dir,
                parts,
                part,
                max_file_size_mb,
                parquet_row_group_bytes,
                parquet_compression,
                geoparquet,
            );
            args.validate().map_err(io::Error::other)?;
            super::generate_zone_parquet(args, true, num_threads)
                .await
                .map_err(io::Error::other)
        }
        OutputFormat::Parquet => {
            let parts = parts.unwrap_or(1);
            let args = ZoneDfArgs::new(
                1.0f64.max(scale_factor),
                output_dir,
                Option::from(parts),
                part,
                max_file_size_mb,
                parquet_row_group_bytes,
                parquet_compression,
                geoparquet,
            );

            if let Some(part_num) = part {
                info!("Generating part {} of {} for zone table", part_num, parts);
                args.validate().map_err(io::Error::other)?;
            } else {
                info!("Generating all {} part(s) for zone table", parts);
            }
            super::generate_zone_parquet(args, false, num_threads)
                .await
                .map_err(io::Error::other)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Zone table is only supported in --format=parquet.",
        )),
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum OutputFormat {
    Tbl,
    Csv,
    Parquet,
}
