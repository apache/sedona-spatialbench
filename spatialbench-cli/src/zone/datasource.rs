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

use anyhow::Result;
use datafusion::{
    common::config::ConfigOptions,
    execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder},
    prelude::*,
};
use log::{debug, info};
use object_store::{http::HttpBuilder, path::Path as ObjectPath};
use std::sync::Arc;

use super::cache;
use super::stats::ZoneTableStats;

const OVERTURE_RELEASE_DATE: &str = "2025-08-20.1";
const HUGGINGFACE_URL: &str = "https://huggingface.co";
const COMMIT_HASH: &str = "67822daa2fbc0039681922f0d7fea4157f41d13f";
const PARQUET_PART_COUNT: usize = 4;
const PARQUET_UUID: &str = "c998b093-fa14-440c-98f0-bbdb2126ed22";

pub struct ZoneDataSource {
    runtime: Arc<RuntimeEnv>,
}

impl ZoneDataSource {
    pub async fn new() -> Result<Self> {
        let rt = Arc::new(RuntimeEnvBuilder::new().build()?);

        Ok(Self { runtime: rt })
    }

    pub fn create_context(&self) -> Result<SessionContext> {
        let mut cfg = ConfigOptions::new();

        // Avoid parallelism to ensure ordering of source data
        cfg.execution.target_partitions = 1;

        let ctx =
            SessionContext::new_with_config_rt(SessionConfig::from(cfg), Arc::clone(&self.runtime));

        debug!("Created DataFusion session context");
        Ok(ctx)
    }

    pub async fn load_zone_data(
        &self,
        ctx: &SessionContext,
        scale_factor: f64,
    ) -> Result<DataFrame> {
        let hf_store = HttpBuilder::new().with_url(HUGGINGFACE_URL).build()?;
        let cache_dir = cache::cache_dir();
        let files = cache::cached_files(&hf_store, &self.parquet_paths(), &cache_dir).await?;
        info!(
            "Reading {} Parquet parts cached in {}",
            files.len(),
            cache_dir.display()
        );

        let files: Vec<_> = files.iter().map(|f| f.to_string_lossy()).collect();
        let df = ctx
            .read_parquet(files, ParquetReadOptions::default())
            .await?;

        let stats = ZoneTableStats::new(scale_factor, Some(1));
        let subtypes = stats.subtypes();

        info!("Selected subtypes for SF {}: {:?}", scale_factor, subtypes);

        let mut pred = col("subtype").eq(lit("__never__"));
        for s in subtypes {
            pred = pred.or(col("subtype").eq(lit(s)));
        }

        let df = df.filter(pred.and(col("is_land").eq(lit(true))))?;
        info!("Applied subtype and is_land filters");

        // Sort by 'id' to ensure deterministic ordering regardless of parallelism
        // let df = df.sort(vec![col("id").sort(true, false)])?;
        // info!("Sorted by id for deterministic ordering");

        Ok(df)
    }

    /// Paths of the source Parquet files under [`HUGGINGFACE_URL`].
    fn parquet_paths(&self) -> Vec<ObjectPath> {
        (0..PARQUET_PART_COUNT)
            .map(|i| {
                ObjectPath::from(format!(
                    "datasets/apache-sedona/spatialbench/resolve/{}/omf-division-area-{}/part-{:05}-{}-c000.zstd.parquet",
                    COMMIT_HASH, OVERTURE_RELEASE_DATE, i, PARQUET_UUID
                ))
            })
            .collect()
    }
}
