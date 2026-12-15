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

//! [`PlanRunner`] for running [`OutputPlan`]s.

use crate::csv::*;
use crate::generate::{generate_in_chunks, Source};
use crate::output_plan::{OutputLocation, OutputPlan};
use crate::parquet::{generate_parquet, Completion};
use crate::s3_writer::S3Writer;
use crate::tbl::*;
use crate::{OutputFormat, Table, WriterSink};
use futures::future;
use futures::FutureExt;
use log::{debug, info};
use spatialbench::generators::{
    BuildingGenerator, CustomerGenerator, DriverGenerator, TripGenerator, VehicleGenerator,
};
use spatialbench_arrow::{
    BuildingArrow, CustomerArrow, DriverArrow, RecordBatchIterator, TripArrow, VehicleArrow,
};
use std::future::Future;
use std::io;
use std::io::BufWriter;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::task::{JoinError, JoinSet};

/// Runs multiple [`OutputPlan`]s in parallel, managing the number of threads
/// used to run them.
#[derive(Debug)]
pub struct PlanRunner {
    plans: Vec<OutputPlan>,
    num_threads: usize,
}

impl PlanRunner {
    /// Create a new [`PlanRunner`] with the given plans and number of threads.
    pub fn new(plans: Vec<OutputPlan>, num_threads: usize) -> Self {
        Self { plans, num_threads }
    }

    /// Run all the plans in the runner.
    pub async fn run(self) -> Result<(), io::Error> {
        debug!(
            "Running {} plans with {} threads...",
            self.plans.len(),
            self.num_threads
        );
        let Self {
            mut plans,
            num_threads,
        } = self;

        // Sort the plans by the number of parts so the largest are first
        plans.sort_unstable_by(|a, b| {
            let a_cnt = a.chunk_count();
            let b_cnt = b.chunk_count();
            a_cnt.cmp(&b_cnt)
        });

        // Do the actual work in parallel, using a worker queue
        let mut worker_queue = WorkerQueue::new(num_threads);
        while let Some(plan) = plans.pop() {
            debug!("scheduling plan {plan}");
            worker_queue
                .schedule(plan.chunk_count(), |num_threads| {
                    run_plan(plan, num_threads)
                })
                .await?;
        }
        worker_queue.join_all().await
    }
}

/// Manages worker tasks, limiting the number of total outstanding threads
/// to some fixed number
///
/// The runner executes each plan with a number of threads equal to the
/// number of parts in the plan, but no more than the total number of
/// threads specified when creating the runner. If a plan does not need all
/// the threads, the remaining threads are used to run other plans.
///
/// This is important to keep all cores busy for smaller tables that may not
/// have sufficient parts to keep all threads busy (see [`GenerationPlan`]
/// for more details), but not schedule more tasks than we have threads for.
///
/// Scheduling too many tasks requires more memory and leads to context
/// switching overhead, which can slow down the generation process.
///
/// A plan gives its threads back once its data is generated, so that they don't
/// wait for its upload. The data that is not uploaded yet stays in memory, so
/// the plans that upload without threads can have used at most the maximum
/// number of threads in total. Any other plan keeps its threads until its
/// upload is done.
///
/// [`GenerationPlan`]: crate::plan::GenerationPlan
struct WorkerQueue {
    join_set: JoinSet<io::Result<()>>,
    /// Holds one permit for each thread available to generate data
    threads: Arc<Semaphore>,
    /// Limits the plans that upload after giving their threads back. Each one
    /// holds as many permits as it had threads.
    uploads: Arc<Semaphore>,
}

impl WorkerQueue {
    pub fn new(max_threads: usize) -> Self {
        assert!(max_threads > 0);
        Self {
            join_set: JoinSet::new(),
            threads: Arc::new(Semaphore::new(max_threads)),
            uploads: Arc::new(Semaphore::new(max_threads)),
        }
    }

    /// Spawns a task that calls `run` with as many threads as possible, up to
    /// `chunk_count`, without exceeding the maximum number of threads.
    ///
    /// `run` generates the data and returns the [`Completion`] of the file.
    ///
    /// If there are no threads available, it will wait for some before spawning
    /// the new task.
    ///
    /// Note this algorithm does not guarantee that all threads are always busy,
    /// but it should be good enough for most cases. For best thread utilization
    /// spawn the largest plans first.
    pub async fn schedule<F, Fut>(&mut self, chunk_count: usize, run: F) -> io::Result<()>
    where
        F: FnOnce(usize) -> Fut,
        Fut: Future<Output = io::Result<Completion>> + Send + 'static,
    {
        let mut threads = loop {
            tokio::select! {
                biased;
                // Stop at the first task that failed
                Some(result) = self.join_set.join_next() => task_result(result)?,
                thread = Arc::clone(&self.threads).acquire_owned() => {
                    break thread.expect("the semaphore is never closed");
                }
            }
        };

        // Each plan can use up to `chunk_count` threads. Only this function
        // takes threads, so the available ones can't be gone.
        let more_threads = self
            .threads
            .available_permits()
            .min(chunk_count.saturating_sub(1));
        threads.merge(
            Arc::clone(&self.threads)
                .try_acquire_many_owned(more_threads as u32)
                .expect("the threads are available"),
        );
        let num_threads = threads.num_permits();

        debug!("Spawning a plan with {num_threads} threads");
        let generate = run(num_threads);
        let uploads = Arc::clone(&self.uploads);
        self.join_set.spawn(async move {
            let mut completion = generate.await?;
            tokio::select! {
                biased;
                result = &mut completion => result,
                _upload = uploads.acquire_many(num_threads as u32) => {
                    drop(threads);
                    completion.await
                }
            }
        });
        Ok(())
    }

    // Wait for all tasks to finish
    pub async fn join_all(mut self) -> io::Result<()> {
        debug!("Waiting for tasks to finish...");
        while let Some(result) = self.join_set.join_next().await {
            task_result(result)?;
        }
        debug!("Tasks finished.");
        Ok(())
    }
}

/// unwraps the result of a task and converts it to an `io::Result<T>`.
fn task_result<T>(result: Result<io::Result<T>, JoinError>) -> io::Result<T> {
    result.map_err(|e| io::Error::other(format!("Task Panic: {e}")))?
}

/// Run a single [`OutputPlan`]
async fn run_plan(plan: OutputPlan, num_threads: usize) -> io::Result<Completion> {
    match plan.table() {
        Table::Building => run_building_plan(plan, num_threads).await,
        Table::Vehicle => run_vehicle_plan(plan, num_threads).await,
        Table::Driver => run_driver_plan(plan, num_threads).await,
        Table::Customer => run_customer_plan(plan, num_threads).await,
        Table::Trip => run_trip_plan(plan, num_threads).await,
        Table::Zone => todo!("Zone table is not supported in PlanRunner"),
    }
}

/// Writes a CSV/TSV output from the sources
///
/// Local files and stdout are complete when this returns. The upload of an S3
/// file is left to the returned [`Completion`].
async fn write_file<I>(
    plan: OutputPlan,
    num_threads: usize,
    sources: I,
) -> Result<Completion, io::Error>
where
    I: Iterator<Item: Source> + 'static,
{
    // Since generate_in_chunks already buffers, there is no need to buffer
    // again (aka don't use BufWriter here)
    match plan.output_location() {
        OutputLocation::Stdout => {
            let sink = WriterSink::new(io::stdout());
            generate_in_chunks(sink, sources, num_threads).await?;
        }
        OutputLocation::File(path) => {
            // if the output already exists, skip running
            if path.exists() {
                info!("{} already exists, skipping generation", path.display());
                return Ok(future::ok(()).boxed());
            }
            // write to a temp file and then rename to avoid partial files
            let temp_path = path.with_extension("inprogress");
            let file = std::fs::File::create(&temp_path).map_err(|err| {
                io::Error::other(format!("Failed to create {temp_path:?}: {err}"))
            })?;
            let sink = WriterSink::new(file);
            generate_in_chunks(sink, sources, num_threads).await?;
            // rename the temp file to the final path
            std::fs::rename(&temp_path, path).map_err(|e| {
                io::Error::other(format!(
                    "Failed to rename {temp_path:?} to {path:?} file: {e}"
                ))
            })?;
        }
        OutputLocation::S3 { uri, path, client } => {
            info!("Writing to S3: {}", uri);
            let s3_writer = S3Writer::with_client(Arc::clone(client), path);
            let sink = WriterSink::new(s3_writer);
            let sink = generate_in_chunks(sink, sources, num_threads).await?;
            return Ok(async move {
                sink.into_inner().finish().await?;
                Ok(())
            }
            .boxed());
        }
    }
    Ok(future::ok(()).boxed())
}

/// Generates an output parquet file from the sources
///
/// Local files and stdout are complete when this returns. The upload of an S3
/// file is left to the returned [`Completion`].
async fn write_parquet<I>(
    plan: OutputPlan,
    num_threads: usize,
    sources: I,
) -> Result<Completion, io::Error>
where
    I: Iterator<Item: RecordBatchIterator> + 'static,
{
    match plan.output_location() {
        OutputLocation::Stdout => {
            let writer = BufWriter::with_capacity(crate::plan::PARQUET_BUFFER_SIZE, io::stdout());
            generate_parquet(writer, sources, num_threads, plan.parquet_compression())
                .await?
                .await?;
        }
        OutputLocation::File(path) => {
            // if the output already exists, skip running
            if path.exists() {
                info!("{} already exists, skipping generation", path.display());
                return Ok(future::ok(()).boxed());
            }
            // write to a temp file and then rename to avoid partial files
            let temp_path = path.with_extension("inprogress");
            let file = std::fs::File::create(&temp_path).map_err(|err| {
                io::Error::other(format!("Failed to create {temp_path:?}: {err}"))
            })?;
            let writer = BufWriter::with_capacity(crate::plan::PARQUET_BUFFER_SIZE, file);
            generate_parquet(writer, sources, num_threads, plan.parquet_compression())
                .await?
                .await?;
            // rename the temp file to the final path
            std::fs::rename(&temp_path, path).map_err(|e| {
                io::Error::other(format!(
                    "Failed to rename {temp_path:?} to {path:?} file: {e}"
                ))
            })?;
        }
        OutputLocation::S3 { uri, path, client } => {
            info!("Writing parquet to S3: {}", uri);
            let s3_writer = S3Writer::with_client(Arc::clone(client), path);
            return generate_parquet(s3_writer, sources, num_threads, plan.parquet_compression())
                .await;
        }
    }
    Ok(future::ok(()).boxed())
}

/// macro to create a function for generating a part of a particular able
///
/// Arguments:
/// $FUN_NAME: name of the function to create
/// $GENERATOR: The generator type to use
/// $TBL_SOURCE: The [`Source`] type to use for TBL format
/// $CSV_SOURCE: The [`Source`] type to use for CSV format
/// $PARQUET_SOURCE: The [`RecordBatchIterator`] type to use for Parquet format
macro_rules! define_run {
    ($FUN_NAME:ident, $GENERATOR:ident, $TBL_SOURCE:ty, $CSV_SOURCE:ty, $PARQUET_SOURCE:ty) => {
        async fn $FUN_NAME(plan: OutputPlan, num_threads: usize) -> io::Result<Completion> {
            use crate::GenerationPlan;
            let scale_factor = plan.scale_factor();
            info!("Writing {plan} using {num_threads} threads");

            /// These interior functions are used to tell the compiler that the lifetime is 'static
            /// (when these were closures, the compiler could not figure out the lifetime) and
            /// resulted in errors like this:
            ///          let _ = join_set.spawn(async move {
            ///                 |  _____________________^
            ///              96 | |                 run_plan(plan, num_plan_threads).await
            ///              97 | |             });
            ///                 | |______________^ implementation of `FnOnce` is not general enough
            fn tbl_sources(
                generation_plan: &GenerationPlan,
                scale_factor: f64,
            ) -> impl Iterator<Item: Source> + 'static {
                generation_plan
                    .clone()
                    .into_iter()
                    .map(move |(part, num_parts)| $GENERATOR::new(scale_factor, part, num_parts))
                    .map(<$TBL_SOURCE>::new)
            }

            fn csv_sources(
                generation_plan: &GenerationPlan,
                scale_factor: f64,
            ) -> impl Iterator<Item: Source> + 'static {
                generation_plan
                    .clone()
                    .into_iter()
                    .map(move |(part, num_parts)| $GENERATOR::new(scale_factor, part, num_parts))
                    .map(<$CSV_SOURCE>::new)
            }

            fn parquet_sources(
                generation_plan: &GenerationPlan,
                scale_factor: f64,
            ) -> impl Iterator<Item: RecordBatchIterator> + 'static {
                generation_plan
                    .clone()
                    .into_iter()
                    .map(move |(part, num_parts)| $GENERATOR::new(scale_factor, part, num_parts))
                    .map(<$PARQUET_SOURCE>::new)
            }

            // Dispatch to the appropriate output format
            match plan.output_format() {
                OutputFormat::Tbl => {
                    let gens = tbl_sources(plan.generation_plan(), scale_factor);
                    write_file(plan, num_threads, gens).await
                }
                OutputFormat::Csv => {
                    let gens = csv_sources(plan.generation_plan(), scale_factor);
                    write_file(plan, num_threads, gens).await
                }
                OutputFormat::Parquet => {
                    let gens = parquet_sources(plan.generation_plan(), scale_factor);
                    write_parquet(plan, num_threads, gens).await
                }
            }
        }
    };
}

define_run!(
    run_trip_plan,
    TripGenerator,
    TripTblSource,
    TripCsvSource,
    TripArrow
);

define_run!(
    run_building_plan,
    BuildingGenerator,
    BuildingTblSource,
    BuildingCsvSource,
    BuildingArrow
);

define_run!(
    run_vehicle_plan,
    VehicleGenerator,
    VehicleTblSource,
    VehicleCsvSource,
    VehicleArrow
);

define_run!(
    run_driver_plan,
    DriverGenerator,
    DriverTblSource,
    DriverCsvSource,
    DriverArrow
);

define_run!(
    run_customer_plan,
    CustomerGenerator,
    CustomerTblSource,
    CustomerCsvSource,
    CustomerArrow
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{GenerationPlan, DEFAULT_PARQUET_ROW_GROUP_BYTES};
    use object_store::memory::InMemory;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use object_store::ObjectStoreExt;
    use parquet::basic::Compression;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::time::timeout;

    /// Schedules a file with one chunk whose upload ends when `upload` has a
    /// permit, and counts the files that were generated and uploaded.
    async fn schedule_file(
        queue: &mut WorkerQueue,
        upload: &Arc<Semaphore>,
        generated: &Arc<AtomicUsize>,
        uploaded: &Arc<AtomicUsize>,
    ) -> io::Result<()> {
        let upload = Arc::clone(upload);
        let generated = Arc::clone(generated);
        let uploaded = Arc::clone(uploaded);
        queue
            .schedule(1, |_| async move {
                generated.fetch_add(1, Ordering::SeqCst);
                Ok(async move {
                    upload.acquire().await.unwrap().forget();
                    uploaded.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
                .boxed())
            })
            .await
    }

    #[tokio::test]
    async fn threads_generate_other_files_during_uploads() {
        let upload = Arc::new(Semaphore::new(0));
        let generated = Arc::new(AtomicUsize::new(0));
        let uploaded = Arc::new(AtomicUsize::new(0));
        let mut queue = WorkerQueue::new(2);

        // Two files upload without their threads, and two more use the threads
        for _ in 0..4 {
            let scheduled = schedule_file(&mut queue, &upload, &generated, &uploaded);
            timeout(Duration::from_secs(10), scheduled)
                .await
                .expect("a thread should be free")
                .unwrap();
        }

        // The fifth file has to wait until an upload is done
        {
            let scheduled = schedule_file(&mut queue, &upload, &generated, &uploaded);
            tokio::pin!(scheduled);
            assert!(timeout(Duration::from_millis(200), &mut scheduled)
                .await
                .is_err());
            upload.add_permits(1);
            timeout(Duration::from_secs(10), scheduled)
                .await
                .expect("a thread should be free")
                .unwrap();
        }

        // The run is done only when every upload is
        let mut done = tokio::spawn(queue.join_all());
        assert!(timeout(Duration::from_millis(200), &mut done)
            .await
            .is_err());
        upload.add_permits(4);
        done.await.unwrap().unwrap();
        assert_eq!(generated.load(Ordering::SeqCst), 5);
        assert_eq!(uploaded.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn failed_upload_fails_the_run() {
        let mut queue = WorkerQueue::new(2);
        queue
            .schedule(1, |_| async {
                Ok(async { Err(io::Error::other("upload failed")) }.boxed())
            })
            .await
            .unwrap();
        let err = queue.join_all().await.unwrap_err();
        assert_eq!(err.to_string(), "upload failed");
    }

    #[tokio::test]
    async fn plans_use_the_threads_that_are_left() {
        let mut queue = WorkerQueue::new(8);
        let (sender, mut threads) = tokio::sync::mpsc::unbounded_channel();
        for chunk_count in [5, 5] {
            let sender = sender.clone();
            queue
                .schedule(chunk_count, |num_threads| async move {
                    sender.send(num_threads).unwrap();
                    // Keep the threads until both plans are scheduled
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    Ok(future::ok(()).boxed())
                })
                .await
                .unwrap();
        }
        queue.join_all().await.unwrap();
        assert_eq!(threads.recv().await, Some(5));
        assert_eq!(threads.recv().await, Some(3));
    }

    #[tokio::test]
    async fn s3_files_are_generated_during_other_uploads() {
        let upload_time = Duration::from_secs(2);
        for format in [OutputFormat::Parquet, OutputFormat::Csv] {
            let config = ThrottleConfig {
                wait_put_per_call: upload_time,
                ..Default::default()
            };
            let store = Arc::new(ThrottledStore::new(InMemory::new(), config));
            let plan = |path: &str| {
                let location = OutputLocation::S3 {
                    uri: format!("s3://bucket/{path}"),
                    path: path.to_string(),
                    client: store.clone(),
                };
                let chunks = GenerationPlan::try_new(
                    Table::Driver,
                    format,
                    1.0,
                    None,
                    None,
                    DEFAULT_PARQUET_ROW_GROUP_BYTES,
                )
                .unwrap();
                OutputPlan::new(
                    Table::Driver,
                    1.0,
                    format,
                    Compression::SNAPPY,
                    location,
                    chunks,
                )
            };

            let runner = PlanRunner::new(vec![plan("a"), plan("b")], 1);
            runner.run().await.unwrap();

            // With one thread, the uploads only overlap if the second file is
            // generated during the first upload
            let a = store.head(&"a".into()).await.unwrap().last_modified;
            let b = store.head(&"b".into()).await.unwrap().last_modified;
            assert!((a - b).abs().to_std().unwrap() < upload_time);
        }
    }
}
