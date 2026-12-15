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

//! Parquet output format

use crate::statistics::WriteStatistics;
use arrow::datatypes::SchemaRef;
use futures::future::{self, BoxFuture};
use futures::{FutureExt, StreamExt};
use log::debug;
use parquet::arrow::arrow_writer::{compute_leaves, ArrowColumnChunk, ArrowRowGroupWriterFactory};
use parquet::arrow::ArrowSchemaConverter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use spatialbench_arrow::RecordBatchIterator;
use std::io;
use std::io::Write;
use std::sync::Arc;
use tokio::sync::mpsc::{Receiver, Sender};

/// Finalize a writer after all Parquet data has been written.
///
/// This is called from the async context (outside `spawn_blocking`) so
/// that implementations like [`S3Writer`](crate::s3_writer::S3Writer) can
/// `.await` their upload without competing with the tokio runtime for
/// threads — avoiding deadlocks under concurrent plans.
///
/// For local files and stdout the implementation is trivially synchronous.
pub trait AsyncFinalize: Write + Send + 'static {
    /// Whether async tasks send the data while row groups are encoded.
    const ASYNC_WRITES: bool = false;

    /// Finalize the writer and return the total bytes written.
    fn finalize(self) -> impl std::future::Future<Output = Result<usize, io::Error>> + Send;
}

/// The rest of the work on a file after its data is generated: writing what is
/// not written yet and waiting for the upload. It needs almost no CPU time.
pub type Completion = BoxFuture<'static, io::Result<()>>;

/// Converts a set of RecordBatchIterators into a Parquet file
///
/// Uses num_threads to generate the data in parallel
///
/// Note the input is an iterator of [`RecordBatchIterator`]; The batches
/// produced by each iterator is encoded as its own row group.
///
/// Returns when the last row group is encoded, so the caller can use the
/// threads for something else. The file is complete only after the returned
/// [`Completion`] is.
pub async fn generate_parquet<W: AsyncFinalize, I>(
    writer: W,
    iter_iter: I,
    num_threads: usize,
    parquet_compression: Compression,
) -> Result<Completion, io::Error>
where
    I: Iterator<Item: RecordBatchIterator> + 'static,
{
    debug!(
        "Generating Parquet with {num_threads} threads, using {parquet_compression} compression"
    );
    // Based on example in https://docs.rs/parquet/latest/parquet/arrow/arrow_writer/struct.ArrowColumnWriter.html
    let mut iter_iter = iter_iter.peekable();

    // get schema from the first iterator
    let Some(first_iter) = iter_iter.peek() else {
        return Ok(future::ok(()).boxed()); // no data shrug
    };
    let schema = Arc::clone(first_iter.schema());

    // Compute the parquet schema
    let writer_properties = WriterProperties::builder()
        .set_compression(parquet_compression)
        .build();
    let writer_properties = Arc::new(writer_properties);
    let parquet_schema = Arc::new(
        ArrowSchemaConverter::new()
            .with_coerce_types(writer_properties.coerce_types())
            .convert(&schema)
            .unwrap(),
    );

    let root_schema = parquet_schema.root_schema_ptr();
    let writer = SerializedFileWriter::new(writer, root_schema, Arc::clone(&writer_properties))
        .map_err(io::Error::from)?;
    let row_group_factory = Arc::new(ArrowRowGroupWriterFactory::new(
        &writer,
        Arc::clone(&schema),
    ));

    // create a stream that computes the data for each row group
    let mut row_group_stream = futures::stream::iter(iter_iter)
        .enumerate()
        .map(async |(row_group_index, iter)| {
            let row_group_factory = Arc::clone(&row_group_factory);
            let schema = Arc::clone(&schema);
            let encode = move || encode_row_group(row_group_factory, schema, row_group_index, iter);
            // run on a separate thread. Encoding takes seconds without an
            // await, so if it ran on every async thread, the uploads would
            // stop. Other output doesn't need the memory of extra threads.
            let task = if W::ASYNC_WRITES {
                tokio::task::spawn_blocking(encode)
            } else {
                tokio::task::spawn(async move { encode() })
            };
            task.await.expect("Inner task panicked")
        })
        .buffered(num_threads); // generate row groups in parallel

    let mut statistics = WriteStatistics::new("row groups");

    // A blocking task that writes the row groups to the file
    // done in a blocking task to avoid having a thread waiting on IO
    // Now, read each completed row group and write it to the file
    let (tx, mut rx): (
        Sender<Vec<ArrowColumnChunk>>,
        Receiver<Vec<ArrowColumnChunk>>,
    ) = tokio::sync::mpsc::channel(num_threads);
    let writer_task = tokio::task::spawn_blocking(move || {
        let mut writer = writer;

        while let Some(chunks) = rx.blocking_recv() {
            // Start row group
            let mut row_group_writer = writer.next_row_group().map_err(io::Error::from)?;

            // Slap the chunks into the row group
            for chunk in chunks {
                chunk
                    .append_to_row_group(&mut row_group_writer)
                    .map_err(io::Error::from)?;
            }
            row_group_writer.close().map_err(io::Error::from)?;
            statistics.increment_chunks(1);
        }
        let inner = writer.into_inner().map_err(io::Error::from)?;
        Ok((inner, statistics)) as Result<(W, WriteStatistics), io::Error>
    });

    // now, drive the input stream and send results to the writer task
    while let Some(chunks) = row_group_stream.next().await {
        // send the chunks to the writer task
        if let Err(e) = tx.send(chunks).await {
            debug!("Error sending chunks to writer: {e}");
            break; // stop early
        }
    }
    // signal the writer task that we are done
    drop(tx);

    Ok(async move {
        // Wait for the blocking writer task to return the underlying writer
        let (inner, mut statistics) = writer_task.await??;

        // Finalize in the async context so S3 uploads can .await without
        // competing for tokio runtime threads (prevents deadlock under
        // concurrent plans).
        let size = inner.finalize().await?;
        statistics.increment_bytes(size);

        Ok(())
    }
    .boxed())
}

/// Creates the data for a particular row group
///
/// Note at the moment it does not use multiple tasks/threads but it could
/// potentially encode multiple columns with different threads .
///
/// Returns an array of [`ArrowColumnChunk`]
/// `schema` must be the same schema the `row_group_factory` was built from, as
/// the leaf writers it creates are laid out according to that schema.
fn encode_row_group<I>(
    row_group_factory: Arc<ArrowRowGroupWriterFactory>,
    schema: SchemaRef,
    row_group_index: usize,
    iter: I,
) -> Vec<ArrowColumnChunk>
where
    I: RecordBatchIterator,
{
    // Create writers for each of the leaf columns
    let mut col_writers = row_group_factory
        .create_column_writers(row_group_index)
        .unwrap();

    // generate the data and send it to the tasks (via the sender channels)
    for batch in iter {
        let columns = batch.columns().iter();
        let col_writers = col_writers.iter_mut();
        let fields = schema.fields().iter();

        for ((col_writer, field), arr) in col_writers.zip(fields).zip(columns) {
            for leaves in compute_leaves(field.as_ref(), arr).unwrap() {
                col_writer.write(&leaves).unwrap();
            }
        }
    }
    // finish the writers and create the column chunks
    col_writers
        .into_iter()
        .map(|col_writer| col_writer.close().unwrap())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::RecordBatch;
    use spatialbench::generators::BuildingGenerator;
    use spatialbench_arrow::BuildingArrow;
    use std::sync::mpsc;
    use std::time::Duration;

    /// A writer that cannot write anything until the sender is dropped, and
    /// then reports its size.
    struct BlockedWriter {
        blocked: mpsc::Receiver<()>,
        size: usize,
        result: mpsc::Sender<usize>,
    }

    impl Write for BlockedWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let _ = self.blocked.recv();
            self.size += buf.len();
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl AsyncFinalize for BlockedWriter {
        const ASYNC_WRITES: bool = true;

        async fn finalize(self) -> Result<usize, io::Error> {
            self.result.send(self.size).unwrap();
            Ok(self.size)
        }
    }

    #[tokio::test]
    async fn generate_parquet_returns_before_the_data_is_written() {
        let (unblock, blocked) = mpsc::channel();
        let (result, size) = mpsc::channel();
        let writer = BlockedWriter {
            blocked,
            size: 0,
            result,
        };
        let sources = (1..=2).map(|part| BuildingArrow::new(BuildingGenerator::new(0.01, part, 2)));

        let generated = generate_parquet(writer, sources, 2, Compression::SNAPPY);
        let completion = tokio::time::timeout(Duration::from_secs(60), generated)
            .await
            .expect("encoding should not wait for the writer")
            .unwrap();
        assert!(size.try_recv().is_err());

        drop(unblock);
        completion.await.unwrap();
        assert!(size.try_recv().unwrap() > 0);
    }

    /// A source that waits for an async task before its first batch.
    struct WaitingSource {
        source: BuildingArrow,
        started: Option<tokio::sync::oneshot::Sender<()>>,
        answer: mpsc::Receiver<()>,
    }

    impl Iterator for WaitingSource {
        type Item = RecordBatch;

        fn next(&mut self) -> Option<RecordBatch> {
            if let Some(started) = self.started.take() {
                started.send(()).unwrap();
                self.answer
                    .recv_timeout(Duration::from_secs(10))
                    .expect("async tasks should run while a row group is encoded");
            }
            self.source.next()
        }
    }

    impl RecordBatchIterator for WaitingSource {
        fn schema(&self) -> &SchemaRef {
            self.source.schema()
        }
    }

    // This test has a single async thread
    #[tokio::test]
    async fn uploads_continue_while_row_groups_are_encoded() {
        let (_, blocked) = mpsc::channel();
        let (result, _size) = mpsc::channel();
        let writer = BlockedWriter {
            blocked,
            size: 0,
            result,
        };
        let (started, encoding) = tokio::sync::oneshot::channel();
        let (answer_sender, answer) = mpsc::channel();
        tokio::spawn(async move {
            encoding.await.unwrap();
            answer_sender.send(()).unwrap();
        });
        let source = WaitingSource {
            source: BuildingArrow::new(BuildingGenerator::new(1.0, 1, 1)),
            started: Some(started),
            answer,
        };
        let sources = std::iter::once(source);
        generate_parquet(writer, sources, 1, Compression::SNAPPY)
            .await
            .unwrap()
            .await
            .unwrap();
    }
}
