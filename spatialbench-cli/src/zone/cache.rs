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

//! Local disk cache for the zone source files.
//!
//! The zone table is built from about 3 GB of Parquet files on Hugging Face.
//! Their URLs name a fixed commit, so the files never change. Each file is
//! downloaded once to `<cache dir>/<path in the URL>` and read from disk after
//! that, by later runs and by every `--part`. The path holds the commit, so a
//! new commit downloads new files.
//!
//! A download goes to a temporary file that is renamed into place only after
//! every byte has arrived, so a partial download is never used. One process
//! downloads at a time. Others that need the files wait for it and then read
//! its copy, so parallel `--part` runs do not each download 3 GB.

use anyhow::{ensure, Result};
use futures::{StreamExt, TryStreamExt};
use log::info;
use object_store::{path::Path as ObjectPath, ObjectStore, ObjectStoreExt};
use std::path::{Path, PathBuf};
use tokio::io::AsyncWriteExt;

/// Bytes fetched by one range request, small enough for a request to finish
/// well within the HTTP client's 30 second timeout.
const CHUNK_BYTES: u64 = 16 * 1024 * 1024;

/// Range requests in flight for each file.
const CHUNKS_IN_FLIGHT: usize = 4;

/// Returns the cache directory, `spatialbench` in the system's temporary
/// directory, where `TMPDIR` can change its location.
///
/// The system may delete the files there, for example on a reboot. The next
/// run then downloads them again.
pub fn cache_dir() -> PathBuf {
    std::env::temp_dir().join("spatialbench")
}

/// Returns the local copy of each file in `locations`, in the same order,
/// downloading from `store` the files that are not in `dir` yet.
pub async fn cached_files(
    store: &dyn ObjectStore,
    locations: &[ObjectPath],
    dir: &Path,
) -> Result<Vec<PathBuf>> {
    let files: Vec<_> = locations.iter().map(|l| dir.join(l.as_ref())).collect();
    if files.iter().all(|file| file.exists()) {
        return Ok(files);
    }

    let _lock = lock_downloads(dir).await?;
    futures::future::try_join_all(locations.iter().zip(&files).map(
        |(location, file)| async move {
            // Another process may have downloaded it while this one waited.
            if !file.exists() {
                let size = store.head(location).await?.size;
                download(store, location, size, file, CHUNK_BYTES).await?;
            }
            anyhow::Ok(())
        },
    ))
    .await?;
    Ok(files)
}

/// Waits until no other process is downloading to `dir`. The lock is held until
/// the returned file is dropped or the process exits.
async fn lock_downloads(dir: &Path) -> Result<std::fs::File> {
    tokio::fs::create_dir_all(dir).await?;
    let file = std::fs::File::create(dir.join("download.lock"))?;
    tokio::task::spawn_blocking(move || {
        file.lock()?;
        Ok(file)
    })
    .await?
}

/// Downloads the `size` bytes of `location` to `file`, in range requests of
/// `chunk_bytes`.
async fn download(
    store: &dyn ObjectStore,
    location: &ObjectPath,
    size: u64,
    file: &Path,
    chunk_bytes: u64,
) -> Result<()> {
    info!(
        "Downloading {location} ({size} bytes) to {}",
        file.display()
    );
    if let Some(dir) = file.parent() {
        tokio::fs::create_dir_all(dir).await?;
    }

    // The download lock makes this the only writer. A file left by a run that
    // was killed is overwritten.
    let temp = file.with_extension("download");
    match write_ranges(store, location, size, &temp, chunk_bytes).await {
        Ok(()) => Ok(tokio::fs::rename(&temp, file).await?),
        Err(e) => {
            let _ = tokio::fs::remove_file(&temp).await;
            Err(e)
        }
    }
}

/// Writes the `size` bytes of `location` to `temp` and syncs it to disk.
async fn write_ranges(
    store: &dyn ObjectStore,
    location: &ObjectPath,
    size: u64,
    temp: &Path,
    chunk_bytes: u64,
) -> Result<()> {
    let mut out = tokio::fs::File::create(temp).await?;
    let mut chunks = futures::stream::iter((0..size).step_by(chunk_bytes as usize))
        .map(|start| store.get_range(location, start..size.min(start + chunk_bytes)))
        .buffered(CHUNKS_IN_FLIGHT);
    let mut written = 0;
    while let Some(chunk) = chunks.try_next().await? {
        out.write_all(&chunk).await?;
        written += chunk.len() as u64;
    }
    ensure!(
        written == size,
        "Downloaded {written} of {size} bytes of {location}"
    );
    out.flush().await?;
    out.sync_all().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    const LOCATION: &str = "commit/part-0.parquet";

    async fn store_with(bytes: &[u8]) -> InMemory {
        let store = InMemory::new();
        store
            .put(&ObjectPath::from(LOCATION), bytes.to_vec().into())
            .await
            .unwrap();
        store
    }

    fn file_names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn download_writes_every_chunk_in_order() {
        let bytes: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        let store = store_with(&bytes).await;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(LOCATION);

        // 7 does not divide 1000, so the last chunk is short.
        download(&store, &ObjectPath::from(LOCATION), 1000, &file, 7)
            .await
            .unwrap();

        assert_eq!(std::fs::read(&file).unwrap(), bytes);
        assert_eq!(file_names(&dir.path().join("commit")), ["part-0.parquet"]);
    }

    #[tokio::test]
    async fn short_download_leaves_no_file() {
        let store = store_with(&[1; 100]).await;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(LOCATION);

        // The store holds 5 bytes fewer than expected, as in a cut connection.
        let result = download(&store, &ObjectPath::from(LOCATION), 105, &file, 7).await;

        assert!(result.is_err());
        assert!(file_names(&dir.path().join("commit")).is_empty());
    }

    #[tokio::test]
    async fn cached_files_are_keyed_by_path_and_reused() {
        let store = store_with(b"zones").await;
        let dir = tempfile::tempdir().unwrap();
        let locations = [ObjectPath::from(LOCATION)];

        let files = cached_files(&store, &locations, dir.path()).await.unwrap();
        assert_eq!(files, [dir.path().join("commit").join("part-0.parquet")]);

        // A second call reads nothing from the store.
        let again = cached_files(&InMemory::new(), &locations, dir.path())
            .await
            .unwrap();
        assert_eq!(again, files);
        assert_eq!(std::fs::read(&files[0]).unwrap(), b"zones");
    }

    #[tokio::test]
    async fn waits_for_a_running_download_and_uses_its_files() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(LOCATION);
        let locations = [ObjectPath::from(LOCATION)];
        let lock = lock_downloads(dir.path()).await.unwrap();

        // The store is empty, so a download would fail.
        let store = InMemory::new();
        let files = cached_files(&store, &locations, dir.path());
        tokio::pin!(files);
        let wait = std::time::Duration::from_millis(200);
        assert!(tokio::time::timeout(wait, &mut files).await.is_err());

        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, b"zones").unwrap();
        drop(lock);
        assert_eq!(files.await.unwrap(), [file]);
    }
}
