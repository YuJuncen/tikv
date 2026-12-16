// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{Arc, atomic::Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::{
    Error, ErrorKind, Result,
    io::{
        FileMetadata, FileRead, FileWrite, InputFile, MemoryStorage, OutputFile, Storage,
        StorageConfig, StorageFactory,
    },
};
use serde::{Deserialize, Serialize};

use crate::Progress;

/// Keeps Iceberg metadata in memory and discards encoded Parquet payloads.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct NoopStorageFactory {
    #[serde(skip)]
    progress: Option<Arc<Progress>>,
}

impl NoopStorageFactory {
    pub(crate) fn new(progress: Option<Arc<Progress>>) -> Self {
        Self { progress }
    }
}

#[typetag::serde]
impl StorageFactory for NoopStorageFactory {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(NoopStorage {
            metadata: MemoryStorage::new(),
            progress: self.progress.clone(),
        }))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NoopStorage {
    metadata: MemoryStorage,
    #[serde(skip)]
    progress: Option<Arc<Progress>>,
}

#[async_trait]
#[typetag::serde]
impl Storage for NoopStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.metadata.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.metadata.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.metadata.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.metadata.reader(path).await
    }

    async fn write(&self, path: &str, bytes: Bytes) -> Result<()> {
        if path.ends_with(".parquet") {
            record_bytes(self.progress.as_deref(), bytes.len());
            return Ok(());
        }
        self.metadata.write(path, bytes).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        if path.ends_with(".parquet") {
            return Ok(Box::new(DiscardWriter {
                closed: false,
                progress: self.progress.clone(),
            }));
        }
        self.metadata.writer(path).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.metadata.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.metadata.delete_prefix(path).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        self.metadata.delete_stream(paths).await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.metadata.new_input(path)
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        // Point the handle at this storage so streaming Parquet writes are discarded.
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

struct DiscardWriter {
    closed: bool,
    progress: Option<Arc<Progress>>,
}

#[async_trait]
impl FileWrite for DiscardWriter {
    async fn write(&mut self, bytes: Bytes) -> Result<()> {
        if self.closed {
            return Err(closed_file());
        }
        record_bytes(self.progress.as_deref(), bytes.len());
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.closed, true) {
            return Err(closed_file());
        }
        Ok(())
    }
}

fn closed_file() -> Error {
    Error::new(ErrorKind::DataInvalid, "Parquet writer is already closed")
}

fn record_bytes(progress: Option<&Progress>, len: usize) {
    if let Some(progress) = progress {
        progress
            .encoded_parquet_bytes
            .fetch_add(len as u64, Ordering::Relaxed);
    }
}
