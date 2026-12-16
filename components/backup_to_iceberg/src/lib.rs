// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Export SQL tables from a BR full snapshot as Iceberg tables.

use std::{
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, ensure};
use external_storage::ExternalStorage;
use iceberg::io::{LocalFsStorageFactory, StorageFactory};
use serde::Serialize;
use tokio::task::JoinSet;

mod error;
mod iceberg_sink;
mod scan;
mod schema;
mod source;
mod type_codec;

use iceberg_sink::{NoopStorageFactory, TableWriter};
use schema::Schemas;
use source::{Snapshot, Table};

type Error = anyhow::Error;
type Result<T> = anyhow::Result<T>;

/// Select tables and control the number of concurrently open SST pairs.
pub struct ExportOptions {
    pub output: PathBuf,
    pub concurrency: NonZeroUsize,
    pub database: Option<String>,
    pub table: Option<String>,
    pub columns: Vec<String>,
    pub datetime_as_string: bool,
    pub sample_progress: bool,
}

/// Export measurements include reading SSTs and committing Iceberg metadata.
#[derive(Debug, Serialize)]
pub struct ExportSummary {
    pub backup_end_version: u64,
    pub metadata_seconds: f64,
    pub elapsed_seconds: f64,
    pub noop_output: bool,
    pub tables: Vec<TableSummary>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub progress: Vec<ProgressSample>,
}

/// Cumulative counters sampled once per second during a benchmark.
#[derive(Debug, Serialize)]
pub struct ProgressSample {
    pub unix_seconds: f64,
    pub elapsed_seconds: f64,
    pub rows: u64,
    pub encoded_parquet_bytes: u64,
}

#[derive(Debug, Default)]
struct Progress {
    rows: AtomicU64,
    encoded_parquet_bytes: AtomicU64,
    samples: Mutex<Vec<ProgressSample>>,
}

impl Progress {
    fn snapshot(&self, start: Instant) {
        let sample = ProgressSample {
            unix_seconds: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs_f64(),
            elapsed_seconds: start.elapsed().as_secs_f64(),
            rows: self.rows.load(Ordering::Relaxed),
            encoded_parquet_bytes: self.encoded_parquet_bytes.load(Ordering::Relaxed),
        };
        self.samples.lock().unwrap().push(sample);
    }
}

#[derive(Debug, Serialize)]
pub struct TableSummary {
    pub database: String,
    pub table: String,
    pub shard_count: usize,
    pub input_bytes: u64,
    pub elapsed_seconds: f64,
    pub metadata_file: Option<String>,
    #[serde(flatten)]
    pub statistics: TableStatistics,
}

#[derive(Debug, Default, Serialize)]
pub struct TableStatistics {
    pub rows: u64,
    pub parquet_files: usize,
    pub parquet_bytes: u64,
}

/// Export into a new warehouse directory or measure encoding into `noop://`.
/// A warehouse export returns the committed Iceberg metadata paths.
pub async fn export_snapshot(
    storage: Arc<dyn ExternalStorage>,
    options: ExportOptions,
) -> Result<ExportSummary> {
    let start = Instant::now();
    let snapshot = Snapshot::load(storage.as_ref()).await?;
    let metadata_seconds = start.elapsed().as_secs_f64();
    let tables: Vec<_> = snapshot
        .tables
        .into_iter()
        .filter(|table| {
            options
                .database
                .as_deref()
                .is_none_or(|db| table.database_name.eq_ignore_ascii_case(db))
                && options
                    .table
                    .as_deref()
                    .is_none_or(|name| table.table_name.eq_ignore_ascii_case(name))
        })
        .collect();
    ensure!(
        !tables.is_empty(),
        "no matching SQL tables in the BR backup"
    );
    ensure!(
        options.columns.is_empty() || tables.len() == 1,
        "column selection requires exactly one table"
    );

    let schemas = tables
        .iter()
        .map(|table| {
            Schemas::new(
                table,
                &options.columns,
                snapshot.legacy_collations,
                options.datetime_as_string,
            )
            .with_context(|| {
                format!(
                    "prepare schema for {}.{}",
                    table.database_name, table.table_name
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let noop_output = matches!(options.output.to_str(), Some("noop://" | "noop:///"));
    ensure!(
        !options.sample_progress || noop_output,
        "progress sampling requires --output noop://"
    );
    let output = if noop_output {
        Output::Noop
    } else {
        Output::Warehouse(create_output_directory(&options.output).await?)
    };
    let progress = options
        .sample_progress
        .then(|| Arc::new(Progress::default()));
    let mut sampler = JoinSet::<()>::new();
    if let Some(progress) = progress.clone() {
        progress.snapshot(start);
        sampler.spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(1));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            timer.tick().await;
            loop {
                timer.tick().await;
                progress.snapshot(start);
            }
        });
    }

    let mut summaries = Vec::with_capacity(tables.len());
    for (table, schema) in tables.into_iter().zip(schemas) {
        let name = format!("{}.{}", table.database_name, table.table_name);
        match export_table(
            storage.clone(),
            &options,
            &output,
            table,
            schema,
            progress.clone(),
        )
        .await
        {
            Ok(summary) => summaries.push(summary),
            Err(err) => {
                let err = err.context(format!("export {name} into {}", options.output.display()));
                if let Output::Warehouse(path) = &output {
                    if let Err(cleanup) = tokio::fs::remove_dir_all(path).await {
                        return Err(err.context(format!("clean up failed export: {cleanup}")));
                    }
                }
                return Err(err);
            }
        }
    }
    sampler.shutdown().await;
    let progress = progress.map_or_else(Vec::new, |progress| {
        progress.snapshot(start);
        std::mem::take(&mut *progress.samples.lock().unwrap())
    });
    Ok(ExportSummary {
        backup_end_version: snapshot.end_version,
        metadata_seconds,
        elapsed_seconds: start.elapsed().as_secs_f64(),
        noop_output,
        tables: summaries,
        progress,
    })
}

enum Output {
    Warehouse(PathBuf),
    Noop,
}

async fn create_output_directory(output: &Path) -> Result<PathBuf> {
    let name = output
        .file_name()
        .context("output must name a new directory")?;
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let output = tokio::fs::canonicalize(parent)
        .await
        .with_context(|| format!("resolve output parent {}", parent.display()))?
        .join(name);
    ensure!(output.to_str().is_some(), "output path is not valid UTF-8");
    tokio::fs::create_dir(&output)
        .await
        .with_context(|| format!("create new output directory {}", output.display()))?;
    Ok(output)
}

async fn export_table(
    storage: Arc<dyn ExternalStorage>,
    options: &ExportOptions,
    output: &Output,
    table: Table,
    schema: Schemas,
    progress: Option<Arc<Progress>>,
) -> Result<TableSummary> {
    let start = Instant::now();
    let input_bytes = table.shards.iter().try_fold(0u64, |bytes, shard| {
        bytes
            .checked_add(shard.input_bytes()?)
            .context("SST byte count overflow")
    })?;
    let shard_count = table.shards.len();
    let schema = Arc::new(schema);
    let database_path = path_component(&table.database_name);
    let table_path = path_component(&table.table_name);
    let (factory, location): (Arc<dyn StorageFactory>, String) = match output {
        Output::Warehouse(path) => (
            Arc::new(LocalFsStorageFactory),
            path.join(database_path)
                .join(table_path)
                .to_str()
                .unwrap()
                .to_owned(),
        ),
        Output::Noop => (
            Arc::new(NoopStorageFactory::new(progress.clone())),
            format!("noop:///{database_path}/{table_path}"),
        ),
    };
    let writer = TableWriter::new(
        factory,
        location,
        schema.arrow.clone(),
        &table.database_name,
        &table.table_name,
    )
    .await?;

    let mut tasks = JoinSet::new();
    let mut files = Vec::new();
    for (index, shard) in table.shards.into_iter().enumerate() {
        if tasks.len() >= options.concurrency.get() {
            collect_shard(&mut tasks, &mut files).await?;
        }
        let schema = schema.clone();
        let storage = storage.clone();
        let mut writer = writer.shard(index);
        let progress = progress.clone();
        tasks.spawn(async move {
            let downloaded = shard.download(storage.as_ref()).await?;
            scan::export_shard(
                &shard,
                downloaded,
                &schema,
                &mut writer,
                progress.as_deref(),
            )
            .await?;
            writer.finish().await
        });
    }
    while !tasks.is_empty() {
        collect_shard(&mut tasks, &mut files).await?;
    }
    let (metadata_file, statistics) = writer.publish(files).await?;
    Ok(TableSummary {
        database: table.database_name,
        table: table.table_name,
        shard_count,
        input_bytes,
        elapsed_seconds: start.elapsed().as_secs_f64(),
        metadata_file: matches!(output, Output::Warehouse(_)).then_some(metadata_file),
        statistics,
    })
}

async fn collect_shard(
    tasks: &mut JoinSet<Result<Vec<iceberg::spec::DataFile>>>,
    files: &mut Vec<iceberg::spec::DataFile>,
) -> Result<()> {
    let result = tasks.join_next().await.context("no active export range")?;
    match result.map_err(Error::from).and_then(|result| result) {
        Ok(data_files) => {
            files.extend(data_files);
            Ok(())
        }
        Err(err) => {
            tasks.shutdown().await;
            Err(err)
        }
    }
}

/// Keep ordinary SQL names readable and escape characters that can affect
/// Iceberg's path handling. Encoding is injective on a case-sensitive volume.
fn path_component(name: &str) -> String {
    use std::fmt::Write;

    let mut encoded = String::new();
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' {
            encoded.push(char::from(byte));
        } else {
            write!(encoded, "%{byte:02X}").unwrap();
        }
    }
    encoded
}
