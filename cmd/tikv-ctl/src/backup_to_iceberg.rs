// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{num::NonZeroUsize, path::PathBuf};

use anyhow::{Context, Result, bail, ensure};
use backup_to_iceberg::{ExportOptions, export_snapshot};
use clap::Args;
use external_storage::{BackendConfig, create_storage, make_local_backend, make_s3_backend};
use kvproto::brpb::{S3, StorageBackend};
use percent_encoding::percent_decode_str;
use protobuf::Message;
use url::Url;

#[derive(Args)]
pub struct BackupToIcebergArgs {
    /// Plaintext BR snapshot directory or local://, file://, or s3:// URI.
    #[clap(
        long,
        required_unless_present = "storage-base64",
        conflicts_with = "storage-base64"
    )]
    storage: Option<String>,

    /// Base64-encoded BR StorageBackend protobuf.
    #[clap(long)]
    storage_base64: Option<String>,

    /// AWS region for an s3:// snapshot URI. Defaults to the SDK region chain.
    #[clap(long)]
    s3_region: Option<String>,

    /// New local Iceberg directory, or noop:// to benchmark encoding without
    /// saving files.
    #[clap(long)]
    output: PathBuf,

    /// Maximum number of SST ranges to process concurrently.
    #[clap(long, default_value = "4")]
    concurrency: NonZeroUsize,

    /// Export only this database.
    #[clap(long)]
    database: Option<String>,

    /// Export only tables with this name.
    #[clap(long)]
    table: Option<String>,

    /// Export only these columns, in TiDB schema order. Requires one selected
    /// table.
    #[clap(long, value_delimiter = ',')]
    columns: Vec<String>,

    /// Write DATE, DATETIME and UTC TIMESTAMP as text, preserving TiDB zero
    /// dates.
    #[clap(long)]
    datetime_as_string: bool,

    /// Include one-second row and encoded-byte samples in the noop:// benchmark
    /// summary.
    #[clap(long)]
    sample_progress: bool,
}

impl BackupToIcebergArgs {
    pub fn run(self) -> Result<()> {
        let backend = match (self.storage, self.storage_base64) {
            (Some(uri), None) => parse_storage(&uri, self.s3_region)?,
            (None, Some(encoded)) => {
                let bytes = base64::decode(encoded).context("decode --storage-base64")?;
                let mut backend = StorageBackend::new();
                backend
                    .merge_from_bytes(&bytes)
                    .context("decode BR StorageBackend protobuf")?;
                backend
            }
            _ => bail!("supply exactly one of --storage or --storage-base64"),
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .context("create backup export runtime")?;
        let summary = runtime.block_on(async {
            let storage = create_storage(&backend, BackendConfig::default())
                .context("open BR backup storage")?;
            export_snapshot(
                storage.into(),
                ExportOptions {
                    output: self.output,
                    concurrency: self.concurrency,
                    database: self.database,
                    table: self.table,
                    columns: self.columns,
                    datetime_as_string: self.datetime_as_string,
                    sample_progress: self.sample_progress,
                },
            )
            .await
        })?;
        println!("{}", serde_json::to_string_pretty(&summary)?);
        Ok(())
    }
}

fn parse_storage(storage: &str, region: Option<String>) -> Result<StorageBackend> {
    let path = if let Some(path) = storage.strip_prefix("local://") {
        let path = percent_decode_str(path).decode_utf8()?.into_owned();
        PathBuf::from(path)
    } else if storage.starts_with("file://") {
        Url::parse(storage)?
            .to_file_path()
            .map_err(|_| anyhow::anyhow!("invalid local file URL"))?
    } else if storage.contains("://") {
        let uri = Url::parse(storage).context("parse backup storage URI")?;
        ensure!(
            uri.scheme() == "s3",
            "unsupported --storage URI scheme {}",
            uri.scheme()
        );
        ensure!(
            uri.username().is_empty()
                && uri.password().is_none()
                && uri.port().is_none()
                && uri.query().is_none()
                && uri.fragment().is_none(),
            "use a plain S3 bucket and prefix, or pass --storage-base64 for backend options"
        );
        let mut s3 = S3::new();
        s3.set_bucket(uri.host_str().context("S3 bucket is required")?.to_owned());
        s3.set_prefix(
            percent_decode_str(uri.path().trim_matches('/'))
                .decode_utf8()?
                .into_owned(),
        );
        s3.set_region(region.unwrap_or_default());
        return Ok(make_s3_backend(s3));
    } else {
        PathBuf::from(storage)
    };
    ensure!(region.is_none(), "--s3-region requires an s3:// backup URI");
    Ok(make_local_backend(&path))
}
