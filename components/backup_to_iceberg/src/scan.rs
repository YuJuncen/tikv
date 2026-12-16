// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{Arc, atomic::Ordering};

use anyhow::{Context, anyhow, ensure};
use api_version::ApiV1;
use arrow_array::RecordBatch;
use tidb_query_datatype::{
    codec::data_type::LogicalRows,
    expr::{EvalConfig, EvalContext},
};
use tidb_query_executors::{
    BatchTableScanExecutor,
    interface::{BatchExecIsDrain, BatchExecutor},
};

use crate::{
    Progress, Result,
    iceberg_sink::ShardWriter,
    schema::Schemas,
    source::{DownloadedShard, Shard},
};

const BATCH_ROWS: usize = 1024;

pub(crate) async fn export_shard(
    shard: &Shard,
    downloaded: DownloadedShard,
    schemas: &Schemas,
    writer: &mut ShardWriter,
    progress: Option<&Progress>,
) -> Result<()> {
    let config = Arc::new(EvalConfig::default());
    let mut ctx = EvalContext::new(config.clone());
    let mut executor = BatchTableScanExecutor::<_, ApiV1>::new(
        downloaded.storage()?,
        config,
        schemas.scan_columns.clone(),
        vec![shard.key_range()],
        schemas.primary_column_ids.clone(),
        false,
        false,
        schemas.primary_prefix_column_ids.clone(),
    )
    .map_err(|err| anyhow!("build table scan executor: {err}"))?;
    let mut builders: Vec<_> = schemas
        .codecs
        .iter()
        .map(|(_, codec)| codec(BATCH_ROWS))
        .collect();

    loop {
        let mut batch = executor.next_batch(BATCH_ROWS).await;
        let status = batch
            .is_drained
            .map_err(|err| anyhow!("scan BR table rows: {err}"))?;
        ensure!(
            status != BatchExecIsDrain::PagingDrain,
            "unexpected paging boundary in export"
        );
        if !batch.logical_rows.is_empty() {
            let logical_rows = LogicalRows::from_slice(&batch.logical_rows);
            let mut columns = Vec::with_capacity(builders.len());
            for ((offset, _), builder) in schemas.codecs.iter().zip(&mut builders) {
                let column = &mut batch.physical_columns.as_mut_slice()[*offset];
                column
                    .ensure_decoded(&mut ctx, &executor.schema()[*offset], logical_rows)
                    .map_err(|err| {
                        anyhow!(
                            "decode column {}: {err}",
                            schemas.scan_columns[*offset].get_column_id()
                        )
                    })?;
                builder.append(&batch.logical_rows, column.decoded())?;
                columns.push(builder.finish());
            }
            let arrow = RecordBatch::try_new(schemas.arrow.clone(), columns)
                .context("build Arrow record batch")?;
            let rows = arrow.num_rows() as u64;
            writer.write(arrow).await?;
            if let Some(progress) = progress {
                progress.rows.fetch_add(rows, Ordering::Relaxed);
            }
        }
        if status == BatchExecIsDrain::Drain {
            return Ok(());
        }
    }
}
