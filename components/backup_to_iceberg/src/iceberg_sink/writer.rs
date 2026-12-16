// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc};

use anyhow::Context;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use iceberg::{
    Catalog, CatalogBuilder, MemoryCatalog, NamespaceIdent, TableCreation,
    io::StorageFactory,
    memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder},
    spec::{DataFile, DataFileFormat, FormatVersion},
    table::Table,
    transaction::{ApplyTransactionAction, Transaction},
    writer::{
        IcebergWriter, IcebergWriterBuilder,
        base_writer::data_file_writer::{DataFileWriter, DataFileWriterBuilder},
        file_writer::{
            ParquetWriterBuilder,
            location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
            rolling_writer::RollingFileWriterBuilder,
        },
    },
};
use parquet::{basic::Compression, file::properties::WriterProperties};

use super::schema::IcebergSinkSchema;
use crate::{Result, TableStatistics};

const ROW_GROUP_ROWS: usize = 8192;

pub(crate) struct TableWriter {
    schema: Arc<IcebergSinkSchema>,
    catalog: MemoryCatalog,
    table: Table,
}

impl TableWriter {
    pub(crate) async fn new(
        storage_factory: Arc<dyn StorageFactory>,
        location: String,
        arrow: SchemaRef,
        database: &str,
        name: &str,
    ) -> Result<Self> {
        let schema = Arc::new(IcebergSinkSchema::new(arrow)?);
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(storage_factory)
            .load(
                "br-snapshot-export",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), location.clone())]),
            )
            .await?;
        let namespace = NamespaceIdent::new(database.to_owned());
        catalog.create_namespace(&namespace, HashMap::new()).await?;
        let table = catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name(name.to_owned())
                    .location(location)
                    .schema(schema.iceberg_schema())
                    .format_version(FormatVersion::V2)
                    .build(),
            )
            .await?;
        Ok(Self {
            schema,
            catalog,
            table,
        })
    }

    pub(crate) fn shard(&self, index: usize) -> ShardWriter {
        ShardWriter {
            schema: self.schema.clone(),
            table: self.table.clone(),
            prefix: format!("shard-{index:08}"),
            writer: None,
        }
    }

    pub(crate) async fn publish(self, files: Vec<DataFile>) -> Result<(String, TableStatistics)> {
        let mut stats = TableStatistics {
            parquet_files: files.len(),
            ..TableStatistics::default()
        };
        for file in &files {
            stats.rows = stats
                .rows
                .checked_add(file.record_count())
                .context("row count overflow")?;
            stats.parquet_bytes = stats
                .parquet_bytes
                .checked_add(file.file_size_in_bytes())
                .context("Parquet byte count overflow")?;
        }
        let table = if files.is_empty() {
            self.table
        } else {
            let transaction = Transaction::new(&self.table);
            transaction
                .fast_append()
                .with_check_duplicate(false)
                .add_data_files(files)
                .apply(transaction)?
                .commit(&self.catalog)
                .await
                .context("commit the initial Iceberg append")?
        };
        Ok((table.metadata_location_result()?.to_owned(), stats))
    }
}

type DataWriter =
    DataFileWriter<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

pub(crate) struct ShardWriter {
    schema: Arc<IcebergSinkSchema>,
    table: Table,
    prefix: String,
    writer: Option<DataWriter>,
}

impl ShardWriter {
    pub(crate) async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let batch = self.schema.lower_batch(&batch)?;
        if self.writer.is_none() {
            let props = WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
                .build();
            let builder =
                ParquetWriterBuilder::new(props, self.table.metadata().current_schema().clone());
            let rolling = RollingFileWriterBuilder::new_with_default_file_size(
                builder,
                self.table.file_io().clone(),
                DefaultLocationGenerator::new(self.table.metadata())?,
                DefaultFileNameGenerator::new(self.prefix.clone(), None, DataFileFormat::Parquet),
            );
            self.writer = Some(DataFileWriterBuilder::new(rolling).build(None).await?);
        }
        self.writer
            .as_mut()
            .unwrap()
            .write(batch)
            .await
            .context("write Parquet batch")
    }

    pub(crate) async fn finish(self) -> Result<Vec<DataFile>> {
        match self.writer {
            Some(mut writer) => writer.close().await.context("close Iceberg data files"),
            None => Ok(Vec::new()),
        }
    }
}
