// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io::ErrorKind,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use engine_rocks::{RocksInMemoryFile, RocksSstIterator, RocksSstReader};
use engine_traits::{CF_DEFAULT, CF_WRITE, IterOptions, Iterator as EngineIterator, RefIterable};
use external_storage::{ExternalStorage, read_external_storage_into_file};
use futures::{io::AsyncReadExt, try_join};
use kvproto::{
    brpb::{BackupMeta, BackupMode, File, MetaFile, Schema},
    coprocessor::KeyRange,
};
use openssl::sha::sha256;
use protobuf::Message;
use serde_json::Value;
use tidb_query_common::{
    error::StorageError,
    storage::{self, IntervalRange, OwnedKvPairEntry, PointRange, Storage},
    util::convert_to_prefix_next,
};
use tidb_query_datatype::codec::table::{
    PREFIX_LEN, TABLE_PREFIX, decode_table_id, encode_row_key,
};
use tikv_util::{codec::number::NumberEncoder, time::Limiter};
use txn_types::{Key, TimeStamp, WriteRef, WriteType};

/// The metadata and record SST ranges of a BR full SQL backup.
pub(crate) struct Snapshot {
    pub tables: Vec<Table>,
    pub end_version: u64,
    pub legacy_collations: bool,
}

pub(crate) struct Table {
    pub database_name: String,
    pub table_name: String,
    pub table_info: Value,
    pub shards: Vec<Shard>,
}

/// BR creates one write SST and at most one default SST for a scan range.
#[derive(Clone, Debug)]
pub(crate) struct Shard {
    range: KeyRange,
    keyspace_prefix: Vec<u8>,
    end_version: u64,
    write: File,
    default: Option<File>,
}

#[derive(Default)]
struct RangeFiles {
    write: Option<File>,
    default: Option<File>,
}

impl Snapshot {
    pub(crate) async fn load(storage: &dyn ExternalStorage) -> Result<Self> {
        let mut bytes = Vec::new();
        storage
            .read("backupmeta")
            .read_to_end(&mut bytes)
            .await
            .context("read BR backupmeta")?;
        let mut metadata = BackupMeta::new();
        metadata
            .merge_from_bytes(&bytes)
            .context("decode BR backupmeta (an unencrypted backup is required)")?;
        ensure!(
            !metadata.get_is_raw_kv() && !metadata.get_is_txn_kv(),
            "BR backup must contain TiDB SQL table schemas"
        );
        ensure!(
            metadata.get_mode() == BackupMode::Scan && metadata.get_ranges().is_empty(),
            "BR backup must use scan mode"
        );
        let end_version = metadata.get_end_version();
        ensure!(
            end_version != 0
                && (metadata.get_start_version() == 0
                    || metadata.get_start_version() == end_version),
            "BR backup must be a full snapshot"
        );

        let mut schemas = metadata.take_schemas().into_vec();
        read_index(storage, metadata.take_schema_index(), |mut leaf| {
            schemas.extend(leaf.take_schemas().into_vec());
        })
        .await?;
        let mut files = metadata.take_files().into_vec();
        read_index(storage, metadata.take_file_index(), |mut leaf| {
            files.extend(leaf.take_data_files().into_vec());
        })
        .await?;

        let mut tables = Vec::new();
        let mut physical_tables = HashMap::new();
        for schema in schemas {
            let Some((table, physical_ids)) = parse_table(&schema)? else {
                continue;
            };
            for id in physical_ids {
                ensure!(
                    physical_tables.insert(id, tables.len()).is_none(),
                    "duplicate physical table ID {id} in BR backup"
                );
            }
            tables.push(table);
        }

        let mut ranges = BTreeMap::new();
        let mut object_names = HashSet::new();
        for mut file in files {
            let name = file.get_name().to_owned();
            validate_object_name(&name)?;
            ensure!(
                object_names.insert(name.clone()),
                "duplicate BR SST object {name}"
            );
            ensure!(
                (file.get_start_version() == 0 || file.get_start_version() == end_version)
                    && (file.get_end_version() == 0 || file.get_end_version() == end_version),
                "BR SST {name} has a different backup timestamp"
            );
            let start = file.take_start_key();
            let end = file.take_end_key();
            ensure!(start < end, "invalid range in BR SST {name}");
            let slot = ranges
                .entry((start, end))
                .or_insert_with(RangeFiles::default);
            let cf = file.get_cf();
            let target = match cf {
                CF_WRITE => &mut slot.write,
                CF_DEFAULT => &mut slot.default,
                // Older BR metadata can omit cf, but the filename still carries it.
                "" if name.ends_with("_write.sst") => &mut slot.write,
                "" if name.ends_with("_default.sst") => &mut slot.default,
                _ => bail!("unexpected column family {cf:?} in BR SST {name}"),
            };
            ensure!(
                target.replace(file).is_none(),
                "multiple BR SSTs for one column family in the range of {name}"
            );
        }

        for ((start, end), files) in ranges {
            let (keyspace_prefix, start) = strip_keyspace_prefix(&start);
            let end = end
                .strip_prefix(keyspace_prefix)
                .context("BR range crosses a keyspace boundary")?;
            let id = decode_table_id(start).context("decode BR SST physical table ID")?;
            let table_index = physical_tables
                .get(&id)
                .with_context(|| format!("BR SST has no schema for physical table ID {id}"))?;

            // Skip index ranges before downloading their SSTs and intersect split
            // boundaries with the physical table's record prefix.
            let mut record_start = encode_row_key(id, i64::MIN);
            record_start.truncate(PREFIX_LEN);
            let mut record_end = record_start.clone();
            convert_to_prefix_next(&mut record_end);
            let start = start.max(&record_start);
            let end = end.min(&record_end);
            if start >= end {
                continue;
            }

            let mut range = KeyRange::default();
            range.set_start(start.to_vec());
            range.set_end(end.to_vec());
            let shards = &mut tables[*table_index].shards;
            if let Some(previous) = shards.last() {
                ensure!(
                    previous.range.get_end() <= range.get_start(),
                    "overlapping BR record ranges for physical table ID {id}"
                );
            }
            shards.push(Shard {
                range,
                keyspace_prefix: keyspace_prefix.to_vec(),
                end_version,
                write: files.write.context("BR record range has no write SST")?,
                default: files.default,
            });
        }
        tables.sort_by(|left, right| {
            (&left.database_name, &left.table_name).cmp(&(&right.database_name, &right.table_name))
        });

        Ok(Self {
            tables,
            end_version,
            legacy_collations: metadata
                .get_new_collations_enabled()
                .eq_ignore_ascii_case("false"),
        })
    }
}

fn parse_table(schema: &Schema) -> Result<Option<(Table, Vec<i64>)>> {
    if schema.get_table().is_empty() {
        return Ok(None);
    }
    let table_info: Value =
        serde_json::from_slice(schema.get_table()).context("decode BR table schema")?;
    if table_info.is_null() || !table_info["view"].is_null() || !table_info["sequence"].is_null() {
        return Ok(None);
    }
    let database_info: Value =
        serde_json::from_slice(schema.get_db()).context("decode BR database schema")?;
    let database_name =
        schema_name(&database_info["db_name"]).context("missing BR database name")?;
    let table_name = schema_name(&table_info["name"]).context("missing BR table name")?;
    let id = table_info["id"].as_i64().context("missing BR table ID")?;
    let mut ids = vec![id];
    if let Some(definitions) = table_info["partition"]["definitions"].as_array() {
        for definition in definitions {
            ids.push(
                definition["id"]
                    .as_i64()
                    .context("missing BR partition ID")?,
            );
        }
    }
    Ok(Some((
        Table {
            database_name,
            table_name,
            table_info,
            shards: Vec::new(),
        },
        ids,
    )))
}

fn schema_name(value: &Value) -> Option<String> {
    value
        .as_str()
        .or_else(|| value["O"].as_str())
        .filter(|name| !name.is_empty())
        .map(ToOwned::to_owned)
}

async fn read_index(
    storage: &dyn ExternalStorage,
    root: MetaFile,
    mut visit: impl FnMut(MetaFile),
) -> Result<()> {
    let mut seen_names = HashSet::new();
    let mut pending = Vec::new();
    let mut node = root;
    loop {
        pending.extend(node.take_meta_files().into_vec().into_iter().rev());
        visit(node);
        let Some(reference) = pending.pop() else {
            return Ok(());
        };
        let name = reference.get_name();
        validate_object_name(name)?;
        ensure!(
            seen_names.insert(name.to_owned()),
            "repeated BR metafile reference {name}"
        );
        let mut bytes = Vec::new();
        storage
            .read(name)
            .read_to_end(&mut bytes)
            .await
            .with_context(|| format!("read BR metafile {name}"))?;
        ensure!(
            sha256(&bytes).as_slice() == reference.get_sha256(),
            "SHA-256 mismatch for BR metafile {name}"
        );
        node = MetaFile::new();
        node.merge_from_bytes(&bytes)
            .with_context(|| format!("decode BR metafile {name}"))?;
    }
}

fn validate_object_name(name: &str) -> Result<()> {
    ensure!(
        !name.contains(['\\', '\0'])
            && name
                .split('/')
                .all(|part| !part.is_empty() && part != "." && part != ".."),
        "invalid object path in BR metadata"
    );
    Ok(())
}

fn strip_keyspace_prefix(key: &[u8]) -> (&[u8], &[u8]) {
    // The API V2 transaction keyspace prefix consists of 'x' and a 3-byte ID.
    if key.starts_with(b"x")
        && key
            .get(4..)
            .is_some_and(|key| key.starts_with(TABLE_PREFIX))
    {
        key.split_at(4)
    } else {
        (&[], key)
    }
}

impl Shard {
    pub(crate) fn key_range(&self) -> KeyRange {
        self.range.clone()
    }

    pub(crate) fn input_bytes(&self) -> Result<u64> {
        self.write
            .get_size()
            .checked_add(self.default.as_ref().map_or(0, File::get_size))
            .context("SST range byte count overflow")
    }

    pub(crate) async fn download(&self, storage: &dyn ExternalStorage) -> Result<DownloadedShard> {
        let (write, default) = try_join!(download_sst(storage, &self.write), async {
            match &self.default {
                Some(file) => download_sst(storage, file).await.map(Some),
                None => Ok(None),
            }
        },)?;
        Ok(DownloadedShard {
            write,
            default,
            keyspace_prefix: self.keyspace_prefix.clone(),
            end_version: self.end_version.into(),
        })
    }
}

async fn download_sst(storage: &dyn ExternalStorage, file: &File) -> Result<RocksSstReader> {
    let name = file.get_name();
    // Bound how long a stalled object holds one of the range slots. The shared
    // reader uses a 2 MiB buffer and turns this floor into a per-read timeout.
    const MIN_SST_READ_SPEED: usize = 64 * 1024;
    const MAX_RETRIES: usize = 2;
    let sha = file.get_sha256();
    let limiter = Limiter::new(f64::INFINITY);
    let mut retries = 0;
    loop {
        // Each attempt owns its own memory environment so dropping a partial
        // download releases it before a new stream is opened.
        let mut output = RocksInMemoryFile::new("backup.sst")?;
        let result = read_external_storage_into_file(
            storage.read(name),
            &mut output,
            &limiter,
            file.get_size(),
            (!sha.is_empty()).then(|| sha.to_vec()),
            MIN_SST_READ_SPEED,
            None,
            None,
        )
        .await;
        if let Err(err) = result {
            if retries == MAX_RETRIES
                || !matches!(
                    err.kind(),
                    ErrorKind::TimedOut
                        | ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionAborted
                        | ErrorKind::BrokenPipe
                        | ErrorKind::UnexpectedEof
                )
            {
                return Err(err).with_context(|| format!("download BR SST {name} into memory"));
            }
            drop(output);
            retries += 1;
            log::warn!("Retry BR SST {name} ({retries}/{MAX_RETRIES}): {err}");
            tokio::time::sleep(Duration::from_millis(250 * retries as u64)).await;
            continue;
        }
        return output
            .finish()?
            .open_reader()
            .with_context(|| format!("open BR SST {name} (an unencrypted backup is required)"));
    }
}

pub(crate) struct DownloadedShard {
    write: RocksSstReader,
    default: Option<RocksSstReader>,
    keyspace_prefix: Vec<u8>,
    end_version: TimeStamp,
}

impl DownloadedShard {
    pub(crate) fn storage(&self) -> Result<ShardStorage<'_>> {
        Ok(ShardStorage {
            write: self.write.iter(IterOptions::default())?,
            default: self
                .default
                .as_ref()
                .map(|reader| reader.iter(IterOptions::default()))
                .transpose()?,
            keyspace_prefix: &self.keyspace_prefix,
            end_version: self.end_version,
            write_ready: false,
            default_ready: false,
            is_key_only: false,
            load_commit_ts: false,
            upper_bound: Vec::new(),
            default_key: Vec::new(),
            scanned_bytes: 0,
        })
    }
}

/// An offline coprocessor data source over one BR scan range.
pub(crate) struct ShardStorage<'a> {
    write: RocksSstIterator<'a>,
    default: Option<RocksSstIterator<'a>>,
    keyspace_prefix: &'a [u8],
    end_version: TimeStamp,
    write_ready: bool,
    default_ready: bool,
    is_key_only: bool,
    load_commit_ts: bool,
    upper_bound: Vec<u8>,
    default_key: Vec<u8>,
    scanned_bytes: usize,
}

impl ShardStorage<'_> {
    fn encode_bound(&self, key: &[u8]) -> Vec<u8> {
        let user_key = [self.keyspace_prefix, key].concat();
        keys::data_key(Key::from_raw(&user_key).as_encoded())
    }

    fn seek(
        &mut self,
        lower_inclusive: &[u8],
        upper_exclusive: &[u8],
        is_key_only: bool,
        load_commit_ts: bool,
    ) -> Result<()> {
        let lower = self.encode_bound(lower_inclusive);
        self.upper_bound = self.encode_bound(upper_exclusive);
        self.is_key_only = is_key_only;
        self.load_commit_ts = load_commit_ts;
        self.write_ready = self.write.seek(&lower)?;
        self.default_ready = match &mut self.default {
            Some(default) if !is_key_only => default.seek(&lower)?,
            _ => false,
        };
        Ok(())
    }

    fn next_record(&mut self) -> Result<Option<OwnedKvPairEntry>> {
        if !self.write_ready || self.write.key() >= self.upper_bound.as_slice() {
            return Ok(None);
        }

        let sst_key = self.write.key();
        let mvcc_key = sst_key
            .strip_prefix(keys::DATA_PREFIX_KEY)
            .context("BR SST key lacks the TiKV data prefix")?;
        let (encoded, commit_ts) = Key::split_on_ts_for(mvcc_key)?;
        let write = WriteRef::parse(self.write.value())?;
        // Full scan backups write exactly the latest visible Put per user key.
        ensure!(
            write.write_type == WriteType::Put && commit_ts <= self.end_version,
            "BR full snapshot SST contains an unexpected MVCC write"
        );

        let mut key = Key::from_encoded_slice(encoded).into_raw()?;
        ensure!(
            key.starts_with(self.keyspace_prefix),
            "BR SST key belongs to a different keyspace"
        );
        key.drain(..self.keyspace_prefix.len());

        let value = if self.is_key_only {
            Vec::new()
        } else if let Some(value) = write.short_value {
            value.to_vec()
        } else {
            let default = self
                .default
                .as_mut()
                .context("BR SST write requires a missing default SST")?;
            self.default_key.clear();
            self.default_key.extend_from_slice(keys::DATA_PREFIX_KEY);
            self.default_key.extend_from_slice(encoded);
            self.default_key
                .encode_u64_desc(write.start_ts.into_inner())?;
            if !self.default_ready || default.key() != self.default_key.as_slice() {
                self.default_ready = default.seek(&self.default_key)?;
            }
            ensure!(
                self.default_ready && default.key() == self.default_key.as_slice(),
                "BR SST write has no matching default value at start TS {}",
                write.start_ts
            );
            let value = default.value().to_vec();
            self.default_ready = default.next()?;
            value
        };
        self.write_ready = self.write.next()?;
        self.scanned_bytes += key.len() + value.len();
        Ok(Some(OwnedKvPairEntry {
            key,
            value,
            commit_ts: self.load_commit_ts.then(|| commit_ts.into_inner()),
        }))
    }
}

impl Storage for ShardStorage<'_> {
    type Statistics = ();

    fn begin_scan(
        &mut self,
        is_backward_scan: bool,
        is_key_only: bool,
        load_commit_ts: bool,
        range: IntervalRange,
    ) -> storage::Result<()> {
        if is_backward_scan {
            return Err(StorageError::from(anyhow!(
                "BR export requires forward scans"
            )));
        }
        self.seek(
            &range.lower_inclusive,
            &range.upper_exclusive,
            is_key_only,
            load_commit_ts,
        )
        .map_err(StorageError::from)
    }

    fn scan_next_entry(&mut self) -> storage::Result<Option<OwnedKvPairEntry>> {
        self.next_record().map_err(StorageError::from)
    }

    fn get_entry(
        &mut self,
        is_key_only: bool,
        load_commit_ts: bool,
        range: PointRange,
    ) -> storage::Result<Option<OwnedKvPairEntry>> {
        let mut upper = range.0.clone();
        upper.push(0);
        self.seek(&range.0, &upper, is_key_only, load_commit_ts)
            .map_err(StorageError::from)?;
        self.scan_next_entry()
    }

    fn met_uncacheable_data(&self) -> Option<bool> {
        Some(true)
    }

    fn collect_statistics(&mut self, _: &mut Self::Statistics) {}

    fn scanned_bytes(&self) -> usize {
        self.scanned_bytes
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, num::NonZeroUsize, path::Path, sync::Arc};

    use arrow_array::{Int64Array, StringArray};
    use engine_rocks::RocksSstWriterBuilder;
    use engine_traits::{SstWriter, SstWriterBuilder};
    use external_storage::LocalStorage;
    use iceberg::{
        io::FileIO,
        spec::{ManifestList, TableMetadata},
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use serde_json::json;
    use tempfile::TempDir;
    use tidb_query_datatype::{
        codec::{
            Datum, datum,
            table::{encode_common_handle, encode_row},
        },
        expr::EvalContext,
    };
    use txn_types::Write;

    use super::*;
    use crate::{ExportOptions, export_snapshot};

    #[test]
    fn exports_full_snapshot_with_inline_and_indexed_metadata() -> Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            for (prefix, indexed) in [(&b""[..], false), (&b"x\0\0\x03"[..], true)] {
                let backup = TempDir::new()?;
                let row_key = |id| -> Result<Vec<u8>> {
                    if indexed {
                        let handle = datum::encode_key(
                            &mut EvalContext::default(),
                            &[Datum::I64(id), Datum::I64(id + 10)],
                        )?;
                        Ok(encode_common_handle(102, &handle))
                    } else {
                        Ok(encode_row_key(102, id))
                    }
                };
                let short_key = row_key(1)?;
                let long_key = row_key(2)?;
                let long_text = "a".repeat(1024);
                let row_value = |text: &str| {
                    encode_row(
                        &mut EvalContext::default(),
                        vec![Datum::Bytes(text.as_bytes().to_vec())],
                        &[3],
                    )
                };
                let short_value = row_value("short")?;
                let long_value = row_value(&long_text)?;
                let scoped_key = |key: &[u8]| [prefix, key].concat();
                let sst_key = |key: &[u8], ts: u64| {
                    let encoded = Key::from_raw(&scoped_key(key)).append_ts(ts.into());
                    keys::data_key(encoded.as_encoded())
                };

                // BR builds integer-handle ranges from the full i64 bounds.
                // A bare record prefix followed by its prefix successor is
                // interpreted as a point lookup by the integer-handle scan.
                let mut start = encode_row_key(102, i64::MIN);
                let mut end = encode_row_key(102, i64::MAX);
                if indexed {
                    start.truncate(PREFIX_LEN);
                    end.truncate(PREFIX_LEN);
                }
                convert_to_prefix_next(&mut end);
                let start = scoped_key(&start);
                let end = scoped_key(&end);

                let short_write = Write::new(WriteType::Put, 11.into(), Some(short_value.clone()));
                let long_write = Write::new(WriteType::Put, 12.into(), None);
                let write = write_sst(
                    backup.path(),
                    CF_WRITE,
                    &start,
                    &end,
                    &[
                        (sst_key(&short_key, 21), short_write.as_ref().to_bytes()),
                        (sst_key(&long_key, 22), long_write.as_ref().to_bytes()),
                    ],
                )?;
                let default = write_sst(
                    backup.path(),
                    CF_DEFAULT,
                    &start,
                    &end,
                    &[(sst_key(&long_key, 12), long_value.clone())],
                )?;

                let mut schema = Schema::default();
                schema.set_db(br#"{"db_name":{"O":"database","L":"database"}}"#.to_vec());
                schema.set_table(test_table_schema(indexed)?);

                let mut meta = BackupMeta::default();
                meta.set_end_version(30);
                if indexed {
                    let mut leaf = MetaFile::default();
                    leaf.mut_schemas().push(schema);
                    let schema_index = write_index(backup.path(), "schema", leaf)?;
                    meta.set_schema_index(schema_index);

                    let mut leaf = MetaFile::default();
                    leaf.mut_data_files().push(write);
                    leaf.mut_data_files().push(default);
                    let file_index = write_index(backup.path(), "files", leaf)?;
                    meta.set_file_index(file_index);
                } else {
                    meta.mut_schemas().push(schema);
                    meta.mut_files().push(write);
                    meta.mut_files().push(default);
                }
                fs::write(backup.path().join("backupmeta"), meta.write_to_bytes()?)?;

                let storage = LocalStorage::new(backup.path())?;
                let snapshot = Snapshot::load(&storage).await?;
                assert_eq!(snapshot.end_version, 30);
                let table = &snapshot.tables[0];
                assert_eq!(table.database_name, "database");
                assert_eq!(table.table_name, "rows");
                assert_eq!(table.shards.len(), 1);
                let shard = &table.shards[0];
                let range = shard.key_range();
                let downloaded = shard.download(&storage).await?;
                let mut rows = downloaded.storage()?;
                rows.begin_scan(
                    false,
                    false,
                    true,
                    IntervalRange::from((range.get_start().to_vec(), range.get_end().to_vec())),
                )?;
                let short = rows.scan_next_entry()?.unwrap();
                assert_eq!(short.key, short_key);
                assert_eq!(short.value, short_value);
                assert_eq!(short.commit_ts, Some(21));
                let long = rows.scan_next_entry()?.unwrap();
                assert_eq!(long.key, long_key);
                assert_eq!(long.value, long_value);
                assert_eq!(long.commit_ts, Some(22));
                assert!(rows.scan_next_entry()?.is_none());

                let point = rows.get_entry(true, false, long_key.into())?.unwrap();
                assert!(point.value.is_empty());
                assert_eq!(point.commit_ts, None);

                let warehouse = backup.path().join("warehouse");
                let storage = Arc::new(storage);
                let exported = export_snapshot(
                    storage.clone(),
                    ExportOptions {
                        output: warehouse,
                        concurrency: NonZeroUsize::new(1).unwrap(),
                        database: None,
                        table: None,
                        columns: Vec::new(),
                        datetime_as_string: false,
                        sample_progress: false,
                    },
                )
                .await?;
                assert_eq!(exported.backup_end_version, 30);
                assert_eq!(exported.tables.len(), 1);
                let exported = &exported.tables[0];
                assert_eq!(exported.statistics.rows, 2);
                assert_eq!(exported.statistics.parquet_files, 1);

                let io = FileIO::new_with_fs();
                let metadata =
                    TableMetadata::read_from(&io, exported.metadata_file.as_deref().unwrap())
                        .await?;
                assert!(metadata.current_schema().field_by_name("message").is_some());
                let snapshot = metadata.current_snapshot().unwrap();
                let list = io.new_input(snapshot.manifest_list())?.read().await?;
                let list = ManifestList::parse_with_version(&list, metadata.format_version())?;
                let manifests = list.entries();
                assert_eq!(manifests.len(), 1);
                let manifest = manifests[0].load_manifest(&io).await?;
                let entries = manifest.entries();
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0].record_count(), 2);
                let parquet = io.new_input(entries[0].file_path())?.read().await?;
                let mut batches = ParquetRecordBatchReaderBuilder::try_new(parquet)?.build()?;
                let batch = batches.next().unwrap()?;
                assert!(batches.next().is_none());
                assert_eq!(batch.num_rows(), 2);
                let integers = |column| {
                    batch
                        .column_by_name(column)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                };
                assert_eq!(integers("id").values().as_ref(), &[1, 2]);
                if indexed {
                    assert_eq!(integers("tag").values().as_ref(), &[11, 12]);
                }
                let messages = batch
                    .column_by_name("message")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                assert_eq!(messages.value(0), "short");
                assert_eq!(messages.value(1), long_text);

                let noop = export_snapshot(
                    storage,
                    ExportOptions {
                        output: "noop://".into(),
                        concurrency: NonZeroUsize::new(1).unwrap(),
                        database: None,
                        table: None,
                        columns: Vec::new(),
                        datetime_as_string: false,
                        sample_progress: true,
                    },
                )
                .await?;
                assert!(noop.noop_output);
                assert_eq!(noop.tables.len(), 1);
                let summary = &noop.tables[0];
                assert!(summary.metadata_file.is_none());
                assert_eq!(summary.statistics.rows, exported.statistics.rows);
                assert_eq!(
                    summary.statistics.parquet_files,
                    exported.statistics.parquet_files
                );
                assert_eq!(
                    summary.statistics.parquet_bytes,
                    exported.statistics.parquet_bytes
                );
                let progress = noop.progress.last().unwrap();
                assert_eq!(progress.rows, summary.statistics.rows);
                assert_eq!(
                    progress.encoded_parquet_bytes,
                    summary.statistics.parquet_bytes
                );
            }
            Ok(())
        })
    }

    fn test_table_schema(common_handle: bool) -> Result<Vec<u8>> {
        let integer_pk = json!({
            "Tp": 8, "Flag": 3, "Flen": 20, "Decimal": 0, "Charset": "binary", "Collate": "binary",
        });
        let mut columns = vec![json!({
            "id": 1, "name": {"O": "id", "L": "id"}, "offset": 0, "type": integer_pk,
        })];
        if common_handle {
            columns.push(json!({
                "id": 2, "name": {"O": "tag", "L": "tag"}, "offset": 1, "type": integer_pk,
            }));
        }
        columns.push(json!({
            "id": 3, "name": {"O": "message", "L": "message"}, "offset": columns.len(),
            "type": {
                "Tp": 15, "Flag": 1, "Flen": 4096, "Decimal": 0,
                "Charset": "utf8mb4", "Collate": "utf8mb4_bin",
            },
        }));
        let indexes = if common_handle {
            json!([{
                "is_primary": true,
                "idx_cols": [{"offset": 0, "length": -1}, {"offset": 1, "length": -1}],
            }])
        } else {
            Value::Null
        };
        Ok(serde_json::to_vec(&json!({
            "id": 101, "name": {"O": "rows", "L": "rows"},
            "partition": {"enable": true, "definitions": [{"id": 102}]},
            "pk_is_handle": !common_handle,
            "is_common_handle": common_handle,
            "cols": columns,
            "index_info": indexes,
        }))?)
    }

    fn write_sst(
        directory: &Path,
        cf: &str,
        start: &[u8],
        end: &[u8],
        entries: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<File> {
        let name = format!("record_{cf}.sst");
        let path = directory.join(&name);
        let mut writer = RocksSstWriterBuilder::new()
            .set_cf(cf)
            .build(path.to_str().unwrap())?;
        for (key, value) in entries {
            writer.put(key, value)?;
        }
        writer.finish()?;
        let bytes = fs::read(path)?;
        let mut file = File::default();
        file.set_name(name);
        file.set_start_key(start.to_vec());
        file.set_end_key(end.to_vec());
        file.set_size(bytes.len() as u64);
        file.set_sha256(sha256(&bytes).to_vec());
        Ok(file)
    }

    fn write_index(directory: &Path, name: &str, leaf: MetaFile) -> Result<MetaFile> {
        let bytes = leaf.write_to_bytes()?;
        fs::write(directory.join(name), &bytes)?;
        let mut reference = File::default();
        reference.set_name(name.to_owned());
        reference.set_sha256(sha256(&bytes).to_vec());
        let mut root = MetaFile::default();
        root.mut_meta_files().push(reference);
        Ok(root)
    }
}
