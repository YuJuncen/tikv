# Export a BR snapshot to Iceberg

`tikv-ctl export-backup-to-iceberg` reads an unencrypted BR full SQL snapshot
and creates a local Iceberg v2 warehouse. It reads both inline and indexed
`backupmeta` and does not need a running TiDB cluster.

```sh
tikv-ctl export-backup-to-iceberg \
  --storage s3://backup-bucket/snapshot --s3-region us-west-2 \
  --output /data/iceberg --concurrency 8
```

A local directory also works for `--storage`. Use `--storage-base64` with a BR
`StorageBackend` protobuf for storage endpoints that need additional options.
The output directory must be new and its parent must exist. The exporter streams
each active range's write and default SSTs into RocksDB's in-memory environment.
Memory for that range is released when its scan ends. Set `--database`, `--table`,
or `--columns` to select data. Use `--datetime-as-string` for tables with TiDB
zero dates. This writes DATE, DATETIME and UTC TIMESTAMP as text using TiDB's
format and fractional precision.

The JSON summary lists the current metadata file for each table. Use this file
to register the table in an Iceberg catalog that can access the output path.
The summary also reports SST bytes read, Parquet bytes and files written, row
counts, and elapsed time. Input bytes count SSTs for record ranges, excluding
secondary-index ranges.

For a CPU or I/O comparison, use `--output noop://`. It runs the same Snappy
Parquet encoder and constructs Iceberg metadata in memory. The encoded Parquet
payload is discarded. Its summary reports encoded bytes and rows with
`noop_output` set to true and no committed table location. Add `--sample-progress` for one-second
row and encoded-byte counters in the JSON summary.

A range occupies one concurrency slot from SST download through Parquet close.
The scan joins the backup's write and default SSTs, then uses the TiKV table
scan executor for row and clustered-handle decoding. The sink commits one
append per populated table. Empty tables have Iceberg metadata with no snapshot.
