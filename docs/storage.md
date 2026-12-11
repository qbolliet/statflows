# Storage

## JSON registries

`statflows.storage.json` provides [`Loader`][statflows.storage.json.loader.Loader]
and [`Saver`][statflows.storage.json.saver.Saver], which read and write JSON
documents either on the local filesystem or, when `bucket=...` is given, on S3.

- the target path must end with `.json`;
- local writes are **atomic** (temporary file then rename);
- `Loader.load(..., missing_ok=True)` returns `None` for a missing object instead
  of raising — convenient for a first run — but still raises on a malformed file;
- `Saver.save(..., indent=..., ensure_ascii=...)` forwards its options to `json.dump`.

S3 access requires the `s3` extra. Credentials are read from the standard
`AWS_*` environment variables (`AWS_S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`) or passed as keyword arguments;
see [`S3Connection`][statflows.storage._connection.S3Connection].

## DuckLake helpers

The DuckLake table helpers — `write_dataframe` / `write_dataframe_with_report`
(create the schema on the first call, upsert by primary key afterwards),
`fact_table_exists`, `current_snapshot` and `changes_since` (rows changed since a
snapshot) — belong to `dt-ducklake-manager`, which owns the schema layout they
write (fact table, `metadata`, `dataset_metadata`). Import them from
`dt_ducklake_manager.tables` (`ducklake` extra); see its
[table helpers guide](https://qbolliet.github.io/dt-ducklake-manager/tables/). The download orchestrator writes through
them, and [Conditioning downstream steps](downloads.md#conditioning-downstream-steps)
shows how a downstream step reads the change feed.
