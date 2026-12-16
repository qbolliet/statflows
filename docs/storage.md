# Storage

## JSON registries

`statflows.storage.json` provides [`Loader`][statflows.storage.json.loader.Loader] and [`Saver`][statflows.storage.json.saver.Saver], which read and write JSON documents on the local filesystem or, when `bucket=...` is provided, on S3.

- The target path must end with `.json`.
- Local writes are **atomic** (temporary file then rename).
- `Loader.load(..., missing_ok=True)` returns `None` for a missing object instead of raising an exception. This option is convenient on a first run, but an error is still raised for a malformed file.
- `Saver.save(..., indent=..., ensure_ascii=...)` forwards its options to `json.dump`.

S3 access requires the `s3` extra. The credentials are read from the standard `AWS_*` environment variables (`AWS_S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`) or passed as keyword arguments. The [`S3Connection`][statflows.storage._connection.S3Connection] class details these options.

## DuckLake helpers

The DuckLake table helpers belong to `dt-ducklake-manager`, which owns the schema layout they write (fact table, `metadata`, `dataset_metadata`). They include `write_dataframe` and `write_dataframe_with_report` (schema creation on the first call, then upsert by primary key), `fact_table_exists`, `current_snapshot` and `changes_since` (rows changed since a snapshot).

They are imported from `dt_ducklake_manager.tables` (`ducklake` extra). The [table helpers guide](https://qbolliet.github.io/dt-ducklake-manager/tables/) describes them. The download orchestrator writes through them, and the [Conditioning downstream steps](downloads.md#conditioning-downstream-steps) section shows how a downstream step reads the change feed.
