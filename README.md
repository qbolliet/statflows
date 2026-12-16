# statflows

[![CI](https://github.com/qbolliet/statflows/actions/workflows/ci.yml/badge.svg)](https://github.com/qbolliet/statflows/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/qbolliet/statflows/branch/main/graph/badge.svg)](https://codecov.io/gh/qbolliet/statflows)
[![Docs](https://img.shields.io/badge/docs-mkdocs-blue.svg)](https://qbolliet.github.io/statflows/)
[![Python](https://img.shields.io/badge/python-3.13%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json)](https://github.com/astral-sh/uv)

<!-- --8<-- [start:intro] -->
This package provides statistical API clients (Eurostat, OECD, COMTRADE, UNSD) and an incremental download orchestrator. The orchestrator industrialises the download of databases and the tracking of their updates. Data providers that use SDMX share a common software structure. This structure is adapted to the other providers.
<!-- --8<-- [end:intro] -->

Full documentation: <https://qbolliet.github.io/statflows/>.

## What the package does

<!-- --8<-- [start:overview] -->
The package is made of four subpackages.

- **`statflows.sources`** groups the `EurostatClient`, `OECDClient`, `ComtradeClient` and `UNSDClient` clients. Each client builds its URLs from the structure of the *dataflow*, applies the rate limiting of its provider, parses the response (CSV, SDMX-JSON or SDMX-ML) and returns a `pandas.DataFrame`. The SDMX clients support versions 2.1 and 3.0 of the API.
- **`statflows.core`** forms the shared foundation. It contains the HTTP client (`APIClient`), the *rate limiters*, a registry of *dataflow* structures and structured execution reports (`DownloadReport`, `QueryReport`). It also provides the `build_client`, `build_queries`, `filter_codes` and `codelist_frame` functions (codelists with their labels, for Eurostat and Comtrade). `ClientFactory` is a picklable recipe that builds a client from a provider alias or a dotted path. It validates the options and hides the credentials.
- **`statflows.core.download`** contains the `download_updates` / `SDMXDownloader` orchestrator. For a list of queries, it first runs a **full** download of the missing series, then an **incremental** download of the series already present. It writes to a DuckLake catalog (one schema per *dataflow*) and maintains a JSON registry of last-download dates. This registry is a single file or a sharded one, and `iter_registry_entries` reads it. The orchestrator can also buffer the writes of the registry and of the catalog (see "Performance and volume").
- **`statflows.storage`** contains `S3Connection` (a shared `boto3` / `s3fs` session) and `statflows.storage.json` (`Loader` and `Saver` for JSON registries, local or on S3). The DuckLake table helpers (`write_dataframe`, `changes_since`...) live in `dt_ducklake_manager.tables`.
<!-- --8<-- [end:overview] -->

## Installation

<!-- --8<-- [start:installation] -->
The package installs from git, because it is not yet published on PyPI.

```bash
# Core only: clients, parsing and one-off queries
pip install "git+https://github.com/qbolliet/statflows"

# With S3 storage for the JSON registries
pip install "statflows[s3] @ git+https://github.com/qbolliet/statflows"

# With DuckLake writing (installs dt-ducklake-manager and duckdb)
pip install "statflows[ducklake] @ git+https://github.com/qbolliet/statflows"

# Everything
pip install "statflows[all] @ git+https://github.com/qbolliet/statflows"
```

| Extra        | Content                     | Required for                                                             |
|--------------|-----------------------------|-------------------------------------------------------------------------|
| *(base)*     | `requests`, `pandas`, `pyarrow`, `pyyaml` | clients, one-off queries, parsing, JSON registries **locally** |
| `s3`         | `boto3`, `s3fs`             | reading and writing JSON registries **on a bucket** (`Loader`/`Saver` with `bucket=...`, `download_updates` with `bucket=...`) |
| `ducklake`   | `duckdb`, `dt-ducklake-manager` | `statflows.core.download` |
| `all`        | all the extras              | everything                                                              |

The core (`import statflows`, `statflows.core`, `statflows.sources`,
`statflows.storage`) imports without any extra. `statflows.storage.json`
(`Loader` and `Saver`) also imports and works **locally** without the `s3`
extra. A call with `bucket=...` without `boto3` installed raises an explicit
`ImportError`. `statflows.core.download` only loads through an explicit
import and requires the `ducklake` extra.
<!-- --8<-- [end:installation] -->

## Examples

<!-- --8<-- [start:examples] -->
### 1. A one-off Eurostat query (no DuckLake)

```python
from statflows import EurostatClient

client = EurostatClient()  # SDMX 3.0 by default

df = client.get_data(
    "namq_10_gdp",
    dimensions={"geo": ["FR", "DE"], "na_item": "B1GQ", "unit": "CP_MEUR"},
    start_period="2020-Q1",
    last_n_observations=8,
)
print(df.head())
```

### 2. A JSON `Loader` / `Saver` round trip on S3

```python
from statflows.storage.json import Loader, Saver

# Credentials read from the AWS_* environment variables (or passed as keyword
# arguments aws_access_key_id=..., aws_secret_access_key=..., endpoint_url=...)
registry = {
    "DOWNLOADS": {
        "eurostat:namq_10_gdp": {"last_download": "2026-08-31T00:00:00Z"},
    }
}

Saver().save(
    "registries/last_download.json",
    registry,
    bucket="my-bucket",
    indent=2,
)

# With missing_ok=True, a missing object (first run) gives None instead of an exception
loaded = (
    Loader().load(
        "registries/last_download.json",
        bucket="my-bucket",
        missing_ok=True,
    )
    or {}
)

assert loaded == registry
```

### 3. A complete `download_updates` into a local DuckLake catalog

```python
from datetime import timedelta

from dt_ducklake_manager import DuckLakeConnector

from statflows import EurostatClient
from statflows.core.factory import build_queries
from statflows.core.download import download_updates

# Local DuckLake catalog, with its metadata in catalog.ducklake and its Parquet
# data under data/ (no PostgreSQL server required)
connector = DuckLakeConnector("catalog.ducklake", "data/")

queries = build_queries(
    "eurostat",
    [
        {
            "dataflow": "namq_10_gdp",
            "dimensions": {"geo": ["FR", "DE"], "na_item": "B1GQ"},
        },
        {
            "dataflow": "une_rt_q",
            "dimensions": {"geo": ["FR", "DE"], "sex": "T", "age": "TOTAL"},
        },
    ],
)

report = download_updates(
    client=EurostatClient(),
    queries=queries,
    connector=connector,
    structures_path="registries/eurostat_structures.json",
    last_download_path="registries/eurostat_last_download.json",
    n_observations=10,
    max_runtime=timedelta(hours=1),
)

print(report)  # DownloadReport (processed queries, rows written, errors, HTTP)
```

The second call with the same queries only downloads the newly published
observations (incremental mode), based on the dates recorded in
`eurostat_last_download.json`.
<!-- --8<-- [end:examples] -->

## Performance and volume

<!-- --8<-- [start:performance] -->
### Cost of the default mode

By default, `download_updates` and `SDMXDownloader` follow a strictly incremental logic in which each query is downloaded and saved to the database one after the other. **Every** non-empty query thus gets its own DuckLake transaction (upsert, audit, etc.) and **the whole registry** is rewritten after each query. This mode is safe but expensive on a full catch-up (which can involve 10,000 to 100,000 queries, for example). The registry weighs several tens of MB, and rewriting it repeatedly has a quadratic cost. In addition, each query creates snapshots and Parquet files.

The test bench (`tests/integration/core/test_download_buffering.py`) measured these costs with 2,000 queries of which 100 non-empty, 2 *dataflows* and a registry on simulated S3.

| Mode                                                   | Registry writes | DuckLake batches | Snapshots |
|--------------------------------------------------------|----------------:|-----------------:|----------:|
| default                                                | 2,000           | 100              | 200       |
| `registry_flush_every=500`, `write_batch_queries=500`  | 4               | 2                | 4         |

A `dt-ducklake-manager` upsert creates two snapshots. The first one is the write of the fact table and the second one is the `dataset_metadata.updated_at` timestamp.

### Parameters

The download function can thus be parameterised to control more finely the writes to the database.

| Parameter                | Default | Effect |
|--------------------------|---------|--------|
| `registry_flush_every`   | `1`     | Persists the registry after this many validated entries. |
| `registry_flush_seconds` | `None`  | Also persists the registry after this delay (checked on every validation). |
| `registry_shard_key`     | `None`  | `query → str` function that shards the registry. Only the modified shards are rewritten. |
| `write_batch_rows`       | `None`  | Writes the batch of a schema as soon as it reaches this number of rows. |
| `write_batch_queries`    | `None`  | Writes the batch of a schema as soon as it reaches this number of non-empty queries. |
| `update_options`         | `None`  | Passes options to `DatabaseUpdater.update_database` (for example `allow_new_columns`). |
| `build_options`          | `None`  | Passes options to `DuckLakeTablesBuilder.build_schema` (for example `partition_by`). |
| `ducklake_options`       | `None`  | Applies DuckLake options for the duration of the connection (including `data_inlining_row_limit`). |
| `run_id`                 | `None`  | Records a run identifier on every snapshot written. |

### Registry invariant

A registry entry **never** advances before the data of its query has been successfully written. In a batch download, where several downloads are performed in succession before their results are written to the database, batches are built **per schema** (one per *dataflow*), then concatenated and deduplicated by primary key (the last value wins). The entries of their queries are only validated after the batch has been written.

If a batch write fails, none of its entries advance. The error is counted for each of its queries in the `DownloadReport`, these queries are downloaded again on the next run, and the run continues. An empty query validates its entry immediately.

### Stops

Pending batches and the registry are persisted at the end of the run, when `max_runtime` expires, on exception and on `SIGTERM` (shutdown of a Kubernetes pod). During `run()`, a signal handler is installed and then restored. This installation only happens in the main thread, and a warning is logged elsewhere.

A `SIGTERM` interrupts the fetch in progress, but never a DuckLake write nor a registry persistence. `run()` then returns its report with `stopped_early=True`. The pod grace period (`terminationGracePeriodSeconds`) must cover the write of one batch.

### Diagnostics

`DownloadReport` exposes `n_registry_flushes`, `n_write_batches` and `rows_pending_at_stop` (which must always be `0`). These values are also included in `to_metrics()`. With buffering, the `QueryReport` of a non-empty query is published (and `on_query_complete` called) when its batch is written or has failed.

### Memory

The DataFrames downloaded within a batch stay in memory until it is written. The footprint is therefore bounded by `write_batch_rows` multiplied by the number of active *dataflows*.

### Replay with no new data

On a replay where nothing changed, each query only asks the provider whether its data was updated. This answer is cached per run (one call per Eurostat dataflow and version, one per Comtrade period). Eurostat reads it from the dataflow artefact (a few kilobytes) rather than from the data constraint.

On 2,000 offline queries (registry sharded into 27 fragments, persisted every 500 queries), the orchestrator itself then costs about 0.7 ms per query. Whatever remains in a long replay is thus tied to logic outside `statflows`. `DownloadReport.callback_seconds` measures to that end the time spent in the `on_query_complete` callback (for example one synchronous call to an experiment tracker per query).

### Sharded registry

With `registry_shard_key`, the registry `registries/x_last_download.json` becomes a directory `registries/x_last_download/<shard>.json`. An existing single-file registry is migrated on the first persistence (entries of queries absent from the run go to `_default.json`). The historical file stays in place. On read, both formats are merged and the most recent date wins.

A write only costs the shards touched since the previous persistence. It is therefore best to choose a key **correlated with the processing order**, for example a dimension over which the download loop iterates, otherwise every persistence would touch all the shards.

Downstream steps read the registry without depending on its format.

```python
from statflows import iter_registry_entries

for entry in iter_registry_entries(
    "registries/eurostat_last_download.json", bucket="my-bucket"
):
    print(
        entry.identity_key, entry.dataflow, entry.last_download
    )  # frozen RegistryEntry
```

### Conditioning downstream steps

`last_download` moves at every successful download, even when nothing changed, and it therefore drives the prioritisation of the queries to download. To decide whether downstream steps must run, they check `entry.last_modified` (and `entry.last_modified_snapshot`). These fields only move when the download actually inserted or updated rows in DuckLake. To know what to recompute, they read DuckLake's change feed from a watermark that they keep.

```python
from dt_ducklake_manager.tables import changes_since

changes = changes_since(
    conn, "db", "namq_10_gdp", since_snapshot=watermark, time_column="TIME_PERIOD"
)
if changes.modified:
    recompute(start_period=changes.min_time_period)
    watermark = changes.current_snapshot  # persisted once the step succeeded
```

### Compaction and inlining

`write_dataframe` does not force `compact_after_update`. The post-write compaction follows the default of `update_database` in `dt-ducklake-manager`. Compacting after every batch can be expensive, and it is better to place the compaction at the end of the run or in a scheduled maintenance. `update_options={"compact_after_update": False}` disables it.

When active, the compaction runs after the commit of each upsert, hence once per batch. It corresponds to the light compaction of `dt-ducklake-manager` on `<schema>.fact_table`, that is `ducklake_merge_adjacent_files` then `ducklake_rewrite_data_files`. It does not expire any snapshot, does not delete any file and does not flush inlined data. Its failures are logged without interrupting the write.

`DuckLakeConnector` accepts the `DATA_INLINING_ROW_LIMIT` ATTACH option (`data_inlining_row_limit` argument). `ducklake_options={"data_inlining_row_limit": N}` sets it for the duration of the connection of the run, without permanently modifying the connector (the other keys are merged into its `set_option` options). Writes of fewer than `N` rows then stay in the catalog rather than in Parquet files. They stay there until an explicit flush (`ducklake_flush_inlined_data`), which the post-write compaction does not perform.

### Recommended configuration for 100,000 queries and more

```python
from datetime import timedelta

report = download_updates(
    client=EurostatClient(),
    queries=queries,  # ~100,000 queries, reporter in the outer loop
    connector=connector,
    structures_path="registries/comext_structures.json",
    last_download_path="registries/comext_last_download.json",
    bucket="my-bucket",
    max_runtime=timedelta(hours=23),
    # Registry with at most one write per 1,000 entries or per 5 minutes,
    # sharded by dataflow and reporter
    registry_flush_every=1_000,
    registry_flush_seconds=300,
    registry_shard_key=lambda q: f"{q.dataflow}_{q.dimensions.get('reporter')}",
    # DuckLake with one transaction per batch of 500 queries or 500,000 rows
    write_batch_queries=500,
    write_batch_rows=500_000,
    run_id="comext-2026-10-01",
)
assert report.rows_pending_at_stop == 0
```

On 100,000 queries, the registry goes from 100,000 full rewrites to about a hundred persistences limited to the touched shards. The catalog then goes from one transaction per non-empty query to one per slice of 500 (plus one partial batch per *dataflow* at the end of the run).

### Codelists with labels

`statflows.core.factory.codelist_frame(client, dimension, structure=None)` returns a DataFrame with `code`, `label` (and `parent` for hierarchical classifications) for `EurostatClient` and `ComtradeClient`. Codelists are cached per client. Those already downloaded to build the queries therefore cost no second network call.

```python
from statflows.core.factory import codelist_frame

structure = client.get_dataflow_structure("DS-045409")
products = codelist_frame(client, "product", structure)  # Eurostat Comext
countries = codelist_frame(
    comtrade_client, "reporter", keep_metadata=True
)  # ISO, isGroup...
```
<!-- --8<-- [end:performance] -->

## Development

<!-- --8<-- [start:development] -->
```bash
uv sync --all-extras
uv run pytest                        # the whole suite
uv run pytest tests/unit             # unit tests only (run on a bare install)
uv run pytest -m "not integration"   # excludes tests against simulated services
uv run pytest --cov                  # with the coverage report (terminal)
uv run pytest --cov --cov-report=html   # HTML report in htmlcov/
```

The tests are organised in three folders.

- `tests/unit/` contains the unit tests, which mirror the package (`core/`, `sources/`, `storage/json/`). They cover pure logic and local I/O, with no external service.
- `tests/integration/` contains the end-to-end tests against `moto` (S3) and a file-based DuckLake catalog. Every test there is marked `integration`.
- `tests/utils/` contains the shared test functions and classes.

DuckLake tests are skipped at collection time when `duckdb` or `dt_ducklake_manager` are missing, and S3 tests when `moto` is missing.
<!-- --8<-- [end:development] -->

## Documentation

The documentation site is built with [MkDocs](https://www.mkdocs.org/) and
[Material](https://squidfunnel.github.io/mkdocs-material/). The API reference is
generated from the docstrings. The pages that describe the package are available
in English and in French.

```bash
uv sync --group docs
uv run mkdocs serve          # live preview on http://127.0.0.1:8000
uv run mkdocs build --strict # static build in site/
```
