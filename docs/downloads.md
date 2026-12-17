# Incremental downloads

[`download_updates`][statflows.core.download.download_updates] is a one-call wrapper around [`SDMXDownloader`][statflows.core.download.SDMXDownloader]. For a list of queries, the function performs the following steps.

1. It **prioritises** the queries by processing the series absent from the registry first.
2. It runs a **full download** for the series not yet stored and an **incremental download** for the others. The latter only fetches what was published since the recorded date. Both go through `client.fetch_updates`.
3. It **writes** each result into a DuckLake catalog, with one schema per *dataflow* (creation on the first write, then upsert by primary key).
4. It records the date of the last download of every query in a **JSON registry**, stored locally or on S3. It also keeps there the date and the DuckLake snapshot of the last download that actually **changed** the data.

![Path of the queries in download_updates](assets/images/download_pipeline.png)

!!! note "Registry invariant"
    A registry entry **never** advances before the data of its query has been written. A failed write leaves the entry untouched, and the query is simply downloaded again on the next run.

## The run report

`download_updates` returns a [`DownloadReport`][statflows.core.reports.DownloadReport] containing information about the queries processed, rows written, errors, HTTP and rate-limit statistics and `stopped_early`. This report is made of one [`QueryReport`][statflows.core.reports.QueryReport] per query. `report.to_metrics()` flattens it for an experiment tracker, and the `on_query_complete` callback streams each `QueryReport` as soon as it is ready.

## Last-update check and per-run cache

OECD filters incremental downloads on the server (`updated_after`). Eurostat and UN Comtrade cannot. Before pulling a query, their client therefore asks *when the data was last updated*, and it skips the query when nothing changed since the recorded date.

Many queries share this question. This is the case for every product batch of a Eurostat dataflow, or every product batch of a Comtrade period. [`FreshnessCheckMixin`][statflows.core.client.FreshnessCheckMixin] therefore caches the answer for the run. It provides the whole `fetch_updates` logic.

![Last-update check in fetch_updates](assets/images/freshness_cache.png)

| Provider | Freshness key | Last-update source | Incremental fetch |
|----------|---------------|--------------------|-------------------|
| Eurostat | `(dataflow, version)` | `UPDATE_DATA` annotation of the dataflow artefact | last `n_observations` observations |
| UN Comtrade | period, frequency, type, classification, reporters | `lastReleased` of the tariffline availability | full re-pull of the slice |

A Eurostat dataflow queried by 1,000 queries therefore costs **one** request of a few kilobytes per run, instead of 1,000 requests.

### Cache rules

- The cache lives in the client instance, is never persisted, and is emptied at the start of every `SDMXDownloader.run()`.
- A last-update date strictly later than `since` always triggers the fetch. An unknown date (failed lookup, or none published) refreshes as a precaution.
- A failed lookup is remembered for `FRESHNESS_FAILURE_TTL` seconds (5 minutes by default) before one new attempt. A provider that is down therefore does not cost one doomed lookup per query, and a short outage does not force refreshing the whole run. Comtrade remembers the failure for the whole run because of its daily quota.
- A query skipped on a cached answer has its registry date set to the instant that answer was requested, not to the start of the query. An update published during the run is therefore detected at the next run.
- The orchestrator calls the client from a single thread. A client must therefore not be shared across threads.

### Observability

Each `QueryReport.freshness` counts the lookups sent (`n_checks`), the answers served by the cache (`n_cache_hits`) and the unresolved lookups (`n_unresolved`). `DownloadReport.to_metrics()` sums them as `n_freshness_checks`, `n_freshness_cache_hits` and `n_freshness_unresolved`, next to `n_http_requests`.

## Time limit and graceful shutdown

`max_runtime` (23 hours by default) stops the loop between two queries once the deadline has elapsed. In the case of a `SIGTERM` (for example a Kubernetes pod being stopped), the fetch in progress is aborted, pending writes and the registry are flushed, and `run()` returns its report with `stopped_early=True`.

### Exhausted quota

A daily quota can ask for a wait of almost 24 hours in the middle of a query. The run stops instead, in two cases:

- the rate limiter would have to wait more than a minute **and** beyond the `max_runtime` deadline. Such a wait is never started. Shorter waits (limits per second or per minute) are unchanged, as is every wait when `max_runtime=None`;
- the provider refuses a call for an exhausted quota, with or without deadline. This is currently detected for Comtrade only (HTTP 429 with the message "Rate limit exceeded", once the short retries are exhausted). Any other refusal, an invalid key included, remains a query error.

The query in progress is neither recorded nor counted as failed: it is downloaded again at the next run. Pending writes and the registry are flushed, and the report carries `stopped_early=True` with the cause in `stop_reason`.

Outside the orchestrator, a Comtrade client raises [`RateLimitExceeded`][statflows.core.rate_limiter.RateLimitExceeded] on such a refusal. It does not derive from `Exception`, so `except Exception` does not catch it.

## Reading the registry

Downstream steps read the registry with [`iter_registry_entries`][statflows.core.registry.iter_registry_entries]. This function works whether the registry is a single file or sharded, local or on S3, and it yields frozen [`RegistryEntry`][statflows.core.registry.RegistryEntry] objects.

Each entry carries two dates, which have different purposes.

| Field | Moves when | Used to |
| --- | --- | --- |
| `last_download` | every successful download, even if nothing changed | prioritise the next download run |
| `last_modified` (and `last_modified_snapshot`) | the download actually inserted or updated rows in DuckLake | decide whether downstream steps must run |

An empty response, or an upsert of values identical to the stored ones, only moves `last_download`. `last_modified` is `None` for a query whose data was never written. `DownloadReport.n_modified` (and `QueryReport.data_modified`) give the same information for the run just finished.

## Conditioning downstream steps

The registry tells *whether* a query changed. To know *what* to recompute, the downstream step reads DuckLake's change feed with [`changes_since`](https://qbolliet.github.io/dt-ducklake-manager/api/tables/changes_since/) of `dt-ducklake-manager`. The reading starts from a **watermark owned by the downstream step**, that is the snapshot it last processed.

```python
from dt_ducklake_manager.tables import changes_since

watermark = load_my_watermark()  # None on the first run
changes = changes_since(conn, "db", "namq_10_gdp", watermark, time_column="TIME_PERIOD")
if changes.modified:
    recompute(start_period=changes.min_time_period)  # earliest period touched
    save_my_watermark(changes.current_snapshot)  # only once the step succeeded
```

Because the watermark belongs to the consumer, a skipped or failed downstream run loses no information in the database generated by the statflows download, since the next call covers every snapshot since. A snapshot that only stamped metadata (an unchanged upsert) counts as no change. The time column is an explicit argument. Passing the SDMX time dimension, `TIME_PERIOD`, gives `min_time_period` (without `time_column`, it is `None`).

### Touched slices and pinned reads

`min_time_period` is a single value for the whole table. When a step works by slices (a vintage, a vintage x period context, a reporter...), it asks for the distinct values of the columns defining them with `key_columns`. It also pins the upper bound of the changes to the snapshot the step reads at.

```python
from dt_ducklake_manager.tables import changes_since, current_snapshot

pinned = current_snapshot(conn, "db")  # Read every input table AT (VERSION => pinned)
changes = changes_since(
    conn,
    "db",
    "indicators",
    watermark,
    key_columns=["classification", "TIME_PERIOD"],
    until_snapshot=pinned,
)
for classification, period in changes.changed_keys:  # Inserted, updated or deleted rows
    recompute(classification, period)
save_my_watermark(changes.current_snapshot)  # Equal to pinned
```

`changed_keys` covers the inserted rows, both images of the updated rows and the deleted rows. It is `None` when no key column is requested, and an empty set when nothing changed. On a first run (`watermark=None`), it holds every distinct tuple of the table. The columns must therefore be coarse, not the primary key of a large table. With `until_snapshot`, a write committed by another process during the step is left to the next run instead of being half-read.

!!! warning "Snapshot expiration"
    `changes_since` raises `ValueError` when the snapshots following the watermark were expired (`ducklake_expire_snapshots`). The changes can then no longer be known. Everything must be recomputed, restarting from `changes_since(..., None)`. The snapshot retention must be longer than the interval between two downstream runs.

For large catch-ups, the [Performance and volume](performance.md) page gives some useful settings.
