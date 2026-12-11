"""Integration tests — ``SDMXDownloader`` orchestrator (PS-27, finding C-08).

End-to-end without network: fake client (:mod:`tests.utils.fake_sdmx`), 2,000
fake queries, DuckLake catalog on a local file (real ``DuckLakeConnector``) and
JSON registries on a simulated S3 bucket (``moto``).

Test a) is a **characterisation** test: written and verified on the pre-buffering
code, it freezes the final content (tables and registry) of the default mode,
which must remain identical.

Volume: one query out of ``DATA_EVERY`` returns data, the others an empty
DataFrame. In default mode every non-empty query costs a full DuckLake upsert
(transaction, audit, compaction): the proportion is reduced to keep the suite
fast, without reducing the number of queries (2,000).
"""

from __future__ import annotations

import logging
import signal
import threading
from datetime import timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

pytest.importorskip("duckdb", reason="requiert l'extra « ducklake » (duckdb absent)")
pytest.importorskip(
    "dt_ducklake_manager",
    reason="requiert l'extra « ducklake » (dt_ducklake_manager absent)",
)

from dt_ducklake_manager import DuckLakeConnector  # noqa: E402
from dt_ducklake_manager.tables import changes_since  # noqa: E402

import statflows.core.download as download_module  # noqa: E402
from statflows import iter_registry_entries  # noqa: E402
from statflows.core.download import SDMXDownloader  # noqa: E402
from statflows.storage.json import Loader, Saver  # noqa: E402
from tests.utils.fake_sdmx import (  # noqa: E402
    DATAFLOWS,
    T0,
    FakeClient,
    FakeClock,
    FakeQuery,
    expected_table,
    make_queries,
)

# Nombre de fausses requêtes et proportion de requêtes non vides
N_QUERIES = 2000
DATA_EVERY = 20
# Clés des registres sur le bucket simulé
REGISTRY_KEY = "registries/fake_last_download.json"
STRUCTURES_KEY = "registries/fake_structures.json"


# ──────────────────────────────────────────────────────────────────────
# Fixtures et helpers
# ──────────────────────────────────────────────────────────────────────


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> FakeClock:
    """Fake clock substituted for ``statflows.core.download._now``."""
    fake = FakeClock()
    monkeypatch.setattr(download_module, "_now", fake)
    return fake


@pytest.fixture
def lake(tmp_path: Path) -> dict[str, Path]:
    """Paths of a blank file-based DuckLake catalog."""
    data_path = tmp_path / "data"
    data_path.mkdir()
    return {"catalog": tmp_path / "catalog.ducklake", "data": data_path}


def make_connector(lake: dict[str, Path]) -> DuckLakeConnector:
    """DuckLake connector on the test's file-based catalog."""
    return DuckLakeConnector(
        str(lake["catalog"]),
        str(lake["data"]),
        log_filename=str(lake["data"].parent / "dl.log"),
    )


def make_downloader(
    client: FakeClient, lake: dict[str, Path], bucket: str, **kwargs: Any
) -> SDMXDownloader:
    """Orchestrator wired to the fake client, the catalog and the bucket."""
    return SDMXDownloader(
        client,
        make_connector(lake),
        STRUCTURES_KEY,
        REGISTRY_KEY,
        bucket=bucket,
        max_runtime=None,
        **kwargs,
    )


def read_table(lake: dict[str, Path], dataflow: str) -> pd.DataFrame:
    """Content of a dataflow's fact table, sorted by key."""
    conn = make_connector(lake).connect()
    try:
        df = conn.execute(
            "SELECT REF_AREA, PRODUCT, TIME_PERIOD, OBS_VALUE "
            f"FROM db.{dataflow}.fact_table"
        ).df()
    finally:
        conn.close()
    return df.sort_values(["REF_AREA", "PRODUCT", "TIME_PERIOD"]).reset_index(drop=True)


def count_snapshots(lake: dict[str, Path]) -> int:
    """Number of snapshots of the catalog."""
    conn = make_connector(lake).connect()
    try:
        return conn.execute("SELECT count(*) FROM db.snapshots()").fetchone()[0]
    finally:
        conn.close()


def read_registry(bucket: str) -> dict[str, Any]:
    """Entries of the dates registry under the ``DOWNLOADS`` root."""
    return (Loader().load(REGISTRY_KEY, bucket=bucket, missing_ok=True) or {}).get(
        "DOWNLOADS", {}
    )


class _AnySnapshot:
    """Equal to any DuckLake snapshot identifier (an ``int``)."""

    def __eq__(self, other: object) -> bool:
        return isinstance(other, int) and not isinstance(other, bool)

    def __repr__(self) -> str:
        return "<any snapshot>"


def expected_registry(queries: list[Any], seeded: str | None = None) -> dict[str, Any]:
    """Expected registry: the query of rank ``i`` is dated ``T0 + i minutes``.

    Non-empty queries are modified at their own date, in some snapshot; empty
    ones carry over the date of a legacy seeded entry (``seeded``), or none.
    """
    expected: dict[str, Any] = {}
    for position, q in enumerate(queries):
        last_download = (T0 + timedelta(minutes=position)).isoformat()
        modified = q.index % DATA_EVERY == 0
        expected[q.identity_key()] = {
            "agency": q.agency,
            "dataflow": q.dataflow,
            "params": q.to_dict(),
            "last_download": last_download,
            "last_modified": last_download if modified else seeded,
            "last_modified_snapshot": _AnySnapshot() if modified else None,
        }
    return expected


def assert_final_content(
    lake: dict[str, Path], bucket: str, queries: list[Any]
) -> None:
    """Expected final content: complete tables and up-to-date registry."""
    for dataflow in DATAFLOWS:
        pd.testing.assert_frame_equal(
            read_table(lake, dataflow),
            expected_table(queries, dataflow, DATA_EVERY),
            check_dtype=False,
        )
    assert read_registry(bucket) == expected_registry(queries)


# ──────────────────────────────────────────────────────────────────────
# a) Caractérisation du mode par défaut
# ──────────────────────────────────────────────────────────────────────


def test_default_mode_final_content(s3_bucket: str, lake, clock) -> None:
    queries = make_queries(N_QUERIES)
    client = FakeClient(clock, data_every=DATA_EVERY)
    downloader = make_downloader(client, lake, s3_bucket)

    report = downloader.run(queries)

    assert report.processed == N_QUERIES
    assert report.errors == 0
    assert report.empty == N_QUERIES - N_QUERIES // DATA_EVERY
    assert report.rows_written == (N_QUERIES // DATA_EVERY) * 4
    assert_final_content(lake, s3_bucket, queries)


# ──────────────────────────────────────────────────────────────────────
# Espions et helpers des modes tamponnés
# ──────────────────────────────────────────────────────────────────────

# Date ancienne d'un registre pré-rempli
OLD_DATE = "2020-01-01T00:00:00+00:00"


def spy_saves(downloader: SDMXDownloader) -> list[str]:
    """Spy on ``downloader._saver.save``; return the (live) list of written paths."""
    saved: list[str] = []
    original = downloader._saver.save

    def spy(filepath, *args, **kwargs):
        saved.append(Path(filepath).as_posix())
        return original(filepath, *args, **kwargs)

    downloader._saver.save = spy  # type: ignore[method-assign]
    return saved


def registry_saves(saved: list[str]) -> list[str]:
    """Writes of the dates registry (single file or shards)."""
    stem = REGISTRY_KEY[: -len(".json")]
    return [p for p in saved if p == REGISTRY_KEY or p.startswith(stem + "/")]


def seed_registry(
    bucket: str, queries: list[Any], last_download: str
) -> dict[str, Any]:
    """Pre-fill the registry with the same old date for every query."""
    entries = {
        q.identity_key(): {
            "agency": q.agency,
            "dataflow": q.dataflow,
            "params": q.to_dict(),
            "last_download": last_download,
        }
        for q in queries
    }
    Saver().save(REGISTRY_KEY, {"DOWNLOADS": entries}, bucket=bucket, indent=2)
    return entries


def non_empty_by_dataflow(queries: list[Any], stop: int) -> dict[str, int]:
    """Number of non-empty queries per dataflow among the first ``stop``."""
    counts = {dataflow: 0 for dataflow in DATAFLOWS}
    for q in queries[:stop]:
        if q.index % DATA_EVERY == 0:
            counts[q.dataflow] += 1
    return counts


def assert_stopped_cleanly(
    lake: dict[str, Path], bucket: str, queries: list[Any], stop: int, report
) -> None:
    """Guarantees of an early stop after ``stop`` processed queries."""
    done = queries[:stop]
    assert report.stopped_early is True
    assert report.processed == stop
    assert report.n_queries_remaining == len(queries) - stop
    assert report.rows_pending_at_stop == 0
    assert report.errors == 0
    # Lot partiel écrit : toutes les requêtes non vides traitées sont en base
    for dataflow in DATAFLOWS:
        pd.testing.assert_frame_equal(
            read_table(lake, dataflow),
            expected_table(done, dataflow, DATA_EVERY),
            check_dtype=False,
        )
    # Entrées validées pour toutes les requêtes traitées, et elles seules
    assert read_registry(bucket) == expected_registry(done)


# ──────────────────────────────────────────────────────────────────────
# b) Mode tamponné : écritures du registre et snapshots bornés
# ──────────────────────────────────────────────────────────────────────


def test_buffered_mode_bounds_writes_and_matches_default(
    s3_bucket: str, lake, clock
) -> None:
    queries = make_queries(N_QUERIES)
    client = FakeClient(clock, data_every=DATA_EVERY)
    downloader = make_downloader(
        client, lake, s3_bucket, registry_flush_every=500, write_batch_queries=500
    )
    saved = spy_saves(downloader)

    report = downloader.run(queries)

    # ≤ 5 écritures du registre (2 000 validations / 500), toutes comptées
    assert len(registry_saves(saved)) <= 5
    assert report.n_registry_flushes == len(registry_saves(saved))
    # ≤ 5 snapshots créés (hors snapshot initial de création du catalogue)
    assert count_snapshots(lake) - 1 <= 5
    # Un lot par schéma (moins de 500 requêtes non vides par dataflow)
    assert report.n_write_batches == len(DATAFLOWS)
    assert report.rows_pending_at_stop == 0
    assert report.errors == 0
    # Contenu identique au mode par défaut
    assert_final_content(lake, s3_bucket, queries)
    # Diagnostics reflétés dans les métriques
    metrics = report.to_metrics()
    assert metrics["download.n_registry_flushes"] == report.n_registry_flushes
    assert metrics["download.n_write_batches"] == len(DATAFLOWS)
    assert metrics["download.rows_pending_at_stop"] == 0


# ──────────────────────────────────────────────────────────────────────
# c) Échec d'écriture d'un lot
# ──────────────────────────────────────────────────────────────────────


def test_failed_batch_does_not_advance_its_entries(
    s3_bucket: str, lake, clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    queries = make_queries(N_QUERIES)
    old = seed_registry(s3_bucket, queries, OLD_DATE)
    failed_reporters: list[str] = []
    real_write = download_module.write_dataframe_with_report
    calls = {"n": 0}

    def flaky_write(conn, data, *args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            failed_reporters.extend(sorted(set(data["REF_AREA"])))
            raise RuntimeError("simulated DuckLake failure")
        return real_write(conn, data, *args, **kwargs)

    monkeypatch.setattr(download_module, "write_dataframe_with_report", flaky_write)
    client = FakeClient(clock, data_every=DATA_EVERY)
    downloader = make_downloader(
        client, lake, s3_bucket, registry_flush_every=500, write_batch_queries=10
    )

    report = downloader.run(queries)

    # Lot en échec : 10 requêtes, aucune entrée avancée, erreur imputée à chacune
    assert len(failed_reporters) == 10
    assert report.errors == 10
    failed_keys = {q.identity_key() for q in queries if q.reporter in failed_reporters}
    failed_reports = [r for r in report.queries if r.error_type is not None]
    assert {r.identity_key for r in failed_reports} == failed_keys
    assert all(r.error_type == "RuntimeError" for r in failed_reports)
    registry = read_registry(s3_bucket)
    for key in failed_keys:
        assert registry[key] == old[key]
    # Toutes les autres entrées ont avancé ; le run est allé jusqu'au bout
    expected = expected_registry(queries, seeded=OLD_DATE)
    for key in set(expected) - failed_keys:
        assert registry[key] == expected[key]
    assert report.processed == N_QUERIES
    assert report.rows_pending_at_stop == 0


# ──────────────────────────────────────────────────────────────────────
# d) Arrêt sur deadline au milieu d'un lot
# ──────────────────────────────────────────────────────────────────────


def test_deadline_mid_batch_flushes_pending_batch(s3_bucket: str, lake, clock) -> None:
    queries = make_queries(N_QUERIES)
    stop = 1110
    # Précondition : au moins un lot partiel (non multiple de 10) à l'arrêt
    assert any(n % 10 for n in non_empty_by_dataflow(queries, stop).values())
    client = FakeClient(clock, data_every=DATA_EVERY)
    downloader = make_downloader(
        client, lake, s3_bucket, registry_flush_every=500, write_batch_queries=10
    )
    # L'horloge avance d'une minute par requête : arrêt après ``stop`` requêtes
    downloader._max_runtime = timedelta(minutes=stop)

    report = downloader.run(queries)

    assert_stopped_cleanly(lake, s3_bucket, queries, stop, report)


# ──────────────────────────────────────────────────────────────────────
# e) SIGTERM (appel direct du gestionnaire)
# ──────────────────────────────────────────────────────────────────────


def test_sigterm_during_fetch_flushes_pending_batch(
    s3_bucket: str, lake, clock
) -> None:
    queries = make_queries(N_QUERIES)
    stop = 1110
    assert any(n % 10 for n in non_empty_by_dataflow(queries, stop).values())
    original = signal.getsignal(signal.SIGTERM)
    seen: dict[str, Any] = {}
    holder: dict[str, SDMXDownloader] = {}

    def on_fetch(position: int, query) -> None:
        if position == 0:
            seen["handler"] = signal.getsignal(signal.SIGTERM)
        if position == stop:
            # Arrêt du pod simulé : le gestionnaire interrompt le fetch en cours
            holder["downloader"]._handle_sigterm(signal.SIGTERM, None)

    client = FakeClient(clock, data_every=DATA_EVERY, on_fetch=on_fetch)
    downloader = make_downloader(
        client, lake, s3_bucket, registry_flush_every=500, write_batch_queries=10
    )
    holder["downloader"] = downloader

    report = downloader.run(queries)

    # Gestionnaire installé pendant run(), restauré ensuite
    assert seen["handler"] == downloader._handle_sigterm
    assert signal.getsignal(signal.SIGTERM) == original
    # La requête interrompue n'est ni comptée ni enregistrée (retentée au run suivant)
    assert_stopped_cleanly(lake, s3_bucket, queries, stop, report)


def test_sigterm_outside_fetch_only_requests_stop(s3_bucket: str, lake, clock) -> None:
    queries = make_queries(200)
    holder: dict[str, SDMXDownloader] = {}
    published: list[str] = []

    def on_complete(query_report) -> None:
        published.append(query_report.identity_key)
        # Hors de la fenêtre de fetch : pas d'interruption, arrêt entre deux requêtes
        if len(published) == 50:
            holder["downloader"]._handle_sigterm(signal.SIGTERM, None)

    client = FakeClient(clock, data_every=DATA_EVERY)
    downloader = make_downloader(client, lake, s3_bucket, on_query_complete=on_complete)
    holder["downloader"] = downloader

    report = downloader.run(queries)

    assert report.stopped_early is True
    assert report.processed == 50
    assert report.errors == 0
    assert read_registry(s3_bucket) == expected_registry(queries[:50])


def test_no_signal_handler_outside_main_thread(
    s3_bucket: str, lake, clock, caplog: pytest.LogCaptureFixture
) -> None:
    queries = make_queries(20)
    original = signal.getsignal(signal.SIGTERM)
    seen: dict[str, Any] = {}

    def on_fetch(position: int, query) -> None:
        if position == 0:
            seen["handler"] = signal.getsignal(signal.SIGTERM)

    client = FakeClient(clock, data_every=DATA_EVERY, on_fetch=on_fetch)
    downloader = make_downloader(client, lake, s3_bucket)
    result: dict[str, Any] = {}

    with caplog.at_level(logging.WARNING, logger="statflows.core.download"):
        thread = threading.Thread(
            target=lambda: result.update(r=downloader.run(queries))
        )
        thread.start()
        thread.join()

    assert result["r"].processed == 20
    assert seen["handler"] == original
    assert "no SIGTERM handler installed" in caplog.text


# ──────────────────────────────────────────────────────────────────────
# f) Registre fragmenté : lecture, migration, réécriture ciblée
# ──────────────────────────────────────────────────────────────────────


def test_sharded_registry_migration_and_targeted_rewrites(
    s3_bucket: str, lake, clock
) -> None:
    queries = make_queries(N_QUERIES)
    stem = REGISTRY_KEY[: -len(".json")]
    buffered = {"registry_flush_every": 500, "write_batch_queries": 500}
    by_dataflow = {"registry_shard_key": lambda q: q.dataflow}

    # 1. Registre historique en fichier unique
    make_downloader(FakeClient(clock, DATA_EVERY), lake, s3_bucket, **buffered).run(
        queries
    )
    single = {
        e.identity_key: e for e in iter_registry_entries(REGISTRY_KEY, bucket=s3_bucket)
    }
    assert {k: e.to_raw() for k, e in single.items()} == expected_registry(queries)

    # 2. Migration : registre fragmenté par dataflow, run sur 100 requêtes DF_ALPHA
    alpha = [q for q in queries if q.dataflow == "DF_ALPHA"][:100]
    migrator = make_downloader(
        FakeClient(clock, DATA_EVERY), lake, s3_bucket, **buffered, **by_dataflow
    )
    saved = spy_saves(migrator)
    assert migrator.run(alpha).errors == 0

    fragments = Loader().list_json(stem, bucket=s3_bucket)
    assert fragments == [f"{stem}/DF_ALPHA.json", f"{stem}/_default.json"]
    assert set(registry_saves(saved)) == set(fragments)
    # Toutes les entrées ont migré dans les fragments ; seules celles du run ont avancé
    fragment_keys: set = set()
    for fragment in fragments:
        fragment_keys |= set(Loader().load(fragment, bucket=s3_bucket)["DOWNLOADS"])
    assert fragment_keys == set(single)
    migrated = {
        e.identity_key: e for e in iter_registry_entries(REGISTRY_KEY, bucket=s3_bucket)
    }
    assert set(migrated) == set(single)
    run_keys = {q.identity_key() for q in alpha}
    for key, entry in migrated.items():
        if key in run_keys:
            assert entry.last_download > single[key].last_download
            # Données identiques : la date de modification ne bouge pas
            assert entry.last_modified == single[key].last_modified
            assert entry.last_modified_snapshot == single[key].last_modified_snapshot
        else:
            assert entry == single[key]
    # Le fichier historique est laissé intact (périmé, sans effet à la lecture)
    assert read_registry(s3_bucket) == expected_registry(queries)

    # 3. Run suivant sur DF_ALPHA : seul son fragment est réécrit
    rerun = make_downloader(
        FakeClient(clock, DATA_EVERY), lake, s3_bucket, **buffered, **by_dataflow
    )
    saved = spy_saves(rerun)
    rerun.run(alpha[:10])
    assert registry_saves(saved) == [f"{stem}/DF_ALPHA.json"]


# ──────────────────────────────────────────────────────────────────────
# g) Date de dernière modification : attribution par requête d'un lot
# ──────────────────────────────────────────────────────────────────────


class _RevisingClient(FakeClient):
    """Fake client revising the values of some queries (``revised`` indexes)."""

    revised: frozenset[int] = frozenset()

    def fetch_updates(
        self, query: FakeQuery, since: Any, n_observations: int
    ) -> pd.DataFrame:
        df = super().fetch_updates(query, since, n_observations)
        if query.index in self.revised and not df.empty:
            df = df.assign(OBS_VALUE=df["OBS_VALUE"] + 0.5)
        return df


def test_batch_attributes_modifications_per_query(s3_bucket: str, lake, clock) -> None:
    # 20 requêtes non vides d'un même dataflow, écrites en un seul lot
    queries = [FakeQuery(i, "DF_ALPHA") for i in range(20)]
    batched = {"registry_flush_every": 500, "write_batch_queries": 500}
    make_downloader(FakeClient(clock), lake, s3_bucket, **batched).run(queries)
    first = read_registry(s3_bucket)
    conn = make_connector(lake).connect()
    try:
        watermark = conn.execute(
            "SELECT * FROM ducklake_current_snapshot('db')"
        ).fetchone()[0]
    finally:
        conn.close()

    # Second run : seule la requête d'indice 7 voit ses valeurs révisées
    client = _RevisingClient(clock)
    client.revised = frozenset({7})
    report = make_downloader(client, lake, s3_bucket, **batched).run(queries)
    second = read_registry(s3_bucket)

    assert report.n_write_batches == 1
    assert report.n_modified == 1
    assert [r.identity_key for r in report.queries if r.data_modified] == [
        queries[7].identity_key()
    ]
    for q in queries:
        key = q.identity_key()
        assert second[key]["last_download"] > first[key]["last_download"]
        if q.index == 7:
            assert second[key]["last_modified"] == second[key]["last_download"]
            assert (
                second[key]["last_modified_snapshot"]
                > first[key]["last_modified_snapshot"]
            )
        else:
            assert second[key]["last_modified"] == first[key]["last_modified"]
            assert (
                second[key]["last_modified_snapshot"]
                == first[key]["last_modified_snapshot"]
            )

    # Étape aval : flux de changements depuis son point de reprise
    conn = make_connector(lake).connect()
    try:
        changes = changes_since(
            conn, "db", "DF_ALPHA", watermark, time_column="TIME_PERIOD"
        )
        unchanged = changes_since(conn, "db", "DF_ALPHA", changes.current_snapshot)
    finally:
        conn.close()
    assert changes.modified
    assert (changes.rows_inserted, changes.rows_updated) == (0, 4)
    assert changes.min_time_period == "2020"
    assert not unchanged.modified


def test_unchanged_rerun_leaves_downstream_nothing_to_do(
    s3_bucket: str, lake, clock
) -> None:
    queries = [FakeQuery(i, "DF_ALPHA") for i in range(5)]
    make_downloader(FakeClient(clock), lake, s3_bucket).run(queries)
    first = read_registry(s3_bucket)
    conn = make_connector(lake).connect()
    try:
        watermark = conn.execute(
            "SELECT * FROM ducklake_current_snapshot('db')"
        ).fetchone()[0]
    finally:
        conn.close()

    # Re-run sans tamponnage : un upsert (et un snapshot) par requête, rien ne change
    report = make_downloader(FakeClient(clock), lake, s3_bucket).run(queries)
    second = read_registry(s3_bucket)
    conn = make_connector(lake).connect()
    try:
        changes = changes_since(conn, "db", "DF_ALPHA", watermark)
    finally:
        conn.close()

    assert report.n_modified == 0
    assert changes.current_snapshot > watermark
    assert not changes.modified
    for key, entry in second.items():
        assert entry["last_download"] > first[key]["last_download"]
        assert entry["last_modified"] == first[key]["last_modified"]
        assert entry["last_modified_snapshot"] == first[key]["last_modified_snapshot"]
