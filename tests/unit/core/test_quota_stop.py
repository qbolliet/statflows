"""Unit tests — graceful stop of a download run on an exhausted quota.

Frozen behaviour: a quota wait longer than the time left before the deadline is
never started (the run stops, the query in progress is neither recorded nor
counted as failed), a provider refusing for an exhausted quota stops the run
the same way, short waits and runs without deadline are unchanged.

No catalog, no network and no real wait: one simulated clock drives both the
rate limiter and the orchestrator, ``SDMXDownloader._connect`` returns a mock
and the Comtrade HTTP layer is replaced. Requires the "ducklake" extra (import
of the orchestrator).
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
import requests

pytest.importorskip(
    "dt_ducklake_manager",
    reason="requiert l'extra « ducklake » (dt_ducklake_manager absent)",
)

from dt_ducklake_manager.tables import WriteResult  # noqa: E402

import statflows.core.download as download_module  # noqa: E402
from statflows.core import rate_limiter as rl  # noqa: E402
from statflows.core.download import SDMXDownloader  # noqa: E402
from statflows.core.rate_limiter import RateLimiter  # noqa: E402
from statflows.sources.comtrade.client import ComtradeClient  # noqa: E402
from statflows.sources.comtrade.queries import ComtradeQueryRequest  # noqa: E402
from tests.utils.fake_sdmx import T0  # noqa: E402

# Connecteur minimal : le constructeur ne lit que ``catalog_alias``
CONNECTOR = SimpleNamespace(catalog_alias="db")


class SimulatedClock:
    """Single clock of a run: ``sleep`` advances time instead of blocking."""

    def __init__(self) -> None:
        self.elapsed = 0.0
        self.slept: list[float] = []

    def time(self) -> float:
        return 1_000.0 + self.elapsed

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.elapsed += seconds

    def now(self) -> datetime:
        return T0 + timedelta(seconds=self.elapsed)


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> SimulatedClock:
    """Simulated clock shared by the rate limiter and the orchestrator."""
    fake = SimulatedClock()
    monkeypatch.setattr(rl.time, "time", fake.time)
    monkeypatch.setattr(rl.time, "sleep", fake.sleep)
    monkeypatch.setattr(download_module, "_now", fake.now)
    monkeypatch.setattr(SDMXDownloader, "_connect", lambda self: mock.MagicMock())
    return fake


def _client(**kwargs) -> ComtradeClient:
    """Comtrade client answering every HTTP call with an empty dataset."""
    client = ComtradeClient(subscription_key=None, **kwargs)
    client.get = mock.Mock(  # type: ignore[method-assign]
        return_value=mock.Mock(content=json.dumps({"data": []}).encode())
    )
    return client


def _queries(*periods: str) -> list[ComtradeQueryRequest]:
    """One query per entry of ``periods`` (comma-separated periods allowed)."""
    return [
        ComtradeQueryRequest(dataflow="C_A_HS", reporters="251", periods=period)
        for period in periods
    ]


def _run(tmp_path: Path, client: ComtradeClient, queries, **kwargs):
    """Run the orchestrator, registries in ``tmp_path``."""
    downloader = SDMXDownloader(
        client,  # type: ignore[arg-type]
        CONNECTOR,  # type: ignore[arg-type]
        tmp_path / "structures.json",
        tmp_path / "last_download.json",
        **kwargs,
    )
    return downloader.run(queries)


def _recorded(tmp_path: Path) -> list[str]:
    """Periods of the queries recorded in the dates registry."""
    payload = json.loads((tmp_path / "last_download.json").read_text("utf-8"))
    return sorted(e["params"]["periods"] for e in payload.get("DOWNLOADS", {}).values())


# ──────────────────────────────────────────────────────────────────────
# Attente de quota et échéance
# ──────────────────────────────────────────────────────────────────────


def test_quota_wait_beyond_the_deadline_stops_the_run(tmp_path: Path, clock) -> None:
    # Quota journalier de deux appels : épuisé au milieu de la deuxième requête
    client = _client(rate_limiter=RateLimiter(2, "days"))

    report = _run(
        tmp_path,
        client,
        _queries("2020", "2021,2022", "2023"),
        max_runtime=timedelta(hours=1),
    )

    # Aucune attente entamée, échéance respectée
    assert clock.slept == []
    assert report.stopped_early is True
    # La requête interrompue n'est ni enregistrée ni comptée en échec
    assert report.processed == 1
    assert report.errors == 0
    assert report.n_queries_remaining == 2
    assert _recorded(tmp_path) == ["2020"]


@pytest.mark.parametrize("max_runtime", [None, timedelta(hours=48)])
def test_quota_wait_within_the_deadline_is_slept(
    tmp_path: Path, clock, max_runtime
) -> None:
    client = _client(rate_limiter=RateLimiter(1, "days"))

    report = _run(tmp_path, client, _queries("2020", "2021"), max_runtime=max_runtime)

    assert clock.slept == [86400.0]
    assert report.stopped_early is False
    assert report.stop_reason is None
    assert report.processed == 2


def test_pending_batch_is_written_on_quota_stop(
    tmp_path: Path, clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    write = mock.MagicMock(return_value=WriteResult(created=True, report=None))
    monkeypatch.setattr(download_module, "write_dataframe_with_report", write)
    client = _client(rate_limiter=RateLimiter(1, "days"))
    client.get.return_value = mock.Mock(
        content=json.dumps({"data": [{"reporterCode": 251, "period": "2020"}]}).encode()
    )

    report = _run(
        tmp_path,
        client,
        _queries("2020", "2021"),
        max_runtime=timedelta(hours=1),
        write_batch_queries=10,
    )

    assert report.stopped_early is True
    assert "quota of 1 requests per 1 days" in report.stop_reason
    write.assert_called_once()
    assert report.rows_written == 1
    assert report.rows_pending_at_stop == 0
    assert _recorded(tmp_path) == ["2020"]


# ──────────────────────────────────────────────────────────────────────
# Refus du fournisseur
# ──────────────────────────────────────────────────────────────────────


def _refusal(status: int, body: str) -> Exception:
    """HTTP error raised by the shared session for a refused call."""
    response = mock.Mock(status_code=status, reason="Refused", text=body)
    return requests.exceptions.HTTPError(str(status), response=response)


def _answers(*outcomes):
    """Side effect of ``get``: empty datasets (``None``) or errors, in order."""
    empty = mock.Mock(content=json.dumps({"data": []}).encode())
    return [empty if outcome is None else outcome for outcome in outcomes]


@pytest.mark.parametrize("max_runtime", [None, timedelta(hours=1)])
def test_provider_quota_refusal_stops_the_run(
    tmp_path: Path, clock, max_runtime
) -> None:
    client = _client(auto_load_rate_limit=False)
    # Refus au deuxième appel de la deuxième requête, déjà partiellement obtenue
    client.get.side_effect = _answers(None, None, _refusal(429, "Rate limit exceeded"))

    report = _run(
        tmp_path,
        client,
        _queries("2020", "2021,2022", "2023"),
        max_runtime=max_runtime,
    )

    assert client.get.call_count == 3
    assert report.stopped_early is True
    assert "HTTP 429" in report.stop_reason
    assert (report.processed, report.errors, report.n_queries_remaining) == (1, 0, 2)
    assert _recorded(tmp_path) == ["2020"]


def test_quota_refusal_of_a_freshness_check_stops_the_run(
    tmp_path: Path, clock
) -> None:
    client = _client(auto_load_rate_limit=False)
    queries = _queries("2020")
    _run(tmp_path, client, queries)

    # Second run : le refus porte sur l'appel de disponibilité, dont les échecs
    # ordinaires sont absorbés
    client.get.side_effect = _answers(_refusal(429, "Rate limit exceeded"))
    report = _run(tmp_path, client, queries)

    assert report.stopped_early is True
    assert (report.processed, report.errors) == (0, 0)


def test_invalid_key_is_a_query_failure(tmp_path: Path, clock) -> None:
    client = _client(auto_load_rate_limit=False)
    client.get.side_effect = _answers(
        _refusal(401, "Access denied due to invalid subscription key."), None
    )

    report = _run(tmp_path, client, _queries("2020", "2021"))

    assert report.stopped_early is False
    assert (report.processed, report.errors) == (1, 1)
