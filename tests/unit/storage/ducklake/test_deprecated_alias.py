"""The deprecated alias ``statflows.storage.ducklake.tables``.

The DuckLake table helpers moved to ``dt_ducklake_manager.tables``. The alias
warns on import, re-exports the very same objects, keeps the historical
``TIME_PERIOD`` default of ``changes_since``, and stays importable without the
"ducklake" extra (a re-exported name then raises an ``ImportError`` naming the
extra). statflows' own code never goes through it.
"""

from __future__ import annotations

import importlib
import sys
import warnings
from types import ModuleType
from typing import Any

import pytest

# Nom du module déprécié
ALIAS = "statflows.storage.ducklake.tables"
# Noms réexportés depuis dt_ducklake_manager.tables
REEXPORTED = (
    "FACT_TABLE",
    "WriteResult",
    "TableChanges",
    "fact_table_exists",
    "write_dataframe",
    "write_dataframe_with_report",
    "current_snapshot",
)


# Fonction d'importation à froid de l'alias
def _fresh_alias(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Import the alias again, so that its module-level warning is emitted."""
    monkeypatch.delitem(sys.modules, ALIAS, raising=False)
    return importlib.import_module(ALIAS)


@pytest.fixture
def ducklake_manager_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make ``dt_ducklake_manager`` non-importable for the duration of the test."""
    monkeypatch.setitem(sys.modules, "dt_ducklake_manager", None)
    for name in [k for k in list(sys.modules) if k.startswith("dt_ducklake_manager.")]:
        monkeypatch.delitem(sys.modules, name)


# ──────────────────────────────────────────────────────────────────────
# Avertissement et importation sans l'extra
# ──────────────────────────────────────────────────────────────────────


def test_import_emits_deprecation_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.warns(DeprecationWarning, match=r"dt_ducklake_manager\.tables"):
        _fresh_alias(monkeypatch)


def test_subpackage_import_does_not_warn(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delitem(sys.modules, "statflows.storage.ducklake", raising=False)
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        importlib.import_module("statflows.storage.ducklake")


def test_alias_importable_without_the_extra(
    ducklake_manager_absent: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.warns(DeprecationWarning):
        alias = _fresh_alias(monkeypatch)

    # Constante SDMX locale disponible, noms réexportés indisponibles
    assert alias.TIME_COLUMN == "TIME_PERIOD"
    with pytest.raises(ImportError, match=r"statflows\[ducklake\]") as excinfo:
        _ = alias.write_dataframe
    assert "dt-ducklake-manager" in str(excinfo.value)
    with pytest.raises(ImportError, match=r"statflows\[ducklake\]"):
        alias.changes_since(None, "db", "s1", None)


def test_from_import_without_the_extra_names_the_extra(
    ducklake_manager_absent: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.warns(DeprecationWarning):
        _fresh_alias(monkeypatch)

    with pytest.raises(ImportError, match=r"statflows\[ducklake\]"):
        from statflows.storage.ducklake.tables import FACT_TABLE  # noqa: F401


def test_unknown_attribute_raises_attribute_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.warns(DeprecationWarning):
        alias = _fresh_alias(monkeypatch)

    with pytest.raises(AttributeError, match="_written_key_groups"):
        _ = alias._written_key_groups


# ──────────────────────────────────────────────────────────────────────
# Réexport (extra présent)
# ──────────────────────────────────────────────────────────────────────


@pytest.fixture
def new_tables() -> ModuleType:
    """The ``dt_ducklake_manager.tables`` module (skips without the extra)."""
    return pytest.importorskip(
        "dt_ducklake_manager.tables",
        reason="requiert l'extra « ducklake » (dt_ducklake_manager absent)",
    )


@pytest.mark.parametrize("name", REEXPORTED)
def test_reexports_the_same_objects(
    name: str, new_tables: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.warns(DeprecationWarning):
        alias = _fresh_alias(monkeypatch)

    assert getattr(alias, name) is getattr(new_tables, name)
    assert name in alias.__all__
    assert name in dir(alias)


def test_changes_since_keeps_the_time_period_default(
    new_tables: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    # Espion à la place de la fonction déplacée
    def spy(*args: Any, **kwargs: Any) -> str:
        calls.append((args, kwargs))
        return "changes"

    monkeypatch.setattr(new_tables, "changes_since", spy)
    with pytest.warns(DeprecationWarning):
        alias = _fresh_alias(monkeypatch)

    # Défaut historique, puis surcharge explicite et options transmises
    assert alias.changes_since("conn", "db", "s1", 3) == "changes"
    alias.changes_since(
        "conn",
        "db",
        "s1",
        None,
        time_column=None,
        key_columns=["geo"],
        until_snapshot=7,
        table="t",
    )

    assert calls == [
        (
            ("conn", "db", "s1", 3),
            {"time_column": "TIME_PERIOD", "key_columns": None, "until_snapshot": None},
        ),
        (
            ("conn", "db", "s1", None),
            {
                "time_column": None,
                "key_columns": ["geo"],
                "until_snapshot": 7,
                "table": "t",
            },
        ),
    ]


def test_orchestrator_does_not_use_the_alias(
    new_tables: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Importation à froid de l'orchestrateur : aucun avertissement de l'alias
    for name in ("statflows.core.download", ALIAS):
        monkeypatch.delitem(sys.modules, name, raising=False)
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        importlib.import_module("statflows.core.download")

    assert ALIAS not in sys.modules
