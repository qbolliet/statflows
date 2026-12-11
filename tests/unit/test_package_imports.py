"""The package core can be imported without any extra.

``statflows`` and its ``core`` / ``sources`` / ``storage`` subpackages must pull
in neither ``boto3`` ("s3" extra) nor ``duckdb`` / ``dt_ducklake_manager``
("ducklake" extra) on load. The CI "bare-imports" job installs the bare package
and runs ``tests/unit``; locally (extras present) these tests merely check that
the imports succeed.
"""

from __future__ import annotations

import importlib
import sys

import pytest


@pytest.mark.parametrize(
    "module_name",
    [
        "statflows",
        "statflows.core",
        "statflows.sources",
        "statflows.storage",
    ],
)
def test_base_module_imports(module_name: str) -> None:
    module = importlib.import_module(module_name)
    assert isinstance(getattr(module, "__all__", None), list)


def test_toplevel_reexports_one_client_per_provider() -> None:
    import statflows

    for name in ("EurostatClient", "OECDClient", "ComtradeClient", "UNSDClient"):
        assert hasattr(statflows, name), name


def test_client_factory_exported_from_toplevel_only() -> None:
    # ``core.factory`` importe ``sources`` : l'exporter depuis ``statflows.core``
    # créerait un cycle d'import.
    import statflows
    import statflows.core

    for name in ("ClientFactory", "build_client"):
        assert name in statflows.__all__, name
        assert name not in statflows.core.__all__, name


def test_storage_json_importable_without_s3_extra() -> None:
    # Après le découplage : ``Loader`` / ``Saver`` s'importent sans ``boto3`` ;
    # la connexion S3 n'est tentée qu'en présence d'un argument ``bucket``.
    from statflows.storage.json import Loader, Saver

    assert callable(Loader) and callable(Saver)


def test_ducklake_subpackage_importable_without_the_extra() -> None:
    # Alias déprécié : ``dt_ducklake_manager`` n'est importé qu'à l'accès d'un nom
    # réexporté, le module s'importe donc toujours (avec un avertissement).
    with pytest.warns(DeprecationWarning):
        sys.modules.pop("statflows.storage.ducklake.tables", None)
        import statflows.storage.ducklake.tables as tables

    assert tables.TIME_COLUMN == "TIME_PERIOD"
    assert callable(tables.changes_since)


def test_extra_bearing_modules_are_not_imported_eagerly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Purge du cache pour une importation vraiment fraîche ; ``monkeypatch``
    # restaure les modules d'origine au démontage.
    for name in [k for k in list(sys.modules) if k.startswith("statflows")]:
        monkeypatch.delitem(sys.modules, name)

    importlib.import_module("statflows")

    assert "statflows.core.download" not in sys.modules
    assert "statflows.storage.ducklake.tables" not in sys.modules
