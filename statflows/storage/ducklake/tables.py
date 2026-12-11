"""Deprecated alias of :mod:`dt_ducklake_manager.tables`.

The DuckLake table helpers (create-then-upsert writes, fact table existence,
current snapshot, change feed) moved to ``dt-ducklake-manager``, the package
that owns the data contract they write. This module only re-exports them so
that existing imports keep working; it emits a ``DeprecationWarning`` on import
and will be removed in the next minor release of ``statflows``.

Migration:

- import from ``dt_ducklake_manager.tables`` instead (same objects, same
  behaviour);
- ``changes_since`` no longer defaults its time column to the SDMX
  ``TIME_PERIOD``: pass ``time_column="TIME_PERIOD"`` explicitly to keep
  ``min_time_period``. The alias below still applies that default.

The re-exported names are resolved lazily: this module stays importable without
the optional ``ducklake`` extra, and accessing one of them then raises an
``ImportError`` naming the extra.
"""

# Importation des modules
from __future__ import annotations

# Modules de base
import warnings
from collections.abc import Sequence
from types import ModuleType
from typing import TYPE_CHECKING, Any

# Dimension temporelle SDMX : défaut historique de changes_since
from ...core.parsing import TIME_COLUMN

# Annotations seules : la dépendance optionnelle n'est pas chargée à l'import
if TYPE_CHECKING:
    import duckdb
    from dt_ducklake_manager.tables import TableChanges

# Avertissement de dépréciation, émis une fois par importation du module
warnings.warn(
    "statflows.storage.ducklake.tables is deprecated and will be removed in the "
    "next minor release of statflows: import from dt_ducklake_manager.tables "
    "instead, and pass time_column='TIME_PERIOD' to changes_since to keep "
    "min_time_period.",
    DeprecationWarning,
    stacklevel=2,
)

# Noms réexportés tels quels depuis dt_ducklake_manager.tables
_REEXPORTED = (
    "FACT_TABLE",
    "WriteResult",
    "TableChanges",
    "fact_table_exists",
    "write_dataframe",
    "write_dataframe_with_report",
    "current_snapshot",
)

__all__ = [*_REEXPORTED, "TIME_COLUMN", "changes_since"]


# Fonction d'importation paresseuse du module d'accueil
def _tables() -> ModuleType:
    """Import :mod:`dt_ducklake_manager.tables`, naming the extra when missing.

    Returns:
        The :mod:`dt_ducklake_manager.tables` module.

    Raises:
        ImportError: If the optional ``dt-ducklake-manager`` dependency is not
            installed.

    Examples:
        >>> _tables().FACT_TABLE  # doctest: +SKIP
        'fact_table'
    """
    try:
        from dt_ducklake_manager import tables
    except ImportError as exc:
        raise ImportError(
            "The DuckLake table helpers require the optional "
            "'dt-ducklake-manager' dependency. Install it with: "
            "pip install 'statflows[ducklake]'"
        ) from exc
    return tables


# Résolution paresseuse des noms réexportés (PEP 562)
def __getattr__(name: str) -> Any:
    """Resolve a re-exported name from :mod:`dt_ducklake_manager.tables`.

    Args:
        name: Attribute requested on this module.

    Returns:
        The object of the same name in :mod:`dt_ducklake_manager.tables`.

    Raises:
        ImportError: If ``dt-ducklake-manager`` is not installed.
        AttributeError: If ``name`` is not one of the re-exported names.
    """
    if name in _REEXPORTED:
        return getattr(_tables(), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


# Liste des attributs, noms paresseux compris
def __dir__() -> list[str]:
    """List the module attributes, including the lazily re-exported names.

    Returns:
        The sorted attribute names.
    """
    return sorted({*globals(), *_REEXPORTED})


# Fonction de lecture des changements, avec le défaut historique TIME_PERIOD
def changes_since(
    conn: duckdb.DuckDBPyConnection,
    catalog_alias: str,
    schema: str,
    since_snapshot: int | None,
    *,
    time_column: str | None = TIME_COLUMN,
    key_columns: Sequence[str] | None = None,
    until_snapshot: int | None = None,
    **kwargs: Any,
) -> TableChanges:
    """Deprecated: call :func:`dt_ducklake_manager.tables.changes_since`.

    Same function, except that ``time_column`` keeps its historical default,
    the SDMX time dimension ``TIME_PERIOD``.

    Args:
        conn: Open DuckLake connection.
        catalog_alias: Alias under which the catalog is attached.
        schema: Schema of the table.
        since_snapshot: Watermark snapshot (exclusive), ``None`` for a first
            run.
        time_column: Column whose minimum over the changed rows is reported.
            Defaults to ``TIME_PERIOD``.
        key_columns: Columns whose changed value tuples are collected.
        until_snapshot: Upper bound of the changes (inclusive).
        **kwargs: Other keyword arguments of the new function (``table``).

    Returns:
        The ``TableChanges`` returned by the new function.

    Raises:
        ImportError: If ``dt-ducklake-manager`` is not installed.
        ValueError: As raised by the new function (watermark ahead of the
            catalog, expired snapshots, missing key column).

    Examples:
        >>> changes = changes_since(conn, "db", "namq_10_gdp", 12)  # doctest: +SKIP
        >>> changes.min_time_period  # doctest: +SKIP
        '2024-Q3'
    """
    return _tables().changes_since(
        conn,
        catalog_alias,
        schema,
        since_snapshot,
        time_column=time_column,
        key_columns=key_columns,
        until_snapshot=until_snapshot,
        **kwargs,
    )
