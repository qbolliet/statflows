"""DuckLake persistence (``ducklake`` extra) — deprecated.

The DuckLake table helpers now live in ``dt_ducklake_manager.tables``.
:mod:`statflows.storage.ducklake.tables` only re-exports them, emits a
``DeprecationWarning`` on import, and will be removed in the next minor release.
The subpackage stays empty on load: nothing is imported, and no warning is
emitted, until ``tables`` is imported explicitly.
"""
