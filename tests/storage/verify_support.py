"""Synthetic installations and tampering shared by the verification tests."""

from __future__ import annotations

import hashlib
import sqlite3
from datetime import date
from typing import TYPE_CHECKING, cast

from aegis_alpha.storage.verification import verify_workspace
from aegis_alpha.storage.workspace import initialize, open_workspace

if TYPE_CHECKING:
    from pathlib import Path


def sqlite_source(path: Path) -> str:
    connection = sqlite3.connect(path)
    try:
        connection.execute("PRAGMA journal_mode=DELETE")
        connection.execute("CREATE TABLE notes(label TEXT, amount INTEGER)")
        connection.executemany("INSERT INTO notes VALUES (?,?)", [("a", 1), ("b", 2)])
        connection.commit()
    finally:
        connection.close()
    path.chmod(0o600)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def digest_home(tmp_path: Path) -> tuple[Path, dict[str, str], dict[str, object]]:
    """An installation with a SQLite source, two Arrow sources and a two-link promoted chain.

    Returns the home, the tables a test tampers with and the deep verification report.
    """
    from aegis_alpha.storage import source_library  # noqa: PLC0415
    from aegis_alpha.storage.promotion.engine import promote  # noqa: PLC0415
    from tests.storage.promotion_support import (  # noqa: PLC0415
        add_source,
        at,
        bar,
        register_symbols,
        spec,
    )

    home = tmp_path / "home"
    initialize(home)
    snapshot = tmp_path / "notes.sqlite3"
    with open_workspace(home, writable=True, strategy_write=True) as workspace:
        source_library.import_sqlite(workspace, snapshot, "notes", sqlite_source(snapshot))
        first_pin = add_source(
            workspace, [bar("AAA.KO", date(2025, 1, 2), 100.0, retrieved=at("2025-01-10"))], tag="a"
        )
        identity = register_symbols(workspace, first_pin["source_id"])
        first = promote(workspace, *spec([first_pin], identity), apply=True)
        second_pin = add_source(
            workspace, [bar("AAA.KO", date(2025, 1, 3), 101.0, retrieved=at("2025-01-11"))], tag="b"
        )
        promote(
            workspace,
            *spec([second_pin], identity, parent=str(first["generation_id"])),
            apply=True,
        )
        tables = {
            "bars": str(
                source_library.list_tables(workspace, second_pin["source_id"])[0]["target"]
            ),
            "notes": str(source_library.list_tables(workspace, "notes")[0]["target"]),
            "ancestor": str(first["generation_id"]),
        }
    with open_workspace(home) as workspace:
        deep = verify_workspace(workspace, deep=True)
    assert deep["dataset_versions"] == len((first_pin, second_pin))
    assert deep["source_library"] == {"sources": 3, "tables": 3, "rows": 4, "linked": 2}
    return home, tables, deep


def tamper(home: Path, store: str, statement: str) -> None:
    with open_workspace(home, writable=True, strategy_write=True) as workspace:
        connection = workspace.market if store == "market" else workspace.strategies
        assert connection is not None
        connection.execute(statement)
        if store == "strategies":
            cast("sqlite3.Connection", connection).commit()
