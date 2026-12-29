"""``aas db verify --since``: what a scoped verification checks, and when it must not scope.

Every home is synthetic. Expected outcomes come from the requirement: a scoped run checks
what changed since the previous report as a full run does, checks nothing it cannot prove
old less, and says which of the two it ran.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from contextlib import closing
from datetime import UTC, date, datetime
from types import SimpleNamespace
from typing import TYPE_CHECKING

import duckdb
import pytest

from aegis_alpha import compute_resources as resources
from aegis_alpha.application.cli import main
from aegis_alpha.storage import publication, source_library
from aegis_alpha.storage.backup import backup
from aegis_alpha.storage.import_document import parse_import
from aegis_alpha.storage.input_pins import register_convention
from aegis_alpha.storage.promotion.engine import promote
from aegis_alpha.storage.state import complete_operation, prepare_operation
from aegis_alpha.storage.verification import verify_workspace
from aegis_alpha.storage.verify_scope import COVERAGE_FORMAT, memory_sample, verify_report
from aegis_alpha.storage.workspace import open_workspace
from tests.storage.promotion_support import add_source, at, bar, spec
from tests.storage.test_input_pins import A
from tests.storage.test_publication import document
from tests.storage.verify_support import digest_home, tamper

if TYPE_CHECKING:
    from pathlib import Path

PHASES = {
    "scope",
    "core_names",
    "sqlite_integrity",
    "membership",
    "publications",
    "market_audit",
    "raw",
    "strategies",
    "documents",
    "runs",
    "catalog",
    "sources",
}
ADDED = {"scope", "scope_fallback", "scoped", "coverage", "phase_seconds", "phase_memory"}
# What every memory sample holds on every platform while the market connection is open.
ALWAYS_SAMPLED = {"rss_peak_bytes", "duckdb_memory_bytes", "duckdb_temporary_bytes"}


def _report(home: Path, since: Path | None = None, *, deep: bool = False) -> dict[str, object]:
    with open_workspace(home) as workspace:
        return verify_report(workspace, deep=deep, since=since)


def _save(tmp_path: Path, report: dict[str, object], name: str = "previous.json") -> Path:
    path = tmp_path / name
    path.write_text(json.dumps(report))
    return path


def _logical(report: dict[str, object]) -> dict[str, object]:
    return {key: value for key, value in report.items() if key not in ADDED}


def _grow(home: Path, tag: str, *, promoted: bool = True) -> dict[str, str]:
    """Add a new source, and by default a generation of its own dataset, to ``home``."""
    with open_workspace(home, writable=True, strategy_write=True) as workspace:
        pin = add_source(
            workspace,
            [
                bar("AAA.KO", date(2025, 2, 3), 110.0, retrieved=at("2025-02-10")),
                bar("AAA.KO", date(2025, 2, 4), 111.0, retrieved=at("2025-02-10")),
            ],
            tag=tag,
        )
        grown = {
            "source": pin["source_id"],
            "table": str(source_library.list_tables(workspace, pin["source_id"])[0]["target"]),
        }
        if promoted:
            snapshot_id, content_hash = workspace.state.execute(
                "SELECT snapshot_id,content_hash FROM identity_snapshots"
            ).fetchone()
            identity = {"snapshot_id": snapshot_id, "content_hash": content_hash}
            report = promote(
                workspace, *spec([pin], identity, dataset=f"prices.kr.{tag}"), apply=True
            )
            grown["generation"] = str(report["generation_id"])
    return grown


def _drop_a_row(home: Path, generation: str) -> None:
    tamper(
        home,
        "market",
        f"DELETE FROM prices WHERE rowid IN (SELECT rowid FROM prices "  # noqa: S608 -- synthetic id
        f"WHERE generation_id='{generation}' LIMIT 1)",
    )


def _corrupt_raw(home: Path, source_id: str) -> None:
    """Change a source's original file without changing its size."""
    with open_workspace(home) as workspace:
        relative = workspace.state.execute(
            "SELECT relative_path FROM source_files WHERE snapshot_id=?", ("sl:" + source_id,)
        ).fetchone()[0]
        path = workspace.paths.raw / relative
    data = bytearray(path.read_bytes())
    data[0] ^= 1
    path.chmod(0o600)
    path.write_bytes(bytes(data))


def _first_source(home: Path) -> str:
    with open_workspace(home) as workspace:
        return str(
            workspace.state.execute(
                "SELECT substr(snapshot_id,4) FROM source_files WHERE snapshot_id LIKE 'sl:%' "
                "ORDER BY snapshot_id LIMIT 1"
            ).fetchone()[0]
        )


def test_a_generation_promoted_after_the_previous_report_is_fully_checked(tmp_path: Path) -> None:
    home, _, _ = digest_home(tmp_path)
    previous = _save(tmp_path, _report(home))
    grown = _grow(home, "c")
    assert _report(home, previous)["scope"] == "since"
    _drop_a_row(home, grown["generation"])
    with pytest.raises(ValueError, match=r"\S"):
        _report(home, previous)


@pytest.mark.parametrize("old", ["generation", "source_table", "raw_file"])
def test_boundary_scoped_verify_does_not_recheck_records_it_proved_old(
    tmp_path: Path, old: str
) -> None:
    """Contract: a scoped run trusts old records, and only a full run finds their damage.

    After a full report, an unrelated source and generation arrive in another dataset.
    Damage to a record the previous report covered, in a chain, source or raw file the new
    records do not touch, passes ``--since`` with ``scope == "since"`` and fails the full
    verification. That is the stated cost of scoping; the full run is the one before
    install, backup and restore.
    """
    home, tables, _ = digest_home(tmp_path)
    previous = _save(tmp_path, _report(home))
    source = _first_source(home)
    _grow(home, "c")
    if old == "generation":
        _drop_a_row(home, tables["ancestor"])
    elif old == "source_table":
        tamper(home, "strategies", f'DELETE FROM "{tables["notes"]}" WHERE _aas_ordinal = 1')  # noqa: S608
    else:
        _corrupt_raw(home, source)
    scoped = _report(home, previous)
    assert scoped["scope"] == "since"
    assert "scope_fallback" not in scoped
    with pytest.raises((ValueError, OSError)):
        _report(home)


@pytest.mark.parametrize("damage", ["table", "raw_file"])
def test_a_new_source_is_checked_as_a_full_run_checks_it(tmp_path: Path, damage: str) -> None:
    home, _, _ = digest_home(tmp_path)
    previous = _save(tmp_path, _report(home))
    grown = _grow(home, "c", promoted=False)
    assert _report(home, previous)["scope"] == "since"
    if damage == "table":
        tamper(home, "market", f'DELETE FROM "{grown["table"]}" WHERE _aas_ordinal = 1')  # noqa: S608
    else:
        _corrupt_raw(home, grown["source"])
    with pytest.raises((ValueError, OSError)):
        _report(home, previous)
    with pytest.raises((ValueError, OSError)):
        _report(home)


def test_pending_and_orphan_records_after_the_report_are_reported_as_a_full_run_does(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _ = digest_home(tmp_path)
    previous = _save(tmp_path, _report(home))

    def crash(*_args: object) -> None:
        raise RuntimeError("synthetic pending publication")

    with monkeypatch.context() as patched:
        patched.setattr(publication, "_complete_publication", crash)
        with (
            open_workspace(home, writable=True) as workspace,
            pytest.raises(RuntimeError, match="pending"),
        ):
            publication.publish_document(workspace, parse_import(document()))
    scoped = _report(home, previous)
    full = _report(home)
    assert scoped["scope"] == "since"
    assert scoped["pending_operations"] == full["pending_operations"] == 1
    assert scoped["orphan_generations"] == full["orphan_generations"] == ["synthetic-generation"]
    assert _logical(scoped) == _logical(full)


def _after_report(case: str, home: Path, report: dict[str, object]) -> str | None:
    """Make ``case`` true of the previous ``report``; return the text to save, if it is not it."""
    coverage = report["coverage"]
    assert isinstance(coverage, dict)
    cursor = coverage["checked_through_us"]
    texts = {
        "missing": None,
        "invalid_json": "{",
        "array": "[]",
        "no_coverage": json.dumps(_logical(report)),
        "unverified": json.dumps({**report, "verified": False}),
        "other_installation": json.dumps(
            {**report, "coverage": {**coverage, "installation_id": "f" * 32}}
        ),
        "edited_count": json.dumps({**report, "coverage": {**coverage, "generations": 1}}),
        "oversized_cursor": json.dumps(
            {**report, "coverage": {**coverage, "checked_through_us": 2**63}}
        ),
    }
    if case in texts:
        return texts[case]
    if case == "unknown_operation":
        with open_workspace(home, writable=True) as workspace:
            prepare_operation(
                workspace.state,
                operation_id="mystery",
                kind="mystery",
                request_hash="a" * 64,
                target_id="x",
                expected_parent=None,
                payload_hash="b" * 64,
            )
            complete_operation(workspace.state, "mystery", "a" * 64)
    else:
        # A real write whose completion the clock stamps before the previous cursor.
        stepped = datetime.fromtimestamp((cursor - 1000) / 1e6, UTC)
        with open_workspace(home, writable=True, strategy_write=True) as workspace:
            row = bar("AAA.KO", date(2025, 3, 3), 1.0, retrieved=at("2025-03-04"))
            add_source(workspace, [row], tag="z", linked=stepped)
    return json.dumps(report)


FALLBACKS = {
    "missing": "no_previous_report",
    "invalid_json": "malformed_report",
    "array": "malformed_report",
    "no_coverage": "malformed_report",
    "unverified": "malformed_report",
    "other_installation": "foreign_installation",
    "edited_count": "coverage_changed",
    "oversized_cursor": "malformed_report",
    "unknown_operation": "unknown_operation",
    "clock_stepped_back": "coverage_changed",
}


@pytest.mark.parametrize(("case", "reason"), FALLBACKS.items())
def test_an_unusable_previous_report_runs_the_full_verification(
    tmp_path: Path, case: str, reason: str
) -> None:
    home, _, _ = digest_home(tmp_path)
    report = _report(home)
    text = _after_report(case, home, report)
    path = tmp_path / "previous.json"
    if text is not None:
        path.write_text(text)
    fallback = _report(home, path)
    assert (fallback["scope"], fallback["scope_fallback"]) == ("full", reason)
    assert "scoped" not in fallback
    assert fallback["verified"] is True


@pytest.mark.parametrize("case", ["missing", "edited_count", "clock_stepped_back"])
def test_a_fallback_still_catches_damage_to_an_old_generation(tmp_path: Path, case: str) -> None:
    home, tables, _ = digest_home(tmp_path)
    text = _after_report(case, home, _report(home))
    path = tmp_path / "previous.json"
    if text is not None:
        path.write_text(text)
    _drop_a_row(home, tables["ancestor"])
    with pytest.raises(ValueError, match=r"\S"):
        _report(home, path)


def test_a_convention_without_an_operation_record_is_still_checked(tmp_path: Path) -> None:
    home, _, _ = digest_home(tmp_path)
    previous = _save(tmp_path, _report(home))
    with open_workspace(home, writable=True) as workspace:
        register_convention(workspace.state, A, expected_file_sha256=hashlib.sha256(A).hexdigest())
    assert _report(home, previous)["scope"] == "since"
    # The table is immutable through the workspace, so edit the closed store as damage would.
    with closing(sqlite3.connect(home / "state.sqlite3")) as connection:
        triggers = connection.execute(
            "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name='conventions'"
        ).fetchall()
        for name, _ in triggers:
            connection.execute(f'DROP TRIGGER "{name}"')
        connection.execute("UPDATE conventions SET content_hash=?", ("0" * 64,))
        for _, sql in triggers:
            connection.execute(sql)
        connection.commit()
    with pytest.raises(ValueError, match="convention"):
        _report(home, previous)


def test_scoping_never_weakens_backup_or_the_default_report(tmp_path: Path) -> None:
    home, tables, _ = digest_home(tmp_path)
    with open_workspace(home) as workspace:
        assert not ADDED & verify_workspace(workspace).keys()
    previous = _save(tmp_path, _report(home))
    _grow(home, "c")
    _drop_a_row(home, tables["ancestor"])
    assert _report(home, previous)["scope"] == "since"
    with pytest.raises(ValueError, match=r"\S"):
        backup(home, tmp_path / "refused")
    assert not (tmp_path / "refused").exists()


def _assert_phase_memory(report: dict[str, object]) -> None:
    """Every timed phase has a start and an end sample of byte counts, and nothing else."""
    memory = report["phase_memory"]
    assert isinstance(memory, dict)
    assert isinstance(report["phase_seconds"], dict)
    assert set(memory) == set(report["phase_seconds"])
    for samples in memory.values():
        assert set(samples) == {"start", "end"}
        for sample in samples.values():
            assert set(sample) >= ALWAYS_SAMPLED
            assert all(type(value) is int and value >= 0 for value in sample.values())


def test_phase_seconds_memory_and_logical_equality_of_scoped_and_full_reports(
    tmp_path: Path,
) -> None:
    home, _, _ = digest_home(tmp_path)
    full = _report(home)
    previous = _save(tmp_path, full)
    _grow(home, "c")
    scoped = _report(home, previous)
    complete = _report(home)
    full_phases = full["phase_seconds"]
    scoped_phases = scoped["phase_seconds"]
    assert isinstance(full_phases, dict)
    assert isinstance(scoped_phases, dict)
    assert full["scope"] == "full"
    assert "scope_fallback" not in full
    assert set(full_phases) == PHASES
    assert set(scoped_phases) == PHASES - {"sqlite_integrity"}
    assert all(
        isinstance(v, float) and v >= 0 for v in (*full_phases.values(), *scoped_phases.values())
    )
    for report in (full, scoped, complete):
        _assert_phase_memory(report)
    json.dumps(full["phase_memory"])
    assert _logical(scoped) == _logical(complete)
    assert set(scoped) == set(complete) - {"scope_fallback"} | {"scoped"}
    coverage = scoped["coverage"]
    assert isinstance(coverage, dict)
    assert coverage["format"] == COVERAGE_FORMAT


def test_verify_passes_when_no_process_memory_source_is_readable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _ = digest_home(tmp_path)
    expected = _logical(_report(home))
    monkeypatch.setattr(resources, "_PROC_ROOT", tmp_path / "no-proc")
    report = _report(home)
    assert _logical(report) == expected
    _assert_phase_memory(report)


def _duckdb_bytes(report: dict[str, object], name: str, edge: str) -> int:
    memory = report["phase_memory"]
    assert isinstance(memory, dict)
    return int(memory[name][edge]["duckdb_memory_bytes"])


def test_a_read_only_verify_releases_the_audits_duckdb_buffers_before_raw(
    tmp_path: Path,
) -> None:
    """Only a read-only verification reopens its market; both report the same."""
    home, _, _ = digest_home(tmp_path)
    read_only = _report(home)
    assert _duckdb_bytes(read_only, "raw", "start") < _duckdb_bytes(
        read_only, "market_audit", "end"
    )
    with open_workspace(home, writable=True) as workspace:
        market = workspace.market
        writable = verify_report(workspace)
        # Backup, compact and migrate verify on their writable handle and go on using it.
        assert workspace.market is market
        assert market.execute("SELECT count(*) FROM store_info").fetchone() == (1,)
    assert _duckdb_bytes(writable, "raw", "start") == _duckdb_bytes(writable, "market_audit", "end")
    assert _logical(writable) == _logical(read_only)


def test_a_closed_market_connection_leaves_duckdb_out_of_the_sample() -> None:
    connection = duckdb.connect()
    connection.close()
    sample = memory_sample(connection)
    assert "rss_peak_bytes" in sample
    assert not {"duckdb_memory_bytes", "duckdb_temporary_bytes"} & set(sample)


def test_arrow_memory_is_read_only_when_pyarrow_is_already_imported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = duckdb.connect()
    monkeypatch.delitem(sys.modules, "pyarrow", raising=False)
    assert not {"arrow_allocated_bytes", "arrow_peak_bytes"} & set(memory_sample(connection))
    assert "pyarrow" not in sys.modules

    def pool(peak: int | None) -> SimpleNamespace:
        return SimpleNamespace(
            default_memory_pool=lambda: SimpleNamespace(
                bytes_allocated=lambda: 5, max_memory=lambda: peak
            )
        )

    monkeypatch.setitem(sys.modules, "pyarrow", pool(7))
    sample = memory_sample(connection)
    assert (sample["arrow_allocated_bytes"], sample["arrow_peak_bytes"]) == (5, 7)
    monkeypatch.setitem(sys.modules, "pyarrow", pool(None))
    sample = memory_sample(connection)
    assert (sample["arrow_allocated_bytes"], "arrow_peak_bytes" in sample) == (5, False)


def test_a_scoped_report_is_the_next_runs_previous_report(tmp_path: Path) -> None:
    home, _, _ = digest_home(tmp_path)
    full = _save(tmp_path, _report(home), "full.json")
    first = _grow(home, "d")
    middle = _report(home, full)
    assert middle["scope"] == "since"
    assert middle["scoped"] == {"generations": 1, "sources": 1, "source_files": 1}
    scoped_report = _save(tmp_path, middle, "scoped.json")
    second = _grow(home, "c")
    latest = _report(home, scoped_report)
    # The first change is old under the scoped report, so only the second is new.
    assert latest["scope"] == "since"
    assert latest["scoped"] == {"generations": 1, "sources": 1, "source_files": 1}
    _drop_a_row(home, first["generation"])
    assert _report(home, scoped_report)["scope"] == "since"
    _drop_a_row(home, second["generation"])
    with pytest.raises(ValueError, match=r"\S"):
        _report(home, scoped_report)


def test_the_cli_runs_a_scoped_verify_from_a_saved_report(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    home, _, _ = digest_home(tmp_path)
    assert main(["--home", str(home), "db", "verify"]) == 0
    first = json.loads(capsys.readouterr().out)
    assert first["scope"] == "full"
    previous = tmp_path / "verify-report.json"
    previous.write_text(json.dumps(first))
    _grow(home, "c")
    assert main(["--home", str(home), "db", "verify", "--since", str(previous)]) == 0
    scoped = json.loads(capsys.readouterr().out)
    assert scoped["scope"] == "since"
    assert scoped["scoped"]["generations"] == 1
    assert scoped["dataset_versions"] == first["dataset_versions"] + 1
    # Redirecting onto the file --since reads leaves it empty: the run falls back to full.
    previous.write_text("")
    assert main(["--home", str(home), "db", "verify", "--since", str(previous)]) == 0
    assert json.loads(capsys.readouterr().out)["scope_fallback"] == "malformed_report"
