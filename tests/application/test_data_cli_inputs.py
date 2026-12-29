"""Native pinned price reads over retained synthetic sources, never providers."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
from contextlib import ExitStack
from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path

import pytest

from aegis_alpha.application.compute_cli import price_compute
from aegis_alpha.compute_resources import compute_lease
from aegis_alpha.storage.backup import backup, restore
from aegis_alpha.storage.locks import file_lock
from aegis_alpha.storage.market_inputs import GenerationPin, PriceInputRequest, load_pinned_prices
from aegis_alpha.storage.publication import json_value
from aegis_alpha.storage.workspace import open_workspace, write_json
from tests.application.data_cli_support import (
    DAY,
    at,
    hashed,
    install,
    limit_compute,
    lock_event,
    obj,
    observed_read,
    ok,
    pin,
)
from tests.application.test_storage_cli import run_cli
from tests.storage.test_membership_pins import candidate, legal_insert, state_image


@pytest.fixture(scope="module")
def registered(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict[str, Path]]:
    return install(tmp_path_factory.mktemp("data-cli-inputs"))


@pytest.fixture(autouse=True)
def compute(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    limit_compute(monkeypatch, tmp_path)


def request(home: Path) -> dict[str, object]:
    """Every request field is explicit, including nullable evidence and decision cutoffs."""
    return {
        "schema_version": "aas-price-input-request-v1",
        "prices": {
            "pin": pin(home, "synthetic-prices"),
            "sessions_pin": pin(home, "sessions"),
            "instrument_ids": ["ASSET_A"],
            "session_dates": ["2026-01-02", "2026-01-03"],
            "currency": "USD",
            "basis": "unadjusted",
            "price_role": "canonical",
            "calendar_id": "CAL",
            "venue": "SYNTHETIC",
            "timezone_version": "synthetic-v1",
            "interval": "1d",
            "mode": "strict_pit",
            "identity_pin": None,
            "universe_pin": None,
        },
        "decision": {"at_us": 30, "session_date": "2026-01-03", "ingestion_cutoff_us": None},
    }


def read(home: Path, body: dict[str, object]) -> dict[str, object]:
    path = home.parent / "request.json"
    path.write_text(json.dumps(body))
    return hashed(home, "read-prices", path)


def test_pinned_read_survives_later_version(registered: tuple[Path, dict[str, Path]]) -> None:
    # Given an exact old pin, not latest, and an explicit two-cell grid.
    home, specs = registered
    body = request(home)
    before = read(home, body)
    hashed(home, "register-prices", specs["second"])
    # When rereading the old pin and projecting the new full revision chain.
    assert read(home, body) == before
    obj(body["prices"])["pin"] = pin(home, "synthetic-prices", "2")
    early = read(home, body)
    obj(body["decision"])["at_us"] = 40
    late = read(home, body)
    # Then literal independent prices and links expose revision visibility, not head substitution.
    assert at(before, "rows", 0, "close") == at(early, "rows", 0, "close") == "11.000000000000"
    assert at(late, "rows", 0, "close") == "11.125000000000"
    assert at(late, "rows", 0, "supersedes_revision_id") == "r1"
    assert at(before, "coverage", "expected_count") == 2  # noqa: PLR2004 -- two requested dates
    assert at(before, "coverage", "present_count") == 1
    assert at(before, "coverage", "certified") is False
    assert at(before, "coverage", "cells", 1, "reasons") == [
        "missing_session",
        "missing_price",
        "missing_sell_open",
    ]
    price_pin = pin(home, "synthetic-prices", "2")
    sessions_pin = pin(home, "sessions")
    with price_compute() as budget, open_workspace(home) as workspace:
        assert budget is not None
        series = load_pinned_prices(
            workspace,
            PriceInputRequest(
                pin=GenerationPin(**price_pin),
                sessions_pin=GenerationPin(**sessions_pin),
                instrument_ids=("ASSET_A",),
                session_dates=(DAY, date(2026, 1, 3)),
                currency="USD",
                basis="unadjusted",
                price_role="canonical",
                calendar_id="CAL",
                venue="SYNTHETIC",
                timezone_version="synthetic-v1",
                interval="1d",
                mode="strict_pit",
                identity_pin=None,
                universe_pin=None,
            ),
            budget=budget,
        )
        projected = series.project_as_of(40, session_date=date(2026, 1, 3))
    assert late["rows"] == json_value([dict(row) for row in projected.rows])
    assert late["coverage"] == json_value(
        {
            **asdict(projected.coverage),
            "expected_count": projected.coverage.expected_count,
            "present_count": projected.coverage.present_count,
            "complete": projected.coverage.complete,
        }
    )


@pytest.mark.parametrize(
    ("location", "value"),
    [
        (("ignored",), True),
        (("prices", "pin", "version"), "latest"),
        (("prices", "pin", "chain_hash"), "0" * 64),
        (("decision", "session_date"), "20260103"),
        (("decision", "at_us"), True),
        (("prices", "instrument_ids"), "ASSET_A"),
        (("prices", "pin", "default"), True),
        (("prices", "identity_pin"), {"snapshot_id": "x", "content_hash": "0" * 64}),
        (
            ("prices", "universe_pin"),
            {"universe_id": "x", "version": "1", "content_hash": "0" * 64},
        ),
        (("prices", "sessions_pin"), {}),
    ],
)
def test_incompatible_request_fails_closed(
    registered: tuple[Path, dict[str, Path]],
    tmp_path: Path,
    location: tuple[str, ...],
    value: object,
) -> None:
    # Given an incompatible request field, When reading, Then no substitution or partial result.
    home, _ = registered
    body = request(home)
    target = body
    for key in location[:-1]:
        target = obj(target[key])
    target[location[-1]] = value
    rejected(home, tmp_path / "request.json", json.dumps(body).encode())


@pytest.mark.parametrize("kind", ["identity", "universe"])
def test_registered_membership_temporal_cli_backup_and_mutation(
    registered: tuple[Path, dict[str, Path]],
    tmp_path: Path,
    kind: str,
) -> None:
    original, _ = registered
    home = Path(shutil.copytree(original, tmp_path / "membership"))
    with open_workspace(home, writable=True) as workspace:
        exact = candidate(workspace, kind)
    body = request(home)
    obj(body["prices"])[kind + "_pin"] = asdict(exact)
    selected = read(home, body)
    assert at(selected, "rows", 0, "close") == "11.000000000000"
    assert at(selected, "coverage", "cells", 0, "reasons") == []
    assert at(selected, "coverage", "cells", 1, "reasons") == [
        "missing_session",
        "missing_price",
        "missing_sell_open",
    ]
    assert at(selected, "coverage", "certified") is False
    obj(body["decision"])["at_us"] = 35
    excluded = read(home, body)
    assert excluded["rows"] == []
    assert at(excluded, "coverage", "cells", 0, "reasons") == [
        "identity_unavailable" if kind == "identity" else "outside_universe"
    ]
    backup_root = Path(str(backup(home)["backup_root"]))
    restored = tmp_path / "membership-restored"
    restore(backup_root, restored)
    assert read(restored, body) == excluded
    obj(body["decision"])["at_us"] = 30
    assert read(restored, body) == selected
    with open_workspace(restored, writable=True) as workspace:
        legal_insert(workspace, kind)
        workspace.state.commit()
        before = state_image(workspace)
    error = rejected(restored, tmp_path / "mutated.json", json.dumps(body).encode())
    assert "membership" in error
    assert "mismatch" in error
    with open_workspace(restored) as workspace:
        assert state_image(workspace) == before


@pytest.mark.parametrize("field", ["pin", "sessions_pin", "identity_pin", "universe_pin", "mode"])
def test_no_implicit_pin_or_mode(
    registered: tuple[Path, dict[str, Path]],
    tmp_path: Path,
    field: str,
) -> None:
    # Given an omitted field, When parsing, Then even nullable pins/default API modes are required.
    home, _ = registered
    body = request(home)
    del obj(body["prices"])[field]
    rejected(home, tmp_path / "request.json", json.dumps(body).encode())


def rejected(home: Path, path: Path, raw: bytes) -> str:
    path.write_bytes(raw)
    result = run_cli(
        "data",
        "read-prices",
        "--request",
        str(path),
        "--sha256",
        hashlib.sha256(raw).hexdigest(),
        home=home,
    )
    assert result.returncode == 1, result.stderr
    assert result.stdout == ""
    assert len(result.stderr.encode()) < 1024  # noqa: PLR2004 -- bounded CLI diagnostic
    error = json.loads(result.stderr)["error"]
    assert isinstance(error, str)
    assert error
    return error


@pytest.mark.parametrize("encoding", ["utf-16-le", "utf-16-be", "utf-32-le", "utf-32-be"])
def test_bomless_non_utf8_request_is_rejected(
    registered: tuple[Path, dict[str, Path]], tmp_path: Path, encoding: str
) -> None:
    # Given valid generated pins encoded without a BOM and hashed as their exact file bytes.
    home, _ = registered
    raw = json.dumps(request(home)).encode(encoding)
    # When the real CLI admits the request, Then no encoding autodetection may reach the reader.
    rejected(home, tmp_path / "request.json", raw)


def test_escaped_utf8_request_preserves_values(
    registered: tuple[Path, dict[str, Path]], tmp_path: Path
) -> None:
    # Given a valid UTF8 control and the same instrument expressed as a JSON Unicode escape.
    home, _ = registered
    body = request(home)
    control = read(home, body)
    path = tmp_path / "escaped.json"
    path.write_bytes(json.dumps(body).encode().replace(b'"ASSET_A"', b'"\\u0041SSET_A"'))
    # When reading the escaped UTF8 document, Then only its exact byte hash changes.
    result = hashed(home, "read-prices", path)
    assert at(result, "rows", 0, "close") == "11.000000000000"
    assert at(result, "coverage", "expected_count") == 2  # noqa: PLR2004 -- two requested dates
    assert at(result, "coverage", "present_count") == 1
    assert result.pop("request_sha256") != control.pop("request_sha256")
    assert result == control


@pytest.mark.parametrize(
    "fault",
    [
        "duplicate",
        "nonfinite",
        "deep",
        "utf16",
        "oversized-input",
        "output",
    ],
)
def test_read_fails_without_partial_stdout(
    registered: tuple[Path, dict[str, Path]],
    tmp_path: Path,
    fault: str,
) -> None:
    # Given an invalid exact request or an output above the inspection byte bound.
    home, _ = registered
    body = request(home)
    if fault == "output":
        obj(body["prices"])["session_dates"] = [
            (DAY + timedelta(days=n)).isoformat() for n in range(4000)
        ]
    raw = json.dumps(body).encode()
    match fault:
        case "duplicate":
            raw = raw[:-1] + b',"schema_version":"aas-price-input-request-v1"}'
        case "nonfinite":
            raw = raw.replace(b'"at_us": 30', b'"at_us": NaN')
        case "deep":
            raw = b"[" * 2000 + b"0" + b"]" * 2000
        case "utf16":
            raw = raw.decode().encode("utf-16")
        case "oversized-input":
            raw += b" " * (1024 * 1024)
    # When the fresh CLI parses/reads it, Then a bounded JSON error is the only output.
    error = rejected(home, tmp_path / "request.json", raw)
    if fault == "output":
        assert "byte budget" in error


def test_wrong_read_hash_rejected(registered: tuple[Path, dict[str, Path]], tmp_path: Path) -> None:
    # Given valid JSON with a wrong expected hash, When reading, Then no data is emitted.
    home, _ = registered
    path = tmp_path / "request.json"
    path.write_text(json.dumps(request(home)))
    result = run_cli("data", "read-prices", "--request", str(path), "--sha256", "0" * 64, home=home)
    assert result.returncode == 1
    assert result.stdout == ""
    assert "SHA-256" in json.loads(result.stderr)["error"]


def test_explicit_null_session_pin_stays_unpinned(registered: tuple[Path, dict[str, Path]]) -> None:
    # Given null session evidence despite a registered calendar, When reading, Then no default pin.
    home, _ = registered
    body = request(home)
    obj(body["prices"])["sessions_pin"] = None
    result = read(home, body)
    assert at(result, "prices", "sessions_pin") is None
    assert at(result, "rows", 0, "close") == "11.000000000000"
    assert at(result, "coverage", "cells", 0, "reasons") == ["missing_session"]
    assert at(result, "coverage", "certified") is False


@pytest.mark.parametrize("configured", [True, False])
def test_compute_admission_is_required_and_bounded(
    registered: tuple[Path, dict[str, Path]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    configured: bool,
) -> None:
    # Given missing compute admission or too little memory, When reading, Then reject explicitly.
    home, _ = registered
    if configured:
        monkeypatch.setenv("AAS_MEMORY_LIMIT_BYTES", str(2 * 1024 * 1024))
    else:
        for key in ("AAS_HOST_CPU_LIMIT", "AAS_HOST_MEMORY_LIMIT_BYTES", "AAS_COMPUTE_LOCK_FILE"):
            monkeypatch.delenv(key)
    error = rejected(home, tmp_path / "request.json", json.dumps(request(home)).encode())
    assert "budget" in error


@pytest.mark.macos_core
def test_read_queues_before_workspace_and_uses_one_lease(
    registered: tuple[Path, dict[str, Path]], tmp_path: Path
) -> None:
    home, _ = registered
    path = tmp_path / "queued.json"
    path.write_text(json.dumps(request(home)))
    control = run_cli(
        "data",
        "read-prices",
        "--request",
        str(path),
        "--sha256",
        hashlib.sha256(path.read_bytes()).hexdigest(),
        home=home,
    )
    assert control.returncode == 0, control.stderr
    lock = Path(os.environ["AAS_COMPUTE_LOCK_FILE"])
    try:
        with ExitStack() as holder:
            holder.enter_context(compute_lease(lock))
            with observed_read(home, path) as (child, ack, release):
                event = lock_event(ack)
                assert event["event"] == "compute_denied", event
                doctor = run_cli("doctor", home=home)
                logging.getLogger(__name__).info(
                    "Queued doctor: exit=%s stdout=%s stderr=%s",
                    doctor.returncode,
                    doctor.stdout,
                    doctor.stderr,
                )
                assert event["held"] == [], event
                assert doctor.returncode == 0, doctor.stderr
                holder.close()
                assert os.write(release, b"R") == 1
                done = lock_event(ack)
                assert done["event"] == "completed", done
                stdout, stderr = child.communicate(timeout=30)
                assert child.returncode == 0, stderr
        assert stdout == control.stdout
        assert stderr == ""
        result = obj(json.loads(stdout))
        assert at(result, "rows", 0, "close") == "11.000000000000"
        assert at(result, "coverage", "present_count") == 1
        assert at(result, "coverage", "cells", 1, "reasons") == [
            "missing_session",
            "missing_price",
            "missing_sell_open",
        ]
        acquisitions = done["acquisitions"]
        assert isinstance(acquisitions, list)
        assert [at(item, "path") for item in acquisitions].count(str(lock)) == 1
        assert at(acquisitions, 0, "path") == str(lock)
        assert done["held"] == []
        assert done["closed"] == ["ProgrammingError", "ProgrammingError", "ConnectionException"]
        settings = done["settings"]
        assert isinstance(settings, list)
        assert settings
        runtime_memory_mb = 512
        for threads, memory in settings:
            assert threads == 1
            number, unit = memory.split()
            assert unit == "MiB"
            assert 0 < float(number) * 1024**2 < runtime_memory_mb * 1000**2
    finally:
        assert ok(home, "doctor")["ready"] is True


@pytest.mark.macos_core
@pytest.mark.parametrize(
    "target",
    [".storage.lock", "state.sqlite3.lock", "strategies.sqlite3.lock", "market.duckdb.lock"],
)
@pytest.mark.parametrize("layout", ["default", "relocated"])
def test_read_rejects_workspace_compute_alias_before_waiting(
    registered: tuple[Path, dict[str, Path]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    target: str,
    layout: str,
) -> None:
    home, _ = registered
    if layout == "relocated":
        home = Path(shutil.copytree(home, tmp_path / "relocated"))
        config = obj(json.loads((home / "runtime.json").read_bytes()))
        for store in ("state", "strategies", "market"):
            old = home / str(obj(config["paths"])[store])
            destination = tmp_path / ("external-" + old.name)
            old.rename(destination)
            obj(config["paths"])[store] = str(destination)
        write_json(home / "runtime.json", config)
    path = tmp_path / "alias.json"
    path.write_text(json.dumps(request(home)))
    lock = home / target
    if layout == "relocated" and target != ".storage.lock":
        lock = tmp_path / ("external-" + target)
    monkeypatch.setenv("AAS_COMPUTE_LOCK_FILE", str(lock))
    try:
        with observed_read(home, path) as (child, ack, _release):
            event = lock_event(ack)
            assert event["event"] == "completed", event
            stdout, stderr = child.communicate(timeout=30)
            assert child.returncode == 1
            assert stdout == ""
            assert obj(json.loads(stderr))["error"]
            logging.getLogger(__name__).info("Alias refusal: %s", stderr)
            assert event["held"] == []
            assert event["acquisitions"] == []
            assert event["closed"] == []
    finally:
        assert ok(home, "doctor")["ready"] is True


@pytest.mark.macos_core
@pytest.mark.parametrize("target", [".storage.lock", "state.sqlite3.lock"])
def test_read_storage_contention_remains_nonblocking(
    registered: tuple[Path, dict[str, Path]], tmp_path: Path, target: str
) -> None:
    home, _ = registered
    path = tmp_path / "busy.json"
    path.write_text(json.dumps(request(home)))
    with file_lock(home / target), observed_read(home, path) as (child, ack, _release):
        event = lock_event(ack)
        assert event["event"] == "completed", event
        stdout, stderr = child.communicate(timeout=30)
        assert child.returncode == 1
        assert stdout == ""
        assert "installation_busy:" in str(obj(json.loads(stderr))["error"])
        assert event["held"] == []
        assert event["closed"] == []
        assert at(event, "acquisitions", 0, "path") == os.environ["AAS_COMPUTE_LOCK_FILE"]
    assert ok(home, "doctor")["ready"] is True
