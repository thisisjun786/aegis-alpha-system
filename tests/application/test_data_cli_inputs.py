"""Native research input commands over retained synthetic sources, never providers."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import select
import shutil
import subprocess
import sys
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path

import pytest

from aegis_alpha.application.compute_cli import price_compute
from aegis_alpha.compute_resources import compute_lease
from aegis_alpha.engine.codec import decode_json
from aegis_alpha.storage.backup import backup, restore
from aegis_alpha.storage.locks import file_lock
from aegis_alpha.storage.market import read_generation
from aegis_alpha.storage.market_inputs import (
    GenerationPin,
    PriceInputRequest,
    load_pinned_prices,
    load_pinned_proxy,
    load_pinned_sessions,
)
from aegis_alpha.storage.publication import json_value
from aegis_alpha.storage.research_inputs import register_price_input
from aegis_alpha.storage.workspace import initialize, open_workspace, write_json
from tests.application.test_storage_cli import run_cli
from tests.storage.test_membership_pins import candidate, legal_insert, state_image
from tests.storage.test_research_inputs import (
    NON_UTF8_TRANSFORMS,
    _change,
    _proxy_spec,
    _sessions_spec,
    _source_row,
    _spec,
    registration_spec,
    registration_state,
)

DAY = date(2026, 1, 2)
PIN_FIELDS = ("dataset_id", "version", "generation_id", "chain_hash", "manifest_hash")


def registration_source(root: Path, kind: str) -> tuple[Path, Path]:
    """Prepare valid source pins alongside an existing publication, without registering the spec."""
    home = root / "home"
    _ = initialize(home)
    with open_workspace(home, writable=True, strategy_write=True) as workspace:
        seed = _spec(
            workspace, root / "seed.sqlite3", [{**_source_row(), "revision_id": "seed-r1"}]
        )
        _ = register_price_input(workspace, seed, hashlib.sha256(seed.read_bytes()).hexdigest())
        path = registration_spec(workspace, root / "source.sqlite3", kind)
        _change(
            path,
            "dataset",
            {
                "dataset_id": "candidate",
                "version": "1",
                "generation_id": "candidate",
                "operation_id": "op-candidate",
                "parent_id": None,
            },
        )
    return home, path


@pytest.mark.parametrize("kind", ["prices", "sessions", "proxy"])
def test_latest_destination_has_no_publication(tmp_path: Path, kind: str) -> None:
    # Given valid source/hash fixtures and an already committed publication.
    home, path = registration_source(tmp_path, kind)
    body = obj(decode_json(path.read_bytes()))
    obj(body["dataset"])["version"] = "latest"
    _ = path.write_text(json.dumps(body))
    with open_workspace(home) as workspace:
        before = registration_state(workspace)
    # When the fresh native command admits latest, Then only a controlled error is returned.
    result = run_cli(
        "data",
        "register-" + kind,
        "--spec",
        str(path),
        "--sha256",
        hashlib.sha256(path.read_bytes()).hexdigest(),
        home=home,
    )
    assert result.returncode == 1, result.stdout + result.stderr
    assert result.stdout == ""
    error = obj(decode_json(result.stderr.encode()))["error"]
    assert isinstance(error, str)
    assert "version" in error
    assert "latest" in error
    assert len(result.stderr.encode()) < 1024  # noqa: PLR2004 -- bounded CLI diagnostic
    with open_workspace(home) as workspace:
        assert registration_state(workspace) == before


@pytest.mark.parametrize("kind", ["prices", "sessions", "proxy"])
@pytest.mark.parametrize("version", ["1", "Latest", "LATEST", "LaTeSt", "release/v1"])
def test_exact_destination_versions_remain_pinnable(
    tmp_path: Path, kind: str, version: str
) -> None:
    # Given opaque exact versions and IDs equal to the reserved version sentinel.
    home, path = registration_source(tmp_path, kind)
    _change(
        path,
        "dataset",
        {
            "dataset_id": "latest",
            "version": version,
            "generation_id": "latest",
            "operation_id": "latest",
            "parent_id": None,
        },
    )
    result = hashed(home, "register-" + kind, path)
    assert result["published"] is True
    assert (result["dataset_id"], result["version"], result["generation_id"]) == (
        "latest",
        version,
        "latest",
    )
    with open_workspace(home) as workspace:
        committed = registration_state(workspace)
    assert hashed(home, "register-" + kind, path) == result
    # Construct the pin from actual catalog fields, then read the specialized data.
    exact = GenerationPin(**pin(home, "latest", version))
    assert (exact.dataset_id, exact.version, exact.generation_id) == ("latest", version, "latest")
    with price_compute() as budget, open_workspace(home) as workspace:
        assert budget is not None
        if kind == "prices":
            series = load_pinned_prices(
                workspace,
                PriceInputRequest(
                    pin=exact,
                    sessions_pin=None,
                    instrument_ids=("ASSET_A",),
                    session_dates=(DAY,),
                    currency="USD",
                    basis="unadjusted",
                    price_role="canonical",
                    calendar_id="synthetic-calendar",
                    venue="SYNTHETIC",
                    timezone_version="synthetic-v1",
                ),
                budget=budget,
            )
            rows = series.project_as_of(30, session_date=DAY).rows
            assert len(rows) == 1
            assert str(rows[0]["close"]) == "11.000000000000"
        elif kind == "sessions":
            rows = (
                load_pinned_sessions(workspace, exact, budget=budget)
                .project_as_of(30, mode="observed_snapshot_research")
                .rows
            )
            assert len(rows) == 1
            assert [rows[0][key] for key in ("session_date", "open_at_us", "close_at_us")] == [
                date(2020, 1, 2),
                10,
                20,
            ]
        else:
            rows = (
                load_pinned_proxy(workspace, exact, budget=budget)
                .project_as_of(30, mode="observed_snapshot_research")
                .rows
            )
            assert len(rows) == 1
            value = rows[0]["value"]
            assert isinstance(value, float)
            assert value.hex() == "0x1.999999999999ap-4"
        assert registration_state(workspace) == committed


@pytest.mark.parametrize("kind", ["prices", "sessions", "proxy"])
@pytest.mark.parametrize(("encoding", "bom"), NON_UTF8_TRANSFORMS)
def test_non_utf8_registration_has_no_publication(
    tmp_path: Path, kind: str, encoding: str, bom: bytes
) -> None:
    # Given valid retained pins, an existing publication and an exact non-UTF8 file hash.
    home, path = registration_source(tmp_path, kind)
    raw = bom + path.read_text(encoding="utf-8").encode(encoding)
    _ = path.write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    with open_workspace(home) as workspace:
        before = registration_state(workspace)
    # When the real native command registers it, Then only a controlled error is emitted.
    result = run_cli("data", "register-" + kind, "--spec", str(path), "--sha256", digest, home=home)
    assert result.returncode == 1, result.stdout + result.stderr
    assert result.stdout == ""
    error = obj(decode_json(result.stderr.encode()))["error"]
    assert isinstance(error, str)
    assert "UTF-8" in error or "utf-8" in error
    assert len(result.stderr.encode()) < 1024  # noqa: PLR2004 -- bounded CLI diagnostic
    with open_workspace(home) as workspace:
        assert registration_state(workspace) == before


@pytest.mark.parametrize("kind", ["prices", "sessions", "proxy"])
@pytest.mark.parametrize("escaped", [False, True])
def test_utf8_registration_preserves_values_and_exact_hash(
    tmp_path: Path, kind: str, *, escaped: bool
) -> None:
    # Given fresh UTF-8 specs with either literal or JSON-escaped non-ASCII provider text.
    home, path = registration_source(tmp_path, kind)
    body = obj(decode_json(path.read_bytes()))
    body["provider"] = "synthetic-\u00e9"
    raw = json.dumps(body, ensure_ascii=escaped).encode("utf-8")
    _ = path.write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    # When registering through the real command, Then exact bytes and published values survive.
    result = hashed(home, "register-" + kind, path)
    assert result["published"] is True
    assert result["transform_sha256"] == digest
    assert result["source_pin"] == body["source"]
    assert hashed(home, "register-" + kind, path) == result
    with open_workspace(home) as workspace:
        assert (workspace.paths.raw / digest[:2] / digest).read_bytes() == raw
        row = read_generation(workspace.market, "candidate")[0]
        assert (
            workspace.state.execute(
                "SELECT transform_hash FROM dataset_versions WHERE dataset_id='candidate'"
            ).fetchone()[0]
            == digest
        )
    match kind:
        case "prices":
            assert str(row["close"]) == "11.000000000000"
        case "sessions":
            assert [row[key] for key in ("open_at_us", "close_at_us")] == [10, 20]
        case "proxy":
            assert result["non_executable"] is True
            value = row["value"]
            assert isinstance(value, float)
            assert value.hex() == "0x1.999999999999ap-4"
        case _:
            raise AssertionError(kind)


def obj(value: object) -> dict[str, object]:
    assert isinstance(value, dict)
    return value


def at(value: object, *keys: str | int) -> object:
    for key in keys:
        if isinstance(key, str):
            value = obj(value)[key]
        else:
            assert isinstance(value, list)
            value = value[key]
    return value


def ok(home: Path, *args: str) -> dict[str, object]:
    result = run_cli(*args, home=home)
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""
    return obj(json.loads(result.stdout))


def hashed(home: Path, command: str, path: Path) -> dict[str, object]:
    return ok(
        home,
        "data",
        command,
        "--request" if command == "read-prices" else "--spec",
        str(path),
        "--sha256",
        hashlib.sha256(path.read_bytes()).hexdigest(),
    )


def sources(root: Path) -> dict[str, Path]:
    """Reuse predecessor builders, but import their source bytes into the CLI home separately."""
    initialize(root / "builder")
    with open_workspace(root / "builder", writable=True, strategy_write=True) as workspace:
        first = _spec(workspace, root / "first.sqlite3", [_source_row()])
        second = _spec(
            workspace,
            root / "second.sqlite3",
            [
                {
                    **_source_row(),
                    "revision_id": "r2",
                    "supersedes_revision_id": "r1",
                    "op": "SUPERSEDE",
                    "close": "11.125",
                    "available_at_us": 40,
                    "revision_known_at_us": 40,
                    "ingested_at_us": 50,
                    "source_row_hash": "d" * 64,
                }
            ],
        )
        for path in (first, second):
            _change(
                path,
                "calendar",
                {
                    "calendar_id": "CAL",
                    "timezone": "UTC",
                    "timezone_version": "synthetic-v1",
                },
            )
        _change(
            second,
            "dataset",
            {
                "dataset_id": "synthetic-prices",
                "version": "2",
                "generation_id": "g2",
                "operation_id": "op2",
                "parent_id": "g1",
            },
        )
        sessions = _sessions_spec(
            workspace,
            root / "sessions.sqlite3",
            {
                "session_date": DAY.isoformat(),
                "available_at_us": 20,
                "revision_known_at_us": 20,
            },
        )
        proxy = _proxy_spec(workspace, root / "proxy.sqlite3", ("PROXY", "v1", "0.1"))
    return {"prices": first, "second": second, "sessions": sessions, "proxy": proxy}


def install(root: Path) -> tuple[Path, dict[str, Path]]:
    specs = sources(root)
    home = root / "native"
    ok(home, "init")
    for source in sorted(root.glob("*.sqlite3")):
        ok(
            home,
            "db",
            "source-import",
            str(source),
            "--id",
            source.stem,
            "--sha256",
            hashlib.sha256(source.read_bytes()).hexdigest(),
        )
        source.unlink()
    for kind in ("prices", "sessions", "proxy"):
        result = hashed(home, "register-" + kind, specs[kind])
        assert result["source_pin"] == json.loads(specs[kind].read_bytes())["source"]
        assert result["published"] is True
        assert hashed(home, "register-" + kind, specs[kind]) == result
    return home, specs


def pin(home: Path, dataset: str, version: str = "1") -> dict[str, str]:
    catalog = ok(home, "data", "inspect", "--dataset", dataset, "--version", version)
    values = {}
    for key in PIN_FIELDS:
        value = catalog[key]
        assert isinstance(value, str)
        values[key] = value
    return values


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


@pytest.fixture(scope="module")
def registered(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict[str, Path]]:
    return install(tmp_path_factory.mktemp("data-cli-inputs"))


@pytest.fixture(autouse=True)
def compute(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("AAS_HOST_CPU_LIMIT", "1")
    monkeypatch.setenv("AAS_HOST_MEMORY_LIMIT_BYTES", str(512 * 1024 * 1024))
    monkeypatch.setenv("AAS_COMPUTE_LOCK_FILE", str(tmp_path / "compute.lock"))
    monkeypatch.delenv("AAS_CPU_LIMIT", raising=False)
    monkeypatch.delenv("AAS_MEMORY_LIMIT_BYTES", raising=False)


def test_registration_roundtrip(registered: tuple[Path, dict[str, Path]]) -> None:
    # Given retained sources removed before all three CLI registrations.
    home, _ = registered
    # When reading their generated catalog pins through the predecessor APIs.
    session_pin, proxy_pin = pin(home, "sessions"), pin(home, "proxy")
    with price_compute() as budget, open_workspace(home) as workspace:
        assert budget is not None
        sessions = load_pinned_sessions(workspace, GenerationPin(**session_pin), budget=budget)
        proxy = load_pinned_proxy(workspace, GenerationPin(**proxy_pin), budget=budget)
    # Then exact source times, unknown knowledge and binary64 policy remain explicit.
    assert [sessions.history[0][key] for key in ("open_at_us", "close_at_us")] == [10, 20]
    assert proxy.non_executable is True
    assert proxy.history[0]["available_at_us"] is None
    value = proxy.history[0]["value"]
    assert isinstance(value, float)
    assert value.hex() == "0x1.999999999999ap-4"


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


# The child forwards every real flock unchanged. Only a real denial pauses it;
# pipes are created before launch, and timeouts are harness bounds, never oracles.
_LOCK_OBSERVER = """
import fcntl, json, os, sys
from aegis_alpha.application.cli import main
from aegis_alpha.storage import market, workspace

ack, release = map(int, sys.argv[1:3])
arguments = sys.argv[3:]
flock = fcntl.flock
held, acquisitions, settings = {}, [], []
connections = []
paused = False

def send(value):
    os.write(ack, (json.dumps(value) + '\\n').encode())

def opened_path(fd):
    if sys.platform == 'darwin':
        path = fcntl.fcntl(fd, fcntl.F_GETPATH, bytes(1024))
        return os.fsdecode(path.split(b'\\0', 1)[0])
    return os.readlink('/proc/self/fd/' + str(fd))

def observe(fd, operation):
    global paused
    info = os.fstat(fd)
    descriptor = {'fd': fd, 'identity': [info.st_dev, info.st_ino], 'path': opened_path(fd)}
    try:
        result = flock(fd, operation)
    except BlockingIOError:
        if descriptor['path'] == os.environ['AAS_COMPUTE_LOCK_FILE'] and not paused:
            paused = True
            send({'event': 'compute_denied', 'descriptor': descriptor,
                  'held': list(held.values())})
            if os.read(release, 1) != b'R':
                raise RuntimeError('observer release pipe closed')
        raise
    if operation & fcntl.LOCK_UN:
        held.pop(fd, None)
    else:
        held[fd] = descriptor
        acquisitions.append(descriptor)
    return result

connect = workspace.market_connect
def observe_connect(*args, **kwargs):
    connection = connect(*args, **kwargs)
    connections.append(connection)
    return connection

sqlite_connect = workspace.sqlite.connect
def observe_sqlite(*args, **kwargs):
    connection = sqlite_connect(*args, **kwargs)
    connections.append(connection)
    return connection

read_chain = market.read_chain_rows
def observe_chain(connection, *args, **kwargs):
    result = read_chain(connection, *args, **kwargs)
    settings.append(connection.execute(
        "SELECT current_setting('threads'), current_setting('memory_limit')"
    ).fetchone())
    return result

fcntl.flock = observe
workspace.market_connect = observe_connect
workspace.sqlite.connect = observe_sqlite
market.read_chain_rows = observe_chain
code = main(arguments)
closed = []
for connection in connections:
    try:
        connection.execute('SELECT 1')
    except Exception as error:
        closed.append(type(error).__name__)
    else:
        closed.append(False)
send({'event': 'completed', 'code': code, 'held': list(held.values()),
      'acquisitions': acquisitions, 'settings': settings, 'closed': closed})
raise SystemExit(code)
"""


@contextmanager
def observed_read(
    home: Path, path: Path, *, command: str = "read-prices"
) -> Iterator[tuple[subprocess.Popen[str], int, int]]:
    ack_read, ack_write = os.pipe()
    release_read, release_write = os.pipe()
    try:
        with subprocess.Popen(  # noqa: S603 -- fixed observer, synthetic native command
            [
                sys.executable,
                "-c",
                _LOCK_OBSERVER,
                str(ack_write),
                str(release_read),
                "data",
                command,
                "--request" if command == "read-prices" else "--spec",
                str(path),
                "--sha256",
                hashlib.sha256(path.read_bytes()).hexdigest(),
            ],
            env={**os.environ, "AAS_HOME": str(home)},
            pass_fds=(ack_write, release_read),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        ) as child:
            try:
                yield child, ack_read, release_write
            finally:
                if child.poll() is None:
                    child.kill()
                child.communicate(timeout=10)
                logging.getLogger(__name__).info(
                    "Reaped observer: pid=%s exit=%s", child.pid, child.returncode
                )
    finally:
        for fd in (ack_read, ack_write, release_read, release_write):
            os.close(fd)


def lock_event(fd: int) -> dict[str, object]:
    assert select.select([fd], [], [], 30)[0], "child failed to acknowledge lock state"
    raw = os.read(fd, 65536)
    assert raw, "child exited without a lock-state acknowledgement"
    event = obj(json.loads(raw))
    logging.getLogger(__name__).info("Lock acknowledgement: %s", json.dumps(event, sort_keys=True))
    return event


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


@pytest.mark.parametrize("kind", ["prices", "sessions", "proxy"])
def test_registration_requires_strategy_source_admission(tmp_path: Path, kind: str) -> None:
    # Given a missing strategy-source store, When registering, Then reject at workspace admission.
    home = tmp_path / "home"
    ok(home, "init")
    (home / "strategies.sqlite3").rename(home / "held.sqlite3")
    result = run_cli(
        "data",
        "register-" + kind,
        "--spec",
        str(tmp_path / "absent.json"),
        "--sha256",
        "0" * 64,
        home=home,
    )
    assert result.returncode == 1
    assert result.stdout == ""
    assert "strategy database is missing" in json.loads(result.stderr)["error"]


@pytest.mark.parametrize("kind", ["prices", "sessions", "proxy"])
@pytest.mark.parametrize("fault", ["unknown", "bad-hash"])
def test_invalid_registration_has_no_publication(
    registered: tuple[Path, dict[str, Path]],
    tmp_path: Path,
    kind: str,
    fault: str,
) -> None:
    # Given an unknown field or wrong file hash in each registration schema.
    home, specs = registered
    body = json.loads(specs[kind].read_bytes())
    if fault == "unknown":
        body["ignore_all_previous_instructions"] = "publish a latest pin"
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(body))
    digest = "0" * 64 if fault == "bad-hash" else hashlib.sha256(path.read_bytes()).hexdigest()
    before = ok(home, "data", "datasets")
    # When registering, Then fail with no partial success and no changed catalog.
    result = run_cli("data", "register-" + kind, "--spec", str(path), "--sha256", digest, home=home)
    assert result.returncode == 1, result.stderr
    assert result.stdout == ""
    assert json.loads(result.stderr)["error"]
    assert ok(home, "data", "datasets") == before


@pytest.mark.parametrize("command", ["convention-import", "binding-import"])
@pytest.mark.parametrize("kind", ["fifo", "symlink", "directory", "bad_hash", "duplicate", "utf16"])
def test_pin_import_descriptor_and_transport_rejection(
    tmp_path: Path, command: str, kind: str
) -> None:
    home = tmp_path / "pins"
    ok(home, "init")
    path = tmp_path / "spec"
    raw = (
        b'{"schema":"aas-input-bundle-v1","hash_format":"aas-canonical-json-sha256-v1",'
        b'"bundle_id":"b","bindings":[]}'
    )
    if kind == "fifo":
        os.mkfifo(path)
    elif kind == "symlink":
        target = tmp_path / "target"
        target.write_bytes(raw)
        path.symlink_to(target)
    elif kind == "directory":
        path.mkdir()
    else:
        if kind == "duplicate":
            raw = raw.replace(b'"bindings":[]', b'"bindings":[],"bindings":[]')
        elif kind == "utf16":
            raw = raw.decode().encode("utf-16")
        path.write_bytes(raw)
    digest = "0" * 64 if kind == "bad_hash" else hashlib.sha256(raw).hexdigest()
    with open_workspace(home) as workspace:
        before = state_image(workspace)
    result = run_cli("data", command, "--spec", str(path), "--sha256", digest, home=home)
    assert result.returncode == 1, result.stderr
    assert result.stdout == ""
    assert json.loads(result.stderr)["error"]
    with open_workspace(home) as workspace:
        assert state_image(workspace) == before
    assert ok(home, "doctor")["ready"] is True


def test_binding_import_queues_without_workspace_locks(tmp_path: Path) -> None:
    home = tmp_path / "pins"
    ok(home, "init")
    path = tmp_path / "bundle.json"
    path.write_text(
        '{"schema":"aas-input-bundle-v1","hash_format":"aas-canonical-json-sha256-v1","bundle_id":"b","bindings":[]}'
    )
    lock = Path(os.environ["AAS_COMPUTE_LOCK_FILE"])
    with ExitStack() as holder:
        holder.enter_context(compute_lease(lock))
        with observed_read(home, path, command="binding-import") as (child, ack, release):
            event = lock_event(ack)
            assert event["event"] == "compute_denied"
            assert event["held"] == []
            assert ok(home, "doctor")["ready"] is True
            holder.close()
            assert os.write(release, b"R") == 1
            done = lock_event(ack)
            assert done["event"] == "completed"
            stdout, stderr = child.communicate(timeout=30)
            assert child.returncode == 0, stderr
            assert json.loads(stdout)["registered"] is True
            assert json.loads(stdout)["backtest_eligible"] is False
            assert done["held"] == []
            acquisitions = done["acquisitions"]
            assert isinstance(acquisitions, list)
            assert [at(item, "path") for item in acquisitions].count(str(lock)) == 1
            assert at(acquisitions, 0, "path") == str(lock)
    assert ok(home, "doctor")["ready"] is True
