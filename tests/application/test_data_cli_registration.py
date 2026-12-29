"""Native registration and import commands over retained synthetic sources, never providers."""

from __future__ import annotations

import hashlib
import json
import os
from contextlib import ExitStack
from datetime import date
from pathlib import Path

import pytest

from aegis_alpha.application.compute_cli import price_compute
from aegis_alpha.compute_resources import compute_lease
from aegis_alpha.engine.codec import decode_json
from aegis_alpha.storage.market import read_generation
from aegis_alpha.storage.market_inputs import (
    GenerationPin,
    PriceInputRequest,
    load_pinned_prices,
    load_pinned_proxy,
    load_pinned_sessions,
)
from aegis_alpha.storage.research_inputs import register_price_input
from aegis_alpha.storage.workspace import initialize, open_workspace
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
from tests.storage.test_membership_pins import state_image
from tests.storage.test_research_inputs import (
    NON_UTF8_TRANSFORMS,
    _change,
    _source_row,
    _spec,
    registration_spec,
    registration_state,
)


@pytest.fixture(scope="module")
def registered(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict[str, Path]]:
    return install(tmp_path_factory.mktemp("data-cli-registration"))


@pytest.fixture(autouse=True)
def compute(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    limit_compute(monkeypatch, tmp_path)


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


@pytest.mark.macos_core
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
