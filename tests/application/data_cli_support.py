"""Shared builders, CLI helpers and lock observer for the native data-command tests."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import select
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from aegis_alpha.storage.workspace import initialize, open_workspace
from tests.application.test_storage_cli import run_cli
from tests.storage.test_research_inputs import (
    _change,
    _proxy_spec,
    _sessions_spec,
    _source_row,
    _spec,
)

if TYPE_CHECKING:
    import pytest

DAY = date(2026, 1, 2)
PIN_FIELDS = ("dataset_id", "version", "generation_id", "chain_hash", "manifest_hash")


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


def limit_compute(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Admit one CPU and 512 MiB under a compute lock private to the test."""
    monkeypatch.setenv("AAS_HOST_CPU_LIMIT", "1")
    monkeypatch.setenv("AAS_HOST_MEMORY_LIMIT_BYTES", str(512 * 1024 * 1024))
    monkeypatch.setenv("AAS_COMPUTE_LOCK_FILE", str(tmp_path / "compute.lock"))
    monkeypatch.delenv("AAS_CPU_LIMIT", raising=False)
    monkeypatch.delenv("AAS_MEMORY_LIMIT_BYTES", raising=False)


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
