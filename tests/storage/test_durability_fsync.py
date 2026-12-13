from __future__ import annotations

import ast
import errno
import fcntl
import os
import re
import sys
from pathlib import Path

import pytest

from aegis_alpha import durability

# Darwin assigns command 51 to F_FULLFSYNC.
_F_FULLFSYNC = getattr(fcntl, "F_FULLFSYNC", 51)
_SOURCE = Path(durability.__file__).parent
_PLAIN = {"fsync", "fdatasync"}


class _Flushes:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, full_fsync_errno: int = 0) -> None:
        self.calls: list[tuple[str, int]] = []
        self._full_fsync_errno = full_fsync_errno
        monkeypatch.setattr(fcntl, "fcntl", self._fcntl)
        monkeypatch.setattr(os, "fsync", self._fsync)

    def _fcntl(self, descriptor: int, command: int, *_arguments: object) -> int:
        assert command == _F_FULLFSYNC
        self.calls.append(("F_FULLFSYNC", descriptor))
        if self._full_fsync_errno:
            raise OSError(self._full_fsync_errno, os.strerror(self._full_fsync_errno))
        return 0

    def _fsync(self, descriptor: int) -> None:
        self.calls.append(("fsync", descriptor))


@pytest.fixture
def macos(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(durability, "_FULL_FSYNC", _F_FULLFSYNC)


def test_flushes_real_files_and_directories(tmp_path: Path) -> None:
    path = tmp_path / "file"
    path.write_bytes(b"payload")
    file_descriptor = os.open(path, os.O_RDONLY)
    directory_descriptor = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        durability.fsync(file_descriptor)
        durability.fsync(directory_descriptor)
    finally:
        os.close(file_descriptor)
        os.close(directory_descriptor)


def test_each_platform_issues_its_own_flush(monkeypatch: pytest.MonkeyPatch) -> None:
    flushes = _Flushes(monkeypatch)
    durability.fsync(7)
    expected = "F_FULLFSYNC" if sys.platform == "darwin" else "fsync"
    assert flushes.calls == [(expected, 7)]


@pytest.mark.usefixtures("macos")
def test_macos_flushes_through_the_drive_cache_only(monkeypatch: pytest.MonkeyPatch) -> None:
    flushes = _Flushes(monkeypatch)
    durability.fsync(7)
    assert flushes.calls == [("F_FULLFSYNC", 7)]


@pytest.mark.usefixtures("macos")
def test_macos_file_system_without_full_fsync_falls_back_to_fsync(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    flushes = _Flushes(monkeypatch, full_fsync_errno=errno.ENOTSUP)
    durability.fsync(7)
    assert flushes.calls == [("F_FULLFSYNC", 7), ("fsync", 7)]


@pytest.mark.usefixtures("macos")
@pytest.mark.parametrize("code", [errno.EIO, errno.EBADF, errno.ENOSPC, errno.EINVAL])
def test_macos_flush_failure_is_raised_without_a_weaker_retry(
    monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    flushes = _Flushes(monkeypatch, full_fsync_errno=code)
    with pytest.raises(OSError, match=re.escape(os.strerror(code))) as raised:
        durability.fsync(7)
    assert raised.value.errno == code
    assert flushes.calls == [("F_FULLFSYNC", 7)]


def test_flush_failure_without_full_fsync_is_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(durability, "_FULL_FSYNC", None)

    def failing(_descriptor: int) -> None:
        raise OSError(errno.EIO, "injected")

    monkeypatch.setattr(os, "fsync", failing)
    with pytest.raises(OSError, match="injected") as raised:
        durability.fsync(7)
    assert raised.value.errno == errno.EIO


def _plain_flushes(source: str) -> list[str]:
    found = []
    for node in ast.walk(ast.parse(source)):
        if (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id == "os"
            and node.attr in _PLAIN
        ):
            found.append(f"{node.lineno}: os.{node.attr}")
        if isinstance(node, ast.ImportFrom) and node.module == "os":
            found.extend(
                f"{node.lineno}: from os import {alias.name}"
                for alias in node.names
                if alias.name in _PLAIN
            )
    return sorted(found)


def test_package_flushes_only_through_the_durability_helper() -> None:
    helper = Path(durability.__file__)
    found = [
        f"{path.relative_to(_SOURCE)}:{finding}"
        for path in sorted(_SOURCE.rglob("*.py"))
        if path != helper
        for finding in _plain_flushes(path.read_text())
    ]
    assert found == [], "use aegis_alpha.durability.fsync, which uses F_FULLFSYNC on macOS"


def test_the_package_check_finds_plain_flushes() -> None:
    source = "import os\nos.fsync(3)\nfrom os import fdatasync, path\nos.fdatasync(3)\n"
    assert _plain_flushes(source) == [
        "2: os.fsync",
        "3: from os import fdatasync",
        "4: os.fdatasync",
    ]
    assert _plain_flushes("durability.fsync(3)\ntree.fsync_directory()\n") == []
