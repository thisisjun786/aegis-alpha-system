from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from aegis_alpha.storage import locks
from aegis_alpha.storage.workspace import initialize, open_workspace

_PC_CASE_SENSITIVE = 11
darwin_only = pytest.mark.skipif(sys.platform != "darwin", reason="reads a real macOS mount")


def _private(path: Path) -> Path:
    path.mkdir(mode=0o700)
    return path


@pytest.mark.parametrize("kind", ["smbfs", "nfs", "afpfs", "webdav", "macfuse"])
def test_macos_non_local_mount_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(locks, "darwin_mount", lambda _descriptor: (kind, False))
    with pytest.raises(ValueError, match=f"require a local filesystem, not {kind}"):
        locks.private_directory(_private(tmp_path / "aas"))


def test_macos_local_mount_is_admitted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[int] = []

    def mount(descriptor: int) -> tuple[str, bool]:
        seen.append(descriptor)
        return "apfs", True

    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(locks, "darwin_mount", mount)
    locks.private_directory(_private(tmp_path / "aas"))
    assert len(seen) == 1


@darwin_only
def test_real_statfs_reads_the_local_apfs_mount(tmp_path: Path) -> None:
    descriptor = os.open(tmp_path, os.O_RDONLY)
    try:
        assert locks.darwin_mount(descriptor) == ("apfs", True)
    finally:
        os.close(descriptor)


@darwin_only
def test_real_statfs_reports_autofs_as_not_local() -> None:
    home = "/System/Volumes/Data/home"
    if not os.path.ismount(home):
        pytest.skip("auto_home is not mounted on this Mac")
    descriptor = os.open(home, os.O_RDONLY)
    try:
        assert locks.darwin_mount(descriptor) == ("autofs", False)
    finally:
        os.close(descriptor)


@darwin_only
def test_case_insensitive_apfs_installation_is_admitted(tmp_path: Path) -> None:
    assert os.pathconf(tmp_path, _PC_CASE_SENSITIVE) == 0
    home = tmp_path / "aas"
    initialize(home)
    with open_workspace(home) as workspace:
        assert workspace.doctor()["market_generations"] == 0
    # A name that differs only by case is the same lock, so exclusion still holds.
    with (
        locks.file_lock(home / ".storage.lock"),
        pytest.raises(RuntimeError, match="busy"),
        locks.file_lock(home / ".STORAGE.lock"),
    ):
        pass
