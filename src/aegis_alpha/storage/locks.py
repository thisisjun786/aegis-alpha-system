"""Private filesystem admission held for the entire database connection lifetime."""

from __future__ import annotations

import ctypes
import fcntl
import os
import stat
import sys
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

from aegis_alpha.data.descriptor_tree import DescriptorTree
from aegis_alpha.storage.checkout import (
    require_outside_checkout as require_outside_checkout,  # noqa: PLC0414 -- retained import contract
)

_REMOTE_FILESYSTEMS = frozenset({"nfs", "nfs4", "cifs", "smb3", "9p", "fuse.sshfs", "ceph", "afs"})
_MNT_LOCAL = 0x00001000


class _DarwinStatfs(ctypes.Structure):
    _fields_ = (
        ("f_bsize", ctypes.c_uint32),
        ("f_iosize", ctypes.c_int32),
        ("f_blocks", ctypes.c_uint64),
        ("f_bfree", ctypes.c_uint64),
        ("f_bavail", ctypes.c_uint64),
        ("f_files", ctypes.c_uint64),
        ("f_ffree", ctypes.c_uint64),
        ("f_fsid", ctypes.c_int32 * 2),
        ("f_owner", ctypes.c_uint32),
        ("f_type", ctypes.c_uint32),
        ("f_flags", ctypes.c_uint32),
        ("f_fssubtype", ctypes.c_uint32),
        ("f_fstypename", ctypes.c_char * 16),
        ("f_mntonname", ctypes.c_char * 1024),
        ("f_mntfromname", ctypes.c_char * 1024),
        ("f_flags_ext", ctypes.c_uint32),
        ("f_reserved", ctypes.c_uint32 * 7),
    )


def darwin_mount(descriptor: int) -> tuple[str, bool]:
    """The filesystem type name and MNT_LOCAL flag of the mount holding `descriptor`."""
    libc = ctypes.CDLL(None, use_errno=True)
    try:
        fstatfs = libc["fstatfs$INODE64"]  # x86_64 exports the 64-bit layout under this name
    except AttributeError:
        fstatfs = libc.fstatfs
    fstatfs.argtypes = (ctypes.c_int, ctypes.POINTER(_DarwinStatfs))
    result = _DarwinStatfs()
    if fstatfs(descriptor, ctypes.byref(result)) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return result.f_fstypename.decode(), bool(result.f_flags & _MNT_LOCAL)


def private_directory(path: Path, *, create: bool = False) -> None:
    require_outside_checkout(path)
    if create:
        with DescriptorTree.open_path(Path(path.anchor)) as anchor:
            anchor.mkdir(path.relative_to(path.anchor), parents=True, exist_ok=True)
    with DescriptorTree.open_path(path) as tree:
        info = os.fstat(tree.descriptor)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
            raise ValueError("storage directory must be owned and private (mode 0700)")
        if sys.platform == "darwin":
            kind, local = darwin_mount(tree.descriptor)
            if not local:
                raise ValueError(f"embedded databases require a local filesystem, not {kind}")
            return
    mount_file = Path("/proc/self/mountinfo")
    if mount_file.exists():
        mounts = []
        for line in mount_file.read_text().splitlines():
            left, right = line.split(" - ", 1)
            mount = Path(left.split()[4].replace("\\040", " ").replace("\\134", "\\"))
            if path.is_relative_to(mount):
                mounts.append((len(mount.parts), right.split()[0]))
        if mounts and max(mounts)[1] in _REMOTE_FILESYSTEMS:
            raise ValueError("embedded databases require a local filesystem")


def private_file(path: Path) -> os.stat_result:
    with DescriptorTree.open_path(path.parent) as tree:
        info = tree.stat(path.name)
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.getuid()
        or info.st_nlink != 1
        or stat.S_IMODE(info.st_mode) & 0o077
    ):
        raise ValueError("storage file must be private, owned and not linked")
    return info


@contextmanager
def file_lock(path: Path) -> Iterator[None]:
    private_directory(path.parent)
    with (
        DescriptorTree.open_path(path.parent) as tree,
        tree.binary_writer(path.name, append=True, truncate=False) as handle,
    ):
        info = private_file(path)
        opened = os.fstat(handle.fileno())
        if (info.st_dev, info.st_ino) != (opened.st_dev, opened.st_ino):
            raise ValueError("storage lock was replaced")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("installation_busy: another AAS command owns this storage") from None
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def storage_lock_targets(root: Path, stores: tuple[Path, ...]) -> tuple[Path, ...]:
    """The exact ordered lock targets used for workspace admission."""
    return (
        root / ".storage.lock",
        *(path.with_name(path.name + ".lock") for path in sorted(stores)),
    )


@contextmanager
def storage_locks(root: Path, stores: tuple[Path, ...]) -> Iterator[None]:
    with ExitStack() as stack:
        for path in storage_lock_targets(root, stores):
            stack.enter_context(file_lock(path))
        yield
