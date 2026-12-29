from __future__ import annotations

import errno
import fcntl
import os

_FULL_FSYNC: int | None = getattr(fcntl, "F_FULLFSYNC", None)


def fsync(descriptor: int) -> None:
    """Flush a file or directory, requesting a drive cache flush on macOS.

    On macOS, fsync(2) can leave writes in the drive's volatile cache. Use fsync(2)
    only when F_FULLFSYNC is unavailable or returns ENOTSUP. Propagate all other errors.
    """
    if _FULL_FSYNC is None:
        os.fsync(descriptor)
        return
    try:
        fcntl.fcntl(descriptor, _FULL_FSYNC)
    except OSError as error:
        if error.errno != errno.ENOTSUP:
            raise
        os.fsync(descriptor)
