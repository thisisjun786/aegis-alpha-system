"""Quiesced private backup sets and restore to a fresh local installation root."""

from __future__ import annotations

import hashlib
import os
import sqlite3
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, cast

from aegis_alpha import durability
from aegis_alpha.data.descriptor_tree import DescriptorTree, DescriptorTreeError
from aegis_alpha.storage.locks import private_directory, private_file, require_outside_checkout
from aegis_alpha.storage.market import budgeted
from aegis_alpha.storage.paths import DEFAULT_PATHS, load_paths, read_json, resolve_home
from aegis_alpha.storage.sqlite import flush_through_drive_cache
from aegis_alpha.storage.verification import verify_workspace
from aegis_alpha.storage.workspace import Workspace, open_workspace, write_json

if TYPE_CHECKING:
    from collections.abc import Collection

    from aegis_alpha.compute_resources import ComputeBudget

_MANIFEST = "backup.json"
# The manifest lists every raw/ and runs/ file with its size and hash, about 200 bytes
# each, so an installation with hundreds of thousands of raw files has a manifest of tens
# of megabytes. Configuration files keep their own 1 MiB bound.
MAX_MANIFEST_BYTES = 512 * 1024 * 1024


def _run_counts(workspace: Workspace) -> dict[str, int]:
    """Recorded runs by status, for the receipt only.

    This never enters the verification report. Restore compares that report against the
    manifest's stored copy by full equality, so a new key there would make every backup
    taken before this change restore as incomplete.
    """
    from aegis_alpha.storage.run_schema import inspect_run_schema  # noqa: PLC0415

    if inspect_run_schema(workspace).state != "complete":
        return {}
    return {
        str(row[0]): int(row[1])
        for row in workspace.state.execute("SELECT status, count(*) FROM runs GROUP BY status")
    }


def _copy_file(source: Path, target: Path) -> dict[str, object]:
    private_file(source)
    private_directory(target.parent, create=True)
    hasher = hashlib.sha256()
    size = 0
    with (
        DescriptorTree.open_path(source.parent) as origin,
        DescriptorTree.open_path(target.parent) as destination,
    ):
        with (
            origin.binary_reader(source.name, require_single_link=True) as reader,
            destination.binary_writer(target.name, exclusive=True) as writer,
        ):
            for chunk in iter(lambda: reader.read(1024 * 1024), b""):
                writer.write(chunk)
                hasher.update(chunk)
                size += len(chunk)
            writer.flush()
            durability.fsync(writer.fileno())
        destination.fsync_directory()
    return {"size_bytes": size, "sha256": hasher.hexdigest()}


def _file_hash(path: Path) -> dict[str, object]:
    private_file(path)
    with (
        DescriptorTree.open_path(path.parent) as tree,
        tree.binary_reader(path.name, require_single_link=True) as reader,
    ):
        hasher = hashlib.sha256()
        size = 0
        for chunk in iter(lambda: reader.read(1024 * 1024), b""):
            hasher.update(chunk)
            size += len(chunk)
    return {"size_bytes": size, "sha256": hasher.hexdigest()}


def copy_tree(source: Path, target: Path, files: dict[str, object], prefix: str) -> None:
    """Copy a private tree file by file, refusing symlinks; ``files`` receives each hash."""
    private_directory(source)
    private_directory(target, create=True)
    with DescriptorTree.open_path(source) as tree:
        names = tree.listdir()
    for name in names:
        child = source / name
        if child.is_symlink():
            raise ValueError("backup refuses symlinks")
        if child.is_dir():
            copy_tree(child, target / name, files, prefix + name + "/")
        else:
            files[prefix + name] = _copy_file(child, target / name)


def backup(
    home: Path,
    output: Path | None = None,
    *,
    budget: ComputeBudget | None = None,
    deep: bool = False,
) -> dict[str, object]:
    with open_workspace(home, writable=True) as workspace:
        return backup_workspace(workspace, output, budget=budget, deep=deep)


def _carried(
    workspace: Workspace, carry: Collection[str], budget: ComputeBudget | None
) -> list[str]:
    """The prepared operations a backup holds pending, refusing any it may not.

    Every prepared operation must be one the caller named and one ``aas db recover``
    would publish (``untouched_promotion_refusal``, which plans each again), checked here
    rather than trusted, so the names widen nothing: an ordinary backup names none and
    refuses every one.
    """
    from aegis_alpha.storage.promotion.engine import (  # noqa: PLC0415 -- promotion owner
        untouched_promotion_refusal,
    )

    pending = workspace.state.execute(
        "SELECT operation_id,kind,request_hash,target_id,expected_parent,payload_hash,phase "
        "FROM storage_operations WHERE phase='PREPARED' ORDER BY operation_id"
    ).fetchall()
    if any(
        row["operation_id"] not in carry
        or untouched_promotion_refusal(workspace, dict(row), budget=budget)
        for row in pending
    ):
        raise ValueError("backup requires recovered operations and no orphan generations")
    return [str(row["operation_id"]) for row in pending]


def backup_destination(workspace: Workspace, output: Path | None) -> Path:
    """The new directory a backup of ``workspace`` writes, refused before anything is."""
    target = (
        resolve_home(output) if output is not None else workspace.paths.backups / uuid.uuid4().hex
    )
    if target.exists() or target.is_symlink():
        raise ValueError("backup destination must be a new directory")
    if any(
        target.is_relative_to(path)
        for path in (workspace.paths.raw, workspace.paths.runs, workspace.paths.secrets)
    ):
        raise ValueError("backup destination cannot be inside raw, runs, or secrets")
    require_outside_checkout(target)
    return target


def backup_workspace(
    workspace: Workspace,
    output: Path | None = None,
    *,
    budget: ComputeBudget | None = None,
    deep: bool = False,
    carry: Collection[str] = (),
) -> dict[str, object]:
    """Back up within an existing maintenance lifetime; never reacquire workspace locks.

    The installation is verified first, comparing stored rows with their recorded
    digests unless ``deep`` rehashes them; every copied file is hashed as it is written.

    A backup needs every operation recovered. ``carry`` is the core schema migration's
    exception alone: the promotion intents it names, each one recovery would publish,
    stay pending in the copy exactly as the installation holds them with their retained
    evidence, the logical report counts them, and the manifest lists them as
    ``carried_operations``. Such a backup is the migration's rollback snapshot, not a
    recovered installation's backup.
    """
    verification = verify_workspace(workspace, budget=budget, deep=deep)
    if verification["orphan_generations"]:
        raise ValueError("backup requires recovered operations and no orphan generations")
    carried = _carried(workspace, carry, budget) if verification["pending_operations"] else []
    if len(carried) != verification["pending_operations"]:
        raise ValueError("backup requires recovered operations and no orphan generations")
    if workspace.state.execute("SELECT 1 FROM runs WHERE status='RUNNING'").fetchone():
        raise ValueError("backup requires all running analyses to stop")
    target = backup_destination(workspace, output)
    private_directory(target, create=True)
    files: dict[str, object] = {}
    for name, connection in (("state", workspace.state), ("strategies", workspace.strategies)):
        if connection is None:
            raise ValueError("backup requires all three stores")
        path = target / DEFAULT_PATHS[name]
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(descriptor)
        destination = sqlite3.connect(path)
        try:
            flush_through_drive_cache(destination)
            connection.backup(destination)
        finally:
            destination.close()
        with DescriptorTree.open_path(target) as tree:
            tree.fsync_file(path.name)
        files[path.name] = _file_hash(path)
    with (
        budgeted(workspace.market, budget, "the backup's checkpoint"),
        workspace.checkpointed_market(),
    ):
        files["market.duckdb"] = _copy_file(workspace.paths.market, target / "market.duckdb")
    copy_tree(workspace.paths.raw, target / "raw", files, "raw/")
    copy_tree(workspace.paths.runs, target / "runs", files, "runs/")
    # Whitelist-only export: no provider config, credentials, or external operating paths.
    original_config = read_json(workspace.paths.root / "runtime.json")
    resources = original_config.get("resources", {"threads": 2, "memory_limit": "512MB"})
    if not isinstance(resources, dict):
        raise TypeError("resources must be an object")
    runtime = {
        "format_version": 1,
        "paths": DEFAULT_PATHS,
        "resources": {
            key: cast("dict[str, object]", resources)[key] for key in ("threads", "memory_limit")
        },
        "providers": {},
        "jobs": {"enabled": False},
    }
    write_json(target / "runtime.json", runtime)
    receipt = read_json(workspace.paths.root / "installation.json")
    write_json(target / "installation.json", receipt)
    for name in ("runtime.json", "installation.json"):
        files[name] = _file_hash(target / name)
    manifest = {
        "format_version": 1,
        "complete": True,
        "installation_id": workspace.installation_id,
        "files": files,
        "logical": verification,
        "secrets_included": False,
        # The verification mode, kept beside the logical report it does not change.
        "deep": deep,
        # Only a migration snapshot has this key, so every other manifest keeps its shape.
        **({"carried_operations": carried} if carried else {}),
    }
    write_json(target / _MANIFEST, manifest)
    _validated_manifest(target)
    return {
        "backed_up": True,
        "backup_root": str(target),
        "secrets_included": False,
        "files": len(files),
        "runs": _run_counts(workspace),
        "deep": deep,
        **({"carried_operations": carried} if carried else {}),
    }


def _listed_file_hash(root: Path, path: Path, relative: str) -> dict[str, object]:
    """Hash one file the manifest lists, naming the backup when it cannot be read.

    The descriptor layer describes a file handle, which is the wrong subject for someone
    holding a broken backup. Translation keys off the exception cause rather than message
    text, so an ownership, mode or hard-link refusal keeps its own reason instead of being
    relabelled as missing.
    """
    try:
        return _file_hash(root / path)
    except DescriptorTreeError as error:
        if isinstance(error.__cause__, FileNotFoundError):
            raise ValueError("backup is missing a file it lists: " + relative) from error  # noqa: TRY004 -- a broken backup, not a caller type error
        if isinstance(error.__cause__, PermissionError):
            raise ValueError("backup file cannot be read: " + relative) from error  # noqa: TRY004 -- a broken backup, not a caller type error
        raise


def validated_backup(root: Path) -> dict[str, object]:
    """Rehash every file a backup lists and return its manifest; refuse anything else."""
    return _validated_manifest(resolve_home(root))


def manifest_sha256(root: Path) -> str:
    """The backup's identity: SHA-256 of its exact ``backup.json`` bytes."""
    with DescriptorTree.open_path(root) as tree:
        return hashlib.sha256(tree.read_bytes(_MANIFEST, max_bytes=MAX_MANIFEST_BYTES)).hexdigest()


def _validated_manifest(root: Path) -> dict[str, object]:
    private_directory(root)
    manifest = read_json(root / _MANIFEST, max_bytes=MAX_MANIFEST_BYTES)
    if (
        type(manifest.get("format_version")) is not int
        or manifest.get("format_version") != 1
        or manifest.get("complete") is not True
        or manifest.get("secrets_included") is not False
    ):
        raise ValueError("backup is incomplete or unsupported")
    files = manifest.get("files")
    if not isinstance(files, dict):
        raise TypeError("backup manifest needs files")
    required = {
        "state.sqlite3",
        "strategies.sqlite3",
        "market.duckdb",
        "runtime.json",
        "installation.json",
    }
    if not required <= files.keys():
        raise ValueError("backup lacks required databases/configuration")
    for relative, expected in files.items():
        if not isinstance(relative, str):
            raise TypeError("backup path must be text")
        path = Path(relative)
        if (
            path.is_absolute()
            or ".." in path.parts
            or path.as_posix() != relative
            or not (relative in required or relative.startswith(("raw/", "runs/")))
        ):
            raise ValueError("backup contains an unsafe or unsupported path")
        if _listed_file_hash(root, path, relative) != expected:
            raise ValueError("backup file hash/size mismatch")
    paths = load_paths(root)
    if any(Path(value) != root / DEFAULT_PATHS[key] for key, value in paths.to_dict().items()):
        raise ValueError("backup configuration must contain only local relative storage paths")
    return manifest


def restore(
    backup_root: Path,
    new_home: Path,
    *,
    budget: ComputeBudget | None = None,
    deep: bool = False,
) -> dict[str, object]:
    """Restore into a new root and verify it there like the backup was.

    Every listed file is rehashed before it is copied, so the stores are byte copies of
    the verified backup; ``deep`` also rehashes their stored rows.
    """
    backup_root = resolve_home(backup_root)
    new_home = resolve_home(new_home)
    if new_home.exists() or new_home.is_symlink():
        raise ValueError(
            "restore requires a new nonexistent home; existing data is never overwritten"
        )
    manifest = _validated_manifest(backup_root)
    private_directory(new_home, create=True)
    files = cast("dict[str,object]", manifest["files"])
    receipt = read_json(backup_root / "installation.json")
    receipt["phase"] = "restoring"
    receipt["deployment_id"] = uuid.uuid4().hex
    write_json(new_home / "installation.json", receipt)
    for relative in files:
        if relative != "installation.json":
            _copy_file(backup_root / relative, new_home / relative)
    for name in ("raw", "runs", "secrets", "backups", "runtime"):
        private_directory(new_home / name, create=True)
    try:
        with open_workspace(new_home, validating_restore=True) as workspace:
            verification = verify_workspace(workspace, budget=budget, deep=deep)
            if verification != manifest["logical"]:
                raise ValueError("restored logical verification differs from backup")  # noqa: TRY301 -- persist failed restore receipt
            counts = _run_counts(workspace)
    except BaseException:
        receipt["phase"] = "restore-incomplete"
        write_json(new_home / "installation.json", receipt)
        raise
    receipt["phase"] = "ready"
    write_json(new_home / "installation.json", receipt)
    return {
        "restored": True,
        "home": str(new_home),
        "verification": verification,
        "secrets_restored": False,
        "runs": counts,
        "deep": deep,
    }
