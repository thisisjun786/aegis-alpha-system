"""Lossless source-only catalogs, separate from executable bundles and PIT publications."""

from __future__ import annotations

# ruff: noqa: S608 -- every dynamic identifier passes schema.quoted; values are bound.
# ruff: noqa: TRY301 -- transaction owner rolls back all boundary validation failures.
import base64
import hashlib
import json
import os
import shutil
import sqlite3
from contextlib import ExitStack, closing
from dataclasses import dataclass
from fractions import Fraction
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any, cast

from aegis_alpha.compute_resources import ComputeBudget, ComputeResourceError
from aegis_alpha.data.descriptor_tree import DescriptorTree
from aegis_alpha.storage import source_library_schema as schema
from aegis_alpha.storage.paths import private_source_file as private_file
from aegis_alpha.storage.paths import same_private_file
from aegis_alpha.storage.source_identity import link_source, verify_link
from aegis_alpha.storage.source_library_digest import BATCH_ROWS, arrow_digest, sqlite_digest
from aegis_alpha.storage.state import complete_operation, get_operation, prepare_operation

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa

    from aegis_alpha.storage.source_identity import SourceContent
    from aegis_alpha.storage.workspace import Workspace


_MAX_SOURCE_ID = 240
_SHA_LENGTH = 64
# Both digests consume a table in BATCH_ROWS units, so the live set is one
# canonical batch rather than the whole table. Measured on this tree, the worst
# sqlite_digest case is escape-heavy text: a megabyte of NUL characters becomes
# six-character escapes and peaks at 13.5x its bytes, against 4.5x for quotes or
# backslashes, 4.33x for a blob and 2.25x for plain ASCII. arrow_digest retains
# about 1.26x a batch plus roughly 8 bytes per cell. These carry margin over
# those observations.
_DIGEST_BYTE_FACTOR = 32
_DIGEST_CELL_BYTES = 64
# Verification reads markers in runs of at most this many, held together while each is
# verified and charged at most an eighth of what is left, like any collection a later
# step keeps live; a marker charged more than that is read alone.
_CHUNK_ROWS = 512
_CHUNK_SHARE = 8
# The storage operation that retires source tables (see ``source_retirement``).
RETIREMENT_KIND = "source-retire"


def retired_sources(workspace: Workspace) -> dict[str, dict[str, object]]:
    """Every ``source_retirements`` row by source ID; a v1 state store has none."""
    if (
        workspace.state.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='source_retirements'"
        ).fetchone()
        is None
    ):
        return {}
    return {
        str(row["source_id"]): dict(row)
        for row in workspace.state.execute("SELECT * FROM source_retirements")
    }


def committed_source_ids(workspace: Workspace) -> set[str]:
    """Every source an import has completed: the listed ones and the retired ones.

    An importer deciding whether a unit is already committed asks this, not
    ``list_sources``; a retired source is committed, its tables are just gone.
    """
    return {str(row["source_id"]) for row in list_sources(workspace)} | set(
        retired_sources(workspace)
    )


def manifest_digest(manifest_json: str) -> str:
    """The digest a retirement records: SHA-256 of the commit manifest text as stored.

    The manifest names every table the commit holds with its row count and content
    digest, and it stays in ``source_library_commits`` after the tables are dropped.
    """
    return hashlib.sha256(manifest_json.encode()).hexdigest()


def _retired_message(source_id: str, record: dict[str, object]) -> str:
    return (
        f"source {source_id} is retired; its rows are in {record['equivalent_to_source_id']} "
        f"and backup {record['backup_id']}"
    )


def _identity(source_id: str, digest: str) -> None:
    schema.quoted(source_id)
    if (
        len(source_id) > _MAX_SOURCE_ID
        or len(digest) != _SHA_LENGTH
        or any(c not in "0123456789abcdef" for c in digest)
    ):
        raise ValueError("source ID or sha256 is invalid")


def _marker(workspace: Workspace, source_id: str) -> tuple[object, ...] | None:
    for conn in schema.connections(workspace).values():
        if schema.admit(conn, create=False):
            row = conn.execute(
                "SELECT operation_id,request_hash,source_sha256,store_kind,manifest_json "
                "FROM source_library_commits WHERE source_id=?",
                [source_id],
            ).fetchone()
            if row is not None:
                return tuple(row)
    return None


def _prepare(
    workspace: Workspace, source_id: str, digest: str, kind: str, detail: object
) -> tuple[str, str, dict[str, object] | None]:
    _identity(source_id, digest)
    schema.ensure(workspace, create=True)
    request = hashlib.sha256(schema.encoded([source_id, digest, kind, detail]).encode()).hexdigest()
    op_id = "source:" + hashlib.sha256(source_id.encode()).hexdigest()
    previous = _marker(workspace, source_id)
    if previous and (previous[0], previous[1], previous[2], previous[3]) != (
        op_id,
        request,
        digest,
        kind,
    ):
        raise ValueError("source ID already identifies different content")
    if previous and source_id in retired_sources(workspace):
        # The same request for a retired source is its earlier import: reused, never rebuilt.
        return (
            op_id,
            request,
            {
                "source_id": source_id,
                "reused": True,
                "retired": True,
                "tables": json.loads(str(previous[4]))["tables"],
                "link": link_source(workspace, source_id),
            },
        )
    prepare_operation(
        workspace.state,
        operation_id=op_id,
        kind="source_import",
        request_hash=request,
        target_id=source_id,
        expected_parent=None,
        payload_hash=digest,
    )
    if previous:
        manifest = json.loads(str(previous[4]))
        _verify_manifest(workspace, manifest)
        complete_operation_if_pending(workspace, op_id, request)
        return (
            op_id,
            request,
            {
                "source_id": source_id,
                "reused": True,
                "tables": manifest["tables"],
                "link": link_source(workspace, source_id),
            },
        )
    return op_id, request, None


def complete_operation_if_pending(workspace: Workspace, op_id: str, request: str) -> None:
    operation = get_operation(workspace.state, op_id)
    if operation and operation["phase"] == "PREPARED":
        complete_operation(workspace.state, op_id, request)


def _commit(  # noqa: PLR0913, PLR0917 -- explicit cross-store commit identity
    workspace: Workspace,
    source_id: str,
    digest: str,
    kind: str,
    op_id: str,
    request: str,
    tables: list[dict[str, object]],
    metadata: object = None,
) -> dict[str, object]:
    conn = schema.connections(workspace)[kind]
    manifest = {"source_id": source_id, "store": kind, "tables": tables, "metadata": metadata}
    conn.execute(
        "INSERT INTO source_library_commits VALUES (?,?,?,?,?,?)",
        [source_id, op_id, request, digest, kind, schema.encoded(manifest)],
    )
    conn.execute("COMMIT")
    complete_operation(workspace.state, op_id, request)
    return {
        "source_id": source_id,
        "reused": False,
        "tables": tables,
        "link": link_source(workspace, source_id),
    }


def import_sqlite(  # noqa: C901, PLR0912, PLR0915 -- one snapshot transaction boundary
    workspace: Workspace, path: Path, source_id: str, sha256: str, *, store: str = "strategies"
) -> dict[str, object]:
    """Import a closed, private SQLite backup snapshot without replaying its DDL."""
    if store != "strategies":
        raise ValueError("SQLite source catalogs use the private strategy store")
    info = private_file(path)
    if any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-journal")):
        raise ValueError("source requires a closed SQLite backup snapshot without WAL/journal")
    with ExitStack() as resources:
        directory = resources.enter_context(
            TemporaryDirectory(prefix="aas-sqlite-", dir=workspace.paths.runtime)
        )
        snapshot = Path(directory) / "snapshot.sqlite3"
        with (
            DescriptorTree.open_path(path.parent) as tree,
            tree.binary_reader(path.name, require_single_link=True) as handle,
            snapshot.open("w+b") as image,
        ):
            opened = os.fstat(handle.fileno())
            if not same_private_file(info, opened):
                raise ValueError("SQLite snapshot changed before import")
            shutil.copyfileobj(handle, image)
            image.seek(0)
            if hashlib.file_digest(image, "sha256").hexdigest() != sha256:
                raise ValueError("source sha256 mismatch")
        op_id, request, reused = _prepare(workspace, source_id, sha256, store, None)
        if reused:
            return reused
        destination = cast("sqlite3.Connection", schema.connections(workspace)[store])
        # Only this private, verified byte image is immutable, never the caller's live path.
        origin = resources.enter_context(
            closing(sqlite3.connect(snapshot.as_uri() + "?mode=ro&immutable=1", uri=True))
        )
        origin.execute("PRAGMA query_only=ON")
        origin.execute("PRAGMA trusted_schema=OFF")
        origin.execute("BEGIN")
        tables: list[dict[str, object]] = []
        try:
            definitions = origin.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            ).fetchall()
            destination.execute("BEGIN TRANSACTION")
            for name, ddl in definitions:
                if "VIRTUAL TABLE" in (ddl or "").upper():
                    raise ValueError("virtual source tables are unsupported")
                fields = origin.execute(
                    "PRAGMA table_xinfo(" + schema.quoted(name) + ")"
                ).fetchall()
                if any(row[6] for row in fields):
                    raise ValueError("generated source columns are unsupported")
                columns = [row[1] for row in fields]
                if "_aas_ordinal" in {c.casefold() for c in columns}:
                    raise ValueError("reserved SQLite source column")
                target = (
                    "sl_" + hashlib.sha256(schema.encoded([source_id, name]).encode()).hexdigest()
                )
                destination.execute(
                    "CREATE TABLE "
                    + schema.quoted(target)
                    + " (_aas_ordinal INTEGER PRIMARY KEY,"
                    + ",".join(schema.quoted(c) + " ANY" for c in columns)
                    + ") STRICT"
                )
                selection = ",".join(map(schema.quoted, columns))
                source_rows = origin.execute("SELECT " + selection + " FROM " + schema.quoted(name))
                count = 0
                while batch := source_rows.fetchmany(10000):
                    destination.executemany(
                        "INSERT INTO "
                        + schema.quoted(target)
                        + " VALUES ("
                        + ",".join("?" for _ in range(len(columns) + 1))
                        + ")",
                        [(count + n, *row) for n, row in enumerate(batch)],
                    )
                    count += len(batch)
                observed, digest = sqlite_digest(
                    destination.execute(
                        "SELECT "
                        + selection
                        + " FROM "
                        + schema.quoted(target)
                        + " ORDER BY _aas_ordinal"
                    )
                )
                original_count, original_digest = sqlite_digest(
                    origin.execute("SELECT " + selection + " FROM " + schema.quoted(name))
                )
                if (observed, digest) != (original_count, original_digest) or count != observed:
                    raise ValueError("source SQLite reconciliation failed")
                tables.append(
                    {
                        "name": name,
                        "target": target,
                        "rows": count,
                        "digest": digest,
                        "columns": columns,
                        "original_ddl": ddl,
                        "format": "sqlite",
                    }
                )
            after = private_file(path)
            if not same_private_file(info, after):
                raise ValueError("SQLite snapshot changed during import")
            return _commit(workspace, source_id, sha256, store, op_id, request, tables)
        except BaseException:
            if destination.in_transaction:
                destination.rollback()
            raise


def import_arrow(  # noqa: PLR0913 -- public provenance and reader inputs
    workspace: Workspace,
    source_id: str,
    sha256: str,
    table_name: str,
    reader: pa.RecordBatchReader,
    *,
    metadata: object = None,
) -> dict[str, object]:
    """Import under an explicit source ID that an earlier commit or pin already names.

    New loaders use ``import_content_arrow``, whose ID comes from the original bytes.
    """
    from aegis_alpha.storage.source_library_arrow import ingest_arrow_retained  # noqa: PLC0415

    return ingest_arrow_retained(
        workspace, source_id, sha256, table_name, reader, metadata=metadata
    )


def import_content_arrow(
    workspace: Workspace,
    content: SourceContent,
    table_name: str,
    reader: pa.RecordBatchReader,
    *,
    lineage: object = None,
) -> dict[str, object]:
    """Import under the content-addressed ID of the original bytes in ``content``."""
    from aegis_alpha.storage.source_library_arrow import ingest_arrow  # noqa: PLC0415

    return ingest_arrow(workspace, content, table_name, reader, lineage=lineage)


def _admit_source_batch(
    conn: sqlite3.Connection | duckdb.DuckDBPyConnection,
    table: dict[str, object],
    store: str,
    columns: list[str],
    allowance: int,
) -> None:
    """Bound the largest canonical batch before either digest reads the table.

    Variable-width values are charged in bytes because retained SQLite columns are
    declared ANY, so one cell can hold an arbitrary blob and a per-cell constant
    would not bound it. The maximum batch is preflighted rather than the first,
    since a large value placed after the first batch would otherwise pass.
    """
    if store == "market":
        widths = [
            "coalesce(octet_length(encode(CAST(" + schema.quoted(name) + " AS VARCHAR))),0)"
            for name in columns
        ]
        # DuckDB division is fractional; integer division keeps real batch groups.
        divide = "//"
    else:
        widths = [
            "coalesce(length(CAST(" + schema.quoted(name) + " AS BLOB)),0)" for name in columns
        ]
        divide = "/"
    # Project only the bucket and the row width. SELECT * would carry every source
    # column into the grouping, and a column literally named like the bucket would
    # silently regroup the charge. Combine each batch's own row and byte terms
    # before taking the maximum, because the widest batch and the fullest batch
    # need not be the same one.
    charge = cast(
        "tuple[int]",
        conn.execute(
            "SELECT coalesce(max("
            + str(_DIGEST_CELL_BYTES * len(columns))
            + "*n+"
            + str(_DIGEST_BYTE_FACTOR)
            + "*b),0) FROM (SELECT count(*) AS n, coalesce(sum(w),0) AS b FROM ("
            "SELECT (row_number() OVER (ORDER BY _aas_ordinal) - 1) "
            + divide
            + " "
            + str(BATCH_ROWS)
            + " AS g, "
            + "+".join(widths)
            + " AS w FROM "
            + schema.quoted(str(table["target"]))
            + ") GROUP BY g)"
        ).fetchone(),
    )[0]
    if charge > allowance:
        raise ComputeResourceError("source table batch exceeds materialization budget")


def _verify_manifest(
    workspace: Workspace, manifest: dict[str, object], allowance: int | None = None
) -> None:
    """Verify retained content. Callers that own a compute allocation pass it here.

    The import and recovery callers admit their own input at their own boundary and
    intentionally pass no allowance; charging them would reject a legitimate large
    sparse import. Budgeting the recovery command is a separate change.
    """
    verify_tables(schema.connections(workspace)[str(manifest["store"])], manifest, allowance)


def verify_tables(
    conn: sqlite3.Connection | duckdb.DuckDBPyConnection,
    manifest: dict[str, object],
    allowance: int | None = None,
) -> None:
    """Rehash one commit's tables on ``conn`` against the digests its manifest records.

    ``conn`` is the store the manifest names, in this installation or in a backup of it.
    """
    for table in cast("list[dict[str, object]]", manifest["tables"]):
        columns = cast("list[str]", table["columns"])
        if allowance is not None:
            _admit_source_batch(conn, table, str(manifest["store"]), columns, allowance)
        order = "_aas_ordinal"
        query = (
            "SELECT "
            + ",".join(map(schema.quoted, columns))
            + " FROM "
            + schema.quoted(str(table["target"]))
            + " ORDER BY "
            + order
        )
        if table["format"] == "sqlite":
            observed = sqlite_digest(cast("sqlite3.Connection", conn).execute(query))
        else:
            # Only the Arrow path needs pyarrow. A default installation omits it,
            # so importing it for a SQLite source would break maintenance there.
            import pyarrow as pa  # noqa: PLC0415

            original = pa.ipc.read_schema(
                pa.BufferReader(base64.b64decode(str(table["arrow_schema"])))
            )
            relation = schema.arrow_relation(cast("duckdb.DuckDBPyConnection", conn), query)
            with relation.to_arrow_reader(65536) as batches:
                cast_reader = pa.RecordBatchReader.from_batches(
                    original, (batch.cast(original) for batch in batches)
                )
                observed = arrow_digest(cast_reader)
        if observed != (table["rows"], table["digest"]):
            raise ValueError("source library content/count mismatch")


def _stored_columns(conn: sqlite3.Connection | duckdb.DuckDBPyConnection, target: str) -> list[str]:
    """A stored source table's column names in declaration order, in either store."""
    return [
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM pragma_table_info(?) ORDER BY cid", [target]
        ).fetchall()
    ]


def _admit_table_names(
    connections: dict[str, sqlite3.Connection | duckdb.DuckDBPyConnection], allowance: int
) -> int:
    """Charge every store's table-name list before a digest-only verification holds it."""
    estimated = 0
    for kind, conn in connections.items():
        width = "octet_length(encode(name))" if kind == "market" else "length(CAST(name AS BLOB))"
        estimated += cast(
            "tuple[int]",
            conn.execute(
                "SELECT count(*)*2048+coalesce(sum(32*" + width + "),0) "
                "FROM sqlite_master WHERE type='table'"
            ).fetchone(),
        )[0]
        if estimated > allowance:
            raise ComputeResourceError("source store catalog exceeds materialization budget")
    return estimated


def _table_names(conn: sqlite3.Connection | duckdb.DuckDBPyConnection) -> set[str]:
    """Every table one store holds, read once instead of once per source table."""
    return {
        str(row[0])
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }


def _compare_recorded(workspace: Workspace, manifest: dict[str, object], present: set[str]) -> None:
    """Compare a commit's recorded tables with the stored ones without reading a row.

    Each table the manifest names is among the store's ``present`` tables, with exactly
    the recorded columns around the ordinal and the recorded row count. The recorded
    content digest is what ``_verify_manifest`` recomputes, which only a deep
    verification does.
    """
    conn = schema.connections(workspace)[str(manifest["store"])]
    for table in cast("list[dict[str, object]]", manifest["tables"]):
        target = str(table["target"])
        columns = cast("list[str]", table["columns"])
        expected = (
            ["_aas_ordinal", *columns]
            if table["format"] == "sqlite"
            else [*columns, "_aas_ordinal"]
        )
        if target not in present or _stored_columns(conn, target) != expected:
            raise ValueError("source library table/column mismatch")
        counted = cast(
            "tuple[int]", conn.execute("SELECT count(*) FROM " + schema.quoted(target)).fetchone()
        )
        if counted[0] != table["rows"]:
            raise ValueError("source library row count mismatch")


def _verify_stored(
    workspace: Workspace, manifest: dict[str, object], allowance: int, present: set[str] | None
) -> None:
    """Rehash a live commit's tables when deep (``present`` is None), else compare records."""
    if present is None:
        _verify_manifest(workspace, manifest, allowance)
    else:
        _compare_recorded(workspace, manifest, present)


def list_sources(workspace: Workspace) -> list[dict[str, object]]:
    """Every completed source whose tables are present; a retired source is not listed."""
    if not schema.ensure(workspace):
        return []
    retired = retired_sources(workspace)
    result = []
    for kind, conn in schema.connections(workspace).items():
        for row in conn.execute(
            "SELECT source_id,operation_id,request_hash,source_sha256,manifest_json "
            "FROM source_library_commits"
        ).fetchall():
            if row[0] in retired:
                continue
            operation = get_operation(workspace.state, row[1])
            if (
                operation
                and operation["phase"] == "COMPLETED"
                and operation["request_hash"] == row[2]
            ):
                result.append(
                    {"source_id": row[0], "store": kind, "sha256": row[3], "source_only": True}
                )
    return sorted(result, key=lambda value: str(value["source_id"]))


def source_entry(workspace: Workspace, source_id: str) -> dict[str, object] | None:
    """The ``list_sources`` entry of one source, or None when that listing would omit it.

    Reads only that source's commit rows and their operations, so resolving the pins of a
    many-table promotion does not list every source once per pin.
    """
    if not schema.ensure(workspace) or source_id in retired_sources(workspace):
        return None
    for kind, conn in schema.connections(workspace).items():
        for row in conn.execute(
            "SELECT source_id,operation_id,request_hash,source_sha256 "
            "FROM source_library_commits WHERE source_id=?",
            [source_id],
        ).fetchall():
            operation = get_operation(workspace.state, row[1])
            if (
                operation
                and operation["phase"] == "COMPLETED"
                and operation["request_hash"] == row[2]
            ):
                return {"source_id": row[0], "store": kind, "sha256": row[3], "source_only": True}
    return None


def _visible(workspace: Workspace, source_id: str) -> dict[str, object]:
    if (record := retired_sources(workspace).get(source_id)) is not None:
        raise ValueError(_retired_message(source_id, record))
    if source_entry(workspace, source_id) is None:
        raise ValueError("unknown or incomplete source")
    marker = _marker(workspace, source_id)
    if marker is None:
        raise ValueError("source marker missing")
    return json.loads(str(marker[4]))


def list_tables(workspace: Workspace, source_id: str) -> list[dict[str, object]]:
    return cast("list[dict[str, object]]", _visible(workspace, source_id)["tables"])


def source_metadata(workspace: Workspace, source_id: str) -> object:
    """The ``metadata`` a completed source's commit manifest records (None when absent).

    The metadata is returned only when the commit's request hash, which the completed
    operation also records, recomputes from the manifest's table and metadata. A
    content source's metadata holds its content record, which the hash covers, and
    its lineage, which it does not; any other metadata is the request itself.
    """
    from aegis_alpha.storage.source_identity import is_content_record  # noqa: PLC0415

    manifest = _visible(workspace, source_id)
    marker = _marker(workspace, source_id)
    metadata = manifest.get("metadata")
    tables = cast("list[dict[str, object]]", manifest["tables"])
    if marker is None or manifest.get("store") != "market" or len(tables) != 1:
        raise ValueError("source metadata is read from a one-table market source")
    table = tables[0]
    requests: list[object] = [metadata]
    if is_content_record(metadata) and set(cast("dict[str, object]", metadata)) == {
        "source",
        "lineage",
    }:
        requests = [{"source": cast("dict[str, object]", metadata)["source"]}]
    for request in requests:
        detail = [table["name"], table.get("arrow_schema"), request]
        expected = hashlib.sha256(
            schema.encoded([source_id, marker[2], "market", detail]).encode()
        ).hexdigest()
        if expected == marker[1]:
            return metadata
    raise ValueError(f"source {source_id} manifest does not match its request hash")


_MARKER_FIELDS = (
    "source_id",
    "operation_id",
    "request_hash",
    "source_sha256",
    "store_kind",
    "manifest_json",
)
_OPERATION_FIELDS = (
    "operation_id",
    "kind",
    "request_hash",
    "target_id",
    "expected_parent",
    "payload_hash",
    "phase",
    "failure_reason",
)


def _octets(kind: str, fields: tuple[str, ...]) -> str:
    """SQL for the byte width of ``fields`` together, in the store ``kind`` names.

    Every byte counts, NULs and UTF-8 included, and a NULL field counts as empty;
    SQLite's nullable source_id primary key must not hide a whole row's size.
    """
    return "+".join(
        "coalesce(octet_length(encode(" + field + ")),0)"
        if kind == "market"
        else "coalesce(length(CAST(" + field + " AS BLOB)),0)"
        for field in fields
    )


def _admit_source_metadata(workspace: Workspace, max_materialization_bytes: int) -> int:
    # list_sources fetches all markers before visibility filtering; _marker also
    # fetches store_kind, so every field is charged.
    connections = schema.connections(workspace)
    estimated = 0
    for kind, conn in connections.items():
        aggregate = cast(
            "tuple[int]",
            conn.execute(
                "SELECT count(*)*2048+coalesce(sum(32*("
                + _octets(kind, _MARKER_FIELDS)
                + ")),0) FROM source_library_commits"
            ).fetchone(),
        )
        estimated += aggregate[0]
        if estimated > max_materialization_bytes:
            raise ComputeResourceError("source metadata exceeds materialization budget")
    # Only now may operation IDs enter Python. get_operation materializes all
    # eight text fields even when list_sources subsequently ignores the source.
    # Scope this to referenced intents, not every operation in the installation.
    for conn in connections.values():
        for (operation_id,) in conn.execute(
            "SELECT operation_id FROM source_library_commits"
        ).fetchall():
            estimated += _operation_charge(workspace, operation_id)
            if estimated > max_materialization_bytes:
                raise ComputeResourceError(
                    "source operation metadata exceeds materialization budget"
                )
    return estimated


def _operation_charge(workspace: Workspace, operation_id: object) -> int:
    """What ``get_operation`` materializes for one intent; nothing when it is absent."""
    row = workspace.state.execute(
        "SELECT 2048+32*("
        + _octets("state", _OPERATION_FIELDS)
        + ") FROM storage_operations WHERE operation_id=?",
        (operation_id,),
    ).fetchone()
    return 0 if row is None else cast("int", row[0])


def _admit_markers(
    connections: dict[str, sqlite3.Connection | duckdb.DuckDBPyConnection], allowance: int
) -> tuple[int, dict[str, list[tuple[int, int]]]]:
    """Charge what a verification holds of every marker, before any marker is read.

    Verification keeps each marker's source ID and reads the marker itself, manifest
    included, one at a time. So the IDs are charged together and the rest of every
    marker must fit alone in what they leave, which never charges more than all markers
    together. Returns the charge for the IDs and, per store, each marker's rowid with
    the charge for the rest of it.
    """
    held = 0
    markers: dict[str, list[tuple[int, int]]] = {}
    for kind, conn in connections.items():
        held += cast(
            "tuple[int]",
            conn.execute(
                "SELECT count(*)*2048+coalesce(sum(32*("
                + _octets(kind, ("source_id",))
                + ")),0) FROM source_library_commits"
            ).fetchone(),
        )[0]
        if held > allowance:
            raise ComputeResourceError("source metadata exceeds materialization budget")
        markers[kind] = [
            (int(row[0]), int(row[1]))
            for row in conn.execute(
                "SELECT rowid,32*("
                + _octets(kind, _MARKER_FIELDS[1:])
                + ") FROM source_library_commits ORDER BY rowid"
            ).fetchall()
        ]
    if any(charge >= allowance - held for rows in markers.values() for _, charge in rows):
        raise ComputeResourceError("source metadata exceeds materialization budget")
    return held, markers


def admit_source_table(
    workspace: Workspace, source_id: str, table_name: str, *, max_materialization_bytes: int
) -> int:
    """Bound the existing source reader's metadata and complete table before it fetches.

    Return the admitted estimate, so a caller holding several tables can charge them together.

    This SELECT-only capacity check is not content authentication: resolve_source
    remains the owner of exact SourcePin/intent/marker/table digest verification.
    Account for all columns, including unmapped variable-width source evidence.
    """
    if not schema.ensure(workspace):
        raise ValueError("native input requires retained source evidence")
    connections = schema.connections(workspace)
    estimated = _admit_source_metadata(workspace, max_materialization_bytes)
    marker = _marker(workspace, source_id)
    if marker is None:
        raise ValueError("native input requires retained source evidence")
    manifest = json.loads(str(marker[4]))
    tables = [table for table in manifest["tables"] if table["name"] == table_name]
    if len(tables) != 1:
        raise ValueError("native input requires one retained source table")
    table = tables[0]
    kind = str(marker[3])
    sizes = [
        "coalesce(octet_length(encode(CAST(" + schema.quoted(column) + " AS VARCHAR))),0)"
        if kind == "market"
        else "coalesce(length(CAST(" + schema.quoted(column) + " AS BLOB)),0)"
        for column in table["columns"]
    ]
    count, size = cast(
        "tuple[int, int]",
        connections[kind]
        .execute(
            "SELECT count(*),coalesce(sum("
            + "+".join(sizes)
            + "),0) FROM "
            + schema.quoted(table["target"])
        )
        .fetchone(),
    )
    estimated += count * (2048 + 512 * len(sizes)) + 32 * size
    if estimated > max_materialization_bytes:
        raise ComputeResourceError("source table exceeds materialization budget")
    return estimated


def read_table(
    workspace: Workspace, source_id: str, table_name: str, limit: int = 100
) -> dict[str, object]:
    """Use the shared JSON-safe, byte-bounded inspection contract."""
    from aegis_alpha.storage.source_reader import inspect_source  # noqa: PLC0415

    return dict(inspect_source(workspace, source_id, table_name, limit=limit))


@dataclass(frozen=True, slots=True)
class _Verified:
    """What one verified marker adds to the report."""

    source_id: str
    # The retired row count when the source is retired.
    retired_rows: int | None
    # The table and row counts when it is a completed live source.
    counted: tuple[int, int] | None
    linked: bool


def _marker_runs(markers: list[tuple[int, int]], cap: int) -> list[list[tuple[int, int]]]:
    """Split the admitted markers, in rowid order, into runs read one statement each.

    A run holds at most ``_CHUNK_ROWS`` markers whose charges together stay within
    ``cap``; a marker charged more than ``cap`` is a run alone.
    """
    runs: list[list[tuple[int, int]]] = []
    for marker in markers:
        run = runs[-1] if runs else None
        if run is None or len(run) >= _CHUNK_ROWS or sum(cost for _, cost in run) + marker[1] > cap:
            runs.append([marker])
        else:
            run.append(marker)
    return runs


def _read_run(
    conn: sqlite3.Connection | duckdb.DuckDBPyConnection, run: list[tuple[int, int]]
) -> list[tuple[Any, ...]]:
    """One run's markers by their rowid range; a range holding others is refused."""
    rows = conn.execute(
        "SELECT rowid,source_id,operation_id,request_hash,source_sha256,manifest_json "
        "FROM source_library_commits WHERE rowid BETWEEN ? AND ? ORDER BY rowid",
        [run[0][0], run[-1][0]],
    ).fetchall()
    if [int(row[0]) for row in rows] != [rowid for rowid, _ in run]:
        raise ValueError("source library markers changed during verification")
    return [tuple(row[1:]) for row in rows]


def _verify_marker(  # noqa: PLR0913 -- one marker's store, allowance and lookups
    workspace: Workspace,
    conn: sqlite3.Connection | duckdb.DuckDBPyConnection,
    row: tuple[Any, ...],
    allowance: int,
    *,
    retired: dict[str, dict[str, object]],
    present: set[str] | None,
    only: frozenset[str] | None,
) -> _Verified:
    """Verify one admitted marker with its intent, the tables it names and its link.

    The marker is decoded once here and its intent read once, and the link is checked
    from both. The manifest and the intent are released on return, so one is live at a
    time. A source outside ``only`` keeps every check but the stored-table one and the
    rehash of its ID document.
    """
    left = allowance - _operation_charge(workspace, row[1])
    if left <= 0:
        raise ComputeResourceError("source operation metadata exceeds materialization budget")
    operation = get_operation(workspace.state, row[1])
    if not operation or (
        operation["kind"],
        operation["request_hash"],
        operation["target_id"],
        operation["payload_hash"],
    ) != ("source_import", row[2], row[0], row[3]):
        raise ValueError("source marker/intent mismatch")
    source_id = str(row[0])
    # As every reader decodes it: a manifest stored as anything but text never parses.
    manifest = json.loads(str(row[4]))
    scoped = only is None or source_id in only
    counted: tuple[int, int] | None = None
    if (record := retired.get(source_id)) is not None:
        _verify_retired(
            workspace,
            conn,
            manifest_json=str(row[4]),
            manifest=manifest,
            record=record,
            operation=operation,
        )
        retired_rows: int | None = cast("int", record["rows"])
    else:
        if scoped:
            _verify_stored(workspace, manifest, left, present)
        if operation["phase"] != "COMPLETED":
            return _Verified(source_id, None, None, linked=False)
        retired_rows = None
        counted = (len(manifest["tables"]), sum(t["rows"] for t in manifest["tables"]))
    linked = verify_link(
        workspace,
        source_id,
        str(row[3]),
        manifest.get("metadata"),
        operation,
        rehash_document=scoped,
    )
    return _Verified(source_id, retired_rows, counted, linked)


def verify_sources(  # noqa: C901 -- live and retired commits under one admission
    workspace: Workspace,
    *,
    budget: ComputeBudget | None = None,
    deep: bool = False,
    only: frozenset[str] | None = None,
) -> dict[str, object] | None:
    """Verify retained sources within whatever the caller's budget still allows.

    Every marker is matched to its intent, link and retirement record. A live table is
    compared with its recorded columns and row count; ``deep`` also rehashes its rows
    against the recorded digest. The report is the same in both modes. With ``only``, the
    stored tables and the content ID document of the sources it names are checked and the
    others keep every other check, so the counts in the report stay those of the whole
    library. Markers are read a run at a time, each run charged while its markers are
    verified.
    """
    if not schema.ensure(workspace):
        return None
    budget = budget or ComputeBudget(Fraction(1), 512 * 1024 * 1024)
    allowance = budget.available_bytes
    connections = schema.connections(workspace)
    # The default holds each store's table names in place of per-table lookups.
    remaining = allowance - (0 if deep else _admit_table_names(connections, allowance))
    # The names and the source IDs stay live while every table is verified, so each
    # marker and its tables are admitted against what both leave.
    held, markers = _admit_markers(connections, remaining)
    remaining -= held
    total = tables = sources = linked = 0
    # Every marker's source ID, already charged above.
    marked: set[str] = set()
    retired = retired_sources(workspace)
    retired_seen: dict[str, int] = {}
    for kind, conn in connections.items():
        present = None if deep else _table_names(conn)
        for run in _marker_runs(markers[kind], remaining // _CHUNK_SHARE):
            charge = sum(cost for _, cost in run)
            rows = _read_run(conn, run)
            for row in rows:
                verified = _verify_marker(
                    workspace,
                    conn,
                    row,
                    remaining - charge,
                    retired=retired,
                    present=present,
                    only=only,
                )
                # One ID names one commit: importers refuse an ID any store holds.
                if verified.source_id in marked:
                    raise ValueError("source ID is committed in more than one store")
                marked.add(verified.source_id)
                linked += verified.linked
                if verified.retired_rows is not None:
                    retired_seen[verified.source_id] = verified.retired_rows
                elif verified.counted is not None:
                    sources += 1
                    tables += verified.counted[0]
                    total += verified.counted[1]
            # Released before the next run is read, so one run is live at a time.
            del rows
    for row in workspace.state.execute(
        "SELECT target_id FROM storage_operations WHERE kind='source_import' AND phase='COMPLETED'"
    ):
        if row[0] not in marked:
            raise ValueError("completed source intent lacks target marker")
    if retired.keys() - retired_seen.keys():
        raise ValueError("retired source lacks its commit marker")
    report: dict[str, object] = {"sources": sources, "tables": tables, "rows": total}
    # Like the link count, this appears only once a source is retired.
    if retired_seen:
        report["retired"] = {"sources": len(retired_seen), "rows": sum(retired_seen.values())}
    # The count appears once a link exists, so a report without links keeps its shape.
    if linked:
        report["linked"] = linked
    return report


def table_present(conn: sqlite3.Connection | duckdb.DuckDBPyConnection, name: str) -> bool:
    """Whether a source table exists in the store that commits it."""
    return (
        conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", [name]).fetchone()
        is not None
    )


def _verify_retired(  # noqa: PLR0913 -- one retired commit's marker, record and intent
    workspace: Workspace,
    conn: sqlite3.Connection | duckdb.DuckDBPyConnection,
    *,
    manifest_json: str,
    manifest: dict[str, object],
    record: dict[str, object],
    operation: dict[str, object],
) -> None:
    """A retired commit keeps its marker and link; its tables are gone as recorded."""
    tables = cast("list[dict[str, object]]", manifest["tables"])
    retirement = get_operation(workspace.state, str(record["operation_id"]))
    if (
        operation["phase"] != "COMPLETED"
        or retirement is None
        or (retirement["kind"], retirement["phase"]) != (RETIREMENT_KIND, "COMPLETED")
    ):
        raise ValueError("retired source lacks a completed import and retirement")
    if manifest_digest(manifest_json) != record["digest"] or record["rows"] != sum(
        cast("int", table["rows"]) for table in tables
    ):
        raise ValueError("retirement record does not match the retired commit manifest")
    if any(table_present(conn, str(table["target"])) for table in tables):
        raise ValueError("retired source table is still present")
    if _marker(workspace, str(record["equivalent_to_source_id"])) is None:
        raise ValueError("retired source names an equivalent source without a commit")


def recover_source(workspace: Workspace, operation_id: str) -> bool:
    """Finish a prepared source intent only after verifying its committed target."""
    operation = get_operation(workspace.state, operation_id)
    if operation is None or operation["kind"] != "source_import":
        raise ValueError("expected a source import operation")
    if not schema.ensure(workspace):
        return False
    marker = _marker(workspace, str(operation["target_id"]))
    if marker is None:
        return False
    if tuple(marker[:3]) != (
        operation_id,
        operation["request_hash"],
        operation["payload_hash"],
    ):
        raise ValueError("source marker/intent mismatch")
    _verify_manifest(workspace, json.loads(str(marker[4])))
    complete_operation_if_pending(workspace, operation_id, str(operation["request_hash"]))
    link_source(workspace, str(operation["target_id"]))
    return True
