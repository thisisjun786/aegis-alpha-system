"""Native immutable generations, exact decimals, and revision-aware cutoff reads."""

from __future__ import annotations

import hashlib
import json
import math
import re
import time
import uuid
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, localcontext
from types import MappingProxyType
from typing import TYPE_CHECKING, cast

from aegis_alpha.compute_resources import ComputeBudget, ComputeResourceError
from aegis_alpha.storage.market_schema import (
    COMMON,
    DOMAIN_VERSIONS,
    DOMAINS,
    MIGRATIONS,
    NATURAL_KEYS,
    PRICE_FIELD_VALUES,
    PRICE_FIELDS,
    rowset_encoding_bytes,
    text_bytes,
    text_columns,
)

if TYPE_CHECKING:
    import duckdb

RECORD_SCHEMA = "aas-market-rowset-v1"
_SCHEMA = RECORD_SCHEMA
# Version N's recorded checksum is the SHA-256 of MIGRATIONS[N - 1].
MARKET_CHECKSUMS = tuple(hashlib.sha256(text.encode()).hexdigest() for text in MIGRATIONS)
_MARKER_COLUMNS = (
    "generation_id",
    "dataset_id",
    "version",
    "parent_id",
    "sequence",
    "domain",
    "record_schema",
    "delta_hash",
    "chain_hash",
    "row_count",
    "operation_id",
    "request_hash",
)
_SHA256_LENGTH = 64
_MAX_READ_ROWS = 100_000
_CLOSE_ONLY_NULLS = ("open", "high", "low", "volume")
# DuckDB reports exhausting its memory limit as an OutOfMemoryException, except at
# COMMIT, which reports the same exhaustion as a TransactionException naming the
# allocation or block pin that failed. Any other failed COMMIT (a constraint violation,
# a write conflict) is not a capacity error and keeps its own type.
# DuckDB reports a COMMIT that ran out of memory as this fixed prefix and the buffer
# manager's or allocator's own message: "could not allocate block", "failed to allocate
# data", "failed to pin block", or the allocator's "Failed to allocate block of N bytes
# (bad allocation)" (and "Failed to re-allocate"), whose case differs, so the cause alone
# is matched without case. Exhausting max_temp_directory_size ("failed to offload data
# block ... set by the 'max_temp_directory_size' setting") is DuckDB's OutOfMemoryException
# outside COMMIT, so it is capacity there by type and, after this prefix, by its leading
# cause here: spilling more than the cap allows is the memory limit's exhaustion, not a
# disk fault. Only that leading cause counts: a constraint violation quotes its key after
# the prefix, and the key may contain any of these phrases.
_COMMIT_CAPACITY = re.compile(
    r"TransactionContext Error: Failed to commit: "
    r"(?i:could not allocate|failed to allocate|failed to re-allocate|failed to pin block"
    r"|failed to offload data block) "
)
_NO_TRANSACTION = "no transaction is active"
_INVALIDATED = "database has been invalidated"


def initialize_market(
    connection: duckdb.DuckDBPyConnection, installation_id: str, *, version: int | None = None
) -> int:
    """Create the market store at ``version`` (the newest by default), or validate it.

    A new store applies every version's text in one transaction, so it holds the same
    objects and receipts as a store that was migrated to the same version.
    """
    target = len(MIGRATIONS) if version is None else version
    if not 1 <= target <= len(MIGRATIONS):
        raise ValueError("unknown store schema version")
    tables = connection.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
    ).fetchall()
    if ("store_info",) in tables:
        return validate_market(connection, installation_id)
    if tables:
        raise ValueError("refusing to initialize an unrecognized DuckDB store")
    connection.execute("BEGIN TRANSACTION")
    try:
        for text in MIGRATIONS[:target]:
            connection.execute(text)
        connection.execute(
            "INSERT INTO store_info VALUES (?, ?, ?, 'market')",
            [uuid.uuid4().hex, installation_id, target],
        )
        applied = time.time_ns() // 1000
        for number in range(1, target + 1):
            connection.execute(
                "INSERT INTO schema_migrations VALUES (?, ?, ?)",
                [number, MARKET_CHECKSUMS[number - 1], applied],
            )
        connection.execute("COMMIT")
    except BaseException:
        rollback(connection)
        raise
    return target


def validate_market(connection: duckdb.DuckDBPyConnection, installation_id: str) -> int:
    """Return the market store's version after checking its whole receipt history."""
    rows = connection.execute(
        "SELECT installation_id,schema_version,kind FROM store_info"
    ).fetchall()
    history = connection.execute(
        "SELECT version,checksum FROM schema_migrations ORDER BY version"
    ).fetchall()
    if any(not 1 <= version <= len(MARKET_CHECKSUMS) for version, _ in history):
        raise ValueError("unknown store schema version")
    version = len(history)
    if rows != [(installation_id, version, "market")] or history != [
        (number, MARKET_CHECKSUMS[number - 1]) for number in range(1, version + 1)
    ]:
        raise ValueError("market store identity or schema checksum mismatch")
    return version


def upgrade_market(connection: duckdb.DuckDBPyConnection, installation_id: str, target: int) -> int:
    """Apply the market versions after the store's own up to ``target`` in one transaction.

    A store already at ``target`` is left alone and none is downgraded. The old receipts
    stay; one row is added per applied version and store_info names the new version.
    """
    current = validate_market(connection, installation_id)
    if not 1 <= target <= len(MIGRATIONS) or current > target:
        raise ValueError("unknown or older store schema version requested")
    if current == target:
        return current
    connection.execute("BEGIN TRANSACTION")
    try:
        for text in MIGRATIONS[current:target]:
            connection.execute(text)
        applied = time.time_ns() // 1000
        for number in range(current + 1, target + 1):
            connection.execute(
                "INSERT INTO schema_migrations VALUES (?, ?, ?)",
                [number, MARKET_CHECKSUMS[number - 1], applied],
            )
        connection.execute("UPDATE store_info SET schema_version=?", [target])
        connection.execute("COMMIT")
    except BaseException:
        rollback(connection)
        raise
    return validate_market(connection, installation_id)


def market_version(connection: duckdb.DuckDBPyConnection) -> int:
    """The schema version store_info names; admission has already validated it."""
    return int(connection.execute("SELECT schema_version FROM store_info").fetchall()[0][0])


def _domains(connection: duckdb.DuckDBPyConnection) -> tuple[str, ...]:
    """The domain tables this store actually holds."""
    version = market_version(connection)
    return tuple(name for name in DOMAINS if DOMAIN_VERSIONS[name] <= version)


def _require_version(connection: duckdb.DuckDBPyConnection, needed: int, what: str) -> None:
    if market_version(connection) < needed:
        raise ValueError(f"{what} needs core schema v{needed}; run aas db migrate --to {needed}")


def _cell(value: object, kind: str) -> object:  # noqa: C901, PLR0911, PLR0912 -- fixed typed scalar boundary
    if value is None:
        if not kind.endswith("?"):
            raise ValueError("required market field is null")
        return None
    base = kind.rstrip("?")
    if base == "VARCHAR":
        if not isinstance(value, str) or not value.strip() or "\x00" in value:
            raise ValueError("market text must be nonempty")
        return value
    if base == "BIGINT":
        if type(value) is not int or not -(2**63) <= value < 2**63:
            raise ValueError("market timestamp/count must be an exact int64")
        return value
    if base == "DATE":
        if isinstance(value, str):
            try:
                parsed = date.fromisoformat(value)
            except ValueError:
                raise ValueError("market date must be ISO YYYY-MM-DD") from None
            if parsed.isoformat() != value:
                raise ValueError("market date must be ISO YYYY-MM-DD")
            return parsed
        if type(value) is date:
            return value
        raise ValueError("market date requires ISO date, without timestamp guessing")
    if base == "DOUBLE":
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            raise ValueError("feature must be a finite numeric value")
        return float(value)
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise TypeError("exact decimal fields reject floating point inputs")
    try:
        decimal = Decimal(value)
        # Every step runs at 50 digits, so abs() and the bound never round a 38-digit value.
        with localcontext() as context:
            context.prec = 50
            quantized = decimal.quantize(Decimal("0.000000000001"))
            refused = (
                not decimal.is_finite() or decimal != quantized or abs(decimal) >= Decimal(10) ** 26
            )
        if refused:
            raise ValueError("decimal exceeds exact DECIMAL(38,12) representation")
    except InvalidOperation:
        raise ValueError("invalid exact decimal") from None
    return quantized


def _json_cell(value: object) -> str | int | float | None:
    if value is None or type(value) in {str, int, float}:
        return cast("str | int | float | None", value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError("unsupported row identity value")


def _digest(value: object) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def normalize_rows(
    domain: str, generation_id: str, rows: list[dict[str, object]]
) -> list[dict[str, object]]:
    if domain not in DOMAINS or not rows:
        raise ValueError("unknown market domain or empty generation")
    schema = COMMON + DOMAINS[domain]
    expected = {name for name, _ in schema} - {"generation_id", "record_id"}
    optional = {PRICE_FIELDS[0]} if domain == "prices" else set()
    normalized = []
    for input_row in rows:
        if set(input_row) - expected - optional - {"record_id", "generation_id"} or expected - set(
            input_row
        ):
            raise ValueError("market row has missing or unknown typed fields")
        row = {
            name: _cell(input_row.get(name), kind)
            for name, kind in schema
            if name not in {"generation_id", "record_id"}
        }
        if domain == "prices":
            row.update(_price_fields(input_row))
        record_id = record_identity(domain, [row[name] for name in NATURAL_KEYS[domain]])
        if (
            input_row.get("record_id", record_id) != record_id
            or input_row.get("generation_id", generation_id) != generation_id
        ):
            raise ValueError("market record identity does not match its natural key")
        row.update(generation_id=generation_id, record_id=record_id)
        _validate_row(domain, row)
        normalized.append(row)
    return normalized


def record_identity(domain: str, natural: Sequence[object]) -> str:
    """The aas-record-v1 record ID of one row's natural key values, in NATURAL_KEYS order."""
    names = NATURAL_KEYS[domain]
    if len(natural) != len(names):
        raise ValueError("natural key values do not match the domain's natural key")
    return _digest(
        [
            "aas-record-v1",
            domain,
            [[name, _json_cell(value)] for name, value in zip(names, natural, strict=True)],
        ]
    )


def _price_fields(input_row: Mapping[str, object]) -> dict[str, object]:
    """The fields entry a normalized price row carries: none for OHLCV, its v1 shape."""
    fields = input_row.get(PRICE_FIELDS[0], "ohlcv")
    if fields not in PRICE_FIELD_VALUES:
        raise ValueError("price fields must be ohlcv or close")
    return {} if fields == "ohlcv" else {PRICE_FIELDS[0]: fields}


def _validate_row(domain: str, row: dict[str, object]) -> None:
    source_hash = row["source_row_hash"]
    if (
        not isinstance(source_hash, str)
        or len(source_hash) != _SHA256_LENGTH
        or any(c not in "0123456789abcdef" for c in source_hash)
    ):
        raise ValueError("invalid source row hash")
    ingested = cast("int", row["ingested_at_us"])
    if ingested > time.time_ns() // 1000:
        raise ValueError("ingestion timestamp cannot be in the future")
    if any(
        row[field] is not None and cast("int", row[field]) > ingested
        for field in ("available_at_us", "revision_known_at_us")
    ):
        raise ValueError("ingestion cannot precede source knowledge")
    for field in ("available_at_us", "revision_known_at_us", "ingested_at_us"):
        if row[field] is not None and cast("int", row[field]) < 0:
            raise ValueError("market timestamps cannot be negative")
    state = row.get("value_state")
    if state is not None and state not in {
        "present",
        "missing",
        "not_collected",
        "unsupported",
        "invalid",
    }:
        raise ValueError("unknown market value state")
    if domain == "prices" and row["price_role"] not in {"canonical", "reference"}:
        raise ValueError("unknown market price role")
    value_field = "close" if domain == "prices" else "rate" if domain == "fx_rates" else "value"
    if value_field in row and (row[value_field] is not None) != (state == "present"):
        raise ValueError("market value and missing state disagree")
    if domain == "prices":
        _validate_price(row)


def _validate_price(row: dict[str, object]) -> None:
    for field in ("open", "high", "low", "close", "volume"):
        value = row[field]
        if value is not None and isinstance(value, Decimal) and value < 0:
            raise ValueError("market prices/volume cannot be negative")
    if row["basis"] != "unadjusted" and row["price_role"] != "reference":
        raise ValueError("adjusted provider prices must remain reference data")
    if row.get(PRICE_FIELDS[0]) == "close" and (
        row["price_role"] != "reference"
        or any(row[field] is not None for field in _CLOSE_ONLY_NULLS)
    ):
        raise ValueError("a close-only price is reference data with no open, high, low or volume")


def _rows(
    connection: duckdb.DuckDBPyConnection, domain: str, generations: list[str]
) -> list[dict[str, object]]:
    names = [name for name, _ in COMMON + DOMAINS[domain]]
    if domain == "prices" and market_version(connection) >= 2:  # noqa: PLR2004 -- fields arrive in v2
        names.append(PRICE_FIELDS[0])
    placeholders = ",".join("?" for _ in generations)
    selected = ", ".join(f'"{name}"' for name in names)
    sql = f'SELECT {selected} FROM "{domain}" WHERE generation_id IN ({placeholders})'  # noqa: S608 -- code-owned schema
    rows = [
        dict(zip(names, row, strict=True))
        for row in connection.execute(sql, generations).fetchall()
    ]
    for row in rows:
        # The stored default reads back as the v1 shape every OHLCV row was hashed in.
        if row.get(PRICE_FIELDS[0]) == "ohlcv":
            del row[PRICE_FIELDS[0]]
    return rows


def marker_for(connection: duckdb.DuckDBPyConnection, generation_id: str) -> dict[str, object]:
    result = connection.execute(
        "SELECT " + ",".join(_MARKER_COLUMNS) + " FROM market_generations WHERE generation_id=?",  # noqa: S608 -- code-owned columns
        [generation_id],
    ).fetchone()
    if result is None:
        raise ValueError("market generation does not exist")
    return dict(zip(_MARKER_COLUMNS, result, strict=True))


def generation_chain(
    connection: duckdb.DuckDBPyConnection, generation_id: str
) -> list[dict[str, object]]:
    """Read a pinned chain in one query, then follow its actual parent links.

    Dataset/sequence bounds exclude unrelated datasets and descendants of a historical
    pin. A parent outside those bounds is corrupt, not an ancestor to silently omit.
    Link/hash validation stays with the callers that already own it.
    """
    rows = connection.execute(
        "SELECT "  # noqa: S608 -- code-owned columns
        + ",".join("g." + name for name in _MARKER_COLUMNS)
        + " FROM market_generations g JOIN market_generations head "
        "ON g.dataset_id=head.dataset_id AND g.sequence<=head.sequence "
        "WHERE head.generation_id=?",
        [generation_id],
    ).fetchall()
    markers = {str(row[0]): dict(zip(_MARKER_COLUMNS, row, strict=True)) for row in rows}
    if generation_id not in markers:
        raise ValueError("market generation does not exist")
    chain = []
    seen = set()
    current: str | None = generation_id
    while current is not None:
        if current in seen:
            raise ValueError("market generation cycle")
        seen.add(current)
        if current not in markers:
            raise ValueError(
                "generation chain crosses dataset ownership or has an invalid sequence"
            )
        marker = markers[current]
        chain.append(marker)
        parent = marker["parent_id"]
        current = str(parent) if parent is not None else None
    chain.reverse()
    return chain


_ROWSET_KINDS = {
    "VARCHAR": "text",
    "BIGINT": "int",
    "DATE": "date",
    "DOUBLE": "float",
    "DECIMAL(38,12)": "decimal",
}


def delta_columns(domain: str, *, fields: bool) -> tuple[tuple[str, str], ...]:
    """The typed columns a delta of ``domain`` hashes, in hashed order.

    A prices delta that holds a close-only row hashes the fields column for every row,
    and the column then appears in the hashed schema too. A delta of OHLCV rows alone
    hashes exactly as it did in v1, which is what keeps every recorded hash verifying.
    """
    columns = COMMON + DOMAINS[domain]
    return (*columns, PRICE_FIELDS) if fields else columns


def rowset_schema(columns: tuple[tuple[str, str], ...]) -> tuple[tuple[str, str], ...]:
    """The aas-rowset-v1 field types of typed market columns."""
    return tuple(
        (name, "utc_us" if name.endswith("_us") else _ROWSET_KINDS[kind.rstrip("?")])
        for name, kind in columns
    )


def delta_digest(columns: tuple[tuple[str, str], ...], rowset_digest: str) -> str:
    """Wrap a delta's aas-rowset-v1 digest as the marker's delta hash."""
    return _digest([_SCHEMA, columns, rowset_digest])


def chain_digest(  # noqa: PLR0913 -- every marker field the chain link covers
    *,
    parent_chain_hash: object,
    dataset_id: object,
    version: object,
    generation_id: object,
    domain: str,
    delta_hash: str,
    parent_id: object,
    operation_id: object,
    request_hash: object,
    row_count: object,
) -> str:
    """The chain hash a marker records over its parent's chain hash and its own delta."""
    return _digest(
        [
            _SCHEMA,
            parent_chain_hash,
            dataset_id,
            version,
            generation_id,
            domain,
            delta_hash,
            parent_id,
            operation_id,
            request_hash,
            row_count,
        ]
    )


def _delta_hash(domain: str, rows: list[dict[str, object]]) -> str:
    from aegis_alpha.storage.rowset import rowset_hash  # noqa: PLC0415 -- shared typed codec

    fields = any(PRICE_FIELDS[0] in row for row in rows)
    columns = delta_columns(domain, fields=fields)
    if fields:
        rows = [{PRICE_FIELDS[0]: "ohlcv", **row} for row in rows]
    return delta_digest(columns, rowset_hash(rowset_schema(columns), rows))


def _validate_revisions(  # noqa: C901 -- explicit immutable chain validation
    prior: list[dict[str, object]], rows: list[dict[str, object]]
) -> None:
    heads = {}
    known = {}
    current_records = [row["record_id"] for row in rows]
    if len(set(current_records)) != len(current_records):
        raise ValueError("one delta can contain only one revision per natural record")
    for row in prior:
        known[(row["record_id"], row["revision_id"])] = row
        heads[row["record_id"]] = row["revision_id"]
    for row in sorted(
        rows,
        key=lambda r: (
            str(r["record_id"]),
            r["revision_known_at_us"] if r["revision_known_at_us"] is not None else 2**63,
            str(r["revision_id"]),
        ),
    ):
        key = (row["record_id"], row["revision_id"])
        if key in known:
            raise ValueError("duplicate market revision")
        parent = row["supersedes_revision_id"]
        if row["op"] == "ASSERT":
            if parent is not None or row["record_id"] in heads:
                raise ValueError("ambiguous repeated ASSERT for natural key")
        elif row["op"] in {"SUPERSEDE", "TOMBSTONE"}:
            if parent is None or heads.get(row["record_id"]) != parent:
                raise ValueError("revision must supersede the same record's current ancestor")
            predecessor = known[(row["record_id"], parent)]
            for field in ("available_at_us", "revision_known_at_us"):
                now, then = row[field], predecessor[field]
                if then is not None and now is not None and cast("int", now) < cast("int", then):
                    raise ValueError("revision knowledge cannot move backwards")
        else:
            raise ValueError("unsupported market revision operation")
        known[key] = row
        heads[row["record_id"]] = row["revision_id"]


def plan_generation(  # noqa: PLR0913 -- immutable publication identity
    connection: duckdb.DuckDBPyConnection,
    *,
    dataset_id: str,
    version: str,
    generation_id: str,
    operation_id: str,
    request_hash: str,
    parent_id: str | None,
    domain: str,
    rows: list[dict[str, object]],
) -> tuple[dict[str, object], list[dict[str, object]]]:
    normalized = normalize_rows(domain, generation_id, rows)
    _require_version(connection, DOMAIN_VERSIONS[domain], f"the {domain} domain")
    if any(PRICE_FIELDS[0] in row for row in normalized):
        _require_version(connection, 2, "a close-only price")
    delta = _delta_hash(domain, normalized)
    existing = connection.execute(
        "SELECT generation_id FROM market_generations WHERE generation_id=? OR operation_id=?",
        [generation_id, operation_id],
    ).fetchall()
    if existing:
        marker = verify_generation(connection, str(existing[0][0]))
        expected = {
            "dataset_id": dataset_id,
            "version": version,
            "generation_id": generation_id,
            "operation_id": operation_id,
            "request_hash": request_hash,
            "parent_id": parent_id,
            "domain": domain,
            "delta_hash": delta,
        }
        if any(marker[key] != value for key, value in expected.items()):
            raise ValueError("generation or operation ID conflicts with existing content")
        return marker, normalized
    latest = connection.execute(
        "SELECT generation_id FROM market_generations WHERE dataset_id=? "
        "ORDER BY sequence DESC LIMIT 1",
        [dataset_id],
    ).fetchone()
    if (latest[0] if latest else None) != parent_id:
        raise ValueError("market parent changed or awaits catalog recovery")
    if connection.execute(
        "SELECT 1 FROM market_generations WHERE dataset_id=? AND version=?", [dataset_id, version]
    ).fetchone():
        raise ValueError("dataset version already identifies another generation")
    chain = generation_chain(connection, parent_id) if parent_id else []
    if chain and (chain[-1]["dataset_id"] != dataset_id or chain[-1]["domain"] != domain):
        raise ValueError("generation parent belongs to another dataset/domain")
    prior = []
    for ancestor in chain:
        prior.extend(_rows(connection, domain, [str(ancestor["generation_id"])]))
    _validate_revisions(prior, normalized)
    sequence = len(chain) + 1
    chain_hash = chain_digest(
        parent_chain_hash=chain[-1]["chain_hash"] if chain else None,
        dataset_id=dataset_id,
        version=version,
        generation_id=generation_id,
        domain=domain,
        delta_hash=delta,
        parent_id=parent_id,
        operation_id=operation_id,
        request_hash=request_hash,
        row_count=len(normalized),
    )
    marker: dict[str, object] = dict(
        zip(
            _MARKER_COLUMNS,
            (
                generation_id,
                dataset_id,
                version,
                parent_id,
                sequence,
                domain,
                _SCHEMA,
                delta,
                chain_hash,
                len(normalized),
                operation_id,
                request_hash,
            ),
            strict=True,
        )
    )
    return marker, normalized


def publish_generation(  # noqa: PLR0913 -- exact publication pins
    connection: duckdb.DuckDBPyConnection,
    *,
    dataset_id: str,
    version: str,
    generation_id: str,
    operation_id: str,
    request_hash: str,
    parent_id: str | None,
    domain: str,
    rows: list[dict[str, object]],
) -> dict[str, object]:
    """Plan and commit one generation from Python rows in one transaction.

    The transaction (``market_integrity.run_publication``) first claims this store, the
    plan is made after the claim, and the inserted rows pass the shared integrity checks
    before COMMIT, so no other publication can commit between the parent check and this
    one's COMMIT. An error or one interrupt at any point rolls the transaction back.
    """
    from aegis_alpha.storage.market_integrity import (  # noqa: PLC0415 -- it imports this module
        check_inserted_generation,
        run_publication,
    )

    def publish() -> dict[str, object]:
        marker, normalized = plan_generation(
            connection,
            dataset_id=dataset_id,
            version=version,
            generation_id=generation_id,
            operation_id=operation_id,
            request_hash=request_hash,
            parent_id=parent_id,
            domain=domain,
            rows=rows,
        )
        if not connection.execute(
            "SELECT 1 FROM market_generations WHERE generation_id=?", [generation_id]
        ).fetchone():
            _insert_rows(connection, marker, domain, normalized)
            check_inserted_generation(connection, domain, generation_id, len(normalized))
        return marker

    return run_publication(connection, publish)


def _insert_rows(
    connection: duckdb.DuckDBPyConnection,
    marker: Mapping[str, object],
    domain: str,
    normalized: list[dict[str, object]],
) -> None:
    from aegis_alpha.storage.market_integrity import (  # noqa: PLC0415 -- it imports this module
        check_new_generation,
    )

    check_new_generation(connection, str(marker["generation_id"]))
    names = [name for name, _ in COMMON + DOMAINS[domain]]
    if any(PRICE_FIELDS[0] in row for row in normalized):
        names.append(PRICE_FIELDS[0])
        normalized = [{PRICE_FIELDS[0]: "ohlcv", **row} for row in normalized]
    connection.execute(
        "INSERT INTO market_generations VALUES ("  # noqa: S608 -- placeholder count only
        + ",".join("?" for _ in _MARKER_COLUMNS)
        + ")",
        list(marker.values()),
    )
    selected = ", ".join(f'"{name}"' for name in names)
    placeholders = ",".join("?" for _ in names)
    sql = f'INSERT INTO "{domain}" ({selected}) VALUES ({placeholders})'  # noqa: S608 -- schema allowlist
    connection.executemany(sql, [[row[name] for name in names] for row in normalized])


def verify_generation(
    connection: duckdb.DuckDBPyConnection, generation_id: str
) -> dict[str, object]:
    chain = generation_chain(connection, generation_id)
    _ = _verified_chain_rows(connection, chain)
    return chain[-1]


def _verified_chain_rows(
    connection: duckdb.DuckDBPyConnection, chain: list[dict[str, object]]
) -> list[dict[str, object]]:
    parent_hash = None
    prior: list[dict[str, object]] = []
    expected_dataset = chain[-1]["dataset_id"]
    expected_domain = chain[-1]["domain"]
    for ordinal, marker in enumerate(chain, 1):
        domain = str(marker["domain"])
        if marker["dataset_id"] != expected_dataset or marker["domain"] != expected_domain:
            raise ValueError("generation chain crosses dataset/domain ownership")
        if (
            domain not in DOMAINS
            or marker["record_schema"] != _SCHEMA
            or marker["sequence"] != ordinal
        ):
            raise ValueError("invalid generation schema/chain sequence")
        rows = _rows(connection, domain, [str(marker["generation_id"])])
        for other in _domains(connection):
            if (
                other != domain
                and connection.execute(
                    f'SELECT 1 FROM "{other}" WHERE generation_id=? LIMIT 1',  # noqa: S608 -- fixed domain allowlist
                    [marker["generation_id"]],
                ).fetchone()
            ):
                raise ValueError("generation contains rows in a foreign domain")
        delta = _delta_hash(domain, rows)
        chain_hash = chain_digest(
            parent_chain_hash=parent_hash,
            dataset_id=marker["dataset_id"],
            version=marker["version"],
            generation_id=marker["generation_id"],
            domain=domain,
            delta_hash=delta,
            parent_id=marker["parent_id"],
            operation_id=marker["operation_id"],
            request_hash=marker["request_hash"],
            row_count=marker["row_count"],
        )
        if (
            delta != marker["delta_hash"]
            or chain_hash != marker["chain_hash"]
            or len(rows) != marker["row_count"]
        ):
            raise ValueError("market generation logical hash/count mismatch")
        _validate_revisions(prior, rows)
        prior.extend(sorted(rows, key=lambda row: str(row["record_id"])))
        parent_hash = chain_hash
    return prior


def read_chain_rows(
    connection: duckdb.DuckDBPyConnection,
    generation_id: str,
    *,
    budget: ComputeBudget,
) -> tuple[Mapping[str, object], ...]:
    """Read every verified delta, oldest generation first, with immutable rows.

    Call under workspace admission, as for read_generation. The caller supplies
    its compute allocation; this function neither resolves host limits nor takes
    a second compute lease. Admission reserves DuckDB's share of that allocation
    and estimates Python rows, revision indexes, projection copies and hash buffers
    from actual counts and text lengths before fetching any delta. This is a
    conservative materialization estimate, not a process RSS or performance bound.
    An over-budget history raises ComputeResourceError, never a truncated success.
    DuckDB limits are lowered before queries and remain lowered on success/error;
    the caller still owns the connection. Tighter existing limits are never raised.

    Catalog visibility remains publication.read_dataset's responsibility. Each
    market delta is checked against its own marker, not the head's delta count.
    """
    import duckdb  # noqa: PLC0415 -- capacity errors at the budgeted query boundary

    try:
        limit_duckdb(connection, budget)
        chain = generation_chain(connection, generation_id)
        _admit_chain_memory(connection, chain, budget)
        return tuple(MappingProxyType(row) for row in _verified_chain_rows(connection, chain))
    except duckdb.OutOfMemoryException as error:
        raise ComputeResourceError(
            "DuckDB cannot execute chain read within admitted memory limits"
        ) from error


def limit_duckdb(connection: duckdb.DuckDBPyConnection, budget: ComputeBudget) -> None:
    """Lower DuckDB's threads and memory to the budget's share; never raise a tighter limit.

    The limits stay lowered on success and on error; the caller owns the connection.
    """
    _ = connection.execute(
        "SET threads = least(current_setting('threads'), ?)", [budget.duckdb_threads]
    )
    # Compare the same rounded-down display precision on both sides. Leave a
    # clearly tighter limit untouched; in the same display bucket conservatively
    # use its lower bound, since the exact existing bytes are not exposed.
    memory, budget_floor = cast(
        "tuple[int, int]",
        connection.execute(
            """SELECT parse_formatted_bytes(current_setting('memory_limit')),
                      parse_formatted_bytes(format_bytes(?))""",
            [budget.duckdb_memory_limit_bytes],
        ).fetchone(),
    )
    if memory >= budget_floor:
        _ = connection.execute(
            "SET memory_limit = ?", [f"{min(memory, budget.duckdb_memory_limit_bytes)}B"]
        )


def capacity_error(error: BaseException) -> bool:
    """Whether ``error`` is DuckDB running out of its memory limit, at COMMIT or before."""
    import duckdb  # noqa: PLC0415 -- the driver's error types

    return isinstance(error, duckdb.OutOfMemoryException) or (
        isinstance(error, duckdb.TransactionException)
        and _COMMIT_CAPACITY.match(str(error)) is not None
    )


@contextmanager
def budgeted(
    connection: duckdb.DuckDBPyConnection, budget: ComputeBudget | None, work: str
) -> Iterator[None]:
    """Lower DuckDB to ``budget`` and report its memory exhaustion in ``work`` as a budget error.

    Without a budget the connection keeps its configured limits and only the error is
    reported. A ``ComputeResourceError`` keeps the DuckDB error as its cause; every other
    error passes unchanged. Lowering the limit is inside the boundary: DuckDB refuses a
    limit below what the connection already holds with an ``OutOfMemoryException``.
    """
    try:
        if budget is not None:
            limit_duckdb(connection, budget)
        yield
    except Exception as error:
        if capacity_error(error):
            raise ComputeResourceError(
                f"DuckDB cannot complete {work} within admitted memory limits"
            ) from error
        raise


def rollback(connection: duckdb.DuckDBPyConnection) -> None:
    """Roll back the open transaction; a COMMIT that failed has already ended it.

    So the error a failed COMMIT raised is never replaced by ROLLBACK's refusal. A COMMIT
    that ran out of memory can invalidate the database: the connection then refuses every
    statement, holds no transaction, and the file keeps its last committed state.
    """
    import duckdb  # noqa: PLC0415 -- the driver's error types

    try:
        _ = connection.execute("ROLLBACK")
    except duckdb.TransactionException as error:
        if _NO_TRANSACTION not in str(error):
            raise
    except duckdb.FatalException as error:
        if _INVALIDATED not in str(error):
            raise


def _admit_chain_memory(
    connection: duckdb.DuckDBPyConnection,
    chain: list[dict[str, object]],
    budget: ComputeBudget,
) -> None:
    # Fixed row/cell allowances cover Python objects, maps, indexes and copies;
    # text has room for four-byte Unicode plus simultaneous rowset encodings.
    estimated_bytes = 64 * 1024
    # The codec's buffers do not outlive the delta they hash. _verified_chain_rows
    # digests one generation at a time and keeps only the digest, so the widest
    # generation sets this term instead of the chain summing it.
    workspace_bytes = 0
    for marker in chain:
        domain = str(marker["domain"])
        if domain not in DOMAINS:
            raise ValueError("invalid generation schema/chain sequence")
        schema = COMMON + DOMAINS[domain]
        text_lengths = " + ".join(
            f'coalesce(length("{name}"), 0)'
            for name, kind in schema
            if kind.rstrip("?") == "VARCHAR"
        )
        count, characters = cast(
            "tuple[int, int]",
            connection.execute(
                f'SELECT count(*), coalesce(sum({text_lengths}), 0) FROM "{domain}" '  # noqa: S608 -- code-owned schema
                "WHERE generation_id=?",
                [marker["generation_id"]],
            ).fetchone(),
        )
        if count != marker["row_count"]:
            raise ValueError("market generation logical hash/count mismatch")
        # At most one text value per VARCHAR cell, which is an upper bound because a
        # NULL holds none. Charged by value and by character rather than by character
        # alone; see market_schema.text_bytes for why a flat per-character rate is
        # wrong at both ends of the range this history actually contains. This read
        # also hashes what it fetches, so it carries the rowset codec's encoded copies
        # beside the decoded values rather than only the values.
        values = count * text_columns(schema)
        estimated_bytes += (
            1024 + count * (1024 + 256 * len(schema)) + text_bytes(values, characters)
        )
        workspace_bytes = max(workspace_bytes, rowset_encoding_bytes(values, characters))
    estimated_bytes += workspace_bytes
    available_bytes = budget.available_bytes
    if estimated_bytes > available_bytes:
        raise ComputeResourceError(
            f"full market chain memory estimate {estimated_bytes} exceeds "
            f"admitted materialization budget {available_bytes} bytes"
        )


def _validate_cutoffs(cutoff_us: int | None, ingestion_cutoff_us: int | None) -> None:
    for cutoff in (cutoff_us, ingestion_cutoff_us):
        if cutoff is not None and (type(cutoff) is not int or cutoff < 0):
            raise ValueError("cutoff must be UTC microseconds")


def project_heads(
    rows: Sequence[Mapping[str, object]],
    *,
    cutoff_us: int | None = None,
    ingestion_cutoff_us: int | None = None,
) -> list[dict[str, object]]:
    """Project a complete read_chain_rows history without mutating or limiting it.

    Input order is generation order, not knowledge-time order. With a strict
    cutoff, unknown knowledge is skipped; a known but unavailable superseding
    revision removes its prior head. Reference prices are excluded only in this
    strict mode. Without a cutoff this retains the legacy observed-head behavior.
    """
    _validate_cutoffs(cutoff_us, ingestion_cutoff_us)
    heads: dict[str, Mapping[str, object]] = {}
    for row in rows:
        record_id = str(row["record_id"])
        if (
            ingestion_cutoff_us is not None
            and cast("int", row["ingested_at_us"]) > ingestion_cutoff_us
        ):
            continue
        if cutoff_us is not None:
            known = row["revision_known_at_us"]
            available = row["available_at_us"]
            if known is None or cast("int", known) > cutoff_us:
                continue
            if available is None or cast("int", available) > cutoff_us:
                if row["op"] != "ASSERT":
                    _ = heads.pop(record_id, None)
                continue
            if row.get("price_role") == "reference":
                continue
        heads[record_id] = row
    return [dict(heads[key]) for key in sorted(heads) if heads[key]["op"] != "TOMBSTONE"]


def read_generation(
    connection: duckdb.DuckDBPyConnection,
    generation_id: str,
    *,
    cutoff_us: int | None = None,
    ingestion_cutoff_us: int | None = None,
    limit: int = 100,
) -> list[dict[str, object]]:
    if type(limit) is not int or not 1 <= limit <= _MAX_READ_ROWS:
        raise ValueError("limit must be between 1 and 100000")
    _validate_cutoffs(cutoff_us, ingestion_cutoff_us)
    # Preserve the legacy interface without requiring a new compute allocation.
    rows = _verified_chain_rows(connection, generation_chain(connection, generation_id))
    return project_heads(rows, cutoff_us=cutoff_us, ingestion_cutoff_us=ingestion_cutoff_us)[:limit]
