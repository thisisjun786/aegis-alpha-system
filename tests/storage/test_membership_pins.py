"""Independent whole-document vectors and real immutable membership boundaries."""

from __future__ import annotations

import hashlib
import json
import random
import re
import sqlite3
import subprocess
import sys
from collections.abc import Callable, Iterator, Mapping
from dataclasses import asdict, dataclass
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Never, cast, override

import pytest

from aegis_alpha.compute_resources import ComputeResourceError
from aegis_alpha.storage import membership_pins, state_schema
from aegis_alpha.storage.market_inputs import IdentityPin, UniversePin
from aegis_alpha.storage.membership_pins import (
    VerifiedMembership,
    read_membership_pins,
    register_identity_snapshot,
    register_universe_version,
)
from aegis_alpha.storage.raw import put_raw
from aegis_alpha.storage.state import atomic
from aegis_alpha.storage.verification import verify_workspace
from aegis_alpha.storage.workspace import initialize, open_workspace

if TYPE_CHECKING:
    from _typeshed import SupportsLenAndGetItem

    from aegis_alpha.storage.workspace import Workspace

I0 = (
    b'{"assertions":[],"hash_format":"aas-canonical-json-sha256-v1",'
    b'"instruments":[],"members":[],"schema":"aas-identity-snapshot-v1",'
    b'"snapshot_id":"ids-empty","sources":[]}'
)
U0 = (
    b'{"hash_format":"aas-canonical-json-sha256-v1","instruments":[],"members":[],'
    b'"schema":"aas-universe-version-v1","sources":[],"universe_id":"u-empty","version":"1"}'
)
I1 = (
    b'{"assertions":[{"assertion_id":"a","instrument_id":"ASSET_A","known_from_us":0,'
    b'"namespace":"ticker","provider":"synthetic","source_hash":'
    b'"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",'
    b'"source_snapshot_id":"s","supersedes_assertion_id":null,"token":"A",'
    b'"valid_from_us":0,"valid_to_us":25}],"hash_format":"aas-canonical-json-sha256-v1",'
    b'"instruments":[{"asset_type":"etf","instrument_id":"ASSET_A","issuer_id":null,"venue":"X"}],'
    b'"members":[{"assertion_id":"a","known_from_us":0,"known_to_us":35,"ordinal":0,'
    b'"valid_from_us":0,"valid_to_us":25}],"schema":"aas-identity-snapshot-v1",'
    b'"snapshot_id":"ids","sources":[{"files":[{"byte_hash":'
    b'"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",'
    b'"relative_path":"e3/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",'
    b'"size_bytes":0}],"provider":"synthetic","publication_at_us":null,"requested_at_us":1,'
    b'"retrieved_at_us":2,"snapshot_id":"s","status":"raw_verified"}]}'
)
U1 = (
    b'{"hash_format":"aas-canonical-json-sha256-v1",'
    b'"instruments":[{"asset_type":"etf","instrument_id":"ASSET_A","issuer_id":null,"venue":"X"}],'
    b'"members":[{"instrument_id":"ASSET_A","known_from_us":0,"known_to_us":35,'
    b'"source_snapshot_id":"s","valid_from_us":0,"valid_to_us":25}],'
    b'"schema":"aas-universe-version-v1","sources":[{"files":[{"byte_hash":'
    b'"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",'
    b'"relative_path":"e3/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",'
    b'"size_bytes":0}],"provider":"synthetic","publication_at_us":null,"requested_at_us":1,'
    b'"retrieved_at_us":2,"snapshot_id":"s","status":"raw_verified"}],'
    b'"universe_id":"u","version":"1"}'
)
VECTORS = (
    (I0, 167, "acad1dd33d462620eec24fb70ad1598d5d0920ed1f97ce71cd19837d4c0b9a29"),
    (U0, 162, "174da3304f5c64c49526800534a95cae51439e82738e1e79e427ca5ddbd6102b"),
    (I1, 953, "4ee2b31ef469210c4dd39609722ddf8c3bcb2bcbe1c91bbfc1faecc2d89e0cc6"),
    (U1, 676, "b431314edcb080dadf853b8313d8c102da8ad793b52ecaa1c8b9c7a4a5b10bde"),
)


def source_evidence(workspace: Workspace) -> None:
    relative, digest, size = put_raw(workspace.paths.raw, b"")
    with atomic(workspace.state):
        workspace.state.execute(
            "INSERT INTO source_snapshots VALUES ('s','synthetic',1,2,NULL,'raw_verified')"
        )
        workspace.state.execute(
            "INSERT INTO source_files VALUES ('s',?,?,?)", (relative, digest, size)
        )


def legal_insert(workspace: Workspace, kind: str) -> None:
    if kind == "identity":
        workspace.state.execute(
            "INSERT INTO identity_assertions VALUES "
            "('b','ASSET_A','synthetic','ticker','A',0,25,35,'a','s',?)",
            ("d" * 64,),
        )
        workspace.state.execute(
            "INSERT INTO identity_snapshot_members VALUES ('ids',1,'b',0,25,35,NULL)"
        )
    else:
        workspace.state.execute(
            "INSERT INTO universe_members VALUES ('u','1','ASSET_A',0,25,35,NULL,'s')"
        )


def candidate(workspace: Workspace, kind: str) -> IdentityPin | UniversePin:
    """Genuine registration using the retained price fixture's equity classification."""
    source_evidence(workspace)
    raw = (
        (I1 if kind == "identity" else U1)
        .replace(b'"venue":"X"', b'"venue":"SYNTHETIC"')
        .replace(b'"asset_type":"etf"', b'"asset_type":"equity"')
    )
    return register(workspace, raw)


def register(workspace: Workspace, raw: bytes) -> IdentityPin | UniversePin:
    digest = hashlib.sha256(raw).hexdigest()
    if b"aas-identity-snapshot-v1" in raw:
        return register_identity_snapshot(
            workspace.state, raw, expected_file_sha256=digest, created_at_us=7
        )
    return register_universe_version(workspace.state, raw, expected_file_sha256=digest)


def evidence(workspace: Workspace, pin: IdentityPin | UniversePin) -> VerifiedMembership:
    result = read_membership_pins(
        workspace.state,
        pin if isinstance(pin, IdentityPin) else None,
        pin if isinstance(pin, UniversePin) else None,
        max_materialization_bytes=64 * 1024 * 1024,
    )
    found = result.identity if isinstance(pin, IdentityPin) else result.universe
    assert found is not None
    return found


@pytest.fixture
def workspace(tmp_path: Path) -> Iterator[Workspace]:
    initialize(tmp_path / "home")
    with open_workspace(tmp_path / "home", writable=True, strategy_write=True) as current:
        source_evidence(current)
        yield current


def state_image(workspace: Workspace) -> tuple[str, ...]:
    return tuple(workspace.state.iterdump())


@pytest.mark.parametrize(("raw", "length", "digest"), VECTORS)
def test_literal_vectors(raw: bytes, length: int, digest: str) -> None:
    assert len(raw) == length
    assert hashlib.sha256(raw).hexdigest() == digest
    assert (
        json.dumps(
            json.loads(raw), ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode()
        == raw
    )


@pytest.mark.parametrize(("raw", "length", "digest"), VECTORS)
def test_registered_literal_roundtrip(
    workspace: Workspace, raw: bytes, length: int, digest: str
) -> None:
    pin = register(workspace, raw)
    before = state_image(workspace)
    assert register(workspace, json.dumps(json.loads(raw), indent=2).encode()) == pin
    if isinstance(pin, IdentityPin):
        assert (
            register_identity_snapshot(
                workspace.state, raw, expected_file_sha256=digest, created_at_us=99
            )
            == pin
        )
        assert (
            workspace.state.execute("SELECT created_at_us FROM identity_snapshots").fetchone()[0]
            == 7  # noqa: PLR2004 -- explicit original registration timestamp
        )
    actual = evidence(workspace, pin)
    assert actual.pin.content_hash == digest
    assert actual.canonical_bytes == raw
    assert len(actual.canonical_bytes) == length
    assert state_image(workspace) == before
    if actual.members:
        assert dict(actual.members[0]) == {
            "instrument_id": "ASSET_A",
            "valid_from_us": 0,
            "valid_to_us": 25,
            "known_from_us": 0,
            "known_to_us": 35,
        }
        with pytest.raises(TypeError):
            cast("dict[str, object]", actual.members[0])["known_to_us"] = 99
    else:
        assert actual.members == ()
    assert verify_workspace(workspace)["verified"] is True


@pytest.mark.parametrize("raw", [I1, U1])
def test_wrong_requested_and_stored_hashes_reject(workspace: Workspace, raw: bytes) -> None:
    pin = register(workspace, raw)
    wrong = (
        IdentityPin(pin.snapshot_id, "0" * 64)
        if isinstance(pin, IdentityPin)
        else UniversePin(pin.universe_id, pin.version, "0" * 64)
    )
    before = state_image(workspace)
    with pytest.raises(ValueError, match="pin mismatch"):
        evidence(workspace, wrong)
    assert state_image(workspace) == before
    if isinstance(pin, IdentityPin):
        workspace.state.execute("DROP TRIGGER immutable_identity_snapshots_update")
        workspace.state.execute("UPDATE identity_snapshots SET content_hash=?", ("b" * 64,))
    else:
        workspace.state.execute("DROP TRIGGER immutable_universe_versions_update")
        workspace.state.execute("UPDATE universe_versions SET content_hash=?", ("b" * 64,))
    before = state_image(workspace)
    with pytest.raises(ValueError, match="pin mismatch"):
        evidence(workspace, pin)
    with pytest.raises(ValueError, match="content mismatch"):
        verify_workspace(workspace)
    assert state_image(workspace) == before


def test_exact_lowercase_universe_latest_is_rejected(workspace: Workspace) -> None:
    before = state_image(workspace)
    raw = U0.replace(b'"version":"1"', b'"version":"latest"')
    with pytest.raises(ValueError, match="universe version"):
        register(workspace, raw)
    with pytest.raises(ValueError, match="universe version"):
        UniversePin("u-empty", "latest", "a" * 64)
    assert state_image(workspace) == before


@pytest.mark.parametrize("created", [True, -1, 2**63, 1.5])
def test_creation_metadata_is_validated_before_sql(workspace: Workspace, created: object) -> None:
    before = state_image(workspace)
    with pytest.raises(ValueError, match="integer"):
        register_identity_snapshot(
            workspace.state,
            I0,
            expected_file_sha256=VECTORS[0][2],
            created_at_us=cast("int", created),
        )
    assert state_image(workspace) == before


def test_unpinned_read_performs_no_lookup(workspace: Workspace) -> None:
    statements = []
    workspace.state.set_trace_callback(statements.append)
    try:
        result = read_membership_pins(workspace.state, None, None, max_materialization_bytes=1)
    finally:
        workspace.state.set_trace_callback(None)
    assert result.identity is None
    assert result.universe is None
    assert statements == []


def test_writer_logical_admission_precedes_writes(workspace: Workspace) -> None:
    raw = I1.replace(b'"token":"A"', b'"token":"' + b"x" * 600000 + b'"')
    before = state_image(workspace)
    with pytest.raises(ComputeResourceError):
        register(workspace, raw)
    assert state_image(workspace) == before


def test_raw_hash_and_provider_meanings_are_not_invented(workspace: Workspace) -> None:
    raw = I1.replace(
        b'"namespace":"ticker","provider":"synthetic"', b'"namespace":"ticker","provider":"other"'
    )
    pin = register(workspace, raw)
    assert evidence(workspace, pin).canonical_bytes == raw
    assert verify_workspace(workspace)["verified"] is True


def test_external_predecessor_and_existing_issuer_are_reused(workspace: Workspace) -> None:
    register(workspace, I1)
    with atomic(workspace.state):
        workspace.state.execute("INSERT INTO issuers VALUES ('issuer','display only')")
    body = json.loads(I1)
    body["snapshot_id"] = "new"
    body["instruments"][0].update(instrument_id="OTHER", issuer_id="issuer")
    body["assertions"][0].update(
        assertion_id="b", instrument_id="OTHER", supersedes_assertion_id="a"
    )
    body["members"][0]["assertion_id"] = "b"
    raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
    pin = register(workspace, raw)
    assert evidence(workspace, pin).canonical_bytes == raw
    assert evidence(workspace, IdentityPin("ids", VECTORS[2][2])).canonical_bytes == I1


def test_reconstruction_validates_overlap_even_with_matching_hash(workspace: Workspace) -> None:
    pin = register(workspace, multi_document())
    workspace.state.execute("DROP TRIGGER immutable_identity_snapshot_members_update")
    workspace.state.execute(
        "UPDATE identity_snapshot_members SET known_from_us=34 WHERE assertion_id='z'"
    )
    workspace.state.execute("DROP TRIGGER immutable_identity_snapshots_update")
    digest = hashlib.sha256(multi_document(overlap=True)).hexdigest()
    workspace.state.execute("UPDATE identity_snapshots SET content_hash=?", (digest,))
    before = state_image(workspace)
    with pytest.raises(ValueError, match="overlap"):
        evidence(workspace, IdentityPin("ids", digest))
    with pytest.raises(ValueError, match="overlap"):
        verify_workspace(workspace)
    assert state_image(workspace) == before
    assert pin.content_hash != digest


def test_oversized_header_integrity_enumeration_is_bounded(workspace: Workspace) -> None:
    workspace.state.execute(
        "INSERT INTO identity_snapshots VALUES (?, ?, 0)", ("x" * (1024 * 1024 + 1), "a" * 64)
    )
    before = state_image(workspace)
    with pytest.raises(ValueError, match="document byte limit"):
        verify_workspace(workspace)
    assert state_image(workspace) == before


@pytest.mark.parametrize(
    ("kind", "label"),
    [
        ("identity", "latest"),
        ("identity", "LATEST"),
        ("universe", "Latest"),
        ("universe", "LATEST"),
    ],
)
def test_exact_case_sensitive_labels(workspace: Workspace, kind: str, label: str) -> None:
    raw = (
        I0.replace(b"ids-empty", label.encode())
        if kind == "identity"
        else U0.replace(b'"version":"1"', b'"version":"' + label.encode() + b'"')
    )
    pin = register(workspace, raw)
    assert evidence(workspace, pin).canonical_bytes == raw
    assert pin.content_hash == hashlib.sha256(raw).hexdigest()
    other = (
        IdentityPin(label.swapcase(), pin.content_hash)
        if kind == "identity"
        else UniversePin("u-empty", "Latest" if label == "LATEST" else "LATEST", pin.content_hash)
    )
    with pytest.raises(ValueError, match="pin mismatch"):
        evidence(workspace, other)


@pytest.mark.parametrize(
    "raw",
    [
        I1 + b" ",
        I1.replace(b'"schema":', b'"schema":"bad","schema":'),
        I1.replace(b'"known_from_us":0', b'"known_from_us":true'),
        I1.replace(b'"known_from_us":0', b'"known_from_us":0.0'),
        I1.replace(b'"known_from_us":0', b'"known_from_us":9223372036854775808'),
        I1.replace(b'"known_from_us":0', b'"known_from_us":-1'),
        I1.replace(b'"valid_to_us":25', b'"valid_to_us":0'),
        I1.replace(b'"known_to_us":35', b'"known_to_us":0'),
        I1.replace(b'"ordinal":0', b'"ordinal":1'),
        I1.replace(b'"ordinal":0', b'"ordinal":-1'),
        I1.replace(b'"ordinal":0', b'"ordinal":null'),
        I1.replace(b'"ordinal":0', b'"ordinal":false'),
        I1.replace(b'"token":"A"', b'"token":null'),
        I1.replace(b'"token":"A"', b'"token":"\\ud800"'),
        I1.replace(b'"token":"A"', b'"token":"A\\u0000B"'),
        I1.replace(b'"token":"A"', b'"token":" A"'),
        I1.replace(b'"token":"A"', b'"token":"A","unused":1'),
        I1.replace(b'"supersedes_assertion_id":null', b'"supersedes_assertion_id":"a"'),
        I1.replace(b'"supersedes_assertion_id":null', b'"supersedes_assertion_id":"absent"'),
        I1.replace(b'"issuer_id":null', b'"issuer_id":"absent"'),
        I1.replace(b'"source_snapshot_id":"s"', b'"source_snapshot_id":"absent"'),
        I1.replace(b'"status":"raw_verified"', b'"status":"eligible"'),
        I1.replace(b'"relative_path":"e3/', b'"relative_path":"../'),
        I1.replace(b'"relative_path":"e3/', b'"relative_path":"/e3/'),
        I1.replace(b'"size_bytes":0', b'"size_bytes":false'),
        I1.replace(b'"retrieved_at_us":2', b'"retrieved_at_us":0'),
        I1.replace(b'"publication_at_us":null', b'"publication_at_us":-1'),
        I1.replace(b"aas-canonical-json-sha256-v1", b"aas-rowset-v1"),
        I1.replace(b"aas-identity-snapshot-v1", b"aas-identity-snapshot-v2"),
        U1.replace(b'"version":"1"', b'"version":"latest"'),
        b"\xef\xbb\xbf" + I1,
        I1.decode().encode("utf-16"),
        b"[" * 2000 + b"0" + b"]" * 2000,
        I1.replace(b'"known_to_us":35', b'"known_to_us":NaN'),
        I1 + b" " * (1024 * 1024),
    ],
)
def test_invalid_transport_or_document_is_atomic(workspace: Workspace, raw: bytes) -> None:
    before = state_image(workspace)
    with pytest.raises(
        ValueError,
        match=r"membership|document|integer|non-finite|duplicate|predecessor|universe|printable",
    ):
        register_identity_snapshot(
            workspace.state,
            raw,
            expected_file_sha256=hashlib.sha256(I1 if raw == I1 + b" " else raw).hexdigest(),
            created_at_us=0,
        )
    assert state_image(workspace) == before


@pytest.mark.parametrize("array", ["instruments", "assertions", "members", "sources", "files"])
def test_duplicate_declarations_rejected(workspace: Workspace, array: str) -> None:
    body = json.loads(I1)
    rows = body["sources"][0]["files"] if array == "files" else body[array]
    rows.append(rows[0].copy())
    before = state_image(workspace)
    with pytest.raises(ValueError, match="duplicate"):
        register(workspace, json.dumps(body).encode())
    assert state_image(workspace) == before


@pytest.mark.parametrize("array", ["instruments", "assertions", "members", "sources", "files"])
def test_partial_inventory_rejected(workspace: Workspace, array: str) -> None:
    body = json.loads(I1)
    if array == "files":
        body["sources"][0]["files"] = []
    else:
        body[array] = []
    before = state_image(workspace)
    with pytest.raises(ValueError, match=r"references|inventory"):
        register(workspace, json.dumps(body).encode())
    assert state_image(workspace) == before


def multi_document(*, overlap: bool = False) -> bytes:
    body = json.loads(I1)
    # Canonical assertion a depends on z: insertion must not follow array order.
    body["assertions"][0]["supersedes_assertion_id"] = "z"
    body["assertions"].append(
        {**body["assertions"][0], "assertion_id": "z", "supersedes_assertion_id": None}
    )
    body["members"].append(
        {
            **body["members"][0],
            "assertion_id": "z",
            "ordinal": 1,
            "known_from_us": 34 if overlap else 35,
            "known_to_us": None,
        }
    )
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()


def test_permutations_dependency_order_and_boundary_adjacency(workspace: Workspace) -> None:
    raw = multi_document()
    body = json.loads(raw)
    for key in ("assertions", "members", "instruments", "sources"):
        body[key].reverse()
    pin = register(workspace, json.dumps(body, indent=2).encode())
    assert evidence(workspace, pin).canonical_bytes == raw
    assert pin.content_hash == hashlib.sha256(raw).hexdigest()
    before = state_image(workspace)
    assert register(workspace, raw) == pin
    assert state_image(workspace) == before


def test_projected_intervals_are_not_inferred_from_raw(workspace: Workspace) -> None:
    raw = I1.replace(
        b'"known_to_us":35,"ordinal":0,"valid_from_us":0,"valid_to_us":25',
        b'"known_to_us":40,"ordinal":0,"valid_from_us":-10,"valid_to_us":50',
    )
    pin = register(workspace, raw)
    assert evidence(workspace, pin).canonical_bytes == raw


def test_overlap_and_cycle_are_rejected_without_writes(workspace: Workspace) -> None:
    before = state_image(workspace)
    with pytest.raises(ValueError, match="overlap"):
        register(workspace, multi_document(overlap=True))
    body = json.loads(multi_document())
    body["assertions"][1]["supersedes_assertion_id"] = "a"
    with pytest.raises(ValueError, match="cycle"):
        register(workspace, json.dumps(body).encode())
    assert state_image(workspace) == before


def test_universe_episodes_keep_any_active_semantics(workspace: Workspace) -> None:
    body = json.loads(U1)
    body["members"].append({**body["members"][0], "known_from_us": 10, "known_to_us": None})
    raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
    pin = register(workspace, raw)
    assert evidence(workspace, pin).canonical_bytes == raw
    body["members"].append(body["members"][0].copy())
    with pytest.raises(ValueError, match="duplicate"):
        register(workspace, json.dumps(body).encode())


@pytest.mark.parametrize("nested", [False, True])
def test_failure_after_insert_rolls_back_every_declaration(
    workspace: Workspace, monkeypatch: pytest.MonkeyPatch, *, nested: bool
) -> None:
    if nested:
        workspace.state.execute("BEGIN")
        workspace.state.execute("INSERT INTO issuers VALUES ('prior','caller work')")
    before = state_image(workspace)
    original = membership_pins.read_membership_pins

    def fail_after_verification(
        connection: sqlite3.Connection,
        identity_pin: IdentityPin | None,
        universe_pin: UniversePin | None,
        *,
        max_materialization_bytes: int,
    ) -> Never:
        result = original(
            connection,
            identity_pin,
            universe_pin,
            max_materialization_bytes=max_materialization_bytes,
        )
        assert result.identity is not None
        assert result.identity.canonical_bytes == I1
        raise ValueError("forced final verification failure")

    monkeypatch.setattr(membership_pins, "read_membership_pins", fail_after_verification)
    with pytest.raises(ValueError, match="forced"):
        register(workspace, I1)
    assert state_image(workspace) == before
    assert workspace.state.in_transaction is nested
    if nested:
        workspace.state.rollback()
        assert (
            workspace.state.execute(
                "SELECT count(*) FROM issuers WHERE issuer_id='prior'"
            ).fetchone()[0]
            == 0
        )


def test_successful_nested_registration_does_not_commit_caller(workspace: Workspace) -> None:
    before = state_image(workspace)
    workspace.state.execute("BEGIN")
    register(workspace, I1)
    assert workspace.state.in_transaction
    workspace.state.rollback()
    assert state_image(workspace) == before


@pytest.mark.parametrize(
    ("old", "new"),
    [
        (b'"venue":"X"', b'"venue":"Y"'),
        (b'"token":"A"', b'"token":"B"'),
        (b'"known_to_us":35', b'"known_to_us":36'),
    ],
)
def test_conflicts_never_overwrite_shared_or_header_content(
    workspace: Workspace, old: bytes, new: bytes
) -> None:
    pin = register(workspace, I1)
    before = state_image(workspace)
    with pytest.raises(ValueError, match="mismatch"):
        register(workspace, I1.replace(old, new))
    if old != b'"known_to_us":35':
        with pytest.raises(ValueError, match="declaration mismatch"):
            register(
                workspace,
                I1.replace(old, new).replace(b'"snapshot_id":"ids"', b'"snapshot_id":"new"'),
            )
    assert state_image(workspace) == before
    assert evidence(workspace, pin).canonical_bytes == I1


def test_new_snapshot_and_version_leave_old_content_intact(workspace: Workspace) -> None:
    for raw in (I1, U1):
        old = register(workspace, raw)
        changed = (
            raw.replace(b'"known_to_us":35', b'"known_to_us":36')
            .replace(b'"snapshot_id":"ids"', b'"snapshot_id":"new"')
            .replace(b'"version":"1"', b'"version":"2"')
        )
        new = register(workspace, changed)
        assert new != old
        assert evidence(workspace, old).canonical_bytes == raw
        assert evidence(workspace, new).canonical_bytes == changed


@pytest.mark.parametrize("kind", ["identity", "universe"])
@pytest.mark.parametrize("empty", [False, True])
def test_legal_insert_invalidates_even_empty_membership(
    workspace: Workspace, kind: str, *, empty: bool
) -> None:
    raw = I1 if kind == "identity" else U1
    if empty:
        body = json.loads(raw)
        for field in ("members", "instruments", "sources", "assertions"):
            if field in body:
                body[field] = []
        raw = json.dumps(body).encode()
    pin = register(workspace, raw)
    detached = evidence(workspace, pin)
    if empty:
        workspace.state.execute("INSERT INTO instruments VALUES ('ASSET_A',NULL,'etf','X')")
        if kind == "identity":
            workspace.state.execute(
                "INSERT INTO identity_assertions VALUES "
                "('a','ASSET_A','synthetic','ticker','A',0,25,0,NULL,'s',?)",
                ("a" * 64,),
            )
            workspace.state.execute(
                "INSERT INTO identity_snapshot_members VALUES ('ids',0,'a',0,25,0,35)"
            )
        else:
            workspace.state.execute(
                "INSERT INTO universe_members VALUES ('u','1','ASSET_A',0,25,0,35,'s')"
            )
    else:
        legal_insert(workspace, kind)
    before = state_image(workspace)
    with pytest.raises(ValueError, match=r"membership.*mismatch"):
        evidence(workspace, pin)
    with pytest.raises(ValueError, match=r"membership.*mismatch"):
        verify_workspace(workspace)
    assert state_image(workspace) == before
    assert detached.pin == pin
    assert len(detached.members) == (0 if empty else 1)


CORRUPTIONS = (
    ("identity_assertions", "UPDATE identity_assertions SET instrument_id='OTHER'"),
    ("identity_assertions", "UPDATE identity_assertions SET provider='changed'"),
    ("identity_assertions", "UPDATE identity_assertions SET token='changed'"),
    (
        "identity_assertions",
        (
            "UPDATE identity_assertions SET source_hash='"
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'"
        ),
    ),
    ("identity_snapshot_members", "UPDATE identity_snapshot_members SET valid_to_us=26"),
    ("identity_snapshot_members", "UPDATE identity_snapshot_members SET known_to_us=36"),
    ("instruments", "UPDATE instruments SET venue='changed' WHERE instrument_id='ASSET_A'"),
    ("source_snapshots", "UPDATE source_snapshots SET publication_at_us=1 WHERE snapshot_id='s'"),
    ("source_files", "UPDATE source_files SET size_bytes=1 WHERE snapshot_id='s'"),
)


@pytest.mark.parametrize(("table", "sql"), CORRUPTIONS)
def test_changed_logical_evidence_rejects_shared_read_and_integrity(
    workspace: Workspace, table: str, sql: str
) -> None:
    pin = register(workspace, I1)
    workspace.state.execute("INSERT INTO instruments VALUES ('OTHER',NULL,'etf','X')")
    workspace.state.execute(f"DROP TRIGGER immutable_{table}_update")
    workspace.state.execute(sql)
    before = state_image(workspace)
    with pytest.raises(ValueError, match=r"membership.*mismatch"):
        evidence(workspace, pin)
    with pytest.raises(ValueError, match=r"membership.*mismatch"):
        verify_workspace(workspace)
    assert state_image(workspace) == before


@pytest.mark.parametrize("target", ["identity_assertions", "instruments", "source_snapshots"])
def test_dangling_joins_do_not_disappear(workspace: Workspace, target: str) -> None:
    pin = register(workspace, I1)
    workspace.state.execute("PRAGMA foreign_keys=OFF")
    workspace.state.execute(f"DROP TRIGGER immutable_{target}_delete")
    workspace.state.execute(f"DELETE FROM {target}")  # noqa: S608 -- fixed parameterized test table inventory
    before = state_image(workspace)
    with pytest.raises(ValueError, match="unknown reference"):
        evidence(workspace, pin)
    with pytest.raises(ValueError, match="foreign key"):
        verify_workspace(workspace)
    assert state_image(workspace) == before


def test_added_source_inventory_is_not_hidden(workspace: Workspace) -> None:
    pin = register(workspace, I1)
    relative, digest, size = put_raw(workspace.paths.raw, b"new retained evidence")
    workspace.state.execute("INSERT INTO source_files VALUES ('s',?,?,?)", (relative, digest, size))
    before = state_image(workspace)
    with pytest.raises(ValueError, match=r"membership.*mismatch"):
        evidence(workspace, pin)
    with pytest.raises(ValueError, match=r"membership.*mismatch"):
        verify_workspace(workspace)
    assert state_image(workspace) == before


def test_unrelated_registry_additions_leave_pin_readable(workspace: Workspace) -> None:
    pin = register(workspace, I1)
    workspace.state.execute("INSERT INTO instruments VALUES ('OTHER',NULL,'proxy','Y')")
    workspace.state.execute(
        "INSERT INTO source_snapshots VALUES ('other','other',0,0,NULL,'quarantined')"
    )
    workspace.state.execute(
        "INSERT INTO identity_assertions VALUES "
        "('other','OTHER','other','ticker','A',0,NULL,0,NULL,'other',?)",
        ("b" * 64,),
    )
    assert evidence(workspace, pin).canonical_bytes == I1
    assert verify_workspace(workspace)["verified"] is True


def test_unverified_old_header_is_preserved_without_adoption(workspace: Workspace) -> None:
    workspace.state.execute("INSERT INTO identity_snapshots VALUES ('ids-empty',?,0)", ("b" * 64,))
    before = state_image(workspace)
    with pytest.raises(ValueError, match=r"membership.*mismatch"):
        evidence(workspace, IdentityPin("ids-empty", "b" * 64))
    with pytest.raises(ValueError, match=r"membership.*mismatch"):
        register(workspace, I0)
    with pytest.raises(ValueError, match=r"membership.*mismatch"):
        verify_workspace(workspace)
    assert state_image(workspace) == before


class SelectBoundary(sqlite3.Connection):
    """Observe the actual workspace connection only during membership admission."""

    observing: bool = False
    scalars: int = 0
    materialized: int = 0

    @override
    def execute(
        self,
        sql: str,
        parameters: SupportsLenAndGetItem[object] | Mapping[str, object] = (),
        /,
    ) -> sqlite3.Cursor:
        cursor = super().execute(sql, parameters)
        if not self.observing:
            return cursor
        names = [item[0] for item in cursor.description or ()]
        if any(
            name in {"instrument_id", "assertion_id", "provider", "relative_path", "ordinal"}
            for name in names
        ):
            self.materialized += 1
            raise AssertionError("materialized before aggregate admission")
        self.scalars += 1
        return cursor


@pytest.fixture
def boundary_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Workspace]:
    monkeypatch.setattr(sqlite3, "connect", partial(sqlite3.connect, factory=SelectBoundary))
    initialize(tmp_path / "home")
    with open_workspace(tmp_path / "home", writable=True, strategy_write=True) as current:
        source_evidence(current)
        yield current


@pytest.mark.parametrize("fault", ["combined", "token", "path", "nul"])
def test_prefetch_admission_counts_both_pins_and_provenance(
    boundary_workspace: Workspace, fault: str
) -> None:
    workspace = boundary_workspace
    identity = register(workspace, I1)
    universe = register(workspace, U1)
    assert isinstance(identity, IdentityPin)
    assert isinstance(universe, UniversePin)

    # Count the literal input's byte inventory without a product admission helper.
    def charge(raw: bytes) -> int:
        body = json.loads(raw)
        rows = body["members"] + body.get("assertions", []) + body["instruments"] + body["sources"]
        rows += [file for source in body["sources"] for file in source["files"]]
        count = sum(
            len(value.encode()) for row in rows for value in row.values() if isinstance(value, str)
        )
        count += sum(
            len(body[key].encode())
            for key in ("snapshot_id", "universe_id", "version")
            if key in body
        )
        return 65536 + 16384 * len(rows) + 128 * count

    allowance = charge(I1) + charge(U1) - 1
    if fault in ("token", "nul"):
        workspace.state.execute("DROP TRIGGER immutable_identity_assertions_update")
        workspace.state.execute(
            "UPDATE identity_assertions SET token=?",
            ("A" + ("\x00" if fault == "nul" else "") + "x" * 600000,),
        )
    elif fault == "path":
        workspace.state.execute("DROP TRIGGER immutable_source_files_update")
        workspace.state.execute("UPDATE source_files SET relative_path=?", ("x" * 600000,))
    boundary = workspace.state
    assert isinstance(boundary, SelectBoundary)
    before = state_image(workspace)
    boundary.observing = True
    try:
        with pytest.raises(ComputeResourceError):
            read_membership_pins(
                boundary,
                identity,
                universe,
                max_materialization_bytes=allowance,
            )
    finally:
        boundary.observing = False
    assert boundary.scalars > 0
    assert boundary.materialized == 0
    assert state_image(workspace) == before
    if fault == "combined":
        assert (
            read_membership_pins(
                workspace.state, identity, universe, max_materialization_bytes=allowance + 1
            ).identity
            is not None
        )


def test_read_only_fresh_process_after_document_removal(
    workspace: Workspace, tmp_path: Path
) -> None:
    # Close workspace locks before launching; use an independent owned home.
    home = tmp_path / "fresh"
    initialize(home)
    path = tmp_path / "document.json"
    pins = []
    with open_workspace(home, writable=True) as writer:
        source_evidence(writer)
        for raw, _, _ in VECTORS:
            path.write_bytes(raw)
            pins.append(register(writer, path.read_bytes()))
        before = state_image(writer)
    path.unlink()
    code = """
import json, sqlite3, sys
from pathlib import Path
from aegis_alpha.storage.workspace import open_workspace
from aegis_alpha.storage.membership_pins import IdentityPin, UniversePin, read_membership_pins
with open_workspace(Path(sys.argv[1])) as w:
    assert w.state.execute('PRAGMA query_only').fetchone()[0] == 1
    before = tuple(w.state.iterdump())
    operations = []
    def authorize(action, arg1, arg2, db, trigger):
        operations.append(action)
        allowed = (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION)
        return sqlite3.SQLITE_OK if action in allowed else sqlite3.SQLITE_DENY
    w.state.set_authorizer(authorize)
    output = []
    for value in json.loads(sys.argv[2]):
        identity = IdentityPin(**value) if 'snapshot_id' in value else None
        universe = UniversePin(**value) if 'universe_id' in value else None
        result = read_membership_pins(w.state, identity, universe,
                                     max_materialization_bytes=64*1024*1024)
        found = result.identity if identity is not None else result.universe
        output.append(found.canonical_bytes.hex())
    assert operations
    w.state.set_authorizer(None)
    assert tuple(w.state.iterdump()) == before
    print(json.dumps(output))
"""
    result = subprocess.run(  # noqa: S603 -- fixed offline child, bounded and reaped
        [sys.executable, "-c", code, str(home), json.dumps([asdict(pin) for pin in pins])],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    assert [bytes.fromhex(value) for value in json.loads(result.stdout)] == [
        raw for raw, _, _ in VECTORS
    ]
    with open_workspace(home) as reader:
        assert state_image(reader) == before
    assert verify_workspace(workspace)["verified"] is True


# The part-overlap query as first shipped, with an inlined CTE. It is the oracle that the
# materialized product query must agree with; only its evaluation strategy was slow.
LEGACY_PART_OVERLAP_SQL = (
    "WITH m AS (SELECT s.snapshot_id AS part,a.provider,a.namespace,"
    "CASE WHEN a.namespace=? THEN a.instrument_id ELSE a.token END AS token,"
    "s.valid_from_us AS vf,s.valid_to_us AS vt,s.known_from_us AS kf,"
    "s.known_to_us AS kt FROM identity_snapshot_members s "
    "JOIN identity_assertions a ON a.assertion_id=s.assertion_id "
    "WHERE s.snapshot_id IN (SELECT value FROM json_each(?))) "
    "SELECT EXISTS(SELECT 1 FROM m x JOIN m y ON x.provider=y.provider "
    "AND x.namespace=y.namespace AND x.token=y.token AND x.part<y.part "
    "WHERE (x.vt IS NULL OR y.vf<x.vt) AND (y.vt IS NULL OR x.vf<y.vt) "
    "AND (x.kt IS NULL OR y.kf<x.kt) AND (y.kt IS NULL OR x.kf<y.kt))"
)
ISSUER = membership_pins.ISSUER_LINK_NAMESPACE
OPEN_END_SHARE = 0.3
MIN_EACH_VERDICT = 50

# One member: (provider, namespace, token, instrument_id, valid_from, valid_to, known_from,
# known_to). A manifest is a list of parts, each a list of members.
type Member = tuple[str, str, str, str, int, int | None, int, int | None]


def overlap_store() -> sqlite3.Connection:
    """The real state schema, minus the per-part guard so a part may hold its own overlap."""
    connection = sqlite3.connect(":memory:")
    connection.executescript(state_schema.DDL)
    connection.execute("DROP TRIGGER identity_projection_no_overlap")
    return connection


def overlap_verdicts(manifest: list[list[Member]]) -> tuple[int, int]:
    """Return (legacy, product) EXISTS verdicts; the product query runs SELECT-only."""
    connection = overlap_store()
    names = [membership_pins.part_name("m", index) for index in range(len(manifest))]
    for name, part in zip(names, manifest, strict=True):
        for ordinal, (provider, namespace, token, instrument, vf, vt, kf, kt) in enumerate(part):
            assertion = f"{name}/{ordinal}"
            connection.execute(
                "INSERT INTO identity_assertions VALUES (?,?,?,?,?,?,?,?,NULL,'s',?)",
                (assertion, instrument, provider, namespace, token, vf, vt, kf, "a" * 64),
            )
            connection.execute(
                "INSERT INTO identity_snapshot_members VALUES (?,?,?,?,?,?,?)",
                (name, ordinal, assertion, vf, vt, kf, kt),
            )
    parameters = (ISSUER, json.dumps(names))
    legacy = connection.execute(LEGACY_PART_OVERLAP_SQL, parameters).fetchone()[0]
    allowed = (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION)
    connection.set_authorizer(
        lambda action, *_: sqlite3.SQLITE_OK if action in allowed else sqlite3.SQLITE_DENY
    )
    product = connection.execute(membership_pins.PART_OVERLAP_SQL, parameters).fetchone()[0]
    connection.close()
    return legacy, product


def test_part_overlap_query_materializes_the_member_join_once() -> None:
    """The plan shape every supported SQLite must give, whatever its default for CTEs.

    Some SQLite releases materialize a twice-used CTE by default and others inline it; the
    hint fixes the materialized plan on all of them. Which side of the self-join probes
    the automatic index is the planner's choice.
    """
    connection = overlap_store()
    plan = [
        row[3]
        for row in connection.execute(
            f"EXPLAIN QUERY PLAN {membership_pins.PART_OVERLAP_SQL}", (ISSUER, "[]")
        )
    ]
    assert "MATERIALIZE m" in plan, plan
    # The member join runs once inside the materialization, not once per self-join side.
    assert sum(step.startswith("SEARCH s ") for step in plan) == 1, plan
    assert sum(step.startswith("SEARCH a ") for step in plan) == 1, plan
    # The self-join probes the materialized rows by key instead of rescanning them.
    assert any(re.match(r"SEARCH [xy] USING AUTOMATIC ", step) for step in plan), plan


def _member(
    token: str,
    valid: tuple[int, int | None] = (0, None),
    known: tuple[int, int | None] = (0, None),
    **key: str,
) -> Member:
    """A member keyed by provider "p", namespace "ticker" and instrument "I1" unless given."""
    return (
        key.get("provider", "p"),
        key.get("namespace", "ticker"),
        token,
        key.get("instrument", "I1"),
        *valid,
        *known,
    )


@pytest.mark.parametrize(
    ("manifest", "expected"),
    [
        ([[_member("A")], [_member("A")]], 1),
        ([[_member("A", (0, 5))], [_member("A", (4, 9))]], 1),
        ([[_member("A", (0, 5))], [_member("A", (5, 9))]], 0),
        ([[_member("A", known=(0, 3))], [_member("A", known=(3, None))]], 0),
        ([[_member("A", known=(0, 3))], [_member("A", known=(2, None))]], 1),
        ([[_member("A"), _member("A", instrument="I2")], [_member("B")]], 0),
        ([[_member("A")], [_member("B")], [_member("A", (3, 4))]], 1),
        ([[_member("A")], [_member("A", namespace="isin")]], 0),
        ([[_member("A")], [_member("A", provider="q")]], 0),
        ([[_member("L1", namespace=ISSUER)], [_member("L2", namespace=ISSUER)]], 1),
        ([[_member("L", namespace=ISSUER)], [_member("L", namespace=ISSUER, instrument="I2")]], 0),
        ([[_member("A")]], 0),
    ],
    ids=[
        "open-ended",
        "valid-overlap",
        "valid-adjacent",
        "known-adjacent",
        "known-overlap",
        "within-part-only",
        "non-neighbour-parts",
        "other-namespace",
        "other-provider",
        "issuer-link-same-instrument",
        "issuer-link-same-token-other-instrument",
        "single-part",
    ],
)
def test_part_overlap_matches_legacy_on_named_cases(
    manifest: list[list[Member]], expected: int
) -> None:
    assert overlap_verdicts(manifest) == (expected, expected)


def test_part_overlap_matches_legacy_on_random_manifests() -> None:
    generator = random.Random(20261003)  # noqa: S311 -- reproducible synthetic cases
    seen = {0: 0, 1: 0}

    def bound(low: int) -> int | None:
        return None if generator.random() < OPEN_END_SHARE else generator.randint(low + 1, low + 4)

    for _ in range(400):
        manifest = []
        for _ in range(generator.randint(2, 4)):
            part = []
            for _ in range(generator.randint(1, 4)):
                vf, kf = generator.randint(0, 6), generator.randint(0, 6)
                part.append(
                    _member(
                        generator.choice("AB"),
                        (vf, bound(vf)),
                        (kf, bound(kf)),
                        provider=generator.choice("pq"),
                        namespace=generator.choice(("ticker", "isin", ISSUER)),
                        instrument=generator.choice(("I1", "I2")),
                    )
                )
            manifest.append(part)
        legacy, product = overlap_verdicts(manifest)
        assert product == legacy, manifest
        seen[legacy] += 1
    # Both verdicts occur often enough for the agreement to mean something.
    assert min(seen.values()) >= MIN_EACH_VERDICT, seen


PART_BYTES = 4096
MANIFEST_MEMBERS = 24
ALLOWANCE = 64 * 1024 * 1024
STATEMENTS_PER_DOCUMENT = 10
FORGED_IDENTITY_PART_MEMBERS = 3


@dataclass(frozen=True)
class Manifests:
    identity: dict[str, object]
    universe: dict[str, object]
    identity_pin: IdentityPin
    universe_pin: UniversePin


def _source_row(workspace: Workspace, snapshot_id: str) -> dict[str, object]:
    header = workspace.state.execute(
        "SELECT snapshot_id,provider,requested_at_us,retrieved_at_us,publication_at_us,status "
        "FROM source_snapshots WHERE snapshot_id=?",
        (snapshot_id,),
    ).fetchone()
    files = workspace.state.execute(
        "SELECT relative_path,byte_hash,size_bytes FROM source_files WHERE snapshot_id=?",
        (snapshot_id,),
    )
    return {**dict(header), "files": [dict(row) for row in files]}


def _instrument(index: int) -> dict[str, object]:
    return {
        "instrument_id": f"ASSET_{index:02d}",
        "issuer_id": None,
        "asset_type": "etf",
        "venue": "X",
    }


def _identity_whole(workspace: Workspace) -> dict[str, object]:
    assertions, members = [], []
    for index in range(MANIFEST_MEMBERS):
        shared = index < 2  # noqa: PLR2004 -- the first two members share a ticker
        valid = (10 * index, 10 * index + 10) if shared else (0, None)
        assertions.append(
            {
                "assertion_id": f"a{index:02d}",
                "instrument_id": f"ASSET_{index:02d}",
                "provider": "synthetic",
                "namespace": "ticker",
                "token": "SHARED" if shared else f"T{index:02d}",
                "valid_from_us": valid[0],
                "valid_to_us": valid[1],
                "known_from_us": 0,
                "supersedes_assertion_id": None,
                "source_snapshot_id": "s",
                "source_hash": "a" * 64,
            }
        )
        members.append(
            {
                "ordinal": index,
                "assertion_id": f"a{index:02d}",
                "valid_from_us": valid[0],
                "valid_to_us": valid[1],
                "known_from_us": 0,
                "known_to_us": None,
            }
        )
    return {
        "schema": "aas-identity-snapshot-v1",
        "hash_format": "aas-canonical-json-sha256-v1",
        "snapshot_id": "m",
        "instruments": [_instrument(index) for index in range(MANIFEST_MEMBERS)],
        "assertions": assertions,
        "members": members,
        "sources": [_source_row(workspace, "s")],
    }


def _universe_whole(workspace: Workspace) -> dict[str, object]:
    return {
        "schema": "aas-universe-version-v1",
        "hash_format": "aas-canonical-json-sha256-v1",
        "universe_id": "u",
        "version": "m",
        "instruments": [_instrument(index) for index in range(MANIFEST_MEMBERS)],
        "members": [
            {
                "instrument_id": f"ASSET_{index:02d}",
                "valid_from_us": 0,
                "valid_to_us": 5,
                "known_from_us": 0,
                "known_to_us": None,
                "source_snapshot_id": "st"[index % 2],
            }
            for index in range(MANIFEST_MEMBERS)
        ],
        "sources": [_source_row(workspace, "s"), _source_row(workspace, "t")],
    }


@pytest.fixture
def manifests(workspace: Workspace, monkeypatch: pytest.MonkeyPatch) -> Manifests:
    monkeypatch.setattr(membership_pins, "_MAX_BYTES", PART_BYTES)
    relative, digest, size = put_raw(workspace.paths.raw, b"t")
    with atomic(workspace.state):
        workspace.state.execute(
            "INSERT INTO source_snapshots VALUES ('t','synthetic',1,2,NULL,'raw_verified')"
        )
        workspace.state.execute(
            "INSERT INTO source_files VALUES ('t',?,?,?)", (relative, digest, size)
        )
    identity, universe = _identity_whole(workspace), _universe_whole(workspace)
    identity_pin = membership_pins.register_identity_manifest(
        workspace.state, identity, created_at_us=1
    )
    universe_pin = membership_pins.register_universe_manifest(workspace.state, universe)
    for pin in (identity_pin, universe_pin):
        assert len(membership_pins.membership_parts(workspace.state, pin)) >= 2  # noqa: PLR2004 -- several parts
    return Manifests(identity, universe, identity_pin, universe_pin)


def verify_headers(workspace: Workspace) -> None:
    state = workspace.state
    for row in state.execute("SELECT snapshot_id,content_hash FROM identity_snapshots").fetchall():
        membership_pins.verify_membership_pin(
            state, IdentityPin(*row), max_materialization_bytes=ALLOWANCE
        )
    for row in state.execute(
        "SELECT universe_id,version,content_hash FROM universe_versions"
    ).fetchall():
        membership_pins.verify_membership_pin(
            state, UniversePin(*row), max_materialization_bytes=ALLOWANCE
        )


def _parts(workspace: Workspace, pin: IdentityPin | UniversePin) -> list[str]:
    return [
        part.snapshot_id if isinstance(part, IdentityPin) else part.version
        for part in membership_pins.membership_parts(workspace.state, pin)
    ]


def _mutable(workspace: Workspace, *tables: str) -> None:
    workspace.state.execute("PRAGMA foreign_keys=OFF")
    for table in tables:
        for action in ("update", "delete"):
            workspace.state.execute(f"DROP TRIGGER IF EXISTS immutable_{table}_{action}")


def _forge(
    workspace: Workspace, whole: dict[str, object], groups: list[list[int]]
) -> IdentityPin | UniversePin:
    identity = "snapshot_id" in whole
    key = "snapshot_id" if identity else "version"
    members = cast("list[dict[str, object]]", whole["members"])
    assertions = {
        row["assertion_id"]: row
        for row in cast("list[dict[str, object]]", whole.get("assertions", []))
    }
    pins: list[IdentityPin | UniversePin] = []
    for index, group in enumerate(groups):
        chosen = [members[position] for position in group]
        references = [assertions[row["assertion_id"]] for row in chosen] if identity else chosen
        instruments = {row["instrument_id"] for row in references}
        sources = {row["source_snapshot_id"] for row in references}
        body: dict[str, object] = {
            **whole,
            key: membership_pins.part_name("f", index),
            "members": chosen,
            "instruments": [
                row
                for row in cast("list[dict[str, object]]", whole["instruments"])
                if row["instrument_id"] in instruments
            ],
            "sources": [
                row
                for row in cast("list[dict[str, object]]", whole["sources"])
                if row["snapshot_id"] in sources
            ],
        }
        if identity:
            body["members"] = [{**row, "ordinal": ordinal} for ordinal, row in enumerate(chosen)]
            body["assertions"] = references
        canonical = membership_pins._canonical(body, identity=identity)  # noqa: SLF001 -- hand-made store
        raw = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(raw.encode()).hexdigest()
        pin = (
            IdentityPin(cast("str", body[key]), digest)
            if identity
            else UniversePin("u", cast("str", body[key]), digest)
        )
        membership_pins._registered(workspace.state, canonical, raw.encode(), pin, 1)  # noqa: SLF001 -- hand-made store
        pins.append(pin)
    unhashed = IdentityPin("f", "0" * 64) if identity else UniversePin("u", "f", "0" * 64)
    digest = hashlib.sha256(membership_pins._manifest_bytes(unhashed, pins)).hexdigest()  # noqa: SLF001 -- hand-made store
    with atomic(workspace.state):
        if identity:
            workspace.state.execute("INSERT INTO identity_snapshots VALUES ('f',?,1)", (digest,))
            return IdentityPin("f", digest)
        workspace.state.execute("INSERT INTO universe_versions VALUES ('u','f',?)", (digest,))
        return UniversePin("u", "f", digest)


def _header_hash(kind: str) -> Callable[[Workspace, Manifests], IdentityPin | UniversePin]:
    def mutate(workspace: Workspace, built: Manifests) -> IdentityPin | UniversePin:
        pin = built.identity_pin if kind == "identity" else built.universe_pin
        part = _parts(workspace, pin)[1]
        table = "identity_snapshots" if kind == "identity" else "universe_versions"
        column = "snapshot_id" if kind == "identity" else "version"
        _mutable(workspace, table)
        workspace.state.execute(
            f"UPDATE {table} SET content_hash=? WHERE {column}=?",  # noqa: S608 -- fixed test tables
            ("0" * 64, part),
        )
        return pin

    return mutate


def _member_value(kind: str) -> Callable[[Workspace, Manifests], IdentityPin | UniversePin]:
    def mutate(workspace: Workspace, built: Manifests) -> IdentityPin | UniversePin:
        pin = built.identity_pin if kind == "identity" else built.universe_pin
        part = _parts(workspace, pin)[1]
        table = "identity_snapshot_members" if kind == "identity" else "universe_members"
        column = "snapshot_id" if kind == "identity" else "version"
        _mutable(workspace, table)
        workspace.state.execute(
            f"UPDATE {table} SET known_to_us=99 WHERE {column}=?",  # noqa: S608 -- fixed test tables
            (part,),
        )
        return pin

    return mutate


def _missing(kind: str, table: str) -> Callable[[Workspace, Manifests], IdentityPin | UniversePin]:
    def mutate(workspace: Workspace, built: Manifests) -> IdentityPin | UniversePin:
        pin = built.identity_pin if kind == "identity" else built.universe_pin
        part = _parts(workspace, pin)[1]
        if kind == "identity":
            instrument = workspace.state.execute(
                "SELECT max(a.instrument_id) FROM identity_snapshot_members m "
                "JOIN identity_assertions a USING (assertion_id) WHERE m.snapshot_id=?",
                (part,),
            ).fetchone()[0]
        else:
            instrument = workspace.state.execute(
                "SELECT max(instrument_id) FROM universe_members WHERE version=?", (part,)
            ).fetchone()[0]
        _mutable(workspace, table)
        if table == "instruments":
            workspace.state.execute("DELETE FROM instruments WHERE instrument_id=?", (instrument,))
        else:
            workspace.state.execute("DELETE FROM source_snapshots")
        return pin

    return mutate


def _overlap_in_part(workspace: Workspace, built: Manifests) -> IdentityPin | UniversePin:
    _mutable(workspace, "identity_snapshot_members")
    workspace.state.execute(
        "UPDATE identity_snapshot_members SET valid_to_us=15 WHERE assertion_id='a00'"
    )
    return built.identity_pin


def _gap(kind: str) -> Callable[[Workspace, Manifests], IdentityPin | UniversePin]:
    def mutate(workspace: Workspace, built: Manifests) -> IdentityPin | UniversePin:
        pin = built.identity_pin if kind == "identity" else built.universe_pin
        missing = membership_pins.part_name("m", len(_parts(workspace, pin)) + 1)
        if kind == "identity":
            workspace.state.execute(
                "INSERT INTO identity_snapshots VALUES (?,?,1)", (missing, "0" * 64)
            )
        else:
            workspace.state.execute(
                "INSERT INTO universe_versions VALUES ('u',?,?)", (missing, "0" * 64)
            )
        return pin

    return mutate


def _forged(kind: str, order: str) -> Callable[[Workspace, Manifests], IdentityPin | UniversePin]:
    def mutate(workspace: Workspace, built: Manifests) -> IdentityPin | UniversePin:
        whole = built.identity if kind == "identity" else built.universe
        members = cast("list[dict[str, object]]", whole["members"])
        if kind == "universe":
            positions = [i for i, row in enumerate(members) if row["source_snapshot_id"] == "s"]
        else:
            positions = list(range(2 * FORGED_IDENTITY_PART_MEMBERS))
        half = len(positions) // 2
        groups = {
            "inverted": [positions[half:], positions[:half]],
            "interleaved": [positions[0::2], positions[1::2]],
            "touching": [positions[: half + 1], positions[half:]],
        }[order]
        return _forge(workspace, whole, groups)

    return mutate


def _repeated(workspace: Workspace, built: Manifests) -> IdentityPin | UniversePin:
    members = cast("list[dict[str, object]]", built.universe["members"])
    again = {**members[0], "source_snapshot_id": "t"}
    whole = {**built.universe, "members": [*members, again]}
    return _forge(workspace, whole, [[0], [len(members)]])


MULTI_PART_CORRUPTIONS = (
    ("identity-part-header-hash", _header_hash("identity"), "content mismatch", "content mismatch"),
    ("universe-part-header-hash", _header_hash("universe"), "content mismatch", "content mismatch"),
    ("identity-member-value", _member_value("identity"), "content mismatch", "content mismatch"),
    ("universe-member-value", _member_value("universe"), "content mismatch", "content mismatch"),
    (
        "identity-missing-instrument",
        _missing("identity", "instruments"),
        "unknown reference",
        "unknown reference",
    ),
    (
        "universe-missing-instrument",
        _missing("universe", "instruments"),
        "unknown reference",
        "unknown reference",
    ),
    (
        "identity-missing-source",
        _missing("identity", "source_snapshots"),
        "unknown reference",
        "unknown reference",
    ),
    (
        "universe-missing-source",
        _missing("universe", "source_snapshots"),
        "unknown reference",
        "unknown reference",
    ),
    ("identity-overlap-in-part", _overlap_in_part, "interval overlap", "interval overlap"),
    (
        "identity-parts-inverted",
        _forged("identity", "inverted"),
        "canonical order",
        "canonical order",
    ),
    (
        "universe-parts-inverted",
        _forged("universe", "inverted"),
        "canonical order",
        "canonical order",
    ),
    (
        "identity-parts-interleaved",
        _forged("identity", "interleaved"),
        "canonical order",
        "canonical order",
    ),
    (
        "universe-parts-interleaved",
        _forged("universe", "interleaved"),
        "canonical order",
        "canonical order",
    ),
    (
        "identity-parts-touching",
        _forged("identity", "touching"),
        "canonical order",
        "canonical order",
    ),
    (
        "universe-parts-touching",
        _forged("universe", "touching"),
        "canonical order",
        "canonical order",
    ),
    (
        "universe-member-in-two-parts",
        _repeated,
        "repeat a universe member",
        "repeat a universe member",
    ),
    ("identity-part-gap", _gap("identity"), "not contiguous", "not contiguous"),
    ("universe-part-gap", _gap("universe"), "not contiguous", "not contiguous"),
)


@pytest.mark.parametrize(
    ("mutate", "read_error", "verify_error"),
    [case[1:] for case in MULTI_PART_CORRUPTIONS],
    ids=[case[0] for case in MULTI_PART_CORRUPTIONS],
)
def test_multi_part_corruption_is_refused(
    workspace: Workspace,
    manifests: Manifests,
    mutate: Callable[[Workspace, Manifests], IdentityPin | UniversePin],
    read_error: str,
    verify_error: str,
) -> None:
    verify_headers(workspace)
    pin = mutate(workspace, manifests)
    before = state_image(workspace)
    with pytest.raises(ValueError, match=read_error):
        evidence(workspace, pin)
    with pytest.raises(ValueError, match=verify_error):
        verify_headers(workspace)
    assert state_image(workspace) == before


def _empty_v1_hash(kind: str, name: str) -> str:
    body: dict[str, object] = {
        "hash_format": "aas-canonical-json-sha256-v1",
        "instruments": [],
        "members": [],
        "sources": [],
    }
    if kind == "identity":
        body |= {"schema": "aas-identity-snapshot-v1", "snapshot_id": name, "assertions": []}
    else:
        body |= {"schema": "aas-universe-version-v1", "universe_id": "u", "version": name}
    raw = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


@pytest.mark.parametrize("kind", ["identity", "universe"])
def test_names_outside_the_part_pattern_are_not_parts(
    workspace: Workspace, manifests: Manifests, kind: str
) -> None:
    pin = manifests.identity_pin if kind == "identity" else manifests.universe_pin
    parts = _parts(workspace, pin)
    members = evidence(workspace, pin).members
    for name in ("m#0001", "m#000001", "m#0000a", "m#00001x", "m#-0001", "m #00001", "n#00000"):
        if kind == "identity":
            workspace.state.execute(
                "INSERT INTO identity_snapshots VALUES (?,?,1)", (name, _empty_v1_hash(kind, name))
            )
        else:
            workspace.state.execute(
                "INSERT INTO universe_versions VALUES ('u',?,?)", (name, _empty_v1_hash(kind, name))
            )
    assert _parts(workspace, pin) == parts
    assert evidence(workspace, pin).members == members
    verify_headers(workspace)


@pytest.mark.parametrize("kind", ["identity", "universe"])
def test_part_suffix_after_a_nul_is_still_refused(
    workspace: Workspace, manifests: Manifests, kind: str
) -> None:
    """SQLite's length() stops at a NUL, so this name passes the length check as a part."""
    pin = manifests.identity_pin if kind == "identity" else manifests.universe_pin
    name = "m#xxxxx\x00#00000"
    if kind == "identity":
        workspace.state.execute("INSERT INTO identity_snapshots VALUES (?,?,1)", (name, "a" * 64))
    else:
        workspace.state.execute("INSERT INTO universe_versions VALUES ('u',?,?)", (name, "a" * 64))
    with pytest.raises(ValueError, match="not contiguous"):
        membership_pins.membership_parts(workspace.state, pin)
    with pytest.raises(ValueError, match="not contiguous"):
        evidence(workspace, pin)


@pytest.mark.parametrize("allowance", [0, -1, 1, 65536, "large"])
def test_v1_verification_keeps_the_caller_allowance(
    workspace: Workspace, allowance: object
) -> None:
    pin = register(workspace, I1)
    with pytest.raises(ComputeResourceError):
        membership_pins.verify_membership_pin(
            workspace.state,
            pin,
            max_materialization_bytes=allowance,  # ty: ignore[invalid-argument-type]
        )


def test_inventory_rows_are_checked_in_key_order(workspace: Workspace) -> None:
    """With several bad inventory rows, the first by relative path is the one reported."""
    sources = ["s1", "s2", "s3", "s4"]
    for source in sources:
        workspace.state.execute(
            "INSERT INTO source_snapshots VALUES (?,'synthetic',1,2,NULL,'raw_verified')",
            (source,),
        )
    body = {
        "schema": "aas-universe-version-v1",
        "hash_format": "aas-canonical-json-sha256-v1",
        "universe_id": "inventory",
        "version": "1",
        "instruments": [_instrument(index) for index in range(len(sources))],
        "members": [
            {
                "instrument_id": f"ASSET_{index:02d}",
                "valid_from_us": 0,
                "valid_to_us": None,
                "known_from_us": 0,
                "known_to_us": None,
                "source_snapshot_id": source,
            }
            for index, source in enumerate(sources)
        ],
        "sources": [
            {
                "snapshot_id": source,
                "provider": "synthetic",
                "requested_at_us": 1,
                "retrieved_at_us": 2,
                "publication_at_us": None,
                "status": "raw_verified",
                "files": [],
            }
            for source in sources
        ],
    }
    pin = register(workspace, json.dumps(body).encode())
    for source in sources:
        workspace.state.execute("INSERT INTO source_files VALUES (?,'z',?,0)", (source, "X" * 64))
        workspace.state.execute("INSERT INTO source_files VALUES (?,' ',?,0)", (source, "a" * 64))
    workspace.state.execute("ANALYZE")
    with pytest.raises(ValueError, match="exact nonempty printable text"):
        evidence(workspace, pin)
    with pytest.raises(ValueError, match="exact nonempty printable text"):
        membership_pins.verify_membership_pin(
            workspace.state, pin, max_materialization_bytes=ALLOWANCE
        )


@pytest.mark.parametrize("kind", ["identity", "universe"])
def test_part_lookup_reads_headers_by_primary_key(
    workspace: Workspace, manifests: Manifests, kind: str
) -> None:
    pin = manifests.identity_pin if kind == "identity" else manifests.universe_pin
    statements: list[str] = []
    workspace.state.set_trace_callback(statements.append)
    try:
        assert len(membership_pins.membership_parts(workspace.state, pin)) >= 2  # noqa: PLR2004 -- several parts
    finally:
        workspace.state.set_trace_callback(None)
    table = "identity_snapshots" if kind == "identity" else "universe_versions"
    plans = [
        [row[3] for row in workspace.state.execute("EXPLAIN QUERY PLAN " + sql)]
        for sql in statements
        if table in sql
    ]
    assert len(plans) >= 2, statements  # noqa: PLR2004 -- the header and the part range
    for plan in plans:
        assert all(not step.startswith("SCAN") for step in plan), plan
        assert any(
            step.startswith(f"SEARCH {table} USING") and f"sqlite_autoindex_{table}_1" in step
            for step in plan
        ), plan
    name = "snapshot_id" if kind == "identity" else "version"
    assert any(f"{name}>? AND {name}<?" in step for plan in plans for step in plan), plans


def test_document_statements_do_not_grow_with_its_rows(workspace: Workspace) -> None:
    relative, digest, size = put_raw(workspace.paths.raw, b"t")
    workspace.state.execute(
        "INSERT INTO source_snapshots VALUES ('t','synthetic',1,2,NULL,'raw_verified')"
    )
    workspace.state.execute("INSERT INTO source_files VALUES ('t',?,?,?)", (relative, digest, size))
    universe = _universe_whole(workspace)
    small = {
        **universe,
        "version": "small",
        "members": cast("list[object]", universe["members"])[:1],
    }
    small["instruments"] = cast("list[object]", universe["instruments"])[:1]
    small["sources"] = cast("list[object]", universe["sources"])[:1]
    large = {**universe, "version": "large"}
    identity = _identity_whole(workspace)
    one = {
        **identity,
        "snapshot_id": "one",
        "members": cast("list[object]", identity["members"])[:1],
        "assertions": cast("list[object]", identity["assertions"])[:1],
        "instruments": cast("list[object]", identity["instruments"])[:1],
    }
    pins = []
    for body in (small, large, one, {**identity, "snapshot_id": "all"}):
        raw = json.dumps(body).encode()
        pins.append(register(workspace, raw))
    counts = []
    for pin in pins:
        statements: list[str] = []
        workspace.state.set_trace_callback(statements.append)
        try:
            membership_pins.verify_membership_pin(
                workspace.state, pin, max_materialization_bytes=ALLOWANCE
            )
        finally:
            workspace.state.set_trace_callback(None)
        counts.append(len(statements))
    assert counts[0] == counts[1], counts
    assert counts[2] == counts[3], counts
    assert max(counts) <= STATEMENTS_PER_DOCUMENT, counts


def _pairwise_overlap(members: list[dict[str, Any]], assertions: list[dict[str, Any]]) -> bool:
    by_id = {row["assertion_id"]: row for row in assertions}
    groups: dict[tuple[object, ...], list[dict[str, Any]]] = {}
    for row in members:
        assertion = by_id[row["assertion_id"]]
        last = "instrument_id" if assertion["namespace"] == ISSUER else "token"
        prior = groups.setdefault(
            tuple(assertion[field] for field in ("provider", "namespace", last)), []
        )
        for other in prior:
            if all(
                (other[f"{axis}_to_us"] is None or row[f"{axis}_from_us"] < other[f"{axis}_to_us"])
                and (
                    row[f"{axis}_to_us"] is None or other[f"{axis}_from_us"] < row[f"{axis}_to_us"]
                )
                for axis in ("valid", "known")
            ):
                return True
        prior.append(row)
    return False


def test_identity_interval_sweep_matches_pairwise_check() -> None:
    generator = random.Random(20261214)  # noqa: S311 -- reproducible synthetic cases
    seen = {False: 0, True: 0}

    def bound(low: int) -> int | None:
        return None if generator.random() < OPEN_END_SHARE else generator.randint(low + 1, low + 6)

    for _ in range(2000):
        members, assertions = [], []
        for index in range(generator.randint(1, 8)):
            vf, kf = generator.randint(0, 9), generator.randint(0, 9)
            members.append(
                {
                    "assertion_id": f"a{index}",
                    "valid_from_us": vf,
                    "valid_to_us": bound(vf),
                    "known_from_us": kf,
                    "known_to_us": bound(kf),
                }
            )
            assertions.append(
                {
                    "assertion_id": f"a{index}",
                    "provider": generator.choice("pq"),
                    "namespace": generator.choice(("ticker", ISSUER)),
                    "token": generator.choice("AB"),
                    "instrument_id": generator.choice(("I1", "I2")),
                }
            )
        expected = _pairwise_overlap(members, assertions)
        sweep = partial(membership_pins._identity_intervals, members, assertions)  # noqa: SLF001 -- oracle comparison
        if expected:
            with pytest.raises(ValueError, match="identity snapshot interval overlap"):
                sweep()
        else:
            sweep()
        seen[expected] += 1
    assert min(seen.values()) >= MIN_EACH_VERDICT, seen
