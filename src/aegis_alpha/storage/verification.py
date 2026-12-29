"""Verify logical references as well as each database's own integrity."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from fractions import Fraction
from typing import TYPE_CHECKING, cast

from aegis_alpha.compute_resources import ComputeBudget, ComputeResourceError
from aegis_alpha.data.descriptor_tree import DescriptorTree
from aegis_alpha.storage.input_pins import (
    ConventionPin,
    DefinitionPin,
    InputBundleRef,
    read_convention,
    read_definition,
    read_input_bundle,
)
from aegis_alpha.storage.market import generation_chain
from aegis_alpha.storage.market_inputs import verify_sealed_publication
from aegis_alpha.storage.market_integrity import (
    audit_generations,
    audit_market,
    check_core_names,
)
from aegis_alpha.storage.membership_pins import (
    IdentityPin,
    UniversePin,
    verify_membership_pin,
)
from aegis_alpha.storage.raw import verify_raw
from aegis_alpha.storage.run_schema import inspect_run_schema
from aegis_alpha.storage.strategies import verify_strategy_content
from aegis_alpha.storage.strategy_import import verify_strategy_imports
from aegis_alpha.storage.verify_scope import phase, scope_bytes

if TYPE_CHECKING:
    import sqlite3

    from aegis_alpha.storage.verify_scope import Phases, Scope
    from aegis_alpha.storage.workspace import Workspace


def _verify_membership(workspace: Workspace, allowance: int) -> None:
    """Reconstruct every stored membership document under the caller's allowance.

    A chunked manifest's parts are headers of their own, so each part is reconstructed
    once here and the manifest is checked against its parts without materializing them.
    """
    for header in workspace.state.execute(
        "SELECT snapshot_id,content_hash FROM identity_snapshots"
    ):
        verify_membership_pin(
            workspace.state, IdentityPin(*header), max_materialization_bytes=allowance
        )
    for header in workspace.state.execute(
        "SELECT universe_id,version,content_hash FROM universe_versions"
    ):
        verify_membership_pin(
            workspace.state, UniversePin(*header), max_materialization_bytes=allowance
        )


def _verify_artifacts(workspace: Workspace) -> None:
    """Re-hash every recorded run artifact in bounded chunks."""
    for row in workspace.state.execute(
        "SELECT run_id,relative_path,size_bytes,content_hash FROM artifacts"
    ):
        relative = row["run_id"] + "/" + row["relative_path"]
        with (
            DescriptorTree.open_path(workspace.paths.runs) as tree,
            tree.binary_reader(relative, require_single_link=True) as source,
        ):
            hasher = hashlib.sha256()
            observed = 0
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                hasher.update(chunk)
                observed += len(chunk)
            if hasher.hexdigest() != row["content_hash"] or observed != row["size_bytes"]:
                raise ValueError("run artifact hash/size mismatch")


def _admit_document(row: object, allowance: int, message: str) -> None:
    """Charge a document that is materialized, checked, then released.

    One of these is live at a time, so it is compared with the whole remaining
    allowance. Reusing the collection rule here would add an unrelated eightfold
    restriction and refuse documents that comfortably fit.
    """
    if cast("tuple[int]", row)[0] > allowance:
        raise ComputeResourceError(message)


def _admit_retained(row: object, allowance: int, message: str) -> int:
    """Charge a collection that stays live across later steps, before fetching it.

    Returns the charge so the caller can keep reserving it while it is held.
    """
    charge = cast("tuple[int]", row)[0]
    if charge > allowance // 8:
        raise ComputeResourceError(message)
    return charge


def _verify_runs(workspace: Workspace, budget: ComputeBudget) -> list[str]:
    """Check both directions between successful runs and their result markers.

    A successful run is re-derived from its own evidence, so an altered stored row or a
    replaced artifact cannot keep certifying itself through a hash string that still
    matches. A run that is still open, or one that ended without a result, is reported
    rather than raised: those are the states recovery exists to resolve, and failing
    here would block backup on exactly the workspace that needs one.
    """
    from aegis_alpha.storage.runs import verify_run  # noqa: PLC0415

    if inspect_run_schema(workspace).state != "complete":
        if workspace.market.execute("SELECT 1 FROM result_commits").fetchone():
            raise ValueError("result markers exist without the run add-on")
        return []
    runs_held = _admit_retained(
        workspace.state.execute(
            "SELECT coalesce(count(*)*2048 + sum(128*length(CAST(run_id AS BLOB))),0) FROM runs"
        ).fetchone(),
        budget.available_bytes,
        "run catalog exceeds materialization budget",
    )
    markers_held = _admit_retained(
        workspace.market.execute(
            "SELECT count(*)*2048 + "
            "coalesce(sum(128*coalesce(octet_length(encode(run_id)),0)),0) FROM result_commits"
        ).fetchone(),
        budget.available_bytes,
        "result marker catalog exceeds materialization budget",
    )
    committed = {
        row[0] for row in workspace.market.execute("SELECT run_id FROM result_commits").fetchall()
    }
    recorded = {
        row[0]: (row[1], row[2])
        for row in workspace.state.execute(
            "SELECT r.run_id,r.status,d.request_hash FROM runs r "
            "LEFT JOIN run_details d ON d.run_id=r.run_id"
        )
    }
    # Both catalogs stay live while every successful run is re-derived, so each run is
    # admitted against what is left rather than against the whole allowance.
    held = replace(budget, reserved_bytes=budget.reserved_bytes + runs_held + markers_held)
    for run_id, (status, request_hash) in sorted(recorded.items()):
        if status != "SUCCESS":
            continue
        if request_hash is None:
            raise ValueError("successful run has no recorded request")
        verify_run(workspace, run_id, request_hash, budget=held)
    if any(run_id not in recorded for run_id in committed):
        raise ValueError("result marker has no run record")
    return [
        run_id for run_id in sorted(committed) if recorded.get(run_id, (None, None))[0] != "SUCCESS"
    ]


def _chain_ids(workspace: Workspace, generation: str) -> set[str]:
    return {
        str(marker["generation_id"]) for marker in generation_chain(workspace.market, generation)
    }


def verify_publications(
    workspace: Workspace,
    *,
    budget: ComputeBudget | None = None,
    deep: bool = False,
    scope: Scope | None = None,
    phases: Phases | None = None,
) -> tuple[list[sqlite3.Row], ComputeBudget]:
    """Verify every committed publication's rows against its evidence, then audit the market.

    Each leaf chain is verified by its own owner (a promotion by its intent, spec,
    manifest and flags; a sealed import by its retained document), every committed
    generation must be covered by one, and ``audit_market`` checks the rows at rest. A
    sealed chain's every delta is always matched; ``deep`` also rehashes every promoted
    delta, not only the leaf's, and audits duplicate keys. Returns the
    committed catalog rows and the budget that still holds them, for a caller that goes
    on verifying with both.

    With a ``scope`` every leaf chain is still walked, so coverage is proven as before, but
    only a chain holding a generation of the scope is verified by its owner, and the market
    audit covers those generations alone (see ``audit_generations``).
    """
    # Before anything else: every core market name resolves to the stored table.
    check_core_names(workspace.market)
    budget = budget or ComputeBudget(Fraction(1), 512 * 1024 * 1024)
    size = workspace.state.execute(
        "SELECT count(*)*2048 + coalesce(sum(32*(length(dataset_id)+length(version)+"
        "length(generation_id)+coalesce(length(parent_generation_id),0))),0) "
        "FROM dataset_versions WHERE status='committed'"
    ).fetchone()[0]
    if size > budget.available_bytes // 8:
        raise ComputeResourceError("publication catalog exceeds materialization budget")
    # The catalog rows stay live through every later step, so every later step is
    # admitted against what is left rather than the whole allowance. Accumulate onto
    # whatever the caller already reserved instead of replacing it.
    held = replace(budget, reserved_bytes=budget.reserved_bytes + size)
    versions = workspace.state.execute(
        "SELECT dataset_id,version,generation_id,chain_hash,manifest_hash,parent_generation_id "
        "FROM dataset_versions WHERE status='committed'"
    ).fetchall()
    committed = {version["generation_id"] for version in versions}
    parents = {version["parent_generation_id"] for version in versions}
    covered: set[str] = set()
    from aegis_alpha.storage.promotion.engine import (  # noqa: PLC0415 -- promotion owner
        is_promoted,
        verify_promotion,
    )

    with phase(phases, "publications"):
        for generation in sorted(committed - parents):
            if scope is None or not scope.generations.isdisjoint(_chain_ids(workspace, generation)):
                # A promoted chain is evidenced by its spec, manifest and flags, not an
                # import document.
                if is_promoted(workspace, generation):
                    verify_promotion(workspace, generation, budget=held, deep=deep)
                else:
                    verify_sealed_publication(workspace, generation, budget=held)
            covered.update(_chain_ids(workspace, generation))
    if covered != committed:
        raise ValueError("committed publications are not covered by verified leaf chains")
    # The rows themselves, beyond what each chain's links and digests say: the core
    # catalog's shape, every domain's per-generation counts against the markers both
    # ways and every flag's reference; deep adds domain-wide duplicate keys. It passes or
    # raises, so the report keeps its shape.
    with phase(phases, "market_audit"):
        if scope is None:
            audit_market(workspace.market, budget, deep=deep)
        else:
            audit_generations(workspace.market, budget, scope.generations)
    return versions, held


def verify_workspace(  # noqa: C901, PLR0912, PLR0915 -- full cross-store verification boundary
    workspace: Workspace,
    *,
    budget: ComputeBudget | None = None,
    deep: bool = False,
    scope: Scope | None = None,
    phases: Phases | None = None,
) -> dict[str, object]:
    """Verify under a caller-owned allocation, retaining the serial default when omitted.

    The default compares stored rows with their recorded digests: a source table with
    its recorded columns and row count, a promoted chain by its links and its leaf
    delta. ``deep`` rehashes every source table and every promoted delta. Everything
    else is checked the same way in both modes, and the report has the same shape.
    Both modes audit every market row's generation, domain and count and every quality
    flag's reference; ``deep`` also refuses a revision or flag key stored twice.

    ``scope`` (from ``verify_scope``) narrows the checks of records a previous
    verification covered: no SQLite integrity pass, the publications, market rows, source
    tables and raw files of the scope only. Everything without an operation record is
    checked in full, and the report is the same as a full one. ``phases``, when given,
    receives each phase's wall time and memory; neither enters the report.
    """
    # Before anything else, the SQLite and membership checks included: every core market
    # name resolves to the stored table.
    with phase(phases, "core_names"):
        check_core_names(workspace.market)
    budget = budget or ComputeBudget(Fraction(1), 512 * 1024 * 1024)
    if scope is not None:
        budget = replace(budget, reserved_bytes=budget.reserved_bytes + scope_bytes(scope))
    # Every step below charges against the same non-DuckDB allowance. DuckDB's own
    # share is bounded separately by the connection limit derived from this budget.
    allowance = budget.available_bytes
    if workspace.strategies is None:
        raise ValueError("strategy store is required for complete verification")
    if scope is None:
        with phase(phases, "sqlite_integrity"):
            for connection in (workspace.state, workspace.strategies):
                if connection.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise ValueError("SQLite integrity check failed")
                if connection.execute("PRAGMA foreign_key_check").fetchall():
                    raise ValueError("SQLite foreign key check failed")
                # Both checks read every page; nothing after them needs those pages cached.
                connection.execute("PRAGMA shrink_memory")
    # Bound variable-width header enumeration before handing each exact pin to
    # the shared aggregate/content verifier. A root alone cannot exceed 1 MiB.
    with phase(phases, "membership"):
        for sql in (
            (
                "SELECT EXISTS(SELECT 1 FROM identity_snapshots "
                "WHERE length(CAST(snapshot_id AS BLOB))>?)"
            ),
            (
                "SELECT EXISTS(SELECT 1 FROM universe_versions "
                "WHERE length(CAST(universe_id AS BLOB))+length(CAST(version AS BLOB))>?)"
            ),
        ):
            if workspace.state.execute(sql, (1024 * 1024,)).fetchone()[0]:
                raise ValueError("membership root exceeds document byte limit")
        _verify_membership(workspace, allowance)
        workspace.state.execute("PRAGMA shrink_memory")
    versions, held = verify_publications(
        workspace, budget=budget, deep=deep, scope=scope, phases=phases
    )
    # The audit leaves every domain's blocks in DuckDB's buffers, and only closing the
    # handle returns them. A read-only admission reopens the same verified file; a
    # writable one (backup, compact, migrate) keeps its handle.
    if workspace.market_read_only:
        workspace.reopen_read_only_market(budget)
    with phase(phases, "raw"):
        for source in workspace.state.execute(
            "SELECT snapshot_id,relative_path,byte_hash,size_bytes FROM source_files"
        ):
            if scope is None or source["snapshot_id"] in scope.snapshots:
                verify_raw(
                    workspace.paths.raw,
                    source["relative_path"],
                    source["byte_hash"],
                    source["size_bytes"],
                )
    with phase(phases, "strategies"):
        # This list stays live while every strategy is verified, so charge it first.
        # Held only while the strategies below are verified, then released.
        _admit_retained(
            workspace.strategies.execute(
                "SELECT count(*)*2048 + coalesce(sum(32*(length(CAST(strategy_id AS BLOB))+"
                "length(CAST(version AS BLOB))+length(CAST(raw_sha256 AS BLOB)))),0) "
                "FROM strategy_versions"
            ).fetchone(),
            held.available_bytes,
            "strategy catalog exceeds materialization budget",
        )
        # Content verification fetches one stored bundle and its contract at a time, so
        # charge the largest of those before any of them is read.
        _admit_document(
            workspace.strategies.execute(
                "SELECT coalesce(max(2048 + 32*(length(CAST(raw_bundle AS BLOB))+"
                "length(CAST(contract_json AS BLOB)))),0) FROM strategy_versions"
            ).fetchone(),
            held.available_bytes,
            "strategy payload exceeds materialization budget",
        )
        strategies = workspace.strategies.execute(
            "SELECT strategy_id,version,raw_sha256 FROM strategy_versions"
        ).fetchall()
        strategy_versions = len(strategies)
        for strategy in strategies:
            verify_strategy_content(workspace.strategies, *strategy)
        # Only the count is needed from here on, so this charge is released.
        del strategies
        verify_strategy_imports(workspace)
        from aegis_alpha.storage.strategy_registry import verify_registry  # noqa: PLC0415

        registry = verify_registry(workspace)
    with phase(phases, "documents"):
        # read_convention decodes and re-canonicalizes one whole document at a time.
        _admit_document(
            workspace.state.execute(
                "SELECT coalesce(max(2048 + 128*length(CAST(payload AS BLOB))),0) FROM conventions"
            ).fetchone(),
            held.available_bytes,
            "convention document exceeds materialization budget",
        )
        for convention in workspace.state.execute(
            "SELECT kind,convention_id,version,content_hash FROM conventions"
        ):
            read_convention(workspace.state, ConventionPin(*convention))
        _verify_input_documents(workspace, held)
    with phase(phases, "runs"):
        _verify_artifacts(workspace)
        unfinished_runs = _verify_runs(workspace, held)
    with phase(phases, "catalog"):
        pending = workspace.state.execute(
            "SELECT count(*) FROM storage_operations WHERE phase='PREPARED'"
        ).fetchone()[0]
        # market_generations is DuckDB, so the SQLite length(CAST(... AS BLOB)) form
        # does not apply; encode() gives the byte width of each identifier.
        _admit_retained(
            workspace.market.execute(
                "SELECT count(*)*2048 + "
                "coalesce(sum(32*coalesce(octet_length(encode(generation_id)),0)),0) "
                "FROM market_generations"
            ).fetchone(),
            held.available_bytes,
            "market generation catalog exceeds materialization budget",
        )
        untracked = workspace.market.execute(
            "SELECT generation_id FROM market_generations"
        ).fetchall()
        visible = {row["generation_id"] for row in versions}
        orphaned = [str(row[0]) for row in untracked if row[0] not in visible]
        report: dict[str, object] = {
            "verified": True,
            "dataset_versions": len(versions),
            "strategy_versions": strategy_versions,
            "pending_operations": pending,
            "orphan_generations": orphaned,
        }
        # Nothing below reads either catalog, so both are released before sources run;
        # only the orphan IDs the report keeps stay charged, at the rule that admitted them.
        del versions, untracked, visible
        orphans = sum(2048 + 32 * len(generation.encode()) for generation in orphaned)
    if unfinished_runs:
        report["unfinished_runs"] = unfinished_runs
    # The count appears once the registry add-on exists, so other reports keep their shape.
    if registry is not None:
        report["strategy_registry"] = registry
    from aegis_alpha.storage.source_library import verify_sources  # noqa: PLC0415

    # The catalog and generation lists were released above, so source verification is
    # admitted against the caller's budget (and the scope it holds) less the orphan IDs.
    with phase(phases, "sources"):
        sources = verify_sources(
            workspace,
            budget=replace(budget, reserved_bytes=budget.reserved_bytes + orphans),
            deep=deep,
            only=None if scope is None else scope.sources,
        )
    if sources is not None:
        report["source_library"] = sources
    return report


def _verify_input_documents(workspace: Workspace, budget: ComputeBudget) -> None:
    from aegis_alpha.storage.backtest_requests import (  # noqa: PLC0415 -- optional content owner
        read_backtest_request,
    )
    from aegis_alpha.storage.market_inputs import (  # noqa: PLC0415
        verify_feature_publications,
    )

    status = inspect_run_schema(workspace)
    schemas = {"aas-derived-definition-v1": "derived", "aas-ensemble-membership-v1": "membership"}
    for row in workspace.state.execute(
        "SELECT name,version,content_hash,record_schema FROM feature_contracts"
    ):
        if row[3] in schemas:
            read_definition(workspace, DefinitionPin(schemas[row[3]], *row[:3]), budget=budget)
        elif row[3] not in {"aas-market-rowset-v1", "aas-observation-definition-v1"}:
            raise ValueError("unsupported feature definition schema")
    verify_feature_publications(workspace, budget=budget)
    for row in workspace.state.execute("SELECT bundle_id,content_hash FROM input_bundles"):
        pin = InputBundleRef(*row)
        read_input_bundle(workspace, pin, budget=budget)
    if status.state == "complete":
        # Each stored request is decoded and canonicalized whole before comparison.
        _admit_document(
            workspace.state.execute(
                "SELECT coalesce(max(2048 + 128*length(CAST(request_bytes AS BLOB))),0) "
                "FROM backtest_requests"
            ).fetchone(),
            budget.available_bytes,
            "backtest request exceeds materialization budget",
        )
        for row in workspace.state.execute(
            "SELECT r.bundle_id,b.content_hash,r.request_hash FROM backtest_requests r "
            "JOIN input_bundles b ON b.bundle_id=r.bundle_id"
        ):
            read_backtest_request(
                workspace,
                InputBundleRef(row[0], row[1]),
                expected_request_hash=row[2],
                budget=budget,
            )
