"""Native local database commands. Help does not import database drivers."""

from __future__ import annotations

# ruff: noqa: PLC0415 -- lazy imports keep preview/status dependency-free.
import argparse
from pathlib import Path
from typing import TYPE_CHECKING

# Every research registration route: each one mutates and needs the private store.
_REGISTER_COMMANDS = frozenset(
    {"register-prices", "register-sessions", "register-proxy", "register-observations"}
)

if TYPE_CHECKING:
    import sqlite3

    from aegis_alpha.compute_resources import ComputeBudget
    from aegis_alpha.storage.input_pins import ConventionPin
    from aegis_alpha.storage.strategies import LineageSpec
    from aegis_alpha.storage.workspace import Workspace


def home_option(parser: argparse.ArgumentParser) -> None:
    """Accept --home after a subcommand without shadowing the global value.

    SUPPRESS is what keeps an omitted subcommand flag from overwriting a global
    --home. Shared with prepare and run so every command spells the option alike.
    """
    parser.add_argument(
        "--home", type=Path, default=argparse.SUPPRESS, help="AAS user data directory"
    )


_home = home_option


def add_commands(commands: argparse._SubParsersAction) -> None:
    for name in ("init", "doctor"):
        _home(commands.add_parser(name, help=f"{name.capitalize()} the local AAS installation"))
    db = commands.add_parser("db", help="Manage local SQLite and DuckDB storage")
    _home(db)
    sub = db.add_subparsers(dest="db_command", required=True)
    maintenance = {
        "status": "Report the installation, its stores and their identifiers",
        "verify": "Check every stored publication, source, strategy and run against its records",
        "recover": "Finish or end interrupted operations without recalculating",
        "quarantine": "End one named prepared operation with a recorded reason",
        "backup": "Copy the quiesced stores and run artifacts, excluding secrets",
        "restore": "Rebuild an installation from a backup into a new home",
        "run-install": "Install the formal run add-on schema, after a backup",
        "run-migrate": "Migrate the installed run add-on to the current version, after a backup",
        "migrate": "Migrate the state and market core schema to a version, after a backup",
        "source-retire": "Retire superseded source tables by an equivalence proof and a backup",
        "compact": "Rebuild the installation into a new root and verify it, to reclaim space",
    }
    for name, description in maintenance.items():
        command = sub.add_parser(name, help=description)
        _home(command)
        _maintenance_options(name, command)
    _source_parsers(sub)
    _strategy_parsers(commands)
    data = commands.add_parser("data", help="Read and publish pinned local market generations")
    _home(data)
    sub = data.add_subparsers(dest="data_command", required=True)
    _home(sub.add_parser("datasets"))
    importer = sub.add_parser("import", help="Import a validated local typed data envelope")
    _home(importer)
    importer.add_argument("file", type=Path)
    importer.add_argument("--sha256", required=True)
    for name in (
        "register-prices",
        "register-sessions",
        "register-proxy",
        "register-observations",
        "read-prices",
        "convention-import",
        "binding-import",
    ):
        command = sub.add_parser(name, help="Use an exact versioned research input document")
        _home(command)
        command.add_argument(
            "--request" if name == "read-prices" else "--spec", type=Path, required=True
        )
        command.add_argument("--sha256", required=True)
    promote = sub.add_parser(
        "promote", help="Promote pinned source tables by an exact aas-promotion-v1 spec"
    )
    _home(promote)
    promote.add_argument("--spec", type=Path, required=True)
    promote.add_argument("--sha256", required=True)
    promote.add_argument(
        "--plan", action="store_true", help="Report rows, operations and flags; write nothing"
    )
    _home(sub.add_parser("promotions", help="List promotion intents and their generations"))
    kr_prices = sub.add_parser(
        "kr-prices",
        help="Promote EODHD KR history (by year) and partial bulk days (by date) in order",
    )
    _home(kr_prices)
    kr_prices.add_argument("--identity-snapshot", required=True)
    kr_prices.add_argument(
        "--lag-us",
        type=int,
        required=True,
        help="session_close_plus_lag@1 lag after the XKRX close, in microseconds",
    )
    kr_prices.add_argument(
        "--history-lineage", required=True, help="Source ID prefix of the KR daily-bar history"
    )
    kr_prices.add_argument(
        "--bulk-lineage", help="Source ID prefix of the exchange-wide daily downloads"
    )
    kr_prices.add_argument(
        "--reference",
        action="store_true",
        help="Build prices.kr.eodhd.ref from the provider's adjusted close",
    )
    kr_prices.add_argument(
        "--plan",
        action="store_true",
        help="Plan every step against the current head; write nothing",
    )
    for name in ("inspect", "read"):
        reader = sub.add_parser(name)
        _home(reader)
        reader.add_argument("--dataset", required=True)
        reader.add_argument("--version", required=True)
        if name == "read":
            reader.add_argument("--cutoff-us", type=int)
            reader.add_argument("--ingestion-cutoff-us", type=int)
            reader.add_argument("--limit", type=int, default=100)


def _maintenance_options(name: str, command: argparse.ArgumentParser) -> None:
    if name == "quarantine":
        command.add_argument("--operation", required=True)
        command.add_argument("--reason", required=True)
    if name == "backup":
        command.add_argument("--output", type=Path)
    if name in ("verify", "backup", "restore", "compact", "run-install", "run-migrate", "migrate"):
        command.add_argument(
            "--deep",
            action="store_true",
            help="Also rehash every stored source table and promoted delta",
        )
    if name in ("run-install", "run-migrate", "migrate"):
        command.add_argument("--backup-output", type=Path)
    if name == "migrate":
        command.add_argument("--to", type=int, required=True, dest="to_version")
        command.add_argument(
            "--plan", action="store_true", help="Report versions and steps; write nothing"
        )
    if name == "verify":
        command.add_argument(
            "--since",
            type=Path,
            help="Check only what changed since this earlier verify report",
        )
    if name == "restore":
        command.add_argument("--backup", type=Path, required=True)
    if name == "compact":
        command.add_argument("--to", type=Path, required=True, help="New nonexistent root")
    if name == "source-retire":
        command.add_argument("--spec", type=Path, required=True)
        command.add_argument("--sha256", required=True)
        command.add_argument(
            "--backup", type=Path, help="Verified backup on another device holding the sources"
        )
        mode = command.add_mutually_exclusive_group(required=True)
        mode.add_argument("--plan", action="store_true", help="Report proofs; write nothing")
        mode.add_argument("--apply", action="store_true", help="Retire every proven group")


def _strategy_parsers(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    strategy = commands.add_parser("strategy", help="Manage the private strategy database")
    _home(strategy)
    sub = strategy.add_subparsers(dest="strategy_command", required=True)
    _home(sub.add_parser("list"))
    importer = sub.add_parser("import", help="Validate and persist an exact strategy bundle")
    _home(importer)
    importer.add_argument("file", type=Path)
    importer.add_argument("--id", required=True)
    importer.add_argument("--version", required=True)
    importer.add_argument("--sha256", required=True)
    for option in ("parent-id", "parent-version", "change-kind", "reason"):
        importer.add_argument(f"--{option}", help="Optional lineage; supply all four fields")
    show = sub.add_parser("show", help="Inspect a pinned execution definition without executing")
    _home(show)
    for option in ("id", "version", "sha256"):
        show.add_argument(f"--{option}", required=True)
    show.add_argument("--requirements", type=Path, help="Pinned execution-requirements JSON file")
    show.add_argument("--requirements-sha256", help="SHA-256 of exact requirements file bytes")
    promote = sub.add_parser(
        "promote",
        help="Register a retained source's strategy records as versioned definitions",
    )
    _home(promote)
    promote.add_argument("--source", required=True, help="Source-library ID of the records")
    promote.add_argument("--sha256", required=True, help="SHA-256 the source was imported with")
    mode = promote.add_mutually_exclusive_group(required=True)
    mode.add_argument("--plan", action="store_true", help="Report the registration; write nothing")
    mode.add_argument("--apply", action="store_true", help="Register the definitions")
    definitions = sub.add_parser(
        "definitions", help="List registered strategy definitions and their requirements"
    )
    _home(definitions)
    definitions.add_argument("--id", help="Only this strategy ID")


def _source_parsers(sub: argparse._SubParsersAction) -> None:
    for name in ("sources", "source-tables", "source-read", "source-import"):
        command = sub.add_parser(name, help="Inspect or import the private source library")
        _home(command)
        if name in {"source-tables", "source-read"}:
            command.add_argument("--source", required=True)
        if name == "source-read":
            command.add_argument("--table", required=True)
            command.add_argument("--limit", type=int, default=100)
        if name == "source-import":
            command.add_argument("file", type=Path)
            command.add_argument("--id", required=True)
            command.add_argument("--sha256", required=True)
    link = sub.add_parser(
        "source-link",
        help="Record each source-library commit as an sl: source snapshot with its raw files",
    )
    _home(link)
    mode = link.add_mutually_exclusive_group(required=True)
    mode.add_argument("--plan", action="store_true", help="Report what would be linked")
    mode.add_argument("--apply", action="store_true", help="Record the missing links")


def execute(args: argparse.Namespace) -> dict[str, object]:  # noqa: PLR0911 -- CLI routing
    import sqlite3

    import duckdb

    from aegis_alpha.storage.paths import resolve_home
    from aegis_alpha.storage.workspace import initialize, open_workspace

    home = resolve_home(getattr(args, "home", None))
    try:
        if args.command == "init":
            return initialize(home)
        if args.command == "data" and args.data_command in {"convention-import", "binding-import"}:
            return _pin_import(home, args)
        if args.command == "data" and args.data_command in {"promote", "kr-prices"}:
            run = _promote if args.data_command == "promote" else _kr_prices
            return run(home, args)
        if args.command == "db" and args.db_command in {
            "verify",
            "recover",
            "backup",
            "restore",
            "run-install",
            "run-migrate",
            "migrate",
            "source-retire",
            "compact",
        }:
            return _maintenance(home, args)
        if args.command == "strategy" and args.strategy_command == "promote":
            return _strategy_promote(home, args)
        if args.command == "data" and args.data_command == "read-prices":
            from aegis_alpha.application.compute_cli import price_compute
            from aegis_alpha.application.data_cli import read_price_input
            from aegis_alpha.storage.locks import private_directory, storage_lock_targets
            from aegis_alpha.storage.paths import load_paths

            private_directory(home)
            targets = storage_lock_targets(home, load_paths(home).stores())
            with price_compute(excluded_locks=targets) as budget:
                if budget is None:
                    raise ValueError(
                        "read-prices requires the explicit AAS compute budget environment"
                    )
                with open_workspace(home, require_strategies=False) as workspace:
                    return read_price_input(workspace, args.request, args.sha256, budget=budget)
        mutation = (
            (args.command == "strategy" and args.strategy_command == "import")
            or (args.command == "data" and args.data_command in _REGISTER_COMMANDS | {"import"})
            or (args.command == "db" and args.db_command in {"quarantine", "source-import"})
            or (args.command == "db" and args.db_command == "source-link" and args.apply)
        )
        with open_workspace(
            home,
            writable=mutation,
            strategy_write=mutation,
            require_strategies=args.command == "strategy"
            or (args.command == "data" and args.data_command in _REGISTER_COMMANDS)
            or (
                args.command == "db"
                and args.db_command
                in {"verify", "sources", "source-tables", "source-read", "source-link"}
            ),
        ) as workspace:
            return _workspace_command(workspace, args)
    except (sqlite3.Error, duckdb.Error):
        raise ValueError("local database operation failed; run aas db verify") from None


def _maintenance(home: Path, args: argparse.Namespace) -> dict[str, object]:  # noqa: C901, PLR0911 -- CLI routing
    from aegis_alpha.application.compute_cli import price_compute
    from aegis_alpha.storage.backup import backup, restore
    from aegis_alpha.storage.compaction import compact
    from aegis_alpha.storage.locks import private_directory, storage_lock_targets
    from aegis_alpha.storage.migration import migrate_core_schema, plan_core_migration
    from aegis_alpha.storage.paths import DEFAULT_PATHS, load_paths
    from aegis_alpha.storage.run_schema import install_run_schema, migrate_run_schema
    from aegis_alpha.storage.verify_scope import verify_report
    from aegis_alpha.storage.workspace import open_workspace

    if args.db_command == "restore":
        if getattr(args, "home", None) is None:
            raise ValueError("restore requires an explicit --home for a new directory")
        # Portable backups restore the three stores to their canonical paths.
        stores = tuple(home / DEFAULT_PATHS[name] for name in ("state", "strategies", "market"))
    else:
        private_directory(home)
        stores = load_paths(home).stores()
    # Acquire the compute lease before workspace admission, as other bulk readers do.
    with price_compute(excluded_locks=storage_lock_targets(home, stores)) as budget:
        if args.db_command == "migrate" and args.plan:
            # Read-only, but a carried promotion is proven by planning it again.
            return plan_core_migration(home, to_version=args.to_version, budget=budget)
        if args.db_command == "backup":
            return backup(home, args.output, budget=budget, deep=args.deep)
        if args.db_command == "restore":
            return restore(args.backup.absolute(), home, budget=budget, deep=args.deep)
        if args.db_command == "run-install":
            return install_run_schema(
                home, backup_output=args.backup_output, budget=budget, deep=args.deep
            )
        if args.db_command == "run-migrate":
            return migrate_run_schema(
                home, backup_output=args.backup_output, budget=budget, deep=args.deep
            )
        if args.db_command == "compact":
            return compact(home, args.to.absolute(), budget=budget, deep=args.deep)
        if args.db_command == "source-retire":
            return _source_retire(home, args, budget)
        if args.db_command == "migrate":
            return migrate_core_schema(
                home,
                to_version=args.to_version,
                backup_output=args.backup_output,
                budget=budget,
                deep=args.deep,
            )
        if args.db_command == "recover":
            return _recover(home, budget)
        with open_workspace(home) as workspace:
            return verify_report(workspace, budget=budget, deep=args.deep, since=args.since)


def _recover(home: Path, budget: ComputeBudget | None) -> dict[str, object]:
    """Finish interrupted operations under the shared compute budget, as their writers ran."""
    from aegis_alpha.storage.publication import recover_operations
    from aegis_alpha.storage.run_schema import inspect_run_schema, require_run_schema
    from aegis_alpha.storage.source_identity import link_content_sources
    from aegis_alpha.storage.workspace import open_workspace

    with open_workspace(home, writable=True, strategy_write=True) as workspace:
        if inspect_run_schema(workspace).state == "partial":
            require_run_schema(workspace)
        recovered = recover_operations(workspace, budget=budget)
        return {**recovered, **link_content_sources(workspace)}


def _source_retire(
    home: Path, args: argparse.Namespace, budget: ComputeBudget | None
) -> dict[str, object]:
    """Plan (read-only) or apply one retirement document under the held compute lease."""
    from aegis_alpha.storage.source_retirement import parse_spec, read_spec_file, retire_sources
    from aegis_alpha.storage.workspace import open_workspace

    spec = parse_spec(read_spec_file(args.spec, args.sha256), args.sha256)
    backup_root = None if args.backup is None else args.backup.absolute()
    with open_workspace(home, writable=args.apply) as workspace:
        return retire_sources(
            workspace, spec, backup_root=backup_root, apply=args.apply, budget=budget
        )


def _promote(home: Path, args: argparse.Namespace) -> dict[str, object]:
    """Plan (read-only) or apply one promotion under the shared compute budget, if set."""
    from aegis_alpha.application.compute_cli import price_compute
    from aegis_alpha.storage.locks import private_directory, storage_lock_targets
    from aegis_alpha.storage.paths import load_paths
    from aegis_alpha.storage.promotion.engine import promote, read_spec_file
    from aegis_alpha.storage.workspace import open_workspace

    raw = read_spec_file(args.spec, args.sha256)
    private_directory(home)
    targets = storage_lock_targets(home, load_paths(home).stores())
    with (
        price_compute(excluded_locks=targets) as budget,
        open_workspace(home, writable=not args.plan) as workspace,
    ):
        return promote(workspace, raw, args.sha256, apply=not args.plan, budget=budget)


def _strategy_promote(home: Path, args: argparse.Namespace) -> dict[str, object]:
    """Plan (read-only) or apply one strategy registration under the shared compute budget."""
    from aegis_alpha.application.compute_cli import price_compute
    from aegis_alpha.storage.locks import private_directory, storage_lock_targets
    from aegis_alpha.storage.paths import load_paths
    from aegis_alpha.storage.strategy_registry import plan_registration, register_strategies
    from aegis_alpha.storage.workspace import open_workspace

    private_directory(home)
    targets = storage_lock_targets(home, load_paths(home).stores())
    run = register_strategies if args.apply else plan_registration
    with (
        price_compute(excluded_locks=targets) as budget,
        open_workspace(home, writable=args.apply, strategy_write=args.apply) as workspace,
    ):
        return run(workspace, args.source, args.sha256, budget=budget)


def _kr_prices(home: Path, args: argparse.Namespace) -> dict[str, object]:
    """Plan (read-only) or apply the KR price backfill under the shared compute budget."""
    from aegis_alpha.application.compute_cli import price_compute
    from aegis_alpha.storage.kr_prices import kr_prices
    from aegis_alpha.storage.locks import private_directory, storage_lock_targets
    from aegis_alpha.storage.paths import load_paths
    from aegis_alpha.storage.workspace import open_workspace

    private_directory(home)
    targets = storage_lock_targets(home, load_paths(home).stores())
    with (
        price_compute(excluded_locks=targets) as budget,
        open_workspace(home, writable=not args.plan) as workspace,
    ):
        return kr_prices(
            workspace,
            identity_snapshot=args.identity_snapshot,
            lag_us=args.lag_us,
            history_lineage=args.history_lineage,
            bulk_lineage=args.bulk_lineage,
            reference=args.reference,
            apply=not args.plan,
            budget=budget,
        )


def _pin_import(home: Path, args: argparse.Namespace) -> dict[str, object]:
    from dataclasses import asdict

    from aegis_alpha.application.compute_cli import price_compute
    from aegis_alpha.application.data_cli import import_binding, read_pin_file
    from aegis_alpha.storage.input_pins import register_convention
    from aegis_alpha.storage.locks import private_directory, storage_lock_targets
    from aegis_alpha.storage.paths import load_paths
    from aegis_alpha.storage.workspace import open_workspace

    raw = read_pin_file(args.spec, args.sha256)
    if args.data_command == "convention-import":
        with open_workspace(home, writable=True) as workspace:
            pin = register_convention(workspace.state, raw, expected_file_sha256=args.sha256)
            return {"registered": True, "pin": asdict(pin), "backtest_eligible": False}
    private_directory(home)
    targets = storage_lock_targets(home, load_paths(home).stores())
    with price_compute(excluded_locks=targets) as budget:
        if budget is None:
            raise ValueError("binding-import requires the explicit AAS compute budget environment")
        with open_workspace(home, writable=True) as workspace:
            return import_binding(workspace, raw, args.sha256, budget=budget)


def _workspace_command(workspace: object, args: argparse.Namespace) -> dict[str, object]:  # noqa: PLR0911 -- CLI routing
    from aegis_alpha.storage.workspace import Workspace

    if not isinstance(workspace, Workspace):
        raise TypeError("expected admitted workspace")
    if args.command == "doctor" or (args.command == "db" and args.db_command == "status"):
        return workspace.doctor()
    if args.command == "db":
        if args.db_command in {"sources", "source-tables", "source-read", "source-import"}:
            return _source_command(workspace, args)
        if args.db_command == "source-link":
            from aegis_alpha.storage.source_identity import source_link

            return source_link(workspace, apply=args.apply)
        if args.db_command == "verify":
            from aegis_alpha.storage.verify_scope import verify_report

            return verify_report(workspace, deep=args.deep, since=args.since)
        if args.db_command == "quarantine":
            from aegis_alpha.storage.publication import quarantine

            return quarantine(workspace, args.operation, args.reason)
        raise ValueError(f"unknown db command {args.db_command}")
    if args.command == "strategy":
        return _strategy_command(workspace, args)
    if args.data_command == "promotions":
        from aegis_alpha.storage.promotion.engine import list_promotions

        return {"promotions": list_promotions(workspace)}
    from aegis_alpha.application.data_cli import execute_native_data

    return execute_native_data(workspace, args)


def _strategy_command(workspace: Workspace, args: argparse.Namespace) -> dict[str, object]:
    if workspace.strategies is None:
        raise ValueError("strategy database is unavailable")
    if args.strategy_command == "list":
        from aegis_alpha.storage.strategies import list_strategies

        return {"strategies": list_strategies(workspace.strategies)}
    if args.strategy_command == "show":
        return _show_definition(workspace.strategies, workspace.state, args)
    if args.strategy_command == "definitions":
        from aegis_alpha.storage.strategy_registry import list_definitions

        return {"definitions": list_definitions(workspace.strategies, args.id)}
    from aegis_alpha.storage.strategy_import import register_strategy

    return register_strategy(
        workspace,
        args.file.absolute(),
        args.sha256,
        args.id,
        args.version,
        lineage=_strategy_lineage(args),
    )


def _source_command(workspace: object, args: argparse.Namespace) -> dict[str, object]:
    from aegis_alpha.storage import source_library
    from aegis_alpha.storage.workspace import Workspace

    if not isinstance(workspace, Workspace):
        raise TypeError("expected admitted workspace")
    if args.db_command == "sources":
        return {"sources": source_library.list_sources(workspace)}
    if args.db_command == "source-tables":
        return {"tables": source_library.list_tables(workspace, args.source)}
    if args.db_command == "source-read":
        from aegis_alpha.storage.source_reader import inspect_source

        return dict(inspect_source(workspace, args.source, args.table, limit=args.limit))
    return source_library.import_sqlite(workspace, args.file.absolute(), args.id, args.sha256)


def _strategy_lineage(args: argparse.Namespace) -> LineageSpec | None:
    from aegis_alpha.storage.strategies import LineageSpec

    fields = (args.parent_id, args.parent_version, args.change_kind, args.reason)
    if fields.count(None) not in (0, len(fields)):
        raise ValueError("lineage requires parent-id, parent-version, change-kind and reason")
    return None if args.parent_id is None else LineageSpec(*fields)


def _show_definition(
    strategies: sqlite3.Connection, state: sqlite3.Connection, args: argparse.Namespace
) -> dict[str, object]:
    from dataclasses import asdict

    from aegis_alpha.engine.errors import ContractDefinitionError
    from aegis_alpha.storage.strategy_requirements import read_execution_definition

    bindings = _execution_bindings(args.requirements, args.requirements_sha256)
    try:
        definition = read_execution_definition(
            strategies,
            args.id,
            args.version,
            args.sha256,
            bindings,
            state_connection=state,
        )
    except ContractDefinitionError as error:
        raise ValueError(str(error)) from error
    return asdict(definition)


def _execution_bindings(path: Path | None, sha256: str | None) -> tuple[ConventionPin, ...] | None:
    """Parse bounded UTF-8 transport into exact stored pins, never inline conventions."""
    import hashlib
    import re

    from aegis_alpha.data.descriptor_tree import DescriptorTree, DescriptorTreeError
    from aegis_alpha.engine.codec import decode_json

    if (path is None) != (sha256 is None):
        raise ValueError("requirements and requirements-sha256 must be supplied together")
    if path is None:
        return None
    if sha256 is None or re.fullmatch(r"[0-9a-f]{64}", sha256) is None:
        raise ValueError("requirements hash must be lowercase SHA-256 hex")
    path = path.absolute()
    try:
        with (
            DescriptorTree.open_path(path.parent) as tree,
            tree.binary_reader(path.name) as source,
        ):
            raw = source.read(1024 * 1024 + 1)
    except (OSError, DescriptorTreeError):
        raise ValueError("cannot read execution requirements document") from None
    if len(raw) > 1024 * 1024 or hashlib.sha256(raw).hexdigest() != sha256:
        raise ValueError("requirements exceeds 1 MiB or file hash does not match")
    if raw.startswith(b"\xef\xbb\xbf") or b"\x00" in raw:
        raise ValueError("requirements must be UTF-8 without BOM or literal NUL")
    try:
        raw.decode("utf-8", errors="strict")
        return _convention_bindings(decode_json(raw))
    except (ValueError, TypeError, RecursionError) as error:
        raise ValueError("invalid execution requirements document") from error


def _convention_bindings(document: object) -> tuple[ConventionPin, ...]:
    from aegis_alpha.storage.input_pins import ConventionPin

    if not isinstance(document, dict) or document.keys() != {
        "schema_version",
        "convention_bindings",
    }:
        raise ValueError("invalid execution requirements keys")
    if document["schema_version"] != "aas-execution-requirements-v1":
        raise ValueError("unsupported execution requirements schema")
    pins = document["convention_bindings"]
    if not isinstance(pins, list):
        raise TypeError("convention_bindings must be an array")
    bindings = []
    for pin in pins:
        if not isinstance(pin, dict) or pin.keys() != {"kind", "id", "version", "hash"}:
            raise ValueError("invalid convention pin keys")
        bindings.append(ConventionPin(pin["kind"], pin["id"], pin["version"], pin["hash"]))
    return tuple(bindings)
