# Working on AAS

[POLICY.md](POLICY.md) owns branch, merge, CI, review and local-work rules. Product decisions live in [architecture](dev-notes/architecture.md) and the [decision index](dev-notes/decisions/README.md); [Decision 0015](dev-notes/decisions/0015-research-engine-product-boundary.md) sets the product boundary and [Decision 0012](dev-notes/decisions/0012-retire-legacy-runtime.md) the retirement boundary. [dev-notes/operations.md](dev-notes/operations.md) owns runnable commands and their authorization scope. Read the nearest directory instructions before changing an area.

## Language

Write all GitHub issues and comments, pull request titles and descriptions, commit messages, code, and new public documentation in English. Korean is allowed only in human-facing maps and decision records under `.design-map/` and in chat replies to the user. Existing Korean documents keep their language until a change translates the whole document.

## Design map (single source of truth)

- Module intent, planned work, acceptance criteria and decision history live in [`.design-map/map.json`](.design-map/map.json) and [`.design-map/decisions.json`](.design-map/decisions.json), under the rules in [`.design-map/POLICY.md`](.design-map/POLICY.md). Contracts in `dev-notes/design/` and records in `dev-notes/decisions/` stay authoritative; cards cite them.
- Before implementing a mapped item, confirm `dialogue: aligned`, read its card (`design-map brief <id> --agent`, or `map.json` directly) and satisfy its Pre-Code Gate. Edit only its `live_paths`. Keep completed cards as `verified`; never delete them.
- After changing `.design-map/`, run `./scripts/verify-design-map`. Do not commit a generated `docs/DESIGN-MAP.md`.
- Never put private strategy names, weights, thresholds, performance or holdings in `.design-map/` or in a design-map hub draft.

## Judgment

- Identify one useful outcome and the smallest checks that establish it. Make routine reversible choices without asking again.
- Reuse existing implementations and test fixtures before adding abstractions. Keep changes within the requested outcome.
- Report each claim at the scope actually checked. A design, static check or healthy container is not a completed runtime integration, provider success or order safety.

## Preserved contracts

- Keep current data, collection, identity, metadata and migration contracts intact unless the task explicitly changes them. Do not restore implementations Decision 0012 retired, the previously retired SQLite subsystem, or policy inferred from old Git history.
- Preserve immutable publications, missingness semantics, authority registry pins, source hashes and time/cutoff contracts.
- [Decision 0014](dev-notes/decisions/0014-local-embedded-databases.md) replaces PostgreSQL/Parquet with local SQLite/DuckDB. Transitional collectors and the Arrow source-library loaders still need the `legacy` extra. The locked `dev` group installs the same packages, so evidence from the development environment does not prove a base-only installation. Never silently migrate user data.
- Public code holds engine mechanisms and synthetic examples. Strategy records, recipes, assets, thresholds, weights, performance and holdings belong in separately managed private storage; strategy-specific code belongs in a private package that installation and CI never import. Public tests use synthetic inputs and independent expected results.
- The historical DAA implementation has a preserved private baseline; it is not the public engine's default or the new strategy database.
- Changes to private data, collector activation, provider calls and trading each need their own defined scope. Never test against recovered or production data.
- When adopting external code, record its revision, license, changes and behavior checks. Reference material does not authorize copying a whole subsystem or reviving superseded requirements.

## Find the owner

| Area | Read first |
|---|---|
| Native installation, storage and backup | [src/aegis_alpha/storage/AGENTS.md](src/aegis_alpha/storage/AGENTS.md) |
| Package structure and imports | [src/aegis_alpha/AGENTS.md](src/aegis_alpha/AGENTS.md) |
| Verification commands and process handling | [scripts/AGENTS.md](scripts/AGENTS.md) |
| Test fixtures, offline execution, and DB isolation | [tests/AGENTS.md](tests/AGENTS.md) |
| Retained data and publication | [src/aegis_alpha/data/AGENTS.md](src/aegis_alpha/data/AGENTS.md) |
| Generic rule engine and external bundles | [src/aegis_alpha/engine/AGENTS.md](src/aegis_alpha/engine/AGENTS.md) |
| Retained migrations | [migrations/AGENTS.md](migrations/AGENTS.md) |
| Architecture, decisions, and operations docs | [dev-notes/AGENTS.md](dev-notes/AGENTS.md) |

## Commands

Setup and focused checks are in the README's development section and [CONTRIBUTING.md](CONTRIBUTING.md). `./scripts/verify` and its lanes can prepare dependencies and provision a disposable PostgreSQL container; read [scripts/AGENTS.md](scripts/AGENTS.md) before invoking them.
