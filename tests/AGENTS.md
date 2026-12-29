# tests/

## Suites and fixtures

Tests mirror current source owners: application, engine, storage, container, data,
collection, identity and metadata. `tools/` checks CI selection, aggregation,
security and verifier behavior. Provider-neutral JSON fixtures are synthetic.
The root `conftest.py` owns network, home, data-root and disposable DB isolation.

## CONVENTIONS
- Mark standby-sensitive tests with `macos_core`. Development and stacked PRs run
  one macOS shard with `AAS_TEST_SCOPE=macos-core` and the full Linux suite when
  selected. Releases run four full macOS shards. Both scopes exclude `database`.
  Keep platform-specific tests covered and justify any CI-text-only exceptions.
- Workflow tests cover `edit-noop` for edits without a base change, `dev-gate` for
  `dev`, `release-gate` for `main` and `stack-gate` otherwise. Only PRs into `dev`
  may use auto-merge. Run `scripts/verify-workflows` for actionlint and zizmor.
- **PostgreSQL tests are `database`** (current contracts; decisions 0010/0012).
  `tests/conftest.py` tags every test whose fixture closure includes `test_database`; a test
  that opens PostgreSQL any other way must carry `@pytest.mark.database` itself.
  `uv run pytest -m "not database"` needs no PostgreSQL server; native storage tests
  still create disposable SQLite/DuckDB files.
- **`AAS_TEST_DATABASE_URL` is mandatory for `database`.** `test_database` calls `pytest.fail`
  when it is unset; it must use the `postgresql+psycopg` driver, name a disposable `*_test`
  admin database, and the server version must match the pin asserted in `conftest.py`.
  `./scripts/verify-lane-database` provisions the container and exports it.
- Each session creates `aas_owned_<uuid>_test`, stamps ownership via `COMMENT ON DATABASE`, and
  drops it only when prefix, suffix, and owner token all match.
- `clean_postgres` runs `alembic upgrade head`, then deletes every table in reverse dependency
  order *before and after* each test. Schema state is migration-derived, never hand-built.
- **Every test process runs in its own isolated home.** Before `aegis_alpha` imports (that
  ordering is why `tests/conftest.py` carries `# noqa: E402`), `tests/isolation.py` creates one
  `aas-pytest-*` tree under `TMPDIR` per process (per xdist worker) and points `HOME` and
  `XDG_{CONFIG,DATA,STATE,CACHE}_HOME` into it. `AAS_HOME` and `AAS_DATA_ROOT` default into
  the same tree: a caller-supplied root (mounted real-input acceptance) wins, and it must
  still contain only synthetic disposable test inputs, never recovered or production data.
  The process exports its tree as `AAS_PYTEST_ISOLATION_ROOT`; an xdist worker, which starts
  with its controller's environment, replaces any root inside that tree with its own.
- **A run aimed at live state stops before any test.** At session start the guard refuses the
  run (exit 4) when `HOME`'s `.aas` or `.local/share/aegis-alpha`, an `XDG_*_HOME`, or a set
  `AAS_HOME`, `AAS_DATA_ROOT`, `AAS_DATA_CONFIG`, `AAS_INSTALL_CONFIG`, `AAS_COLLECTION_STATE`
  or `AAS_COLLECTION_CONFIG` resolves inside the account's or the starting `HOME`'s `~/.aas`
  or `~/.local/share/aegis-alpha`, or inside `/state/aas`.
- No `__init__.py` anywhere under `tests/`. Support helpers resolve two ways: bare
  (through pytest directory insertion) and dotted (through the configured project Python path).
- `ruff select = ["ALL"]` applies to tests; the only per-file relief is `INP001` and `S101`.
  Subprocess calls need explicit `noqa: S603`, private access `SLF001`.
- `addopts = ["--strict-config", "--strict-markers"]` — an unregistered marker fails the run.
- `tmp_path_retention_policy = "failed"`: a passing test's `tmp_path` is removed at teardown,
  so scratch (memory-backed in CI) holds one test's stores at a time. Failed tests keep theirs.
- **The database-free lane runs whole files in parallel processes.** `verify-lane-test` passes
  `-n "${AAS_TEST_WORKERS:-auto}" --dist loadgroup`, and `scheduling.py` (registered from
  `conftest.py`) schedules an unmarked test by its file: one file runs start to finish in one
  worker, so module fixtures are built once per file, and process-global state (`os.environ`,
  `chdir`, signal handlers, `/proc/self/fd`) is never shared between workers. A file whose
  tests hold a resource shared across processes (a fixed path outside `tmp_path`, a port, a
  system-wide lock) carries
  `pytestmark = pytest.mark.xdist_group("<resource>")` under a `# Serial: <reason>` comment;
  every file of one group runs in one worker. Today the only group is
  `qveris-account-lease`: the Qveris store flocks a `/tmp` file named by the account.
  Synthetic clients use `isolation.synthetic_account` to derive stable accounts from the
  process's isolation root, or `qveris_support.account_key` for a specific disposable raw
  root, so independent pytest invocations do not contend. Never add a fixed lease-taking
  account. Cross-process exclusion probes pass the same generated account explicitly to
  their children and exercise the unchanged production lease. `conftest.py` still fails a
  test that enters `QverisStore` outside the group. Nested scheduling probes use generated
  files under `tmp_path`; the concurrent-account probe starts isolated pytest processes.
  Under xdist a grouped test's reported node ID ends in `@<group>`. A free worker takes the
  file or group with the longest estimated time left (the platform weight table), not the one with
  the most tests, so a long file never starts last. `AAS_TEST_WORKERS=0` runs serially.
  xdist puts `tmp_path` one directory deeper (`popen-gwN/`), so bind an `AF_UNIX` socket by
  a name relative to its directory rather than by its 107-byte-limited absolute path.
- **Fast local loop.** `uv run --no-sync pytest -n auto --dist loadgroup -m 'not database'
  <paths>` for the area you change; `./scripts/verify-lane-test` for the whole lane. For
  fsync-heavy storage tests use `TMPDIR=/dev/shm/aas-$USER` for faster temporary writes.
  Storage refuses real Git repositories in the ancestry; empty `.git` targets are ignored.
  Use `AAS_TEST_WORKERS=0`, or omit `-n`, to debug in one process.
- **Sharding is file-granular and deterministic.** `sharding.py` (registered from `conftest.py`)
  adds `--test-shard INDEX/COUNT`. After marker selection it balances whole test files over the
  shards by measured seconds per platform. Files sharing an xdist group form
  one indivisible shard unit, including transitive groups through a shared file. Longest
  units go first, minimizing estimated wall time `max(total / workers, longest unit)`.
  Below the bound no partition can beat (the longest unit, or the average load), a unit
  goes to the least-loaded shard, so the runner of the longest file still fills its other
  workers; ties use total work and shard index. All shards of one job must use the same worker count
  (CI pins four on Linux and three on macOS); serial runs use one. A file the table lacks is estimated from its test count at
  the table's mean rate. Every CI `tests` shard publishes the seconds it measured, with four
  workers per runner, as the `test-durations-<INDEX>` artifact. Each shard runs on its own
  runner and runner speed varies by tens of percent, so refresh the table from several runs:
  `python -m tests.sharding merge --platform linux run-*/durations-*.json` updates
  `tests/shard_weights.json` with the median of each file
  (it refuses inputs that leave out a weighed file the `-m "not database"` lane still runs,
  such as a missing shard; a deleted, renamed or wholly `database`-marked file leaves the table).
  On macOS use `tests/shard_weights.darwin.json` (default table if absent).
  Refresh with `python -m tests.sharding merge --platform darwin run-*/durations-*.json`
  from full `test-durations-macos-<INDEX>` sets only. Never mix focused and full runs.
  A shard that ran a single file gave it the whole runner, so that measurement counts only
  when no shared run measured the file. For a local refresh, run the full unsharded
  database-free lane with `--test-durations-out` pointing to a temporary file, check the
  result and merge that file for the measured platform.

## ANTI-PATTERNS
- **Never touch the network.** The autouse `block_network` fixture replaces
  `socket.create_connection`, `socket.getaddrinfo`, and `socket.socket.connect` with
  `pytest.fail`. Use the synthetic transports and fake clocks each suite already provides.
- Never use a real credential or a paid provider call; fixtures are provider-neutral and free.
- Do not add a fixed sleep to wait for an assertion. The existing `time.sleep(30)` calls are
  hang-forever *child process* bodies whose termination is under test, and lock-contention
  suites poll `pg_blocking_pids` under an explicit deadline — copy those shapes, not a bare wait.
- Do not run PG-backed suites concurrently against one database; isolation is per session, and
  the repo forbids parallelizing tests that share mutable fixtures. `verify-lane-database`
  runs serially in one process.
