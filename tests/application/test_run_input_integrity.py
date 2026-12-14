"""Final run admission rechecks row bytes and specialized auxiliary evidence."""

from __future__ import annotations

import json
import sqlite3
import time
from collections import Counter
from collections.abc import Callable
from contextlib import closing
from pathlib import Path

import pytest

from aegis_alpha.application import run_inputs
from aegis_alpha.application.cli import main
from aegis_alpha.compute_resources import ComputeBudget
from aegis_alpha.storage import bulk_generation, research_inputs, source_library
from aegis_alpha.storage.paths import load_paths
from aegis_alpha.storage.source_reader import SourcePin
from aegis_alpha.storage.workspace import Workspace, open_workspace
from tests.application import test_research_composition as composition
from tests.application.installation_template import copy_template
from tests.application.test_backtest_prepare import (  # noqa: F401 -- shared fixtures
    alternate_prices,
    copied_request,
    price_rows,
    proxy_recipe,
    publication_clock,
    second_recipe,
    stored_template,
)
from tests.application.test_research_composition import _build_composed, _composition, _panel
from tests.application.test_research_execution import CLOCK_NS
from tests.application.test_research_prices import _outcomes
from tests.application.test_run_boundaries import Document, RunCase
from tests.application.test_run_research import (  # noqa: F401 -- shared fixtures
    _as_sleeve_run,
    _installed,
    _write,
    composed,
    compute_environment,
)
from tests.application.test_strict_head_inputs import headed
from tests.storage.test_research_inputs import _source_row, _spec


def _assert_outcome(
    case: RunCase, surface: str, capsys: pytest.CaptureFixture[str], *, mutate: bool
) -> None:
    if surface == "api":
        if mutate:
            with pytest.raises(ValueError, match=r"hash|SHA-256|transform"):
                case.execute()
        else:
            assert case.execute()["run"]["status"] == "SUCCESS"
    else:
        assert main(case.arguments()) == int(mutate)
        captured = capsys.readouterr()
        if mutate:
            assert captured.out == ""
            error = json.loads(captured.err)
            assert any(word in error["error"] for word in ("hash", "SHA-256", "transform"))
            assert "ended FAILED" in error["notes"][0]
        else:
            assert captured.err == ""
            assert json.loads(captured.out)["run"]["status"] == "SUCCESS"
    # Reopening proves final admission released its locks even on refusal.
    with open_workspace(case.home) as workspace:
        assert [row[0] for row in workspace.state.execute("SELECT status FROM runs")] == [
            "FAILED" if mutate else "SUCCESS"
        ]
        assert workspace.market.execute("SELECT count(*) FROM result_commits").fetchall() == [
            (int(not mutate),)
        ]


@pytest.mark.parametrize("route", ["strict", "declared"])
@pytest.mark.parametrize("surface", ["api", "cli"])
@pytest.mark.parametrize("mutate", [False, True])
def test_changed_head_rows_must_not_commit(  # noqa: PLR0913, PLR0917 -- routes, surfaces and negative/control cases
    request: pytest.FixtureRequest,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    route: str,
    surface: str,
    *,
    mutate: bool,
) -> None:
    if route == "declared":
        home, base, offense, _defense = request.getfixturevalue("composed")
        body = _outcomes(home, _as_sleeve_run(base, offense))
        generation = body["prices"]["pins"][0]["generation_id"]
    else:
        body = request.getfixturevalue("copied_request")
        home = tmp_path / "home"
        with open_workspace(home, writable=True) as workspace:
            headed(workspace, body, recorded=True)
        generation = next(
            ref["pin"]["pins"][0]["generation_id"]
            for ref in body["refs"]
            if ref["ref_kind"] == "heads" and ref["pin"]["domain"] == "prices"
        )
    case = RunCase(home, _write(tmp_path, "head-run.json", body), route)
    _installed(home)
    genuine = case.module.run_document

    def changed(raw: bytes, digest: str) -> Document:
        result = genuine(raw, digest)
        if mutate:
            with open_workspace(home, writable=True) as workspace:
                before = workspace.market.execute("SELECT * FROM market_generations").fetchall()
                count = workspace.market.execute("SELECT count(*) FROM prices").fetchall()
                workspace.market.execute(
                    "UPDATE prices SET close=close+1 WHERE generation_id=? "
                    "AND instrument_id='ASSET_B'",
                    [generation],
                )
                assert (
                    workspace.market.execute("SELECT * FROM market_generations").fetchall()
                    == before
                )
                assert workspace.market.execute("SELECT count(*) FROM prices").fetchall() == count
        return result

    monkeypatch.setattr(case.module, "run_document", changed)
    _assert_outcome(case, surface, capsys, mutate=mutate)


def _transform_run(request: pytest.FixtureRequest, root: Path, kind: str) -> tuple[RunCase, Path]:
    body = request.getfixturevalue("copied_request")
    home = root / "home"
    with open_workspace(home, writable=True, strategy_write=True) as workspace:
        if kind == "proxy":
            proxy_recipe(workspace, root, body)
            dataset = "proxy"
        else:
            second_recipe(workspace, root, body)
            # Keep the original signal generation only inside the derived definition.
            # A direct price binding must not accidentally catch this mutation for us.
            alternate_prices(workspace, root, body, "signal_prices", price_rows(signal=True))
            assert all(binding["ref_id"] != "signal" for binding in body["bindings"])
            dataset = "signal"
        digest = workspace.state.execute(
            "SELECT transform_hash FROM dataset_versions WHERE dataset_id=?", (dataset,)
        ).fetchone()[0]
    _installed(home)
    return (
        RunCase(home, _write(root, "auxiliary-run.json", body), "strict"),
        load_paths(home).raw / digest[:2] / digest,
    )


@pytest.mark.parametrize("surface", ["api", "cli"])
@pytest.mark.parametrize("mutate", [False, True])
@pytest.mark.parametrize("kind", ["proxy", "derived"])
def test_changed_proxy_transform_must_not_commit(  # noqa: PLR0913, PLR0917 -- both specialized inputs and CLI/API controls
    request: pytest.FixtureRequest,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    surface: str,
    kind: str,
    *,
    mutate: bool,
) -> None:
    case, retained = _transform_run(request, tmp_path, kind)
    genuine = case.module.run_document

    def changed(raw: bytes, digest: str) -> Document:
        response = genuine(raw, digest)
        if mutate:
            retained.chmod(0o600)
            retained.write_bytes(b"{}")
        return response

    monkeypatch.setattr(case.module, "run_document", changed)
    _assert_outcome(case, surface, capsys, mutate=mutate)


def _counted_in_final_admission(
    monkeypatch: pytest.MonkeyPatch, module: object, name: str, key: Callable[..., object]
) -> Counter[object]:
    """Count calls of ``module.name`` made while the final admission verifies the inputs."""
    counts: Counter[object] = Counter()
    final = [False]
    genuine = getattr(module, name)

    def counted(*args: object, **kwargs: object) -> object:
        if final[0]:
            counts[key(*args)] += 1
        return genuine(*args, **kwargs)

    admission = run_inputs.verify_run_inputs

    def verifying(workspace: Workspace, raw: bytes, *, budget: ComputeBudget) -> None:
        final[0] = True
        try:
            admission(workspace, raw, budget=budget)
        finally:
            final[0] = False

    monkeypatch.setattr(module, name, counted)
    monkeypatch.setattr(run_inputs, "verify_run_inputs", verifying)
    return counts


def test_final_admission_rehashes_each_pinned_generation_once(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = request.getfixturevalue("copied_request")
    home = tmp_path / "home"
    with open_workspace(home, writable=True) as workspace:
        headed(workspace, body, recorded=True)
    heads = [binding["hash"] for binding in body["bindings"] if binding["ref_kind"] == "heads"]
    # Signal and execution prices bind one head binding, so its generation is pinned twice.
    assert len(heads) > len(set(heads))
    pinned = {
        pin["generation_id"]
        for ref in body["refs"]
        if ref["ref_kind"] == "heads"
        for pin in ref["pin"]["pins"]
    }
    case = RunCase(home, _write(tmp_path, "head-run.json", body), "strict")
    _installed(home)
    rehashed = _counted_in_final_admission(
        monkeypatch,
        bulk_generation,
        "_verify_rows",
        lambda _, chain, index, __: chain[index]["generation_id"],
    )
    assert case.execute()["run"]["status"] == "SUCCESS"
    assert pinned <= set(rehashed)
    assert set(rehashed.values()) == {1}


@pytest.fixture
def shared_panel(
    tmp_path_factory: pytest.TempPathFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, Document, Document, Document]:
    """The composed installation with its open and close observations read from one panel."""
    monkeypatch.setattr(time, "time_ns", lambda: CLOCK_NS)
    shared: Document = {}

    def one_panel(workspace: Workspace, root: Path, name: str, role: str) -> Document:
        if not shared:
            retained = _spec(
                workspace,
                root / "shared-panel.sqlite3",
                [{**_source_row(), "record_id": "panel-0", "revision_id": "pr-0"}],
            )
            shared.update(json.loads(retained.read_bytes())["source"])
        return _panel(workspace, root, name, role, {"changes": {"observed_source": dict(shared)}})

    def build(root: Path) -> list[Document]:
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(composition, "_panel", one_panel)
            return _build_composed(root)

    base, offense, defense = copy_template(
        "research-shared-panel", tmp_path_factory, tmp_path, CLOCK_NS, build
    )
    return tmp_path / "home", base, offense, defense


@pytest.mark.parametrize("mutate", [False, True])
def test_final_admission_digests_a_shared_observation_panel_once(
    shared_panel: tuple[Path, Document, Document, Document],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    mutate: bool,
) -> None:
    home, base, offense, defense = shared_panel
    body = _composition(base, offense, defense)
    assert len(body["observations"]) > 1
    case = RunCase(home, _write(tmp_path, "panel-run.json", body), "declared")
    _installed(home)
    resolved = _counted_in_final_admission(
        monkeypatch, research_inputs, "resolve_source", lambda _, pin: pin
    )
    genuine = case.module.run_document

    def changed(raw: bytes, digest: str) -> Document:
        result = genuine(raw, digest)
        if mutate:
            with open_workspace(home) as workspace:
                target = source_library.list_tables(workspace, "shared-panel")[0]["target"]
                entry = source_library.source_entry(workspace, "shared-panel")
                assert entry is not None
                store = source_library.schema.connections(workspace)[str(entry["store"])]
                path = store.execute("PRAGMA database_list").fetchall()[0][2]
            with closing(sqlite3.connect(path)) as connection:
                connection.execute(f'UPDATE "{target}" SET close=close+1')  # noqa: S608 -- test-owned table
                connection.commit()
        return result

    monkeypatch.setattr(case.module, "run_document", changed)
    if mutate:
        with pytest.raises(ValueError, match="source table content"):
            case.execute()
    else:
        assert case.execute()["run"]["status"] == "SUCCESS"
    # Both observations name the same upstream pin, which is resolved once, not per pin.
    assert len(resolved) == 1
    assert isinstance(next(iter(resolved)), SourcePin)
    assert list(resolved.values()) == [1]
    with open_workspace(home) as workspace:
        assert [row[0] for row in workspace.state.execute("SELECT status FROM runs")] == [
            "FAILED" if mutate else "SUCCESS"
        ]
