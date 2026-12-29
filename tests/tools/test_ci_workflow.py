"""Guard required-check wiring; actionlint separately validates the complete YAML."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from tests.sharding import lane_files

PURE_EDIT = "github.event.action == 'edited' && !github.event.changes.base"
VERIFY_EVENT = "${{ !(" + PURE_EDIT + ") }}"
ROOT = Path(__file__).resolve().parents[2]


def workflow_jobs() -> dict[str, str]:
    workflow = (ROOT / ".github/workflows/ci.yml").read_text()
    sections = re.split(r"(?m)^  ([a-z][a-z-]*):\n", workflow.split("jobs:\n", 1)[1])
    return dict(zip(sections[1::2], sections[2::2], strict=True))


def test_required_gate_aggregates_all_jobs() -> None:
    body = workflow_jobs()["gate"]
    assert re.findall(r"(?m)^    name: (.*)$", body) == [
        "${{ " + PURE_EDIT + " && 'edit-noop' || github.base_ref == 'main' && 'release-gate' || "
        "github.base_ref == 'dev' && 'dev-gate' || 'stack-gate' }}"
    ]
    assert re.findall(r"(?m)^    if: (.*)$", body) == ["always()"]
    assert re.findall(r"(?m)^    needs: (.*)$", body) == [
        "[changes, style, types, tests, tests-macos, database, package, container, docs, security]",
    ]
    assert "CI_NEEDS: ${{ toJSON(needs) }}" in body
    assert "scripts.ci_gate --mode" in body
    assert "setup-python" not in body
    assert "scripts/verify" not in body


def test_independent_jobs_and_fixed_candidate() -> None:
    jobs = workflow_jobs()
    for job in (
        "style",
        "types",
        "tests",
        "tests-macos",
        "database",
        "package",
        "container",
        "docs",
        "security",
    ):
        assert re.findall(r"(?m)^    needs: (.*)$", jobs[job]) == ["changes"]
        assert "ref: ${{ github.sha }}" in jobs[job]
        assert "persist-credentials: false" in jobs[job]
        assert "head.repo.full_name" not in jobs[job]
    assert "strategy:" not in jobs["container"]
    assert "matrix:" not in jobs["container"]
    assert "run: ./scripts/verify-lane-container aas" in jobs["container"]
    assert "run: ./scripts/verify-lane-database" in jobs["database"]


def test_database_free_tests_run_as_complete_isolated_shards() -> None:
    body = workflow_jobs()["tests"]
    assert "fail-fast: false" in body
    shards = re.findall(r"(?m)^        shard: \[(.*)\]$", body)
    assert len(shards) == 1
    assert [int(value) for value in shards[0].split(",")] == list(
        range(1, len(shards[0].split(",")) + 1)
    )
    assert "AAS_TEST_SHARD: ${{ matrix.shard }}/${{ strategy.job-total }}" in body
    assert "run: ./scripts/verify-lane-test" in body
    assert "mount -t tmpfs" in body
    assert "strategy:" not in workflow_jobs()["gate"]


def test_database_free_tests_also_run_on_apple_silicon_macos() -> None:
    jobs = workflow_jobs()
    body = jobs["tests-macos"]
    assert re.findall(r"(?m)^    runs-on: (.*)$", body) == ["macos-15"]
    assert "fail-fast: false" in body
    assert "shard: ${{ fromJSON(github.base_ref == 'main' && '[1,2,3,4]' || '[1]') }}" in body
    assert "AAS_TEST_SCOPE: ${{ github.base_ref == 'main' && 'full' || 'macos-core' }}" in body
    assert "AAS_TEST_SHARD: ${{ matrix.shard }}/${{ strategy.job-total }}" in body
    assert re.search(r"(?m)^          AAS_TEST_WORKERS: [1-9][0-9]*$", body)
    assert "run: ./scripts/verify-lane-test" in body
    assert "AAS_TEST_DATABASE_URL" not in body
    # PostgreSQL regression stays Linux-only.
    assert re.findall(r"(?m)^    runs-on: (.*)$", jobs["database"]) == ["ubuntu-24.04"]


@pytest.mark.parametrize(("job", "suffix"), [("tests", ""), ("tests-macos", "macos-")])
def test_shards_publish_their_measured_durations(job: str, suffix: str) -> None:
    body = workflow_jobs()[job]
    durations = "${{ runner.temp }}/durations-${{ matrix.shard }}.json"
    assert f"PYTEST_ADDOPTS: --test-durations-out={durations}" in body
    upload = body.split("- name: Publish measured test durations\n", 1)[1]
    assert re.findall(r"(?m)^        if: (.*)$", upload) == ["always()"]
    assert re.search(r"(?m)^        uses: actions/upload-artifact@[0-9a-f]{40} # v", upload)
    assert "name: test-durations-" + suffix + "${{ matrix.shard }}" in upload
    assert f"path: {durations}" in upload
    assert re.search(r"(?m)^          retention-days: [0-9]+$", upload)


def test_body_edits_run_in_their_own_group_without_cancelling_the_push_run() -> None:
    text = (ROOT / ".github/workflows/ci.yml").read_text()
    concurrency = text.split("\nconcurrency:\n", 1)[1].split("\n\n", 1)[0]
    assert re.findall(r"(?m)^  group: (.*)$", concurrency) == [
        (
            "aas-ci-${{ github.event.pull_request.number }}"
            "${{ github.event.action == 'edited' && !github.event.changes.base && '-edit' || '' }}"
        )
    ]
    assert "  cancel-in-progress: true" in concurrency
    jobs = workflow_jobs()
    assert re.findall(r"(?m)^    if: (.*)$", jobs["changes"]) == [VERIFY_EVENT]
    # Neither checkout nor aggregation should run on the always-scheduled edit-noop.
    steps = jobs["gate"].split("    steps:\n")[1].split("      - ")[1:]
    assert steps
    for step in steps:
        assert re.findall(r"(?m)^        if: (.*)$", step) == [VERIFY_EVENT]
    for name, body in jobs.items():
        if name not in {"changes", "gate"}:
            assert re.findall(r"(?m)^    if: (.*)$", body)[0].startswith("needs.changes.outputs")


def test_events_and_permissions_do_not_bypass_required_checks() -> None:
    text = (ROOT / ".github/workflows/ci.yml").read_text()
    assert "branches:" not in text
    assert "types: [opened, reopened, synchronize, edited]" in text
    assert "self-hosted" not in text
    assert "contents: read" in text
    assert "pull_request_target" not in text
    assert "paths:" not in text
    assert "paths-ignore:" not in text
    assert "continue-on-error" not in text
    assert "secrets:" not in text
    assert "LDG/" not in text


def test_only_same_numeric_repository_dev_can_promote() -> None:
    body = workflow_jobs()["changes"]
    assert "github.base_ref == 'main'" in body
    assert "github.head_ref != 'dev'" in body
    assert (
        "github.event.pull_request.head.repo.id != github.event.pull_request.base.repo.id" in body
    )
    assert "scripts/verify-secrets" in workflow_jobs()["security"]
    assert "scripts.ci_security" in workflow_jobs()["security"]
    assert "scripts.ci_public" in workflow_jobs()["security"]


def test_dependabot_tracks_only_actions_and_root_python_lock() -> None:
    text = (ROOT / ".github/dependabot.yml").read_text()
    assert re.findall(r"(?m)^  - package-ecosystem: (.*)$", text) == ["github-actions", "uv"]
    assert re.findall(r"(?m)^    directory: (.*)$", text) == ["/", "/"]
    assert re.findall(r"(?m)^    target-branch: (.*)$", text) == ["dev", "dev"]

    assert re.findall(r"(?m)^      day: (.*)$", text) == ["tuesday", "wednesday"]
    assert re.findall(r"(?m)^      time: (.*)$", text) == ['"09:00"', '"09:00"']
    assert re.findall(r"(?m)^      timezone: (.*)$", text) == ["Asia/Seoul", "Asia/Seoul"]
    assert re.findall(r"(?m)^    open-pull-requests-limit: (.*)$", text) == ["1", "3"]
    assert 'actions:\n        patterns: ["*"]' in text
    assert 'dev-tools:\n        patterns: ["ruff", "ty", "pytest*"]' in text


def test_external_actions_have_reviewable_pins() -> None:
    for path in (ROOT / ".github").rglob("*.y*ml"):
        for action in re.findall(r"(?m)^\s*(?:- )?uses: (.*)$", path.read_text()):
            if not action.startswith("./"):
                assert re.fullmatch(r"[^@ ]+@[0-9a-f]{40} # v\d+.*", action), (path, action)
    assert "run: ./scripts/verify-workflows" in workflow_jobs()["style"]
    assert '"$tool_dir/zizmor" --offline' in (ROOT / "scripts/verify-workflows").read_text()


def test_platform_specific_files_have_runnable_macos_core_tests() -> None:
    # This file only inspects CI configuration and names darwin in the guard itself.
    ci_text_only = {"tests/tools/test_ci_workflow.py"}
    platform_files = {
        path.relative_to(ROOT).as_posix()
        for path in (ROOT / "tests").rglob("test_*.py")
        if re.search(r"sys\.platform|darwin", path.read_text(), re.IGNORECASE)
    }
    # The platform switch in the shared lock observer runs through both CLI modules.
    required = (platform_files - ci_text_only) | {
        "tests/application/test_data_cli_inputs.py",
        "tests/application/test_data_cli_registration.py",
    }
    assert lane_files(required, selection="macos_core and not database") == required
