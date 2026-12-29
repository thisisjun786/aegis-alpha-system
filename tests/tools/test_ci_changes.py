from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts import ci_changes


@pytest.mark.parametrize(
    ("paths", "expected", "images"),
    [
        (["POLICY.md", "devlog/_plan/260907_ci/010_plan.md"], {"docs"}, []),
        (["README.md"], {"docs", "package"}, []),
        (
            ["src/aegis_alpha/application/cli.py"],
            {"docs", "style", "types", "tests", "tests-macos", "package"},
            [],
        ),
        (
            ["tests/data/test_api.py", "AGENTS.md"],
            {"docs", "style", "types", "tests", "tests-macos", "package", "database"},
            [],
        ),
        (
            ["examples/request.json"],
            {"docs", "style", "types", "tests", "tests-macos", "package", "container"},
            ["aas"],
        ),
        (
            ["new-subsystem/schema.sql"],
            {"docs", "style", "types", "tests", "tests-macos", "package", "container", "database"},
            ["aas"],
        ),
        (
            ["dev-notes/archive/evidence/input.json"],
            {"docs", "style", "types", "tests", "tests-macos", "package", "container", "database"},
            ["aas"],
        ),
        (
            ["dev-notes/archive/evidence/contract.md"],
            {"docs", "style", "types", "tests", "tests-macos", "package", "container", "database"},
            ["aas"],
        ),
        (
            ["scripts/verify", "POLICY.md"],
            {"docs", "style", "types", "tests", "tests-macos", "package", "container", "database"},
            ["aas"],
        ),
        (
            [],
            {"docs", "style", "types", "tests", "tests-macos", "package", "container", "database"},
            ["aas"],
        ),
    ],
)
def test_selection(paths: list[str], expected: set[str], images: list[str]) -> None:
    jobs, selected_images = ci_changes.select_jobs(paths)
    assert {job for job, flag in jobs.items() if flag} == expected | {"security"}
    assert selected_images == images


@pytest.mark.parametrize(
    "path",
    [
        ".design-map/map.json",
        ".design-map/decisions.json",
        ".design-map/POLICY.md",
        ".design-map/evidence/source.json",
    ],
)
def test_design_map_documents_are_prose(path: str) -> None:
    jobs, images = ci_changes.select_jobs([path])
    assert {job for job, flag in jobs.items() if flag} == {"docs", "security"}
    assert images == []


@pytest.mark.parametrize(
    "path",
    [
        ".design-map/tool.py",
        ".design-map/evidence/run.sh",
        ".design-map/map.json.mjs",
        ".design-map",
        ".design-mapper/map.json",
        "config/map.json",
        "scripts/verify-design-map",
    ],
)
def test_other_files_near_the_design_map_select_full_coverage(path: str) -> None:
    jobs, images = ci_changes.select_jobs([path])
    assert all(jobs.values())
    assert images == ["aas"]


def test_full_run_never_uses_docs_shortcut() -> None:
    jobs, images = ci_changes.select_jobs(["POLICY.md"], full=True)
    assert all(jobs.values())
    assert images == ["aas"]
    _, shared_images = ci_changes.select_jobs(["src/aegis_alpha/data/contracts.py"], full=True)
    assert shared_images == ["aas"]


def test_archive_edits_do_not_receive_prose_only_coverage() -> None:
    jobs, images = ci_changes.select_jobs(["dev-notes/archive/old.md"])
    assert all(jobs.values())
    assert images == ["aas"]


def commit(root: Path) -> str:
    ci_changes.git("add", ".", root=root)
    ci_changes.git(
        "-c",
        "user.name=CI",
        "-c",
        "user.email=ci@example.invalid",
        "commit",
        "-qm",
        "fixture",
        root=root,
    )
    return ci_changes.git("rev-parse", "HEAD", root=root).decode().strip()


def test_rename_delete_and_newline_paths_are_preserved(tmp_path: Path) -> None:
    ci_changes.git("init", "-q", root=tmp_path)
    (tmp_path / "schema.py").write_text("schema = 1\n")
    (tmp_path / "deleted.py").write_text("old = 1\n")
    base = commit(tmp_path)
    (tmp_path / "schema.py").rename(tmp_path / "POLICY.md")
    (tmp_path / "deleted.py").unlink()
    (tmp_path / "new\nfile.py").write_text("new = 1\n")
    head = commit(tmp_path)
    assert ci_changes.changed_paths(base, head, root=tmp_path) == [
        "POLICY.md",
        "deleted.py",
        "new\nfile.py",
        "schema.py",
    ]


@pytest.mark.parametrize(
    "raw", [b"M\0", b"R100\0one\0", b"M\0../outside\0", b"U\0path\0", b"M\0file"]
)
def test_malformed_diff_fails(monkeypatch: pytest.MonkeyPatch, raw: bytes) -> None:
    monkeypatch.setattr(ci_changes, "git", lambda *_args, **_kwargs: raw)
    with pytest.raises(ValueError, match=r"diff|path"):
        ci_changes.changed_paths("a" * 40, "b" * 40)


def test_missing_history_fails(tmp_path: Path) -> None:
    ci_changes.git("init", "-q", root=tmp_path)
    with pytest.raises(ci_changes.subprocess.CalledProcessError):
        ci_changes.changed_paths("a" * 40, "b" * 40, root=tmp_path)


def test_candidate_and_outputs_bind_both_parents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ci_changes.git("init", "-q", root=tmp_path)
    (tmp_path / "POLICY.md").write_text("# Policy\n")
    base = commit(tmp_path)
    (tmp_path / "POLICY.md").write_text("# Policy\n\nUpdated.\n")
    head = commit(tmp_path)
    ci_changes.git("checkout", "--detach", base, root=tmp_path)
    ci_changes.git(
        "-c",
        "user.name=CI",
        "-c",
        "user.email=ci@example.invalid",
        "merge",
        "--no-ff",
        "-m",
        "candidate",
        head,
        root=tmp_path,
    )
    candidate = ci_changes.git("rev-parse", "HEAD", root=tmp_path).decode().strip()
    monkeypatch.chdir(tmp_path)
    result = ci_changes.selection(base, head, candidate)
    assert result["mode"] == "pull-request"
    assert result["base"] == base
    assert result["head"] == head
    assert result["candidate"] == candidate
    assert result["tree"] == ci_changes.git("rev-parse", "HEAD^{tree}").decode().strip()
    jobs = json.loads(json.dumps(result))["jobs"]
    assert jobs["tests"] is False
    assert jobs["tests-macos"] is False
    with pytest.raises(ValueError, match="parents"):
        ci_changes.selection(head, base, candidate)
    with pytest.raises(ValueError, match="parents"):
        ci_changes.selection(base, head, head)
    # A pull request cannot pass off a single commit as its merge candidate.
    with pytest.raises(ValueError, match="parents"):
        ci_changes.selection(candidate, candidate, candidate)


def test_full_run_binds_one_checked_out_commit_and_selects_every_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ci_changes.git("init", "-q", root=tmp_path)
    (tmp_path / "POLICY.md").write_text("# Policy\n")
    first = commit(tmp_path)
    (tmp_path / "POLICY.md").write_text("# Policy\n\nUpdated.\n")
    head = commit(tmp_path)
    monkeypatch.chdir(tmp_path)
    result = ci_changes.selection(head, head, head, full=True)
    assert result["mode"] == "full"
    assert result["candidate"] == head
    jobs = result["jobs"]
    assert isinstance(jobs, dict)
    assert all(jobs.values())
    assert result["images"] == ["aas"]
    with pytest.raises(ValueError, match="exactly one commit"):
        ci_changes.selection(first, head, head, full=True)
    with pytest.raises(ValueError, match="checkout differs"):
        ci_changes.selection(first, first, first, full=True)


@pytest.mark.parametrize(
    "path", ["src/aegis_alpha/engine/bundle.py", "tests/engine/test_bundle.py"]
)
def test_engine_gets_app_scope(path: str) -> None:
    jobs, images = ci_changes.select_jobs([path])
    assert {name for name, enabled in jobs.items() if enabled} == {
        "docs",
        "security",
        "style",
        "types",
        "tests",
        "tests-macos",
        "package",
    }
    assert images == []
