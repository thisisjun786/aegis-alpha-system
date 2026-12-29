"""Deterministic file shards: complete, disjoint, balanced and stable across runners."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests import sharding
from tests.sharding import (
    WEIGHTS,
    estimates,
    load_weights,
    main,
    merge,
    parse_shard,
    partition,
    select,
)

pytestmark = pytest.mark.macos_core

_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(("value", "expected"), [("1/1", (1, 1)), ("2/4", (2, 4))])
def test_shard_selector_is_one_based(value: str, expected: tuple[int, int]) -> None:
    assert parse_shard(value) == expected


@pytest.mark.parametrize("value", ["", "0/4", "5/4", "1/0", "2", "1/4/2", " 1/4", "01/4"])
def test_malformed_shard_selector_is_refused(value: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        parse_shard(value)


def test_partition_is_complete_disjoint_and_independent_of_input_order() -> None:
    counts = {
        f"tests/x/test_{name}.py": size for name, size in zip("abcdefgh", range(1, 9), strict=True)
    }
    weights = {"tests/x/test_a.py": 9000, "tests/x/test_b.py": 0}
    shards = partition(counts, weights, 3)
    files = [name for shard in shards for name in shard]
    assert sorted(files) == sorted(counts)
    assert len(files) == len(set(files))
    assert partition(dict(reversed(counts.items())), weights, 3) == shards


def test_measured_weight_wins_and_unknown_files_use_the_measured_rate() -> None:
    counts = {"tests/a/test_slow.py": 2, "tests/a/test_new.py": 4, "tests/a/test_fast.py": 8}
    weights = {"tests/a/test_slow.py": 8000, "tests/a/test_fast.py": 2000}
    assert estimates(counts, weights) == {
        "tests/a/test_slow.py": 8000,
        "tests/a/test_new.py": 4 * (10000 // 10),
        "tests/a/test_fast.py": 2000,
    }
    # One heavy file is balanced against many light ones rather than by test count.
    assert partition(counts, weights, 2) == [
        ["tests/a/test_slow.py"],
        ["tests/a/test_fast.py", "tests/a/test_new.py"],
    ]


@pytest.mark.parametrize("count", range(1, 7))
def test_selected_shards_cover_every_file_exactly_once(count: int) -> None:
    # Uneven sizes, partial weights and more shards than some directories have files.
    counts = {f"tests/d{index % 3}/test_{index:02d}.py": index % 7 + 1 for index in range(17)}
    weights = {name: (index * 1300) % 9000 for index, name in enumerate(counts) if index % 2}
    nodeids = [f"{name}::test_{case}" for name, size in counts.items() for case in range(size)]
    shards = [select(nodeids, weights, index, count) for index in range(1, count + 1)]
    assert frozenset().union(*shards) == frozenset(counts)
    for left in range(count):
        for right in range(left + 1, count):
            assert not shards[left] & shards[right], (left + 1, right + 1)


def test_more_shards_than_files_leaves_empty_shards() -> None:
    shards = partition({"tests/test_only.py": 3}, {}, 3)
    assert shards == [["tests/test_only.py"], [], []]
    assert select(["tests/test_only.py::test_x"], {}, 2, 3) == frozenset()


def test_serial_group_is_one_shard_unit() -> None:
    nodeids = [
        "tests/test_a.py::test_one@lease",
        "tests/test_b.py::test_two@lease",
        "tests/test_c.py::test_three",
    ]
    weights = {nodeid.split("::")[0]: 1000 for nodeid in nodeids}
    shards = [select(nodeids, weights, index, 2) for index in (1, 2)]
    assert {"tests/test_a.py", "tests/test_b.py"} in shards
    assert frozenset().union(*shards) == frozenset(weights)


def test_parallel_shards_balance_wall_time_instead_of_summed_seconds() -> None:
    # With two workers a 10-second file holds its runner for 10 s while two 6-second files
    # finish in 6 s side by side on the other runner.
    weights = dict(zip("abc", (10, 6, 6), strict=True))
    counts = dict.fromkeys(weights, 1)
    assert partition(counts, weights, 2, workers=2) == [["a"], ["b", "c"]]


def test_the_runner_of_the_longest_file_also_takes_work_below_its_bound() -> None:
    # The 10-second file sets the 10 s bound; its runner's idle worker takes a file too
    # instead of leaving the other runner all the rest.
    weights = dict(zip("abcde", (10, 4, 4, 4, 4), strict=True))
    counts = dict.fromkeys(weights, 1)
    assert partition(counts, weights, 2, workers=2) == [["a", "e"], ["b", "c", "d"]]


def test_overlapping_groups_keep_every_file_whole() -> None:
    nodeids = [
        "tests/test_a.py::test_one@first",
        "tests/test_b.py::test_two@first",
        "tests/test_b.py::test_three@second",
        "tests/test_c.py::test_four@second",
        "tests/test_c.py::test_five",
        "tests/test_d.py::test_six[email@example]",
    ]
    shards = [select(nodeids, {}, index, 3, workers=4) for index in (1, 2, 3)]
    assert {"tests/test_a.py", "tests/test_b.py", "tests/test_c.py"} in shards
    assert sorted(name for shard in shards for name in shard) == [
        "tests/test_a.py",
        "tests/test_b.py",
        "tests/test_c.py",
        "tests/test_d.py",
    ]
    assert select(reversed(nodeids), {}, 1, 3, workers=4) == shards[0]


@pytest.mark.parametrize(("count", "workers"), [(0, 1), (1, 0), (1, -1)])
def test_partition_refuses_nonpositive_capacity(count: int, workers: int) -> None:
    with pytest.raises(ValueError, match="must be positive"):
        partition({}, {}, count, workers=workers)


@pytest.mark.parametrize("workers", [0, 2])
def test_marked_files_stay_together_in_collected_shards(tmp_path: Path, workers: int) -> None:
    (tmp_path / "pytest.ini").write_text("[pytest]\n")
    for name, mark in (
        ("a", 'pytestmark = pytest.mark.xdist_group("lease")'),
        ("b", 'pytestmark = pytest.mark.xdist_group(name="lease")'),
        ("c", ""),
    ):
        (tmp_path / f"test_{name}.py").write_text(
            f"import pytest\n{mark}\n\ndef test_one():\n    pass\n"
        )
    environment = {key: value for key, value in os.environ.items() if key != "PYTEST_ADDOPTS"}
    environment["PYTHONPATH"] = str(_ROOT)
    shards = []
    for index in (1, 2, 3):
        result = subprocess.run(  # noqa: S603 -- generated tests, fixed interpreter
            [
                sys.executable,
                "-m",
                "pytest",
                "--collect-only",
                "-q",
                "-p",
                "no:cacheprovider",
                "-p",
                "tests.scheduling",
                "-p",
                "tests.sharding",
                "-n",
                str(workers),
                "--dist",
                "loadgroup",
                "--test-shard",
                f"{index}/3",
            ],
            cwd=tmp_path,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        shards.append({line for line in result.stdout.splitlines() if "::" in line})
    assert {"test_a.py::test_one", "test_b.py::test_one"} in shards
    assert sorted(nodeid for shard in shards for nodeid in shard) == [
        "test_a.py::test_one",
        "test_b.py::test_one",
        "test_c.py::test_one",
    ]


@pytest.mark.parametrize(
    "table",
    [[], {"tests/test_a.py": -1}, {"tests/test_a.py": True}, {"src/a.py": 1}, {"tests/a": 1}],
)
def test_weight_table_shape_is_validated(tmp_path: Path, table: object) -> None:
    path = tmp_path / "weights.json"
    path.write_text(json.dumps(table))
    with pytest.raises((TypeError, ValueError)):
        load_weights(path)


def test_checked_in_weight_table_loads() -> None:
    # Keys for removed or renamed files are ignored: only collected files are weighed.
    assert load_weights(WEIGHTS)


def test_platform_weights_fall_back_only_for_implicit_reads(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    default = tmp_path / "shard_weights.json"
    darwin = tmp_path / "shard_weights.darwin.json"
    monkeypatch.setattr(sharding, "WEIGHTS", default)
    monkeypatch.setattr(sys, "platform", "darwin")
    default.write_text('{"tests/test_a.py": 1}')
    assert load_weights() == {"tests/test_a.py": 1000}
    with pytest.raises(FileNotFoundError):
        load_weights(darwin)
    darwin.write_text('{"tests/test_a.py": 2}')
    assert load_weights() == {"tests/test_a.py": 2000}
    assert load_weights(default) == {"tests/test_a.py": 1000}
    monkeypatch.setattr(sys, "platform", "linux")
    assert load_weights() == {"tests/test_a.py": 1000}


def test_merge_platform_targets_and_output_override(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    default = tmp_path / "shard_weights.json"
    darwin = tmp_path / "shard_weights.darwin.json"
    shard = tmp_path / "durations.json"
    custom = tmp_path / "custom.json"
    monkeypatch.setattr(sharding, "WEIGHTS", default)
    monkeypatch.setattr(sys, "platform", "darwin")
    shard.write_text('{"tests/test_a.py": 1}')
    assert main(["merge", "--platform", "linux", str(shard)]) == 0
    assert load_weights(default) == {"tests/test_a.py": 1000}
    monkeypatch.setattr(sys, "platform", "linux")
    shard.write_text('{"tests/test_a.py": 2}')
    assert main(["merge", "--platform", "darwin", str(shard)]) == 0
    assert load_weights(darwin) == {"tests/test_a.py": 2000}
    shard.write_text('{"tests/test_a.py": 3}')
    assert main(["merge", "--platform", "darwin", "--output", str(custom), str(shard)]) == 0
    assert load_weights(custom) == {"tests/test_a.py": 3000}
    assert load_weights(darwin) == {"tests/test_a.py": 2000}
    assert load_weights(default) == {"tests/test_a.py": 1000}


def _collect(*arguments: str) -> list[str]:
    environment = {key: value for key, value in os.environ.items() if key != "PYTEST_ADDOPTS"}
    result = subprocess.run(  # noqa: S603 -- fixed pytest argv against this checkout
        [
            sys.executable,
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "-p",
            "no:cacheprovider",
            "-m",
            "not database",
            "tests/engine",
            "tests/identity",
            "tests/metadata",
            *arguments,
        ],
        cwd=_ROOT,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return [line for line in result.stdout.splitlines() if "::" in line]


def test_collected_shards_reassemble_the_unsharded_selection() -> None:
    everything = _collect()
    shards = [_collect("--test-shard", f"{index}/3") for index in (1, 2, 3)]
    assert sorted(nodeid for shard in shards for nodeid in shard) == sorted(everything)
    files = [{nodeid.split("::", 1)[0] for nodeid in shard} for shard in shards]
    assert sum(len(shard) for shard in files) == len(set().union(*files))


@pytest.mark.parametrize(
    ("arguments", "status"), [(("--test-shard", "2/2"), 0), (("-k", "nothing_matches_this"), 5)]
)
def test_empty_shard_passes_but_an_empty_selection_does_not(
    tmp_path: Path, arguments: tuple[str, ...], status: int
) -> None:
    environment = {key: value for key, value in os.environ.items() if key != "PYTEST_ADDOPTS"}
    result = subprocess.run(  # noqa: S603 -- fixed pytest argv against this checkout
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            f"--basetemp={tmp_path / 'inner'}",
            "tests/engine/test_bundle.py",
            *arguments,
        ],
        cwd=_ROOT,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == status, result.stdout + result.stderr


@pytest.mark.parametrize("via", ["argv", "PYTEST_ADDOPTS"])
def test_durations_are_recorded_in_the_weight_format(tmp_path: Path, via: str) -> None:
    # CI passes the option through PYTEST_ADDOPTS so the lane script stays unchanged.
    out = tmp_path / "durations.json"
    environment = {key: value for key, value in os.environ.items() if key != "PYTEST_ADDOPTS"}
    option = ["--test-durations-out", str(out)]
    if via == "PYTEST_ADDOPTS":
        environment["PYTEST_ADDOPTS"] = f"--test-durations-out={out}"
        option = []
    result = subprocess.run(  # noqa: S603 -- fixed pytest argv against this checkout
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            f"--basetemp={tmp_path / 'inner'}",
            *option,
            "tests/engine/test_bundle.py",
        ],
        cwd=_ROOT,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert list(load_weights(out)) == ["tests/engine/test_bundle.py"]


def test_shard_durations_merge_into_the_weight_table(tmp_path: Path) -> None:
    first, second, out = (
        tmp_path / "durations-1.json",
        tmp_path / "durations-2.json",
        tmp_path / "w.json",
    )
    first.write_text(json.dumps({"tests/b/test_b.py": 2.25, "tests/a/test_a.py": 0}))
    second.write_text(json.dumps({"tests/c/test_c.py": 61.04}))
    assert main(["merge", "--out", str(out), str(first), str(second)]) == 0
    assert out.read_text() == (
        '{\n  "tests/a/test_a.py": 0,\n  "tests/b/test_b.py": 2.2,\n'
        '  "tests/c/test_c.py": 61.0\n}\n'
    )
    assert load_weights(out) == {
        "tests/a/test_a.py": 0,
        "tests/b/test_b.py": 2200,
        "tests/c/test_c.py": 61000,
    }


def test_merge_takes_the_median_of_a_file_measured_by_several_runs(tmp_path: Path) -> None:
    # Every shard runs on its own runner; the median keeps one slow runner out of the table.
    runs = [tmp_path / f"run-{index}.json" for index in range(3)]
    for path, seconds in zip(runs, (1.0, 9.0, 2.0), strict=True):
        path.write_text(json.dumps({"tests/a/test_a.py": seconds}))
    (tmp_path / "other.json").write_text(json.dumps({"tests/b/test_b.py": 4.0}))
    assert merge([*runs, tmp_path / "other.json"]) == {
        "tests/a/test_a.py": 2.0,
        "tests/b/test_b.py": 4.0,
    }


def test_merge_prefers_runs_where_a_file_shared_its_runner(tmp_path: Path) -> None:
    # A shard of one file had the runner to itself; it ran faster than it would beside others.
    alone, shared = tmp_path / "alone.json", tmp_path / "shared.json"
    alone.write_text(json.dumps({"tests/a/test_a.py": 1.0}))
    shared.write_text(json.dumps({"tests/a/test_a.py": 3.0, "tests/b/test_b.py": 1.0}))
    assert merge([alone, shared]) == {"tests/a/test_a.py": 3.0, "tests/b/test_b.py": 1.0}
    assert merge([alone]) == {"tests/a/test_a.py": 1.0}


def test_merge_validates_each_input(tmp_path: Path) -> None:
    bad = tmp_path / "durations-1.json"
    bad.write_text(json.dumps({"src/a.py": 1.0}))
    with pytest.raises(ValueError, match="test file path"):
        merge([bad])


def test_merge_refuses_to_drop_the_weight_of_a_file_that_still_exists(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # A shard that wrote or uploaded nothing must not erase measured weights; a weighed file
    # that was deleted or renamed leaves the table.
    out, shard = tmp_path / "weights.json", tmp_path / "durations-1.json"
    original = '{\n  "tests/engine/test_bundle.py": 3.0,\n  "tests/gone/test_removed.py": 9.0\n}\n'
    out.write_text(original)
    shard.write_text(json.dumps({"tests/a/test_new.py": 1.0}))
    with pytest.raises(SystemExit) as refused:
        main(["merge", "--out", str(out), str(shard)])
    assert refused.value.code
    assert "such as tests/engine/test_bundle.py" in capsys.readouterr().err
    assert out.read_text() == original
    shard.write_text(json.dumps({"tests/engine/test_bundle.py": 4.0, "tests/a/test_new.py": 1.0}))
    assert main(["merge", "--out", str(out), str(shard)]) == 0
    assert load_weights(out) == {"tests/a/test_new.py": 1000, "tests/engine/test_bundle.py": 4000}


def test_merge_drops_a_weighed_file_the_lane_no_longer_selects(tmp_path: Path) -> None:
    # A file whose tests are all database-marked still exists but is never measured by the
    # database-free lane again, so it must not block every later refresh.
    database_only = "tests/metadata/test_migrations.py"
    assert (_ROOT / database_only).exists()
    out, shard = tmp_path / "weights.json", tmp_path / "durations-1.json"
    out.write_text(json.dumps({database_only: 5.0, "tests/engine/test_bundle.py": 3.0}))
    shard.write_text(json.dumps({"tests/engine/test_bundle.py": 4.0}))
    assert main(["merge", "--out", str(out), str(shard)]) == 0
    assert load_weights(out) == {"tests/engine/test_bundle.py": 4000}


def _run_on_workers(tmp_path: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    environment = {key: value for key, value in os.environ.items() if key != "PYTEST_ADDOPTS"}
    return subprocess.run(  # noqa: S603 -- fixed pytest argv against this checkout
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "no:cacheprovider",
            "-n",
            "2",
            "--dist",
            "loadgroup",
            f"--basetemp={tmp_path / 'inner'}",
            *arguments,
        ],
        cwd=_ROOT,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )


@pytest.mark.parametrize(
    ("arguments", "status", "summary"),
    [
        pytest.param(("--test-shard", "1/2"), 0, "test shard 1/2: 1 files, ", id="shard"),
        pytest.param(
            ("--test-shard", "2/2"), 0, "test shard 2/2: 0 files, 0 tests", id="empty-shard"
        ),
        pytest.param(("-k", "nothing_matches_this"), 5, None, id="empty-selection"),
    ],
)
def test_shards_on_xdist_workers_keep_the_serial_exit_status_and_summary(
    tmp_path: Path, arguments: tuple[str, ...], status: int, summary: str | None
) -> None:
    # The controller never collects; the workers hand it the shard's outcome.
    result = _run_on_workers(tmp_path, "tests/engine/test_bundle.py", *arguments)
    assert result.returncode == status, result.stdout + result.stderr
    if summary is not None:
        assert summary in result.stdout


def test_xdist_controller_alone_records_every_file_duration(tmp_path: Path) -> None:
    out = tmp_path / "durations.json"
    result = _run_on_workers(
        tmp_path,
        "--test-durations-out",
        str(out),
        "tests/engine/test_bundle.py",
        "tests/engine/test_requirements.py",
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert list(load_weights(out)) == [
        "tests/engine/test_bundle.py",
        "tests/engine/test_requirements.py",
    ]
