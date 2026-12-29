"""xdist runs every file whole on one worker and every declared serial group on one worker."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

import pytest

from aegis_alpha.data.qveris_store import QverisStore
from tests.scheduling import scope_of
from tests.serial import QVERIS_LEASE_GROUP
from tests.sharding import load_weights

pytestmark = pytest.mark.macos_core

_ROOT = Path(__file__).resolve().parents[2]
# Synthetic files only: a probe over real test files would take their host-wide resources
# (the Qveris account lease) while the outer run's serial group may hold them.
_GROUPED = ("test_grouped_a.py", "test_grouped_b.py")
_WHOLE = ("test_whole_a.py", "test_whole_b.py")
_TESTS_PER_FILE = 8
_PASSED = re.compile(r"^\[(gw\d+)\] \[[ \d]+%\] PASSED (\S+)", re.MULTILINE)


def _cases(count: int) -> str:
    return "".join(f"\n\ndef test_{index}() -> None:\n    pass\n" for index in range(count))


def _run_probe(
    probe: Path, workers: int, *files: str, returncode: int = 0
) -> list[tuple[str, str]]:
    """(worker, node ID) of each passed test, in the order the run reported them."""
    (probe / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    environment = {key: value for key, value in os.environ.items() if key != "PYTEST_ADDOPTS"}
    environment["PYTHONPATH"] = os.pathsep.join(
        filter(None, (os.fspath(_ROOT), environment.get("PYTHONPATH")))
    )
    result = subprocess.run(  # noqa: S603 -- fixed pytest argv against generated files
        [
            sys.executable,
            "-m",
            "pytest",
            "-v",
            "-c",
            "pytest.ini",
            f"--rootdir={probe}",
            "--import-mode=importlib",
            "-p",
            "no:cacheprovider",
            "-p",
            "tests.scheduling",
            "-n",
            str(workers),
            "--dist",
            "loadgroup",
            f"--basetemp={probe.parent / 'inner'}",
            *files,
        ],
        cwd=probe,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == returncode, result.stdout + result.stderr
    return _PASSED.findall(result.stdout)


@pytest.mark.parametrize(
    ("nodeid", "scope"),
    [
        ("tests/a/test_x.py::test_one", "tests/a/test_x.py"),
        ("tests/a/test_x.py::Case::test_one[p]", "tests/a/test_x.py"),
        ("tests/a/test_x.py::test_one@lease", "lease"),
        ("tests/a/test_x.py::test_one[a@b]@lease", "lease"),
        ("tests/a/test_x.py::test_one[a@b]", "tests/a/test_x.py"),
    ],
)
def test_scope_is_the_group_when_marked_and_the_file_otherwise(nodeid: str, scope: str) -> None:
    assert scope_of(nodeid) == scope


def test_workers_take_whole_files_and_whole_groups(tmp_path: Path) -> None:
    probe = tmp_path / "probe"
    probe.mkdir()
    for name in _GROUPED:
        mark = 'import pytest\n\npytestmark = pytest.mark.xdist_group("probe")\n'
        (probe / name).write_text(mark + _cases(_TESTS_PER_FILE), encoding="utf-8")
    for name in _WHOLE:
        (probe / name).write_text(_cases(_TESTS_PER_FILE), encoding="utf-8")
    nodeids = _run_probe(probe, 4, *_GROUPED, *_WHOLE)
    workers: defaultdict[str, set[str]] = defaultdict(set)
    assert len(nodeids) == _TESTS_PER_FILE * len((*_GROUPED, *_WHOLE)), nodeids
    for worker, nodeid in nodeids:
        workers[nodeid.split("::", 1)[0]].add(worker)
    assert set(workers) == {*_GROUPED, *_WHOLE}
    assert all(len(found) == 1 for found in workers.values()), workers
    assert workers[_GROUPED[0]] == workers[_GROUPED[1]]


def test_a_worker_starts_the_longest_measured_file_before_a_file_with_more_tests(
    tmp_path: Path,
) -> None:
    # xdist alone would start the file with more tests; the weight table says the other one
    # takes longer. Generated files at two weighed paths stand in for the real ones.
    heavy, light = _heaviest_and_lightest()
    probe = tmp_path / "probe"
    for name, count in ((heavy, 1), (light, _TESTS_PER_FILE)):
        (probe / name).parent.mkdir(parents=True, exist_ok=True)
        (probe / name).write_text(_cases(count), encoding="utf-8")
    nodeids = _run_probe(probe, 1, light, heavy)
    assert [nodeid.split("::", 1)[0] for _, nodeid in nodeids] == [heavy] + [light] * (
        _TESTS_PER_FILE
    )


def test_a_replacement_worker_resumes_after_a_crash_behind_a_finished_long_file(
    tmp_path: Path,
) -> None:
    # xdist requeues a crashed worker's finished units with its unfinished ones; handing the
    # replacement worker the finished long file would leave it idle and the run stuck.
    heavy, light = _heaviest_and_lightest()
    probe = tmp_path / "probe"
    for name in (heavy, light):
        (probe / name).parent.mkdir(parents=True, exist_ok=True)
    (probe / heavy).write_text(_cases(1), encoding="utf-8")
    # xdist runs the crashed test again on the replacement worker, so crash only once.
    crash = (
        "import os\nfrom pathlib import Path\n\n\ndef test_crash() -> None:\n"
        "    marker = Path(__file__).with_suffix('.crashed')\n"
        "    if not marker.exists():\n        marker.touch()\n        os._exit(1)\n"
    )
    (probe / light).write_text(crash + _cases(_TESTS_PER_FILE), encoding="utf-8")
    nodeids = _run_probe(probe, 1, light, heavy, returncode=1)
    assert [nodeid for _, nodeid in nodeids] == [f"{heavy}::test_0", f"{light}::test_crash"] + [
        f"{light}::test_{index}" for index in range(_TESTS_PER_FILE)
    ]


def _heaviest_and_lightest() -> tuple[str, str]:
    weights = load_weights()
    heavy = max(weights, key=weights.__getitem__)
    light = min(weights, key=weights.__getitem__)
    assert weights[heavy] > weights[light]
    return heavy, light


def test_a_test_outside_the_lease_group_cannot_take_the_qveris_lease(tmp_path: Path) -> None:
    # The guard refuses before the store binds, so this probe never holds the lease.
    store = QverisStore(tmp_path / "evidence", "synthetic-unmarked-account")
    with pytest.raises(pytest.fail.Exception, match=QVERIS_LEASE_GROUP), store:
        pass
    assert store.tree is None
