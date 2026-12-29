"""Whole-file xdist scheduling that keeps declared serial groups on one worker.

``--dist loadgroup`` sends every test marked ``@pytest.mark.xdist_group(name)`` to one
worker as one unit; xdist's own scheduler then spreads the unmarked tests one by one,
which would rebuild a file's module fixtures on several workers. Here the unmarked tests
are scheduled by file instead, exactly as ``--dist loadfile`` does, so a group spans the
files that share a host-wide resource and every other file still runs whole.

xdist queues these units by test count, so a long file with few tests could start last
and hold its shard past every other worker. A worker instead takes the unit with the
longest estimated time left in the queue (``tests/sharding.py`` weights).
"""

from __future__ import annotations

from functools import cached_property
from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from xdist.scheduler import LoadGroupScheduling


def scope_of(nodeid: str) -> str:
    """The group a marked test belongs to, else the test's file."""
    # xdist appends ``@<group>``; a ``]`` after the last ``@`` means a parameter holds the @.
    if nodeid.rfind("@") > nodeid.rfind("]"):
        return nodeid.rsplit("@", 1)[1]
    return nodeid.split("::", 1)[0]


@pytest.hookimpl(optionalhook=True)
def pytest_xdist_make_scheduler(config: pytest.Config, log: Any) -> LoadGroupScheduling | None:  # noqa: ANN401 -- xdist's Producer
    if config.getvalue("dist") != "loadgroup":
        return None
    from xdist.scheduler import LoadGroupScheduling  # noqa: PLC0415 -- only under xdist

    from tests import sharding  # noqa: PLC0415 -- sharding imports this module

    class FileOrGroupScheduling(LoadGroupScheduling):
        def _split_scope(self, nodeid: str) -> str:
            return scope_of(nodeid)

        @cached_property
        def _estimates(self) -> dict[str, int]:
            # xdist hands out work only after every worker has reported its collection.
            assert self.collection is not None
            return sharding.scope_estimates(self.collection, sharding.load_weights())

        def _assign_work_unit(self, node: Any) -> None:  # noqa: ANN401 -- xdist WorkerController
            # max() keeps the first of equal estimates, so ties keep xdist's order.
            longest = max(self.workqueue, key=self._estimates.__getitem__)
            self.workqueue.move_to_end(longest, last=False)
            super()._assign_work_unit(node)

        def remove_node(self, node: Any) -> str | None:  # noqa: ANN401 -- xdist WorkerController
            # xdist requeues a crashed worker's finished units too; taking one first would
            # send the replacement worker no tests and leave the run waiting.
            workload = self.assigned_work[node]
            for scope in [scope for scope, unit in workload.items() if all(unit.values())]:
                del workload[scope]
            return super().remove_node(node)

    return FileOrGroupScheduling(config, log)
