"""A stand-in for a module's ``time`` whose ``perf_counter`` moves only inside charged calls.

Patch a module's ``time`` with a ``SteppedClock`` and wrap the calls a step makes with
``charging``: every report time is then the sum of the charges made inside it, so a test can
expect exact seconds per step and catch work counted under the wrong step.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable


class SteppedClock:
    def __init__(self) -> None:
        self.now = 0.0

    def perf_counter(self) -> float:
        return self.now

    def charging[**P, R](self, seconds: float, action: Callable[P, R]) -> Callable[P, R]:
        """``action`` that first advances the clock by ``seconds`` on every call."""

        def charged(*args: P.args, **kwargs: P.kwargs) -> R:
            self.now += seconds
            return action(*args, **kwargs)

        return charged
