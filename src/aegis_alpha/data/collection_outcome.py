"""One outcome class for a provider answer, shared by every collector and the report.

Each collector keeps its own outcome (FRED, SEC and OpenDART receipts record
``COMPLETED``/``NO_DATA``/``FAILED``; a Qveris ask is completed, warned, failed or
unsettled) and its provider-specific reason. The class only sorts the answers that did
not complete, so ``aas maintain run`` can count them per provider with the same keys:

- ``empty``: the provider answered that there is nothing (FRED "does not exist", SEC 404,
  OpenDART status ``013``, a FRED empty vintage window confirmed by the latest vintage, a
  settled uncharged Qveris empty answer);
- ``transient``: the provider answered HTTP 5xx and the answer was not read as empty (a
  Qveris page whose execute answered 5xx without an execution ID; a KIND list answered
  5xx or 429, refused as a redirect (310) or not answered at all, see ``data.kind``);
- ``failed``: any other answer that did not complete (a refusal, an unreadable body, a
  settled Qveris failure).

Except for KIND, whose two lists every run asks again, a call that got no answer (a
transport error) is ``uncertain`` in each collector's report and is not classed. Classes
change no retry, back-off or billing rule.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Final, Literal

type OutcomeClass = Literal["failed", "empty", "transient"]

CLASSES: Final[tuple[OutcomeClass, ...]] = ("failed", "empty", "transient")
_SERVER_ERRORS: Final = range(500, 600)


def answer_class(outcome: str, http_status: int) -> OutcomeClass | None:
    """The class of a recorded ``COMPLETED``/``NO_DATA``/``FAILED`` answer; None if completed."""
    if outcome == "COMPLETED":
        return None
    if outcome == "NO_DATA":
        return "empty"
    if outcome != "FAILED":
        raise ValueError(f"unknown answer outcome {outcome!r}")
    return failure_class(http_status)


def failure_class(http_status: int) -> OutcomeClass:
    """The class of a ``FAILED`` answer: ``transient`` for HTTP 5xx, else ``failed``."""
    return "transient" if http_status in _SERVER_ERRORS else "failed"


def counts(classes: Iterable[OutcomeClass | None]) -> dict[str, int]:
    """Every class with its count, zero included, in ``CLASSES`` order."""
    found: dict[str, int] = dict.fromkeys(CLASSES, 0)
    for item in classes:
        if item is not None:
            found[item] += 1
    return found
