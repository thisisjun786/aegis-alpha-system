"""Maintenance promotion: each dataset chain continued with the sources collected since.

A route names one dataset of the catalog, the registered mapper that builds it from one
collected source shape (a source ID prefix and table), and, for a shape that several
datasets share, the predicate every row of a routed table satisfies (an exchange's
symbols, partial-response rows of a KR exchange). A table whose rows do not all satisfy
it is left to the other routes of the shape; an empty table is skipped. A table that
lacks a column the route's mapper reads (its ``source_columns``) is another shape under
the same prefix and table name (the ``korea.public_response@1`` legacy import of
``kind-listings``): it is skipped and counted as ``shape``. A route may also name a value
``check`` every row of a table it claims and accepts must pass: the KR daily bulk routes check
each warned row as the clean response path does (``qveris_native._bar``: valid JSON, finite
JSON numbers, prices above zero, volume not negative, consistent OHLC, an ISO date). A
table with one failing accepted row is not promoted and is counted as ``value_check`` (before
``mixed``), so a warned response never passes unchecked. A route may also name the rows it
``holds``: rows of a claimed table its mapper leaves held and counts as outcomes. The US
daily bulk route (``eodhd.bulk_quarantine@2``) accepts the US rows held for a partial
response or for want of an import-time identity and holds every other US row; its mapper
checks each accepted row's values itself and leaves a failing one held, so no held row keeps
the table's valid rows out. The KR action routes of held rows (``eodhd.splits_quarantine@1``,
``eodhd.dividends_quarantine@1``) promote a warned exchange day with the partial flag as the KR
daily bulk route does, and name the clean answers they ``yields`` to: a claimed table with a
row whose (symbol, ex-date) a committed KR rows table of the same action already holds is not
promoted and is counted as ``answered``, so a clean answer is never superseded by a warned one.

A route continues a chain; it never starts one. Its template is the spec of the latest
committed generation of the dataset that used one of the route's mappers: its own, or
an earlier major it ``continues`` (an operator's backfill or an earlier maintenance
generation). That generation's mapper is the one the chain continues with, so
``classifications.kr.kind`` continues a chain whose latest generation used
``kind.industry@1`` under ``@1`` and one an operator published under ``kind.industry@2``
under ``@2``. A route that names ``derive_from`` (the daily bulk routes) and finds no
such generation in a chain that has a head takes its first template from the latest
committed spec of the ``derive_from`` mapper (the history backfill's ``eodhd.bars@1`` or
``eodhd.bars_adjusted@1``): only the mapper's name becomes the route's and
``derive_args`` (the exchanges' ``currencies``) join its arguments, so the KR template is
the spec ``aas data kr-prices`` writes for a bulk day. The US route continues with
``eodhd.bulk_quarantine@2`` and does not continue ``@1``: generations an earlier pass
published under ``@1`` stay as they are and their sources stay done; a US table with no
accepted row stays ``unmapped``. The report's ``template_spec_sha256`` is
then the spec it came from and ``derived_from`` names its mapper. Once the chain holds a
generation of the route's mapper, that spec is the template. A chain without a head is
never derived.

A route may also declare a ``start``: the mapper arguments, time rule and numeric rules of the
first generation of a dataset collected before any chain existed (``actions.*.eodhd``,
``fx.usdkrw.eodhd``, ``status.kr.kind``). It is used only for a dataset the caller names in
``start``, and only while the chain holds no generation of the route's mappers (with or
without a head: the dividends route of a chain its splits route started starts as well). The
declared calendar dataset's committed head is the time rule's calendar pin (none:
``no_calendar``) and a template that resolves identities pins the run's snapshot (none:
``identity_unavailable``); the report says ``started``. Once a started generation exists,
its spec is the template like any other. Without ``start`` such a dataset reports ``no_head``
with its waiting sources. A maintenance spec is that spec with only these fields advanced:

- ``target.parent``: the dataset head;
- ``sources``: the one new source table;
- ``partition``: null when the template's is null; the source's vintage partitions in
  order (``fred.alfred@1``, one generation each); otherwise ``[first, last + 1 day)`` of the
  mapper's partition dates in the table;
- every generation pin in the mapper, time-rule and quality-rule arguments: the committed
  head of the pinned dataset now (the calendar a refresh advanced, the SEC filings a
  promotion before this one published);
- ``identity_snapshot``: the maintenance identity snapshot when the run has one and the
  template pins a snapshot. When the run's identity stage failed, a route whose template
  pins a snapshot promotes nothing (``identity_unavailable``) and its sources wait for
  the next run;
- ``tombstone_policy``: ``never``. One collected source is no full snapshot, so a
  maintenance generation never removes a record.

The mapper and its arguments, the time, numeric and quality rules stay those of the
template, so a chain's rules never change under maintenance. Dataset generations of a
later time-rule generation (``<dataset>.r<N>``) are continued the same way, each from its
own template.

New sources are taken in order of their ``sl:`` link time, then source ID. A source is
done for a dataset once all its steps were promoted or found unchanged: maintenance then
records a ``maintain_source@1`` quality check on the dataset's head version naming the
pin and each step's request and generation (``promoted`` or ``unchanged``). A source
whose rows the pinned snapshot left ``unresolved`` or ``ambiguous`` is recorded
``unresolved`` with the snapshot and the SHA-256 of the rows that snapshot resolves the
mapper's identity key with; it is planned again once the snapshot a run would pin
resolves that key with other rows, so a listing registered later reaches its rows. When
every step of the source has a partition, the record names that scope (``key_scope``,
the first ``from`` and last ``to``) and the SHA-256 covers only the key's rows, long-lived
and short (valid at most ``SHORT_DAYS`` days, such as a symbol list's per-day claims)
alike, that can hold at any instant of those dates in any time zone, because a mapper may
resolve at a row's own instant rather than at the start of its date
(``aas-maintain-key-scope-v2``; a record of v1, which took every long-lived row, no longer
matches and is planned once more). A claim registered for a later day, or a long-lived row
that starts after the dates or ended before them, then leaves the source settled, so daily
identity increments do not plan every waiting source again. A
source of an unpartitioned step whose mapper resolves each row at the local start of its
partition date (the EODHD daily bars, ``DATED_IDENTITY``) names the scope of its rows'
partition dates the same way, so a US daily bulk source waits through later days' claims
too; a claim over one of its rows' dates plans it again. Any other record without a scope
keeps the whole key's SHA-256. Each dataset run reports ``replanned_waiting``: of the
sources it planned, those an ``unresolved`` record named before, by why the record no
longer settles them (``key_changed`` over the whole key, ``scoped_key_changed`` over its
scope, ``no_identity`` when the run resolves no key); the pass sums them. A refused or
blocked step records nothing, so the source is planned again on the next run; a run that
stopped between the steps of one source plans its done steps again as empty deltas.
Sources an operator's promotion pinned are planned once more on the first maintenance
run and recorded as unchanged (an older download than the head is ``stale`` and never
replaces it). A source whose outcome-declaring mapper recorded ``promotion_coverage@1`` is
done as well.

Every pass also reports ``standing_unresolved``: per dataset, the sources whose latest
``maintain_source@1`` record is ``unresolved``, whatever this pass planned, read from those
persisted records alone (``promote.unresolved`` stays the datasets this pass recorded). The
US daily price entry also counts its waiting rows by reason, symbol class and disposition,
judged now from the registry and the US lists (``us_symbols.unresolved_breakdown``).

A pass reports where its time went without reading anything more. ``source_timings`` lists,
in the order they ran, each planned source's dataset, source, table, why it was planned
(``new``, or the ``replanned_waiting`` reason), status, step count, wall seconds, the rows
its steps staged from the source (``rows_read``, the steps' ``source_rows``) and the delta
rows of its published steps (``rows_written``). ``phase_seconds`` splits the pass into
``routes`` (every route, the sources' seconds included), ``standing_unresolved`` and
``unmapped``. Times never change what a pass promotes or records.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from bisect import bisect_left, bisect_right
from calendar import monthrange
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from functools import cache
from itertools import pairwise
from typing import TYPE_CHECKING, Final, Literal, cast
from zoneinfo import ZoneInfo

import duckdb

from aegis_alpha.storage import us_symbols
from aegis_alpha.storage.calendar_declaration import packaged_declaration, parse_declaration
from aegis_alpha.storage.dataset_catalog import CATALOG, catalog_entry
from aegis_alpha.storage.kr_prices import CURRENCIES as KR_CURRENCIES
from aegis_alpha.storage.market import generation_chain
from aegis_alpha.storage.membership_pins import IdentityPin
from aegis_alpha.storage.promotion import formats
from aegis_alpha.storage.promotion.engine import SharedInputs, dataset_head, promote
from aegis_alpha.storage.promotion.mappers import IdentityKey, mapper
from aegis_alpha.storage.promotion.mappers.eodhd import ADMITTED_V2
from aegis_alpha.storage.promotion.mappers.fred import vintage_partitions
from aegis_alpha.storage.promotion.spec import SPEC_SCHEMA
from aegis_alpha.storage.promotion.time_rules import TIME_COLUMNS
from aegis_alpha.storage.provider_collection import committed_tables
from aegis_alpha.storage.raw import put_raw
from aegis_alpha.storage.source_library import list_sources, list_tables
from aegis_alpha.storage.state import atomic

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterator, Mapping, Sequence

    from aegis_alpha.compute_resources import ComputeBudget
    from aegis_alpha.storage.workspace import Workspace

CHECK_RULE: Final = ("maintain_source", "1")
UNRESOLVED: Final = "unresolved"
_LINK: Final = "sl:"
SCOPE_FORMAT: Final = "aas-maintain-key-scope-v2"
SHORT_DAYS: Final = 8
_DAY_US: Final = 86_400_000_000
_ZONE_US: Final = 14 * 3_600_000_000
"""The widest UTC offset: every local instant of a date lies within it of the UTC date."""
_PIN_KEYS: Final = frozenset({"dataset_id", "version", "generation_id", "chain_hash",
                              "manifest_hash"})  # fmt: skip
_EXCHANGE: Final = (
    "CASE WHEN json_valid(source_row_json) THEN "
    "json_extract_string(source_row_json, '$.exchange_short_name') END"
)
_US_SYMBOL: Final = "provider_symbol LIKE '%.US'"
_KR_SYMBOL: Final = "(provider_symbol LIKE '%.KO' OR provider_symbol LIKE '%.KQ')"
_KR_PARTIAL: Final = f"reason = 'provider_reported_partial' AND {_EXCHANGE} IN ('KO', 'KQ')"
_KR_BULK_ARGS: Final = {"currencies": dict(KR_CURRENCIES)}
# A held exchange-day action row names its exchange ``exchange``, not ``exchange_short_name``.
_HELD_ACTION: Final = "CASE WHEN json_valid(source_row_json) THEN source_row_json END"
_US_ACTION: Final = f"json_extract_string({_HELD_ACTION}, '$.exchange') = 'US'"
_KR_ACTION_PARTIAL: Final = (
    "reason = 'provider_reported_partial' AND "
    f"json_extract_string({_HELD_ACTION}, '$.exchange') IN ('KO', 'KQ')"
)
_HELD_ACTION_KEY: Final = (
    f"json_extract_string({_HELD_ACTION}, '$.code') || '.' || "
    f"json_extract_string({_HELD_ACTION}, '$.exchange'), "
    f"TRY_CAST(json_extract_string({_HELD_ACTION}, '$.date') AS DATE)"
)
_US_ADMITTED: Final = (
    f"reason IN ({', '.join(formats.sql_literal(item) for item in ADMITTED_V2)}) "
    f"AND {_EXCHANGE} = 'US'"
)
# A US row held for another reason, or one whose exchange cannot be read: left held.
_US_HELD: Final = f"coalesce({_EXCHANGE} = 'US', true)"
_US_BULK_ARGS: Final = {"currencies": {"US": "USD"}}
_ROW: Final = "(CASE WHEN json_valid(source_row_json) THEN source_row_json END)"


def _row_number(name: str) -> str:
    """A provider row's field as DOUBLE when it is a JSON number; NULL otherwise."""
    path = f"'$.{name}'"
    return (
        f"(CASE WHEN json_type({_ROW}, {path}) IN ('UBIGINT', 'BIGINT', 'DOUBLE') "
        f"THEN TRY_CAST(json_extract_string({_ROW}, {path}) AS DOUBLE) END)"
    )


def _bar_values() -> str:
    """A held bulk row's values pass the clean response path's bar checks.

    Those of ``qveris_native._bar``: valid JSON; open, high, low, close, adjusted close and
    volume finite JSON numbers (no text, null or boolean); prices above zero, volume not
    negative; low at most min(open, close), high at least max(open, close), low at most
    high; an ISO ``YYYY-MM-DD`` date.
    """
    o, h, low, c, a, v = map(
        _row_number, ("open", "high", "low", "close", "adjusted_close", "volume")
    )
    day = f"json_extract_string({_ROW}, '$.date')"
    return " AND ".join(
        [
            *(f"isfinite({value})" for value in (o, h, low, c, a, v)),
            *(f"{value} > 0" for value in (o, h, low, c, a)),
            f"{v} >= 0",
            f"{low} <= least({o}, {c})",
            f"{h} >= greatest({o}, {c})",
            f"{low} <= {h}",
            f"json_type({_ROW}, '$.date') = 'VARCHAR'",
            f"regexp_full_match({day}, '[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}')",
            f"TRY_CAST({day} AS DATE) IS NOT NULL",
        ]
    )


_KR_VALUES: Final = _bar_values()
DATED_IDENTITY: Final = frozenset({
    "eodhd.bars@1", "eodhd.bars_adjusted@1", "eodhd.bulk_quarantine@1",
    "eodhd.bulk_quarantine@2", "eodhd.bulk_quarantine_adjusted@1",
})  # fmt: skip
"""Mappers resolving each row's identity at the local start of its partition date."""
_SUMMARY: Final = (
    "generation_id",
    "published",
    "empty_delta",
    "reused",
    "source_rows",
    "rows",
    "operations",
    "unchanged",
    "stale",
    "time_drift",
    "flags",
    "unresolved_token_count",
    "partition_row_count",
    "coverage_check",
    "source_outcomes",
    "blocking",
    "refusals",
)


@dataclass(frozen=True, slots=True)
class Start:
    """The first template of a route's dataset: what an operator's first spec would declare.

    ``time_rule`` is the rule document both time columns use; a ``calendar`` argument names
    the calendar dataset whose committed head it pins. ``identity`` says whether the template
    pins the run's identity snapshot; ``partitioned`` whether each step has a partition.
    """

    args: Mapping[str, object]
    time_rule: Mapping[str, object]
    decimal_rule: Mapping[str, str]
    identity: bool = True
    partitioned: bool = True


@dataclass(frozen=True, slots=True)
class Route:
    """One dataset built by one mapper from one collected source shape."""

    dataset_id: str
    mapper: str
    prefix: str
    table: str
    accept: str | None = None
    continues: tuple[str, ...] = ()
    derive_from: str | None = None
    """The mapper whose latest spec is the first template when the chain has none of its own."""
    derive_args: Mapping[str, object] | None = None
    """Arguments a derived template adds to the mapper's."""
    check: str | None = None
    """The predicate every accepted row of a claimed table must satisfy (``value_check``)."""
    holds: str | None = None
    """Rows of a claimed table the route's mapper leaves held and counts as outcomes: they make
    the table neither ``mixed`` nor another route's."""
    start: Start | None = None
    """The first template of a dataset no chain holds yet, used when the caller names it."""
    context: Callable[[Workspace], Callable[[Candidate], list[dict[str, str]]]] | None = None
    """The earlier tables of the shape a step pins after the new one (read, never recorded):
    called once per route run, it gives each candidate's tables."""
    yields: tuple[str, str, str] | None = None
    """The clean answers a held action table yields to: the prefix, table and row predicate of
    the rows tables whose (``provider_symbol``, ``date``) a held row may also name. A claimed
    table with one such row is not promoted and is counted as ``answered``."""

    @property
    def mappers(self) -> tuple[str, ...]:
        """The route's mapper and the earlier majors whose chains it continues."""
        return (self.mapper, *self.continues)


def _actions(calendar: str, zone: str, numbers: Mapping[str, str]) -> Start:
    """An EODHD action chain's first template: known at the ex-date's open on ``calendar``."""
    venue = calendar.rsplit(".", 1)[1].upper()
    rule = {"rule": "exdate_open@1", "basis": "record", "input": "ex_date",
            "args": {"calendar": calendar, "calendar_id": venue, "venue": venue}}  # fmt: skip
    return Start({"timezone": zone}, rule, numbers)


# EODHD's daily FOREX bars follow the UTC day: a close is known by the end of its UTC day, the
# fixing itself. No exchange calendar is involved, so no session close (an early one included)
# can put availability before the fixing, and a day the exchange does not open keeps its time.
_FX_START: Final = Start(
    {"base": "USD", "quote": "KRW", "timezone": "UTC"},
    {"rule": "local_day_end@1", "basis": "record", "input": "fixing_date",
     "args": {"timezone": "UTC"}},
    {"rate": "float_shortest@1"},
    identity=False,
)  # fmt: skip
# A KIND listing is known by the end of its Seoul listing day, as a Norgate first date is.
_STATUS_START: Final = Start(
    {},
    {"rule": "local_day_end@1", "basis": "record", "input": "status_date",
     "args": {"timezone": "Asia/Seoul"}},
    {},
)  # fmt: skip
_NO_GENERATION: Final = ""
# A US delisting is known by the end of the New York day its delisted list was retrieved;
# the last bars are read from the US price head this pass advanced.
_DELISTED_START: Final = Start(
    {"timezone": "America/New_York",
     "bars": {"dataset_id": "prices.us.eodhd", "version": _NO_GENERATION,
              "generation_id": _NO_GENERATION, "chain_hash": _NO_GENERATION,
              "manifest_hash": _NO_GENERATION}},
    {"rule": "local_day_end@1", "basis": "record", "input": "status_date",
     "args": {"timezone": "America/New_York"}},
    {},
    partitioned=False,
)  # fmt: skip
_KIND_LISTS: Final = "kind-listings-"
# A KR delisting is known by the end of the Seoul day of today's KIND lists; the last bars
# are read from the KR price head this pass advanced.
_KIND_DELISTED_START: Final = Start(
    {"bars": {"dataset_id": "prices.kr.eodhd", "version": _NO_GENERATION,
              "generation_id": _NO_GENERATION, "chain_hash": _NO_GENERATION,
              "manifest_hash": _NO_GENERATION}},
    {"rule": "local_day_end@1", "basis": "record", "input": "status_date",
     "args": {"timezone": "Asia/Seoul"}},
    {},
    partitioned=False,
)  # fmt: skip
_US_DELISTED: Final = "exchange_code = 'US' AND delisted = '1'"
_US_LIST: Final = "exchange_code = 'US' AND delisted IN ('0', '1')"


def _local_date(text: object, zone: str) -> date | None:
    """The ``zone`` date of a list's ``...Z`` retrieval text; None when it is no instant."""
    try:
        moment = datetime.fromisoformat(str(text))
    except ValueError:
        return None
    if moment.tzinfo is None:
        return None
    return moment.astimezone(ZoneInfo(zone)).date()


def us_list_context(workspace: Workspace) -> Callable[[Candidate], list[dict[str, str]]]:
    """The US lists ``eodhd.delisted@1`` compares a delisted list with, per candidate.

    Of the committed US lists of the candidate's columns retrieved on an earlier New York
    date (a run asks today's listed list just before today's delisted one): the latest
    listed list, the latest delisted list and the first delisted list, in that order and
    each once. Each list is one table whose rows share one request and retrieval.

    The installation's sources, the committed US list tables and each table's summary are
    read once for the route's run and shared by its candidates: a promotion pass commits no
    source, and a committed table never changes.
    """
    shas = {str(row["source_id"]): str(row["sha256"]) for row in list_sources(workspace)}
    tables = list(committed_tables(workspace, us_symbols.SOURCE_PREFIX))
    summaries: dict[str, tuple[object, ...] | None] = {}

    def summary(target: str) -> tuple[object, ...] | None:
        if target not in summaries:
            summaries[target] = workspace.market.execute(
                f"SELECT bool_and(coalesce(({_US_LIST}), false)), min(delisted), max(delisted), "  # noqa: S608 -- a fixed predicate over a quoted table
                f"max(retrieved_at_utc) FROM {target}"
            ).fetchone()
        return summaries[target]

    def context(item: Candidate) -> list[dict[str, str]]:
        found = workspace.market.execute(
            f"SELECT max(retrieved_at_utc) FROM {_quote(item.target)}"  # noqa: S608 -- a quoted table
        ).fetchone()
        at = None if found is None else _local_date(found[0], "America/New_York")
        columns: tuple[str, ...] | None = None
        lists: list[tuple[str, str, dict[str, str]]] = []
        for table in tables:
            if table.source_id == item.pin["source_id"]:
                columns = tuple(table.columns)
        for table in tables:
            entry = table.entry
            if (
                table.store != "market"
                or entry["name"] != item.pin["table"]
                or entry["format"] != "arrow"
                or not entry["rows"]
                or table.source_id == item.pin["source_id"]
                or tuple(table.columns) != columns
            ):
                continue  # fmt: skip
            row = summary(_quote(str(entry["target"])))
            day = None if row is None else _local_date(row[3], "America/New_York")
            if (
                row is None
                or row[0] is not True
                or row[1] != row[2]
                or None in (at, day)
                or not (cast("date", day) < cast("date", at))
            ):
                continue
            pin = {"source_id": table.source_id, "source_sha256": shas[table.source_id],
                   "table": item.pin["table"], "digest": str(entry["digest"])}  # fmt: skip
            lists.append((str(row[1]), str(row[3]), pin))
        return _chosen(lists)

    return context


def _chosen(lists: list[tuple[str, str, dict[str, str]]]) -> list[dict[str, str]]:
    """The latest listed, the latest delisted and the first delisted list, each once."""
    listed = [one for one in lists if one[0] == "0"]
    delisted = [one for one in lists if one[0] == "1"]
    chosen = [
        *([max(listed, key=lambda one: (one[1], one[2]["source_id"]))] if listed else []),
        *([max(delisted, key=lambda one: (one[1], one[2]["source_id"]))] if delisted else []),
        *([min(delisted, key=lambda one: (one[1], one[2]["source_id"]))] if delisted else []),
    ]
    pins: list[dict[str, str]] = []
    for _, _, pin in chosen:
        if pin not in pins:
            pins.append(pin)
    return pins


type _KindList = tuple[str, date, str, dict[str, str]]
"""A committed KIND list: its ``list_id``, Seoul date, retrieval text and spec pin."""


def _kind_lists(workspace: Workspace) -> list[_KindList]:
    """Every committed KIND list table of one ``list_id`` and a ``...Z`` retrieval."""
    shas = {str(row["source_id"]): str(row["sha256"]) for row in list_sources(workspace)}
    lists: list[_KindList] = []
    for table in committed_tables(workspace, _KIND_LISTS):
        entry = table.entry
        if (table.store != "market" or entry["name"] != "listings" or not entry["rows"]
                or not {"list_id", "retrieved_at_utc"} <= set(table.columns)):  # fmt: skip
            continue
        row = workspace.market.execute(
            f"SELECT min(list_id), max(list_id), max(retrieved_at_utc) "  # noqa: S608 -- a quoted table
            f"FROM {_quote(str(entry['target']))}"
        ).fetchone()
        if row is None or row[0] != row[1]:
            continue
        day = _local_date(row[2], "Asia/Seoul")
        if day is not None:
            pin = {"source_id": table.source_id, "source_sha256": shas[table.source_id],
                   "table": "listings", "digest": str(entry["digest"])}  # fmt: skip
            lists.append((str(row[0]), day, str(row[2]), pin))
    return lists


def _kind_context(lists: Sequence[_KindList], source_id: str) -> list[dict[str, str]]:
    own = next((one for one in lists if one[3]["source_id"] == source_id), None)
    if own is None:
        return []
    # A later list of the same market and date supersedes the candidate: only the newest
    # list of a day observes, so an older one missing a code never delists it.
    if any(one[0] == own[0] and one[1] == own[1]
           and (one[2], one[3]["source_id"]) > (own[2], own[3]["source_id"])
           for one in lists):  # fmt: skip
        return []
    # A later list would move today's date: only the candidate's date and earlier ones.
    others = sorted((one for one in lists
                     if one[3]["source_id"] != source_id and one[1] <= own[1]),
                    key=lambda one: (one[1], one[2], one[3]["source_id"]))  # fmt: skip
    if not others:
        return []
    latest: dict[str, _KindList] = {}
    for one in others:
        if one[1] == own[1] and one[0] != own[0]:
            latest["today"] = one
        elif one[1] < own[1]:
            latest[one[0]] = one
    chosen = [latest[key] for key in ("today", *sorted(set(latest) - {"today"})) if key in latest]
    pins: list[dict[str, str]] = []
    for _, _, _, pin in [*chosen, others[0]]:
        if pin not in pins:
            pins.append(pin)
    return pins


def kind_list_context(workspace: Workspace) -> Callable[[Candidate], list[dict[str, str]]]:
    """The KIND lists ``kind.delisted@1`` compares a list with, per candidate.

    Of the committed KIND lists (one ``list_id`` and retrieval per table) other than the
    candidate: the other market's latest list of the candidate's Seoul date, each market's
    latest list of an earlier Seoul date, and the first list, in that order and each once.
    A candidate a later list of its market and Seoul date supersedes gets none, so it observes
    nothing. The committed tables and their summaries are read once for the route's run.
    """
    lists = _kind_lists(workspace)
    return lambda item: _kind_context(lists, item.pin["source_id"])


# In dependency order: SEC facts take each filing's acceptance from the filings head.
ROUTES: Final = (
    Route("filings.us.sec", "sec.submissions@1", "sec-submissions-filings-", "filings"),
    Route("fundamentals.us.sec", "sec.companyfacts@1", "sec-companyfacts-facts-", "facts"),
    Route("filings.kr.dart", "dart.fnltt_filings@1", "opendart-receipts-", "receipts"),
    Route("fundamentals.kr.dart", "dart.fnltt@1", "opendart-receipts-", "receipts"),
    Route("macro.us.alfred", "fred.alfred@1", "fred-alfred-observations-", "observations"),
    Route("fx.usdkrw.fred", "fred.fx_series@1", "fred-series-csv-", "observations"),
    Route("classifications.kr.kind", "kind.industry@2", "kind-listings-", "listings",
          continues=("kind.industry@1",)),
    Route("prices.us.eodhd", "eodhd.bars@1", "qveris-bulk-bars-", "bars", _US_SYMBOL),
    # @2 checks each row's values itself and leaves a failing one held (``value_check:``).
    Route("prices.us.eodhd", "eodhd.bulk_quarantine@2", "qveris-bulk-quarantine-",
          "quarantine", _US_ADMITTED, derive_from="eodhd.bars@1", derive_args=_US_BULK_ARGS,
          holds=_US_HELD),
    Route("prices.kr.eodhd", "eodhd.bars@1", "qveris-bulk-bars-", "bars", _KR_SYMBOL),
    Route("prices.kr.eodhd", "eodhd.bulk_quarantine@1", "qveris-bulk-quarantine-",
          "quarantine", _KR_PARTIAL, derive_from="eodhd.bars@1", derive_args=_KR_BULK_ARGS,
          check=_KR_VALUES),
    Route("prices.kr.eodhd.ref", "eodhd.bars_adjusted@1", "qveris-bulk-bars-", "bars",
          _KR_SYMBOL),
    Route("prices.kr.eodhd.ref", "eodhd.bulk_quarantine_adjusted@1", "qveris-bulk-quarantine-",
          "quarantine", _KR_PARTIAL, derive_from="eodhd.bars_adjusted@1",
          derive_args=_KR_BULK_ARGS, check=_KR_VALUES),
    Route("actions.us.eodhd", "eodhd.splits@1", "qveris-splits-", "splits", _US_SYMBOL,
          start=_actions("sessions.xnys", "America/New_York", {"ratio": "float_shortest@1"})),
    Route("actions.us.eodhd", "eodhd.dividends@1", "qveris-dividends-", "dividends", _US_SYMBOL,
          start=_actions("sessions.xnys", "America/New_York", {"amount": "decimal_text@1"})),
    Route("actions.kr.eodhd", "eodhd.splits@1", "qveris-splits-", "splits", _KR_SYMBOL,
          start=_actions("sessions.xkrx", "Asia/Seoul", {"ratio": "float_shortest@1"})),
    Route("actions.kr.eodhd", "eodhd.dividends@1", "qveris-dividends-", "dividends", _KR_SYMBOL,
          start=_actions("sessions.xkrx", "Asia/Seoul", {"amount": "decimal_text@1"})),
    # After the clean KR action routes: a warned exchange day yields to a clean answer.
    Route("actions.kr.eodhd", "eodhd.splits_quarantine@1", "qveris-splits-quarantine-",
          "quarantine", _KR_ACTION_PARTIAL, derive_from="eodhd.splits@1",
          yields=("qveris-splits-", "splits", _KR_SYMBOL)),
    Route("actions.kr.eodhd", "eodhd.dividends_quarantine@1", "qveris-dividends-quarantine-",
          "quarantine", _KR_ACTION_PARTIAL, derive_from="eodhd.dividends@1",
          yields=("qveris-dividends-", "dividends", _KR_SYMBOL)),
    Route("fx.usdkrw.eodhd", "eodhd.fx_history@1", "qveris-fx-history-bars-", "bars",
          "base_currency = 'USD' AND quote_currency = 'KRW'", start=_FX_START),
    Route("status.kr.kind", "kind.status@1", "kind-listings-", "listings", start=_STATUS_START),
    # After the KR price routes: the last bars come from the head they advanced.
    Route("status.kr.kind.delisted", "kind.delisted@1", _KIND_LISTS, "listings",
          start=_KIND_DELISTED_START, context=kind_list_context),
    # After the US price routes: the last bars come from the head they advanced.
    Route("status.us.eodhd", "eodhd.delisted@1", us_symbols.SOURCE_PREFIX, "symbols",
          _US_DELISTED, start=_DELISTED_START, context=us_list_context),
)  # fmt: skip

# Collected shapes whose dataset has no registered mapper yet: counted, never promoted.
UNMAPPED: Final = (
    ("prices.us.eodhd", "qveris-bulk-quarantine-", "quarantine",
     f"{_EXCHANGE} = 'US' AND NOT coalesce(({_US_ADMITTED}), false)"),
    # No route reads a held US exchange-day action row or any held FX row.
    ("actions.us.eodhd", "qveris-splits-quarantine-", "quarantine", _US_ACTION),
    ("actions.us.eodhd", "qveris-dividends-quarantine-", "quarantine", _US_ACTION),
    # A held FX row names no pair; the one collected FX dataset counts its tables.
    ("fx.usdkrw.eodhd", "qveris-fx-history-quarantine-", "quarantine", None),
)  # fmt: skip


@dataclass(frozen=True, slots=True)
class Candidate:
    """A committed source table a route may promote."""

    pin: dict[str, str]
    target: str
    rows: int
    linked_at_us: int | None


@dataclass(slots=True)
class Step:
    partition: tuple[date, date] | None


@dataclass(slots=True)
class DatasetRun:
    dataset_id: str
    mapper: str
    status: str = "current"
    head: str | None = None
    template: str | None = None
    derived_from: str | None = None
    started: bool = False
    sources: list[dict[str, object]] = field(default_factory=list)
    skipped: dict[str, int] = field(default_factory=dict)
    replanned: dict[str, int] = field(default_factory=dict)
    timings: list[dict[str, object]] = field(default_factory=list)

    def report(self) -> dict[str, object]:
        return {
            "dataset_id": self.dataset_id,
            "mapper": self.mapper,
            "status": self.status,
            "head": self.head,
            "template_spec_sha256": self.template,
            "derived_from": self.derived_from,
            "started": self.started,
            "sources": self.sources,
            "skipped": self.skipped,
            "replanned_waiting": {"sources": sum(self.replanned.values()),
                                  "reasons": dict(sorted(self.replanned.items()))},
        }  # fmt: skip


def _quote(name: str) -> str:
    return formats.quote_identifier(name)


def _datasets(workspace: Workspace, base: str) -> list[str]:
    """``base`` and its committed later time-rule generations (``base.r<N>``)."""
    pattern = re.compile(re.escape(base) + r"\.r(?:[2-9]|[1-9][0-9]+)")
    later = sorted(
        (
            str(row[0])
            for row in workspace.state.execute(
                "SELECT DISTINCT dataset_id FROM dataset_versions WHERE status='committed'"
            )
            if pattern.fullmatch(str(row[0]))
        ),
        key=lambda name: int(name.rsplit(".r", 1)[1]),
    )
    return [base, *later]


def _linked(workspace: Workspace) -> dict[str, int]:
    return {
        str(snapshot)[len(_LINK) :]: int(at)
        for snapshot, at in workspace.state.execute(
            "SELECT snapshot_id, retrieved_at_us FROM source_snapshots "
            "WHERE snapshot_id LIKE 'sl:%'"
        )
    }


def candidates(  # noqa: PLR0913 -- the route and the pass's lookups
    workspace: Workspace,
    route: Route,
    linked: Mapping[str, int],
    shas: Mapping[str, str],
    skipped: dict[str, int],
    *,
    done: set[tuple[str, str]] | None = None,
) -> list[Candidate]:
    """The route's committed, nonempty tables not yet done whose every row it accepts.

    A table without every column the route's mappers read is another shape: it is
    skipped as ``shape``. They are in ``sl:`` link order, then source ID order.
    """
    needed = {name for each in route.mappers for name in mapper(each).source_columns()}
    found: list[Candidate] = []
    answered: set[tuple[str, date]] | None = None
    for table in committed_tables(workspace, route.prefix):
        entry = table.entry
        if table.store != "market" or entry["name"] != route.table or entry["format"] != "arrow":
            continue
        if not needed <= set(table.columns):
            skipped["shape"] = skipped.get("shape", 0) + 1
            continue
        if done is not None and (table.source_id, route.table) in done:
            skipped["done"] = skipped.get("done", 0) + 1
            continue
        rows = int(cast("int", entry["rows"]))
        if not rows:
            skipped["empty"] = skipped.get("empty", 0) + 1
            continue
        target = str(entry["target"])
        reason = _left(workspace, route, target, rows)
        if reason is not None:
            if reason:
                skipped[reason] = skipped.get(reason, 0) + 1
            continue
        if route.yields is not None:
            answered = _answers(workspace, route.yields) if answered is None else answered
            if _yielded(workspace, target, answered):
                skipped["answered"] = skipped.get("answered", 0) + 1
                continue
        pin = {
            "source_id": table.source_id,
            "source_sha256": shas[table.source_id],
            "table": route.table,
            "digest": str(entry["digest"]),
        }
        found.append(Candidate(pin, target, rows, linked.get(table.source_id)))
    return sorted(
        found,
        key=lambda item: (
            item.linked_at_us is None,
            item.linked_at_us or 0,
            item.pin["source_id"],
        ),
    )


def _answers(workspace: Workspace, shape: tuple[str, str, str]) -> set[tuple[str, date]]:
    """(``provider_symbol``, ``date``) of every committed rows table of ``shape``'s rows."""
    prefix, name, predicate = shape
    found: set[tuple[str, date]] = set()
    for table in committed_tables(workspace, prefix):
        entry = table.entry
        if table.store != "market" or entry["name"] != name or not entry["rows"]:
            continue
        found.update(
            (str(symbol), day)
            for symbol, day in workspace.market.execute(
                f'SELECT DISTINCT provider_symbol, "date" FROM {_quote(str(entry["target"]))} '  # noqa: S608 -- a fixed predicate over a quoted table
                f"WHERE coalesce(({predicate}), false)"
            ).fetchall()
        )
    return found


def _yielded(workspace: Workspace, target: str, answered: set[tuple[str, date]]) -> bool:
    """Whether a held action row of ``target`` names a symbol and ex-date a clean answer holds."""
    if not answered:
        return False
    rows = workspace.market.execute(
        f"SELECT DISTINCT {_HELD_ACTION_KEY} FROM {_quote(target)}"  # noqa: S608 -- a fixed key over a quoted table
    ).fetchall()
    return any((str(symbol), day) in answered for symbol, day in rows)


def _count(workspace: Workspace, predicate: str, target: str) -> int:
    found = workspace.market.execute(
        f"SELECT count(*) FILTER (WHERE coalesce(({predicate}), false)) "  # noqa: S608 -- fixed route predicates over a quoted table
        f"FROM {_quote(target)}"
    ).fetchone()
    return 0 if found is None else int(found[0])


def _left(workspace: Workspace, route: Route, target: str, rows: int) -> str | None:
    """Why the route leaves a nonempty table: ``""`` (another route's), the skip, or None."""
    if route.accept is None:
        return None
    matched = _count(workspace, route.accept, target)
    if matched == 0:
        return ""
    # A row the route may accept (true, or unreadable such as broken JSON) is checked; a row
    # it clearly does not accept (another hold reason) is not.
    failing = f"coalesce(({route.accept}), true) AND NOT coalesce(({route.check}), false)"
    if route.check is not None and _count(workspace, failing, target):
        return "value_check"
    if route.holds is not None:
        held = f"NOT coalesce(({route.accept}), false) AND ({route.holds})"
        matched += _count(workspace, held, target)
    return "mixed" if matched != rows else None


_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)


def _utc_start_us(day: date) -> int:
    return (datetime(day.year, day.month, day.day, tzinfo=UTC) - _EPOCH) // timedelta(
        microseconds=1
    )


type Member = tuple[str, str, int, int | None]


@dataclass(slots=True)
class KeyMembers:
    """The rows one snapshot resolves one identity key with, in the engine's order."""

    snapshot_id: str
    rows: list[Member]
    _long: list[Member] | None = None
    _scoped: dict[tuple[date, date], str] = field(default_factory=dict)
    _short: list[Member] | None = None
    _starts: list[int] = field(default_factory=list)
    _whole: str | None = None

    def sha256(self) -> str:
        """SHA-256 of every row (``key_members_sha256``), computed once."""
        if self._whole is None:
            rows = [list(row) for row in self.rows]
            self._whole = hashlib.sha256(formats.canonical(rows)).hexdigest()
        return self._whole

    def _split(self) -> tuple[list[Member], list[Member]]:
        if self._long is None or self._short is None:
            limit = SHORT_DAYS * _DAY_US
            short = [row for row in self.rows if row[3] is not None and row[3] - row[2] <= limit]
            kept = set(short)
            # Sorted here, not trusted from the caller, so the hash never follows input order.
            self._long = sorted(
                (row for row in self.rows if row not in kept),
                key=lambda row: (row[0], row[1], row[2], row[3] is None, row[3] or 0),
            )
            self._short = sorted(short, key=lambda row: row[2])
            self._starts = [row[2] for row in self._short]
        return self._long, self._short

    def scoped_sha256(self, first: date, stop: date) -> str:
        """SHA-256 of the rows, long and short alike, that can hold at any instant of the dates
        ``[first, stop)`` in any time zone; computed once per scope."""
        found = self._scoped.get((first, stop))
        if found is not None:
            return found
        long, short = self._split()
        low = _utc_start_us(first) - _ZONE_US
        # Any instant of the dates in any zone: a mapper may resolve at a row's retrieval
        # instant (KIND lists late in the evening), not at the start of its date. A row holds
        # from its start up to its end, so one starting after ``high`` or ending by ``low``
        # resolves nothing the scope holds.
        high = _utc_start_us(stop) + _ZONE_US
        held = [list(row) for row in long if row[2] <= high and (row[3] is None or row[3] > low)]
        begin = bisect_left(self._starts, low - SHORT_DAYS * _DAY_US)
        end = bisect_right(self._starts, high)
        inside = sorted(list(row) for row in short[begin:end] if cast("int", row[3]) > low)
        held_sha256 = hashlib.sha256(formats.canonical(held)).hexdigest()
        digest = hashlib.sha256(formats.canonical([SCOPE_FORMAT, held_sha256, inside])).hexdigest()
        self._scoped[(first, stop)] = digest
        return digest

    def recorded(self, scope: Mapping[str, str] | None) -> dict[str, object]:
        """The ``identity`` a record names for a source of ``scope`` (None: unpartitioned)."""
        if scope is None:
            return {"snapshot_id": self.snapshot_id, "key_sha256": self.sha256()}
        digest = self.scoped_sha256(date.fromisoformat(scope["from"]),
                                    date.fromisoformat(scope["to"]))  # fmt: skip
        return {"snapshot_id": self.snapshot_id, "key_sha256": digest,
                "key_scope": dict(scope)}  # fmt: skip


def _done(
    workspace: Workspace, dataset_id: str, members: KeyMembers | None
) -> tuple[set[tuple[str, str]], dict[tuple[str, str], str]]:
    """(source ID, table) pins a maintenance record or a coverage check already settles, and
    why each other pin an ``unresolved`` record names is planned again (its latest record).

    An ``unresolved`` record settles its source only while the identity members the run
    would resolve with give the SHA-256 it recorded, over its scope when it names one.
    """
    done: set[tuple[str, str]] = set()
    waiting: dict[tuple[str, str], str] = {}
    for rule, result, reason in workspace.state.execute(
        "SELECT rule_id, result, reason FROM quality_checks WHERE dataset_id=? "
        "AND rule_id IN ('maintain_source', 'promotion_coverage') ORDER BY checked_at_us",
        (dataset_id,),
    ):
        body = json.loads(str(reason))
        if rule == CHECK_RULE[0] and result == UNRESOLVED:
            recorded = cast("dict[str, object]", body.get("identity") or {})
            scope = cast("dict[str, str] | None", recorded.get("key_scope"))
            if members is None:
                stale = "no_identity"
            elif recorded.get("key_sha256") != members.recorded(scope)["key_sha256"]:
                stale = "key_changed" if scope is None else "scoped_key_changed"
            else:
                stale = None
            if stale is not None:
                waiting[(str(body["source"]["source_id"]), str(body["source"]["table"]))] = stale
                continue
        pins = [body["source"]] if rule == CHECK_RULE[0] else body.get("sources", [])
        done.update((str(pin["source_id"]), str(pin["table"])) for pin in pins)
    return done, {pin: why for pin, why in waiting.items() if pin not in done}


def key_members_sha256(workspace: Workspace, pin: Mapping[str, str], key: IdentityKey) -> str:
    """SHA-256 of the rows a snapshot resolves one identity key with (the engine's view)."""
    return key_members(workspace, pin, key).sha256()


def key_members(
    workspace: Workspace,
    pin: Mapping[str, str],
    key: IdentityKey,
    identities: SharedInputs | None = None,
) -> KeyMembers:
    """The rows a snapshot resolves one identity key with (the engine's view): the members of
    each of its ``(provider, namespace)`` keys, ordered as one key's alone. ``identities``
    shares the rows with the pass's promotions, which resolve with the same table."""
    snapshot = IdentityPin(pin["snapshot_id"], pin["content_hash"])
    shared = SharedInputs(workspace) if identities is None else identities
    try:
        rows: list[Member] = [
            (str(token), str(instrument), int(start), None if end is None else int(end))
            for token, instrument, start, end in workspace.market.execute(
                f"SELECT * FROM {shared.table(snapshot, key)}"  # noqa: S608 -- the engine's temp table
            ).fetchall()
        ]
    finally:
        if identities is None:
            shared.close()
    # SQLite's ORDER BY 1, 2, 3, 4: an open end (NULL) sorts first.
    rows.sort(key=lambda row: (row[0], row[1], row[2], row[3] is not None, row[3] or 0))
    return KeyMembers(snapshot.snapshot_id, rows)


def _resolution(  # noqa: PLR0913 -- the template, the run's snapshot and the pass's rows
    workspace: Workspace,
    template: Mapping[str, object],
    mapper_name: str,
    identity: Mapping[str, str] | None,
    identities: SharedInputs,
    *,
    members: dict[tuple[object, ...], KeyMembers],
) -> KeyMembers | None:
    """The identity-key members of the snapshot a maintenance spec of ``template`` pins.

    ``members`` keeps each snapshot key's rows for the pass, so their digests are computed
    once however many datasets and records use them."""
    pinned = cast("dict[str, str] | None", template.get("identity_snapshot"))
    if pinned is None:
        return None
    snapshot = dict(identity) if identity is not None else dict(pinned)
    args = cast("dict[str, object]", cast("dict[str, object]", template["mapper"]).get("args", {}))
    key = mapper(mapper_name).identity(args)
    if key is None:
        return None
    found = (snapshot["snapshot_id"], snapshot["content_hash"], key.pairs())
    if found not in members:
        members[found] = key_members(workspace, snapshot, key, identities)
    return members[found]


def _template(
    workspace: Workspace, dataset_id: str, mappers: Sequence[str]
) -> tuple[str, str, dict] | None:
    """The latest committed spec of ``dataset_id`` under one of ``mappers``: hash, mapper, spec."""
    row = workspace.state.execute(
        "SELECT transform_hash, normalizer_version FROM dataset_versions WHERE dataset_id=? "
        "AND normalizer_version IN (SELECT value FROM json_each(?)) AND status='committed' "
        "ORDER BY sequence DESC LIMIT 1",
        (dataset_id, json.dumps(list(mappers))),
    ).fetchone()
    if row is None:
        return None
    digest, name = str(row[0]), str(row[1])
    from aegis_alpha.data.descriptor_tree import DescriptorTree  # noqa: PLC0415

    with DescriptorTree.open_path(workspace.paths.raw) as tree:
        raw = tree.read_bytes(f"{digest[:2]}/{digest}", max_bytes=64 * 1024 * 1024)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError(f"the retained spec of {dataset_id} differs from its transform hash")
    return digest, name, cast("dict", json.loads(raw))


def _derived(workspace: Workspace, dataset_id: str, route: Route) -> tuple[str, str, dict] | None:
    """The route's first template: the latest ``derive_from`` spec under the route's mapper.

    Only the mapper's name changes and ``derive_args`` join its arguments; the hash is the
    spec it was derived from.
    """
    if route.derive_from is None:
        return None
    found = _template(workspace, dataset_id, (route.derive_from,))
    if found is None:
        return None
    digest, _, spec = found
    named = cast("dict[str, object]", spec["mapper"])
    args = {
        **cast("dict[str, object]", named.get("args", {})),
        **json.loads(json.dumps(dict(route.derive_args or {}))),
    }
    return digest, route.mapper, {**spec, "mapper": {**named, "name": route.mapper, "args": args}}


def _chain_template(
    workspace: Workspace, run: DatasetRun, route: Route
) -> tuple[str, str, dict] | None:
    """The template a chain with a head continues from, derived when it has none."""
    if run.head is None:
        return None
    found = _template(workspace, run.dataset_id, route.mappers)
    if found is None:
        # The chain's first generation of this mapper starts from a sibling's spec.
        found = _derived(workspace, run.dataset_id, route)
        run.derived_from = None if found is None else route.derive_from
    return found


def _started(
    workspace: Workspace, dataset_id: str, route: Route, identity: Mapping[str, str] | None
) -> tuple[str, str, dict] | str:
    """The route's declared first template, or why it cannot start (the run's skip reason).

    The hash is that of the declared template; it is retained only as part of the specs
    built from it.
    """
    declared = cast("Start", route.start)
    args = dict(cast("Mapping[str, object]", declared.time_rule["args"]))
    if "calendar" in args:
        calendar = head_pin(workspace, str(args["calendar"]))
        if calendar is None:
            return "no_calendar"
        args["calendar"] = calendar
    if declared.identity and identity is None:
        return "identity_unavailable"
    # A generation the mapper references is pinned at that dataset's committed head.
    mapper_args = cast("dict[str, object]", _refreshed(workspace, dict(declared.args)))
    if any(isinstance(value, dict) and value.get("generation_id") == _NO_GENERATION
           for value in mapper_args.values()):  # fmt: skip
        return "no_reference"
    rule = {**declared.time_rule, "args": args}
    # The partition only says the template is partitioned; each step sets its own.
    partition = {"from": "1970-01-01", "to": "1970-01-02"} if declared.partitioned else None
    template = {
        "schema_version": SPEC_SCHEMA,
        "target": {"domain": mapper(route.mapper).domain, "dataset_id": dataset_id,
                   "parent": None},
        "sources": [],
        "mapper": {"name": route.mapper, "args": mapper_args},
        "partition": partition,
        "time_rules": dict.fromkeys(TIME_COLUMNS, rule),
        "decimal_rule": dict(declared.decimal_rule),
        "quality_rules": [],
        "tombstone_policy": {"mode": "never"},
        "identity_snapshot": dict(identity) if declared.identity and identity else None,
    }  # fmt: skip
    raw = formats.canonical(template)
    return hashlib.sha256(raw).hexdigest(), route.mapper, json.loads(raw)


def _run_template(
    workspace: Workspace,
    run: DatasetRun,
    route: Route,
    identity: Mapping[str, str] | None,
    start: Collection[str],
) -> tuple[tuple[str, str, dict] | None, str | None]:
    """The run's template (continued, derived or started) and why a named start is blocked."""
    found = _chain_template(workspace, run, route)
    if found is not None or route.start is None or run.dataset_id not in start:
        return found, None
    declared = _started(workspace, run.dataset_id, route, identity)
    if isinstance(declared, str):
        return None, declared
    run.started = True
    return declared, None


def head_pin(workspace: Workspace, dataset_id: str) -> dict[str, str] | None:
    row = workspace.state.execute(
        "SELECT version, generation_id, chain_hash, manifest_hash FROM dataset_versions "
        "WHERE dataset_id=? AND status='committed' ORDER BY sequence DESC LIMIT 1",
        (dataset_id,),
    ).fetchone()
    if row is None:
        return None
    names = ("version", "generation_id", "chain_hash", "manifest_hash")
    return {"dataset_id": dataset_id, **dict(zip(names, map(str, row), strict=True))}


def _refreshed(workspace: Workspace, value: object) -> object:
    """``value`` with every generation pin advanced to its dataset's committed head."""
    if isinstance(value, dict):
        if set(value) == _PIN_KEYS:
            return head_pin(workspace, str(value["dataset_id"])) or value
        return {key: _refreshed(workspace, item) for key, item in value.items()}
    if isinstance(value, list):
        return [_refreshed(workspace, item) for item in value]
    return value


def _dates(workspace: Workspace, mapper_name: str, target: str) -> tuple[date, date] | None:
    """``[first, last + 1 day)`` of the mapper's partition dates in the table, or None."""
    day = mapper(mapper_name).partition_sql
    bounds = workspace.market.execute(
        f"SELECT min(TRY_CAST(({day}) AS DATE)), max(TRY_CAST(({day}) AS DATE)) "  # noqa: S608 -- registered mapper SQL over a quoted table
        f"FROM {_quote(target)}"
    ).fetchone()
    if bounds is None or bounds[0] is None:
        return None
    return bounds[0], bounds[1] + timedelta(days=1)


def _steps(
    workspace: Workspace, template: Mapping[str, object], mapper_name: str, item: Candidate
) -> list[Step]:
    if template.get("partition") is None:
        return [Step(None)]
    if mapper_name == "fred.alfred@1":
        return [
            Step(bounds) for bounds in vintage_partitions(workspace.market, _quote(item.target))
        ]
    return [Step(_dates(workspace, mapper_name, item.target))]


def _key_scope(
    workspace: Workspace, mapper_name: str, item: Candidate, steps: Sequence[Mapping[str, object]]
) -> dict[str, str] | None:
    """The dates an ``unresolved`` record's key SHA-256 covers; None: the whole key."""
    partitions = [cast("dict[str, str] | None", step.get("partition")) for step in steps]
    if partitions and all(part is not None for part in partitions):
        return {"from": min(cast("dict[str, str]", part)["from"] for part in partitions),
                "to": max(cast("dict[str, str]", part)["to"] for part in partitions)}  # fmt: skip
    if mapper_name not in DATED_IDENTITY:
        return None
    dates = _dates(workspace, mapper_name, item.target)
    return None if dates is None else {"from": dates[0].isoformat(), "to": dates[1].isoformat()}


def maintenance_spec(  # noqa: PLR0913 -- the template and every field maintenance advances
    workspace: Workspace,
    template: Mapping[str, object],
    *,
    parent: str | None,
    pin: Mapping[str, str],
    step: Step,
    identity: Mapping[str, str] | None,
    context: Sequence[Mapping[str, str]] = (),
) -> bytes:
    """The template's canonical spec with only the maintenance fields advanced.

    ``context`` is the route's earlier tables, pinned after the new one.
    """
    spec = cast("dict[str, object]", json.loads(json.dumps(template)))
    target = cast("dict[str, object]", spec["target"])
    target["parent"] = parent
    spec["sources"] = [dict(pin), *(dict(item) for item in context)]
    spec["partition"] = (
        None
        if step.partition is None
        else {"from": step.partition[0].isoformat(), "to": step.partition[1].isoformat()}
    )
    for key in ("mapper", "time_rules", "quality_rules"):
        spec[key] = _refreshed(workspace, spec[key])
    if identity is not None and spec.get("identity_snapshot") is not None:
        spec["identity_snapshot"] = dict(identity)
    spec["tombstone_policy"] = {"mode": "never"}
    return formats.canonical(spec)


def _record(  # noqa: PLR0913 -- the source, its steps and the identity it resolved with
    workspace: Workspace,
    dataset_id: str,
    pin: Mapping[str, str],
    steps: Sequence[Mapping[str, object]],
    *,
    resolution: Mapping[str, object] | None,
    now_us: int,
) -> str | None:
    version = workspace.state.execute(
        "SELECT version FROM dataset_versions WHERE dataset_id=? AND status='committed' "
        "ORDER BY sequence DESC LIMIT 1",
        (dataset_id,),
    ).fetchone()
    if version is None:
        return None
    published = any(step.get("published") for step in steps)
    unresolved = sum(int(cast("int", step.get("unresolved_token_count") or 0)) for step in steps)
    reason: dict[str, object] = {
        "source": dict(pin),
        "steps": [
            {
                key: step.get(key)
                for key in ("partition", "spec_sha256", "generation_id", "published",
                            "unresolved_token_count")
            }
            for step in steps
        ],
    }  # fmt: skip
    key = f"maintain/{dataset_id}/{pin['source_id']}/{pin['table']}"
    result = "promoted" if published else "unchanged"
    if unresolved:
        # Planned again under other identity-key members, so each set records once.
        reason["identity"] = None if resolution is None else dict(resolution)
        key += "/unresolved/" + ("" if resolution is None else str(resolution["key_sha256"]))
        result = UNRESOLVED
    check_id = "qc-" + hashlib.sha256(key.encode()).hexdigest()
    with atomic(workspace.state):
        workspace.state.execute(
            "INSERT INTO quality_checks(check_id, dataset_id, version, rule_id, rule_version, "
            "result, reason, checked_at_us) VALUES (?,?,?,?,?,?,?,?) "
            "ON CONFLICT(check_id) DO NOTHING",
            (
                check_id,
                dataset_id,
                str(version[0]),
                *CHECK_RULE,
                result,
                formats.canonical(reason).decode(),
                now_us,
            ),
        )
    return check_id


def _promote_source(  # noqa: PLR0913 -- one source's steps and the run's inputs
    workspace: Workspace,
    run: DatasetRun,
    template: Mapping[str, object],
    item: Candidate,
    *,
    apply: bool,
    identity: Mapping[str, str] | None,
    resolution: KeyMembers | None,
    identities: SharedInputs,
    budget: ComputeBudget | None,
    now_us: int,
    evaluate: bool = True,
    context: Sequence[Mapping[str, str]] = (),
) -> dict[str, object]:
    results: list[dict[str, object]] = []
    outcome: dict[str, object] = {"source_id": item.pin["source_id"], "rows": item.rows}
    for step in _steps(workspace, template, run.mapper, item):
        parent = dataset_head(workspace, run.dataset_id)
        raw = maintenance_spec(workspace, template, parent=parent, pin=item.pin, step=step,
                               identity=identity, context=context)  # fmt: skip
        sha256 = hashlib.sha256(raw).hexdigest()
        partition = (
            None
            if step.partition is None
            else {"from": step.partition[0].isoformat(), "to": step.partition[1].isoformat()}
        )
        summary: dict[str, object] = {"partition": partition, "spec_sha256": sha256}
        if not evaluate:
            results.append(summary)
            continue
        try:
            result = promote(
                workspace, raw, sha256, apply=apply, budget=budget, identities=identities
            )
        except (ValueError, duckdb.Error) as error:
            # A database error (out of memory under the compute budget) refuses this
            # source; the other datasets of the pass still run.
            if apply:
                put_raw(workspace.paths.raw, raw)
            results.append({**summary, "error": str(error)})
            return {**outcome, "status": "refused", "steps": results}
        summary.update({key: result[key] for key in _SUMMARY if key in result})
        results.append(summary)
        if result.get("blocking") or result.get("refusals"):
            return {**outcome, "status": "refused", "steps": results}
    published = any(step.get("published") for step in results)
    status = "promoted" if published else "unchanged" if apply else "planned"
    recorded = None
    if any(step.get("unresolved_token_count") for step in results):
        if resolution is not None:
            recorded = resolution.recorded(_key_scope(workspace, run.mapper, item, results))
        status = UNRESOLVED if apply else status
        outcome["identity"] = recorded
    if apply:
        outcome["check_id"] = _record(workspace, run.dataset_id, item.pin, results,
                                      resolution=recorded, now_us=now_us)  # fmt: skip
    return {**outcome, "status": status, "steps": results}


def _source_timing(
    run: DatasetRun, item: Candidate, reason: str, result: Mapping[str, object], seconds: float
) -> dict[str, object]:
    """One ``source_timings`` entry, from counters the source's step reports already hold."""
    steps = cast("list[dict[str, object]]", result["steps"])
    written = 0
    for step in steps:
        operations = step.get("operations")
        if step.get("published") and isinstance(operations, dict):
            written += sum(int(count) for count in operations.values())
    return {
        "dataset_id": run.dataset_id,
        "source_id": item.pin["source_id"],
        "table": item.pin["table"],
        "reason": reason,
        "status": result["status"],
        "steps": len(steps),
        "seconds": seconds,
        "rows_read": sum(int(cast("int", step.get("source_rows") or 0)) for step in steps),
        "rows_written": written,
    }


def promote_datasets(  # noqa: PLR0913 -- the pass's explicit inputs
    workspace: Workspace,
    *,
    apply: bool,
    identity: Mapping[str, str] | None = None,
    identity_failed: bool = False,
    budget: ComputeBudget | None = None,
    now_us: int,
    routes: Sequence[Route] = ROUTES,
    evaluate: bool = True,
    start: Collection[str] = (),
) -> dict[str, object]:
    """Plan, or apply in order, every route's new sources as the next generations.

    A plan with ``evaluate`` false lists each new source's steps and specs without
    planning their promotions. With ``identity_failed`` (the run's identity stage did not
    complete), a route whose template pins an identity snapshot promotes nothing. A
    dataset named in ``start`` whose chain holds no generation of a route's mappers starts
    from the route's declared ``start`` template. Every source of the pass resolves with
    identity rows read and verified once per snapshot and key (``SharedInputs``): the pass
    writes no identity registry.

    The pass runs under at most ``PROMOTE_MEMORY_BYTES`` of DuckDB memory. Above it, DuckDB
    keeps the blocks its scans of the long domain chains read cached up to the limit, so the
    process holds the whole share for the stage; a plan's working set spills instead.
    """
    if apply and not evaluate:
        raise ValueError("an applied maintenance promotion evaluates every step")
    with _lowered_market_limit(workspace, PROMOTE_MEMORY_BYTES):
        return _promote_datasets(
            workspace,
            apply=apply,
            identity=identity,
            identity_failed=identity_failed,
            budget=budget,
            now_us=now_us,
            routes=routes,
            evaluate=evaluate,
            start=start,
        )


PROMOTE_MEMORY_BYTES: Final = 4 * 1024**3
"""DuckDB's memory limit while a maintenance pass promotes, when the connection's is higher."""


def _promote_datasets(  # noqa: PLR0913 -- the pass's explicit inputs
    workspace: Workspace,
    *,
    apply: bool,
    identity: Mapping[str, str] | None,
    identity_failed: bool,
    budget: ComputeBudget | None,
    now_us: int,
    routes: Sequence[Route],
    evaluate: bool,
    start: Collection[str],
) -> dict[str, object]:
    began = time.perf_counter()
    identities = SharedInputs(workspace)
    try:
        runs = _promote_routes(
            workspace,
            apply=apply,
            identity=identity,
            identity_failed=identity_failed,
            identities=identities,
            budget=budget,
            now_us=now_us,
            routes=routes,
            evaluate=evaluate,
            start=start,
        )
    finally:
        identities.close()
    routed = time.perf_counter()
    standing = standing_unresolved(workspace)
    stood = time.perf_counter()
    unmapped_tables = unmapped(workspace)
    ended = time.perf_counter()
    refused = [run.dataset_id for run in runs if run.status == "refused"]
    unresolved = sorted({run.dataset_id for run in runs for item in run.sources
                         if item["status"] == UNRESOLVED})  # fmt: skip
    reasons: dict[str, int] = {}
    for run in runs:
        for why, count in run.replanned.items():
            reasons[why] = reasons.get(why, 0) + count
    return {
        "mode": "apply" if apply else "plan",
        "datasets": [run.report() for run in runs],
        "refused": refused,
        "unresolved": unresolved,
        "replanned_waiting": {
            "sources": sum(reasons.values()),
            "reasons": dict(sorted(reasons.items())),
        },
        "standing_unresolved": standing,
        "unmapped": unmapped_tables,
        "provider_calls": 0,
        "source_timings": [timing for run in runs for timing in run.timings],
        "phase_seconds": {
            "routes": round(routed - began, 3),
            "standing_unresolved": round(stood - routed, 3),
            "unmapped": round(ended - stood, 3),
        },
    }


def _promote_routes(  # noqa: PLR0913 -- the pass's explicit inputs
    workspace: Workspace,
    *,
    apply: bool,
    identity: Mapping[str, str] | None,
    identity_failed: bool,
    identities: SharedInputs,
    budget: ComputeBudget | None,
    now_us: int,
    routes: Sequence[Route],
    evaluate: bool,
    start: Collection[str],
) -> list[DatasetRun]:
    linked = _linked(workspace)
    shas = {str(row["source_id"]): str(row["sha256"]) for row in list_sources(workspace)}
    runs: list[DatasetRun] = []
    members: dict[tuple[object, ...], KeyMembers] = {}
    for route in routes:
        for dataset_id in _datasets(workspace, route.dataset_id):
            run = DatasetRun(dataset_id, route.mapper)
            runs.append(run)
            run.skipped["done"] = 0
            run.head = dataset_head(workspace, dataset_id)
            found, blocked = _run_template(workspace, run, route, identity, start)
            # The chain continues with the mapper its latest generation used.
            run.mapper = route.mapper if found is None else found[1]
            resolution = (
                None
                if found is None
                else _resolution(
                    workspace, found[2], run.mapper, identity, identities, members=members
                )
            )
            done, waiting = _done(workspace, dataset_id, resolution)
            pending = candidates(workspace, route, linked, shas, run.skipped, done=done)
            for item in pending:
                why = waiting.get((item.pin["source_id"], item.pin["table"]))
                if why is not None:
                    run.replanned[why] = run.replanned.get(why, 0) + 1
            if found is None:
                reason = blocked or ("no_head" if run.head is None else "no_template")
                run.status = reason if pending else "current"
                run.skipped[reason] = len(pending)
                continue
            digest, _, template = found
            run.template = None if run.started else digest
            if identity_failed and template.get("identity_snapshot") is not None:
                # Without this run's snapshot, new listings would resolve against an older one.
                run.status = "identity_unavailable" if pending else "current"
                run.skipped["identity_unavailable"] = len(pending)
                continue
            lists = None if route.context is None or not pending else route.context(workspace)
            for item in pending:
                began = time.perf_counter()
                result = _promote_source(
                    workspace,
                    run,
                    template,
                    item,
                    apply=apply,
                    identity=identity,
                    resolution=resolution,
                    identities=identities,
                    budget=budget,
                    now_us=now_us,
                    evaluate=evaluate,
                    context=() if lists is None else lists(item),
                )
                seconds = round(time.perf_counter() - began, 3)
                reason = waiting.get((item.pin["source_id"], item.pin["table"]), "new")
                run.timings.append(_source_timing(run, item, reason, result, seconds))
                run.sources.append(result)
                if result["status"] == "refused":
                    run.status = "refused"
            if run.status != "refused" and run.sources:
                run.status = "advanced" if apply else "planned"
            run.head = dataset_head(workspace, dataset_id)
    return runs


type _SourceKey = tuple[str, str, str]
"""A ``maintain_source@1`` record's dataset, source and table."""


def _source_records(
    workspace: Workspace, dataset: str | None = None
) -> tuple[dict[_SourceKey, tuple[int, bool, dict[str, object]]], dict[_SourceKey, int],
           set[_SourceKey]]:  # fmt: skip
    """Per source (of ``dataset``, else of every dataset): its latest record, its first
    ``unresolved`` instant, and whether one published."""
    latest: dict[_SourceKey, tuple[int, bool, dict[str, object]]] = {}
    first: dict[_SourceKey, int] = {}
    published: set[_SourceKey] = set()
    for dataset_id, result, reason, checked in workspace.state.execute(
        "SELECT dataset_id, result, reason, checked_at_us FROM quality_checks "
        "WHERE rule_id=? AND coalesce(dataset_id=?, true) ORDER BY checked_at_us, check_id",
        (CHECK_RULE[0], dataset),
    ):
        body = cast("dict[str, object]", json.loads(str(reason)))
        pin = cast("dict[str, str]", body["source"])
        key = (str(dataset_id), pin["source_id"], pin["table"])
        waiting = result == UNRESOLVED
        prior = latest.get(key)
        # A settled record of the same instant outranks an unresolved one.
        if prior is None or int(checked) > prior[0] or (int(checked) == prior[0] and not waiting):
            latest[key] = (int(checked), waiting, body)
        if waiting:
            first.setdefault(key, int(checked))
        steps = cast("list[dict[str, object]]", body.get("steps") or [])
        if any(step.get("published") for step in steps):
            published.add(key)
    return latest, first, published


def standing_unresolved(workspace: Workspace) -> dict[str, dict[str, object]]:
    """Per dataset, the sources whose latest ``maintain_source@1`` record is ``unresolved``.

    Read from the persisted records alone, so a dataset that brought no new source this
    pass is listed as long as its sources wait. ``sources`` counts them, ``rows`` sums
    their source tables' rows (a source whose table can no longer be listed, a retired one,
    is counted in ``rows_unavailable`` instead), ``unresolved_tokens`` sums the identity
    tokens their latest records left unresolved, ``unpublished_sources`` counts those
    no record ever published (a source planned again after it published records an empty
    delta, which publishes nothing but leaves its rows published), and ``oldest_date`` is
    the earliest partition date they cover (the UTC date of the first such record for an
    unpartitioned source).
    A dataset without one is not listed. A US daily price dataset (``us_symbols.covers``)
    also counts those sources' rows by reason, symbol class and disposition as the current
    registry and US lists judge them (``us_symbols.unresolved_breakdown``).
    """
    latest, first, published = _source_records(workspace)
    summary: dict[str, dict[str, object]] = {}
    tables: dict[str, list[tuple[str, str]]] = {}
    for (dataset_id, source_id, table), (_, waiting, body) in sorted(latest.items()):
        if not waiting:
            continue
        tables.setdefault(dataset_id, []).append((source_id, table))
        entry = summary.setdefault(dataset_id, {
            "sources": 0, "rows": 0, "rows_unavailable": 0, "unresolved_tokens": 0,
            "unpublished_sources": 0, "oldest_date": None})  # fmt: skip
        steps = cast("list[dict[str, object]]", body.get("steps") or [])
        entry["sources"] = cast("int", entry["sources"]) + 1
        try:
            rows = next(int(cast("int", item["rows"])) for item in list_tables(workspace, source_id)
                        if item["name"] == table)  # fmt: skip
        except (ValueError, StopIteration):
            entry["rows_unavailable"] = cast("int", entry["rows_unavailable"]) + 1
        else:
            entry["rows"] = cast("int", entry["rows"]) + rows
        entry["unresolved_tokens"] = cast("int", entry["unresolved_tokens"]) + sum(
            int(cast("int", step.get("unresolved_token_count") or 0)) for step in steps
        )
        if (dataset_id, source_id, table) not in published:
            entry["unpublished_sources"] = cast("int", entry["unpublished_sources"]) + 1
        days = [
            cast("dict[str, str]", step["partition"])["from"]
            for step in steps
            if step.get("partition") is not None
        ]
        recorded_at = _EPOCH + timedelta(microseconds=first[dataset_id, source_id, table])
        oldest = min(days) if days else recorded_at.date().isoformat()
        if entry["oldest_date"] is None or oldest < cast("str", entry["oldest_date"]):
            entry["oldest_date"] = oldest
    us_symbols.add_breakdowns(workspace, summary, tables)
    _add_delisted_breakdowns(workspace, summary, tables)
    return summary


DELISTED_DATASET: Final = "status.us.eodhd"


def _add_delisted_breakdowns(
    workspace: Workspace,
    summary: dict[str, dict[str, object]],
    tables: Mapping[str, list[tuple[str, str]]],
) -> None:
    for dataset_id, entry in summary.items():
        if _base(dataset_id) == DELISTED_DATASET:
            entry.update(delisted_breakdown(workspace, tables[dataset_id]))


def delisted_breakdown(
    workspace: Workspace, tables: Sequence[tuple[str, str]]
) -> dict[str, object]:
    """The rows of waiting US delisted lists by why their ISIN names no instrument now.

    Judged against the registry's current FMP and EODHD ``isin`` owners, as the engine
    resolves:
    ``isin_missing`` (no ISIN: never derived, risk 7), ``isin_invalid``,
    ``isin_unregistered``, ``isin_ambiguous`` (several instruments) or ``resolved`` (the
    source waits for the next promotion), and the same by symbol class. SELECT only.
    """
    owners = us_symbols.read_registry(workspace.state).owners
    targets = {
        (table.source_id, str(table.entry["name"])): str(table.entry["target"])
        for table in committed_tables(workspace, us_symbols.SOURCE_PREFIX)
        if table.store == "market"
    }
    found: list[tuple[str, str, int]] = []
    for key in tables:
        if key not in targets:
            continue
        for value, label, count in workspace.market.execute(
            f"SELECT isin, type, count(*) FROM {_quote(targets[key])} "  # noqa: S608 -- a quoted table
            f"WHERE {_US_DELISTED} GROUP BY ALL ORDER BY ALL"
        ).fetchall():
            reason = us_symbols.isin_reason(value)
            if reason is None:
                named = owners.get(str(value), frozenset())
                reason = ("isin_unregistered" if not named else
                          "isin_ambiguous" if len(named) > 1 else us_symbols.RESOLVED)  # fmt: skip
            found.append((reason, us_symbols.symbol_class(label), int(count)))
    reasons: dict[str, int] = {}
    classes: dict[str, dict[str, int]] = {}
    for reason, kind, count in found:
        reasons[reason] = reasons.get(reason, 0) + count
        within = classes.setdefault(reason, {})
        within[kind] = within.get(kind, 0) + count
    return {
        "rows_by_reason": dict(sorted(reasons.items())),
        "rows_by_class": {reason: dict(sorted(kinds.items()))
                          for reason, kinds in sorted(classes.items())},
    }  # fmt: skip


def unmapped(workspace: Workspace) -> dict[str, int]:
    """Nonempty collected tables of each dataset that no registered mapper promotes yet."""
    counts: dict[str, int] = {}
    for dataset_id, prefix, name, accept in UNMAPPED:
        for table in committed_tables(workspace, prefix):
            entry = table.entry
            if table.store != "market" or entry["name"] != name or not entry["rows"]:
                continue
            if accept is not None:
                target = _quote(str(entry["target"]))
                row = workspace.market.execute(
                    f"SELECT bool_and(coalesce(({accept}), false)) FROM {target}"  # noqa: S608 -- fixed predicates over a quoted table
                ).fetchone()
                if row is None or row[0] is not True:
                    continue
            counts[dataset_id] = counts.get(dataset_id, 0) + 1
    return dict(sorted(counts.items()))


# --- data freshness ---------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Expectation:
    """How far a dataset's data should reach at a run, and when it is stale.

    ``session``: the venue's last session closed by the run; ``previous_day``: the day
    before the run's date at the venue (OpenDART answers a day's filings the next day).
    Both count the lag in the venue's sessions. ``series``: each series' own period,
    inferred from its latest observation periods, is expected once one further period has
    passed after it ends; the lag counts periods and the dataset's is its worst series.
    ``listing``: the latest listing date the dataset's collected KIND lists name; the lag
    counts the venue's sessions after the data up to it, so a listing no event reaches yet
    (an unresolved short code) shows as lag.
    ``none``: no date the data must reach (declared calendars, event domains).
    ``stale_after`` is the lag above which the dataset is stale; ``collector`` is the
    maintenance stage that collects its sources. ``series_stale_after`` replaces
    ``stale_after`` for the series it names (a daily series published once a week), and a
    ``series`` dataset is stale when any series lags above its own threshold.
    ``zero_promotion_after`` replaces ``STALE_AFTER_ZERO_PROMOTION_RUNS`` for the dataset.
    ``zone`` is the zone whose date an instant domain's ``data_through`` counts in (UTC
    when None).
    """

    kind: Literal["session", "previous_day", "series", "listing", "none"]
    calendar: str | None = None
    stale_after: int | None = None
    collector: str | None = None
    series_stale_after: Mapping[str, int] = field(default_factory=dict)
    zero_promotion_after: int | None = None
    zone: str | None = None


# The one place freshness thresholds live. A catalog dataset that is not frozen has an entry.
FRESHNESS: Final[Mapping[str, Expectation]] = {
    "prices.kr.eodhd": Expectation("session", "XKRX", 2, "qveris"),
    "prices.kr.eodhd.ref": Expectation("session", "XKRX", 2, "qveris"),
    "prices.us.eodhd": Expectation("session", "XNYS", 2, "qveris"),
    "actions.us.eodhd": Expectation("session", "XNYS", 5, "qveris"),
    "actions.kr.eodhd": Expectation("session", "XKRX", 20, "qveris"),
    "filings.us.sec": Expectation("session", "XNYS", 2, "sec"),
    "fundamentals.us.sec": Expectation("session", "XNYS", 5, "sec"),
    "filings.kr.dart": Expectation("previous_day", "XKRX", 2, "dart"),
    "fundamentals.kr.dart": Expectation("previous_day", "XKRX", 5, "dart"),
    # H.10 publishes the previous week's daily rates each Monday (the next business day after
    # a holiday): a Friday is four periods behind on the Monday run, five in a holiday week.
    "macro.us.alfred": Expectation(
        "series", stale_after=2, collector="fred", series_stale_after={"DEXKOUS": 5, "DTWEXBGS": 5}
    ),
    # The same weekly release advances the head once a week: six runs without a promotion
    # in a normal week, seven in a holiday week.
    "fx.usdkrw.fred": Expectation(
        "series", stale_after=5, collector="fred", zero_promotion_after=7
    ),
    "fx.usdkrw.eodhd": Expectation("session", "XNYS", 5, "qveris"),
    "macro.kr.bok": Expectation("series", stale_after=2),
    "macro.kr.oecd": Expectation("series", stale_after=2),
    "sessions.xnys": Expectation("none"),
    "sessions.xkrx": Expectation("none"),
    # A listing starts at the Seoul start of its date: counted in Seoul, 2026-06-30 stays
    # 06-30. New listings wait for a weekly EODHD list to bind their ISIN.
    "status.kr.kind": Expectation("listing", "XKRX", 20, "kind", zone="Asia/Seoul"),
    "status.kr.kind.delisted": Expectation("none", collector="kind"),
    "status.us.eodhd": Expectation("none", collector="qveris"),
    "classifications.us.sec": Expectation("none"),
    "classifications.kr.kind": Expectation("none", collector="kind"),
}
# Consecutive runs whose collector succeeded while the head did not advance and the data
# was behind (or had no expected date) before a dataset is stale.
STALE_AFTER_ZERO_PROMOTION_RUNS: Final = 5
# Providers whose subscription ended: every dataset of theirs is frozen. The catalog's own
# ``frozen`` flag marks only the datasets it promotes from retained exports.
FROZEN_PROVIDERS: Final = frozenset({"norgate", "fmp"})
_SERIES_PERIODS: Final = 12
_UTC_DAY: Final = "(DATE '1970-01-01' + CAST(floor({} / 86400000000.0) AS INTEGER))"
# The instant whose date says how far an instant domain's data reaches.
_INSTANTS: Final[Mapping[str, str]] = {
    "instrument_status": '"effective_from_us"',
    "fundamentals": '"available_at_us"',
    "fx_rates": '"fixing_at_us"',
    "feature_values": '"feature_at_us"',
}
# The column (or UTC date of an instant) that says how far each domain's data reaches.
DATA_DATES: Final[Mapping[str, str]] = {
    "prices": '"session_date"',
    "corporate_actions": '"ex_date"',
    "macro_observations": '"observation_period"',
    "filings": '"filed_date"',
    "classifications": '"effective_from"',
    "calendar_sessions": '"session_date"',
    "estimates": '"target_period"',
    **{domain: _UTC_DAY.format(column) for domain, column in _INSTANTS.items()},
}
_SERIES_KEYS: Final = {"macro_observations": '"series_id"',
                       "fx_rates": '("base_currency" || \'/\' || "quote_currency")'}  # fmt: skip


def _base(dataset_id: str) -> str:
    entry = catalog_entry(dataset_id)
    return dataset_id if entry is None else entry.dataset_id


def frozen(dataset_id: str) -> bool:
    """Whether the dataset's provider stopped: the catalog's flag or a frozen provider."""
    entry = catalog_entry(dataset_id)
    return (entry is not None and entry.frozen) or bool(
        FROZEN_PROVIDERS & set(_base(dataset_id).split("."))
    )


def stale_after_zero_promotion(dataset_id: str) -> int:
    """The runs without a promotion after which the dataset is ``stale`` (``zero_promotion``)."""
    found = FRESHNESS.get(_base(dataset_id))
    override = None if found is None else found.zero_promotion_after
    return STALE_AFTER_ZERO_PROMOTION_RUNS if override is None else override


def collector(dataset_id: str) -> str | None:
    """The maintenance stage that collects the dataset's sources, if any."""
    found = FRESHNESS.get(_base(dataset_id))
    return None if found is None else found.collector


@cache
def _sessions(calendar: str) -> tuple[ZoneInfo, list[date], list[datetime]]:
    """The packaged declaration's open sessions with their close instants, in order."""
    raw = packaged_declaration(calendar)
    declaration = parse_declaration(raw, hashlib.sha256(raw).hexdigest())
    zone = ZoneInfo(declaration.timezone)
    days, closes = [], []
    for item in declaration.days():
        if item.close_local is not None:
            days.append(item.session_date)
            closes.append(item.close_local.replace(tzinfo=zone))
    return zone, days, closes


def _expected_day(expectation: Expectation, now: datetime) -> date | None:
    """The date the data should reach at ``now``; None past the packaged declaration."""
    zone, days, closes = _sessions(cast("str", expectation.calendar))
    if expectation.kind == "previous_day":
        day = now.astimezone(zone).date() - timedelta(days=1)
        return day if days and days[0] <= day < days[-1] else None
    closed = bisect_right(closes, now)
    if closed == 0 or closed == len(closes):
        return None
    return days[closed - 1]


def _session_lag(calendar: str, data: date, expected: date) -> int:
    _, days, _ = _sessions(calendar)
    return max(0, bisect_right(days, expected) - bisect_right(days, data))


# Month counts by the day gaps they span: monthly, quarterly, half-yearly, yearly.
_MONTHLY: Final = {1: (28, 31), 3: (89, 92), 6: (181, 184), 12: (365, 366)}


def _shift(day: date, cadence: int, steps: int) -> date:
    """``day`` moved by ``steps`` periods: weekdays, or calendar months for monthly cadences."""
    if cadence == 1:
        moved = day
        for _ in range(abs(steps)):
            moved += timedelta(days=1 if steps > 0 else -1)
            while moved.weekday() >= 5:  # noqa: PLR2004 -- Saturday and Sunday
                moved += timedelta(days=1 if steps > 0 else -1)
        return moved
    months = next((m for m, (low, high) in _MONTHLY.items() if low <= cadence <= high), None)
    if months is None:
        return day + timedelta(days=cadence * steps)
    index = day.year * 12 + day.month - 1 + months * steps
    year, month = divmod(index, 12)
    return date(year, month + 1, min(day.day, monthrange(year, month + 1)[1]))


def _series_lag(periods: Sequence[date], today: date) -> tuple[date, int] | None:
    """The latest expected period and the periods the series is behind it.

    A period is expected once one further period has passed after it ends, so a daily
    series' Monday is due on Wednesday and a month's on the first of the month after next.
    A series with one period has no cadence and no lag.
    """
    ordered = sorted(set(periods))
    gaps = [(later - earlier).days for earlier, later in pairwise(ordered)]
    if not gaps:
        return None
    cadence = 1 if min(gaps) <= 3 else min(gaps)  # noqa: PLR2004 -- a weekend between weekdays
    expected, lag = ordered[-1], 0
    # Data ahead of the expectation: step back to the latest period already due.
    while _shift(expected, cadence, 2) > today:
        expected = _shift(expected, cadence, -1)
    # Data behind it: every further period already due is one period of lag.
    while _shift(_shift(expected, cadence, 1), cadence, 2) <= today:
        expected = _shift(expected, cadence, 1)
        lag += 1
    return expected, lag


def _chain(workspace: Workspace, generation_id: str) -> tuple[str, list[str]]:
    chain = generation_chain(workspace.market, generation_id)
    return str(chain[-1]["domain"]), [str(marker["generation_id"]) for marker in chain]


# The rows of a chain that are still the current revision of their record: a revision a later
# generation superseded or tombstoned no longer counts, and a tombstone is no data itself.
_CURRENT: Final = (
    "op<>'TOMBSTONE' AND generation_id IN (SELECT unnest($g::VARCHAR[])) "
    "AND revision_id NOT IN (SELECT supersedes_revision_id FROM {table} "
    "WHERE supersedes_revision_id IS NOT NULL AND op IN ('SUPERSEDE', 'TOMBSTONE') "
    "AND generation_id IN (SELECT unnest($g::VARCHAR[])))"
)


def _data_through(
    workspace: Workspace, domain: str, generations: list[str], zone: str | None
) -> date | None:
    """The latest data date of the chain; an instant domain's in ``zone`` when one is given."""
    instant = _INSTANTS.get(domain) if zone is not None else None
    column = DATA_DATES.get(domain) if instant is None else instant
    if column is None:
        return None
    current = _CURRENT.format(table=_quote(domain))
    row = workspace.market.execute(
        f"SELECT max({column}) FROM {_quote(domain)} WHERE {current}",  # noqa: S608 -- code-owned columns and tables
        {"g": generations},
    ).fetchone()
    if row is None or row[0] is None or instant is None:
        return None if row is None else cast("date | None", row[0])
    moment = _EPOCH + timedelta(microseconds=int(row[0]))
    return moment.astimezone(ZoneInfo(cast("str", zone))).date()


def _listed_through(workspace: Workspace) -> date | None:
    """The latest ``listed_on`` any committed KIND list (``kind.status@1``'s shape) names."""
    days: list[date] = []
    for table in committed_tables(workspace, _KIND_LISTS):
        entry = table.entry
        if (table.store != "market" or entry["name"] != "listings" or not entry["rows"]
                or "listed_on" not in table.columns):  # fmt: skip
            continue
        row = workspace.market.execute(
            f"SELECT max(TRY_CAST(listed_on AS DATE)) FROM {_quote(str(entry['target']))}"  # noqa: S608 -- a quoted table
        ).fetchone()
        if row is not None and row[0] is not None:
            days.append(cast("date", row[0]))
    return max(days, default=None)


def _unresolved_listings(workspace: Workspace, dataset_id: str) -> int | None:
    """The short codes the newest promoted KIND lists of the dataset left unresolved.

    Summed from the latest ``maintain_source@1`` record of each list of the latest Seoul
    collection date (a list's partition); None before maintenance recorded one.
    """
    latest, _, _ = _source_records(workspace, dataset_id)
    found: dict[str, int] = {}
    for _, _, body in latest.values():
        for step in cast("list[dict[str, object]]", body.get("steps") or []):
            partition = cast("dict[str, str] | None", step.get("partition"))
            if partition is not None:
                tokens = int(cast("int", step.get("unresolved_token_count") or 0))
                found[partition["from"]] = found.get(partition["from"], 0) + tokens
    return found[max(found)] if found else None


def _survivorship(workspace: Workspace, generations: list[str]) -> str:
    """``unverified`` for a status chain without a delisting; ``delisting_events`` otherwise."""
    row = workspace.market.execute(
        "SELECT count(*) FROM instrument_status WHERE status='delisted' AND "  # noqa: S608 -- the code-owned predicate
        + _CURRENT.format(table="instrument_status"),
        {"g": generations},
    ).fetchone()
    return "delisting_events" if row is not None and row[0] else "unverified"


def _series_periods(
    workspace: Workspace, domain: str, generations: list[str]
) -> dict[str, list[date]]:
    key, column = _SERIES_KEYS[domain], DATA_DATES[domain]
    found: dict[str, list[date]] = {}
    for series, period in workspace.market.execute(
        f"SELECT s, d FROM (SELECT DISTINCT {key} AS s, {column} AS d FROM {_quote(domain)} "  # noqa: S608 -- code-owned columns and tables
        f"WHERE {_CURRENT.format(table=_quote(domain))}) "
        f"QUALIFY row_number() OVER (PARTITION BY s ORDER BY d DESC) <= {_SERIES_PERIODS}",
        {"g": generations},
    ).fetchall():
        found.setdefault(str(series), []).append(cast("date", period))
    return found


def _series_freshness(
    workspace: Workspace,
    expectation: Expectation,
    domain: str,
    generations: list[str],
    now: datetime,
) -> tuple[date, int, list[str]] | None:
    """The latest expected period, the worst lag and the series above their own threshold."""
    today = now.astimezone(UTC).date()
    lags = {series: found for series, periods in
            _series_periods(workspace, domain, generations).items()
            if (found := _series_lag(periods, today)) is not None}  # fmt: skip
    if not lags:
        return None
    limits = expectation.series_stale_after
    stale = sorted(
        series for series, found in lags.items()
        if found[1] > limits.get(series, cast("int", expectation.stale_after))
    )  # fmt: skip
    return max(found[0] for found in lags.values()), max(found[1] for found in lags.values()), stale


def _lag(  # noqa: PLR0913, PLR0917 -- the head's chain, its data date and the result it fills
    workspace: Workspace,
    dataset_id: str,
    chain: tuple[str, list[str]],
    data: date,
    now: datetime,
    result: dict[str, object],
) -> tuple[date | None, int | None]:
    """The date the data should reach and its lag; fills the expectation's own fields."""
    expectation = FRESHNESS.get(_base(dataset_id), Expectation("none"))
    domain, generations = chain
    expected: date | None = None
    lag: int | None = None
    if expectation.kind in {"session", "previous_day", "listing"}:
        expected = (_listed_through(workspace) if expectation.kind == "listing"
                    else _expected_day(expectation, now))  # fmt: skip
        if expected is not None:
            lag = _session_lag(cast("str", expectation.calendar), data, expected)
            result["lag_unit"] = "sessions"
        if expectation.kind == "listing":
            result["unresolved_listings"] = _unresolved_listings(workspace, dataset_id)
    elif expectation.kind == "series" and domain in _SERIES_KEYS:
        found = _series_freshness(workspace, expectation, domain, generations, now)
        if found is not None:
            expected, lag, result["stale_series"] = found
            result["lag_unit"] = "periods"
    return expected, lag


def freshness(
    workspace: Workspace, dataset_id: str, generation_id: str | None, now: datetime
) -> dict[str, object]:
    """How far the dataset's data reaches, how far it should, and its freshness state.

    Read-only: the market rows of the head's chain and the packaged session calendars.
    """
    result: dict[str, object] = {
        "data_through": None, "expected_through": None, "lag_sessions": None,
        "lag_unit": None, "stale_after": None, "freshness": "no_head",
        "stale_reasons": [], "stale_series": [], "zero_promotion_runs": None,
        "survivorship": None, "unresolved_listings": None,
    }  # fmt: skip
    if generation_id is None:
        return result
    domain, generations = _chain(workspace, generation_id)
    expectation = FRESHNESS.get(_base(dataset_id), Expectation("none"))
    data = _data_through(workspace, domain, generations, expectation.zone)
    result["data_through"] = None if data is None else data.isoformat()
    if domain == "instrument_status":
        result["survivorship"] = _survivorship(workspace, generations)
    if frozen(dataset_id):
        result["freshness"] = "frozen"
        return result
    if data is None:
        result["freshness"] = "no_data"
        return result
    result["freshness"] = "untracked"
    expected, lag = _lag(workspace, dataset_id, (domain, generations), data, now, result)
    if lag is None:
        return result
    result.update(expected_through=cast("date", expected).isoformat(), lag_sessions=lag,
                  stale_after=expectation.stale_after)  # fmt: skip
    stale = (bool(result["stale_series"]) if expectation.kind == "series"
             else lag > cast("int", expectation.stale_after))  # fmt: skip
    result["freshness"] = "stale" if stale else "current"
    result["stale_reasons"] = ["lag"] if stale else []
    return result


HEADS_MEMORY_BYTES: Final = 1024**3
"""DuckDB's memory limit while heads are read, when the connection's is higher."""


@contextmanager
def _lowered_market_limit(workspace: Workspace, limit: int) -> Iterator[None]:
    """Run under DuckDB memory limit ``limit`` when the connection's is higher.

    Lowering only drops cached blocks; the connection then returns to the installation's
    limits (``Workspace.reset_market_limits``).
    """
    market = workspace.market
    found = market.execute("SELECT parse_formatted_bytes(current_setting('memory_limit'))")
    if int(cast("tuple[int]", found.fetchone())[0]) <= limit:
        yield
        return
    market.execute("SET memory_limit = ?", [f"{limit}B"])
    try:
        yield
    finally:
        workspace.reset_market_limits()


def dataset_heads(workspace: Workspace, *, now: datetime) -> list[dict[str, object]]:
    """Every committed dataset's head, watermarks and data freshness at ``now``.

    A watermark is the latest ingestion time, not how far the data reaches; ``freshness``
    reports that. A catalog dataset without a committed version is listed as ``no_head``.

    Freshness scans whole domain tables, and DuckDB keeps the blocks a scan read cached up
    to its memory limit. The reads run under at most ``HEADS_MEMORY_BYTES``, which only
    drops cached blocks (the scans hold no large state).
    """
    with _lowered_market_limit(workspace, HEADS_MEMORY_BYTES):
        return _dataset_heads(workspace, now=now)


def generation_in_chain(workspace: Workspace, head_generation_id: str, generation_id: str) -> bool:
    """Whether ``generation_id`` is the head or an ancestor of it in the committed chain."""
    row = workspace.state.execute(
        "WITH RECURSIVE chain(generation_id, parent_generation_id) AS ("
        "SELECT generation_id, parent_generation_id FROM dataset_versions "
        "WHERE generation_id=? AND status='committed' "
        "UNION ALL SELECT v.generation_id, v.parent_generation_id FROM dataset_versions v "
        "JOIN chain c ON v.generation_id=c.parent_generation_id WHERE v.status='committed') "
        "SELECT 1 FROM chain WHERE generation_id=? LIMIT 1",
        (head_generation_id, generation_id),
    ).fetchone()
    return row is not None


def _dataset_heads(workspace: Workspace, *, now: datetime) -> list[dict[str, object]]:
    heads: list[dict[str, object]] = []
    for dataset_id, version, sequence, rows, generation_id in workspace.state.execute(
        "SELECT dataset_id, version, sequence, row_count, generation_id FROM dataset_versions v "
        "WHERE status='committed' AND sequence=(SELECT max(sequence) FROM dataset_versions w "
        "WHERE w.dataset_id=v.dataset_id AND w.status='committed') ORDER BY dataset_id"
    ).fetchall():
        watermarks = {
            f"{provider}/{partition}": {"through_us": int(through), "version": str(committed)}
            for provider, partition, through, committed in workspace.state.execute(
                "SELECT provider, partition_id, through_us, committed_version FROM watermarks "
                "WHERE dataset_id=? ORDER BY provider, partition_id",
                (dataset_id,),
            )
        }
        heads.append(
            {
                "dataset_id": str(dataset_id),
                "version": str(version),
                "sequence": int(sequence),
                "generation_id": str(generation_id),
                "rows": int(rows),
                "watermarks": watermarks,
                **freshness(workspace, str(dataset_id), str(generation_id), now),
            }
        )
    listed = {str(item["dataset_id"]) for item in heads}
    heads.extend(
        {"dataset_id": entry.dataset_id, "version": None, "sequence": None,
         "generation_id": None, "rows": 0, "watermarks": {},
         **freshness(workspace, entry.dataset_id, None, now)}
        for entry in CATALOG if entry.dataset_id not in listed
    )  # fmt: skip
    heads.sort(key=lambda item: str(item["dataset_id"]))
    return heads
