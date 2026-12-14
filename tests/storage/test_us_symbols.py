"""Dated EODHD US symbol lists continue US ticker claims day by day (``eodhd.us_symbol_list@1``).

Lists are synthetic EODHD exchange-symbol jobs (``tests.storage.kr_identity_support``) asked
for ``US``; every ticker, asset ID and ISIN is made up, and the ISINs only carry valid check
digits. The registered claims a list continues are synthetic registry rows.
"""

# ruff: noqa: PLR2004 -- synthetic counts are the expected values
from __future__ import annotations

import hashlib
from collections.abc import Iterator
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import cast

import pytest

from aegis_alpha.storage import identity as identity_registry
from aegis_alpha.storage import maintain_identity, maintain_promotion, us_symbols
from aegis_alpha.storage.identity import (
    mint_instrument,
    parse_registry,
    register_identities,
    snapshot_identities,
)
from aegis_alpha.storage.kr_identity import UNBOUNDED, SourceRows, eodhd_unit, import_unit
from aegis_alpha.storage.maintain_promotion import (
    KeyMembers,
    Route,
    promote_datasets,
    standing_unresolved,
)
from aegis_alpha.storage.promotion import formats
from aegis_alpha.storage.promotion.engine import promote
from aegis_alpha.storage.us_identity import (
    UsRegistry,
    check_registered,
    listed_claims,
    session_start_us,
)
from aegis_alpha.storage.us_symbols import (
    MAX_BRIDGE_DAYS,
    OUT_OF_SCOPE_CLASSES,
    Held,
    Registry,
    build_symbol_claims,
    covered_day,
    disposition,
    symbol_class,
)
from aegis_alpha.storage.workspace import Workspace, initialize, open_workspace
from tests.storage.elapsed_support import SteppedClock
from tests.storage.kr_identity_support import bad_check_digit, eodhd_job, isin, symbol
from tests.storage.promotion_support import add_source, at, bar, spec

A, B, C = "900001", "900002", "900003"
IA, IB, IC = (mint_instrument("norgate_assetid", value) for value in (A, B, C))
ISIN_A, ISIN_B, ISIN_C = isin("000000011", "US"), isin("000000022", "US"), isin("000000033", "US")
TUE, WED, THU, FRI = date(2026, 9, 8), date(2026, 9, 9), date(2026, 9, 10), date(2026, 9, 11)
MON = date(2026, 9, 14)
NEW_YORK = "America/New_York"
DAY_RULE = {"rule": "local_day_end@1", "basis": "record", "input": "session_date",
            "args": {"timezone": NEW_YORK}}  # fmt: skip
FLOATS = dict.fromkeys(("open", "high", "low", "close", "volume"), "float_shortest@1")
US = "provider_symbol LIKE '%.US'"
ROUTE = Route("prices.us.eodhd", "eodhd.bars@1", "synthetic-kr-bars-", "bars", US)


def _us(moment: datetime) -> int:
    return (moment - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


def _evening(day: date) -> str:
    """22:00 UTC: after the New York close, in summer and in winter."""
    return f"{day.isoformat()}T22:00:00Z"


def _row(code: str, value: str | None, *, currency: str = "USD") -> dict[str, object]:
    return symbol(code, value, exchange="NYSE", currency=currency)


def _list(retrieved: str, rows: list[dict[str, object]]) -> SourceRows:
    return eodhd_unit(*eodhd_job(rows, exchange="US", retrieved=retrieved)).source_rows()


def _base(token: str, instrument: str, through: date) -> Held:
    """A registered master or export claim ending after its last session ``through``."""
    end = session_start_us(through + timedelta(days=1))
    return Held(token, instrument, session_start_us(date(2001, 2, 5)), end, listed=False)


def _registry(*held: Held, owners: dict[str, set[str]] | None = None) -> Registry:
    found = owners if owners is not None else {ISIN_A: {IA}, ISIN_B: {IB}, ISIN_C: {IC}}
    return Registry(held, {key: frozenset(value) for key, value in found.items()},
                    {IA: A, IB: B, IC: C})  # fmt: skip


def _claims(document: dict[str, object]) -> list[tuple[str, str, int, int]]:
    rows = cast("list[dict[str, object]]", document["assertions"])
    return [
        (str(row["token"]), str(cast("dict[str, str]", row["instrument"])["anchor_token"]),
         cast("int", row["valid_from_us"]), cast("int", row["valid_to_us"]))
        for row in rows
    ]  # fmt: skip


def _day(token: str, assetid: str, day: date) -> tuple[str, str, int, int]:
    return (token, assetid, session_start_us(day), session_start_us(day + timedelta(days=1)))


def test_each_observed_day_after_the_export_continues_the_ticker_for_that_day_only() -> None:
    lists = [_list(_evening(WED), [_row("AAA", ISIN_A)]),
             _list(_evening(THU), [_row("AAA", ISIN_A)])]  # fmt: skip
    built = build_symbol_claims(lists, _registry(_base("AAA.US", IA, TUE)))
    document = built.document()
    assert _claims(document) == [_day("AAA.US", A, WED), _day("AAA.US", A, THU)]
    (first, _) = cast("list[dict[str, object]]", document["assertions"])
    # Known from the evening list that observed the day, never earlier.
    assert first["known_from_us"] == _us(datetime(2026, 9, 9, 22, tzinfo=UTC))
    assert str(first["source_snapshot_id"]).startswith("sl:qveris-eodhd-exchange-symbols-")
    report = built.report()
    assert report["registry_through"] == TUE.isoformat()
    assert report["history_gap"] is None
    assert report["observation_gaps"] == []
    assert report["unresolved_days"] == {}


def _span_claim(token: str, assetid: str, first: date, last: date) -> tuple[str, str, int, int]:
    return (token, assetid, session_start_us(first), session_start_us(last + timedelta(days=1)))


def test_a_gap_with_weekends_and_a_holiday_is_bridged_by_one_claim() -> None:
    # The registry ends after Friday 2026-11-20; the next list is Monday 11-30, after a week
    # holding Thanksgiving (11-26) and a weekend. Both ends name A for AAA.
    friday, monday = date(2026, 11, 20), date(2026, 11, 30)
    lists = [_list(_evening(monday), [_row("AAA", ISIN_A)])]
    built = build_symbol_claims(lists, _registry(_base("AAA.US", IA, friday)))
    (row,) = cast("list[dict[str, object]]", built.document()["assertions"])
    first = date(2026, 11, 21)
    assert _claims(built.document()) == [_span_claim("AAA.US", A, first, monday)]
    # It starts where the registered claim ends: no overlap, no hole.
    assert row["valid_from_us"] == session_start_us(friday + timedelta(days=1))
    assert row["known_from_us"] == _us(datetime(2026, 11, 30, 22, tzinfo=UTC))
    report = built.report()
    assert (report["bridged_symbols"], report["bridged_days"]) == (1, 6)
    (bridge,) = cast("list[dict[str, object]]", report["bridges"])
    assert (bridge["from"], bridge["through"]) == (first.isoformat(), monday.isoformat())
    assert cast("dict[str, object]", bridge["start"])["evidence"] == "registered"
    gap = cast("dict[str, object]", report["history_gap"])
    assert (gap["from"], gap["through"], gap["weekdays"]) == ("2026-11-23", "2026-11-27", 5)
    assert (gap["bridged_symbols"], gap["unbridged_symbols"]) == (1, 0)
    # The next day continues from the registered bridge with a one-day claim.
    tuesday = monday + timedelta(days=1)
    bridged = Held("AAA.US", IA, session_start_us(first), session_start_us(tuesday), listed=True)
    later = build_symbol_claims([_list(_evening(tuesday), [_row("AAA", ISIN_A)])],
                                _registry(_base("AAA.US", IA, friday), bridged))  # fmt: skip
    assert _claims(later.document()) == [_day("AAA.US", A, tuesday)]
    assert later.report()["bridged_symbols"] == 0


def test_an_outage_between_lists_is_bridged_from_the_earlier_observation() -> None:
    # Lists Thursday and Friday, none Monday, then Tuesday: Thursday is bridged from the
    # registry (Wednesday unseen), Friday is one day, Tuesday bridges Saturday to Tuesday.
    tuesday = MON + timedelta(days=1)
    lists = [_list(_evening(day), [_row("AAA", ISIN_A)]) for day in (THU, FRI, tuesday)]
    built = build_symbol_claims(lists, _registry(_base("AAA.US", IA, TUE)))
    assert _claims(built.document()) == [
        _span_claim("AAA.US", A, WED, THU),
        _day("AAA.US", A, FRI),
        _span_claim("AAA.US", A, FRI + timedelta(days=1), tuesday),
    ]
    report = built.report()
    assert report["bridged_days"] == 2 + 2  # Wednesday-Thursday, Monday-Tuesday
    starts = [cast("dict[str, object]", item["start"])["evidence"]
              for item in cast("list[dict[str, object]]", report["bridges"])]  # fmt: skip
    assert starts[0] == "registered"
    assert str(starts[1]).startswith("sl:qveris-eodhd-exchange-symbols-")
    assert report["observation_gaps"] == [
        {"from": MON.isoformat(), "through": MON.isoformat(), "weekdays": 1}
    ]


def test_a_bridge_needs_both_ends_on_the_same_instrument_and_a_short_gap() -> None:
    monday = date(2026, 9, 21)
    held = [
        _base("AAA.US", IA, TUE),  # reused at the end: AAA names B on Monday
        _base("CCC.US", IC, TUE),  # renamed meanwhile: C held ZZZ inside the gap
        Held("ZZZ.US", IC, session_start_us(THU), session_start_us(FRI), listed=True),
    ]
    rows = [_row("AAA", ISIN_B), _row("CCC", ISIN_C), _row("NEW", ISIN_A),
            _row("BAD", bad_check_digit(ISIN_B))]  # fmt: skip
    built = build_symbol_claims([_list(_evening(monday), rows)], _registry(*held))
    assert built.assertions == []
    report = built.report()
    assert report["unresolved"] == {
        "list_isin_invalid": ["BAD.US"],
        "list_not_bracketed": ["NEW.US"],  # a new listing: nothing shows an earlier holder
        "list_symbol_moved": ["AAA.US", "CCC.US"],
    }
    assert report["bridge_unresolved"] == {"list_symbol_moved": 1}
    # Registered inside the gap: another instrument held EEE on Thursday.
    conflict = build_symbol_claims([_list(_evening(monday), [_row("EEE", ISIN_B)])], _registry(
        _base("EEE.US", IB, TUE),
        Held("EEE.US", IC, session_start_us(THU), session_start_us(FRI), listed=True),
    ))  # fmt: skip
    assert conflict.assertions == []
    assert conflict.report()["unresolved"] == {"list_registered_conflict": ["EEE.US"]}
    long_gap = build_symbol_claims([_list(_evening(monday), [_row("DDD", ISIN_A)])],
                                   _registry(_base("DDD.US", IA, date(2026, 5, 1))))  # fmt: skip
    assert long_gap.assertions == []
    assert long_gap.report()["bridge_unresolved"] == {"list_gap_too_long": 1}
    assert MAX_BRIDGE_DAYS == 120


def test_another_symbol_of_the_instrument_inside_the_gap_stops_the_bridge_in_any_order() -> None:
    # ZZZ is registered for A through 09-08. Lists name A as ZZZ on 09-07, as AAA on 09-10
    # and as ZZZ again on 09-14. AAA sorts before ZZZ, so the observations reach the index
    # out of day order; AAA on 09-10 must still stop the ZZZ bridge over 09-09 .. 09-14.
    lists = [_list(_evening(date(2026, 9, 7)), [_row("ZZZ", ISIN_A)]),
             _list(_evening(date(2026, 9, 10)), [_row("AAA", ISIN_A)]),
             _list(_evening(date(2026, 9, 14)), [_row("ZZZ", ISIN_A)])]  # fmt: skip
    built = build_symbol_claims(lists, _registry(_base("ZZZ.US", IA, date(2026, 9, 8))))
    assert built.assertions == []
    report = built.report()
    assert report["unresolved"] == {"list_not_bracketed": ["AAA.US"],
                                    "list_symbol_moved": ["ZZZ.US"]}  # fmt: skip
    assert report["bridge_unresolved"] == {"list_symbol_moved": 1}
    assert report["already_claimed"] == 1


def test_an_observation_naming_another_holder_inside_the_claim_blocks_it() -> None:
    # AAA is registered for A through Tuesday 09-08; Wednesday's list names AAA as B,
    # Thursday's as A again. Wednesday is moved, and it contradicts a bridge over it.
    lists = [_list(_evening(WED), [_row("AAA", ISIN_B)]),
             _list(_evening(THU), [_row("AAA", ISIN_A)])]  # fmt: skip
    built = build_symbol_claims(lists, _registry(_base("AAA.US", IA, TUE)))
    assert built.assertions == []
    assert built.report()["unresolved_days"] == {"list_contradicted": 1, "list_symbol_moved": 1}
    assert built.report()["bridge_unresolved"] == {"list_contradicted": 1}
    # A repeated row still names its holder: two AAA rows (B and A) on Wednesday block too.
    repeated = [_list(_evening(WED), [_row("AAA", ISIN_B), _row("AAA", ISIN_A)]),
                _list(_evening(THU), [_row("AAA", ISIN_A)])]  # fmt: skip
    assert build_symbol_claims(repeated, _registry(_base("AAA.US", IA, TUE))).assertions == []


def test_rows_naming_no_instrument_contradict_nothing() -> None:
    # Wednesday's AAA rows name no instrument (no ISIN, a bad check digit, an unregistered
    # ISIN, another currency): they neither anchor nor stop Thursday's bridge from Tuesday.
    rows = (_row("AAA", None), _row("AAA", bad_check_digit(ISIN_A)),
            _row("AAA", isin("000000099", "US")), _row("AAA", ISIN_B, currency="EUR"))  # fmt: skip
    for row in rows:
        lists = [_list(_evening(WED), [row]), _list(_evening(THU), [_row("AAA", ISIN_A)])]
        built = build_symbol_claims(lists, _registry(_base("AAA.US", IA, TUE)))
        assert _claims(built.document()) == [_span_claim("AAA.US", A, WED, THU)], row


def test_both_ends_agreeing_still_needs_a_valid_unambiguous_isin() -> None:
    monday = date(2026, 9, 21)
    shared = isin("000000088", "US")
    lists = [_list(_evening(monday), [_row("AAA", bad_check_digit(ISIN_A)), _row("BBB", shared)])]
    owners = {ISIN_A: {IA}, ISIN_B: {IB}, shared: {IA, IB}}
    built = build_symbol_claims(
        lists, _registry(_base("AAA.US", IA, TUE), _base("BBB.US", IB, TUE), owners=owners)
    )
    assert built.assertions == []
    assert built.report()["unresolved"] == {
        "list_isin_ambiguous": ["BBB.US"], "list_isin_invalid": ["AAA.US"]}  # fmt: skip
    gap = cast("dict[str, object]", built.report()["history_gap"])
    assert gap["unbridged"] == ["AAA.US", "BBB.US"]


def test_a_bridge_across_the_dst_change_spans_new_york_days() -> None:
    # 2026-11-01 ends daylight saving time: Friday 10-30 starts at 04:00 UTC, Thursday
    # 11-05 (the day after Wednesday's list) at 05:00 UTC.
    wednesday = date(2026, 11, 4)
    lists = [_list(_evening(wednesday), [_row("AAA", ISIN_A)])]
    built = build_symbol_claims(lists, _registry(_base("AAA.US", IA, date(2026, 10, 29))))
    assert _claims(built.document()) == [
        ("AAA.US", A, _us(datetime(2026, 10, 30, 4, tzinfo=UTC)),
         _us(datetime(2026, 11, 5, 5, tzinfo=UTC)))
    ]  # fmt: skip


def test_saturday_and_sunday_need_no_observation() -> None:
    lists = [_list(_evening(MON), [_row("AAA", ISIN_A)])]
    built = build_symbol_claims(lists, _registry(_base("AAA.US", IA, FRI)))
    assert _claims(built.document()) == [_day("AAA.US", A, MON)]
    assert built.report()["history_gap"] is None


def test_rejected_lists_never_bootstrap_a_reused_or_renamed_ticker() -> None:
    # Wednesday and Thursday AAA names B (reused) and ZZZ names A (renamed). A rejected
    # observation never anchors the next day, so two consecutive lists claim nothing:
    # the change waits for an independent registered claim.
    rows = [_row("AAA", ISIN_B), _row("ZZZ", ISIN_A)]
    lists = [_list(_evening(WED), rows), _list(_evening(THU), rows)]
    built = build_symbol_claims(lists, _registry(_base("AAA.US", IA, TUE)))
    assert built.assertions == []
    report = built.report()
    assert report["unresolved"] == {"list_not_bracketed": ["ZZZ.US"],
                                    "list_symbol_moved": ["AAA.US"]}  # fmt: skip
    assert report["unresolved_days"] == {"list_not_bracketed": 2, "list_symbol_moved": 2}
    # Once a registered claim shows B holding AAA on Wednesday, Thursday continues it.
    wednesday = Held("AAA.US", IB, session_start_us(WED), session_start_us(THU), listed=True)
    anchored = build_symbol_claims(lists[1:], _registry(_base("AAA.US", IA, TUE), wednesday))
    assert _claims(anchored.document()) == [_day("AAA.US", B, THU)]


def test_conflicting_or_unverifiable_rows_name_no_instrument() -> None:
    held = [_base(f"{code}.US", IA, TUE) for code in ("AAA", "BBB", "CCC", "DDD", "EEE", "FFF")]
    unknown = isin("000000099", "US")
    shared = isin("000000088", "US")
    euro = isin("000000055", "US")
    first = _list(_evening(WED), [
        _row("AAA", ISIN_A), _row("BBB", None), _row("CCC", bad_check_digit(ISIN_A)),
        _row("DDD", unknown), _row("EEE", shared), _row("FFF", euro, currency="EUR"),
        _row("GGG", ISIN_C), _row("GGG", ISIN_C), _row("HHH", ISIN_B), _row("III", ISIN_B),
    ])  # fmt: skip
    # Another list of the same day names another ISIN for AAA.
    second = _list("2026-09-09T23:00:00Z", [_row("AAA", ISIN_C)])
    owners = {ISIN_A: {IA}, ISIN_B: {IB}, ISIN_C: {IC}, shared: {IA, IB}, euro: {IC}}
    built = build_symbol_claims([first, second], _registry(*held, owners=owners))
    assert built.assertions == []
    assert built.report()["unresolved"] == {
        "list_currency_not_usd": ["FFF.US"],
        "list_isin_ambiguous": ["EEE.US"],
        "list_isin_invalid": ["CCC.US"],
        "list_isin_missing": ["BBB.US"],
        "list_isin_repeated": ["HHH.US", "III.US"],
        "list_isin_unregistered": ["DDD.US"],
        "list_observations_disagree": ["AAA.US"],
        "list_symbol_repeated": ["GGG.US"],
    }


def _kind(code: str, value: str | None, kind: str) -> dict[str, object]:
    return symbol(code, value, exchange="NYSE", kind=kind, currency="USD")


def test_every_unresolved_day_has_a_symbol_class_and_a_disposition() -> None:
    # AAA, BBB, CCC and KKK held instruments through Tuesday; the rest never had a claim.
    held = [_base("AAA.US", IA, TUE), _base("BBB.US", IB, TUE), _base("CCC.US", IC, TUE),
            _base("KKK.US", IC, date(2026, 9, 1))]  # fmt: skip
    lists = [_list(_evening(WED), [
        _kind("AAA", ISIN_C, "Common Stock"),  # a registered ISIN of another holder
        _kind("BBB", None, "Common Stock"),  # a held symbol whose row lost its ISIN
        _kind("CCC", bad_check_digit(ISIN_C), "Common Stock"),
        _kind("DDD", isin("000000044", "US"), "Common Stock"),  # a new listing: registered
        _kind("EEE", None, "Mutual Fund"),
        _kind("FFF", isin("000000066", "US"), "Warrant"),
        _kind("HHH", ISIN_B, "Common Stock"), _kind("III", ISIN_B, "ETF"),
        _kind("KKK", isin("000000099", "US"), "Common Stock"),  # held, ISIN unregistered
        _kind("ZZZ", ISIN_A, "Preferred Stock"),  # names an instrument: never out of scope
    ])]  # fmt: skip
    report = build_symbol_claims(lists, _registry(*held)).report()
    assert report["unresolved_classes"] == {
        "list_isin_invalid": {"common_stock": 1},
        "list_isin_missing": {"common_stock": 1, "mutual_fund": 1},
        "list_isin_repeated": {"common_stock": 1, "etf": 1},
        "list_isin_unregistered": {"common_stock": 1, "warrant": 1},
        "list_not_bracketed": {"preferred": 1},
        "list_symbol_moved": {"common_stock": 1},
    }
    assert report["unresolved_dispositions"] == {
        "needs_isin_assertion": {"list_isin_unregistered": 1},
        "no_isin_source": {"list_isin_missing": 1},
        "out_of_scope": {"list_isin_missing": 1, "list_isin_unregistered": 1},
        "unresolved": {"list_isin_invalid": 1, "list_isin_repeated": 2,
                       "list_not_bracketed": 1, "list_symbol_moved": 1},
    }  # fmt: skip
    # The class and disposition only report; the one claim is the new listing's own ISIN.
    assert (report["claims"], report["registered_instruments"]) == (1, 1)


@pytest.mark.parametrize(
    ("label", "kind", "scope"),
    [
        ("Common Stock", "common_stock", True),
        ("ETF", "etf", True),
        ("FUND", "fund", True),
        ("Mutual Fund", "mutual_fund", False),
        ("Preferred Stock", "preferred", False),
        ("Warrant", "warrant", False),
        ("Unit", "unit", False),
        ("Right", "right", False),
        ("BOND", "debt", False),
        ("Notes", "debt", False),
        ("Something New", "other", True),
        (None, "unknown", True),
    ],
)
def test_a_list_type_label_names_a_symbol_class(
    label: str | None, kind: str, *, scope: bool
) -> None:
    assert symbol_class(label) == kind
    assert (kind not in OUT_OF_SCOPE_CLASSES) is scope


@pytest.mark.parametrize(
    ("reason", "kind", "names", "norgate", "expected"),
    [
        ("list_isin_missing", "common_stock", False, True, "no_isin_source"),
        ("list_isin_missing", "common_stock", False, False, "no_isin_source"),
        ("list_isin_missing", "warrant", False, True, "out_of_scope"),
        ("list_isin_unregistered", "etf", False, True, "needs_isin_assertion"),
        ("list_isin_unregistered", "etf", False, False, "unresolved"),
        ("list_isin_unregistered", "unit", False, False, "out_of_scope"),
        ("list_isin_invalid", "common_stock", False, True, "unresolved"),
        ("list_isin_invalid", "preferred", False, True, "out_of_scope"),
        ("list_isin_repeated", "common_stock", True, True, "unresolved"),
        ("list_isin_repeated", "preferred", True, True, "unresolved"),
        ("list_not_bracketed", "common_stock", True, False, "unresolved"),
        ("list_symbol_moved", "warrant", True, True, "unresolved"),
        ("list_not_observed", "unknown", False, False, "unresolved"),
    ],
)
def test_each_reason_has_one_disposition(
    reason: str, kind: str, *, names: bool, norgate: bool, expected: str
) -> None:
    assert disposition(reason, kind, names_instrument=names, norgate_holder=norgate) == expected


def test_a_norgate_held_symbol_on_a_later_list_waits_for_an_isin_not_for_registration() -> None:
    # Norgate's claims end after 2026-09-08 and the first list covers 2026-11-13. AAA's
    # Norgate holder has no registered ISIN, so the list's unregistered ISIN can neither join
    # it (no claim covers the day) nor mint beside it; BBB's row carries no ISIN at all.
    norgate_end, listed = date(2026, 9, 8), date(2026, 11, 13)
    held = [_base("AAA.US", IA, norgate_end), _base("BBB.US", IB, norgate_end)]
    lists = [_list(_evening(listed), [_row("AAA", isin("000000055", "US")), _row("BBB", None)])]
    built = build_symbol_claims(lists, _registry(*held, owners={}))
    report = built.report()
    assert (built.assertions, report["registered_instruments"], report["attached_isins"]) == (
        [], 0, 0)  # fmt: skip
    assert report["unresolved"] == {"list_isin_missing": ["BBB.US"],
                                    "list_isin_unregistered": ["AAA.US"]}  # fmt: skip
    assert report["unresolved_dispositions"] == {
        "needs_isin_assertion": {"list_isin_unregistered": 1},
        "no_isin_source": {"list_isin_missing": 1},
    }


@pytest.mark.parametrize(
    ("retrieved", "covered"),
    [
        (datetime(2026, 7, 1, 13, 29, 59, tzinfo=UTC), date(2026, 6, 30)),  # 09:29:59 EDT
        (datetime(2026, 7, 1, 13, 30, tzinfo=UTC), date(2026, 7, 1)),  # 09:30 EDT
        (datetime(2026, 11, 2, 14, 29, 59, tzinfo=UTC), date(2026, 11, 1)),  # 09:29:59 EST
        (datetime(2026, 11, 2, 14, 30, tzinfo=UTC), date(2026, 11, 2)),  # 09:30 EST
        (datetime(2026, 11, 3, 3, 0, tzinfo=UTC), date(2026, 11, 2)),  # 22:00 EST, UTC's 3rd
    ],
)
def test_an_observation_covers_the_new_york_trading_day_it_follows(
    retrieved: datetime, covered: date
) -> None:
    assert covered_day(_us(retrieved)) == covered


def test_claims_span_one_new_york_day_across_the_dst_change() -> None:
    # 2026-11-01 ends daylight saving time: Friday's day starts at 04:00 UTC, Monday's at 05:00.
    friday, monday = date(2026, 10, 30), date(2026, 11, 2)
    lists = [_list(_evening(day), [_row("AAA", ISIN_A)]) for day in (friday, monday)]
    built = build_symbol_claims(lists, _registry(_base("AAA.US", IA, date(2026, 10, 29))))
    assert _claims(built.document()) == [
        ("AAA.US", A, _us(datetime(2026, 10, 30, 4, tzinfo=UTC)),
         _us(datetime(2026, 10, 31, 4, tzinfo=UTC))),
        ("AAA.US", A, _us(datetime(2026, 11, 2, 5, tzinfo=UTC)),
         _us(datetime(2026, 11, 3, 5, tzinfo=UTC))),
    ]  # fmt: skip


def test_a_day_a_registered_claim_covers_is_never_claimed_again() -> None:
    lists = [_list(_evening(WED), [_row("AAA", ISIN_A), _row("BBB", ISIN_B)])]
    wednesday = session_start_us(WED), session_start_us(THU)
    registry = _registry(
        _base("AAA.US", IA, TUE), _base("BBB.US", IB, TUE),
        Held("AAA.US", IA, *wednesday, listed=True),
        Held("BBB.US", IC, *wednesday, listed=True),
    )  # fmt: skip
    built = build_symbol_claims(lists, registry)
    assert built.assertions == []
    assert built.already_claimed == 1
    assert built.report()["unresolved"] == {"list_registered_conflict": ["BBB.US"]}


# --- maintenance: registration, the snapshot and the waiting bars -----------------------------


@pytest.fixture
def ws(tmp_path: Path) -> Iterator[Workspace]:
    root = tmp_path / "aas"
    initialize(root)
    with open_workspace(root, writable=True, strategy_write=True) as workspace:
        yield workspace


def _register_base(ws: Workspace, link: str) -> dict[str, str]:
    """A cutover-like US registry: AAA's claim ends after TUE, its FMP ISIN; its snapshot."""
    anchor = {"anchor_namespace": "norgate_assetid", "anchor_token": A}

    def claim(provider: str, namespace: str, token: str, end: int | None) -> dict[str, object]:
        return {"instrument": anchor, "provider": provider, "namespace": namespace,
                "token": token, "valid_from_us": UNBOUNDED, "valid_to_us": end,
                "known_from_us": 1, "supersedes_assertion_id": None,
                "source_snapshot_id": "sl:" + link,
                "source_hash": hashlib.sha256(token.encode()).hexdigest()}  # fmt: skip

    document = {
        "schema": "aas-identity-registry-v1",
        "issuers": [],
        "instruments": [{**anchor, "issuer": None, "asset_type": "unclassified", "venue": "XNYS"}],
        "assertions": [
            claim("norgate", "norgate_assetid", A, None),
            claim("eodhd", "eodhd_symbol", "AAA.US", session_start_us(WED)),
            claim("fmp", "isin", ISIN_A, None),
        ],
    }
    register_identities(ws.state, parse_registry(document), apply=True)
    report = snapshot_identities(ws.state, "us-cutover", created_at_us=5, apply=True)
    return {"snapshot_id": str(report["snapshot_id"]), "content_hash": str(report["content_hash"])}


def _bars(ws: Workspace, day: date, *symbols: str) -> dict[str, str]:
    morning = at(f"{(day + timedelta(days=1)).isoformat()}T10:00:00")
    return add_source(ws, [bar(name, day, 10.0, retrieved=morning, currency="USD")
                           for name in symbols], tag=f"us-{day}", linked=morning)  # fmt: skip


def _now() -> int:
    """After every link the test made: a maintenance snapshot is pinned at the run's clock."""
    return _us(datetime.now(tz=UTC))


def _import_list(ws: Workspace, day: date, rows: list[dict[str, object]]) -> str:
    unit = eodhd_unit(*eodhd_job(rows, exchange="US", retrieved=_evening(day)))
    import_unit(ws, unit)
    return unit.content.source_id


def _breakdown(
    unresolved: dict[str, tuple[str, int]], *, resolved: int = 0, handled: str = "unresolved"
) -> dict[str, object]:
    """The standing breakdown of rows of one disposition (reason: (class, rows))."""
    reasons = {reason: rows for reason, (_, rows) in unresolved.items()}
    return {
        "rows_by_reason": dict(sorted({**reasons, **({"resolved": resolved} if resolved
                                                     else {})}.items())),
        "rows_by_class": {reason: {kind: rows} for reason, (kind, rows) in unresolved.items()},
        "rows_by_disposition": {handled: sum(reasons.values())},
    }  # fmt: skip


def _run(report: dict[str, object]) -> dict[str, object]:
    (run,) = cast("list[dict[str, object]]", report["datasets"])
    return run


def test_list_claims_reach_a_new_snapshot_and_promote_the_rows_they_waited_for(
    ws: Workspace,
) -> None:
    first = _bars(ws, TUE, "AAA.US")
    assert standing_unresolved(ws) == {}  # nothing recorded: the summary is empty
    cutover = _register_base(ws, first["source_id"])
    template = spec([first], cutover, dataset="prices.us.eodhd", decimals=FLOATS,
                    rules={"available_at_us": DAY_RULE, "revision_known_at_us": DAY_RULE},
                    partition={"from": TUE.isoformat(), "to": WED.isoformat()},
                    mapper={"name": "eodhd.bars@1", "args": {"timezone": NEW_YORK}})  # fmt: skip
    assert promote(ws, *template, apply=True)["published"] is True

    # Wednesday's bars arrive after the frozen registry's last claim: held as unresolved.
    waiting = _bars(ws, WED, "AAA.US", "NEW.US")
    held = promote_datasets(ws, apply=True, now_us=10, routes=[ROUTE], identity=cutover)
    assert held["unresolved"] == ["prices.us.eodhd"]
    unobserved = _breakdown({"list_not_observed": ("unknown", 2)})
    standing = {"prices.us.eodhd": {"sources": 1, "rows": 2, "rows_unavailable": 0,
                                    "unresolved_tokens": 2, "unpublished_sources": 1,
                                    "oldest_date": WED.isoformat(), **unobserved}}  # fmt: skip
    assert held["standing_unresolved"] == standing
    # A pass that brings no new source still lists what waits; its own list is empty.
    quiet = promote_datasets(ws, apply=True, now_us=11, routes=[ROUTE], identity=cutover)
    assert (quiet["unresolved"], quiet["standing_unresolved"]) == ([], standing)

    # Wednesday's US list names AAA by its registered ISIN; NEW's row has no ISIN.
    _import_list(ws, WED, [_row("AAA", ISIN_A), _row("NEW", None)])
    advanced = maintain_identity.advance(ws, apply=True, now_us=_now())
    assert advanced["new_sources"] == {"eodhd": 0, "kind": 0, "dart": 0}
    us = cast("dict[str, object]", advanced["us_symbols"])
    assert (us["new_sources"], us["claims"]) == (1, 1)
    assert us["unresolved"] == {"list_isin_missing": ["NEW.US"]}
    snapshot = cast("dict[str, str]", advanced["snapshot"])
    assert advanced["snapshot_registered"] is True
    assert snapshot["snapshot_id"] != cutover["snapshot_id"]
    assert snapshot["snapshot_id"].startswith("maintain-")

    caught_up = _run(promote_datasets(ws, apply=True, now_us=30, routes=[ROUTE],
                                      identity=snapshot))  # fmt: skip
    sources = cast("list[dict[str, object]]", caught_up["sources"])
    assert [(item["source_id"], item["status"]) for item in sources] == [
        (waiting["source_id"], "unresolved")  # promoted, with NEW still waiting
    ]
    (step,) = cast("list[dict[str, object]]", sources[0]["steps"])
    assert (step["published"], step["unresolved_token_count"]) == (True, 1)
    rows = ws.market.execute(
        "SELECT session_date FROM prices WHERE instrument_id=? ORDER BY 1", (IA,)
    ).fetchall()
    assert rows == [(TUE,), (WED,)]
    assert standing_unresolved(ws)["prices.us.eodhd"] == {
        "sources": 1, "rows": 2, "rows_unavailable": 0, "unresolved_tokens": 1,
        "unpublished_sources": 0, "oldest_date": WED.isoformat(),
        **_breakdown({"list_isin_missing": ("common_stock", 1)}, resolved=1,
                     handled="no_isin_source")}  # fmt: skip

    # Thursday's claim starts within Wednesday's latest possible instants (14 hours past the
    # UTC day), so Wednesday's waiting source is planned once more; Friday's claim is not.
    _import_list(ws, THU, [_row("AAA", ISIN_A)])
    later = maintain_identity.advance(ws, apply=True, now_us=_now())
    assert cast("dict[str, object]", later["us_symbols"])["claims"] == 1
    adjacent = cast("dict[str, str]", later["snapshot"])
    assert adjacent["snapshot_id"] != snapshot["snapshot_id"]
    once = _run(promote_datasets(ws, apply=True, now_us=45, routes=[ROUTE], identity=adjacent))
    assert [item["source_id"] for item in cast("list[dict[str, object]]", once["sources"])] == [
        waiting["source_id"]
    ]
    _import_list(ws, FRI, [_row("AAA", ISIN_A)])
    newer = cast("dict[str, str]", maintain_identity.advance(ws, apply=True,
                                                            now_us=_now())["snapshot"])  # fmt: skip
    settled = _run(promote_datasets(ws, apply=True, now_us=50, routes=[ROUTE], identity=newer))
    assert (settled["status"], settled["sources"]) == ("current", [])
    # Nothing new: the stage reports no new list and pins the same snapshot.
    again = maintain_identity.advance(ws, apply=True, now_us=_now())
    assert cast("dict[str, object]", again["us_symbols"])["registry"] == "no_new_sources"
    assert again["snapshot"] == newer

    # The US build reads the list claims for FMP and SEC rows and never requires their
    # lists: a build of the cutover's own source neither refuses nor reports them withdrawn.
    assert [item.symbol for item in listed_claims(ws.state)] == ["AAA.US"] * 3
    empty: dict[str, object] = {
        "schema": "aas-identity-registry-v1", "issuers": [], "instruments": [], "assertions": []
    }  # fmt: skip
    build = UsRegistry(empty, {}, {}, {}, frozenset({"sl:" + first["source_id"]}))
    checked = check_registered(build, ws.state)
    assert [row["token"] for row in checked.withdrawn] == ["AAA.US", ISIN_A, A]


def test_the_standing_summary_counts_waiting_us_rows_by_reason_class_and_disposition(
    ws: Workspace,
) -> None:
    first = _bars(ws, TUE, "AAA.US")
    cutover = _register_base(ws, first["source_id"])
    template = spec([first], cutover, dataset="prices.us.eodhd", decimals=FLOATS,
                    rules={"available_at_us": DAY_RULE, "revision_known_at_us": DAY_RULE},
                    partition={"from": TUE.isoformat(), "to": WED.isoformat()},
                    mapper={"name": "eodhd.bars@1", "args": {"timezone": NEW_YORK}})  # fmt: skip
    assert promote(ws, *template, apply=True)["published"] is True
    _bars(ws, WED, "AAA.US", "NEW.US", "MFX.US", "GONE.US")
    promote_datasets(ws, apply=True, now_us=10, routes=[ROUTE], identity=cutover)
    base = {"sources": 1, "rows": 4, "rows_unavailable": 0, "unresolved_tokens": 4,
            "unpublished_sources": 1, "oldest_date": WED.isoformat()}  # fmt: skip
    # No list covers Wednesday yet: every waiting row is unobserved.
    assert standing_unresolved(ws)["prices.us.eodhd"] == {
        **base,
        "rows_by_reason": {"list_not_observed": 4},
        "rows_by_class": {"list_not_observed": {"unknown": 4}},
        "rows_by_disposition": {"unresolved": 4},
    }

    # Wednesday's list: AAA continues its registered holder, NEW is a new listing, MFX a
    # mutual fund without an ISIN, and GONE is not listed at all.
    _import_list(ws, WED, [_row("AAA", ISIN_A), _row("NEW", isin("000000077", "US")),
                           _kind("MFX", None, "Mutual Fund")])  # fmt: skip
    listed = {"list_isin_missing": 1, "list_not_observed": 1}
    classes = {"list_isin_missing": {"mutual_fund": 1},
               "list_not_observed": {"unknown": 1}}  # fmt: skip
    # Judged now, AAA's day would be claimed and NEW registered on its own ISIN: the
    # identity stage registers both next.
    assert standing_unresolved(ws)["prices.us.eodhd"] == {
        **base,
        "rows_by_reason": {"list_claimable": 2, **listed},
        "rows_by_class": {"list_claimable": {"common_stock": 2}, **classes},
        "rows_by_disposition": {"out_of_scope": 1, "register": 2, "unresolved": 1},
    }
    maintain_identity.advance(ws, apply=True, now_us=_now())
    # Registered, AAA's and NEW's rows are resolved; their source waits for the next promotion.
    assert standing_unresolved(ws)["prices.us.eodhd"] == {
        **base,
        "rows_by_reason": {"resolved": 2, **listed},
        "rows_by_class": classes,
        "rows_by_disposition": {"out_of_scope": 1, "unresolved": 1},
    }


def test_an_unobserved_waiting_row_takes_the_class_of_the_nearest_list_naming_its_symbol(
    ws: Workspace,
) -> None:
    first = _bars(ws, TUE, "AAA.US")
    cutover = _register_base(ws, first["source_id"])
    template = spec([first], cutover, dataset="prices.us.eodhd", decimals=FLOATS,
                    rules={"available_at_us": DAY_RULE, "revision_known_at_us": DAY_RULE},
                    partition={"from": TUE.isoformat(), "to": WED.isoformat()},
                    mapper={"name": "eodhd.bars@1", "args": {"timezone": NEW_YORK}})  # fmt: skip
    assert promote(ws, *template, apply=True)["published"] is True
    _bars(ws, WED, "WRT.US", "TIE.US", "MIX.US", "GONE.US")
    promote_datasets(ws, apply=True, now_us=10, routes=[ROUTE], identity=cutover)
    # No list covers Wednesday. WRT is a warrant the day before and common stock two days
    # after; TIE is a preferred share the day before and a unit the day after (a tie: the
    # earlier list wins); MIX is listed twice under two types; no list names GONE.
    _import_list(ws, TUE, [_kind("WRT", None, "Warrant"), _kind("TIE", None, "Preferred Stock")])
    _import_list(ws, THU, [_kind("TIE", None, "Unit"), _kind("MIX", None, "ETF"),
                           _kind("MIX", None, "Common Stock")])  # fmt: skip
    _import_list(ws, FRI, [_kind("WRT", None, "Common Stock")])
    kinds = {"warrant": 1, "preferred": 1, "mixed": 1, "unknown": 1}
    assert standing_unresolved(ws)["prices.us.eodhd"] == {
        "sources": 1, "rows": 4, "rows_unavailable": 0, "unresolved_tokens": 4,
        "unpublished_sources": 1, "oldest_date": WED.isoformat(),
        "rows_by_reason": {"list_not_observed": 4},
        "rows_by_class": {"list_not_observed": dict(sorted(kinds.items()))},
        # The class only reports: the rows' disposition is still judged from Wednesday.
        "rows_by_disposition": {"unresolved": 4},
    }  # fmt: skip


def _counts(ws: Workspace) -> tuple[int, int]:
    assertions = ws.state.execute("SELECT count(*) FROM identity_assertions").fetchone()[0]
    snapshots = ws.state.execute("SELECT count(*) FROM identity_snapshots").fetchone()[0]
    return int(assertions), int(snapshots)


def test_a_bridge_promotes_every_held_session_once_and_a_later_day_replans_nothing(
    ws: Workspace,
) -> None:
    first = _bars(ws, TUE, "AAA.US")
    cutover = _register_base(ws, first["source_id"])
    template = spec([first], cutover, dataset="prices.us.eodhd", decimals=FLOATS,
                    rules={"available_at_us": DAY_RULE, "revision_known_at_us": DAY_RULE},
                    partition={"from": TUE.isoformat(), "to": WED.isoformat()},
                    mapper={"name": "eodhd.bars@1", "args": {"timezone": NEW_YORK}})  # fmt: skip
    assert promote(ws, *template, apply=True)["published"] is True
    # Four sessions after the frozen registry's last claim wait as unresolved.
    waiting = [_bars(ws, WED, "AAA.US", "NEW.US"), *(_bars(ws, day, "AAA.US") for day in
                                                      (THU, FRI, MON))]  # fmt: skip
    held = promote_datasets(ws, apply=True, now_us=10, routes=[ROUTE], identity=cutover)
    assert cast("dict[str, dict[str, object]]", held["standing_unresolved"])[
        "prices.us.eodhd"]["sources"] == 4  # fmt: skip

    # A list with nothing to claim registers nothing and pins no snapshot.
    friday = date(2026, 9, 18)
    _import_list(ws, friday, [_row("NEW", None)])
    counts = _counts(ws)
    quiet = maintain_identity.advance(ws, apply=True, now_us=_now())
    assert cast("dict[str, object]", quiet["us_symbols"])["registry"] == "no_new_claims"
    assert (quiet["snapshot"], _counts(ws)) == (None, counts)

    # The first list naming AAA by its ISIN, Monday 09-21: a plan registers nothing ...
    monday = date(2026, 9, 21)
    _import_list(ws, monday, [_row("AAA", ISIN_A), _row("NEW", None)])
    planned = maintain_identity.advance(ws, apply=False, now_us=_now())
    assert cast("dict[str, object]", planned["us_symbols"])["claims"] == 1
    assert _counts(ws) == counts
    # ... and a run bridges Wednesday 09-09 through Monday 09-21 with one claim.
    advanced = maintain_identity.advance(ws, apply=True, now_us=_now())
    us = cast("dict[str, object]", advanced["us_symbols"])
    assert (us["claims"], us["bridged_symbols"], us["bridged_days"]) == (1, 1, 9)
    snapshot = cast("dict[str, str]", advanced["snapshot"])
    retrieved = _us(datetime(2026, 9, 21, 22, tzinfo=UTC))
    # Point in time: as of an instant before Monday's list nothing claims AAA for Thursday.
    for cutoff, expected in ((retrieved - 1, 0), (retrieved, 1)):
        found = ws.state.execute(
            "SELECT count(*) FROM identity_assertions WHERE token='AAA.US' AND "
            "valid_from_us <= ? AND valid_to_us > ? AND known_from_us <= ?",
            (session_start_us(THU), session_start_us(THU), cutoff),
        ).fetchone()
        assert found[0] == expected

    caught_up = _run(promote_datasets(ws, apply=True, now_us=30, routes=[ROUTE],
                                      identity=snapshot))  # fmt: skip
    statuses = {str(item["source_id"]): item["status"]
                for item in cast("list[dict[str, object]]", caught_up["sources"])}  # fmt: skip
    assert statuses == {waiting[0]["source_id"]: "unresolved",
                        **{item["source_id"]: "promoted" for item in waiting[1:]}}  # fmt: skip
    rows = ws.market.execute(
        "SELECT session_date FROM prices WHERE instrument_id=? ORDER BY 1", (IA,)
    ).fetchall()
    assert rows == [(TUE,), (WED,), (THU,), (FRI,), (MON,)]
    # The partly resolved source published AAA and still counts NEW.
    # No list covers Wednesday: NEW's row there was never observed, and the nearest list
    # naming NEW (09-18) gives its class.
    assert standing_unresolved(ws) == {"prices.us.eodhd": {
        "sources": 1, "rows": 2, "rows_unavailable": 0, "unresolved_tokens": 1,
        "unpublished_sources": 0, "oldest_date": WED.isoformat(),
        **_breakdown({"list_not_observed": ("common_stock", 1)}, resolved=1)}}  # fmt: skip

    # Tuesday's one-day claim re-plans none of the finished or waiting sources.
    _import_list(ws, monday + timedelta(days=1), [_row("AAA", ISIN_A)])
    later = maintain_identity.advance(ws, apply=True, now_us=_now())
    assert cast("dict[str, object]", later["us_symbols"])["bridged_symbols"] == 0
    newer = cast("dict[str, str]", later["snapshot"])
    settled = _run(promote_datasets(ws, apply=True, now_us=40, routes=[ROUTE], identity=newer))
    assert (settled["status"], settled["sources"]) == ("current", [])


def _waiting_days(ws: Workspace) -> tuple[dict[str, str], list[dict[str, object]]]:
    """Wednesday's bars wait under an unpartitioned template (the US bulk chain's), then
    Wednesday's, Thursday's and Friday's lists each register a claim and a pass promotes."""
    first = _bars(ws, TUE, "AAA.US")
    cutover = _register_base(ws, first["source_id"])
    template = spec([first], cutover, dataset="prices.us.eodhd", decimals=FLOATS,
                    rules={"available_at_us": DAY_RULE, "revision_known_at_us": DAY_RULE},
                    mapper={"name": "eodhd.bars@1", "args": {"timezone": NEW_YORK}})  # fmt: skip
    assert promote(ws, *template, apply=True)["published"] is True
    waiting = _bars(ws, WED, "AAA.US", "NEW.US")
    passes = [promote_datasets(ws, apply=True, now_us=10, routes=[ROUTE], identity=cutover)]
    for at_us, (day, rows) in enumerate(
        ((WED, [_row("AAA", ISIN_A), _row("NEW", None)]), (THU, [_row("AAA", ISIN_A)]),
         (FRI, [_row("AAA", ISIN_A)])), start=20,
    ):  # fmt: skip
        _import_list(ws, day, rows)
        advanced = maintain_identity.advance(ws, apply=True, now_us=_now())
        assert cast("dict[str, object]", advanced["us_symbols"])["claims"] == 1
        snapshot = cast("dict[str, str]", advanced["snapshot"])
        passes.append(promote_datasets(ws, apply=True, now_us=at_us, routes=[ROUTE],
                                       identity=snapshot))  # fmt: skip
    return waiting, passes


def _sources(report: dict[str, object]) -> list[tuple[object, object]]:
    return [(item["source_id"], item["status"])
            for item in cast("list[dict[str, object]]", _run(report)["sources"])]  # fmt: skip


def test_an_unpartitioned_waiting_source_is_planned_again_only_for_a_claim_over_its_dates(
    ws: Workspace,
) -> None:
    waiting, (held, covered, adjacent, later) = _waiting_days(ws)
    # The operator's Tuesday source is planned once and recorded unchanged.
    (source,) = [item for item in cast("list[dict[str, object]]", _run(held)["sources"])
                 if item["source_id"] == waiting["source_id"]]  # fmt: skip
    assert source["status"] == "unresolved"
    # The record names the dates of the source's rows, as a partitioned step's does.
    identity = cast("dict[str, object]", source["identity"])
    assert identity["key_scope"] == {"from": WED.isoformat(), "to": THU.isoformat()}
    none: dict[str, object] = {"sources": 0, "reasons": {}}
    assert (held["replanned_waiting"], _run(held)["replanned_waiting"]) == (none, none)

    # Wednesday's claim covers the source's date: planned again, AAA promoted, NEW waits.
    assert _sources(covered) == [(waiting["source_id"], "unresolved")]
    once: dict[str, object] = {"sources": 1, "reasons": {"scoped_key_changed": 1}}
    assert (covered["replanned_waiting"], _run(covered)["replanned_waiting"]) == (once, once)
    rows = ws.market.execute(
        "SELECT session_date FROM prices WHERE instrument_id=? ORDER BY 1", (IA,)
    ).fetchall()
    assert rows == [(TUE,), (WED,)]
    # Thursday's claim starts within Wednesday's latest instants in some zone: planned once.
    assert _sources(adjacent) == [(waiting["source_id"], "unresolved")]
    # Friday's claim is two New York days on: nothing is planned again.
    assert (_run(later)["status"], _run(later)["sources"]) == ("current", [])
    assert later["replanned_waiting"] == none


def _untimed(report: dict[str, object]) -> list[dict[str, object]]:
    """The pass's ``source_timings`` without their seconds, once each is checked."""
    timings = cast("list[dict[str, object]]", report["source_timings"])
    seconds = [cast("float", item["seconds"]) for item in timings]
    assert all(isinstance(value, float) and value >= 0 for value in seconds), seconds
    phases = cast("dict[str, float]", report["phase_seconds"])
    assert set(phases) == {"routes", "standing_unresolved", "unmapped"}
    assert all(isinstance(value, float) and value >= 0 for value in phases.values()), phases
    # Every source runs inside the routes phase; each value is rounded to a millisecond.
    assert sum(seconds) <= phases["routes"] + 0.001 * (len(seconds) + 1)
    return [{key: value for key, value in item.items() if key != "seconds"} for item in timings]


def test_the_reports_time_each_planned_source_and_each_identity_step(
    ws: Workspace, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _bars(ws, TUE, "AAA.US")
    cutover = _register_base(ws, first["source_id"])
    template = spec([first], cutover, dataset="prices.us.eodhd", decimals=FLOATS,
                    rules={"available_at_us": DAY_RULE, "revision_known_at_us": DAY_RULE},
                    mapper={"name": "eodhd.bars@1", "args": {"timezone": NEW_YORK}})  # fmt: skip
    assert promote(ws, *template, apply=True)["published"] is True
    waiting = _bars(ws, WED, "AAA.US", "NEW.US")
    timed = {"dataset_id": "prices.us.eodhd", "table": "bars", "steps": 1}
    held = promote_datasets(ws, apply=True, now_us=10, routes=[ROUTE], identity=cutover)
    # The operator's source is planned once and unchanged; Wednesday's two rows wait.
    assert _untimed(held) == [
        {**timed, "source_id": first["source_id"], "reason": "new", "status": "unchanged",
         "rows_read": 1, "rows_written": 0},
        {**timed, "source_id": waiting["source_id"], "reason": "new", "status": "unresolved",
         "rows_read": 2, "rows_written": 0},
    ]  # fmt: skip

    _import_list(ws, WED, [_row("AAA", ISIN_A), _row("NEW", None)])
    clock = SteppedClock()
    with monkeypatch.context() as patched:
        patched.setattr(maintain_identity, "time", clock)
        for owner, name, seconds in ((us_symbols, "list_sources", 1.0),
                                     (us_symbols, "build_from_workspace", 2.0),
                                     (identity_registry, "register_identities", 4.0),
                                     (identity_registry, "snapshot_identities", 8.0)):  # fmt: skip
            patched.setattr(owner, name, clock.charging(seconds, getattr(owner, name)))
        advanced = maintain_identity.advance(ws, apply=True, now_us=_now())
    # Each step holds the time of its own calls. No KR source is new, so the KR build and
    # registration are skipped and absent; the KR step reads the US lists once, to leave
    # them out, and the US step reuses them.
    assert advanced["step_seconds"] == {"kr_sources": 1.0, "us_sources": 0.0, "us_build": 2.0,
                                        "us_register": 4.0, "snapshot": 8.0}  # fmt: skip
    snapshot = cast("dict[str, str]", advanced["snapshot"])
    covered = promote_datasets(ws, apply=True, now_us=20, routes=[ROUTE], identity=snapshot)
    # Planned again for the claim over its date: AAA's row is written, NEW still waits.
    assert _untimed(covered) == [
        {**timed, "source_id": waiting["source_id"], "reason": "scoped_key_changed",
         "status": "unresolved", "rows_read": 2, "rows_written": 1},
    ]  # fmt: skip
    quiet = maintain_identity.advance(ws, apply=True, now_us=_now())
    assert set(cast("dict[str, float]", quiet["step_seconds"])) == {
        "kr_sources", "us_sources", "snapshot"}  # fmt: skip


def _scoped_v1(members: KeyMembers, first: date, stop: date) -> str:
    """``aas-maintain-key-scope-v1``: every long row of the key and the short rows that can
    hold at an instant of the dates in some zone."""
    day, zone = 86_400_000_000, 14 * 3_600_000_000
    short = [row for row in members.rows if row[3] is not None and row[3] - row[2] <= 8 * day]
    long = [list(row) for row in members.rows if row not in short]
    low, high = (
        _us(datetime.combine(first, time(), UTC)) - zone,
        _us(datetime.combine(stop, time(), UTC)) + zone,
    )
    inside = sorted(list(row) for row in short if row[2] <= high and cast("int", row[3]) > low)
    long.sort(key=lambda row: (row[0], row[1], row[2], row[3] is None, row[3] or 0))
    whole = hashlib.sha256(formats.canonical(long)).hexdigest()
    return hashlib.sha256(
        formats.canonical(["aas-maintain-key-scope-v1", whole, inside])
    ).hexdigest()


def test_a_record_of_the_first_scope_format_is_planned_once_more_then_settles(
    ws: Workspace, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _bars(ws, TUE, "AAA.US")
    cutover = _register_base(ws, first["source_id"])
    template = spec([first], cutover, dataset="prices.us.eodhd", decimals=FLOATS,
                    rules={"available_at_us": DAY_RULE, "revision_known_at_us": DAY_RULE},
                    mapper={"name": "eodhd.bars@1", "args": {"timezone": NEW_YORK}})  # fmt: skip
    assert promote(ws, *template, apply=True)["published"] is True
    waiting = _bars(ws, WED, "AAA.US", "NEW.US")
    with monkeypatch.context() as patched:
        patched.setattr(KeyMembers, "scoped_sha256", _scoped_v1)
        held = promote_datasets(ws, apply=True, now_us=10, routes=[ROUTE], identity=cutover)
    assert (waiting["source_id"], "unresolved") in _sources(held)
    # Under the current format the stored digest differs: planned again once, nothing new
    # published, and recorded under the current format.
    again = promote_datasets(ws, apply=True, now_us=20, routes=[ROUTE], identity=cutover)
    assert _sources(again) == [(waiting["source_id"], "unresolved")]
    assert again["replanned_waiting"] == {"sources": 1, "reasons": {"scoped_key_changed": 1}}
    (source,) = cast("list[dict[str, object]]", _run(again)["sources"])
    assert not any(step["published"] for step in cast("list[dict[str, object]]", source["steps"]))
    settled = promote_datasets(ws, apply=True, now_us=30, routes=[ROUTE], identity=cutover)
    assert (_run(settled)["status"], _run(settled)["sources"]) == ("current", [])


def test_a_dated_scope_publishes_what_planning_every_waiting_source_again_publishes(
    ws: Workspace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def published(workspace: Workspace) -> tuple[list[tuple[object, ...]], list[object]]:
        prices = workspace.market.execute(
            "SELECT instrument_id, session_date, open, high, low, close, volume, value_state, "
            "available_at_us, revision_known_at_us, op FROM prices ORDER BY 1, 2, op"
        ).fetchall()
        versions = workspace.state.execute(
            "SELECT sequence, row_count, status FROM dataset_versions "
            "WHERE dataset_id='prices.us.eodhd' ORDER BY sequence"
        ).fetchall()
        return prices, versions

    _, scoped = _waiting_days(ws)
    root = tmp_path / "whole-key"
    initialize(root)
    # Without the dated scope every record keeps the whole key: each claim plans it again.
    monkeypatch.setattr(maintain_promotion, "DATED_IDENTITY", frozenset())
    with open_workspace(root, writable=True, strategy_write=True) as other:
        waiting, whole = _waiting_days(other)
        assert _sources(whole[-1]) == [(waiting["source_id"], "unresolved")]
        assert whole[-1]["replanned_waiting"] == {"sources": 1, "reasons": {"key_changed": 1}}
        assert _sources(scoped[-1]) == []
        assert published(ws) == published(other)


def test_a_pass_hashes_a_keys_members_once_for_every_waiting_record(
    ws: Workspace, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _bars(ws, TUE, "AAA.US")
    cutover = _register_base(ws, first["source_id"])
    template = spec([first], cutover, dataset="prices.us.eodhd", decimals=FLOATS,
                    rules={"available_at_us": DAY_RULE, "revision_known_at_us": DAY_RULE},
                    mapper={"name": "eodhd.bars@1", "args": {"timezone": NEW_YORK}})  # fmt: skip
    assert promote(ws, *template, apply=True)["published"] is True
    for day in (WED, THU, FRI):
        _bars(ws, day, "NEW.US")
    # Records without a scope compare the whole key's SHA-256, one per waiting source.
    monkeypatch.setattr(maintain_promotion, "DATED_IDENTITY", frozenset())
    held = promote_datasets(ws, apply=True, now_us=10, routes=[ROUTE], identity=cutover)
    # The operator's source is recorded unchanged; the three waiting ones unresolved.
    assert [status for _, status in _sources(held)] == ["unchanged"] + ["unresolved"] * 3
    hashed: list[object] = []
    canonical = maintain_promotion.formats.canonical

    def counted(value: object) -> bytes:
        if (
            isinstance(value, list)
            and value
            and all(isinstance(row, list) and len(row) == 4 for row in value)
        ):
            hashed.append(value)
        return canonical(value)

    monkeypatch.setattr(maintain_promotion.formats, "canonical", counted)
    settled = promote_datasets(ws, apply=True, now_us=20, routes=[ROUTE], identity=cutover)
    assert (_run(settled)["status"], _run(settled)["sources"]) == ("current", [])
    assert len(hashed) == 1


def test_two_maintenance_runs_of_rejected_lists_register_nothing(ws: Workspace) -> None:
    # Each run reads only its own new list: Thursday's run never takes Wednesday's
    # rejected rows as the earlier end, so a hostile pair of lists cannot rebind AAA to B
    # or ZZZ to A.
    first = _bars(ws, TUE, "AAA.US")
    _register_base(ws, first["source_id"])
    anchor = {"anchor_namespace": "norgate_assetid", "anchor_token": B}
    other = {
        "schema": "aas-identity-registry-v1", "issuers": [],
        "instruments": [{**anchor, "issuer": None, "asset_type": "unclassified",
                         "venue": "XNYS"}],
        "assertions": [{"instrument": anchor, "provider": provider, "namespace": namespace,
                        "token": token, "valid_from_us": UNBOUNDED, "valid_to_us": None,
                        "known_from_us": 1, "supersedes_assertion_id": None,
                        "source_snapshot_id": "sl:" + first["source_id"],
                        "source_hash": hashlib.sha256(token.encode()).hexdigest()}
                       for provider, namespace, token in (("norgate", "norgate_assetid", B),
                                                          ("fmp", "isin", ISIN_B))],
    }  # fmt: skip
    register_identities(ws.state, parse_registry(other), apply=True)
    rows = [_row("AAA", ISIN_B), _row("ZZZ", ISIN_A)]
    for day in (WED, THU):
        _import_list(ws, day, rows)
        us = cast(
            "dict[str, object]",
            maintain_identity.advance(ws, apply=True, now_us=_now())["us_symbols"],
        )
        assert (us["claims"], us["registry"]) == (0, "no_new_claims")
        assert us["unresolved"] == {"list_not_bracketed": ["ZZZ.US"],
                                    "list_symbol_moved": ["AAA.US"]}  # fmt: skip
    claimed = ws.state.execute(
        "SELECT count(*) FROM identity_assertions WHERE substr(source_snapshot_id, 1, 33) = ?",
        ("sl:qveris-eodhd-exchange-symbols-",),
    ).fetchone()
    assert claimed[0] == 0


def test_an_earlier_run_s_rejected_rows_still_veto_a_later_bridge(ws: Workspace) -> None:
    # Wednesday's run sees ZZZ name A (rejected: nothing registered shows ZZZ) and BBB
    # continue B (accepted, so the run pins a new snapshot). Thursday's run then sees AAA
    # name A after AAA's registered Tuesday: the bridge over Wednesday would cross A's
    # observed ZZZ, exactly as one build of both lists finds, so it is refused.
    first = _bars(ws, TUE, "AAA.US")
    _register_base(ws, first["source_id"])
    anchor = {"anchor_namespace": "norgate_assetid", "anchor_token": B}
    end = session_start_us(WED)
    other = {
        "schema": "aas-identity-registry-v1", "issuers": [],
        "instruments": [{**anchor, "issuer": None, "asset_type": "unclassified",
                         "venue": "XNYS"}],
        "assertions": [{"instrument": anchor, "provider": provider, "namespace": namespace,
                        "token": token, "valid_from_us": UNBOUNDED, "valid_to_us": valid_to,
                        "known_from_us": 1, "supersedes_assertion_id": None,
                        "source_snapshot_id": "sl:" + first["source_id"],
                        "source_hash": hashlib.sha256(token.encode()).hexdigest()}
                       for provider, namespace, token, valid_to in (
                           ("norgate", "norgate_assetid", B, None), ("fmp", "isin", ISIN_B, None),
                           ("eodhd", "eodhd_symbol", "BBB.US", end))],
    }  # fmt: skip
    register_identities(ws.state, parse_registry(other), apply=True)
    _import_list(ws, WED, [_row("ZZZ", ISIN_A), _row("BBB", ISIN_B)])
    wednesday = maintain_identity.advance(ws, apply=True, now_us=_now())
    assert cast("dict[str, object]", wednesday["us_symbols"])["claims"] == 1  # BBB
    _import_list(ws, THU, [_row("AAA", ISIN_A)])
    thursday = maintain_identity.advance(ws, apply=True, now_us=_now())
    us = cast("dict[str, object]", thursday["us_symbols"])
    assert (us["claims"], us["veto_sources"]) == (0, 1)
    assert us["unresolved"] == {"list_symbol_moved": ["AAA.US"]}
