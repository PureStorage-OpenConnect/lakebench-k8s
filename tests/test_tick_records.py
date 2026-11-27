"""Tick records of the continuous AML gold-refresh driver: log parsing, the
tick a covered score reads, the time-travel list and the overlap of detection
ticks with the investigator sessions' window."""

from __future__ import annotations

import json

import pytest

from lakebench.metrics import tick_records as tr

RUN = "run-a"
BANNER = "Gold Refresh (Financial) -- baseline + periodic detection"


def _pinned(cycle, txns=11, ent=12, acc=13, ver=14, at=1700000000.5, run=RUN):
    return (
        f"Cycle {cycle}: pinned txns={txns} entities={ent} accounts={acc} "
        f"versions={ver} at={at} run={run}"
    )


def _committed(cycle, alerts=21, status=22, run=RUN):
    return f"Cycle {cycle}: committed alerts={alerts} status={status} run={run}"


def _completed(cycle, ts="2026-01-02T03:04:05.123456", run=RUN):
    return f"[lb] {ts} - Cycle {cycle}: completed run={run}"


def _full_tick(cycle, **kw):
    return [_pinned(cycle, **kw), _committed(cycle), _completed(cycle)]


def _log(*lines):
    return "\n".join(lines)


def test_parse_reads_one_full_tick():
    parsed = tr.parse_tick_records(_log(BANNER, *_full_tick(1)), RUN)
    assert parsed["last_start"] == 0
    (t,) = parsed["ticks"]
    assert t["cycle"] == 1 and t["start"] == 0
    assert (t["pinned_txns"], t["pinned_entities"]) == (11, 12)
    assert (t["pinned_accounts"], t["pinned_versions"]) == (13, 14)
    assert t["pinned_at"] == 1700000000.5
    assert (t["committed_alerts"], t["committed_status"]) == (21, 22)
    assert t["completed"] is True
    assert t["completed_at"] == "2026-01-02T03:04:05.123456Z"


def test_parse_keeps_non_int_tokens_as_logged():
    log = _log(BANNER, _pinned(1, txns="none", ver="unknown"))
    (t,) = tr.parse_tick_records(log, RUN)["ticks"]
    assert t["pinned_txns"] == "none" and t["pinned_versions"] == "unknown"
    assert t["completed"] is False and t["committed_alerts"] is None


def test_parse_ignores_other_runs_and_empty_input():
    log = _log(
        BANNER, _pinned(1, run="other"), _committed(1, run="other"), _completed(1, run="other")
    )
    assert tr.parse_tick_records(log, RUN) == {"ticks": [], "last_start": 0}
    assert tr.parse_tick_records(None, RUN) == {"ticks": [], "last_start": None}
    assert tr.parse_tick_records("", RUN)["last_start"] is None


def test_parse_separates_driver_starts_and_numbers_them():
    log = _log(BANNER, *_full_tick(1), BANNER, *_full_tick(1, txns=99), *_full_tick(2))
    parsed = tr.parse_tick_records(log, RUN)
    assert parsed["last_start"] == 1
    keys = [(t["start"], t["cycle"]) for t in parsed["ticks"]]
    assert keys == [(0, 1), (1, 1), (1, 2)]
    assert parsed["ticks"][0]["pinned_txns"] == 11
    assert parsed["ticks"][1]["pinned_txns"] == 99


def test_parse_lines_before_any_banner_are_start_zero_but_last_start_is_none():
    parsed = tr.parse_tick_records(_pinned(3), RUN)
    assert parsed["ticks"][0]["start"] == 0
    assert parsed["last_start"] is None


def test_parse_completed_time_is_the_first_one_logged():
    log = _log(
        BANNER,
        _completed(1, ts="2026-01-02T00:00:01"),
        _completed(1, ts="2026-01-02T00:00:09"),
    )
    (t,) = tr.parse_tick_records(log, RUN)["ticks"]
    assert t["completed_at"] == "2026-01-02T00:00:01Z"


def test_parse_completed_without_timestamp_has_no_time():
    (t,) = tr.parse_tick_records(_log(BANNER, f"Cycle 1: completed run={RUN}"), RUN)["ticks"]
    assert t["completed"] is True and t["completed_at"] is None


def test_parse_time_travel_record_and_null_values():
    line = (
        "Cycle 2: tt-record table=silver.transactions snapshot=77 "
        "committed_at=2026-01-02T03:04:05Z total_records=1000 pos_deletes=3 "
        f"eq_deletes=null count_source=summary run={RUN}"
    )
    null_line = (
        "Cycle 3: tt-record table=silver.transactions snapshot=none "
        "committed_at=null total_records=null pos_deletes=null eq_deletes=null "
        f"count_source=unavailable run={RUN}"
    )
    parsed = tr.parse_tick_records(_log(BANNER, line, null_line), RUN)
    assert parsed["ticks"][0]["tt"] == {
        "table": "silver.transactions",
        "snapshot": 77,
        "committed_at": "2026-01-02T03:04:05Z",
        "total_records": 1000,
        "pos_deletes": 3,
        "eq_deletes": None,
        "count_source": "summary",
    }
    tt = parsed["ticks"][1]["tt"]
    assert tt["snapshot"] == "none" and tt["committed_at"] is None
    assert tt["total_records"] is None and tt["count_source"] == "unavailable"


def test_parse_rule_status_pairs():
    line = f"Cycle 1: rule-status W1=ran W2=skipped:no_data W3=error run={RUN}"
    (t,) = tr.parse_tick_records(_log(BANNER, line), RUN)["ticks"]
    assert t["rule_status"] == {"W1": "ran", "W2": "skipped:no_data", "W3": "error"}


def test_parse_alert_set_matches_run_inside_json_and_survives_bad_json():
    good = f"Cycle 1: alert-set {json.dumps({'run': RUN, 'alert_set': {'n': 4}})}"
    other = f"Cycle 2: alert-set {json.dumps({'run': 'x', 'alert_set': {'n': 9}})}"
    bad = "Cycle 3: alert-set {not json}"
    parsed = tr.parse_tick_records(_log(BANNER, good, other, bad, _pinned(2)), RUN)
    by_cycle = {t["cycle"]: t for t in parsed["ticks"]}
    assert by_cycle[1]["alert_set"] == {"n": 4}
    assert by_cycle[2]["alert_set"] is None
    assert 3 not in by_cycle


def test_ticks_unpinned_counts_ticks_without_int_txns_and_versions():
    ticks = [
        {"pinned_txns": 1, "pinned_versions": 2},
        {"pinned_txns": "unknown", "pinned_versions": 2},
        {"pinned_txns": 1, "pinned_versions": "unknown"},
        {"pinned_txns": True, "pinned_versions": 2},
        {},
    ]
    assert tr.ticks_unpinned(ticks) == 4
    assert tr.ticks_unpinned([]) == 0


def test_scored_tick_is_highest_completed_committed_cycle_of_last_start():
    log = _log(
        BANNER,
        *_full_tick(5, txns=500),
        BANNER,
        *_full_tick(1, txns=101),
        *_full_tick(2, txns=102),
        _pinned(3, txns=103),  # started, never committed or completed
    )
    t, why = tr.scored_tick(tr.parse_tick_records(log, RUN))
    assert why == "" and t["cycle"] == 2 and t["pinned_txns"] == 102


def test_scored_tick_refusals():
    t, why = tr.scored_tick(tr.parse_tick_records("", RUN))
    assert t is None and "no tick records" in why
    log = _log(BANNER, _pinned(1), _completed(1))  # completed but not committed
    t, why = tr.scored_tick(tr.parse_tick_records(log, RUN))
    assert t is None and "no completed and committed" in why


@pytest.mark.parametrize(
    "field,table",
    [
        ("txns", "silver.transactions"),
        ("ent", "silver.entities"),
        ("acc", "silver.accounts"),
        ("ver", "silver.silver_batch_versions"),
    ],
)
def test_scored_tick_names_the_table_whose_pin_is_unknown(field, table):
    log = _log(BANNER, _pinned(1, **{field: "unknown"}), _committed(1), _completed(1))
    t, why = tr.scored_tick(tr.parse_tick_records(log, RUN))
    assert t is None and why == f"{table} snapshot unknown at the last completed tick"


def test_scored_tick_refuses_unknown_commit_snapshots():
    log = _log(BANNER, _pinned(1), _committed(1, alerts="unknown"), _completed(1))
    t, why = tr.scored_tick(tr.parse_tick_records(log, RUN))
    assert t is None and "gold.alerts" in why
    log = _log(BANNER, _pinned(1), _committed(1, status="none"), _completed(1))
    t, why = tr.scored_tick(tr.parse_tick_records(log, RUN))
    assert t is None and "gold.detection_status" in why


def test_tick_list_keeps_recorded_keys_only():
    parsed = tr.parse_tick_records(_log(BANNER, *_full_tick(1)), RUN)
    (row,) = tr.tick_list(parsed["ticks"])
    assert set(row) == {
        "cycle", "pinned_txns", "pinned_entities", "pinned_accounts", "pinned_versions",
        "pinned_at", "completed_at", "committed_alerts", "committed_status",
        "rule_status", "start",
    }  # fmt: skip
    assert row["pinned_txns"] == 11 and "completed" not in row


def test_time_travel_ticks_lists_only_ticks_with_a_record():
    tt = (
        "Cycle {c}: tt-record table=silver.transactions snapshot={s} "
        "committed_at=2026-01-02T03:04:05Z total_records=10 pos_deletes=0 "
        f"eq_deletes=0 count_source=summary run={RUN}"
    )
    log = _log(
        BANNER,
        *_full_tick(1),  # no tt record
        tt.format(c=2, s=7),
        _pinned(2),
        _committed(2),
        _completed(2),
        tt.format(c=3, s=8),  # failed after the snapshot read: not completed
    )
    out = tr.time_travel_ticks(tr.parse_tick_records(log, RUN)["ticks"])
    assert [(r["start"], r["cycle"]) for r in out] == [(0, 2), (0, 3)]
    assert out[0]["snapshot"] == 7 and out[0]["committed_alerts"] == 21
    assert out[0]["completed"] is True
    assert out[1]["snapshot"] == 8 and out[1]["completed"] is False
    assert out[1]["committed_alerts"] is None


@pytest.mark.parametrize(
    "text,expected",
    [
        (None, None),
        ("", None),
        ("2026-01-02T03:04:05Z", (2026, 1, 2, 3, 4, 5, 0)),
        ("2026-01-02T03:04:05", (2026, 1, 2, 3, 4, 5, 0)),
        ("2026-01-02T03:04:05.5Z", (2026, 1, 2, 3, 4, 5, 500000)),
        ("2026-01-02T03:04:05.123456789Z", (2026, 1, 2, 3, 4, 5, 123456)),
        ("garbage", None),
        ("2026-13-02T03:04:05Z", None),
    ],
)
def test_parse_utc_reads_any_fraction_length(text, expected):
    got = tr._parse_utc(text)
    if expected is None:
        assert got is None
    else:
        assert (got.year, got.month, got.day, got.hour, got.minute, got.second,
                got.microsecond) == expected  # fmt: skip


def _tick(end, total):
    return {"ended_at": end, "phases": {"total": total}}


SESSIONS = {"window": {"start": "2026-01-01T10:00:00Z", "end": "2026-01-01T10:10:00Z"}}


def test_overlap_classifies_ticks_by_share_inside_the_window():
    ticks = [
        _tick("2026-01-01T09:50:00Z", 60),  # clean: wholly before
        _tick("2026-01-01T10:05:00Z", 60),  # overlapping: wholly inside
        _tick("2026-01-01T10:10:30Z", 60),  # 30 of 60 s inside: share 0.5, overlaps
        _tick("2026-01-01T10:10:40Z", 60),  # 20 of 60 s inside: neither
        _tick("2026-01-01T09:59:30Z", 60),  # ends before the window: clean
    ]
    out = tr.investigator_tick_overlap(SESSIONS, ticks, None)
    assert out["tick_delta"]["overlapping"] == {"n": 2, "median_total_s": 60.0}
    assert out["tick_delta"]["clean"] == {"n": 2, "median_total_s": 60.0}
    # The neither tick counts only in m of "k of m".
    assert out["load_label"].endswith(": 2 of 5 ticks overlap")
    assert "10:00:00Z-2026-01-01T10:10:00Z" in out["load_label"]


def test_overlap_shifts_cluster_clock_by_offset():
    # On the cluster clock the tick ended at 10:35; cluster is 30 min ahead of
    # the host, so on the host it ended at 10:05, inside the window.
    t = [_tick("2026-01-01T10:35:00Z", 60)]
    shifted = tr.investigator_tick_overlap(SESSIONS, t, 1800.0)
    assert shifted["tick_delta"]["overlapping"]["n"] == 1
    unshifted = tr.investigator_tick_overlap(SESSIONS, t, None)
    assert unshifted["tick_delta"]["clean"]["n"] == 1
    assert unshifted["tick_delta"]["overlapping"]["n"] == 0


def test_overlap_only_counts_ticks_inside_the_continuous_window():
    ticks = [
        _tick("2026-01-01T09:00:00Z", 60),  # warm-up, before the window
        _tick("2026-01-01T09:55:00Z", 60),
        _tick("2026-01-01T11:30:00Z", 60),  # after the window
    ]
    window = {"start": "2026-01-01T09:30:00Z", "end": "2026-01-01T11:00:00Z"}
    out = tr.investigator_tick_overlap(SESSIONS, ticks, None, window)
    assert out["tick_delta"]["clean"]["n"] == 1
    assert out["load_label"].endswith(": 0 of 1 ticks overlap")


def test_overlap_none_when_sessions_did_not_run_or_no_tick_is_timed():
    ticks = [_tick("2026-01-01T10:05:00Z", 60)]
    assert tr.investigator_tick_overlap({}, ticks, None) is None
    assert (
        tr.investigator_tick_overlap({"window": {"start": "2026-01-01T10:00:00Z"}}, ticks, 0)
        is None
    )
    assert tr.investigator_tick_overlap(SESSIONS, [], None) is None
    untimed = [{"ended_at": "2026-01-01T10:05:00Z"}, {"phases": {"total": 5}}, _tick("bad", 5)]
    assert tr.investigator_tick_overlap(SESSIONS, untimed, None) is None


def test_overlap_zero_length_tick_counts_by_its_instant():
    ticks = [_tick("2026-01-01T10:05:00Z", 0), _tick("2026-01-01T09:00:00Z", 0)]
    out = tr.investigator_tick_overlap(SESSIONS, ticks, None)
    assert out["tick_delta"]["overlapping"]["n"] == 1
    assert out["tick_delta"]["clean"]["n"] == 1


def test_overlap_medians_are_rounded_and_empty_group_is_none():
    ticks = [_tick("2026-01-01T10:02:00Z", 10), _tick("2026-01-01T10:04:00Z", 21)]
    out = tr.investigator_tick_overlap(SESSIONS, ticks, None)
    assert out["tick_delta"]["overlapping"]["median_total_s"] == 15.5
    assert out["tick_delta"]["clean"] == {"n": 0, "median_total_s": None}
