"""AML investigator sessions under load: the record a sessions round leaves
(rows, latency percentiles, failures, BOUNDED BY labels, status), the case
pick, the time budget and the refusals that skip the round."""

from __future__ import annotations

import time
from datetime import datetime
from types import SimpleNamespace

import pytest

from lakebench.benchmark import investigator_sessions as ins
from lakebench.benchmark.queries import INVESTIGATOR_QUERIES, SESSION_SUFFIX
from lakebench.benchmark.runner import QueryResult, StreamResult

IQ1, IQ2, IQ3, IQ4 = (q.name for q in INVESTIGATOR_QUERIES)
CASES = ["case-" + c * 24 for c in "abcd"]
T0, T1 = datetime(2026, 1, 1, 10, 0, 0, 250000), datetime(2026, 1, 1, 10, 5, 0)


def _qr(name, secs=1.0, rows=5, ok=True, err="", bound=True):
    q = next(q for q in INVESTIGATOR_QUERIES if q.name == name)
    if bound and name != IQ4:
        q = SimpleNamespace(name=name + SESSION_SUFFIX)
    return QueryResult(
        query=q, elapsed_seconds=secs, rows_returned=rows, success=ok, error_message=err
    )


def _stream(i, *results):
    return StreamResult(stream_id=i, queries=list(results))


def _ok_stream(i, secs=1.0, rows=5):
    return _stream(i, *(_qr(n, secs=secs, rows=rows) for n in (IQ1, IQ2, IQ3, IQ4)))


def _record(streams, cases=CASES[:2], requested=2, **kw):
    result = SimpleNamespace(stream_results=streams)
    return ins.session_record(requested, list(cases), result, {IQ1: 2.0}, T0, T1, **kw)


# ---------------------------------------------------------------------------
# nearest_rank
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "values,pct,expected",
    [
        ([], 50, None),
        ([7], 50, 7.0),
        ([7], 95, 7.0),
        ([1, 2, 3, 4], 50, 2.0),  # smallest value with >= 50% at or below
        ([1, 2, 3, 4], 51, 3.0),
        ([1, 2, 3, 4], 100, 4.0),
        ([4, 1, 3, 2], 75, 3.0),  # unsorted input
        (list(range(1, 21)), 95, 19.0),
        (list(range(1, 21)), 5, 1.0),
        ([5, 6], 1, 5.0),  # rank never falls below 1
    ],
)
def test_nearest_rank(values, pct, expected):
    assert ins.nearest_rank(values, pct) == expected


def test_nearest_rank_takes_any_iterable():
    assert ins.nearest_rank((x for x in [3.5, 1.5, 2.5]), 50) == 2.5


# ---------------------------------------------------------------------------
# time budget
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "remaining,expected",
    [
        (-5, 0),
        (0, 0),
        (40, 0),  # 40 / 4 - 10 = 0
        (160, 30),
        (200, 40),
        (1000, 240),
        (1240, 300),  # at the cap
        (10_000, 300),  # capped
    ],
)
def test_query_timeout_leaves_room_for_four_queries_and_cleanup(remaining, expected):
    assert ins.query_timeout(remaining) == expected
    # Four queries each running to the limit plus cleanup end inside the window.
    assert 4 * (ins.query_timeout(remaining) + ins.CLEANUP_MARGIN_S) <= max(remaining, 40)


@pytest.mark.parametrize("remaining,expected", [(-1, 0), (0, 0), (50, 10), (600, 120), (5000, 120)])
def test_case_query_timeout_is_a_fifth_of_the_time_left_capped(remaining, expected):
    assert ins.case_query_timeout(remaining) == expected


def test_timeout_bound_label_names_the_limit():
    assert ins.timeout_bound(45) == "BOUNDED BY Lakebench per-query timeout (45s)"


# ---------------------------------------------------------------------------
# baseline_seconds
# ---------------------------------------------------------------------------


def test_baseline_seconds_keeps_investigator_queries_only():
    rows = [
        {"name": IQ1, "elapsed_seconds": 1.23456, "success": True},
        {"query_name": IQ2, "elapsed_seconds": 2},
        {"name": IQ3, "elapsed_seconds": 9, "success": False},  # failed: no baseline
        {"name": "FQ1_scan", "elapsed_seconds": 5},
        {"name": IQ4, "elapsed_seconds": None},
        {"elapsed_seconds": 4},
    ]
    assert ins.baseline_seconds(rows) == {IQ1: 1.235, IQ2: 2.0, IQ4: 0.0}


def test_baseline_seconds_empty_and_none():
    assert ins.baseline_seconds([]) == {}
    assert ins.baseline_seconds(None) == {}


# ---------------------------------------------------------------------------
# session queries and SQL ids
# ---------------------------------------------------------------------------


def test_session_queries_bind_the_case_to_iq1_to_iq3_and_leave_iq4():
    qs = ins.session_queries(CASES[0])
    assert [q.name for q in qs] == [
        IQ1 + SESSION_SUFFIX,
        IQ2 + SESSION_SUFFIX,
        IQ3 + SESSION_SUFFIX,
        IQ4,
    ]
    assert all(CASES[0] in q.sql for q in qs[:3])
    assert qs[3].sql == INVESTIGATOR_QUERIES[3].sql


def test_session_queries_refuse_an_id_that_is_not_a_case_id():
    with pytest.raises(ValueError, match="not a case id"):
        ins.session_queries("x'; DROP TABLE gold.cases; --")


def test_session_sql_ids_are_stable_12_char_hashes_per_query():
    ids = ins.session_sql_ids()
    assert list(ids) == [IQ1, IQ2, IQ3, IQ4]
    assert all(len(v) == 12 and int(v, 16) >= 0 for v in ids.values())
    assert len(set(ids.values())) == 4
    assert ids == ins.session_sql_ids()


def test_session_sql_ids_change_when_a_template_changes(monkeypatch):
    import dataclasses

    before = ins.session_sql_ids()
    changed = [
        dataclasses.replace(q, sql=q.sql + "\n-- x") if q.name == IQ2 else q
        for q in INVESTIGATOR_QUERIES
    ]
    monkeypatch.setattr(ins, "INVESTIGATOR_QUERIES", changed)
    after = ins.session_sql_ids()
    assert after[IQ2] != before[IQ2]
    assert {k: v for k, v in after.items() if k != IQ2} == {
        k: v for k, v in before.items() if k != IQ2
    }


# ---------------------------------------------------------------------------
# case query and selection
# ---------------------------------------------------------------------------


class _Executor:
    def __init__(self, output="", success=True, error="", raises=None, clock=None):
        self.output, self.success, self.error = output, success, error
        self.raises, self.clock = raises, clock
        self.executed = []

    def adapt_query(self, sql):
        return "ADAPTED " + sql

    def execute_query(self, sql, timeout=None):
        self.executed.append((sql, timeout))
        if self.clock is not None:
            self.clock[0] += 5.0
        if self.raises:
            raise self.raises
        return SimpleNamespace(success=self.success, raw_output=self.output, error=self.error)


def _runner(executor, run_id="run-1", engine="trino"):
    return SimpleNamespace(
        executor=executor,
        catalog="lakehouse",
        tm_run_id=run_id,
        _extra_tables={"gold_cases": "gold.cases"},
        _engine_name=lambda: engine,
        run_throughput=None,
    )


def test_case_query_filters_to_the_run_orders_like_iq1_and_limits():
    sql = ins.case_query(_runner(_Executor()), 3)
    assert sql.startswith("ADAPTED SELECT case_id FROM lakehouse.gold.cases")
    assert "WHERE base_run_id = 'run-1'" in sql
    assert "ORDER BY CASE WHEN case_status = 'closed' THEN 1 ELSE 0 END, CASE priority" in sql
    assert sql.endswith("opened_date, case_id LIMIT 3")
    assert "\n" not in sql


def test_case_query_escapes_quotes_in_the_run_id_and_tolerates_none():
    assert "base_run_id = 'a''b'" in ins.case_query(_runner(_Executor(), run_id="a'b"), 1)
    assert "base_run_id = ''" in ins.case_query(_runner(_Executor(), run_id=None), 1)


def test_select_cases_reads_ids_by_shape_dedups_and_truncates():
    out = f"case_id\n{CASES[0]}\n {CASES[1]} \n{CASES[0]}\nnot-a-case\n{CASES[2]}\n"
    ex = _Executor(output=out)
    got = ins.select_cases(_runner(ex), 2, timeout=77)
    assert got == CASES[:2]
    assert ex.executed[0][1] == 77


def test_select_cases_timeout_is_at_least_one_second():
    ex = _Executor(output=CASES[0])
    ins.select_cases(_runner(ex), 1, timeout=0)
    assert ex.executed[0][1] == 1


def test_select_cases_empty_output_is_no_cases():
    assert ins.select_cases(_runner(_Executor(output="")), 3) == []
    assert ins.select_cases(_runner(_Executor(output=None)), 3) == []


def test_select_cases_raises_with_the_engine_error():
    with pytest.raises(RuntimeError, match="table not found"):
        ins.select_cases(_runner(_Executor(success=False, error="table not found")), 2)
    with pytest.raises(RuntimeError, match="case query failed"):
        ins.select_cases(_runner(_Executor(success=False, error="")), 2)


# ---------------------------------------------------------------------------
# session_record
# ---------------------------------------------------------------------------


def test_record_of_a_clean_round_passes_with_rows_latency_and_window():
    rec = _record([_ok_stream(0, secs=1.0), _ok_stream(1, secs=3.0)], timeout_s=120)
    assert rec["status"] == "pass" and rec["failed"] == [] and rec["empty"] == []
    assert rec["sessions_requested"] == 2 and rec["sessions_run"] == 2
    assert rec["lowered_reason"] is None
    assert rec["case_ids"] == CASES[:2]
    # IQ4 keeps its own name; bound names lose the suffix.
    assert rec["rows_per_session"][CASES[0]] == {IQ1: 5, IQ2: 5, IQ3: 5, IQ4: 5}
    assert rec["seconds_per_session"][CASES[1]][IQ1] == 3.0
    assert rec["latency"][IQ1] == {"p50_s": 1.0, "p95_s": 3.0, "n": 2, "failed": 0}
    assert rec["baseline"] == {IQ1: 2.0}
    assert rec["window"] == {
        "start": "2026-01-01T10:00:00.250000Z",
        "end": "2026-01-01T10:05:00Z",
        "clock": "lakebench host (UTC)",
    }
    assert rec["query_timeout_s"] == 120
    assert rec["session_sql"] == ins.session_sql_ids()
    assert rec["labels"] == ["n=1 per arm", "shared S3 contention"]


def test_record_window_drops_a_timezone_offset_and_marks_utc():
    from datetime import timezone

    stamp = datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
    result = SimpleNamespace(stream_results=[])
    rec = ins.session_record(1, CASES[:1], result, {}, stamp, stamp)
    assert rec["window"]["start"] == "2026-01-01T10:00:00Z"


def test_fewer_cases_than_sessions_is_recorded_not_failed():
    rec = _record([_ok_stream(0)], cases=CASES[:1], requested=3)
    assert rec["sessions_run"] == 1 and rec["sessions_requested"] == 3
    assert rec["lowered_reason"] == "fewer cases than sessions"
    assert rec["status"] == "pass"


def test_zero_rows_from_iq1_or_iq3_fails_but_iq2_and_iq4_may_be_empty():
    streams = [
        _stream(
            0,
            _qr(IQ1, rows=0),
            _qr(IQ2, rows=0),
            _qr(IQ3, rows=4),
            _qr(IQ4, rows=0),
        ),
        _stream(1, _qr(IQ1), _qr(IQ2, rows=0), _qr(IQ3, rows=0), _qr(IQ4, rows=0)),
    ]
    rec = _record(streams)
    assert rec["status"] == "fail"
    assert rec["empty"] == [
        {"case_id": CASES[0], "query": IQ1},
        {"case_id": CASES[1], "query": IQ3},
    ]
    assert rec["failed"] == []


def test_only_empty_iq2_and_iq4_still_passes():
    rec = _record(
        [_stream(0, _qr(IQ1), _qr(IQ2, rows=0), _qr(IQ3), _qr(IQ4, rows=0))],
        cases=CASES[:1],
        requested=1,
    )
    assert rec["status"] == "pass" and rec["empty"] == []


def test_failed_query_is_recorded_once_and_not_also_counted_empty():
    bad = _qr(IQ1, secs=9.0, rows=0, ok=False, err="x" * 500)
    rec = _record([_stream(0, bad, _qr(IQ2), _qr(IQ3), _qr(IQ4)), _ok_stream(1)])
    assert rec["status"] == "fail"
    assert rec["empty"] == []
    assert [(f["case_id"], f["query"]) for f in rec["failed"]] == [(CASES[0], IQ1)]
    assert len(rec["failed"][0]["error"]) == 300
    # The failed query's time is out of the percentiles, its count is in.
    assert rec["latency"][IQ1] == {"p50_s": 1.0, "p95_s": 1.0, "n": 1, "failed": 1}
    # The failed query still has its row count and seconds in the session.
    assert rec["rows_per_session"][CASES[0]][IQ1] == 0
    assert rec["seconds_per_session"][CASES[0]][IQ1] == 9.0


def test_all_sessions_failing_a_query_leaves_no_percentile():
    streams = [
        _stream(i, _qr(IQ1, ok=False, err="boom"), _qr(IQ2), _qr(IQ3), _qr(IQ4)) for i in range(2)
    ]
    rec = _record(streams)
    assert rec["latency"][IQ1] == {"p50_s": None, "p95_s": None, "n": 0, "failed": 2}


def test_latency_percentiles_are_rounded_to_milliseconds():
    rec = _record([_ok_stream(0, secs=1.23456)], cases=CASES[:1], requested=1)
    assert rec["latency"][IQ2]["p50_s"] == 1.235
    assert rec["seconds_per_session"][CASES[0]][IQ2] == 1.235


def test_labels_name_memory_and_timeout_bounds_by_engine():
    mem = _stream(
        0,
        _qr(IQ1, ok=False, err="Query exceeded per-node memory limit"),
        _qr(IQ2),
        _qr(IQ3),
        _qr(IQ4),
    )
    rec = _record([mem], cases=CASES[:1], requested=1, engine="trino")
    assert rec["labels"][2:] == ["BOUNDED BY Trino query.max-memory (Lakebench-set)"]
    rec = _record([mem], cases=CASES[:1], requested=1, engine="other")
    assert rec["labels"][2:] == ["BOUNDED BY engine memory (Lakebench-set)"]
    rec = _record([mem], cases=CASES[:1], requested=1)
    assert rec["labels"][2:] == ["BOUNDED BY engine memory (Lakebench-set)"]


@pytest.mark.parametrize(
    "err", ["Query timed out after 60s", "Query exceeded maximum time limit of 59s"]
)
def test_timeout_label_covers_client_timeout_and_trino_run_time(err):
    s = _stream(0, _qr(IQ1, ok=False, err=err), _qr(IQ2), _qr(IQ3), _qr(IQ4))
    rec = _record([s], cases=CASES[:1], requested=1, timeout_s=60)
    assert rec["labels"][-1] == "BOUNDED BY Lakebench per-query timeout (60s)"
    assert not any("memory" in label for label in rec["labels"])


def test_other_failures_carry_no_bound_label():
    s = _stream(0, _qr(IQ1, ok=False, err="connection refused"), _qr(IQ2), _qr(IQ3), _qr(IQ4))
    rec = _record([s], cases=CASES[:1], requested=1)
    assert rec["labels"] == list(ins.LABELS) and rec["status"] == "fail"


def test_a_successful_query_never_sets_a_bound_label():
    s = _stream(0, _qr(IQ1, ok=True, err="exceeded memory timed out"), _qr(IQ2), _qr(IQ3), _qr(IQ4))
    rec = _record([s], cases=CASES[:1], requested=1)
    assert rec["labels"] == list(ins.LABELS)


def test_result_without_streams_records_an_empty_but_complete_round():
    rec = _record([], cases=CASES[:1], requested=1)
    assert rec["status"] == "pass" and rec["rows_per_session"] == {}
    assert set(rec["latency"]) == {IQ1, IQ2, IQ3, IQ4}
    assert _record(None, cases=CASES[:1], requested=1)["latency"][IQ1]["n"] == 0


# ---------------------------------------------------------------------------
# memory error helper
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text,expected",
    [
        ("Query exceeded per-node memory limit of 1GB", True),
        ("EXCEEDED distributed user MEMORY limit", True),
        ("out of memory", False),  # no "exceeded"
        ("Query exceeded maximum time limit", False),
        ("", False),
    ],
)
def test_memory_error_needs_exceeded_and_memory(text, expected):
    assert ins._memory_error(text) is expected


# ---------------------------------------------------------------------------
# run_sessions
# ---------------------------------------------------------------------------


def _run(runner, requested=2, remaining=1000.0):
    return ins.run_sessions(runner, requested, {IQ1: 2.0}, now=lambda: T0, remaining_s=remaining)


def test_run_sessions_skips_when_the_window_cannot_hold_30s_queries():
    ex = _Executor(output=CASES[0])
    rec = _run(_runner(ex), remaining=150)
    assert rec["status"] == "no_time" and rec["sessions_run"] == 0
    assert "under 30s per query" in rec["reason"] and "150s left" in rec["reason"]
    assert ex.executed == []  # the case pick is not even run


def test_run_sessions_records_a_failing_case_query_without_raising():
    rec = _run(_runner(_Executor(success=False, error="catalog gone")))
    assert rec["status"] == "case_query_failed" and "catalog gone" in rec["reason"]
    rec = _run(_runner(_Executor(raises=ConnectionError("reset"))))
    assert rec["status"] == "case_query_failed" and "reset" in rec["reason"]


def test_run_sessions_with_no_cases_is_no_cases():
    rec = _run(_runner(_Executor(output="case_id\n")))
    assert rec["status"] == "no_cases" and rec["case_ids"] == []
    assert rec["sessions_requested"] == 2 and rec["labels"] == list(ins.LABELS)


def test_run_sessions_runs_one_hot_stream_per_case_and_records_it(monkeypatch):
    monkeypatch.setattr(time, "monotonic", lambda: 50.0)
    ex = _Executor(output="\n".join(CASES[:3]))
    seen = {}

    def run_throughput(**kw):
        seen.update(kw)
        return SimpleNamespace(
            stream_results=[_ok_stream(i) for i in range(len(kw["stream_queries"]))]
        )

    runner = _runner(ex)
    runner.run_throughput = run_throughput
    rec = _run(runner, requested=3, remaining=1000.0)
    assert rec["status"] == "pass" and rec["sessions_run"] == 3
    assert rec["case_ids"] == CASES[:3] and rec["baseline"] == {IQ1: 2.0}
    assert seen["cache"] == "hot" and seen["iterations"] == 1 and seen["shuffle"] is False
    assert seen["query_timeout"] == rec["query_timeout_s"] == ins.query_timeout(1000.0)
    names = [[q.name for q in s] for s in seen["stream_queries"]]
    assert len(names) == 3 and names[0][0] == IQ1 + SESSION_SUFFIX and names[0][3] == IQ4
    assert ex.executed[0][1] == ins.case_query_timeout(1000.0)


def test_run_sessions_asks_the_runner_for_its_engine_label():
    ex = _Executor(output=CASES[0])
    mem = _stream(0, _qr(IQ1, ok=False, err="exceeded memory"), _qr(IQ2), _qr(IQ3), _qr(IQ4))
    runner = _runner(ex, engine="trino")
    runner.run_throughput = lambda **kw: SimpleNamespace(stream_results=[mem])
    rec = _run(runner, requested=1)
    assert "BOUNDED BY Trino query.max-memory (Lakebench-set)" in rec["labels"]


def test_run_sessions_recomputes_the_timeout_after_the_slow_case_pick(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    # 170 s left passes the first check (timeout 32 s); the pick takes 5 s of
    # the clock, leaving 165 s (timeout 31 s), still enough.
    ex = _Executor(output=CASES[0], clock=clock)
    runner = _runner(ex)
    seen = {}
    runner.run_throughput = lambda **kw: seen.update(kw) or SimpleNamespace(stream_results=[])
    _run(runner, requested=1, remaining=170.0)
    assert seen["query_timeout"] == 31
    # 162 s passes the first check (30 s) but 157 s after the pick does not.
    seen.clear()
    rec = _run(runner, requested=1, remaining=162.0)
    assert rec["status"] == "no_time" and not seen
    assert "157s left" in rec["reason"]
