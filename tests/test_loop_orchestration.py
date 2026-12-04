"""Loop orchestration: the iteration hooks in ``cli/_loop.py`` driven with
local fakes (a recording datagen deployer, a fake benchmark runner, a fake
scorer), the way ``cli/_run.py``'s cycle loop calls them. The run command's
own wiring is covered by the last tests, which run the real command with the
hooks replaced by recorders."""

from __future__ import annotations

import json
import types
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from lakebench.cli import _loop
from lakebench.deploy import DeploymentResult, DeploymentStatus
from lakebench.deploy.corpus import SeriesRead, series_problem
from lakebench.exit_codes import ExitCode
from lakebench.metrics import verdict as V
from lakebench.metrics.collector import CycleMetrics, JobMetrics, PipelineMetrics
from lakebench.modules.pipeline_engines.spark.job import JobState, JobType
from tests.conftest import make_config
from tests.fixtures import stored_records as sr

RUN_ID = "run-20261101-000000-abc123"
T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)
#: The real submit function: the ``world`` fixture replaces it with a recorder.
REAL_SUBMIT = _loop.submit_loop_app


def _cfg(cycles: int = 3):
    return make_config(
        recipe="hive-iceberg-spark-trino",
        architecture={"pipeline": {"mode": "loop", "cycles": cycles}},
        workload={"schema": "financial", "loop": {}},
    )


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class Calls:
    """Everything the fakes were asked to do, in order."""

    def __init__(self) -> None:
        self.events: list[tuple] = []
        self.deployed: list[int] = []

    def add(self, *event: Any) -> None:
        self.events.append(event)

    def named(self, name: str) -> list[tuple]:
        return [e for e in self.events if e[0] == name]


class FakeInterrupt:
    def __init__(self, calls: Calls) -> None:
        self.calls = calls

    def creating(self, kind, name):
        self.calls.add("creating", kind, name)

    def not_created(self, kind, name):
        self.calls.add("not_created", kind, name)

    def datagen_created(self):
        self.calls.add("datagen_created")

    def finished(self, kind, name):
        self.calls.add("finished", kind, name)

    def submitted(self, status):
        self.calls.add("submitted", status.state)


class FakeJournal:
    def __init__(self) -> None:
        self.recorded: list[Any] = []

    def record(self, *args, **kwargs):
        self.recorded.append((args, kwargs))


def _window(slice_index: int) -> tuple[str, str]:
    """A slice's event-time window; slice 5 is placed out of order on purpose."""
    day = 90 - slice_index if slice_index == 5 else slice_index
    return (
        f"2021-{1 + day // 28:02d}-{1 + day % 28:02d}",
        f"2021-{1 + day // 28:02d}-{2 + day % 28:02d}",
    )


@pytest.fixture
def world(monkeypatch):
    """A recording deployer, series marker and clock, plus the settings a test
    changes: ``fail_at`` (a slice whose deploy fails) and ``interrupt_at`` (a
    slice whose deploy raises ``KeyboardInterrupt``)."""
    calls = Calls()
    state = types.SimpleNamespace(
        fail_at=None,
        interrupt_at=None,
        marks=[],
        mark="written",
        # A loop app (by job type value) whose submit fails, or that ends failed.
        submit_fail=None,
        app_fail=None,
        # The reason the ML detect app prints a skip event for (None: it scores).
        ml_skip=None,
        inflight=[],
        # Period close: payments the reproduce read returns, an investigator
        # record (None: sessions not requested), and a seam that raises.
        reproduce_rows=31,
        investigators=None,
        raises=None,
    )

    class Deployer:
        def __init__(self, engine, allow_stale_bronze=False, stale_record=None):
            calls.add("deployer", allow_stale_bronze, stale_record)

        def deploy_cycle(self, index, total):
            calls.deployed.append(index)
            calls.add("deploy", index, total)
            if state.interrupt_at == index:
                raise KeyboardInterrupt
            if state.fail_at == index:
                return DeploymentResult(
                    component="datagen",
                    status=DeploymentStatus.FAILED,
                    message="no capacity",
                    elapsed_seconds=0,
                )
            lo, hi = _window(index)
            return DeploymentResult(
                component="datagen",
                status=DeploymentStatus.SUCCESS,
                message="submitted",
                elapsed_seconds=0,
                details={"timestamp_start": lo, "timestamp_end": hi},
            )

        def wait_for_completion(self, timeout_seconds=None):
            calls.add("wait", timeout_seconds)
            return DeploymentResult(
                component="datagen",
                status=DeploymentStatus.SUCCESS,
                message="done",
                elapsed_seconds=0,
            )

    monkeypatch.setattr("lakebench.deploy.DatagenDeployer", Deployer)
    monkeypatch.setattr("lakebench.deploy.DeploymentEngine", lambda cfg: object())

    def record_cycle(cfg, cycle, total, run_id):
        calls.add("marker", cycle, total, run_id)
        return state.mark

    monkeypatch.setattr(_loop, "_record_series_cycle", record_cycle)

    # Each timed wait takes 2 s and each utc_now() is one minute later.
    clock = {"t": 0.0, "n": 0}

    def fake_time() -> float:
        clock["t"] += 2.0
        return clock["t"]

    def fake_utc_now():
        clock["n"] += 1
        return datetime(2026, 11, 1, 0, clock["n"], tzinfo=timezone.utc)

    monkeypatch.setattr(_loop, "time", types.SimpleNamespace(time=fake_time))
    monkeypatch.setattr(_loop, "utc_now", fake_utc_now)

    # Benchmark, scoring and the benchmark gate.
    class Runner:
        def __init__(self, cfg, tm_run_id=None):
            calls.add("runner", tm_run_id)

        def run_power(self, **kwargs):
            calls.add("benchmark", kwargs["cache"], kwargs["iterations"], kwargs["query_timeout"])
            return types.SimpleNamespace(
                mode="power",
                cache="hot",
                scale=1.0,
                qph=321.5,
                total_seconds=11.0,
                queries=[],
                iterations=kwargs["iterations"],
                engine="trino",
            )

    monkeypatch.setattr("lakebench.benchmark.BenchmarkRunner", Runner)

    def score(cfg, run_id, *, covered, timeout):
        calls.add("scoring", run_id, covered, timeout)
        return {"status": "scored", "total_alerts": 120}

    monkeypatch.setattr(_loop, "_score_financial_via_queries", score)
    monkeypatch.setattr(_loop, "_benchmark_gate_problems", lambda cfg, queries: [])

    def submit(ctx, job_type, env):
        """A recording stand-in for the real submit: one job record, and for the
        tag app the events its driver would print."""
        name = job_type.value
        calls.add("app", name, env)
        if state.submit_fail == name:
            return f"submit failed: {name}"
        ok = state.app_fail != name
        job = JobMetrics(
            job_name=f"lakebench-{name}",
            job_type=name,
            start_time=T0,
            end_time=T0 + timedelta(seconds=5),
            elapsed_seconds=5.0,
            success=ok,
            error_message=None if ok else "driver exited with code 1",
        )
        ctx.collector.current_run.jobs.append(job)
        if name == "loop-tag" and ok:
            ctx.events.extend(_tag_events(int(env["LB_LOOP_ITERATION"]), ctx.cfg))
        if name == "loop-train" and ok:
            ctx.events.append(_decision(int(env["LB_LOOP_ITERATION"])))
        if name == "loop-ml-detect" and ok and state.ml_skip:
            ctx.events.append(
                {
                    "event": "skip",
                    "stage": "ml-detect",
                    "k": int(env["LB_LOOP_ITERATION"]),
                    "reason": state.ml_skip,
                }
            )
        return job

    monkeypatch.setattr(_loop, "submit_loop_app", submit)
    monkeypatch.setattr(
        _loop, "_write_periods", lambda ctx: calls.add("periods", [dict(p) for p in ctx.periods])
    )

    def investigate(cfg, run_id):
        calls.add("investigate", run_id)
        return state.investigators or {"unknown": "investigator sessions not requested"}

    def maintain(ctx):
        calls.add("maintenance")
        if state.raises == "maintenance":
            raise RuntimeError("trino is gone")
        return {"maintenance_s": 3.0, "outcomes": [{"kind": "expire", "succeeded": 4}]}

    def query_engine(ctx):
        def run_tsv(sql, timeout):
            calls.add("reproduce", sql)
            return [[str(state.reproduce_rows)]]

        return run_tsv, "lakehouse"

    def measure_storage(ctx):
        calls.add("storage")
        gib = 1024**3
        return {
            "tables": [
                {"table": "silver.transactions", "layer": "silver", "metadata_bytes": 2048.0}
            ],
            "layers": {"silver": {"current_bytes": 2.0 * gib}},
            "excluded": {"ML loop (<gold>/_ml_loop/)": 664.0},
        }

    def collect_platform(ctx, start, end):
        calls.add("platform", start, end)
        return {"absent": "observability off"}

    monkeypatch.setattr(_loop, "investigate", investigate)
    monkeypatch.setattr(_loop, "_maintain", maintain)
    monkeypatch.setattr(_loop, "_query_engine", query_engine)
    monkeypatch.setattr(_loop, "_measure_storage", measure_storage)
    monkeypatch.setattr(_loop, "_collect_platform", collect_platform)
    state.calls = calls
    return state


def _tag_events(k: int, cfg) -> list[dict[str, Any]]:
    """What loop-tag prints at iteration *k*: one slice a month, so the newest
    transaction is in month 14 + k of the corpus (month 15 at iteration 1)."""
    month = 14 + k
    return [
        {
            "event": "tag",
            "stage": "tag",
            "k": k,
            "table": table,
            "snapshot_id": 100 + k,
            "committed_at": "2026-11-01T00:00:00",
            "total_records": total,
        }
        for table, total in (
            (cfg.architecture.tables.silver, 1000 * (15 + k)),
            (cfg.architecture.tables.gold_alerts, 50),
        )
    ] + [
        {
            "event": "period",
            "stage": "tag",
            "k": k,
            "min_ts": "2021-01-03T00:00:00",
            "max_ts": f"{2021 + month // 12}-{month % 12 + 1:02d}-09T10:00:00",
        }
    ]


def _decision(k: int) -> dict[str, Any]:
    """What loop-train prints at iteration *k*: the first model is promoted at
    iteration 2, and production is kept after it."""
    return {
        "event": "decision",
        "stage": "train",
        "k": k,
        "promoted": k == 2,
        "reason": "no production model" if k == 2 else "challenger gained 0.000, under the margin",
        "ap_challenger": 0.4,
        "ap_production": None if k == 2 else 0.4,
        "units": 500,
        "positives": 20,
        "censored_units": 1,
        "train_rows": 450,
        "sample_fraction": 1.0,
        "eval_units": 60,
        "eval_positives": 5,
        "ml_only_escalations": 0,
        "version_in_production": "v2",
    }


def _ctx(world, cfg=None, *, n: int = 3) -> _loop.LoopContext:
    cfg = cfg or _cfg(n)
    run = PipelineMetrics(run_id=RUN_ID, deployment_name="loop-fixture", start_time=T0)
    collector = types.SimpleNamespace(current_run=run)
    collector.record_benchmark = lambda bench: setattr(run, "benchmark", bench)
    collector.record_job = run.jobs.append
    return _loop.LoopContext(
        cfg=cfg,
        k8s=None,
        job_manager=None,
        monitor=None,
        collector=collector,
        metrics_storage=None,
        journal=FakeJournal(),
        console=types.SimpleNamespace(print=lambda *a, **k: None),
        interrupt=FakeInterrupt(world.calls),
        run_id=RUN_ID,
        timeout=900,
        stale_allowed=True,
        stale_record={"objects_before": 4},
        set_inflight=lambda job_type, state: world.inflight.append((job_type, state)),
    )


def _gold(k: int, *, alerts=None, errors=None, tm: str = "pass") -> JobMetrics:
    """The gold-finalize job of iteration *k* as the stage loop records it."""
    return JobMetrics(
        job_name="lakebench-gold-finalize",
        job_type="gold-finalize",
        start_time=T0,
        end_time=T0,
        elapsed_seconds=30.0,
        success=True,
        alerts_by_rule={"W1_structuring": 5, "W2_rapid_movement": 3} if alerts is None else alerts,
        rule_errors=errors or {},
        tm_invariants={str(k): {"cases_consistent": {"status": tm, "detail": "checked"}}},
        tm_status={str(k): {"status": "ran", "reason": ""}},
    )


def _silver(k: int) -> JobMetrics:
    """The silver-build job of iteration *k* as the stage loop records it."""
    return JobMetrics(
        job_name="lakebench-silver-build",
        job_type="silver-build",
        start_time=T0,
        end_time=T0,
        elapsed_seconds=20.0,
        success=True,
    )


def run_loop(
    ctx: _loop.LoopContext, n: int, *, gold=None, inbound=False, stage_fail=None
) -> dict[str, Any]:
    """The cycle loop of ``cli/_run.py`` for a loop run: datagen, a gold job,
    the cycle record, then the learning hook, and after the last iteration the
    finish hook. A hook's reason stops the loop as a failed stage does. The
    loop block is written at the end, as the run's finally does. With *inbound*
    each iteration runs a silver job and then the scorer hook before its gold
    job, and a scorer that fails leaves as the stage loop does. *stage_fail* is
    ``(k, job_type)``: that stage of iteration *k* ends failed, as a Spark
    stage does, and the iteration leaves with the jobs run so far."""
    gold = gold or (lambda k: _gold(k))
    run = ctx.collector.current_run
    out: dict[str, Any] = {"stopped_at": None, "reason": None}
    try:
        for k in range(1, n + 1):
            reason = _loop.loop_datagen(ctx, k)
            if reason is None and (inbound or stage_fail):
                silver = _silver(k)
                stages = [silver]
                run.jobs.append(silver)
                leaving: Any = None
                if stage_fail == (k, "silver-build"):
                    leaving = silver
                else:
                    scorer = _loop.loop_inbound(ctx, k) if inbound else {}
                    if isinstance(scorer, str):
                        leaving = scorer
                    elif stage_fail == (k, "gold-finalize"):
                        leaving = gold(k)
                        run.jobs.append(leaving)
                        stages.append(leaving)
                if isinstance(leaving, JobMetrics):
                    leaving.success = False
                    leaving.alerts_by_rule = {}  # a stage that failed counted nothing
                    leaving.error_message = "driver exited with code 1"
                    leaving = f"{leaving.job_type} failed: {leaving.error_message}"
                if leaving is not None:
                    _loop.loop_stage_failed(ctx, k, leaving, stages)
                    out.update(stopped_at=k, reason=leaving)
                    break
            if reason is None:
                dg = ctx.datagen
                run.jobs.append(gold(k))
                run.cycles.append(
                    CycleMetrics(
                        cycle_index=k - 1,
                        timestamp_start=dg.timestamp_start,
                        timestamp_end=dg.timestamp_end,
                        datagen_elapsed_seconds=dg.datagen_elapsed_seconds,
                        datagen_start=dg.datagen_start,
                        datagen_end=dg.datagen_end,
                    )
                )
                reason = _loop.loop_learning(ctx, k)
            if reason is None and k == n:
                reason = _loop.loop_finish(ctx)
            if reason is not None:
                _loop.loop_failed(ctx, k, reason)
                out.update(stopped_at=k, reason=reason)
                break
    finally:
        _loop.loop_end(ctx, interrupted=None)
    return out


# ---------------------------------------------------------------------------
# Slices and the iteration-1 cycle record
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("cycles", "per_iteration"),
    [
        pytest.param(3, [list(range(16)), [16], [17]], id="three-iterations"),
        pytest.param(5, [list(range(16)), [16], [17], [18], [19]], id="five-iterations"),
    ],
)
def test_each_iteration_deploys_its_slices_of_sixty(world, cycles, per_iteration):
    ctx = _ctx(world, n=cycles)
    for k, expected in enumerate(per_iteration, start=1):
        start = len(world.calls.deployed)
        assert _loop.loop_datagen(ctx, k) is None
        assert world.calls.deployed[start:] == expected, f"iteration {k}"
    assert {e[2] for e in world.calls.named("deploy")} == {60}
    # Every slice is recorded in the corpus series marker, in order, as sixty.
    assert [e[1] for e in world.calls.named("marker")] == [
        s for group in per_iteration for s in group
    ]
    assert {e[2] for e in world.calls.named("marker")} == {60}
    assert {e[3] for e in world.calls.named("marker")} == {RUN_ID}


def test_a_slice_runs_with_the_stale_bronze_flags_and_the_batch_interrupt_calls(world):
    ctx = _ctx(world)
    assert _loop.loop_datagen(ctx, 2) is None
    assert world.calls.events[:6] == [
        ("deployer", True, {"objects_before": 4}),
        ("creating", "Job", "lakebench-datagen"),
        ("deploy", 16, 60),
        ("datagen_created",),
        ("wait", 900),
        ("finished", "Job", "lakebench-datagen"),
    ]


def test_the_first_iteration_is_one_cycle_record_over_sixteen_slices(world):
    ctx = _ctx(world)
    assert _loop.loop_datagen(ctx, 1) is None
    dg = ctx.datagen
    assert isinstance(dg, CycleMetrics)
    assert dg.cycle_index == 0
    # The first slice's datagen began first; the last slice's marker write ended it.
    assert dg.datagen_start.startswith("2026-11-01T00:01:")
    assert dg.datagen_end.startswith("2026-11-01T00:17:")
    assert dg.datagen_start < dg.datagen_end
    # Sixteen waits of 2 s each.
    assert dg.datagen_elapsed_seconds == pytest.approx(32.0)
    # The earliest start and latest end of the sixteen windows, slice 5's
    # window being the latest.
    starts = [_window(i)[0] for i in range(16)]
    ends = [_window(i)[1] for i in range(16)]
    assert dg.timestamp_start == min(starts)
    assert dg.timestamp_end == max(ends)
    assert dg.timestamp_end == _window(5)[1]


def test_a_later_iteration_is_the_one_slice_it_deployed(world):
    ctx = _ctx(world)
    assert _loop.loop_datagen(ctx, 3) is None
    assert ctx.datagen.cycle_index == 2
    assert (ctx.datagen.timestamp_start, ctx.datagen.timestamp_end) == _window(17)
    assert ctx.datagen.datagen_elapsed_seconds == pytest.approx(2.0)


def test_the_first_slice_marks_the_series_as_begun(world, monkeypatch):
    seen: list[str] = []
    monkeypatch.setattr(_loop, "_cycle_series_after", lambda run, cfg, mark: seen.append(mark))
    ctx = _ctx(world)
    assert _loop.loop_datagen(ctx, 1) is None
    # "begun" once, at slice 0, then the marker write result for every slice.
    assert seen[0] == "begun"
    assert seen.count("begun") == 1
    assert seen[1:] == ["written"] * 16


@pytest.mark.parametrize(
    ("setting", "reason", "code"),
    [
        pytest.param(
            {"fail_at": 4},
            "datagen slice 4 failed: no capacity",
            ExitCode.FAILED,
            id="deploy-fails",
        ),
        pytest.param({"mark": "conflict"}, "replaced", ExitCode.REFUSED, id="marker-conflict"),
    ],
)
def test_a_slice_that_fails_stops_the_hook_with_its_reason(world, setting, reason, code):
    for key, value in setting.items():
        setattr(world, key, value)
    ctx = _ctx(world)
    got = _loop.loop_datagen(ctx, 1)
    assert got is not None and reason in got
    assert ctx.exit_code == code
    assert ctx.datagen is None
    if "fail_at" in setting:
        # Nothing is deployed after the failed slice.
        assert world.calls.deployed == [0, 1, 2, 3, 4]
        assert world.calls.named("not_created") == [("not_created", "Job", "lakebench-datagen")]


# ---------------------------------------------------------------------------
# Per-iteration gates
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("gold", "needle"),
    [
        pytest.param(lambda k: _gold(k), None, id="passes"),
        pytest.param(
            lambda k: _gold(k, errors={"W3_layering": "boom"}) if k == 1 else _gold(k),
            "Detection rule W3_layering failed: boom",
            id="crashed-rule",
        ),
        pytest.param(
            lambda k: _gold(k, alerts={"W1_structuring": 0}) if k == 1 else _gold(k),
            "zero alerts",
            id="zero-alerts",
        ),
        pytest.param(
            lambda k: _gold(k, tm="fail") if k == 1 else _gold(k),
            "workflow invariant cases_consistent fail",
            id="tm-invariant-fails",
        ),
    ],
)
def test_the_learning_hook_gates_each_iteration(world, gold, needle):
    ctx = _ctx(world)
    run = ctx.collector.current_run
    run.jobs.append(gold(1))
    reason = _loop.loop_learning(ctx, 1)
    if needle is None:
        assert reason is None
        assert run.tm_operations["status"] == "pass"
    else:
        assert reason is not None and needle in reason


def test_the_gate_of_iteration_two_judges_its_own_gold_job_and_every_tm_cycle(world):
    ctx = _ctx(world)
    run = ctx.collector.current_run
    # Iteration 1 left a failed rule; iteration 2's job is clean.
    run.jobs.extend([_gold(1, errors={"W3_layering": "boom"}), _gold(2)])
    assert _loop.loop_learning(ctx, 2) is None
    # A TM invariant that failed in iteration 1 still fails the gate at 2.
    run.jobs[0] = _gold(1, tm="fail")
    reason = _loop.loop_learning(ctx, 2)
    assert reason is not None and "cycle 1: workflow invariant cases_consistent fail" in reason


def test_a_missing_gold_job_fails_the_iteration(world):
    ctx = _ctx(world)
    reason = _loop.loop_learning(ctx, 1)
    assert reason is not None and "gold-finalize" in reason


# ---------------------------------------------------------------------------
# The benchmark and planted scoring, once, after the last iteration
# ---------------------------------------------------------------------------


def test_benchmark_and_planted_scoring_run_once_after_the_last_iteration(world):
    ctx = _ctx(world, n=3)
    out = run_loop(ctx, 3)
    assert out["stopped_at"] is None
    names = [e[0] for e in world.calls.events]
    assert names.count("benchmark") == 1
    assert names.count("scoring") == 1
    # After the last slice, benchmark first, then the scorer.
    assert names.index("benchmark") > max(i for i, n in enumerate(names) if n == "marker")
    assert names.index("scoring") > names.index("benchmark")
    # The batch call's arguments: hot cache, the configured iterations, the
    # AML per-query limit; the investigator queries read this run's tables.
    assert world.calls.named("benchmark")[0] == ("benchmark", "hot", 3, 900)
    assert world.calls.named("runner") == [("runner", RUN_ID)]
    assert world.calls.named("scoring") == [("scoring", RUN_ID, None, 900)]
    run = ctx.collector.current_run
    assert run.benchmark.qph == 321.5
    assert run.financial_scoring["status"] == "scored"
    assert ctx.benchmark_qph == 321.5
    # The cleanup of the run's tags is recorded beside the verdict (below).
    verdict = {key: v for key, v in run.loop.items() if key not in ("cleanup", "summary")}
    assert verdict == {"status": "pass", "failed_iteration": None}


def test_a_failed_iteration_runs_no_benchmark_and_no_scoring(world):
    ctx = _ctx(world, n=3)
    out = run_loop(
        ctx, 3, gold=lambda k: _gold(k, errors={"W3_layering": "boom"}) if k == 2 else _gold(k)
    )
    assert out["stopped_at"] == 2
    names = {e[0] for e in world.calls.events}
    assert not names & {"runner", "benchmark", "scoring"}
    assert ctx.collector.current_run.benchmark is None


def test_the_final_gate_fails_a_run_whose_scoring_did_not_score(world, monkeypatch):
    monkeypatch.setattr(
        _loop,
        "_score_financial_via_queries",
        lambda cfg, run_id, *, covered, timeout: {"status": "not_scored", "reason": "no manifest"},
    )
    ctx = _ctx(world, n=3)
    out = run_loop(ctx, 3)
    assert out["stopped_at"] == 3
    assert "AML scoring did not produce a result: no manifest" in out["reason"]


def test_scoring_that_returns_nothing_is_recorded_as_not_scored_and_fails(world, monkeypatch):
    monkeypatch.setattr(_loop, "_score_financial_via_queries", lambda *a, **k: None)
    ctx = _ctx(world, n=3)
    out = run_loop(ctx, 3)
    assert out["stopped_at"] == 3
    assert ctx.collector.current_run.financial_scoring["status"] == "not_scored"


def test_a_benchmark_that_raises_is_recorded_and_fails_the_run(world, monkeypatch):
    def boom(self, **kwargs):
        raise RuntimeError("trino is down")

    monkeypatch.setattr("lakebench.benchmark.BenchmarkRunner.run_power", boom, raising=False)

    class Broken:
        def __init__(self, cfg, tm_run_id=None):
            pass

        run_power = boom

    monkeypatch.setattr("lakebench.benchmark.BenchmarkRunner", Broken)
    ctx = _ctx(world, n=3)
    out = run_loop(ctx, 3)
    assert out["stopped_at"] == 3
    run = ctx.collector.current_run
    assert run.benchmark is None
    assert "RuntimeError: trino is down" in run.benchmark_error
    assert "Benchmark did not complete" in out["reason"]


# ---------------------------------------------------------------------------
# Failure and interrupt
# ---------------------------------------------------------------------------


def test_a_failure_at_iteration_two_stops_the_loop_and_the_record_still_says_why(world):
    ctx = _ctx(world, n=3)
    out = run_loop(
        ctx, 3, gold=lambda k: _gold(k, errors={"W3_layering": "boom"}) if k == 2 else _gold(k)
    )
    assert out["stopped_at"] == 2
    # Iteration 3 never started.
    assert world.calls.deployed == [*range(16), 16]
    run = ctx.collector.current_run
    assert run.loop["status"] == "fail"
    failed = run.loop["failed_iteration"]
    assert failed["iteration"] == 2
    assert "Detection rule W3_layering failed: boom" in failed["reason"]
    assert ctx.exit_code == ExitCode.FAILED
    # The record that is saved carries the block.
    saved = run.to_dict()
    assert saved["loop"] == run.loop
    from lakebench.metrics.storage import MetricsStorage

    assert MetricsStorage()._dict_to_metrics(json.loads(json.dumps(saved))).loop == run.loop


def test_a_failed_iteration_fails_the_verdict_with_its_reason(world):
    ctx = _ctx(world, n=3)
    run_loop(ctx, 3, gold=lambda k: _gold(k, tm="fail") if k == 2 else _gold(k))
    run = ctx.collector.current_run
    assert run.failure_reasons and "iteration 2" in run.failure_reasons[0]
    rec = sr.load_record("1320bd")
    rec["pipeline_benchmark"]["pipeline_mode"] = "loop"
    rec["success"] = False
    rec["failure_reasons"] = list(run.failure_reasons)
    rec["loop"] = run.loop
    v = V.verdict_from_record(rec)
    assert v.status == "FAILED"
    assert any(run.failure_reasons[0] in r for r in v.reasons)


def test_an_interrupt_during_iteration_two_deploys_nothing_after_it(world):
    world.interrupt_at = 16
    ctx = _ctx(world, n=3)
    with pytest.raises(KeyboardInterrupt):
        run_loop(ctx, 3)
    assert world.calls.deployed == [*range(16), 16]
    names = {e[0] for e in world.calls.events}
    assert not names & {"runner", "benchmark", "scoring"}
    # Nothing says the run passed or which iteration failed: the record's
    # interrupt block says why it stopped.
    loop = ctx.collector.current_run.loop
    assert (loop["status"], loop["failed_iteration"]) == ("unknown", None)


def test_a_run_that_never_finished_reads_unknown(world):
    ctx = _ctx(world)
    _loop.loop_end(ctx, interrupted=None)
    assert ctx.collector.current_run.loop == {"status": "unknown", "failed_iteration": None}


# ---------------------------------------------------------------------------
# The corpus series marker
# ---------------------------------------------------------------------------


class _Body:
    def __init__(self, data: bytes) -> None:
        self._data = data

    def read(self) -> bytes:
        return self._data


class _FakeBoto:
    """One object store key: the series marker."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def get_object(self, Bucket, Key):  # noqa: N803
        if Key not in self.objects:
            err = Exception("missing")
            err.response = {"Error": {"Code": "NoSuchKey"}}  # type: ignore[attr-defined]
            raise err
        return {"Body": _Body(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType=None):  # noqa: N803
        self.objects[Key] = Body


def test_the_series_marker_after_three_iterations_is_incomplete_so_a_batch_run_needs_regenerate(
    world, monkeypatch
):
    from lakebench.cli import _run

    boto = _FakeBoto()
    s3 = types.SimpleNamespace(raw_client=boto)
    monkeypatch.setattr("lakebench.deploy.corpus.pod_image_digest", lambda ns: (None, "no pod"))
    monkeypatch.setattr("lakebench.deploy.datagen._s3_client_for", lambda cfg: s3)
    monkeypatch.setattr(_loop, "_record_series_cycle", _run._record_series_cycle)

    cfg = _cfg(3)
    ctx = _ctx(world, cfg)
    for k in (1, 2, 3):
        assert _loop.loop_datagen(ctx, k) is None
    (body,) = boto.objects.values()
    marker = json.loads(body)
    # 16 + 3 - 1 = 18 of 60 slices.
    assert marker["cycles_total"] == 60
    assert marker["cycles_complete"] == list(range(18))
    assert ctx.collector.current_run.cycle_series["marker"] == "written"
    assert ctx.collector.current_run.cycle_series["cycles_total"] == 60
    # A run that reuses this corpus is refused: under any cycle count the
    # marker is not the one the config describes, so it must be regenerated.
    for cycles in (3, 12):
        why = series_problem(_cfg(cycles), SeriesRead(series=marker))
        assert why and "60" in why


@pytest.mark.parametrize(
    ("cfg", "total"),
    [
        pytest.param(_cfg(3), 60, id="loop-3"),
        pytest.param(_cfg(12), 60, id="loop-12"),
        pytest.param(
            make_config(
                recipe="hive-iceberg-spark-trino",
                architecture={"pipeline": {"mode": "batch", "cycles": 4}},
                workload={"schema": "financial"},
            ),
            4,
            id="batch-4",
        ),
    ],
)
def test_the_series_record_counts_sixty_slices_only_for_a_loop_run(cfg, total):
    from lakebench.cli._run import _cycle_series_record

    assert _cycle_series_record(cfg, marker="begun", reused=False)["cycles_total"] == total


# ---------------------------------------------------------------------------
# The run command calls the hooks for a loop config and for no other mode
# ---------------------------------------------------------------------------

HOOKS = ("loop_datagen", "loop_learning", "loop_finish", "loop_end")


def _recorders(monkeypatch, stop_at: int | None = None, *, end_hook: bool = True) -> list[tuple]:
    """Replace the hooks with recorders. Datagen reports one slice window;
    learning fails iteration *stop_at*; the end hook is kept as it is when
    *end_hook* is false."""
    seen: list[tuple] = []

    def datagen(ctx, k):
        seen.append(("loop_datagen", k))
        ctx.datagen = CycleMetrics(
            cycle_index=k - 1,
            timestamp_start="2021-01-01",
            timestamp_end="2021-02-01",
            datagen_elapsed_seconds=1.0,
            datagen_start="2026-11-01T00:00:00+00:00",
            datagen_end="2026-11-01T00:01:00+00:00",
        )
        return None

    def learning(ctx, k):
        seen.append(("loop_learning", k))
        return f"fixture failure at {k}" if k == stop_at else None

    def finish(ctx):
        seen.append(("loop_finish",))

    def end(ctx, *, interrupted=None):
        seen.append(("loop_end", interrupted))

    monkeypatch.setattr(_loop, "loop_datagen", datagen)
    monkeypatch.setattr(_loop, "loop_inbound", lambda ctx, k: {})
    monkeypatch.setattr(_loop, "loop_learning", learning)
    monkeypatch.setattr(_loop, "loop_finish", finish)
    if end_hook:
        monkeypatch.setattr(_loop, "loop_end", end)
    return seen


@pytest.mark.parametrize(
    "scenario",
    ["batch_c360", "batch_aml", "continuous_c360_skip_generate"],
)
def test_the_hooks_are_not_called_for_batch_and_continuous_runs(scenario, tmp_path, monkeypatch):
    from tests.harness import run_harness as H

    seen = _recorders(monkeypatch)
    trace, _ = H.run_scenario_full(H.SCENARIOS[scenario], tmp_path, monkeypatch)
    assert trace["runs_saved"] == 1
    assert seen == []


def _loop_scenario():
    from tests.harness import run_harness as H

    batch = H.SCENARIOS["batch_aml"]
    config = H.base_config(
        architecture={
            "pipeline": {"mode": "loop", "cycles": 3},
            "tables": H._AML_TABLES,
        },
        workload={
            "schema": "financial",
            "datagen": {"scale": 1, "seed": 43},
            "loop": {},
        },
    )
    return H.Scenario(
        name="batch_aml",
        argv=["--allow-stale-bronze", "--timeout", "1200", "--yes"],
        config=config,
        logs="batch_aml",
        trino=batch.trino,
    )


def test_a_loop_run_calls_the_hooks_in_order_and_stops_at_a_reason(tmp_path, monkeypatch):
    from tests.harness import run_harness as H

    seen = _recorders(monkeypatch, stop_at=2, end_hook=False)
    result, _ = H.invoke_scenario(_loop_scenario(), tmp_path, monkeypatch)
    assert result.exit_code == ExitCode.FAILED, result.output
    assert seen == [
        ("loop_datagen", 1),
        ("loop_learning", 1),
        ("loop_datagen", 2),
        ("loop_learning", 2),
    ]
    # The record is still written, and names the iteration and its reason.
    rec = H.saved_record(tmp_path)
    assert rec and rec["success"] is False
    assert rec["loop"] == {
        "status": "fail",
        "failed_iteration": {"iteration": 2, "reason": "fixture failure at 2"},
    }
    assert any("iteration 2 failed: fixture failure at 2" in r for r in rec["verdict"]["reasons"])
    assert len(rec["cycles"]) == 2


def test_a_loop_run_calls_the_finish_hook_after_the_last_iteration_only(tmp_path, monkeypatch):
    from tests.harness import run_harness as H

    seen = _recorders(monkeypatch)
    result, _ = H.invoke_scenario(_loop_scenario(), tmp_path, monkeypatch)
    names = [e[0] for e in seen]
    assert names == [
        "loop_datagen",
        "loop_learning",
        "loop_datagen",
        "loop_learning",
        "loop_datagen",
        "loop_learning",
        "loop_finish",
        "loop_end",
    ], result.output
    assert seen[-1] == ("loop_end", None)
    # The batch post-cycle block did not run: no maintenance, no benchmark.
    rec = H.saved_record(tmp_path)
    assert "benchmark" not in rec or rec["benchmark"] is None
    assert len(rec["cycles"]) == 3


def _inbound_recorder(monkeypatch, results):
    """Replace ``loop_inbound`` with a recorder answering from *results*
    (iteration to its return value, ``{}`` for any other)."""
    asked: list[int] = []

    def inbound(ctx, k):
        asked.append(k)
        return results.get(k, {})

    monkeypatch.setattr(_loop, "loop_inbound", inbound)
    return asked


def _gold_envs(rec):
    return [set(env) for job_type, env, _ in rec.submits if job_type == "gold-finalize"]


def test_gold_finalize_gets_the_scores_env_only_when_the_scorer_scored(tmp_path, monkeypatch):
    from tests.harness import run_harness as H

    _recorders(monkeypatch)
    scored = {
        "LB_LOOP_ML_ALERTS": "loops.ml_scores",
        "LB_LOOP_ITERATION": "3",
        "LB_LOOP_RUN_ID": "run",
        "LB_LOOP_CONFIG_JSON": "{}",
    }
    # Iterations 1 and 2 have no model, so nothing; iteration 3 scored.
    asked = _inbound_recorder(monkeypatch, {3: scored})
    result, rec = H.invoke_scenario(_loop_scenario(), tmp_path, monkeypatch)
    assert result.exit_code == 0, result.output
    assert asked == [1, 2, 3]
    envs = _gold_envs(rec)
    assert len(envs) == 3
    assert [("LB_LOOP_ML_ALERTS" in env) for env in envs] == [False, False, True]
    assert set(scored) <= envs[2]
    # Other stages never get it, and the hook is asked once per iteration.
    others = [env for job_type, env, _ in rec.submits if job_type != "gold-finalize"]
    assert others and not any("LB_LOOP_ML_ALERTS" in env for env in others)


def test_a_scorer_that_skipped_adds_nothing_to_gold_finalize(tmp_path, monkeypatch):
    from tests.harness import run_harness as H

    _recorders(monkeypatch)
    _inbound_recorder(monkeypatch, {})
    result, rec = H.invoke_scenario(_loop_scenario(), tmp_path, monkeypatch)
    assert result.exit_code == 0, result.output
    assert not any("LB_LOOP_ML_ALERTS" in env for env in _gold_envs(rec))


def test_a_scorer_that_fails_fails_the_iteration_before_gold_finalize_runs(tmp_path, monkeypatch):
    from tests.harness import run_harness as H

    seen = _recorders(monkeypatch, end_hook=False)
    _inbound_recorder(monkeypatch, {2: "loop-ml-detect failed: boom"})
    result, rec = H.invoke_scenario(_loop_scenario(), tmp_path, monkeypatch)
    assert result.exit_code == ExitCode.FAILED, result.output
    assert len(_gold_envs(rec)) == 1  # iteration 2's gold-finalize never ran
    assert [e for e in seen if e[0] == "loop_learning"] == [("loop_learning", 1)]
    saved = H.saved_record(tmp_path)
    assert saved["loop"]["status"] == "fail"
    assert saved["loop"]["failed_iteration"] == {
        "iteration": 2,
        "reason": "loop-ml-detect failed: boom",
    }
    # The iteration's own record exists, with no stage after the scorer.
    assert saved["cycles"][1]["loop"]["status"] == "fail"
    assert saved["cycles"][1]["loop"]["reason"] == "loop-ml-detect failed: boom"
    assert "gold-finalize" not in saved["cycles"][1]["loop"]["stages"]


def test_a_stage_that_fails_inside_an_iteration_fails_the_loop_with_the_stage(world):
    """The stage loop exits on a failed stage without calling a hook; the
    loop block still names the iteration and the stage."""
    ctx = _ctx(world, n=3)
    run = ctx.collector.current_run
    assert _loop.loop_datagen(ctx, 1) is None
    assert _loop.loop_datagen(ctx, 2) is None
    run.jobs.append(
        JobMetrics(
            job_name="lakebench-silver-build",
            job_type="silver-build",
            start_time=T0,
            end_time=T0,
            success=False,
            error_message="driver exited with code 1",
        )
    )
    _loop.loop_end(ctx, interrupted=None)
    assert run.loop["status"] == "fail"
    failed = run.loop["failed_iteration"]
    assert failed["iteration"] == 2
    assert "silver-build" in failed["reason"]
    assert "driver exited with code 1" in failed["reason"]


@pytest.mark.parametrize(
    ("alerts", "fails", "warns"),
    [
        pytest.param({"W1_structuring": 4, "W2_rapid_movement": 1}, False, False, id="counts"),
        pytest.param({"W1_structuring": 0}, True, False, id="counts-sum-to-zero"),
        pytest.param({}, False, True, id="counts-missing"),
    ],
)
def test_the_alert_count_gate_fails_a_real_zero_and_only_warns_when_counts_are_missing(
    world, monkeypatch, alerts, fails, warns
):
    warnings: list[str] = []
    monkeypatch.setattr(_loop, "print_warning", warnings.append)
    ctx = _ctx(world)
    ctx.collector.current_run.jobs.append(_gold(1, alerts=alerts))
    reason = _loop.loop_learning(ctx, 1)
    if fails:
        assert reason is not None and "zero alerts" in reason
    else:
        assert reason is None
    assert any("Could not confirm that detection produced alerts" in w for w in warnings) is warns


# ---------------------------------------------------------------------------
# The tag stage and the loop apps' submit
# ---------------------------------------------------------------------------


def _apps(world, name: str | None = None) -> list[tuple]:
    apps = world.calls.named("app")
    return [a for a in apps if name is None or a[1] == name]


def test_the_tag_runs_after_the_gates_with_the_loop_env(world):
    ctx = _ctx(world)
    ctx.collector.current_run.jobs.append(_gold(1))
    ctx.collector.current_run.cycles.append(CycleMetrics(cycle_index=0))
    assert _loop.loop_learning(ctx, 1) is None
    [(_, name, env)] = _apps(world)
    assert name == "loop-tag"
    gold = ctx.cfg.platform.storage.s3.buckets.gold
    prefix = f"lbl_run_20261101_000000_abc123_{_digest(RUN_ID)}_c"
    assert env == {
        "LB_RUN_ID": f"{RUN_ID}-c1",
        "LB_LOOP_RUN_ID": RUN_ID,
        "LB_LOOP_ITERATION": "1",
        "LB_LOOP_CONFIG_JSON": (
            '{"ml_alerts":{"share_of_rule_alerts":0.03},"model":{"train_max_rows":20000000},"seed":7}'
        ),
        "LB_LOOP_RUN_DIR": f"s3a://{gold}/_ml_loop/runs/{RUN_ID}/",
        "LB_LOOP_TAG_PREFIX": prefix,
        "LB_LOOP_PERIODS_JSON": "[]",
    }
    assert ctx.tagged is True


def _digest(run: str) -> str:
    import hashlib

    return hashlib.sha256(run.encode()).hexdigest()[:8]


def test_a_failed_gate_runs_no_tag(world):
    ctx = _ctx(world)
    ctx.collector.current_run.jobs.append(_gold(1, tm="fail"))
    reason = _loop.loop_learning(ctx, 1)
    assert reason is not None and "cases_consistent" in reason
    assert _apps(world) == []
    assert ctx.tagged is False


def test_tag_events_become_the_iterations_periods_months_and_record(world):
    ctx = _ctx(world)
    run = ctx.collector.current_run
    for k in (1, 2):
        assert _loop.loop_datagen(ctx, k) is None
        run.jobs.append(_gold(k))
        run.cycles.append(
            CycleMetrics(cycle_index=k - 1, datagen_elapsed_seconds=12.0, jobs=[run.jobs[-1]])
        )
        assert _loop.loop_learning(ctx, k) is None
    # periods.json holds one entry per iteration, written after each tag.
    assert [p["k"] for p in ctx.periods] == [1, 2]
    assert [len(w[1]) for w in world.calls.named("periods")] == [1, 2]
    # Iteration 2's tag sees iteration 1's period only.
    env2 = _apps(world, "loop-tag")[1][2]
    assert [p["k"] for p in json.loads(env2["LB_LOOP_PERIODS_JSON"])] == [1]
    first, second = (c.loop for c in run.cycles)
    assert first["months"]["complete"][-1] == "2022-03"
    assert second["months"]["new"] == ["2022-04"]
    assert (first["history_rows"], second["history_rows"]) == (16_000, 17_000)
    assert (first["status"], first["reason"]) == ("pass", None)
    assert list(second["stages"]) == ["datagen", "gold-finalize", "gates", "tag", "train"]
    assert second["stages"]["tag"]["status"] == "pass"
    assert second["window"]["start"] == ctx.datagen.datagen_start
    assert second["window"]["end"]
    # The record that is saved carries it, under the cycle.
    assert run.to_dict()["cycles"][1]["loop"] == second


@pytest.mark.parametrize(
    ("setting", "reason"),
    [
        pytest.param({"submit_fail": "loop-tag"}, "submit failed: loop-tag", id="submit-fails"),
        pytest.param(
            {"app_fail": "loop-tag"},
            "loop-tag failed: driver exited with code 1",
            id="app-fails",
        ),
    ],
)
def test_a_tag_that_fails_fails_the_iteration_with_its_reason(world, setting, reason):
    for key, value in setting.items():
        setattr(world, key, value)
    ctx = _ctx(world)
    ctx.collector.current_run.jobs.append(_gold(1))
    ctx.collector.current_run.cycles.append(CycleMetrics(cycle_index=0))
    assert _loop.loop_learning(ctx, 1) == reason


# ---------------------------------------------------------------------------
# Train: after the tag, from the second iteration
# ---------------------------------------------------------------------------


def test_train_runs_after_the_tag_from_the_second_iteration_and_not_the_first(world):
    ctx = _ctx(world, n=3)
    assert run_loop(ctx, 3)["stopped_at"] is None
    apps = [(a[1], a[2]["LB_LOOP_ITERATION"]) for a in _apps(world) if a[1] != "loop-cleanup"]
    assert apps == [
        ("loop-tag", "1"),
        ("loop-tag", "2"),
        ("loop-train", "2"),
        ("loop-tag", "3"),
        ("loop-train", "3"),
    ]
    # Train sees the periods of the iteration it trains in: its tag has run.
    first_train = _apps(world, "loop-train")[0][2]
    assert [p["k"] for p in json.loads(first_train["LB_LOOP_PERIODS_JSON"])] == [1, 2]
    assert first_train["LB_RUN_ID"] == f"{RUN_ID}-c2"
    assert "LB_LOOP_CONFIG_JSON" in first_train


def test_train_comes_before_the_investigator_sessions_and_the_period_close(world):
    ctx = _ctx(world, n=3)
    assert run_loop(ctx, 3)["stopped_at"] is None
    seen = [
        e[1] if e[0] == "app" else e[0]
        for e in world.calls.events
        if (e[0] == "app" and e[1] != "loop-cleanup")
        or e[0] in ("investigate", "maintenance", "storage")
    ]
    close = ("investigate", "maintenance", "storage")
    assert seen == [
        *("loop-tag", *close),
        *("loop-tag", "loop-train", *close),
        *("loop-tag", "loop-train", *close),
    ]


@pytest.mark.parametrize(
    ("setting", "reason"),
    [
        pytest.param({"submit_fail": "loop-train"}, "submit failed: loop-train", id="submit-fails"),
        pytest.param(
            {"app_fail": "loop-train"},
            "loop-train failed: driver exited with code 1",
            id="app-fails",
        ),
    ],
)
def test_a_train_that_fails_fails_the_iteration_with_its_reason(world, setting, reason):
    for key, value in setting.items():
        setattr(world, key, value)
    ctx = _ctx(world, n=3)
    out = run_loop(ctx, 3)
    assert (out["stopped_at"], out["reason"]) == (2, reason)
    # The iteration stops where train did: no sessions and no period close
    # for it, and no third iteration.
    assert len(world.calls.named("investigate")) == 1
    assert len(world.calls.named("maintenance")) == 1
    assert world.calls.deployed == [*range(16), 16]
    run = ctx.collector.current_run
    second = run.cycles[1].loop
    assert second["status"] == ("fail" if "app_fail" in setting else "pass")
    if "app_fail" in setting:
        assert second["reason"] == "driver exited with code 1"
        assert second["stages"]["train"]["status"] == "fail"
    assert run.to_dict()["loop"]["failed_iteration"] == {"iteration": 2, "reason": reason}


def test_the_decision_becomes_the_iterations_model_and_the_table_column(world):
    ctx = _ctx(world, n=3)
    assert run_loop(ctx, 3)["stopped_at"] is None
    cycles = ctx.collector.current_run.cycles
    assert "business" not in cycles[0].loop
    assert "train" not in cycles[0].loop["stages"]
    promoted, kept = (c.loop["business"]["model"] for c in cycles[1:])
    assert (promoted["trained"], promoted["promoted"], promoted["version_in_production"]) == (
        True,
        True,
        "v2",
    )
    assert (kept["promoted"], kept["ap_production"]) == (False, 0.4)
    assert all(c.loop["stages"]["train"]["load_class"] == "business" for c in cycles[1:])
    # The decision events of iteration 3 are not iteration 2's.
    assert [e["k"] for e in ctx.events if e["event"] == "decision"] == [2, 3]
    lines = _loop.loop_table_lines(cycles)
    assert [line.split()[-1] for line in lines] == ["model", "-", "v2", "="]


class _Manager:
    def __init__(self, status) -> None:
        self.status = status
        self.submitted: list[tuple] = []

    def submit_job(self, job_type, cycle_env=None):
        self.submitted.append((job_type, cycle_env))
        return self.status


def test_a_submit_that_fails_fails_the_iteration_with_its_reason_through_the_real_submit(
    world, monkeypatch
):
    monkeypatch.setattr(_loop, "submit_loop_app", REAL_SUBMIT)
    ctx = _ctx(world)
    ctx.job_manager = _Manager(
        types.SimpleNamespace(state=JobState.FAILED, message="quota exceeded", name="x")
    )
    run = ctx.collector.current_run
    run.jobs.append(_gold(1))
    run.cycles.append(CycleMetrics(cycle_index=0))
    assert _loop.loop_learning(ctx, 1) == "submit failed: loop-tag"
    # The attempt is a failed job in the record, with the manager's message.
    [job] = [j for j in run.jobs if j.job_type == "loop-tag"]
    assert (job.success, job.timing_source) == (False, "submit_failed")
    assert job.error_message == "quota exceeded"
    # The interrupt handler was told about the application and then that it
    # was never created; the in-flight marker is cleared.
    assert ("creating", "SparkApplication", "lakebench-loop-tag") in world.calls.events
    assert ("submitted", JobState.FAILED) in world.calls.events
    assert world.inflight[0][0] == "loop-tag" and world.inflight[-1] == (None, None)
    assert ctx.job_manager.submitted == [(JobType.LOOP_TAG, _apps_env(ctx))]


def _apps_env(ctx):
    return _loop.loop_env(ctx, 1)


def test_a_loop_app_is_submitted_waited_for_and_recorded_like_a_stage(world, monkeypatch, tmp_path):
    monkeypatch.setattr(_loop, "submit_loop_app", REAL_SUBMIT)
    monkeypatch.setattr(_loop, "start_stage_capture", lambda *a, **k: None)
    events = "\n".join(f"[loop] {json.dumps(e)}" for e in _tag_events(1, _cfg()))
    seen: dict[str, Any] = {}

    class Monitor:
        def wait_for_completion(self, app, timeout_seconds, poll_interval, **kw):
            seen["wait"] = (app, timeout_seconds)
            kw["progress_callback"](types.SimpleNamespace(state=JobState.RUNNING, executor_count=2))
            return types.SimpleNamespace(
                success=True,
                message="",
                driver_logs=f"[lb] starting\n{events}\n[lb] done",
                final_status=None,
                elapsed_seconds=42.0,
                submission_failures=[],
                submission_retry_seconds=0.0,
                last_running_elapsed=40.0,
            )

    class Watch:
        def on_status(self, running, executors):
            seen["watch"] = (running, executors)

        def finish(self):
            seen["watch_done"] = True

    ctx = _ctx(world)
    ctx.view = RecordingView()
    ctx.job_manager = _Manager(types.SimpleNamespace(state=JobState.RUNNING, message="", name="n"))
    ctx.monitor = Monitor()
    ctx.metrics_storage = types.SimpleNamespace(run_dir=lambda run_id: tmp_path)
    run = ctx.collector.current_run
    ctx.collector.stage_image_watch = lambda ns, app, at: Watch()
    ctx.collector.record_scratch = lambda job_type, status: seen.setdefault("scratch", job_type)
    ctx.collector.parse_driver_logs = lambda logs, name: JobMetrics(
        job_name=f"lakebench-{name}", job_type=name
    )
    job = _loop.submit_loop_app(ctx, JobType.LOOP_TAG, {"LB_LOOP_ITERATION": "1"})
    assert isinstance(job, JobMetrics)
    assert seen["wait"] == ("lakebench-loop-tag", ctx.timeout)
    assert seen["watch"] == (True, 2) and seen["watch_done"] and seen["scratch"] == "loop-tag"
    assert (job.success, job.job_type, job.executor_count) == (True, "loop-tag", 2)
    # The profile's resources are filled in as a stage's are.
    assert job.executor_cores == 2 and job.cpu_seconds_requested > 0
    assert job.elapsed_seconds > 0 and job.timing_source
    assert run.jobs == [job]
    # The [loop] lines of its driver log are kept for the iteration record.
    assert [e["event"] for e in ctx.events] == ["tag", "tag", "period"]
    # The console view shows the app as a stage, with its executors.
    assert ctx.view.calls == [("stage", "loop-tag"), ("detail", "2 executors")]
    assert ("finished", "SparkApplication", "lakebench-loop-tag") in world.calls.events
    assert world.inflight[0] == ("loop-tag", None)
    assert (JobState.RUNNING in [s for _, s in world.inflight]) and world.inflight[-1] == (
        None,
        None,
    )


def test_a_loop_app_that_ends_failed_is_a_failed_job_with_the_drivers_reason(
    world, monkeypatch, tmp_path
):
    monkeypatch.setattr(_loop, "submit_loop_app", REAL_SUBMIT)
    monkeypatch.setattr(_loop, "start_stage_capture", lambda *a, **k: None)
    log = "[lb] x\nLoopContractError: lakehouse.silver.transactions has no rows to tag\n"

    class Monitor:
        def wait_for_completion(self, app, timeout_seconds, poll_interval, **kw):
            return types.SimpleNamespace(
                success=False,
                message="application failed",
                driver_logs=log,
                final_status=None,
                elapsed_seconds=9.0,
                submission_failures=[],
                submission_retry_seconds=0.0,
                last_running_elapsed=None,
            )

    ctx = _ctx(world)
    ctx.job_manager = _Manager(types.SimpleNamespace(state=JobState.RUNNING, message="", name="n"))
    ctx.monitor = Monitor()
    ctx.metrics_storage = types.SimpleNamespace(run_dir=lambda run_id: tmp_path)
    ctx.collector.stage_image_watch = lambda ns, app, at: types.SimpleNamespace(
        on_status=lambda *a: None, finish=lambda: None
    )
    ctx.collector.record_scratch = lambda *a: None
    ctx.collector.parse_driver_logs = lambda logs, name: JobMetrics(
        job_name=f"lakebench-{name}", job_type=name
    )
    run = ctx.collector.current_run
    run.jobs.append(_gold(1))
    run.cycles.append(CycleMetrics(cycle_index=0))
    reason = _loop.loop_learning(ctx, 1)
    assert reason == (
        "loop-tag failed: LoopContractError: lakehouse.silver.transactions has no rows to tag"
    )
    assert ("finished", "SparkApplication", "lakebench-loop-tag") not in world.calls.events
    assert world.inflight[-1] == (None, None)


# ---------------------------------------------------------------------------
# ML detect: between silver and gold-finalize, from the third iteration
# ---------------------------------------------------------------------------


def _periods_before(ctx, k: int) -> None:
    """The periods the tag stages of iterations 1 to k - 1 left."""
    ctx.periods = [
        {key: e[key] for key in ("k", "min_ts", "max_ts")}
        for i in range(1, k)
        for e in _tag_events(i, ctx.cfg)
        if e["event"] == "period"
    ]


@pytest.mark.parametrize("k", [1, 2])
def test_ml_detect_waits_for_a_model_and_submits_nothing_before_the_third_iteration(world, k):
    ctx = _ctx(world, n=4)
    assert _loop.loop_inbound(ctx, k) == {}
    assert _apps(world) == [] and ctx.inbound_jobs == []


def test_ml_detect_runs_with_the_periods_so_far_and_hands_gold_finalize_its_scores(world):
    ctx = _ctx(world, n=4)
    _periods_before(ctx, 3)
    got = _loop.loop_inbound(ctx, 3)
    [(_, name, env)] = _apps(world)
    assert name == "loop-ml-detect"
    assert env["LB_RUN_ID"] == f"{RUN_ID}-c3"
    assert [p["k"] for p in json.loads(env["LB_LOOP_PERIODS_JSON"])] == [1, 2]
    assert got == {
        "LB_LOOP_ML_ALERTS": "loops.ml_scores",
        "LB_LOOP_CONFIG_JSON": env["LB_LOOP_CONFIG_JSON"],
        "LB_LOOP_ITERATION": "3",
        "LB_LOOP_RUN_ID": RUN_ID,
    }
    assert [j.job_type for j in ctx.inbound_jobs] == ["loop-ml-detect"]


def test_a_scorer_with_no_model_gives_gold_finalize_no_scores_env(world):
    world.ml_skip = "no production model"
    ctx = _ctx(world, n=4)
    _periods_before(ctx, 3)
    assert _loop.loop_inbound(ctx, 3) == {}
    assert len(_apps(world, "loop-ml-detect")) == 1


@pytest.mark.parametrize("reason", ["no new complete month", "no scorable month"])
def test_a_scorer_that_found_nothing_new_still_hands_gold_finalize_the_scores(world, reason):
    """Gold-finalize deletes other runs' alerts, so an iteration that scored no
    new month must still derive the earlier months' model alerts again."""
    world.ml_skip = reason
    ctx = _ctx(world, n=4)
    _periods_before(ctx, 4)
    got = _loop.loop_inbound(ctx, 4)
    assert got["LB_LOOP_ML_ALERTS"] == "loops.ml_scores"
    assert got["LB_LOOP_ITERATION"] == "4" and got["LB_LOOP_RUN_ID"] == RUN_ID
    assert len(_apps(world, "loop-ml-detect")) == 1


@pytest.mark.parametrize(
    ("setting", "reason"),
    [
        pytest.param(
            {"submit_fail": "loop-ml-detect"},
            "submit failed: loop-ml-detect",
            id="submit-fails",
        ),
        pytest.param(
            {"app_fail": "loop-ml-detect"},
            "loop-ml-detect failed: driver exited with code 1",
            id="app-fails",
        ),
    ],
)
def test_a_scorer_that_fails_fails_the_iteration_with_its_reason(world, setting, reason):
    for key, value in setting.items():
        setattr(world, key, value)
    ctx = _ctx(world, n=4)
    _periods_before(ctx, 3)
    assert _loop.loop_inbound(ctx, 3) == reason


def test_a_scorer_that_fails_leaves_the_iterations_record_like_a_train_that_fails(world):
    """The stage loop leaves on a failed scorer before the cycle record and the
    learning hook, so the failure writes them: the same shape a failed train
    leaves, with the failing stage's reason, the stages after it absent, and
    the failed job on the cycle."""
    world.app_fail = "loop-ml-detect"
    ctx = _ctx(world, n=4)
    out = run_loop(ctx, 4, inbound=True)
    reason = "loop-ml-detect failed: driver exited with code 1"
    assert (out["stopped_at"], out["reason"]) == (3, reason)
    run = ctx.collector.current_run
    third = run.cycles[2].loop
    assert [c.cycle_index for c in run.cycles] == [0, 1, 2]
    assert (third["k"], third["status"], third["reason"]) == (3, "fail", reason.split(": ", 1)[1])
    assert list(third["stages"]) == ["datagen", "silver-build", "ml-detect"]
    assert third["stages"]["silver-build"]["status"] == "pass"
    detect = third["stages"]["ml-detect"]
    assert (detect["status"], detect["reason"]) == ("fail", "driver exited with code 1")
    assert [j.job_type for j in run.cycles[2].jobs] == ["silver-build", "loop-ml-detect"]
    assert run.cycles[2].jobs[-1].success is False
    assert run.loop["status"] == "fail"
    assert run.loop["failed_iteration"] == {"iteration": 3, "reason": reason}
    assert "gates" not in third["stages"] and "train" not in third["stages"]
    assert run.loop["cleanup"]["status"] == "pass"
    # Another stage's failure leaves the same keys.
    other = _ctx(world, n=4)
    world.app_fail = "loop-train"
    run_loop(other, 4)
    train_failed = other.collector.current_run.cycles[1].loop
    assert set(third) == set(train_failed)
    assert set(third["stages"]["ml-detect"]) == set(train_failed["stages"]["train"])


@pytest.mark.parametrize(
    ("k", "job_type", "stages", "jobs"),
    [
        pytest.param(
            1,
            "silver-build",
            ["datagen", "silver-build"],
            ["silver-build"],
            id="silver-build-at-1",
        ),
        pytest.param(
            3,
            "gold-finalize",
            ["datagen", "silver-build", "ml-detect", "gold-finalize"],
            ["silver-build", "gold-finalize", "loop-ml-detect"],
            id="gold-finalize-at-3",
        ),
    ],
)
def test_a_spark_stage_that_fails_leaves_the_iterations_record_like_a_train_that_fails(
    world, k, job_type, stages, jobs
):
    """A failed stage of the stage loop leaves before the cycle record and the
    learning hook as the scorer does, so it leaves the same shape."""
    ctx = _ctx(world, n=4)
    out = run_loop(ctx, 4, inbound=True, stage_fail=(k, job_type))
    reason = f"{job_type} failed: driver exited with code 1"
    assert (out["stopped_at"], out["reason"]) == (k, reason)
    run = ctx.collector.current_run
    assert [c.cycle_index for c in run.cycles][-1] == k - 1
    record = run.cycles[k - 1].loop
    assert (record["k"], record["status"], record["reason"]) == (
        k,
        "fail",
        "driver exited with code 1",
    )
    assert list(record["stages"]) == stages
    failed = record["stages"][job_type]
    assert (failed["status"], failed["reason"]) == ("fail", "driver exited with code 1")
    assert [j.job_type for j in run.cycles[k - 1].jobs] == jobs
    assert "gates" not in record["stages"] and "train" not in record["stages"]
    assert run.loop["status"] == "fail"
    assert run.loop["failed_iteration"] == {"iteration": k, "reason": reason}
    assert ("cleanup" in run.loop) == (k > 1)  # nothing was tagged before iteration 2
    # The shape a stage that fails in the learning hook leaves.
    world.app_fail = "loop-train"
    other = _ctx(world, n=4)
    run_loop(other, 4)
    train_failed = other.collector.current_run.cycles[1].loop
    # The learning stages' business block (alerts, model) is what a failed
    # stage of the stage loop has not produced yet.
    assert "business" not in record
    assert set(record) == set(train_failed) - {"business"}
    assert set(failed) == set(train_failed["stages"]["train"])


def test_the_scorer_lands_on_the_iterations_record_between_silver_and_gold(world):
    ctx = _ctx(world, n=4)
    run = ctx.collector.current_run
    for k in (1, 2):
        run.jobs.append(_gold(k))
        run.cycles.append(CycleMetrics(cycle_index=k - 1, jobs=[run.jobs[-1]]))
        assert _loop.loop_learning(ctx, k) is None
    assert _loop.loop_inbound(ctx, 3) != {}
    # The stage loop records the gold job, then the cycle; the hook adds the scorer.
    run.jobs.append(_gold(3, alerts={"W1_structuring": 90, "ML1_model": 3}))
    run.cycles.append(CycleMetrics(cycle_index=2, jobs=[run.jobs[-1]]))
    assert _loop.loop_learning(ctx, 3) is None
    rec = run.cycles[2].loop
    assert list(rec["stages"])[:3] == ["datagen", "ml-detect", "gold-finalize"]
    assert rec["stages"]["ml-detect"]["status"] == "pass"
    assert rec["business"]["alerts"] == {"W1_structuring": 90, "ML1_model": 3}
    assert ctx.inbound_jobs == []
    # Iteration 2 had no scorer, so it has no such stage.
    assert "ml-detect" not in run.cycles[1].loop["stages"]


def test_a_skipped_scorer_is_a_skipped_stage_and_the_iteration_passes(world):
    world.ml_skip = "no production model"
    ctx = _ctx(world, n=4)
    run = ctx.collector.current_run
    for k in (1, 2):
        run.jobs.append(_gold(k))
        run.cycles.append(CycleMetrics(cycle_index=k - 1, jobs=[run.jobs[-1]]))
        assert _loop.loop_learning(ctx, k) is None
    assert _loop.loop_inbound(ctx, 3) == {}
    run.jobs.append(_gold(3))
    run.cycles.append(CycleMetrics(cycle_index=2, jobs=[run.jobs[-1]]))
    assert _loop.loop_learning(ctx, 3) is None
    stage = run.cycles[2].loop["stages"]["ml-detect"]
    assert (stage["status"], stage["reason"]) == ("skipped", "no production model")
    assert run.cycles[2].loop["status"] == "pass"


# ---------------------------------------------------------------------------
# Cleanup
# ---------------------------------------------------------------------------


def test_cleanup_runs_after_the_finish_hook_on_a_normal_end(world):
    ctx = _ctx(world, n=3)
    out = run_loop(ctx, 3)
    assert out["stopped_at"] is None
    names = [(e[0], e[1] if e[0] == "app" else None) for e in world.calls.events]
    assert [n for n in names if n[0] == "app"] == [
        ("app", "loop-tag"),
        ("app", "loop-tag"),
        ("app", "loop-train"),
        ("app", "loop-tag"),
        ("app", "loop-train"),
        ("app", "loop-cleanup"),
    ]
    flat = [e[0] if e[0] != "app" else e[1] for e in world.calls.events]
    assert flat.index("loop-cleanup") > flat.index("scoring") > flat.index("benchmark")
    run = ctx.collector.current_run
    assert run.loop["status"] == "pass"
    cleanup = run.loop["cleanup"]
    assert cleanup["status"] == "pass"
    assert cleanup["tag_prefix"] == f"lbl_run_20261101_000000_abc123_{_digest(RUN_ID)}_c"
    env = _apps(world, "loop-cleanup")[0][2]
    assert (env["LB_LOOP_RUN_ID"], env["LB_LOOP_ITERATION"]) == (RUN_ID, "3")
    assert run.failure_reasons == []


def test_cleanup_runs_after_a_failed_iteration_and_keeps_its_reason(world):
    ctx = _ctx(world, n=3)
    out = run_loop(
        ctx, 3, gold=lambda k: _gold(k, errors={"W3_layering": "boom"}) if k == 2 else _gold(k)
    )
    assert out["stopped_at"] == 2
    # Iteration 1 tagged; iteration 2 failed its gates, so it did not.
    assert [a[1] for a in _apps(world)] == ["loop-tag", "loop-cleanup"]
    run = ctx.collector.current_run
    assert run.loop["status"] == "fail"
    assert run.loop["failed_iteration"]["iteration"] == 2
    assert run.loop["cleanup"]["status"] == "pass"


def test_a_failure_before_any_tag_leaves_nothing_to_clean(world):
    ctx = _ctx(world, n=3)
    out = run_loop(ctx, 3, gold=lambda k: _gold(k, errors={"W3_layering": "boom"}))
    assert out["stopped_at"] == 1
    assert _apps(world) == []
    assert ctx.collector.current_run.loop["status"] == "fail"
    assert "cleanup" not in ctx.collector.current_run.loop


@pytest.mark.parametrize(
    "interrupted",
    [
        pytest.param({"signal": "SIGINT", "at_stage": "silver-build"}, id="interrupted"),
        pytest.param(None, id="ended-unknown"),
    ],
)
def test_an_end_that_cannot_clean_up_submits_nothing_and_names_the_tag_prefix(
    world, monkeypatch, interrupted
):
    printed: list[str] = []
    monkeypatch.setattr(_loop, "print_warning", printed.append)
    ctx = _ctx(world, n=3)
    run = ctx.collector.current_run
    assert _loop.loop_datagen(ctx, 1) is None
    run.jobs.append(_gold(1))
    run.cycles.append(CycleMetrics(cycle_index=0))
    assert _loop.loop_learning(ctx, 1) is None
    assert _loop.loop_datagen(ctx, 2) is None  # then the run stops, mid-iteration 2
    apps_before = len(_apps(world))
    _loop.loop_end(ctx, interrupted=interrupted)
    assert len(_apps(world)) == apps_before
    assert "loop-cleanup" not in [a[1] for a in _apps(world)]
    text = "\n".join(printed)
    assert f"lbl_run_20261101_000000_abc123_{_digest(RUN_ID)}_c" in text
    assert "next loop run" in text and "drops" in text
    assert run.loop["status"] == "unknown" and "cleanup" not in run.loop


@pytest.mark.parametrize(
    "setting",
    [
        pytest.param({"app_fail": "loop-cleanup"}, id="app-fails"),
        pytest.param({"submit_fail": "loop-cleanup"}, id="submit-fails"),
    ],
)
def test_a_cleanup_that_fails_fails_the_run_and_names_the_tag_prefix(world, monkeypatch, setting):
    errors: list[str] = []
    monkeypatch.setattr(_loop, "print_error", errors.append)
    for key, value in setting.items():
        setattr(world, key, value)
    ctx = _ctx(world, n=3)
    out = run_loop(ctx, 3)
    # Every iteration passed; the run still fails, with the cleanup's reason.
    assert out["stopped_at"] is None
    run = ctx.collector.current_run
    assert run.loop["cleanup"]["status"] == "fail"
    assert run.loop["status"] == "pass"
    assert "loop cleanup failed: tags may remain" in run.failure_reasons
    prefix = f"lbl_run_20261101_000000_abc123_{_digest(RUN_ID)}_c"
    assert any("loop cleanup failed: tags may remain" in e and prefix in e for e in errors)
    # The verdict reads the run's recorded reasons.
    rec = sr.load_record("1320bd")
    rec["pipeline_benchmark"]["pipeline_mode"] = "loop"
    rec["success"] = False
    rec["failure_reasons"] = list(run.failure_reasons)
    assert V.verdict_from_record(rec).status == "FAILED"


# ---------------------------------------------------------------------------
# Period close: the learning hook's last stage, maintenance, reproduce, storage
# ---------------------------------------------------------------------------


def _names(world) -> list[str]:
    return [e[0] for e in world.calls.events]


def test_each_iteration_is_tagged_before_its_maintenance_runs(world):
    ctx = _ctx(world, n=3)
    assert run_loop(ctx, 3)["stopped_at"] is None
    order = [
        e[1] if e[0] == "app" else e[0]
        for e in world.calls.events
        if e[0] in ("app", "maintenance") and (e[0] == "maintenance" or e[1] == "loop-tag")
    ]
    # Maintenance expires everything untagged at zero seconds, so the tag of
    # an iteration is always taken first.
    assert order == ["loop-tag", "maintenance"] * 3


def test_period_close_follows_the_investigator_sessions_in_a_fixed_order(world):
    ctx = _ctx(world, n=3)
    assert run_loop(ctx, 3)["stopped_at"] is None
    steps = ("investigate", "maintenance", "reproduce", "storage", "platform")
    seen = [
        "tag" if e[0] == "app" else e[0]
        for e in world.calls.events
        if (e[0] == "app" and e[1] == "loop-tag") or e[0] in steps
    ]
    # Reproduce reads iteration 1 back from the third iteration on.
    assert seen == [
        *("tag", "investigate", "maintenance", "storage", "platform"),
        *("tag", "investigate", "maintenance", "storage", "platform"),
        *("tag", "investigate", "maintenance", "reproduce", "storage", "platform"),
    ]
    assert world.calls.named("investigate") == [("investigate", RUN_ID)] * 3


def test_reproduce_runs_from_the_third_iteration_at_the_tag_two_back(world):
    import re

    ctx = _ctx(world, n=4)
    assert run_loop(ctx, 4)["stopped_at"] is None
    reads = [re.findall(r"FOR VERSION AS OF '(\w+)'", e[1]) for e in world.calls.named("reproduce")]
    assert [{t.rsplit("_c", 1)[1] for t in r} for r in reads] == [{"1"}, {"2"}]
    cycles = ctx.collector.current_run.cycles
    assert [c.loop["system"]["reproduce"] for c in cycles[:2]] == [
        {"skipped": "no iteration old enough"}
    ] * 2
    assert [c.loop["system"]["reproduce"]["status"] for c in cycles[2:]] == ["pass", "pass"]


def test_the_iteration_record_holds_the_system_block_and_ends_at_the_storage_measurement(world):
    ctx = _ctx(world, n=3)
    assert run_loop(ctx, 3)["stopped_at"] is None
    run = ctx.collector.current_run
    first = run.cycles[0].loop
    system = first["system"]
    assert system["maintenance"] == {
        "maintenance_s": 3.0,
        "outcomes": [{"kind": "expire", "succeeded": 4}],
    }
    assert system["storage"]["tags_live"] == 1 and system["storage"]["loop_storage_bytes"] == 664.0
    assert system["investigators"]["status"] == "unknown"
    assert system["platform"] == {"absent": "observability off"}
    assert system["table_health"]["status"] == "unknown"
    # The window ends after the storage measurement, and the platform probe
    # reads exactly that window.
    [(_, start, end), *_] = world.calls.named("platform")
    assert (first["window"]["start"], first["window"]["end"]) == (
        start.isoformat(),
        end.isoformat(),
    )
    assert end > start
    # The run keeps the last iteration's outcomes, as a batch run keeps its own.
    assert run.maintenance_outcomes == [{"kind": "expire", "succeeded": 4}]
    # The last iteration is tagged one more than the first.
    assert run.cycles[2].loop["system"]["storage"]["tags_live"] == 3


def test_the_iterations_own_table_health_is_read_into_the_record(world):
    ctx = _ctx(world, n=3)
    run = ctx.collector.current_run
    health = {"silver_data_file_count": 16, "silver_snapshot_count": 3}
    for k in (1, 2):
        assert _loop.loop_datagen(ctx, k) is None
        run.jobs.append(_gold(k))
        run.cycles.append(CycleMetrics(cycle_index=k - 1, table_health=dict(health)))
        assert _loop.loop_learning(ctx, k) is None
    assert run.cycles[0].loop["system"]["table_health"] == health


def test_a_reproduce_with_no_rows_is_fail_beside_a_run_that_still_passes(world):
    world.reproduce_rows = 0
    ctx = _ctx(world, n=3)
    out = run_loop(ctx, 3)
    assert out["stopped_at"] is None and out["reason"] is None
    run = ctx.collector.current_run
    third = run.cycles[2].loop
    assert third["system"]["reproduce"]["status"] == "fail"
    assert third["system"]["reproduce"]["rows"] == 0
    assert (third["status"], third["reason"]) == ("pass", None)
    assert run.loop["status"] == "pass"


def test_a_source_that_fails_in_period_close_is_unknown_and_the_iteration_passes(world):
    world.raises = "maintenance"
    ctx = _ctx(world, n=3)
    assert run_loop(ctx, 3)["stopped_at"] is None
    first = ctx.collector.current_run.cycles[0].loop
    assert first["system"]["maintenance"] == {
        "status": "unknown",
        "reason": "maintenance failed: RuntimeError: trino is gone",
    }
    assert first["status"] == "pass"
    # The rest of the close still ran.
    assert "storage" in _names(world) and "platform" in _names(world)


def test_a_failed_iteration_runs_no_period_close(world):
    ctx = _ctx(world)
    ctx.collector.current_run.jobs.append(_gold(1, tm="fail"))
    ctx.collector.current_run.cycles.append(CycleMetrics(cycle_index=0))
    assert _loop.loop_learning(ctx, 1) is not None
    assert not set(_names(world)) & {"investigate", "maintenance", "reproduce", "storage"}
    # Its record is still written, with what was not measured unknown.
    record = ctx.collector.current_run.cycles[0].loop
    assert record["status"] == "fail"
    assert record["system"]["maintenance"]["status"] == "unknown"


def test_the_loop_block_carries_the_summary_of_the_headline_series(world):
    ctx = _ctx(world, n=3)
    assert run_loop(ctx, 3)["stopped_at"] is None
    summary = ctx.collector.current_run.loop["summary"]
    assert set(summary) == {
        "business_seconds_per_mrow",
        "business_seconds",
        "investigator_p50_s",
        "maintenance_s_per_gb",
        "metadata_bytes_per_gb",
    }
    assert len(summary["maintenance_s_per_gb"]["per_iteration"]) == 3
    assert summary["maintenance_s_per_gb"]["last"] == pytest.approx(3.0 / 2.0)
    assert summary["investigator_p50_s"]["last"] is None
    # What the record saves, jq '.loop.summary' reads.
    assert json.loads(json.dumps(ctx.collector.current_run.to_dict()))["loop"]["summary"] == summary


def test_a_loop_gold_finalize_starts_after_ml_detect_has_ended(tmp_path, monkeypatch):
    from itertools import count

    from lakebench.cli import _run
    from tests.harness import run_harness as H

    _recorders(monkeypatch)
    ticks = count()
    base = datetime(2026, 11, 1, tzinfo=timezone.utc)

    def tick() -> datetime:
        return base + timedelta(seconds=next(ticks))

    monkeypatch.setattr(_run, "utc_now", tick)
    inbound_ended: dict[int, datetime] = {}

    def inbound(ctx, k):
        # ml-detect takes time; the stamp is the moment it returns.
        tick()
        inbound_ended[k] = tick()
        return {}

    monkeypatch.setattr(_loop, "loop_inbound", inbound)
    result, _rec = H.invoke_scenario(_loop_scenario(), tmp_path, monkeypatch)
    assert result.exit_code == 0, result.output
    golds = [
        job
        for cycle in H.saved_record(tmp_path)["cycles"]
        for job in cycle["jobs"]
        if job["job_type"] == "gold-finalize"
    ]
    assert len(golds) == 3
    for k, job in enumerate(golds, start=1):
        assert datetime.fromisoformat(job["start_time"]) > inbound_ended[k]


@pytest.mark.parametrize("stage", ["silver-build", "gold-finalize"])
def test_a_loop_spark_stage_that_fails_leaves_the_iterations_record_through_the_run(
    stage, tmp_path, monkeypatch
):
    """The run command's own stage loop: a Spark stage that ends failed leaves
    the iteration's record, naming the stage, before the learning hook."""
    from dataclasses import replace

    from tests.harness import run_harness as H

    seen = _recorders(monkeypatch, end_hook=False)
    scenario = replace(_loop_scenario(), failing=(stage,))
    result, _rec = H.invoke_scenario(scenario, tmp_path, monkeypatch)
    assert result.exit_code == ExitCode.FAILED, result.output
    assert [e for e in seen if e[0] == "loop_learning"] == []
    saved = H.saved_record(tmp_path)
    assert len(saved["cycles"]) == 1
    record = saved["cycles"][0]["loop"]
    assert (record["k"], record["status"]) == (1, "fail")
    assert "driver exited with code 1" in record["reason"]
    assert record["stages"][stage]["status"] == "fail"
    assert "gates" not in record["stages"]
    assert saved["loop"]["status"] == "fail"
    failed = saved["loop"]["failed_iteration"]
    assert failed["iteration"] == 1
    assert failed["reason"].startswith(f"{stage} failed:")
    assert "driver exited with code 1" in failed["reason"]


def test_a_loop_scorer_that_fails_leaves_the_iterations_record_through_the_run(
    tmp_path, monkeypatch
):
    """The run command's own call for a scorer that fails at iteration 3."""
    from tests.harness import run_harness as H

    _recorders(monkeypatch, end_hook=False)
    _inbound_recorder(monkeypatch, {3: "loop-ml-detect failed: boom"})
    result, rec = H.invoke_scenario(_loop_scenario(), tmp_path, monkeypatch)
    assert result.exit_code == ExitCode.FAILED, result.output
    assert len(_gold_envs(rec)) == 2  # iteration 3's gold-finalize never ran
    saved = H.saved_record(tmp_path)
    assert len(saved["cycles"]) == 3
    record = saved["cycles"][2]["loop"]
    assert (record["k"], record["status"], record["reason"]) == (
        3,
        "fail",
        "loop-ml-detect failed: boom",
    )
    assert "gold-finalize" not in record["stages"]
    assert [j["job_type"] for j in saved["cycles"][2]["jobs"]] != []
    assert saved["loop"]["failed_iteration"] == {
        "iteration": 3,
        "reason": "loop-ml-detect failed: boom",
    }


def _fail_submit_of(monkeypatch, stage: str, message: str) -> None:
    from lakebench.spark.job import JobState, JobStatus
    from tests.harness import run_harness as H

    real = H.FakeJobManager.submit_job

    def submit(self, job_type, *args, **kwargs):
        if job_type.value == stage:
            return JobStatus(name=f"lakebench-{stage}", state=JobState.FAILED, message=message)
        return real(self, job_type, *args, **kwargs)

    monkeypatch.setattr(H.FakeJobManager, "submit_job", submit)


def _refuse_corpus_in(monkeypatch, stage: str) -> str:
    from dataclasses import replace

    from lakebench.aml.look_guard import REFUSAL_MARKER
    from tests.harness import run_harness as H

    line = f"{REFUSAL_MARKER} corpus of a held-out seed"
    real = H.FakeMonitor.wait_for_completion

    def wait(self, *args, **kwargs):
        result = real(self, *args, **kwargs)
        if result.job_name != f"lakebench-{stage}":
            return result
        return replace(result, success=False, message="driver exited with code 1", driver_logs=line)

    monkeypatch.setattr(H.FakeMonitor, "wait_for_completion", wait)
    return line


def test_a_loop_stage_that_cannot_be_submitted_leaves_the_iterations_record_through_the_run(
    tmp_path, monkeypatch
):
    """The submit step of the run command's stage loop: the iteration's record
    holds the stages before the stage and the submit-failed job."""
    from tests.harness import run_harness as H

    seen = _recorders(monkeypatch, end_hook=False)
    _fail_submit_of(monkeypatch, "silver-build", "quota exceeded")
    result, _rec = H.invoke_scenario(_loop_scenario(), tmp_path, monkeypatch)
    assert result.exit_code == ExitCode.FAILED, result.output
    assert [e for e in seen if e[0] == "loop_learning"] == []
    saved = H.saved_record(tmp_path)
    assert len(saved["cycles"]) == 1
    cycle = saved["cycles"][0]
    jobs = [(j["job_type"], j["success"]) for j in cycle["jobs"]]
    assert jobs.count(("silver-build", False)) == 1
    assert jobs[-1] == ("silver-build", False)
    assert [j["timing_source"] for j in cycle["jobs"]][-1] == "submit_failed"
    record = cycle["loop"]
    assert (record["k"], record["status"]) == (1, "fail")
    assert "quota exceeded" in record["reason"]
    assert saved["loop"]["status"] == "fail"
    failed = saved["loop"]["failed_iteration"]
    assert failed["iteration"] == 1
    assert failed["reason"] == "silver-build could not be submitted: quota exceeded"


def test_a_loop_bronze_verify_that_refuses_a_protected_corpus_leaves_a_record_and_exits_2(
    tmp_path, monkeypatch
):
    from tests.harness import run_harness as H

    _recorders(monkeypatch, end_hook=False)
    line = _refuse_corpus_in(monkeypatch, "bronze-verify")
    result, _rec = H.invoke_scenario(_loop_scenario(), tmp_path, monkeypatch)
    assert result.exit_code == ExitCode.USAGE, result.output
    saved = H.saved_record(tmp_path)
    assert len(saved["cycles"]) == 1
    record = saved["cycles"][0]["loop"]
    assert (record["k"], record["status"]) == (1, "fail")
    assert record["reason"]
    failed = saved["loop"]["failed_iteration"]
    assert failed["iteration"] == 1
    assert "refused a protected AML corpus" in failed["reason"]
    assert line in failed["reason"]


def test_a_batch_bronze_verify_that_refuses_a_protected_corpus_still_exits_2_without_a_loop_block(
    tmp_path, monkeypatch
):
    from tests.harness import run_harness as H

    _recorders(monkeypatch, end_hook=False)
    _refuse_corpus_in(monkeypatch, "bronze-verify")
    result, _rec = H.invoke_scenario(H.SCENARIOS["batch_aml"], tmp_path, monkeypatch)
    assert result.exit_code == ExitCode.USAGE, result.output
    saved = H.saved_record(tmp_path)
    assert "loop" not in saved or not saved["loop"]
    assert all("loop" not in c or not c["loop"] for c in saved.get("cycles", []))


# ---------------------------------------------------------------------------
# The console view
# ---------------------------------------------------------------------------


class RecordingView:
    """A console view that keeps the calls the hooks make: an iteration's
    cycle as its loop record's ``k``."""

    def __init__(self) -> None:
        self.calls: list[tuple] = []

    def __getattr__(self, name: str):
        def call(*args):
            self.calls.append((name, *(a.loop.get("k") if hasattr(a, "loop") else a for a in args)))

        return call

    def steps(self) -> list[tuple]:
        return [c for c in self.calls if c[0] != "detail"]


def _iteration_steps(k: int) -> list[tuple]:
    return [
        ("begin_iteration", k),
        ("stage", "datagen"),
        ("stage", "gates"),
        ("stage", "investigate"),
        ("stage", "close"),
        ("iteration_done", k),
    ]


def test_the_view_hears_each_iteration_in_order_and_stops_at_the_end(world):
    ctx = _ctx(world, n=3)
    ctx.view = RecordingView()
    run_loop(ctx, 3)
    steps = ctx.view.steps()
    assert steps[:18] == [*_iteration_steps(1), *_iteration_steps(2), *_iteration_steps(3)]
    # Stopped before the benchmark and again at the run's end.
    assert steps[18:] and set(steps[18:]) == {("stop",)}
    details = [c[1] for c in ctx.view.calls if c[0] == "detail"]
    assert details[:16] == [f"slice {n} of 16" for n in range(1, 17)]
    assert details[16:20] == ["maintenance", "reproduce", "storage", "platform"]


def test_a_failed_gate_is_marked_before_the_iterations_row_prints(world):
    ctx = _ctx(world, n=3)
    ctx.view = RecordingView()
    run_loop(
        ctx, 3, gold=lambda k: _gold(k, errors={"W3_layering": "boom"}) if k == 2 else _gold(k)
    )
    steps = ctx.view.steps()
    second = steps[steps.index(("begin_iteration", 2)) :]
    assert second[:5] == [
        ("begin_iteration", 2),
        ("stage", "datagen"),
        ("stage", "gates"),
        ("fail",),
        ("iteration_done", 2),
    ]
    assert ("begin_iteration", 3) not in steps
    assert steps[-1] == ("stop",)


def test_a_failed_stage_is_marked_and_its_iteration_still_prints_a_row(world):
    ctx = _ctx(world, n=3)
    ctx.view = RecordingView()
    run_loop(ctx, 3, stage_fail=(2, "silver-build"))
    steps = ctx.view.steps()
    second = steps[steps.index(("begin_iteration", 2)) :]
    assert second[:4] == [
        ("begin_iteration", 2),
        ("stage", "datagen"),
        ("fail",),
        ("iteration_done", 2),
    ]
