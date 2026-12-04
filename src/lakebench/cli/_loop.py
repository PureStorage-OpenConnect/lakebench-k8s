"""The loop pipeline mode's hooks for ``lakebench run``.

A loop run is the multi-cycle batch pipeline over a corpus that grows by one
slice of sixty each iteration: iteration 1 deploys slices 0 to 15 (the
starting history), iteration k after it slice 14 + k. ``cli/_run.py`` keeps
its cycle loop as it is and calls these hooks from guarded branches; each
returns None on success or the reason the iteration failed. The record is
written whatever happens, and carries the loop's own verdict under ``loop``.

The benchmark and the planted-answer scoring run once, after the last
iteration, from :func:`loop_finish`: the batch run's post-cycle block does not
run for a loop.

An iteration that passed its gates and its tag goes on to the investigator
sessions and then the period close (:func:`loop_close`): table maintenance, a
time-travel read of an older iteration, the storage measurement and the
platform probe. Those are measurements: a source that returns nothing is
recorded ``unknown`` and never fails the iteration.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import re
import time
import types
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any

from lakebench._clock import utc_now
from lakebench.cli._aml_post import _not_scored_record
from lakebench.cli._aml_post import score_financial_via_queries as _score_financial_via_queries
from lakebench.cli._cluster_ops import DATAGEN_JOB
from lakebench.cli._driver_log_capture import finish_stage_capture, start_stage_capture
from lakebench.cli._helpers import (
    _journal_safe,
    print_error,
    print_info,
    print_success,
    print_warning,
)
from lakebench.cli._run import (
    _SCORING_INCOMPLETE,
    _STAGE_POLL_S,
    _aml_batch_gate_problems,
    _aml_tm_verdict,
    _apply_parsed_job_metrics,
    _bench_progress,
    _benchmark_gate_problems,
    _cycle_series_after,
    _print_driver_tail,
    _record_series_cycle,
    _report_tm_verdict,
    _retry_note,
    _stage_timing,
    _submission_failure_reporter,
    bench_query_timeout,
    driver_error_line,
)
from lakebench.exit_codes import ExitCode
from lakebench.journal import EventType
from lakebench.metrics import loop_record
from lakebench.metrics.collector import CycleMetrics, JobMetrics
from lakebench.metrics.loop_record import HISTORY_SLICES, LOOP_SLICES, loop_table_lines
from lakebench.spark.job import JobState, JobType

logger = logging.getLogger(__name__)

#: The period close reads back the iteration this many before the current one:
#: two maintenance rounds old, the age a regulator's lookback would be.
REPRODUCE_LAG = 2

#: How many alerts the reproduce read takes, and how long it may run.
REPRODUCE_ALERTS = 20
REPRODUCE_TIMEOUT_S = 300

#: The seed of the loop's hash selections when the config sets none.
DEFAULT_SEED = 7

#: The first iteration that trains a model: the second, once the first has
#: left a complete month to learn from.
FIRST_TRAIN_ITERATION = 2

#: The first iteration that can score with a model: the one after the first
#: trains.
FIRST_DETECT_ITERATION = FIRST_TRAIN_ITERATION + 1

#: The reason the scorer prints when no model has been promoted yet.
NO_PRODUCTION_MODEL = "no production model"

#: The sources the period close adds to an iteration's record.
PERIOD_SOURCES = ("investigators", "maintenance", "reproduce", "storage", "platform")


def slices_for(k: int) -> list[int]:
    """The slices iteration *k* (1-based) deploys."""
    return list(range(HISTORY_SLICES)) if k == 1 else [HISTORY_SLICES - 2 + k]


def silver_env(run_id: str, k: int) -> dict[str, str]:
    """What the loop's silver stage reads of its place in the run: the run id
    without the iteration suffix, the iteration and the slices it reads."""
    return {
        "LB_LOOP_RUN_ID": run_id,
        "LB_LOOP_ITERATION": str(k),
        "LB_LOOP_SLICES": ",".join(str(s) for s in slices_for(k)),
    }


_ITERATION_SUFFIX = re.compile(r"^(?P<run>.+)-c(?P<k>[1-9][0-9]*)$")


def silver_env_for(stage_run_id: str | None) -> dict[str, str]:
    """:func:`silver_env` of the ``<run>-c<k>`` run id every stage of iteration
    *k* carries as ``LB_RUN_ID``. Raises ValueError when the id has no
    iteration suffix."""
    match = _ITERATION_SUFFIX.match(stage_run_id or "")
    if match is None:
        raise ValueError(
            f"the loop's silver stage needs the run id of an iteration (<run>-c<k>), "
            f"got {stage_run_id!r}: no iteration"
        )
    return silver_env(match["run"], int(match["k"]))


@dataclass
class LoopContext:
    """What the hooks of one loop run share; built once by ``_run_once``."""

    cfg: Any
    k8s: Any
    job_manager: Any
    monitor: Any
    collector: Any
    metrics_storage: Any
    journal: Any
    console: Any
    interrupt: Any
    run_id: str
    timeout: int
    #: What the bronze gate allowed: every slice's deployer takes it.
    stale_allowed: bool
    stale_record: dict[str, Any] | None
    #: ``set_inflight(job_type, state)`` tells the run's interrupt handler
    #: which application is running, or none when ``job_type`` is None.
    set_inflight: Callable[[str | None, Any], None]
    #: The datagen half of the iteration's cycle record, set by
    #: :func:`loop_datagen`.
    datagen: CycleMetrics | None = None
    #: ``{"iteration", "reason"}`` once an iteration has failed.
    failed_iteration: dict[str, Any] | None = None
    #: The exit code a failed hook ends the run with.
    exit_code: int = ExitCode.FAILED
    #: Set when the TM layer ran, so the benchmark's investigator queries read
    #: its tables, as in a batch run.
    tm_ran: bool = False
    #: Set by :func:`loop_finish` when the last iteration, the benchmark and
    #: the scoring all passed.
    finished: bool = False
    benchmark_qph: float | None = None
    #: The iteration whose datagen began last: the one a failed stage belongs to.
    iteration: int = 0
    #: ``{k, min_ts, max_ts}`` per iteration whose tag stage ran, from the tag
    #: app's ``period`` events; the content of the run's ``periods.json``.
    periods: list[dict[str, Any]] = field(default_factory=list)
    #: Every ``[loop]`` event the loop apps printed, in order.
    events: list[dict[str, Any]] = field(default_factory=list)
    #: Set when the tag stage is reached: from then on the tables may carry
    #: this run's tags, so the run's end has tags to drop.
    tagged: bool = False
    #: What the current iteration measured so far, by the name its record
    #: gives it (``gates``, ``window_end``, the :data:`PERIOD_SOURCES`).
    sources: dict[str, Any] = field(default_factory=dict)
    #: The jobs :func:`loop_inbound` ran before the iteration's cycle record
    #: existed; :func:`loop_learning` moves them onto it.
    inbound_jobs: list[JobMetrics] = field(default_factory=list)
    #: The run's console view (``cli/_loop_view.py``), or None for none.
    view: Any = None


def loop_datagen(ctx: LoopContext, k: int) -> str | None:
    """Deploy iteration *k*'s slices, one datagen Job each, and record each in
    the corpus series marker. Sets ``ctx.datagen`` to the iteration's cycle
    record: one slice's own window, or for iteration 1 the sixteen slices'
    (first start, last end, the waits summed, the earliest and latest event
    time). Returns the reason a slice failed, else None."""
    from lakebench.cli._exit import refused_result_code
    from lakebench.deploy import DatagenDeployer, DeploymentEngine, DeploymentStatus

    ctx.datagen = None
    ctx.iteration = k
    slices = slices_for(k)
    if ctx.view:
        ctx.view.begin_iteration(k)
        ctx.view.stage("datagen")
    starts: list[str] = []
    ends: list[str] = []
    elapsed = 0.0
    began = ""
    finished = ""
    for n, index in enumerate(slices, 1):
        if ctx.view and len(slices) > 1:
            ctx.view.detail(f"slice {n} of {len(slices)}")
        try:
            deployer = DatagenDeployer(
                DeploymentEngine(ctx.cfg),
                allow_stale_bronze=ctx.stale_allowed,
                stale_record=ctx.stale_record,
            )
            ctx.interrupt.creating("Job", DATAGEN_JOB)
            if not began:
                # Time to value leaves datagen out, from the first slice's start.
                began = utc_now().isoformat()
            result = deployer.deploy_cycle(index, LOOP_SLICES)
            if result.status != DeploymentStatus.SUCCESS:
                ctx.interrupt.not_created("Job", DATAGEN_JOB)
                # A refusal (stale bronze, live datagen pods) exits 3.
                ctx.exit_code = refused_result_code([result]) or ExitCode.FAILED
                return f"datagen slice {index} failed: {result.message}"
            ctx.interrupt.datagen_created()
            if index == 0:
                # The deployer wrote the series marker unfinished.
                _cycle_series_after(ctx.collector.current_run, ctx.cfg, "begun")
            start = result.details.get("timestamp_start", "")
            end = result.details.get("timestamp_end", "")
            print_info(f"Datagen slice {index + 1}/{LOOP_SLICES}: {start} to {end}")
            if start:
                starts.append(start)
            if end:
                ends.append(end)

            waited = time.time()
            wait = deployer.wait_for_completion(timeout_seconds=ctx.timeout)
            elapsed += time.time() - waited
            if wait.status != DeploymentStatus.SUCCESS:
                return f"datagen slice {index} did not complete: {wait.message}"
            ctx.interrupt.finished("Job", DATAGEN_JOB)
            mark = _record_series_cycle(ctx.cfg, index, LOOP_SLICES, ctx.run_id)
            # After the marker write, which is datagen's work too.
            finished = utc_now().isoformat()
            _cycle_series_after(ctx.collector.current_run, ctx.cfg, mark)
            if mark == "conflict":
                ctx.exit_code = ExitCode.REFUSED
                return "the corpus series marker was replaced by another generate"
        except Exception as e:  # noqa: BLE001 -- the iteration's reason
            return f"datagen slice {index} failed: {e}"
    ctx.datagen = CycleMetrics(
        cycle_index=k - 1,
        timestamp_start=min(starts) if starts else "",
        timestamp_end=max(ends) if ends else "",
        datagen_elapsed_seconds=elapsed,
        datagen_start=began,
        datagen_end=finished,
    )
    return None


def loop_env(ctx: LoopContext, k: int) -> dict[str, str]:
    """The environment every loop app of iteration *k* gets: where it is in the
    run, the loop settings, the run directory under the gold bucket's
    ``_ml_loop/`` prefix, the tag prefix and the periods measured so far."""
    from lakebench.config.schema import LoopConfig
    from lakebench.spark.scripts.loop_common import tag_prefix

    loop = ctx.cfg.architecture.workload.loop or LoopConfig()
    gold = ctx.cfg.platform.storage.s3.buckets.gold
    return {
        "LB_RUN_ID": f"{ctx.run_id}-c{k}",
        "LB_LOOP_RUN_ID": ctx.run_id,
        "LB_LOOP_ITERATION": str(k),
        "LB_LOOP_CONFIG_JSON": json.dumps(
            loop.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        ),
        "LB_LOOP_RUN_DIR": f"s3a://{gold}/_ml_loop/runs/{ctx.run_id}/",
        "LB_LOOP_TAG_PREFIX": tag_prefix(ctx.run_id),
        "LB_LOOP_PERIODS_JSON": json.dumps(ctx.periods, separators=(",", ":")),
    }


def submit_loop_app(ctx: LoopContext, job_type: JobType, env: dict[str, str]) -> JobMetrics | str:
    """Run one of the loop's own Spark apps as the stage loop runs a stage:
    submit it, follow its driver log, wait for it, time it from the cluster
    and record it as a job. Returns its :class:`JobMetrics` (``success`` says
    how it ended), or ``"submit failed: <job type>"`` when it was never created.

    The steps are those of the stage loop in ``cli/_run.py``, copied so the
    batch path stays as it is. ``ctx.set_inflight`` tells the run's interrupt
    handler which application is running, from before the submit until the app
    ends. The ``[loop]`` lines of its driver log go to ``ctx.events``."""
    from lakebench.config import parse_spark_memory
    from lakebench.modules.pipeline_engines.spark.job import executor_override, stage_profile
    from lakebench.spark.job import get_executor_count, get_job_profile

    cfg = ctx.cfg
    stage_name = job_type.value
    app = f"lakebench-{stage_name}"
    job_start = utc_now()
    if ctx.view:
        ctx.view.stage(stage_name)

    ctx.set_inflight(stage_name, None)
    ctx.interrupt.creating("SparkApplication", app)
    job_status = ctx.job_manager.submit_job(job_type, cycle_env=env)
    ctx.interrupt.submitted(job_status)
    if job_status.state == JobState.FAILED:
        print_error(f"Failed to submit job: {job_status.message}")
        end = utc_now()
        ctx.collector.record_job(
            JobMetrics(
                job_name=app,
                job_type=stage_name,
                start_time=job_start,
                end_time=end,
                elapsed_seconds=(end - job_start).total_seconds(),
                timing_source="submit_failed",
                success=False,
                error_message=job_status.message,
            )
        )
        ctx.set_inflight(None, None)
        return f"submit failed: {stage_name}"
    print_success(f"Job submitted: {app}")
    job_submitted = utc_now()

    max_executors = 0
    last_reported = -1
    images = ctx.collector.stage_image_watch(cfg.get_namespace(), app, at=stage_name)

    def on_progress(status: Any) -> None:
        nonlocal max_executors, last_reported
        ctx.set_inflight(stage_name, status.state)
        if status.state == JobState.RUNNING:
            images.on_status(True, status.executor_count)
            max_executors = max(max_executors, status.executor_count)
            if status.executor_count != last_reported:
                ctx.console.print(f"  Running... (executors: {status.executor_count})")
                last_reported = status.executor_count
                if ctx.view:
                    ctx.view.detail(f"{status.executor_count} executors")

    capture = start_stage_capture(
        cfg.get_namespace(),
        ctx.metrics_storage.run_dir(ctx.run_id),
        app,
        context=cfg.platform.kubernetes.context or None,
    )
    try:
        result = ctx.monitor.wait_for_completion(
            app,
            timeout_seconds=ctx.timeout,
            poll_interval=_STAGE_POLL_S,
            progress_callback=on_progress,
            on_submission_failure=_submission_failure_reporter(stage_name, ctx.journal),
        )
    except BaseException:
        if capture is not None:
            capture.close()
        raise
    result.driver_logs = finish_stage_capture(capture, app, result.driver_logs)
    # The application ended: an interrupt from here on is not inside it.
    ctx.set_inflight(None, None)
    if result.success:
        ctx.interrupt.finished("SparkApplication", app)
    images.finish()
    ctx.collector.record_scratch(stage_name, result.final_status)
    observed_end = job_submitted + timedelta(seconds=result.elapsed_seconds)
    timing = _stage_timing(ctx.monitor, app, result, job_submitted, observed_end)

    cause = None if result.success else driver_error_line(result.driver_logs)
    job = JobMetrics(
        job_name=app,
        job_type=stage_name,
        start_time=job_start,
        end_time=timing.end,
        elapsed_seconds=timing.elapsed_seconds,
        timing_source=timing.source,
        timing_resolution_seconds=timing.resolution_seconds,
        success=result.success,
        error_message=None if result.success else (cause or result.message),
        executor_count=max_executors,
        submission_failures=list(result.submission_failures),
        submission_retry_seconds=result.submission_retry_seconds,
    )
    if timing.note:
        logger.warning("%s timed by poll: %s", stage_name, timing.note)
    if result.driver_logs:
        _apply_parsed_job_metrics(
            job, ctx.collector.parse_driver_logs(result.driver_logs, stage_name)
        )
        ctx.events.extend(loop_record.parse_loop_lines(result.driver_logs))

    # The resources the job profile asked for, as the stage loop fills them.
    schema = cfg.architecture.workload.schema_type.value
    profile = stage_profile(stage_name, cfg) or get_job_profile(stage_name, schema)
    if profile:
        scale = cfg.architecture.workload.datagen.get_effective_scale()
        expected = get_executor_count(stage_name, scale, schema)
        override = executor_override(stage_name, cfg)
        if override is not None:
            expected = override
        if job.executor_count == 0:
            job.executor_count = expected
        job.executor_cores = profile["executor_cores"]
        mem_gb = parse_spark_memory(profile["executor_memory"]) / (1024**3)
        overhead_gb = parse_spark_memory(profile["executor_memory_overhead"]) / (1024**3)
        job.executor_memory_gb = mem_gb
        job.cpu_seconds_requested = job.executor_count * job.executor_cores * job.elapsed_seconds
        job.memory_gb_requested = job.executor_count * (mem_gb + overhead_gb)

    ctx.collector.record_job(job)
    if result.success:
        print_success(f"{stage_name} completed in {job.elapsed_seconds:.1f}s{_retry_note(job)}")
    else:
        print_error(f"{stage_name} failed: {job.error_message}{_retry_note(job)}")
        if result.driver_logs:
            _print_driver_tail(result.driver_logs)
    return job


def _write_periods(ctx: LoopContext) -> None:
    """Keep ``periods.json`` under the run's directory in the gold bucket. The
    apps read the periods from their environment, so a write that fails costs
    only the copy."""
    try:
        from lakebench.s3 import s3_client_from_config

        s3 = ctx.cfg.platform.storage.s3
        s3_client_from_config(s3).raw_client.put_object(
            Bucket=s3.buckets.gold,
            Key=f"_ml_loop/runs/{ctx.run_id}/periods.json",
            Body=json.dumps(ctx.periods, indent=2).encode("utf-8"),
            ContentType="application/json",
        )
    except Exception as e:  # noqa: BLE001 -- the copy is not a measurement
        print_warning(f"periods.json was not written ({type(e).__name__}: {e})")


def _gold_jobs(ctx: LoopContext) -> list[Any]:
    run = ctx.collector.current_run
    jobs = run.jobs if run is not None else []
    return [jm for jm in jobs if getattr(jm, "job_type", "") == "gold-finalize"]


def loop_inbound(ctx: LoopContext, k: int) -> dict[str, str] | str:
    """The ML detect stage of iteration *k*, between silver and gold-finalize,
    from the first iteration that has a model. The app scores the customers of
    the months that just became complete with the model in production.

    Returns the environment gold-finalize is submitted with, or the reason the
    iteration fails (a string). The environment is empty before the first
    model: before the third iteration, or when the app skipped for want of a
    production model (no scores can exist yet). Otherwise it names the scores
    table and the loop's place and settings, so gold-finalize raises the
    model's alerts after the rules'. That includes an iteration whose scorer
    skipped for want of a new or scorable month: gold-finalize deletes other
    runs' alerts, so the months scored earlier must be derived again.

    The app's job record is kept on the context until :func:`loop_learning`,
    when the iteration's cycle record exists to hold it."""
    from lakebench.spark.scripts.loop_common import ML_SCORES_TABLE

    if k < FIRST_DETECT_ITERATION:
        return {}
    env = loop_env(ctx, k)
    job = submit_loop_app(ctx, JobType.LOOP_ML_DETECT, env)
    if isinstance(job, str):
        return job
    ctx.inbound_jobs.append(job)
    if not job.success:
        return f"{job.job_type} failed: {job.error_message}"
    skipped = [
        e
        for e in ctx.events
        if e.get("k") == k and e.get("event") == "skip" and e.get("stage") == "ml-detect"
    ]
    if skipped and skipped[-1].get("reason") == NO_PRODUCTION_MODEL:
        print_info(f"No model alerts this iteration: {NO_PRODUCTION_MODEL}")
        return {}
    return {
        "LB_LOOP_ML_ALERTS": ML_SCORES_TABLE,
        "LB_LOOP_CONFIG_JSON": env["LB_LOOP_CONFIG_JSON"],
        "LB_LOOP_ITERATION": env["LB_LOOP_ITERATION"],
        "LB_LOOP_RUN_ID": env["LB_LOOP_RUN_ID"],
    }


def loop_learning(ctx: LoopContext, k: int) -> str | None:
    """The learning half of iteration *k*, after its stages: the gates, the tag
    stage, model training from the second iteration, then the investigator
    sessions. The gates are the AML batch gate
    over the iteration's own gold-finalize job (crashed rules, zero alerts) and
    the TM verdict over every gold-finalize job so far. The scoring is a
    stand-in carrying the job's own alert count, because planted scoring runs
    once at the end. A job with per-rule counts that sum to zero fails; a job
    whose log gave no counts only warns that detection could not be confirmed,
    as a batch run does.

    The tag stage runs only when the gates pass, training only when the tag
    stage did, and the sessions and the period close (:func:`loop_close`) only
    when training did. The iteration's record (``cycles[k].loop``) is written
    whichever way it ends."""
    ctx.sources = {}
    run = ctx.collector.current_run
    if ctx.inbound_jobs and len(run.cycles) >= k:
        run.cycles[k - 1].jobs.extend(ctx.inbound_jobs)
    ctx.inbound_jobs = []
    if ctx.view:
        ctx.view.stage("gates")
    gold_jobs = _gold_jobs(ctx)
    if len(gold_jobs) < k:
        return f"gold-finalize left no job record for iteration {k}"
    gates_start = time.time()
    this = gold_jobs[k - 1]
    by_rule = getattr(this, "alerts_by_rule", None) or {}
    alerts = sum(by_rule.values()) if by_rule else None
    problems, warnings = _aml_batch_gate_problems(
        [this], scoring={"status": "scored", "total_alerts": alerts}
    )
    for w in warnings:
        print_warning(w)
    for p in problems:
        print_error(p)
    tm = _aml_tm_verdict(gold_jobs[:k], enabled=ctx.cfg.architecture.workload.tm_operations.enabled)
    ctx.collector.current_run.tm_operations = tm
    if tm.get("status") in ("pass", "fail"):
        ctx.tm_ran = True
    if _report_tm_verdict(tm, "AML gate"):
        problems.extend(tm.get("problems") or [str(tm.get("reason"))])
    reason = "; ".join(problems) or None
    ctx.sources["gates"] = {
        "status": "fail" if reason else "pass",
        "seconds": time.time() - gates_start,
        "reason": reason,
    }
    if reason is None:
        tag_job, reason = _tag(ctx, k)
        if tag_job is not None and tag_job.end_time:
            ctx.sources["window_end"] = tag_job.end_time.isoformat()
    if reason is None and k >= FIRST_TRAIN_ITERATION:
        reason = _train(ctx, k)
    if reason is None:
        if ctx.view:
            ctx.view.stage("investigate")
        ctx.sources["investigators"] = investigate(ctx.cfg, ctx.run_id)
    _record_iteration(ctx, k)
    if reason is None:
        loop_close(ctx, k)
    if ctx.view:
        if reason is not None:
            ctx.view.fail()
        ctx.view.iteration_done(run.cycles[k - 1])
    return reason


def investigate(cfg: Any, run_id: str) -> dict[str, Any]:
    """The investigator sessions of one iteration, on Trino, after the tag:
    ``architecture.benchmark.investigator_sessions`` concurrent sessions, one
    case each, IQ1 to IQ4 over the case and alert history so far. Returns
    ``run_sessions``' record as it is (its ``status`` is shown beside the
    verdict and never fails the iteration), or ``{"unknown": reason}`` when no
    sessions are requested or the round could not run."""
    from lakebench.benchmark import BenchmarkRunner
    from lakebench.benchmark import investigator_sessions as inv

    requested = cfg.architecture.benchmark.investigator_sessions
    if not requested:
        return {"unknown": "investigator sessions not requested"}
    try:
        print_info(f"Investigator sessions: {requested} requested...")
        # The base run id lets the queries see every iteration's cases. There
        # is no baseline round, and the window gives each of the four queries
        # its full timeout.
        record = inv.run_sessions(
            BenchmarkRunner(cfg, tm_run_id=run_id),
            requested,
            {},
            now=utc_now,
            remaining_s=4 * (inv.MAX_QUERY_TIMEOUT_S + inv.CLEANUP_MARGIN_S),
        )
    except Exception as e:  # noqa: BLE001 -- a measurement; never fails the iteration
        print_warning(f"Investigator sessions did not run ({type(e).__name__}: {e})")
        return {"unknown": f"investigator sessions failed: {e}"}
    print_info(
        f"Investigator sessions: {record.get('status')} "
        f"({record.get('sessions_run')} of {requested} ran)"
    )
    return record


def _run_app(ctx: LoopContext, k: int, job_type: JobType) -> tuple[JobMetrics | None, str | None]:
    """Run a loop app of iteration *k* and keep its job on the iteration's
    cycle. Returns the job (None when it was never created) and the reason the
    iteration fails, else None."""
    job = submit_loop_app(ctx, job_type, loop_env(ctx, k))
    if isinstance(job, str):
        return None, job
    run = ctx.collector.current_run
    if len(run.cycles) >= k:
        run.cycles[k - 1].jobs.append(job)
    if not job.success:
        return job, f"{job.job_type} failed: {job.error_message}"
    return job, None


def _tag(ctx: LoopContext, k: int) -> tuple[JobMetrics | None, str | None]:
    """The tag stage of iteration *k*: the tag app pins silver and gold at the
    iteration's end and reports the period the silver history spans. Returns the
    app's job record (None when it was never created) and the reason the
    iteration fails, else None."""
    ctx.tagged = True
    job, reason = _run_app(ctx, k, JobType.LOOP_TAG)
    if reason is not None:
        return job, reason
    period = [e for e in ctx.events if e.get("k") == k and e.get("event") == "period"]
    if not period:
        return job, f"loop-tag printed no period for iteration {k}"
    ctx.periods = [p for p in ctx.periods if p["k"] != k]
    ctx.periods.append({"k": k, "min_ts": period[-1]["min_ts"], "max_ts": period[-1]["max_ts"]})
    _write_periods(ctx)
    return job, None


def _train(ctx: LoopContext, k: int) -> str | None:
    """The train stage of iteration *k*: the train app fits a challenger on the
    analysts' decisions up to the iteration's tag and promotes it only if it
    beats the model in production. Returns the reason the iteration fails, else
    None. The app's ``decision`` event is read into the record; it keeps
    production without failing when there is nothing to learn from yet."""
    return _run_app(ctx, k, JobType.LOOP_TRAIN)[1]


def _record_iteration(ctx: LoopContext, k: int) -> None:
    """Write iteration *k*'s record on its cycle, when it has one, from what
    the iteration measured so far (``ctx.sources``) and the cycle's own table
    health."""
    run = ctx.collector.current_run
    if len(run.cycles) < k:
        return
    cycle = run.cycles[k - 1]
    start = cycle.datagen_start or (ctx.datagen.datagen_start if ctx.datagen else "")
    sources = ctx.sources
    cycle.loop = loop_record.build_iteration(
        k,
        cycle.jobs,
        [e for e in ctx.events if e.get("k") == k],
        {
            "datagen_seconds": cycle.datagen_elapsed_seconds,
            "gates": sources.get("gates"),
            "periods": ctx.periods,
            "window": {"start": start or None, "end": sources.get("window_end")},
            "history_table": ctx.cfg.architecture.tables.silver,
            "table_health": cycle.table_health,
            **{name: sources.get(name) for name in PERIOD_SOURCES},
        },
    )


# -- period close -------------------------------------------------------------


def _guarded(label: str, read: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    """*read*'s record, or ``unknown`` with the reason when it raised: the
    sources of the period close are measurements and never fail an iteration."""
    try:
        return read()
    except Exception as e:  # noqa: BLE001 -- recorded as unknown
        print_warning(f"{label.capitalize()} did not complete ({type(e).__name__}: {e})")
        return {"unknown": f"{label} failed: {type(e).__name__}: {e}"}


def _maintain(ctx: LoopContext) -> dict[str, Any]:
    """Table maintenance as a batch run does it before its benchmark, called
    directly: expire and orphan removal under a fresh budget, at the retention
    the config resolves. Everything untagged expires, which is why the tag
    stage runs first. Returns ``{maintenance_s, outcomes}``, or ``unknown``
    when no operation ran."""
    from lakebench.cli._run import PRE_BENCHMARK_MAINTENANCE_CAP, PRE_BENCHMARK_STATEMENT_TIMEOUT
    from lakebench.cli._sustained import (
        MaintenanceBudget,
        _run_iceberg_maintenance,
        resolve_maintenance_retention,
    )

    outcomes: list[dict[str, Any]] = []
    began = time.time()
    _run_iceberg_maintenance(
        ctx.cfg,
        ctx.k8s,
        ctx.console,
        ctx.journal,
        retention_threshold=resolve_maintenance_retention(ctx.cfg),
        timeout=PRE_BENCHMARK_STATEMENT_TIMEOUT,
        budget=MaintenanceBudget(PRE_BENCHMARK_MAINTENANCE_CAP),
        outcomes=outcomes,
    )
    seconds = round(time.time() - began, 2)
    skipped = [o["skipped"] for o in outcomes if "skipped" in o]
    if outcomes and len(skipped) == len(outcomes):
        return {"unknown": str(skipped[0])}
    return {"maintenance_s": seconds, "outcomes": outcomes}


def _query_engine(
    ctx: LoopContext,
) -> tuple[Callable[[str, int], list[list[str | None]]], str] | str:
    """``(run_tsv, catalog)`` over the pod maintenance runs on (the way the
    storage measurement reaches it), or the reason there is none."""
    from lakebench.modules.table_formats.iceberg.maintenance import (
        find_maintenance_engine,
        query_sql,
    )

    namespace = ctx.cfg.get_namespace()
    engine, pod, catalog = find_maintenance_engine(ctx.cfg, namespace)
    if engine is None or pod is None or catalog is None:
        return "no maintenance engine pod was found"

    def run_tsv(sql: str, timeout: int) -> list[list[str | None]]:
        out = query_sql(engine, ctx.k8s, pod, namespace, sql, timeout=timeout)
        return [[cell or None for cell in row] for row in csv.reader(io.StringIO(out)) if row]

    return run_tsv, catalog


#: The reproduce read: the alerts of the older iteration, picked by a hash of
#: the seed and the alert's own values (an alert id is a uuid that changes from
#: run to run), and the payments they cite, both as of the iteration's tag.
REPRODUCE_SQL = """\
WITH picked AS (
  SELECT related_txn_ids
  FROM {catalog}.{alerts} FOR VERSION AS OF '{tag}'
  WHERE CARDINALITY(related_txn_ids) > 0
  ORDER BY xxhash64(to_utf8(concat_ws('|', '{seed}', rule_id,
                                      CAST(entity_id AS VARCHAR),
                                      CAST(alert_ts AS VARCHAR)))),
           rule_id, entity_id, alert_ts
  LIMIT {limit}
),
cited AS (
  SELECT u.uetr FROM picked CROSS JOIN UNNEST(picked.related_txn_ids) AS u(uetr)
)
SELECT COUNT(*)
FROM {catalog}.{transactions} FOR VERSION AS OF '{tag}' t
JOIN cited ON t.uetr = cited.uetr
"""


def reproduce(
    cfg: Any,
    run_id: str,
    k: int,
    run_tsv: Callable[[str, int], list[list[str | None]]],
    catalog: str,
    *,
    seed: int | None = None,
) -> dict[str, Any]:
    """Show what the platform knew :data:`REPRODUCE_LAG` iterations ago: 20
    alerts of iteration ``k - 2`` with their payments, read ``FOR VERSION AS
    OF`` that iteration's tag. Records ``reproduce_s`` (the read's time),
    ``rows`` (payments read) and ``status``: ``pass`` with rows, ``fail``
    without (the tag no longer reads, or the read failed). A fail is shown
    beside the verdict and never fails the iteration. Before iteration 3 there
    is nothing old enough: ``{"skipped": reason}``."""
    from lakebench.spark.scripts.loop_common import tag_name

    older = k - REPRODUCE_LAG
    if older < 1:
        return {"skipped": "no iteration old enough"}
    if seed is None:
        seed = getattr(cfg.architecture.workload.loop, "seed", None)
        seed = DEFAULT_SEED if seed is None else int(seed)
    tables = cfg.architecture.tables
    sql = REPRODUCE_SQL.format(
        catalog=catalog,
        alerts=tables.gold_alerts,
        transactions=tables.silver,
        tag=tag_name(older, run_id),
        seed=int(seed),
        limit=REPRODUCE_ALERTS,
    )
    began = time.time()
    try:
        out = run_tsv(sql, REPRODUCE_TIMEOUT_S)
        rows = int(float(out[0][0])) if out and out[0] and out[0][0] else 0
        failure = None if rows else f"no payments were read at the tag of iteration {older}"
    except Exception as e:  # noqa: BLE001 -- a tag that no longer reads is the finding
        rows = 0
        failure = f"the read at the tag of iteration {older} failed: {e}"
    record: dict[str, Any] = {
        "reproduce_s": round(time.time() - began, 2),
        "rows": rows,
        "status": "pass" if failure is None else "fail",
    }
    if failure is not None:
        record["reason"] = failure
        print_warning(f"Reproduce: {failure}")
    else:
        print_info(f"Reproduce: {rows} payments read at the tag of iteration {older}")
    return record


def _reproduce(ctx: LoopContext, k: int) -> dict[str, Any]:
    if k - REPRODUCE_LAG < 1:
        return {"skipped": "no iteration old enough"}
    engine = _query_engine(ctx)
    if isinstance(engine, str):
        return {"unknown": engine}
    run_tsv, catalog = engine
    return reproduce(ctx.cfg, ctx.run_id, k, run_tsv, catalog)


def _measure_storage(ctx: LoopContext) -> dict[str, Any]:
    """The existing storage measurement of a deployed run; it never raises."""
    from lakebench.metrics.storage_multiple import measure_run

    return measure_run(ctx.cfg, ctx.k8s, None, ctx.collector.current_run)


def _collect_platform(ctx: LoopContext, start: datetime, end: datetime) -> dict[str, Any]:
    """The platform probe over the iteration's window, through the collector a
    batch run uses at its end. The per-pod time series are left out of the
    record: they are large and the per-pod figures say the same."""
    if not ctx.cfg.observability.enabled:
        return {"absent": "observability off"}
    from lakebench.cli._sustained import _collect_platform_metrics

    holder = types.SimpleNamespace(start_time=start, end_time=end, platform_metrics=None)
    _collect_platform_metrics(ctx.cfg, holder)
    probe = holder.platform_metrics
    if not probe:
        return {"unknown": "no platform metrics were returned"}
    if not probe.get("pods"):
        return {"unknown": str(probe.get("collection_error") or "no pod reported")}
    return {key: value for key, value in probe.items() if key != "series"}


def loop_close(ctx: LoopContext, k: int) -> None:
    """The period close of iteration *k*, after the tag and the investigator
    sessions: table maintenance, the time-travel read of iteration k - 2, the
    storage measurement and the platform probe, then the iteration's record
    again with them. The window ends with the storage measurement. Each source
    that returns nothing is ``unknown`` with its reason; none fails the
    iteration."""
    run = ctx.collector.current_run
    sources = ctx.sources
    view = ctx.view
    if view:
        view.stage("close")
        view.detail("maintenance")
    sources["maintenance"] = _guarded("maintenance", lambda: _maintain(ctx))
    # What the last iteration's maintenance did, as a batch run keeps its own;
    # the storage measurement below reads it.
    run.maintenance_outcomes = list(sources["maintenance"].get("outcomes") or [])
    if view:
        view.detail("reproduce")
    sources["reproduce"] = _guarded("reproduce", lambda: _reproduce(ctx, k))
    if view:
        view.detail("storage")
    sources["storage"] = _guarded("storage measurement", lambda: _measure_storage(ctx))
    end = utc_now()
    sources["window_end"] = end.isoformat()
    cycle = run.cycles[k - 1] if len(run.cycles) >= k else None
    began = (cycle.datagen_start if cycle else "") or (
        ctx.datagen.datagen_start if ctx.datagen else ""
    )
    if began:
        if view:
            view.detail("platform")
        start = datetime.fromisoformat(began)
        sources["platform"] = _guarded("platform probe", lambda: _collect_platform(ctx, start, end))
    else:
        sources["platform"] = {"unknown": "the iteration's start was not recorded"}
    _record_iteration(ctx, k)


def print_loop_table(console: Any, run: Any) -> None:
    """Print the loop table after the scorecard, when the run has iterations."""
    lines = loop_table_lines(run.cycles)
    if len(lines) < 2:
        return
    console.print()
    console.print("[bold]Loop iterations[/bold]")
    for text in lines:
        console.print(text, markup=False, highlight=False, soft_wrap=True)


def loop_finish(ctx: LoopContext) -> str | None:
    """After the last passing iteration: the benchmark once, then planted
    scoring, then the batch gate with the real scoring result. Returns the
    reasons that failed the run, else None."""
    from lakebench.benchmark import BenchmarkRunner
    from lakebench.metrics import BenchmarkMetrics

    cfg = ctx.cfg
    run = ctx.collector.current_run
    reasons: list[str] = []
    if ctx.view:
        # The benchmark's lines end part way and would break under the panel.
        ctx.view.stop()

    print_info("Running the query benchmark (hot cache, power)...")
    _journal_safe(
        ctx.journal.record,
        EventType.BENCHMARK_START,
        message="Benchmark started",
        details={"mode": "power", "cache": "hot"},
    )
    recorded = False
    try:
        runner = BenchmarkRunner(cfg, tm_run_id=ctx.run_id if ctx.tm_ran else None)
        # AML analytical queries exceed the default limit at scale; a timeout
        # would read as a failed query.
        query_timeout = bench_query_timeout(cfg)
        run.benchmark_query_timeout_seconds = query_timeout
        result = runner.run_power(
            cache="hot",
            iterations=cfg.architecture.benchmark.iterations,
            progress_callback=_bench_progress,
            query_timeout=query_timeout,
        )
        ctx.console.print(f"\n  Total: {result.total_seconds:.2f}s")
        ctx.console.print(f"  [bold]QpH:   {result.qph:.1f}[/bold]")
        ctx.benchmark_qph = result.qph
        ctx.collector.record_benchmark(
            BenchmarkMetrics(
                mode=result.mode,
                cache=result.cache,
                scale=result.scale,
                qph=result.qph,
                total_seconds=result.total_seconds,
                queries=[q.to_dict() for q in result.queries],
                iterations=result.iterations,
                engine=result.engine,
            )
        )
        for p in _benchmark_gate_problems(cfg, result.queries):
            print_error(p)
            reasons.append(p)
        recorded = True
        _journal_safe(
            ctx.journal.record,
            EventType.BENCHMARK_COMPLETE,
            message=f"Benchmark complete: QpH={result.qph:.1f}",
            success=True,
            details={
                "qph": round(result.qph, 1),
                "total_seconds": round(result.total_seconds, 2),
                "queries_passed": sum(1 for q in result.queries if q.success),
                "queries_total": len(result.queries),
            },
        )
    except Exception as e:  # noqa: BLE001 -- recorded, fails the run
        if not recorded:
            error = f"{type(e).__name__}: {e}"
            run.benchmark = None
            run.benchmark_error = error
            ctx.benchmark_qph = None
            print_error(f"Benchmark did not complete ({error}); QpH not recorded")
            reasons.append(f"Benchmark did not complete ({error}); no QpH")
            _journal_safe(
                ctx.journal.record,
                EventType.BENCHMARK_COMPLETE,
                message=f"Benchmark did not complete: {error}",
                success=False,
                details={"error": error, "qph": None},
            )
        else:
            print_warning(f"Benchmark post-processing failed: {e}")

    # Planted-answer scoring, once, as a batch run scores after its pipeline.
    scoring = _score_financial_via_queries(cfg, ctx.run_id, covered=None, timeout=ctx.timeout)
    if scoring is None:
        # Recorded, so the verdict says the run's AML result is missing.
        scoring = _not_scored_record(_SCORING_INCOMPLETE, None)
    run.financial_scoring = scoring
    problems, warnings = _aml_batch_gate_problems(_gold_jobs(ctx), scoring)
    for w in warnings:
        print_warning(w)
    for p in problems:
        print_error(p)
    reasons.extend(problems)

    if reasons:
        return "; ".join(reasons)
    ctx.finished = True
    print_success("Loop complete: every iteration passed")
    return None


def loop_stage_failed(ctx: LoopContext, k: int, reason: str, jobs: list[JobMetrics]) -> int:
    """Fail iteration *k* because a stage of the stage loop did (a Spark stage,
    or the ML detect stage before gold-finalize): the stage loop leaves before
    the cycle record exists and before :func:`loop_learning` runs, so this
    writes the cycle from the datagen window and the *jobs* the iteration ran
    so far, adds the failed scorer's job when there is one, records the
    iteration as any failed stage does (the stages that ran, the failing one's
    reason, no gates and no later stage), and fails it. Returns the run's exit
    code."""
    run = ctx.collector.current_run
    if run is not None and len(run.cycles) < k:
        cycle = replace(ctx.datagen, jobs=list(jobs), loop={}) if ctx.datagen else None
        run.cycles.append(cycle or CycleMetrics(cycle_index=k - 1, jobs=list(jobs)))
        ctx.sources = {}
        run.cycles[k - 1].jobs.extend(ctx.inbound_jobs)
        ctx.inbound_jobs = []
        _record_iteration(ctx, k)
        record = run.cycles[k - 1].loop
        if record.get("status") == "pass":
            # The stage left no failed job (a refused corpus, which reads
            # nothing): the iteration still failed, with the reason given.
            record["status"] = "fail"
            record["reason"] = reason
        if ctx.view:
            ctx.view.fail()
            ctx.view.iteration_done(run.cycles[k - 1])
    return loop_failed(ctx, k, reason)


def loop_failed(ctx: LoopContext, k: int, reason: str) -> int:
    """Record that iteration *k* failed with *reason*: the loop block names it
    and the run's failure reasons carry it, so the verdict does too. Returns
    the exit code the run ends with."""
    ctx.failed_iteration = {"iteration": k, "reason": reason}
    if ctx.view:
        ctx.view.fail()
    run = ctx.collector.current_run
    if run is not None:
        message = f"Loop iteration {k} failed: {reason}"
        if message not in run.failure_reasons:
            run.failure_reasons.append(message)
    print_error(f"Loop iteration {k} failed: {reason}")
    return ctx.exit_code


def loop_end(ctx: LoopContext, *, interrupted: Any = None) -> None:
    """From the run's finally, before anything measures the run's storage: write
    the record's ``loop`` block, then clean up. ``pass`` when every iteration,
    the benchmark and the scoring passed, ``fail`` when an iteration failed, and
    ``unknown`` when the run ended before either (an interrupt, a crash)."""
    if ctx.view:
        ctx.view.stop()
    run = ctx.collector.current_run
    if run is None:
        return
    if ctx.failed_iteration is None and ctx.iteration and not ctx.finished and interrupted is None:
        # A stage that failed ended the run without a hook: its job record
        # holds the reason.
        failed = [j for j in run.jobs if not getattr(j, "success", True)]
        if failed:
            job = failed[-1]
            detail = getattr(job, "error_message", None) or "the job failed"
            ctx.failed_iteration = {
                "iteration": ctx.iteration,
                "reason": f"{job.job_type} failed: {detail}",
            }
    if ctx.failed_iteration is not None:
        status = "fail"
    elif ctx.finished and interrupted is None:
        status = "pass"
    else:
        status = "unknown"
    run.loop = {"status": status, "failed_iteration": ctx.failed_iteration}
    summary = loop_record.loop_summary([c.loop for c in run.cycles if c.loop])
    if summary:
        run.loop["summary"] = summary
    loop_cleanup(ctx, interrupted)


def loop_cleanup(ctx: LoopContext, interrupted: Any = None) -> None:
    """Drop the run's tags once the run is over: a normal end after the last
    measurement, or after a failed iteration. Does nothing when the tag stage
    was never reached.

    An interrupt submits nothing: the handler has stopped the run's objects and
    a new application would outlive it. A run that ended with no verdict (a
    crash) submits nothing either, because the cluster may be what failed. Both
    print the tag prefix and that the next loop run of this configuration drops
    leftover tags on its first iteration.

    The outcome is recorded under ``loop.cleanup``. A cleanup that fails fails
    the run, with the prefix printed."""
    from lakebench.spark.scripts.loop_common import tag_prefix

    run = ctx.collector.current_run
    if run is None or not ctx.tagged:
        return
    prefix = tag_prefix(ctx.run_id)
    concluded = ctx.finished or ctx.failed_iteration is not None
    if interrupted is not None or not concluded:
        print_warning(
            f"Loop tags may remain on the silver and gold tables (prefix {prefix}). "
            "The next loop run of this configuration drops leftover lbl_ tags on its "
            "first iteration; lakebench destroy removes the buckets."
        )
        return
    reason = None
    seconds = None
    try:
        job = submit_loop_app(ctx, JobType.LOOP_CLEANUP, loop_env(ctx, max(ctx.iteration, 1)))
        if isinstance(job, str):
            reason = job
        else:
            seconds = round(job.elapsed_seconds, 2)
            if not job.success:
                reason = job.error_message or "the job failed"
    except Exception as e:  # noqa: BLE001 -- recorded: a cleanup never hides the record
        reason = f"{type(e).__name__}: {e}"
    run.loop["cleanup"] = {
        "status": "fail" if reason else "pass",
        "tag_prefix": prefix,
        "seconds": seconds,
        "reason": reason,
    }
    if reason:
        message = "loop cleanup failed: tags may remain"
        print_error(f"{message} ({reason}); prefix {prefix}")
        if message not in run.failure_reasons:
            run.failure_reasons.append(message)
