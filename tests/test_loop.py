"""Loop mode: the config it accepts and refuses, and that every existing
mode site treats it as a multi-cycle batch run until it has its own code."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import types

import pytest
from pydantic import ValidationError

from lakebench._clock import utc_now
from lakebench.config import schema as cfg_schema
from lakebench.config.autosizer import is_continuous
from lakebench.config.schema import LoopConfig, PipelineMode, investigator_sessions_problem
from lakebench.config.sizing import _mode_of, peak_for_config
from lakebench.metrics import loop_record as LR
from lakebench.metrics.collector import CycleMetrics, PipelineBenchmark, StageMetrics
from lakebench.metrics.experiment import experiment_inputs
from lakebench.modules.pipeline_engines.spark.job import stage_key_applies
from tests.conftest import make_config

RECIPE = "polaris-iceberg-spark-trino"


def _loop(**changes):
    """A loop config over the AML recipe; *changes* replace whole blocks."""
    parts = {
        "recipe": RECIPE,
        "architecture": {"pipeline": {"mode": "loop", "cycles": 12}},
        "workload": {"schema": "financial", "loop": {}},
    }
    for key, value in changes.items():
        if isinstance(value, dict) and isinstance(parts.get(key), dict):
            parts[key] = {**parts[key], **value}
        else:
            parts[key] = value
    return make_config(**parts)


def _pipeline(**kw):
    return {"architecture": {"pipeline": {"mode": "loop", "cycles": 12, **kw}}}


REFUSALS = [
    pytest.param(
        {"workload": {"schema": "customer360", "loop": {}}},
        "the workload is customer360, not financial",
        id="customer360-workload",
    ),
    pytest.param(_pipeline(cycles=2), "loop mode runs 3 to 45 iterations", id="cycles-2"),
    pytest.param(_pipeline(cycles=1), "loop mode runs 3 to 45 iterations", id="cycles-1"),
    pytest.param(_pipeline(cycles=46), "loop mode runs 3 to 45 iterations", id="cycles-46"),
    pytest.param(
        {"recipe": "polaris-iceberg-spark-duckdb"},
        "the query engine is duckdb, not trino",
        id="duckdb-engine",
    ),
    pytest.param(
        {"recipe": "hive-delta-spark-trino"},
        "the table format is delta, not iceberg",
        id="delta-format",
    ),
    pytest.param(
        {"workload": {"schema": "financial", "loop": {}, "tm_operations": {"enabled": False}}},
        "workload.tm_operations.enabled is false",
        id="tm-operations-off",
    ),
    pytest.param(
        _pipeline(pre_benchmark_maintenance=False),
        "pipeline.pre_benchmark_maintenance is false",
        id="maintenance-off",
    ),
    pytest.param(
        {"architecture": {"pipeline": {"mode": "batch", "cycles": 3}}},
        "only when pipeline.mode is loop",
        id="loop-block-in-batch",
    ),
    pytest.param(
        {"architecture": {"pipeline": {"mode": "continuous"}}},
        "only when pipeline.mode is loop",
        id="loop-block-in-continuous",
    ),
    pytest.param(
        {"workload": {"schema": "financial", "loop": {"unknown_key": 1}}},
        "unknown_key",
        id="unknown-loop-key",
    ),
]


@pytest.mark.parametrize(("changes", "message"), REFUSALS)
def test_loop_config_refusals(changes, message):
    with pytest.raises(ValidationError, match=message):
        _loop(**changes)


def test_cycles_above_one_still_need_batch_or_loop():
    with pytest.raises(ValidationError, match="'batch' or 'loop'"):
        make_config(
            recipe=RECIPE,
            architecture={"pipeline": {"mode": "continuous", "cycles": 3}},
            workload={"schema": "financial"},
        )


@pytest.mark.parametrize("cycles", [3, 12, 45])
def test_loop_config_with_defaults_loads(cycles):
    cfg = _loop(**_pipeline(cycles=cycles))
    assert cfg.architecture.pipeline.mode is PipelineMode.LOOP
    assert cfg.architecture.pipeline.cycles == cycles
    assert cfg.architecture.workload.loop == LoopConfig()
    assert cfg.architecture.pipeline.mode.value == "loop"


def test_loop_mode_is_not_continuous():
    assert cfg_schema.is_continuous_mode(PipelineMode.LOOP) is False
    assert cfg_schema.is_continuous_mode("loop") is False


def test_loop_block_is_optional_in_loop_mode():
    cfg = make_config(
        recipe=RECIPE,
        architecture={"pipeline": {"mode": "loop", "cycles": 5}},
        workload={"schema": "financial"},
    )
    assert cfg.architecture.pipeline.mode is PipelineMode.LOOP


@pytest.mark.parametrize(
    ("mode", "accepted"),
    [("loop", True), ("continuous", True), ("batch", False)],
)
def test_investigator_sessions_run_mode(mode, accepted):
    cfg = _loop(
        architecture={"benchmark": {"investigator_sessions": 8}, **_pipeline()["architecture"]}
    )
    problem = investigator_sessions_problem(cfg.architecture, mode)
    if accepted:
        assert problem is None
    else:
        assert "the run is batch, not continuous or loop" in problem
        assert "or on an AML loop run" in problem


def test_investigator_sessions_in_a_loop_config_load():
    cfg = _loop(
        architecture={"benchmark": {"investigator_sessions": 8}, **_pipeline()["architecture"]}
    )
    assert investigator_sessions_problem(cfg.architecture) is None


@pytest.mark.parametrize(
    ("mode", "cycles", "has_loop"),
    [("batch", 3, False), ("continuous", 1, False), ("loop", 12, True)],
)
def test_parameters_id_carries_the_loop_config_only_for_loop(mode, cycles, has_loop):
    cfg = make_config(
        recipe=RECIPE,
        architecture={"pipeline": {"mode": mode, "cycles": cycles}},
        workload={"schema": "financial", **({"loop": {}} if has_loop else {})},
    )
    workload = experiment_inputs(cfg)["workload"]
    assert ("loop" in workload["parameters"]) is has_loop
    # Batch and continuous ids are the ones recorded before loop mode existed.
    assert (workload["parameters_id"] == "ace33c3eb57403c9") is not has_loop
    if has_loop:
        assert workload["parameters"]["loop"] == LoopConfig().model_dump(mode="json")


def test_loop_run_mode_names_the_loop_in_the_experiment():
    exp = experiment_inputs(_loop(), run_mode="loop")
    assert exp["mode"] == "loop"
    assert exp["run_mode"] == "loop"


@pytest.mark.parametrize("mode", ["batch", "loop"])
def test_loop_config_gets_batch_sizing(mode):
    """A loop config sizes, and reads its job and datagen settings, as batch."""
    cfg = make_config(
        recipe=RECIPE,
        architecture={"pipeline": {"mode": mode, "cycles": 3}},
        workload={"schema": "financial", **({"loop": {}} if mode == "loop" else {})},
    )
    assert _mode_of(cfg, None) == "batch"
    assert is_continuous(cfg) is False
    assert stage_key_applies("bronze-verify", cfg) is True
    assert peak_for_config(cfg) == peak_for_config(
        make_config(
            recipe=RECIPE,
            architecture={"pipeline": {"mode": "batch", "cycles": 3}},
            workload={"schema": "financial"},
        )
    )


@pytest.mark.parametrize(
    ("mode", "cycles", "text"),
    [("batch", 1, "batch"), ("continuous", 1, "continuous"), ("loop", 12, "loop (12 iterations)")],
)
def test_info_names_a_loop_runs_iterations(mode, cycles, text):
    from lakebench.cli import pipeline_mode_text

    pipeline = make_config(
        recipe=RECIPE,
        architecture={"pipeline": {"mode": mode, "cycles": cycles}},
        workload={"schema": "financial", **({"loop": {}} if mode == "loop" else {})},
    ).architecture.pipeline
    assert pipeline_mode_text(pipeline) == text


def test_plan_shows_the_loop_summary_line(tmp_path):
    import json

    import yaml
    from typer.testing import CliRunner

    from lakebench.cli import app

    path = tmp_path / "loop.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "loop-plan",
                "recipe": RECIPE,
                "architecture": {
                    "pipeline": {"mode": "loop", "cycles": 7},
                    "catalog": {"polaris": {"client_secret": "x"}},
                },
                "workload": {"schema": "financial", "loop": {}, "datagen": {"scale": 1}},
                "platform": {
                    "storage": {
                        "s3": {
                            "endpoint": "http://10.0.1.50:80",
                            "access_key": "a",
                            "secret_key": "b",
                        }
                    }
                },
            }
        )
    )
    runner = CliRunner()
    text = runner.invoke(app, ["plan", str(path), "--offline"])
    assert text.exit_code == 0, text.output
    assert "financial, loop (7 iterations), scale 1" in text.output
    doc = json.loads(runner.invoke(app, ["plan", str(path), "--json"]).stdout)
    plan = doc["data"]["plans"][0] if "plans" in doc["data"] else doc["data"]
    assert (plan["mode"], plan["iterations"]) == ("loop", 7)


# ---------------------------------------------------------------------------
# The [loop] events and the months they measure
# ---------------------------------------------------------------------------

TAG = (
    '{"event":"tag","stage":"tag","k":1,"table":"silver.transactions","snapshot_id":7,'
    '"committed_at":"2026-11-01T00:00:00","total_records":1200}'
)
PERIOD = '{"event":"period","stage":"tag","k":1,"min_ts":"2021-01-03T00:00:00","max_ts":"2022-04-09T10:00:00"}'
SKIP = '{"event":"skip","stage":"tag","k":1,"reason":"no new complete month"}'


def test_parse_loop_lines_reads_the_known_events_in_order():
    log = "\n".join(
        [
            "[lb] 2026-11-01T00:00:00 - Loop tag: iteration 1",
            f"[loop] {TAG}",
            "25/11/01 INFO SparkContext: unrelated line",
            f"2026-11-01 00:00:01 [loop] {PERIOD}",
            f"[loop] {SKIP}",
        ]
    )
    events = LR.parse_loop_lines(log, strict=True)
    assert [e["event"] for e in events] == ["tag", "period", "skip"]
    assert events[0]["total_records"] == 1200
    assert LR.parse_loop_lines(None) == []


@pytest.mark.parametrize(
    ("line", "problem"),
    [
        pytest.param(
            '[loop] {"event":"decision","stage":"train","k":2}', "unknown event", id="unknown"
        ),
        pytest.param("[loop] {not json", "is not JSON", id="not-json"),
        pytest.param('[loop] ["tag"]', "not an object with an event", id="not-an-object"),
        pytest.param('[loop] {"stage":"tag"}', "not an object with an event", id="no-event"),
    ],
)
def test_an_unknown_loop_line_fails_in_tests_and_warns_live(line, problem, caplog):
    with pytest.raises(LR.LoopEventError, match=problem):
        LR.parse_loop_lines(f"[loop] {TAG}\n{line}", strict=True)
    with caplog.at_level(logging.WARNING, logger=LR.logger.name):
        live = LR.parse_loop_lines(f"[loop] {TAG}\n{line}")
    assert [e["event"] for e in live] == ["tag"]
    assert problem in caplog.text


def periods_for(cycles: int, *, start: int = 15, step: int = 1, stalls=()) -> list[dict]:
    """``periods.json`` as a loop of *cycles* iterations writes it: the first
    transaction in 2021-01, and the newest in month ``start + k - 1`` after
    iteration k (one slice a month). An iteration in *stalls* adds a slice that
    stays inside the previous month."""
    out, month = [], start
    for k in range(1, cycles + 1):
        if k > 1 and k not in stalls:
            month += step
        out.append(
            {
                "k": k,
                "min_ts": "2021-01-03T00:00:00",
                "max_ts": f"{2021 + month // 12}-{month % 12 + 1:02d}-09T10:00:00",
            }
        )
    return out


def test_months_come_from_the_period_events_and_leave_out_the_partial_one():
    periods = periods_for(3)
    # Iteration 1: the newest transaction is in month 15 (2022-04), partial.
    complete = LR.complete_months(periods, 1)
    assert complete[0] == "2021-01" and complete[-1] == "2022-03"
    assert len(complete) == 15 and "2022-04" not in complete
    assert LR.month_index(periods, "2022-03") == 14
    assert LR.newly_complete(periods, 1) == complete
    assert LR.evaluation_month(periods, 1) == "2022-03"
    # Iteration 2 completes the month iteration 1 left partial.
    assert LR.newly_complete(periods, 2) == ["2022-04"]
    assert LR.complete_months(periods, 2)[-1] == "2022-04"
    assert LR.evaluation_month(periods, 2) == "2022-04"
    assert LR.month_index(periods, "2022-04") == 15


def test_an_iteration_whose_slice_stays_in_one_month_completes_none():
    periods = periods_for(4, stalls={3})
    assert LR.newly_complete(periods, 3) == []
    assert LR.evaluation_month(periods, 3) == LR.evaluation_month(periods, 2)
    assert LR.newly_complete(periods, 4) == ["2022-05"]
    # Asking for an iteration with no period entry is an error, not an empty answer.
    with pytest.raises(ValueError, match="no entry for iteration 5"):
        LR.newly_complete(periods, 5)


@pytest.mark.parametrize(
    ("periods", "model", "detect"),
    [
        pytest.param(periods_for(3), 2, 3, id="3-cycles"),
        pytest.param(periods_for(12), 2, 3, id="12-cycles"),
        pytest.param(periods_for(45), 2, 3, id="45-cycles"),
        # The slice of iteration 2 stays in month 15: no month is complete to
        # train on until iteration 3, and the first detection moves with it.
        pytest.param(periods_for(5, stalls={2}), 3, 4, id="stalled-at-2"),
        # The slice of iteration 3 completes no month: the model of iteration 2
        # is in production but has nothing to score until iteration 4.
        pytest.param(periods_for(5, stalls={3}), 2, 4, id="stalled-at-3"),
        # One iteration adds two months.
        pytest.param(periods_for(5, step=2), 2, 3, id="two-months-a-slice"),
        pytest.param(periods_for(2), 2, None, id="no-iteration-to-detect-in"),
        pytest.param(periods_for(1), None, None, id="no-iteration-to-train-in"),
    ],
)
def test_first_model_and_first_detect_iteration_follow_the_measured_months(periods, model, detect):
    assert LR.first_model_iteration(periods) == model
    assert LR.first_detect_iteration(periods) == detect


def _job(job_type, *, ok=True, seconds=10.0, error=None):
    return types.SimpleNamespace(
        job_type=job_type, success=ok, elapsed_seconds=seconds, error_message=error
    )


def test_the_iteration_record_holds_months_window_history_stages_and_status():
    periods = periods_for(2)
    events = [
        {"event": "tag", "k": 2, "table": "gold.alerts", "total_records": 5},
        {"event": "tag", "k": 2, "table": "silver.transactions", "total_records": 1300},
    ]
    window = {"start": "2026-11-01T00:00:00+00:00", "end": "2026-11-01T01:00:00+00:00"}
    rec = LR.build_iteration(
        2,
        [
            _job("bronze-verify", seconds=4),
            _job("silver-build", seconds=40.123),
            _job("gold-finalize", seconds=90),
            _job("loop-tag", seconds=7),
        ],
        events,
        {
            "datagen_seconds": 12.0,
            "gates": {"status": "pass", "seconds": 0.5, "reason": None},
            "periods": periods,
            "window": window,
        },
    )
    assert rec["k"] == 2
    assert rec["months"] == {"new": ["2022-04"], "complete": LR.complete_months(periods, 2)}
    assert rec["window"] == window
    assert rec["history_rows"] == 1300
    assert (rec["status"], rec["reason"]) == ("pass", None)
    # In the order an iteration runs them, each with its load class.
    assert list(rec["stages"]) == [
        "datagen",
        "bronze-verify",
        "silver-build",
        "gold-finalize",
        "gates",
        "tag",
    ]
    assert rec["stages"]["silver-build"] == {
        "status": "pass",
        "seconds": 40.12,
        "load_class": "business",
        "reason": None,
    }
    assert rec["stages"]["gates"]["load_class"] == "measurement"


def test_a_stage_that_was_not_built_or_run_is_absent_from_the_record():
    rec = LR.build_iteration(1, [_job("silver-build")], [], {})
    assert list(rec["stages"]) == ["silver-build"]
    # Nothing measured is None, not a stand-in.
    assert (rec["months"], rec["window"], rec["history_rows"]) == (None, None, None)


def test_an_iteration_without_a_new_complete_month_says_so():
    periods = periods_for(3, stalls={3})
    rec = LR.build_iteration(3, [], [], {"periods": periods})
    assert rec["months"]["new"] == []
    assert rec["months"]["reason"] == "no new complete month"
    assert rec["months"]["complete"] == LR.complete_months(periods, 3)


def test_a_failing_stage_fails_the_iteration_with_its_reason():
    rec = LR.build_iteration(
        1,
        [_job("gold-finalize"), _job("loop-tag", ok=False, error="loop tag failed: no rows")],
        [],
        {"gates": {"status": "pass", "seconds": 1.0, "reason": None}},
    )
    assert rec["status"] == "fail"
    assert rec["reason"] == "loop tag failed: no rows"
    # A skip event marks its own stage skipped; it never fails the iteration.
    skipped = LR.build_iteration(
        3,
        [],
        [{"event": "skip", "stage": "tag", "k": 3, "reason": "no new complete month"}],
        {},
    )
    assert skipped["stages"]["tag"]["status"] == "skipped"
    assert skipped["stages"]["tag"]["reason"] == "no new complete month"
    assert skipped["status"] == "pass"
    with pytest.raises(ValueError, match="unknown stage"):
        LR.build_iteration(1, [], [{"event": "skip", "stage": "train", "k": 1}], {})


def test_cycle_record_serialises_its_loop_block_only_when_it_has_one():
    plain = CycleMetrics(cycle_index=0).to_dict()
    assert "loop" not in plain
    looped = CycleMetrics(cycle_index=0, loop={"k": 1, "status": "pass"}).to_dict()
    assert looped["loop"] == {"k": 1, "status": "pass"}
    from lakebench.metrics.storage import _deserialize_cycles

    assert _deserialize_cycles([looped])[0].loop == {"k": 1, "status": "pass"}
    assert _deserialize_cycles([plain])[0].loop == {}


# ---------------------------------------------------------------------------
# Tag names, shared by the CLI and the loop's Spark apps
# ---------------------------------------------------------------------------


def _digest(run: str) -> str:
    return hashlib.sha256(run.encode()).hexdigest()[:8]


@pytest.mark.parametrize(
    ("run", "k", "slug"),
    [
        pytest.param("run-20261101-000000-abc123", 1, "run_20261101_000000_abc123", id="plain"),
        pytest.param("Run.ID/X-1 y", 12, "run_id_x_1_y", id="lowercased-and-replaced"),
        pytest.param("r" * 120, 3, "r" * 96, id="cut-at-96"),
    ],
)
def test_tag_name_spelling(load_script, run, k, slug):
    common = load_script("loop_common")
    name = common.tag_name(k, run)
    assert name == f"lbl_{slug}_{_digest(run)}_c{k}"
    assert name.startswith("lbl_")
    assert set(name) <= set("abcdefghijklmnopqrstuvwxyz0123456789_")
    # Run ids that spell alike once replaced stay apart by the hash of the raw id.
    assert common.tag_name(k, run + "-") != common.tag_name(k, run + "_")
    # The CLI's prefix is the one the apps use.
    from lakebench.spark.scripts.loop_common import tag_prefix

    assert tag_prefix(run) + str(k) == name


def test_tag_name_pins_one_value(load_script):
    name = load_script("loop_common").tag_name(2, "run-20261101-000000-abc123")
    assert name == "lbl_run_20261101_000000_abc123_6ca897c6_c2"


# ---------------------------------------------------------------------------
# The loop's Spark apps as job types
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("job", "script"),
    [
        pytest.param("LOOP_TAG", "loop_tag.py", id="tag"),
        pytest.param("LOOP_CLEANUP", "loop_cleanup.py", id="cleanup"),
    ],
)
@pytest.mark.parametrize("observability", [False, True])
def test_a_loop_app_runs_its_script_small_and_counts_storage_bytes(job, script, observability):
    from lakebench.modules.pipeline_engines.spark.job import JobType, SparkJobManager
    from tests.fixtures.spark_helpers import _mock_k8s

    cfg = _loop(observability={"enabled": observability})
    spec = SparkJobManager(cfg, _mock_k8s())._build_manifest(getattr(JobType, job))["spec"]
    assert spec["mainApplicationFile"] == f"local:///opt/spark/scripts/{script}"
    # A driver and two small executors, whatever the scale.
    assert spec["executor"]["instances"] == 2
    assert spec["driver"]["cores"] == 2
    # With the exporter off the app still counts the executors' storage bytes.
    schemes = spec["sparkConf"]["spark.executor.metrics.fileSystemSchemes"]
    assert schemes == "file,s3a,s3"


def test_the_batch_apps_do_not_get_the_storage_schemes_without_the_exporter():
    from lakebench.modules.pipeline_engines.spark.job import JobType, SparkJobManager
    from tests.fixtures.spark_helpers import _mock_k8s

    cfg = _loop(observability={"enabled": False})
    spec = SparkJobManager(cfg, _mock_k8s())._build_manifest(JobType.GOLD_FINALIZE)["spec"]
    assert "spark.executor.metrics.fileSystemSchemes" not in spec["sparkConf"]


@pytest.mark.parametrize(
    ("mode", "iterations", "bronze_gb", "expected"),
    [
        ("loop", 3, 18.0, 1.0),
        ("batch", 3, 18.0, 0.3),
        ("loop", 3, 9.0, 0.5),
    ],
)
def test_scale_ratio_counts_the_slices_a_loop_run_loaded(mode, iterations, bronze_gb, expected):
    """A loop run loads 15 + N of its 60 slices, so its bronze is judged against
    that share of the corpus; any other mode against the whole of it."""
    pb = PipelineBenchmark(
        run_id="r",
        deployment_name="d",
        pipeline_mode=mode,
        start_time=utc_now(),
        stages=[
            StageMetrics(
                stage_name="bronze", stage_type="batch", engine="spark", input_size_gb=bronze_gb
            )
        ],
        cycles=[CycleMetrics(cycle_index=i) for i in range(1, iterations + 1)],
        config_snapshot={"approx_bronze_gb": 60.0},
    )
    pb.compute_aggregates()
    assert pb.scale_ratio == pytest.approx(expected)


# ---------------------------------------------------------------------------
# Period close: investigate, reproduce, the system block and the four curves
# ---------------------------------------------------------------------------

GIB = 1024**3
RUN = "run-20261101-000000-abc123"
LOOP_EXCLUDED = "ML loop (<gold>/_ml_loop/)"


def _spark_job(job_type, seconds, cpu=None, **extra):
    return types.SimpleNamespace(
        job_type=job_type,
        success=True,
        elapsed_seconds=seconds,
        error_message=None,
        cpu_seconds_requested=cpu,
        executor_count=extra.get("executors", 2),
        input_size_gb=extra.get("input_gb", 0.0),
        output_size_gb=extra.get("output_gb", 0.0),
    )


def _storage_record(*, silver_gib=2.0, loop_bytes=5e9):
    return {
        "policy": "m2",
        "engine": "trino",
        "tables": [
            {"table": "bronze.manifest", "layer": "bronze", "metadata_bytes": 100.0},
            {"table": "silver.transactions", "layer": "silver", "metadata_bytes": 300.0},
            {"table": "gold.alerts", "layer": "gold", "metadata_bytes": 600.0},
            {"table": "gold.cases", "layer": "gold", "not_measured": "no location"},
        ],
        "layers": {
            "bronze": {"physical_bytes": 1e6, "current_bytes": 1e6},
            "silver": {"physical_bytes": silver_gib * GIB * 3, "current_bytes": silver_gib * GIB},
            "gold": {"physical_bytes": 1e7, "current_bytes": 1e7},
        },
        "excluded": {LOOP_EXCLUDED: loop_bytes, "datagen markers (_corpus/)": 10.0},
    }


def _investigators_record(p50s=(1.5, 0.25, 4.0, 0.5), *, run=8):
    names = ("IQ1_customer_360", "IQ2_case_history", "IQ3_counterparty_two_hop", "IQ4_aging_cases")
    return {
        "sessions_requested": 8,
        "sessions_run": run,
        "status": "pass",
        "latency": {
            n: {"p50_s": p, "p95_s": None if p is None else p * 2, "n": run, "failed": 0}
            for n, p in zip(names, p50s, strict=True)
        },
    }


def _sources(**over):
    base = {
        "datagen_seconds": 999.0,
        "gates": {"status": "pass", "seconds": 0.5, "reason": None},
        "periods": periods_for(2),
        "window": {"start": "2026-11-01T00:00:00+00:00", "end": "2026-11-01T01:00:00+00:00"},
        "investigators": _investigators_record(),
        "maintenance": {"maintenance_s": 40.0, "outcomes": [{"kind": "expire", "succeeded": 20}]},
        "storage": _storage_record(),
        "table_health": {"silver_data_file_count": 16, "silver_snapshot_count": 3},
        "reproduce": {"reproduce_s": 1.25, "rows": 31, "status": "pass"},
        "platform": {"pods": [{"pod_name": "trino-0", "component": "trino-coordinator"}]},
    }
    base.update(over)
    return base


def _jobs():
    return [
        _spark_job("bronze-verify", 4.0, cpu=100.0, input_gb=2.0),
        _spark_job("silver-build", 40.0, cpu=800.0, output_gb=1.0),
        _spark_job("gold-finalize", 90.0, cpu=2000.0),
        _spark_job("loop-tag", 7.0, cpu=50.0),
    ]


def _events(history_rows=2_000_000):
    return [{"event": "tag", "k": 2, "table": "silver.transactions", "total_records": history_rows}]


def _iteration(k=2, jobs=None, events=None, **over):
    return LR.build_iteration(
        k,
        _jobs() if jobs is None else jobs,
        _events() if events is None else events,
        _sources(**over),
    )


def test_normalisation_leaves_out_datagen_the_measurement_stages_and_the_loop_prefix():
    system = _iteration()["system"]
    spark = system["spark"]
    # Business Spark stages only: not datagen (999 s), not the gates (0.5 s).
    assert spark["business_seconds"] == 4 + 40 + 90 + 7
    assert spark["business_core_seconds"] == 100 + 800 + 2000 + 50
    assert spark["measurement_seconds"] == 0.5
    assert set(spark["by_stage"]) == {"bronze-verify", "silver-build", "gold-finalize", "tag"}
    assert spark["by_stage"]["silver-build"] == {
        "seconds": 40.0,
        "cpu_seconds_requested": 800.0,
        "executors": 2,
        "input_gb": 0.0,
        "output_gb": 1.0,
        "load_class": "business",
    }
    norm = system["normalised"]
    # Per million rows of the silver history at the iteration's tag.
    assert norm["business_seconds_per_mrow"] == pytest.approx(141 / 2.0)
    assert norm["business_core_seconds_per_mrow"] == pytest.approx(2950 / 2.0)
    # The loop's own prefix is reported raw and is in no normaliser: the
    # divisor is silver's current bytes alone.
    storage = system["storage"]
    assert storage["loop_storage_bytes"] == 5e9
    assert storage["tags_live"] == 2
    assert storage["label"] == "full-copy retention under rebuild-per-period"
    assert storage["layers"]["silver"]["current_bytes"] == 2 * GIB


def test_the_excluded_label_is_the_one_the_storage_measurement_writes():
    from lakebench.metrics import storage_multiple as sm

    assert sm._excluded_label("gold", "_ml_loop/runs/x/periods.json", "", "") == LOOP_EXCLUDED
    assert LR.ML_LOOP_EXCLUDED == LOOP_EXCLUDED


def test_metadata_and_maintenance_are_per_gib_of_silver_current_data():
    norm = _iteration()["system"]["normalised"]
    # (100 + 300 + 600) metadata bytes over the tables that report them.
    assert norm["metadata_bytes_per_gb"] == pytest.approx(1000 / 2.0)
    assert norm["maintenance_s_per_gb"] == pytest.approx(40.0 / 2.0)
    assert _iteration()["system"]["maintenance"]["maintenance_s"] == 40.0


def test_the_slowest_investigator_query_is_the_curve():
    system = _iteration()["system"]
    assert system["investigator_p50_s"] == 4.0
    assert system["investigators"]["sessions_run"] == 8
    # A query with no successful sample has no p50 and is not the maximum.
    rec = _investigators_record((None, None, 2.0, None))
    assert _iteration(investigators=rec)["system"]["investigator_p50_s"] == 2.0


def test_a_source_that_returned_nothing_is_unknown_with_its_reason_and_the_iteration_passes():
    bare = LR.build_iteration(2, _jobs(), _events(), {"periods": periods_for(2)})
    assert (bare["status"], bare["reason"]) == ("pass", None)
    system = bare["system"]
    for name in (
        "investigators",
        "storage",
        "table_health",
        "maintenance",
        "reproduce",
        "platform",
    ):
        assert system[name]["status"] == "unknown", name
        assert "not measured" in system[name]["reason"], name
    # What cannot be computed is None, never a stand-in.
    assert system["investigator_p50_s"] is None
    assert system["normalised"]["metadata_bytes_per_gb"] is None
    assert system["normalised"]["maintenance_s_per_gb"] is None
    # A source that says why it has nothing keeps its own reason.
    said = _iteration(
        investigators={"unknown": "investigator sessions not requested"},
        platform={"absent": "observability off"},
        reproduce={"skipped": "no iteration old enough"},
        storage={"not_measured": "measurement failed: OSError", "note": "n"},
    )
    system = said["system"]
    assert system["investigators"] == {
        "status": "unknown",
        "reason": "investigator sessions not requested",
    }
    assert system["platform"] == {"absent": "observability off"}
    assert system["reproduce"] == {"skipped": "no iteration old enough"}
    assert system["storage"] == {"status": "unknown", "reason": "measurement failed: OSError"}
    assert said["status"] == "pass"


def test_a_reproduce_that_fails_sits_beside_a_passing_iteration():
    rec = _iteration(reproduce={"reproduce_s": 0.4, "rows": 0, "status": "fail"})
    assert rec["system"]["reproduce"]["status"] == "fail"
    assert (rec["status"], rec["reason"]) == ("pass", None)


def test_no_history_rows_leaves_the_per_million_rows_series_unmeasured():
    rec = _iteration(events=[])
    assert rec["history_rows"] is None
    assert rec["system"]["normalised"]["business_seconds_per_mrow"] is None
    assert rec["system"]["spark"]["business_seconds"] == 141.0


def _series(values):
    """Iterations whose five headline series are *values*[name] by iteration."""
    out = []
    for i in range(len(next(iter(values.values())))):
        out.append(
            {
                "k": i + 1,
                "system": {
                    "spark": {"business_seconds": values["business_seconds"][i]},
                    "normalised": {
                        "business_seconds_per_mrow": values["business_seconds_per_mrow"][i],
                        "maintenance_s_per_gb": values["maintenance_s_per_gb"][i],
                        "metadata_bytes_per_gb": values["metadata_bytes_per_gb"][i],
                    },
                    "investigator_p50_s": values["investigator_p50_s"][i],
                },
            }
        )
    return out


FLAT = [1.0, 1.0, 1.0, 1.0]


def test_the_summary_slope_and_growth_leave_out_the_first_iteration():
    # Iteration 1 carries the starting history: 100 against 10, 12, 14, 16.
    rising = [100.0, 10.0, 12.0, 14.0, 16.0]
    summary = LR.loop_summary(
        _series(
            {
                "business_seconds_per_mrow": rising,
                "business_seconds": [v * 2 for v in rising],
                "investigator_p50_s": [1.0] * 5,
                "maintenance_s_per_gb": [3.0] * 5,
                "metadata_bytes_per_gb": [5.0, 6.0, 7.0, 8.0, 9.0],
            }
        )
    )
    s = summary["business_seconds_per_mrow"]
    assert s["per_iteration"] == rising
    assert (s["first"], s["last"]) == (10.0, 16.0)
    assert s["slope"] == pytest.approx(2.0)
    assert s["growth"] == pytest.approx(1.6)
    assert summary["business_seconds"]["slope"] == pytest.approx(4.0)
    assert summary["metadata_bytes_per_gb"]["slope"] == pytest.approx(1.0)
    assert summary["investigator_p50_s"]["slope"] == pytest.approx(0.0)
    assert summary["investigator_p50_s"]["growth"] == pytest.approx(1.0)


def test_growth_is_null_when_the_first_value_is_zero_and_unknowns_are_skipped():
    values = {
        "business_seconds_per_mrow": [9.0, 0.0, 2.0, 4.0],
        "business_seconds": [1.0, None, 2.0, 3.0],
        "investigator_p50_s": [None] * 4,
        "maintenance_s_per_gb": FLAT,
        "metadata_bytes_per_gb": FLAT,
    }
    summary = LR.loop_summary(_series(values))
    zero = summary["business_seconds_per_mrow"]
    assert zero["growth"] is None and zero["slope"] == pytest.approx(2.0)
    assert zero["first"] == 0.0 and zero["last"] == 4.0
    gap = summary["business_seconds"]
    assert gap["per_iteration"] == [1.0, None, 2.0, 3.0]
    assert (gap["first"], gap["last"], gap["growth"]) == (2.0, 3.0, 1.5)
    none = summary["investigator_p50_s"]
    assert (none["first"], none["last"], none["growth"], none["slope"]) == (None,) * 4
    assert none["per_iteration"] == [None] * 4


def test_the_summary_holds_the_five_headline_series_and_no_secondary_value():
    iterations = [_iteration(k=k) for k in (1, 2, 3)]
    summary = LR.loop_summary(iterations)
    assert set(summary) == {
        "business_seconds_per_mrow",
        "business_seconds",
        "investigator_p50_s",
        "maintenance_s_per_gb",
        "metadata_bytes_per_gb",
    }
    for series in summary.values():
        assert set(series) == {"first", "last", "growth", "slope", "per_iteration"}
    # The secondary values are in the record, not in the summary.
    record = iterations[0]["system"]
    assert "business_core_seconds_per_mrow" in record["normalised"]
    assert "reproduce" in record and "table_health" in record
    assert "business_core_seconds_per_mrow" not in json.dumps(summary)
    assert "reproduce" not in json.dumps(summary)
    assert LR.loop_summary([]) == {}


def test_the_five_registry_ids_resolve_to_the_last_iterations_value():
    from lakebench.metrics import metric_registry as reg

    iterations = [
        _iteration(k=1, maintenance={"maintenance_s": 10.0, "outcomes": []}),
        _iteration(k=2, maintenance={"maintenance_s": 20.0, "outcomes": []}),
        _iteration(
            k=3,
            maintenance={"maintenance_s": 60.0, "outcomes": []},
            investigators=_investigators_record((9.0, 1.0, 1.0, 1.0)),
        ),
    ]
    expected = {
        "loop_business_seconds_per_mrow": 141 / 2.0,
        "loop_business_seconds": 141.0,
        "loop_investigator_p50_seconds": 9.0,
        "loop_maintenance_seconds_per_gb": 30.0,
        "loop_metadata_bytes_per_gb": 500.0,
    }
    assert set(LR.HEADLINE_IDS) == set(expected)
    for metric_id, value in expected.items():
        meta = reg.lookup(metric_id, "loop")
        assert meta is not None and meta.modes == frozenset({"loop"}), metric_id
        assert (meta.direction, meta.band) == ("lower", "performance"), metric_id
        assert LR.headline_value(metric_id, iterations) == pytest.approx(value), metric_id
    assert LR.headline_value("loop_business_seconds", []) is None
    with pytest.raises(KeyError):
        LR.headline_value("composite_qph", iterations)


# --- the loop table ------------------------------------------------------------


def _cycle(k, history=2_000_000, **over):
    from lakebench.metrics.collector import JobMetrics

    gold = JobMetrics(
        job_name="lakebench-gold-finalize",
        job_type="gold-finalize",
        start_time=utc_now(),
        end_time=utc_now(),
        elapsed_seconds=90.0,
        success=True,
        alerts_by_rule={"W1": 1000, "W2": 234},
        tm_ops={"funnel": {"escalated": 77}, "alerts_by_disposition": {"pending_l1": 12}},
    )
    return CycleMetrics(
        cycle_index=k - 1, jobs=[gold], loop=_iteration(k=k, events=_events(history), **over)
    )


def test_the_loop_table_prints_the_headline_columns_then_the_business_ones():
    from lakebench.cli import _loop as loop_cli

    cycles = [
        _cycle(1, history=1_300_000),
        _cycle(2, maintenance={"unknown": "no maintenance engine pod was found"}),
    ]
    assert loop_cli.loop_table_lines(cycles) == [
        "iter  month    rows M  s/Mrow  biz s  inv p50  maint s/GB   meta/GB | alerts  ML  escal  pending  model",
        "   1  2022-04     1.3   108.5    141     4.00       20.00     500 B |   1234   -     77       12      -",
        "   2  2022-05     2.0    70.5    141     4.00           -     500 B |   1234   -     77       12      -",
    ]


def test_a_loop_table_row_with_nothing_measured_prints_dashes():
    from lakebench.cli import _loop as loop_cli

    bare = CycleMetrics(
        cycle_index=0, loop=LR.build_iteration(1, [], [], {"periods": periods_for(1)})
    )
    [_, row] = loop_cli.loop_table_lines([bare])
    cells = row.replace("|", " ").split()
    assert cells == ["1", "2022-04", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-"]


# --- investigate and reproduce -------------------------------------------------


def _sessions_loop(sessions=8):
    return _loop(
        architecture={
            "benchmark": {"investigator_sessions": sessions},
            **_pipeline()["architecture"],
        }
    )


def test_investigate_calls_run_sessions_with_the_count_and_keeps_its_record(monkeypatch):
    from datetime import datetime

    from lakebench.benchmark import investigator_sessions as ins
    from lakebench.cli import _loop as loop_cli

    seen: dict = {}

    class Runner:
        def __init__(self, cfg, tm_run_id=None):
            seen["tm_run_id"] = tm_run_id

    record = _investigators_record()

    def run_sessions(runner, requested, baseline, *, now, remaining_s):
        seen.update(runner=runner, requested=requested, baseline=baseline, remaining_s=remaining_s)
        seen["now"] = now()
        return record

    monkeypatch.setattr("lakebench.benchmark.BenchmarkRunner", Runner)
    monkeypatch.setattr(ins, "run_sessions", run_sessions)
    assert loop_cli.investigate(_sessions_loop(8), RUN) is record
    # The count is the config's; the base run id lets the queries see every
    # iteration's cases; there is no baseline round; the window gives each of
    # the four queries its full timeout.
    assert (seen["requested"], seen["baseline"], seen["tm_run_id"]) == (8, {}, RUN)
    assert isinstance(seen["runner"], Runner)
    assert seen["remaining_s"] == 4 * (ins.MAX_QUERY_TIMEOUT_S + ins.CLEANUP_MARGIN_S)
    assert isinstance(seen["now"], datetime)


def test_investigate_is_skipped_with_its_reason_when_sessions_are_not_requested(monkeypatch):
    from lakebench.benchmark import investigator_sessions as ins
    from lakebench.cli import _loop as loop_cli

    def boom(*args, **kwargs):
        raise AssertionError("no sessions are requested")

    monkeypatch.setattr(ins, "run_sessions", boom)
    monkeypatch.setattr("lakebench.benchmark.BenchmarkRunner", boom)
    got = loop_cli.investigate(_loop(), RUN)
    assert got == {"unknown": "investigator sessions not requested"}
    # Unknown in the record, and the iteration does not fail on it.
    system = LR.build_iteration(2, [], [], {"investigators": got})["system"]
    assert system["investigators"] == {
        "status": "unknown",
        "reason": "investigator sessions not requested",
    }


def test_investigate_that_raises_is_unknown_not_a_failure(monkeypatch):
    from lakebench.benchmark import investigator_sessions as ins
    from lakebench.cli import _loop as loop_cli

    def run_sessions(*args, **kwargs):
        raise RuntimeError("engine gone")

    monkeypatch.setattr("lakebench.benchmark.BenchmarkRunner", lambda cfg, tm_run_id=None: None)
    monkeypatch.setattr(ins, "run_sessions", run_sessions)
    got = loop_cli.investigate(_sessions_loop(), RUN)
    assert got == {"unknown": "investigator sessions failed: engine gone"}


class _Engine:
    """A fake ``run_tsv``: the reproduce statement answers with the payments it
    read at the tag it names (``rows``, by tag), or raises for a tag in *gone*."""

    def __init__(self, rows=None, gone=()):
        self.rows = rows or {}
        self.gone = set(gone)
        self.sql: list[str] = []

    def run_tsv(self, sql, timeout):
        self.sql.append(sql)
        tags = set(re.findall(r"FOR VERSION AS OF '(\w+)'", sql))
        assert len(tags) == 1, "alerts and payments are read at one tag"
        tag = tags.pop()
        if tag in self.gone:
            raise RuntimeError(f"Tag {tag} does not exist")
        return [[str(self.rows.get(tag, 31))]]


def _tag(k, run=RUN):
    from lakebench.spark.scripts.loop_common import tag_prefix

    return f"{tag_prefix(run)}{k}"


@pytest.mark.parametrize(("k", "tag_of"), [(3, 1), (4, 2), (12, 10)])
def test_reproduce_reads_the_alerts_and_their_payments_at_the_tag_two_iterations_back(k, tag_of):
    from lakebench.cli import _loop as loop_cli

    cfg = _loop()
    engine = _Engine()
    got = loop_cli.reproduce(cfg, RUN, k, engine.run_tsv, "lakehouse")
    [sql] = engine.sql
    assert loop_cli.REPRODUCE_LAG == 2
    # Both tables are read FOR VERSION AS OF the tag of iteration k - 2, and
    # no other tag.
    assert re.findall(r"FOR VERSION AS OF '(\w+)'", sql) == [_tag(tag_of)] * 2
    assert f"lakehouse.{cfg.architecture.tables.gold_alerts} FOR VERSION AS OF" in sql
    assert f"lakehouse.{cfg.architecture.tables.silver} FOR VERSION AS OF" in sql
    # Twenty alerts, chosen by a hash of the seed and the alert's own values:
    # never alert_id, a uuid that changes from run to run.
    assert re.search(r"LIMIT 20\b", sql)
    assert re.search(r"ORDER BY xxhash64\(.*'7'.*rule_id.*entity_id.*alert_ts", sql, re.S)
    assert "ORDER BY alert_id" not in sql and "alert_id" not in sql
    assert got["status"] == "pass" and got["rows"] == 31 and got["reproduce_s"] >= 0


@pytest.mark.parametrize("k", [1, 2])
def test_reproduce_is_skipped_before_an_iteration_is_old_enough(k):
    from lakebench.cli import _loop as loop_cli

    engine = _Engine()
    got = loop_cli.reproduce(_loop(), RUN, k, engine.run_tsv, "lakehouse")
    assert got == {"skipped": "no iteration old enough"}
    assert engine.sql == []


@pytest.mark.parametrize(
    ("engine", "reason"),
    [
        pytest.param(_Engine(rows={_tag(1): 0}), "no payments", id="zero-rows"),
        pytest.param(_Engine(gone={_tag(1)}), "does not exist", id="tag-gone"),
    ],
)
def test_a_reproduce_that_reads_nothing_is_fail_with_a_reason_never_a_raise(engine, reason):
    from lakebench.cli import _loop as loop_cli

    got = loop_cli.reproduce(_loop(), RUN, 3, engine.run_tsv, "lakehouse")
    assert got["status"] == "fail" and reason in got["reason"]
    assert got["rows"] == 0
    # Beside the verdict: the iteration that holds it still passes.
    rec = _iteration(reproduce=got)
    assert (rec["status"], rec["system"]["reproduce"]["status"]) == ("pass", "fail")


@pytest.mark.parametrize(
    ("last", "run"),
    [
        pytest.param(_investigators_record(run=5), 5, id="last-iteration-ran-five"),
        pytest.param({"unknown": "investigator sessions not requested"}, 0, id="none-ran"),
        pytest.param(None, 0, id="not-recorded"),
    ],
)
def test_a_loop_runs_investigator_identity_is_the_last_iterations_session_count(last, run):
    from lakebench.metrics import comparability as cmp
    from lakebench.metrics.experiment import _investigators

    metrics = types.SimpleNamespace(
        cycles=[
            CycleMetrics(
                cycle_index=0, loop=_iteration(k=1, investigators=_investigators_record())
            ),
            CycleMetrics(cycle_index=1, loop=_iteration(k=2, investigators=last)),
        ],
        continuous=None,
    )
    block = _investigators(metrics, {"investigator_sessions": 8}, "loop")
    assert block == {"requested": 8, "run": run}
    # The identity key reads it: a loop whose sessions did not run is not
    # like-for-like with one whose sessions did.
    assert cmp.optional_keys({"investigators": block})["investigator sessions"] == run
    assert _investigators(metrics, {}, "loop") is None
    # A loop that recorded no iteration ran no sessions.
    empty = types.SimpleNamespace(cycles=[], continuous=None)
    assert _investigators(empty, {"investigator_sessions": 8}, "loop") == {"requested": 8, "run": 0}


def test_the_loop_table_is_printed_as_plain_lines_and_nothing_for_a_run_without_iterations():
    from lakebench.cli import _loop as loop_cli

    printed: list[tuple[str, dict]] = []
    console = types.SimpleNamespace(print=lambda text="", **kw: printed.append((text, kw)))
    loop_cli.print_loop_table(console, types.SimpleNamespace(cycles=[]))
    assert printed == []
    loop_cli.print_loop_table(console, types.SimpleNamespace(cycles=[_cycle(1)]))
    table = [(t, kw) for t, kw in printed if kw]
    # No markup (a bracket in a cell is text) and no wrapping at the terminal width.
    assert [t for t, _ in table] == loop_cli.loop_table_lines([_cycle(1)])
    assert all(kw == {"markup": False, "highlight": False, "soft_wrap": True} for _, kw in table)
