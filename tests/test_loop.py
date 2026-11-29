"""Loop mode: the config it accepts and refuses, and that every existing
mode site treats it as a multi-cycle batch run until it has its own code."""

from __future__ import annotations

import hashlib
import logging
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
