"""Loop mode: the config it accepts and refuses, and that every existing
mode site treats it as a multi-cycle batch run until it has its own code."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from lakebench.config import schema as cfg_schema
from lakebench.config.autosizer import is_continuous
from lakebench.config.schema import LoopConfig, PipelineMode, investigator_sessions_problem
from lakebench.config.sizing import _mode_of, peak_for_config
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
