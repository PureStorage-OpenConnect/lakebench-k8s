"""Scenarios for run: corpus, generate and datagen paths."""

from __future__ import annotations

import json

from lakebench.cli import app
from lakebench.deploy.datagen import stop_previous_datagen as _real_stop_previous_datagen
from tests.exit_scenarios.common import _fake_s3, _runner

_RUN_GENERATE = ["--skip-preflight", "--skip-benchmark", "--skip-maintenance"]


def _scenario_run_bronze_nonempty(monkeypatch, tmp_path):
    from lakebench.s3.client import BucketInfo

    dg = _fake_s3(monkeypatch, info=BucketInfo(name="b", exists=True, object_count=9, size_bytes=9))
    dg._stub_full_run(monkeypatch)
    # A bucket this deployment cannot prove it owns: the gate's unowned row.
    monkeypatch.setattr("lakebench.deploy.datagen.deployment_may_empty", lambda *a, **k: False)
    cfg = dg._write_cfg(tmp_path)
    return _runner().invoke(app, ["run", str(cfg), *_RUN_GENERATE, "--yes"])


def _scenario_generate_multi_cycle(monkeypatch, tmp_path):
    dg = _fake_s3(monkeypatch)
    cfg = dg._write_cfg(tmp_path, architecture="{pipeline: {mode: batch, cycles: 3}}")
    return _runner().invoke(app, ["generate", str(cfg), "--yes"])


def _scenario_run_series_mismatch(monkeypatch, tmp_path):

    dg = _fake_s3(monkeypatch)
    dg._stub_full_run(monkeypatch)
    # The marker of a generate that never finished (no cycle complete).
    dg._FakeS3.store[("a4-datagen-bronze", "customer/interactions/_corpus/series.json")] = (
        json.dumps(
            {"format": 1, "schema": "customer360", "cycles_total": 1, "cycles_complete": []}
        ).encode()
    )
    cfg = dg._write_cfg(tmp_path)
    return _runner().invoke(app, ["run", str(cfg), "--skip-generate", "--skip-preflight", "--yes"])


def _scenario_run_no_corpus(monkeypatch, tmp_path):
    """A run that reuses bronze on a deployment where nothing was generated
    (live: it went on to a bronze-verify crash and a "crashed" verdict)."""
    import lakebench.deploy.corpus as corpus

    real = corpus.bronze_holds_data
    dg = _fake_s3(monkeypatch)  # an empty bronze
    dg._stub_full_run(monkeypatch)
    monkeypatch.setattr(corpus, "bronze_holds_data", real)
    cfg = dg._write_cfg(tmp_path)
    return _runner().invoke(app, ["run", str(cfg), "--skip-generate", "--skip-preflight", "--yes"])


def _scenario_run_s3_unreadable(monkeypatch, tmp_path):
    """A run that reuses bronze cannot read its series marker: exit 4 before
    anything is deployed or submitted."""
    dg = _fake_s3(monkeypatch, init_error="endpoint unreachable")
    stubs = dg._stub_full_run(monkeypatch)
    res = _runner().invoke(
        app, ["run", str(dg._write_cfg(tmp_path)), "--skip-generate", "--skip-preflight", "--yes"]
    )
    stubs["job_manager"].submit_job.assert_not_called()
    return res


def _scenario_datagen_pods_live(monkeypatch, tmp_path):
    dg = _fake_s3(monkeypatch)  # an empty bronze prefix: the gate proceeds
    dg._stub_run_deps(monkeypatch)
    # The deployer deletes the earlier Job, but one of its pods never stops.
    from lakebench.deploy import datagen as _datagen

    monkeypatch.setattr(
        _datagen.DatagenDeployer,
        "_build_datagen_context",
        lambda self: {"datagen_path_prefix": "customer/interactions"},
    )
    from unittest.mock import MagicMock

    import kubernetes.client as _kc

    monkeypatch.setattr(_datagen, "stop_previous_datagen", _real_stop_previous_datagen)
    monkeypatch.setattr(_kc, "BatchV1Api", MagicMock)  # the Job delete succeeds
    monkeypatch.setattr(_datagen, "live_datagen_pods", lambda ns: ["lakebench-datagen-0-old"])
    monkeypatch.setattr(_datagen, "DATAGEN_POD_STOP_WAIT_S", 0.0)
    cfg = dg._write_cfg(tmp_path)
    return _runner().invoke(app, ["generate", str(cfg), "--yes"])


def _scenario_s3_unreachable(monkeypatch, tmp_path):
    dg = _fake_s3(monkeypatch, init_error="endpoint unreachable")
    dg._stub_run_deps(monkeypatch)
    cfg = dg._write_cfg(tmp_path)
    return _runner().invoke(app, ["generate", str(cfg), "--yes"])


def _scenario_run_datagen_timeout(monkeypatch, tmp_path):
    import time as _time

    dg = _fake_s3(monkeypatch)
    dg._stub_full_run(monkeypatch)
    monkeypatch.setattr("lakebench.deploy.DatagenDeployer", dg._FakeDatagenDeployer)
    clock = {"t": 1_000.0}
    monkeypatch.setattr(_time, "time", lambda: clock["t"])

    def _sleep(seconds: float) -> None:
        clock["t"] += max(float(seconds), 0.001)

    monkeypatch.setattr(_time, "sleep", _sleep)
    cfg = dg._write_cfg(tmp_path)
    return _runner().invoke(app, ["run", str(cfg), *_RUN_GENERATE, "--timeout", "60", "--yes"])


_CLUSTER_RUN_FLAGS = ["--skip-preflight", "--skip-generate", "--skip-benchmark", "--yes"]


def _scenario_run_operator_not_ready(monkeypatch, tmp_path):
    """The finally block re-raises the run's code; it must keep 4, not 1."""
    from unittest.mock import MagicMock

    dg = _fake_s3(monkeypatch)  # the finally block measures bucket sizes
    stubs = dg._stub_full_run(monkeypatch)
    stubs["op"].check_status.return_value = MagicMock(
        ready=False, installed=True, version="2.5.1", message="controller down"
    )
    return _runner().invoke(app, ["run", str(dg._write_cfg(tmp_path)), *_CLUSTER_RUN_FLAGS])


def _scenario_run_step_failed(monkeypatch, tmp_path):
    dg = _fake_s3(monkeypatch)
    stubs = dg._stub_full_run(monkeypatch)
    stubs["job_manager"].deploy_scripts_configmap.return_value = False
    return _runner().invoke(app, ["run", str(dg._write_cfg(tmp_path)), *_CLUSTER_RUN_FLAGS])
