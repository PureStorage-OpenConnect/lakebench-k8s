"""Scenarios for run: prerequisites, capacity, plan and run outcomes."""

from __future__ import annotations

from types import SimpleNamespace

from lakebench.cli import app
from tests.exit_scenarios.common import _init_config, _runner


def _scenario_run_prereq_failed(monkeypatch, tmp_path):

    report = SimpleNamespace(checks=[], all_passed=False)
    monkeypatch.setattr("lakebench.cli._prerequisites.run_prerequisites", lambda *a, **k: report)
    return _runner().invoke(app, ["run", str(_init_config(tmp_path))])


def _capacity_run(monkeypatch, tmp_path, found):
    """``run`` whose preflight is the real capacity check on a fake reading."""
    from unittest import mock

    from lakebench.cli import _prerequisites as pre

    k8s = mock.MagicMock()
    k8s.get_free_capacity.return_value = found

    def run_prerequisites(cfg, **kw):
        with mock.patch("lakebench.k8s.get_k8s_client", return_value=k8s):
            return pre.PrereqReport(checks=[pre._check_cluster_capacity(cfg, **kw)])

    monkeypatch.setattr("lakebench.cli._prerequisites.run_prerequisites", run_prerequisites)
    return _runner().invoke(app, ["run", str(_init_config(tmp_path))])


def _scenario_capacity_unknown(monkeypatch, tmp_path):
    from lakebench.k8s.client import CapacityUnknown

    return _capacity_run(
        monkeypatch, tmp_path, CapacityUnknown("listing nodes failed (403 Forbidden)")
    )


def _scenario_capacity_shortfall(monkeypatch, tmp_path):
    from lakebench.k8s.client import ClusterCapacity, FreeCapacity

    gib = 1024**3
    small = ClusterCapacity(8_000, 32 * gib, 1, 8_000, 32 * gib)
    return _capacity_run(monkeypatch, tmp_path, FreeCapacity(small, small, ((8_000, 32 * gib),)))


def _plan_online(monkeypatch, tmp_path, **status_by_id):
    """``plan`` online against a fake cluster whose prerequisites report
    *status_by_id* (others ok) and whose capacity check passes."""
    from unittest import mock

    from lakebench.cli import _prerequisites as pre
    from lakebench.deploy.prereqs import PREREQS, PrereqOutcome, PrereqResult, PrereqStatus

    k8s = mock.MagicMock()
    k8s.test_connectivity.return_value = (True, "ok")
    k8s.get_cluster_capacity.return_value = None
    monkeypatch.setattr("lakebench.k8s.get_k8s_client", lambda **kw: k8s)
    outcomes = [
        PrereqOutcome(p, PrereqResult(PrereqStatus(status_by_id.get(p.id, "ok")), p.id))
        for p in PREREQS
    ]
    monkeypatch.setattr("lakebench.deploy.prereqs.run_prereqs", lambda cfg: outcomes)
    monkeypatch.setattr(
        pre, "_check_cluster_capacity", lambda cfg, **kw: pre.PrereqResult("cc", True, "ok")
    )
    return _runner().invoke(app, ["plan", str(_init_config(tmp_path))])


def _scenario_plan_ok(monkeypatch, tmp_path):
    return _plan_online(monkeypatch, tmp_path)


def _scenario_plan_missing_storage_class(monkeypatch, tmp_path):
    return _plan_online(monkeypatch, tmp_path, **{"scratch-storage-class": "fail"})


def _scenario_run_namespace_missing_no_yes(monkeypatch, tmp_path):

    from tests.fixtures import datagen_timeout_helpers as dg

    stubs = dg._stub_full_run(monkeypatch)
    stubs["k8s"].namespace_exists.return_value = False
    report = SimpleNamespace(checks=[], all_passed=True)
    monkeypatch.setattr("lakebench.cli._prerequisites.run_prerequisites", lambda *a, **k: report)
    return _runner().invoke(app, ["run", str(dg._write_cfg(tmp_path))])


def _local_run(monkeypatch, tmp_path, success: bool):

    import lakebench.cli._local as local
    import lakebench.cli._run as run_mod

    stack = SimpleNamespace()
    monkeypatch.setattr(local, "check_local_supported", lambda *a, **k: None)
    monkeypatch.setattr(local, "deploy_local", lambda *a, **k: stack)
    monkeypatch.setattr(
        local,
        "run_local",
        lambda *a, **k: SimpleNamespace(success=success, stages=[], elapsed_seconds=1.0),
    )
    monkeypatch.setattr(local, "print_local_summary", lambda *a, **k: None)
    # Recording needs a real stack; the pass path stubs it, since a run with
    # no jobs recorded fails the verdict.
    monkeypatch.setattr(run_mod, "_record_local_jobs", lambda *a, **k: None)
    monkeypatch.setattr(run_mod, "_save_local_metrics", lambda *a, **k: None)
    return _runner().invoke(
        app,
        [
            "run",
            str(_init_config(tmp_path)),
            "--local",
            "--skip-generate",
            "--skip-benchmark",
            "--yes",
        ],
    )


def _scenario_run_pass(monkeypatch, tmp_path):
    return _local_run(monkeypatch, tmp_path, success=True)


def _scenario_run_verdict_failed(monkeypatch, tmp_path):
    return _local_run(monkeypatch, tmp_path, success=False)


def _scenario_run_interrupted(monkeypatch, tmp_path):
    """The run harness's batch run, with Ctrl-C while silver-build runs."""
    import dataclasses

    from tests.harness.run_harness import SCENARIOS as RUN_SCENARIOS
    from tests.harness.run_harness import invoke_scenario

    scenario = dataclasses.replace(
        RUN_SCENARIOS["batch_c360"], interrupt=("silver-build", "SIGINT")
    )
    return invoke_scenario(scenario, tmp_path, monkeypatch)[0]


def _scenario_run_namespace_gone(monkeypatch, tmp_path):
    """The run harness's continuous run, its namespace deleted at second 95."""
    import dataclasses

    from tests.harness.run_harness import SCENARIOS as RUN_SCENARIOS
    from tests.harness.run_harness import invoke_scenario

    scenario = dataclasses.replace(
        RUN_SCENARIOS["continuous_c360"], events=((95.0, "namespace_gone"),)
    )
    return invoke_scenario(scenario, tmp_path, monkeypatch)[0]


def _scenario_run_args(monkeypatch, tmp_path):
    """--force-reset on a batch run: refused before any cluster call."""
    cfg = _init_config(tmp_path)
    return _runner().invoke(app, ["run", str(cfg), "--force-reset", "--yes"])


def _series_scenario(monkeypatch, tmp_path, after_first=None, **changes):
    """The run harness's batch run as a three-repetition series over a
    two-object bronze; *after_first* changes the fake cluster after
    repetition 1."""
    import dataclasses

    import lakebench.cli._series as series_mod
    from tests.harness import run_harness

    box = []
    real_install = run_harness.install_fakes

    def install(mp, rec, scenario):
        rec.bronze_objects = {
            "customer/interactions/part-0.parquet": (10, "a"),
            "customer/interactions/part-1.parquet": (10, "b"),
        }
        box.append(rec)
        return real_install(mp, rec, scenario)

    monkeypatch.setattr(run_harness, "install_fakes", install)
    real_call = series_mod._call
    n = [0]

    def call(*a, **k):
        code = real_call(*a, **k)
        n[0] += 1
        if n[0] == 1 and after_first:
            after_first(box[0])
        return code

    monkeypatch.setattr(series_mod, "_call", call)
    scenario = dataclasses.replace(
        run_harness.SCENARIOS["batch_c360"],
        argv=["--skip-generate", "--yes", "--repeat", "3"],
        **changes,
    )
    return run_harness.invoke_scenario(scenario, tmp_path, monkeypatch)[0]


def _scenario_repeat_no_verified_corpus(monkeypatch, tmp_path):
    return _series_scenario(monkeypatch, tmp_path, failing=("bronze-verify",))


def _scenario_series_corpus_changed(monkeypatch, tmp_path):
    def rewrite(rec):
        rec.bronze_objects["customer/interactions/part-1.parquet"] = (10, "b2")

    return _series_scenario(monkeypatch, tmp_path, after_first=rewrite)


def _scenario_run_protected_corpus(monkeypatch, tmp_path):
    """A config naming the (test) evaluation seed and role, with looks open
    so it loads: run refuses it before any cluster call."""
    from tests.fixtures import protected_corpus as pc

    pc.use_heldout(monkeypatch)
    cfg = pc.financial_config(tmp_path / "c.yaml", seed=pc.EV, role="evaluation")
    return _runner().invoke(app, ["run", str(cfg), "--yes"])
