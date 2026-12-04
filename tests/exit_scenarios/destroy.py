"""Scenarios for destroy, deploy state and nameless-directory refusals."""

from __future__ import annotations

from pathlib import Path

from lakebench import exit_codes
from lakebench.cli import app
from tests.exit_scenarios.common import _REFUSED, _init_config, _result, _runner

ROOT = Path(__file__).resolve().parents[2]


def _destroy_with(monkeypatch, results):
    from unittest.mock import MagicMock

    engine = MagicMock()
    engine.destroy_all.return_value = results
    monkeypatch.setattr("lakebench.deploy.DeploymentEngine", lambda *a, **k: engine)
    fixture = ROOT / "tests" / "fixtures" / "v14user.yaml"
    return _runner().invoke(app, ["destroy", str(fixture), "--force"])


def _scenario_destroy_redeployed(monkeypatch, tmp_path):
    msg = (
        "Destroy NOT completed: namespace v14user is now a newer deployment with "
        "the same name (a redeploy); it was left alone"
    )
    flag = {exit_codes.REFUSAL_DETAIL: "destroy.redeployed"}
    return _destroy_with(monkeypatch, [_result("namespace", "failed", msg, **flag)])


def _scenario_destroy_unverified_cluster(monkeypatch, tmp_path):
    msg = (
        "Destroy NOT completed: this cluster has no fingerprint, so buckets with a "
        "cluster stamp are kept: v14user-bronze"
    )
    flag = {exit_codes.REFUSAL_DETAIL: "destroy.unverified_cluster"}
    return _destroy_with(monkeypatch, [_result("s3-buckets", "failed", msg, **flag)])


def _scenario_lease_held(monkeypatch, tmp_path):
    msg = (
        "another lakebench process holds the cluster lock (h@u@sha); wait for it, or "
        "run `lakebench admin release-lock` once its lease has expired."
    )
    flag = {exit_codes.REFUSAL_DETAIL: "lease.held"}
    return _destroy_with(monkeypatch, [_result("spark-operator-watch", "failed", msg, **flag)])


def _scenario_context_changed(monkeypatch, tmp_path):
    from lakebench.k8s.target import ContextConflictError

    def conflict(*a, **k):
        raise ContextConflictError("one cluster context per process: A is active, refusing B")

    monkeypatch.setattr("lakebench.deploy.DeploymentEngine", conflict)
    (tmp_path / "c.yaml").write_text("name: x\n")
    return _runner().invoke(app, ["destroy", str(tmp_path / "c.yaml"), "--yes"])


def _scenario_destroy_namespace_terminating(monkeypatch, tmp_path):
    from lakebench.deploy.engine import DeploymentResult, DeploymentStatus

    pending = DeploymentResult(
        "namespace",
        DeploymentStatus.SKIPPED,
        "Namespace v14user is still terminating after 600s",
        details={"still_terminating": True},
    )
    return _destroy_with(monkeypatch, [_result("postgres", "success", "removed"), pending])


def _scenario_deploy_identity_foreign(monkeypatch, tmp_path):
    from unittest.mock import MagicMock

    import lakebench.cli._deploy as deploy_mod
    from tests.fixtures import deploy_state_helpers as t

    cfg = _init_config(tmp_path)
    # deploy reads the namespace to reconcile its recorded nonces first.
    monkeypatch.setattr("kubernetes.client.CoreV1Api", lambda *a, **k: t.FakeCore())
    monkeypatch.setattr(deploy_mod, "_preflight_check", lambda cfg: None)
    monkeypatch.setattr(deploy_mod, "check_datagen_scale", lambda cfg: None)
    engine = MagicMock()
    engine.deploy_all.return_value = [
        _result(
            "namespace",
            "failed",
            "Namespace ownership refused: namespace 'x' is owned by another lakebench deployment",
            **_REFUSED,
        )
    ]
    monkeypatch.setattr("lakebench.deploy.DeploymentEngine", lambda *a, **k: engine)
    return _runner().invoke(app, ["deploy", str(cfg), "--yes"])


def _scenario_deploy_existing_namespace(monkeypatch, tmp_path):
    """`deploy --require-new` reports the engine's refusal of an existing
    namespace as exit 3, naming the path."""
    import lakebench.cli._deploy as deploy_mod
    from tests.fixtures import deploy_state_helpers as t

    cfg = _init_config(tmp_path)
    monkeypatch.setattr("kubernetes.client.CoreV1Api", lambda *a, **k: t.FakeCore())
    monkeypatch.setattr(deploy_mod, "_preflight_check", lambda cfg: None)
    monkeypatch.setattr(deploy_mod, "check_datagen_scale", lambda cfg: None)

    class Engine:
        def __init__(self, cfg, require_new=False, **kw):
            self.require_new = require_new
            self.deploy_nonce = None

        def deploy_all(self, **kw):
            assert self.require_new
            # The real refusal the namespace step returns under require_new.
            from lakebench.deploy.engine import DeploymentEngine

            return [DeploymentEngine._existing_refusal(self, "namespace", "namespace x", 0.0)]

    monkeypatch.setattr("lakebench.deploy.DeploymentEngine", Engine)
    return _runner().invoke(app, ["deploy", str(cfg), "--yes", "--require-new"])


def _nameless_destroy(monkeypatch, tmp_path, setup, argv_extra=()):
    """`destroy --force` on a nameless config against a fake namespace."""
    import lakebench.cli._nameless as nameless
    from tests.fixtures import deploy_state_helpers as t

    core = t.FakeCore()
    monkeypatch.setattr(nameless, "_core_v1_factory", lambda cfg: lambda: core)
    monkeypatch.setattr(nameless, "_bucket_owned_factory", lambda cfg: lambda b: False)
    cfg = t._nameless(tmp_path)
    setup(t, core, cfg)
    return _runner().invoke(app, ["destroy", str(cfg), "--force", *argv_extra])


def _nameless_status(monkeypatch, tmp_path, setup):
    """`status` on a nameless config with no v1.6 state (a suggested name)."""
    import lakebench.cli._nameless as nameless
    from lakebench.config import deploy_state as ds
    from tests.fixtures import deploy_state_helpers as t

    core = t.FakeCore()
    monkeypatch.setattr(nameless, "_core_v1_factory", lambda cfg: lambda: core)
    monkeypatch.setattr(ds, "suggested_name", lambda *a, **k: t.NAME)
    cfg = t._nameless(tmp_path)
    setup(t, core, cfg)
    return _runner().invoke(app, ["status", str(cfg)])


def _scenario_nameless_ambiguous(monkeypatch, tmp_path):
    def setup(t, core, cfg):
        t._nameless(tmp_path, "b.yaml")

    return _nameless_status(monkeypatch, tmp_path, setup)


def _scenario_nameless_nonce_mismatch(monkeypatch, tmp_path):
    def setup(t, core, cfg):
        t._v16_namespace(core, nonce="foreign")
        t._v17_state(cfg, [("mine", "confirmed")])

    return _nameless_destroy(monkeypatch, tmp_path, setup, ["--name", "lb-x"])


def _scenario_nameless_copied_dir(monkeypatch, tmp_path):
    def setup(t, core, cfg):
        t._v16_namespace(core, nonce="n1")
        t._v17_state(cfg, [("n1", "confirmed")], config_dir="/elsewhere")

    return _nameless_destroy(monkeypatch, tmp_path, setup, ["--name", "lb-x"])


def _scenario_nameless_moved(monkeypatch, tmp_path):
    def setup(t, core, cfg):
        t._v16_namespace(core, nonce="n1")
        t._v17_state(cfg, [("n1", "confirmed")], moved_to="/new/home")

    return _nameless_destroy(monkeypatch, tmp_path, setup, ["--name", "lb-x"])


def _scenario_nameless_name_required(monkeypatch, tmp_path):
    # The suggested name happens to name a live namespace: no v1.7 state
    # proves it, so status refuses without --name.
    def setup(t, core, cfg):
        t._v16_namespace(core)

    return _nameless_status(monkeypatch, tmp_path, setup)


def _scenario_nameless_stamp_mismatch(monkeypatch, tmp_path):
    def setup(t, core, cfg):
        t._legacy_state(tmp_path)
        core.add("lb-x", **{t.ANNOTATION_DEPLOYMENT_NAME: "lb-other"})

    return _nameless_destroy(monkeypatch, tmp_path, setup, ["--name", "lb-x"])


def _scenario_nameless_v17_state_elsewhere(monkeypatch, tmp_path):
    def setup(t, core, cfg):
        t._legacy_state(tmp_path)
        t._v16_namespace(core, **{t.ANNOTATION_STATE_SCHEMA: "lb-state/1"})

    return _nameless_destroy(monkeypatch, tmp_path, setup, ["--name", "lb-x"])


def _scenario_nameless_namespace_missing(monkeypatch, tmp_path):
    def setup(t, core, cfg):
        t._legacy_state(tmp_path)

    return _nameless_destroy(monkeypatch, tmp_path, setup, ["--name", "lb-x"])


def _scenario_nameless_namespace_unreadable(monkeypatch, tmp_path):
    def setup(t, core, cfg):
        t._legacy_state(tmp_path)
        core.fail_reads = True

    return _nameless_destroy(monkeypatch, tmp_path, setup, ["--name", "lb-x"])


def _scenario_deploy_state_unrecordable(monkeypatch, tmp_path):
    import lakebench.cli._deploy as deploy_mod
    from lakebench.config import deploy_state as ds
    from tests.fixtures import deploy_state_helpers as t

    core = t.FakeCore()
    monkeypatch.setattr("kubernetes.client.CoreV1Api", lambda *a, **k: core)
    monkeypatch.setattr(deploy_mod, "_preflight_check", lambda cfg: None)
    monkeypatch.setattr(deploy_mod, "check_datagen_scale", lambda cfg: None)

    class Engine:
        def __init__(self, cfg, dry_run=False, **kw):
            self.results = []

        def deploy_all(self, **kw):  # pragma: no cover -- must not be reached
            raise AssertionError("deploy_all after a failed state write")

    monkeypatch.setattr("lakebench.deploy.DeploymentEngine", Engine)

    def no_write(path, state):
        raise OSError("read-only file system")

    monkeypatch.setattr(ds, "write_state", no_write)
    cfg = t._named(tmp_path)
    return _runner().invoke(app, ["deploy", str(cfg), "--yes"])


def _scenario_deploy_state_copied(monkeypatch, tmp_path):
    import lakebench.cli._deploy as deploy_mod
    from tests.fixtures import deploy_state_helpers as t

    core = t.FakeCore()
    monkeypatch.setattr("kubernetes.client.CoreV1Api", lambda *a, **k: core)
    monkeypatch.setattr(deploy_mod, "_preflight_check", lambda cfg: None)
    monkeypatch.setattr(deploy_mod, "check_datagen_scale", lambda cfg: None)

    class Engine:
        def __init__(self, cfg, dry_run=False, **kw):
            self.results = []

        def deploy_all(self, **kw):  # pragma: no cover -- must not be reached
            raise AssertionError("deploy_all from a copied directory")

    monkeypatch.setattr("lakebench.deploy.DeploymentEngine", Engine)
    cfg = t._named(tmp_path)
    t._v17_state(cfg, [("n1", "confirmed")], config_dir="/elsewhere")
    return _runner().invoke(app, ["deploy", str(cfg), "--yes"])


def _scenario_destroy_incarnation_mismatch(monkeypatch, tmp_path):
    from lakebench.deploy import DeploymentResult, DeploymentStatus

    class Engine:
        def __init__(self, cfg, **kw):
            pass

        def destroy_all(self, **kw):
            assert kw["expected_incarnation"] == "u1#n1"
            return [
                DeploymentResult(
                    component="ownership-check",
                    status=DeploymentStatus.FAILED,
                    message="Destroy NOT started: namespace lb-x is not the deployment "
                    "this command checked. Nothing was changed.",
                    details={"incarnation_mismatch": True},
                )
            ]

    monkeypatch.setattr("lakebench.deploy.DeploymentEngine", Engine)

    def setup(t, core, cfg):
        t._v16_namespace(core, nonce="n1")
        t._v17_state(cfg, [("n1", "confirmed")])

    return _nameless_destroy(monkeypatch, tmp_path, setup, ["--name", "lb-x"])
