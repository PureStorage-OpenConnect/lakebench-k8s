"""Scenarios for status, stop, logs and the dependency-set check."""

from __future__ import annotations

from types import SimpleNamespace

from lakebench.cli import app
from lakebench.deps.runtime import load_handle as _real_load_handle
from tests.exit_scenarios.common import _runner


def _ops_cluster(monkeypatch, tmp_path):
    """The cluster fakes of tests/test_cli_cluster_ops.py on the real commands."""
    import lakebench.cli as cli
    from tests.fixtures import cli_cluster_ops_helpers as co

    state = SimpleNamespace(
        k8s=co.FakeK8s(),
        core=co.FakeCore(),
        apps=co.FakeApps(),
        batch=co.FakeBatch(),
        custom=co.FakeCustom(),
    )
    monkeypatch.setattr(cli, "get_k8s_client", lambda **_k: state.k8s)
    monkeypatch.setattr("kubernetes.client.CoreV1Api", lambda: state.core)
    monkeypatch.setattr("kubernetes.client.AppsV1Api", lambda: state.apps)
    monkeypatch.setattr("kubernetes.client.BatchV1Api", lambda: state.batch)
    monkeypatch.setattr("kubernetes.client.CustomObjectsApi", lambda: state.custom)
    state.config = co._config(tmp_path)
    state.co = co
    return state


def _scenario_status_ok(monkeypatch, tmp_path):
    st = _ops_cluster(monkeypatch, tmp_path)
    st.apps.objects = dict(st.co._TRINO_HIVE)
    return _runner().invoke(app, ["status", str(st.config)])


def _scenario_status_drift(monkeypatch, tmp_path):
    st = _ops_cluster(monkeypatch, tmp_path)
    st.apps.objects = dict(st.co._TRINO_HIVE, **{"lakebench-trino-worker": (1, 2)})
    return _runner().invoke(app, ["status", str(st.config)])


def _scenario_status_namespace_missing(monkeypatch, tmp_path):
    st = _ops_cluster(monkeypatch, tmp_path)
    st.core.ns_exists = False
    return _runner().invoke(app, ["status", str(st.config)])


def _scenario_stop_api_error(monkeypatch, tmp_path):
    from kubernetes.client.rest import ApiException

    st = _ops_cluster(monkeypatch, tmp_path)
    st.custom.apps = ["lakebench-gold-refresh"]
    st.custom.delete_errors = {
        "lakebench-gold-refresh": ApiException(status=403, reason="Forbidden")
    }
    return _runner().invoke(app, ["stop", str(st.config)])


def _scenario_logs_no_pod(monkeypatch, tmp_path):
    st = _ops_cluster(monkeypatch, tmp_path)
    return _runner().invoke(app, ["logs", str(st.config), "silver-build"])


def _scenario_k8s_api_error(monkeypatch, tmp_path):
    from kubernetes.client.rest import ApiException

    st = _ops_cluster(monkeypatch, tmp_path)
    st.core.list_error = ApiException(status=403, reason="Forbidden")
    return _runner().invoke(app, ["logs", str(st.config), "trino"])


def _deps_cluster(monkeypatch, *, annotation: str | None, manifest: dict | None):
    """`run` up to its dependency-set check, against a namespace whose
    annotation and lb-deps-manifest ConfigMap are given; the real check."""
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from kubernetes.client.rest import ApiException

    from lakebench.deps import runtime
    from tests.fixtures import datagen_timeout_helpers as dg

    dg._stub_full_run(monkeypatch)
    monkeypatch.setattr(runtime, "load_handle", _real_load_handle)
    core = MagicMock()
    anns = {"lakebench.deployment/deps-set": annotation} if annotation else {}
    core.read_namespace.return_value = SimpleNamespace(metadata=SimpleNamespace(annotations=anns))

    def read_cm(name, ns):
        if name == "lb-deps-manifest" and manifest is not None:
            import json

            return SimpleNamespace(data={"manifest.json": json.dumps(manifest)})
        raise ApiException(status=404)

    core.read_namespaced_config_map.side_effect = read_cm
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[])
    monkeypatch.setattr("kubernetes.client.CoreV1Api", lambda *a, **k: core)
    return dg


def _scenario_run_deps_missing(monkeypatch, tmp_path):
    dg = _deps_cluster(monkeypatch, annotation=None, manifest=None)
    return _runner().invoke(app, ["run", str(dg._write_cfg(tmp_path)), "--skip-preflight"])


def _scenario_run_deps_stale(monkeypatch, tmp_path):
    dg = _deps_cluster(monkeypatch, annotation="p" * 64, manifest={"request_sha256": "x" * 64})
    return _runner().invoke(app, ["run", str(dg._write_cfg(tmp_path)), "--skip-preflight"])


def _scenario_run_deps_mismatch(monkeypatch, tmp_path):
    from lakebench.config import load_config
    from lakebench.deps.request import select_request
    from tests.fixtures.deps_manifest_helpers import fake_shown

    dg = _deps_cluster(monkeypatch, annotation=None, manifest=None)
    cfg_path = dg._write_cfg(tmp_path)
    shown = fake_shown(select_request(load_config(cfg_path)))
    _deps_cluster(monkeypatch, annotation="0" * 64, manifest=shown)  # another pinset
    return _runner().invoke(app, ["run", str(cfg_path), "--skip-preflight"])
