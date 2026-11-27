"""Scenarios for the top-level handler, config, init and prompt paths."""

from __future__ import annotations

from types import SimpleNamespace

from lakebench.cli import app
from tests.exit_scenarios.common import _init_config, _runner


def _scenario_version_ok(monkeypatch, tmp_path):
    return _runner().invoke(app, ["version"])


def _scenario_click_usage(monkeypatch, tmp_path):
    return _runner().invoke(app, ["deploy", "--no-such-flag"])


def _scenario_unhandled_exception(monkeypatch, tmp_path):
    import lakebench.cli as cli

    def explode(*_a, **_k):
        raise RuntimeError("unexpected [/tmp] failure")

    monkeypatch.setattr(cli, "load_config", explode)
    (tmp_path / "c.yaml").write_text("name: x\n")
    return _runner().invoke(app, ["status", str(tmp_path / "c.yaml")])


def _scenario_confirm_non_tty(monkeypatch, tmp_path):
    import lakebench.cli._deploy as deploy_mod

    runner = _runner()
    init = runner.invoke(app, ["init", "--output", str(tmp_path / "c.yaml")])
    assert init.exit_code == 0, init.output
    # Stop before any cluster call: the prompt is the first thing left.
    monkeypatch.setattr(deploy_mod, "_preflight_check", lambda cfg: None)
    monkeypatch.setattr(deploy_mod, "check_datagen_scale", lambda cfg: None)
    return runner.invoke(app, ["deploy", str(tmp_path / "c.yaml")], input="")


def _scenario_financial_k8s_unreachable(monkeypatch, tmp_path):

    import lakebench.cli._financial as fin
    import lakebench.k8s as k8s_mod
    from lakebench.k8s import K8sConnectionError

    cfg = SimpleNamespace(
        platform=SimpleNamespace(kubernetes=SimpleNamespace(context=None)),
        get_namespace=lambda: "ns-x",
    )
    monkeypatch.setattr(fin, "_load_config", lambda path, verb="financial": cfg)

    def unreachable(**_k):
        raise K8sConnectionError("connection refused")

    monkeypatch.setattr(k8s_mod, "get_k8s_client", unreachable)
    (tmp_path / "c.yaml").write_text("name: x\n")
    argv = ["financial", "reference-score", str(tmp_path / "c.yaml"), "--manifest", "s3://m"]
    return _runner().invoke(app, [*argv, "--output-prefix", "s3://o"])


def _scenario_sigint(monkeypatch, tmp_path):
    import lakebench.cli as cli

    def interrupt(*_a, **_k):
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "load_config", interrupt)
    (tmp_path / "c.yaml").write_text("name: x\n")
    return _runner().invoke(app, ["status", str(tmp_path / "c.yaml")])


def _scenario_config_upgrade_refused(monkeypatch, tmp_path):
    (tmp_path / "c.yaml").write_text("name: x\n")
    return _runner().invoke(app, ["config", "upgrade", str(tmp_path / "c.yaml")])


def _scenario_config_validation(monkeypatch, tmp_path):
    (tmp_path / "c.yaml").write_text("name: x\nplatform: 5\n")
    return _runner().invoke(app, ["info", str(tmp_path / "c.yaml")])


def _scenario_config_name_required(monkeypatch, tmp_path):
    (tmp_path / "c.yaml").write_text("recipe: hive-iceberg-spark-trino\n")
    return _runner().invoke(app, ["deploy", str(tmp_path / "c.yaml"), "--yes"])


def _scenario_config_unsupported(monkeypatch, tmp_path):
    monkeypatch.setattr("lakebench.cli._run._run_local_mode", lambda *a, **k: None)
    cfg = _init_config(tmp_path)
    return _runner().invoke(app, ["run", str(cfg), "--local", "--continuous"])


def _scenario_cli_bad_argument(monkeypatch, tmp_path):
    return _runner().invoke(app, ["config", "recipes", "no-such-recipe"])


def _scenario_k8s_unreachable(monkeypatch, tmp_path):
    import lakebench.cli as cli
    from lakebench.k8s import K8sConnectionError

    def unreachable(**_k):
        raise K8sConnectionError("connection refused")

    monkeypatch.setattr(cli, "get_k8s_client", unreachable)
    return _runner().invoke(app, ["status", str(_init_config(tmp_path))])


def _scenario_confirm_declined(monkeypatch, tmp_path):
    cfg = _init_config(tmp_path)
    return _runner().invoke(app, ["clean", "silver", str(cfg)], input="n\n")


def _scenario_alias_refused(monkeypatch, tmp_path):
    return _runner().invoke(app, ["clean", "bronze", str(tmp_path / "secret-name.yaml")])
