"""Helpers shared by the exit-code scenario modules."""

from __future__ import annotations

from pathlib import Path

from typer.testing import CliRunner

from lakebench import exit_codes
from lakebench.cli import app


def _runner() -> CliRunner:
    # init writes the S3 keys as ${VAR} references; the scenarios that load
    # its output need them set, as a user who followed init's "next" would.
    return CliRunner(
        env={"LAKEBENCH_S3_ACCESS_KEY": "placeholder", "LAKEBENCH_S3_SECRET_KEY": "placeholder"}
    )


def _stderr(result) -> str:
    try:
        return result.stderr
    except ValueError:  # Click < 8.2 without mix_stderr=False
        return result.output


def _result(component: str, status: str, message: str = "", **details):
    from lakebench.deploy.engine import DeploymentResult, DeploymentStatus

    return DeploymentResult(component, DeploymentStatus(status), message, details=details)


_REFUSED = {exit_codes.REFUSAL_DETAIL: "deploy.identity_foreign"}
_FOLLOWS = {exit_codes.FOLLOWS_REFUSAL_DETAIL: True}


def _init_config(tmp_path) -> Path:
    init = _runner().invoke(app, ["init", "--output", str(tmp_path / "c.yaml")])
    assert init.exit_code == 0, init.output
    return tmp_path / "c.yaml"


def _fake_s3(monkeypatch, *, info=None, init_error=None):
    from tests.fixtures import datagen_timeout_helpers as dg

    monkeypatch.setattr(dg._FakeS3, "instances", [])
    monkeypatch.setattr(dg._FakeS3, "store", {})
    monkeypatch.setattr(dg._FakeS3, "_next_info", info)
    monkeypatch.setattr(dg._FakeS3, "_next_init_error", init_error)
    monkeypatch.setattr("lakebench.s3.S3Client", dg._FakeS3)
    return dg
