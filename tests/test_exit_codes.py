"""One exit-code enum, a top-level handler, a generated table.

The expected code values below are copied by hand from the documented table
(docs/exit-codes.md), not from ``lakebench.exit_codes``, so a renumbering in
the module fails here.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
import typer

from lakebench import exit_codes
from lakebench.cli import _exit as cli_exit
from lakebench.exit_codes import (
    ExitCode,
    Incomplete,
    LakebenchError,
    PrerequisiteError,
    SafetyRefusal,
)
from tests.exit_scenarios.cli import (
    _scenario_alias_refused,
    _scenario_cli_bad_argument,
    _scenario_click_usage,
    _scenario_config_name_required,
    _scenario_config_unsupported,
    _scenario_config_upgrade_refused,
    _scenario_config_validation,
    _scenario_confirm_declined,
    _scenario_confirm_non_tty,
    _scenario_financial_k8s_unreachable,
    _scenario_k8s_unreachable,
    _scenario_sigint,
    _scenario_unhandled_exception,
    _scenario_version_ok,
)
from tests.exit_scenarios.cluster_ops import (
    _scenario_k8s_api_error,
    _scenario_logs_no_pod,
    _scenario_run_deps_mismatch,
    _scenario_run_deps_missing,
    _scenario_run_deps_stale,
    _scenario_status_drift,
    _scenario_status_namespace_missing,
    _scenario_status_ok,
    _scenario_stop_api_error,
)
from tests.exit_scenarios.common import _FOLLOWS, _REFUSED, _result, _runner, _stderr
from tests.exit_scenarios.destroy import (
    _destroy_with,
    _scenario_context_changed,
    _scenario_deploy_existing_namespace,
    _scenario_deploy_identity_foreign,
    _scenario_deploy_state_copied,
    _scenario_deploy_state_unrecordable,
    _scenario_destroy_incarnation_mismatch,
    _scenario_destroy_namespace_terminating,
    _scenario_destroy_redeployed,
    _scenario_destroy_unverified_cluster,
    _scenario_lease_held,
    _scenario_nameless_ambiguous,
    _scenario_nameless_copied_dir,
    _scenario_nameless_moved,
    _scenario_nameless_name_required,
    _scenario_nameless_namespace_missing,
    _scenario_nameless_namespace_unreadable,
    _scenario_nameless_nonce_mismatch,
    _scenario_nameless_stamp_mismatch,
    _scenario_nameless_v17_state_elsewhere,
)
from tests.exit_scenarios.run_corpus import (
    _scenario_datagen_pods_live,
    _scenario_generate_multi_cycle,
    _scenario_run_bronze_nonempty,
    _scenario_run_datagen_timeout,
    _scenario_run_no_corpus,
    _scenario_run_operator_not_ready,
    _scenario_run_s3_unreadable,
    _scenario_run_series_mismatch,
    _scenario_run_step_failed,
    _scenario_s3_unreachable,
)
from tests.exit_scenarios.run_flow import (
    _scenario_capacity_shortfall,
    _scenario_capacity_unknown,
    _scenario_plan_missing_storage_class,
    _scenario_plan_ok,
    _scenario_repeat_no_verified_corpus,
    _scenario_run_args,
    _scenario_run_interrupted,
    _scenario_run_namespace_gone,
    _scenario_run_namespace_missing_no_yes,
    _scenario_run_pass,
    _scenario_run_prereq_failed,
    _scenario_run_protected_corpus,
    _scenario_run_verdict_failed,
    _scenario_series_corpus_changed,
)

# docs/exit-codes.md, by hand.
DOCUMENTED_CODES = {
    "OK": 0,
    "FAILED": 1,
    "USAGE": 2,
    "REFUSED": 3,
    "PREREQUISITE": 4,
    "NOT_CONFIRMED": 5,
    "INCOMPLETE": 6,
    "REQUIREMENT_UNMET": 14,
    "INTERRUPTED": 130,
}


# -- the enum and the module ---------------------------------------------------


def test_exit_code_values_match_the_documented_table():
    assert {m.name: int(m) for m in ExitCode} == DOCUMENTED_CODES


# -- refusals reported as failed step results ---------------------------------
# The producers' own tests (test_destroy_namespace_wait, test_destroy_bucket_delete,
# test_destroy_legacy_refuse, test_destroy_unwatches_namespace, test_deploy) check
# that each real refusal carries the flag; these check the rule.


def test_refused_result_code():
    """Classification reads the refusal flag, never the wording, which may
    change. A refusal with only consequences is REFUSED; a real failure
    alongside, a consequence alone, bare refusal text, or a flag on a step
    that did not fail are all a plain failure (None)."""
    cases = [
        # (results, expected refused_result_code, why)
        (
            [_result("postgres", "success"), _result("s3-buckets", "failed", **_REFUSED)],
            ExitCode.REFUSED,
            "a refusal exits REFUSED",
        ),
        (
            [
                _result("s3-buckets", "failed", **_REFUSED),
                _result("namespace", "failed", **_FOLLOWS),
            ],
            ExitCode.REFUSED,
            "a refusal plus its consequence is still REFUSED",
        ),
        (
            [
                _result("s3-buckets", "failed", **_REFUSED),
                _result("trino", "failed", "helm uninstall failed"),
            ],
            None,
            "a real failure is never hidden by a refusal",
        ),
        (
            [_result("namespace", "failed", **_FOLLOWS)],
            None,
            "a consequence alone is a failure",
        ),
        (
            [_result("namespace", "failed", "Destroy NOT completed: a redeploy")],
            None,
            "refusal text without the flag is a failure",
        ),
        (
            [_result("namespace", "success", **_REFUSED)],
            None,
            "a flag on a step that did not fail is not a refusal",
        ),
    ]
    for results, expected, why in cases:
        assert cli_exit.refused_result_code(results) == expected, why


def test_cluster_lock_held_maps_to_refused():
    from lakebench.deploy.cluster_lock import ClusterLockHeld

    exc = ClusterLockHeld("h@u@s", "2026-10-01T00:00:00Z", 300, "2026-10-01T00:05:00Z")
    err = cli_exit.error_for(exc)
    assert err is not None and err.code == ExitCode.REFUSED and err.path == "lease.held"


# -- the handler, on a throwaway app that uses the same group class ----------


def _probe_app(exc_factory: Callable[[], BaseException]) -> typer.Typer:
    probe = typer.Typer(cls=cli_exit.LakebenchGroup, pretty_exceptions_enable=False)

    @probe.command()
    def boom() -> None:
        raise exc_factory()

    @probe.command()
    def other() -> None:  # a second command keeps `boom` a subcommand
        pass

    return probe


def _config_validation_error():
    from lakebench.config import ConfigValidationError

    return ConfigValidationError(
        "2 errors", errors=[{"loc": ("name",), "msg": "required"}, {"loc": ("a", 0), "msg": "bad"}]
    )


def _config_error():
    from lakebench.config import ConfigError

    return ConfigError("cannot parse c.yaml")


def _k8s_error():
    from lakebench.k8s import K8sConnectionError

    return K8sConnectionError("connection refused")


def _kubeconfig_error():
    from kubernetes.config import ConfigException

    return ConfigException("Invalid kube-config file. No configuration found.")


def test_handler_maps_exception():
    for factory, code in [
        (lambda: SafetyRefusal("refused"), 3),
        (lambda: PrerequisiteError("missing"), 4),
        (lambda: Incomplete("still going"), 6),
        (lambda: LakebenchError("custom", code=ExitCode.REQUIREMENT_UNMET), 14),
        (_config_validation_error, 2),
        (_config_error, 2),
        (_k8s_error, 4),
        (_kubeconfig_error, 4),
        (lambda: typer.Abort(), 5),
        (lambda: EOFError(), 1),
        (lambda: KeyboardInterrupt(), 130),
        (lambda: RuntimeError("unexpected"), 1),
        (lambda: typer.Exit(7), 7),
        (lambda: SystemExit(9), 9),
    ]:
        result = _runner().invoke(_probe_app(factory), ["boom"])
        assert result.exit_code == code, result.output


# -- named paths on the real CLI -----------------------------------------------


def _path_name(name: str) -> str:
    """A scenario name is a PATHS name, then "#" and a variant when one path
    has several producers."""
    return name.split("#", 1)[0]


SCENARIOS = {
    "config.upgrade_refused": _scenario_config_upgrade_refused,
    "alias.refused": _scenario_alias_refused,
    "deploy.state_copied": _scenario_deploy_state_copied,
    "destroy.incarnation_mismatch": _scenario_destroy_incarnation_mismatch,
    "deploy.state_unrecordable": _scenario_deploy_state_unrecordable,
    "nameless.ambiguous": _scenario_nameless_ambiguous,
    "nameless.nonce_mismatch": _scenario_nameless_nonce_mismatch,
    "nameless.copied_dir": _scenario_nameless_copied_dir,
    "nameless.moved": _scenario_nameless_moved,
    "nameless.name_required": _scenario_nameless_name_required,
    "nameless.stamp_mismatch": _scenario_nameless_stamp_mismatch,
    "nameless.v17_state_elsewhere": _scenario_nameless_v17_state_elsewhere,
    "nameless.namespace_missing": _scenario_nameless_namespace_missing,
    "nameless.namespace_unreadable": _scenario_nameless_namespace_unreadable,
    "version.ok": _scenario_version_ok,
    "click.usage": _scenario_click_usage,
    "unhandled_exception": _scenario_unhandled_exception,
    "confirm.non_tty": _scenario_confirm_non_tty,
    "sigint": _scenario_sigint,
    "financial.k8s_unreachable": _scenario_financial_k8s_unreachable,
    "config.validation": _scenario_config_validation,
    "config.unsupported": _scenario_config_unsupported,
    "config.name_required": _scenario_config_name_required,
    "cli.bad_argument": _scenario_cli_bad_argument,
    "k8s.unreachable": _scenario_k8s_unreachable,
    "s3.unreachable": _scenario_s3_unreachable,
    "s3.unreachable#run_reuse": _scenario_run_s3_unreadable,
    "destroy.redeployed": _scenario_destroy_redeployed,
    "destroy.unverified_cluster": _scenario_destroy_unverified_cluster,
    "lease.held": _scenario_lease_held,
    "context.changed": _scenario_context_changed,
    "destroy.namespace_terminating": _scenario_destroy_namespace_terminating,
    "deploy.identity_foreign": _scenario_deploy_identity_foreign,
    "run.bronze_nonempty": _scenario_run_bronze_nonempty,
    "datagen.pods_live": _scenario_datagen_pods_live,
    "generate.multi_cycle": _scenario_generate_multi_cycle,
    "run.series_mismatch": _scenario_run_series_mismatch,
    "run.no_corpus": _scenario_run_no_corpus,
    "run.datagen_timeout": _scenario_run_datagen_timeout,
    "run.prereq_failed": _scenario_run_prereq_failed,
    "run.prereq_failed#operator_not_ready": _scenario_run_operator_not_ready,
    "run.deps_missing": _scenario_run_deps_missing,
    "run.deps_stale": _scenario_run_deps_stale,
    "run.deps_mismatch": _scenario_run_deps_mismatch,
    "capacity.unknown": _scenario_capacity_unknown,
    "plan.ok": _scenario_plan_ok,
    "plan.missing_storage_class": _scenario_plan_missing_storage_class,
    "capacity.shortfall": _scenario_capacity_shortfall,
    "run.namespace_missing_no_yes": _scenario_run_namespace_missing_no_yes,
    "run.pass": _scenario_run_pass,
    "run.verdict_failed": _scenario_run_verdict_failed,
    "run.verdict_failed#step_failed": _scenario_run_step_failed,
    "run.interrupted": _scenario_run_interrupted,
    "repeat.no_verified_corpus": _scenario_repeat_no_verified_corpus,
    "series.corpus_changed": _scenario_series_corpus_changed,
    "run.args": _scenario_run_args,
    "run.namespace_gone": _scenario_run_namespace_gone,
    "confirm.declined": _scenario_confirm_declined,
    "run.protected_corpus": _scenario_run_protected_corpus,
    "deploy.existing_namespace": _scenario_deploy_existing_namespace,
    "status.ok": _scenario_status_ok,
    "status.drift": _scenario_status_drift,
    "status.namespace_missing": _scenario_status_namespace_missing,
    "stop.api_error": _scenario_stop_api_error,
    "logs.no_pod": _scenario_logs_no_pod,
    "k8s.api_error": _scenario_k8s_api_error,
}

# The line each path must print on stderr, where it prints one.
EXPECTED_STDERR = {
    "config.upgrade_refused": "ERROR  `lakebench config upgrade` is removed",
    "alias.refused": "ERROR  `lakebench clean bronze` is removed",
    "unhandled_exception": "ERROR  RuntimeError: unexpected [/tmp] failure",
    "confirm.non_tty": "ERROR  Not confirmed",
    "sigint": "ERROR  Interrupted.",
    "financial.k8s_unreachable": "ERROR  Cannot reach the Kubernetes cluster: connection refused",
    "k8s.unreachable": "ERROR Kubernetes connection failed: connection refused",
    "s3.unreachable": "refusing to generate",
    "run.prereq_failed": "ERROR Prerequisites not met",
    "run.deps_missing": "has no dependency server",
    "run.deps_stale": "resolved for another request",
    "run.namespace_missing_no_yes": "does not exist",
    "cli.bad_argument": "ERROR Unknown recipe: no-such-recipe",
    "config.unsupported": "Unsupported combination, refused",
    "status.drift": "ERROR Drift: lakebench-trino-worker",
    "status.namespace_missing": "ERROR  namespace ops does not exist",
    "stop.api_error": "ERROR deleting SparkApplication/lakebench-gold-refresh: 403",
    "logs.no_pod": "ERROR  no pod for silver-build",
    "k8s.api_error": "ERROR Kubernetes API error: listing pods",
}


# Text in the combined output that shows the scenario took its named path,
# where the code alone has more than one producer. Refusals (exit 3) and
# the one exit 6 path are identified by the exit-path file instead.
EXPECTED_OUTPUT = {
    "plan.missing_storage_class": "Next: (cluster admin) lakebench admin install --component",
    "plan.ok": "ok: Kubeflow Spark Operator 2.x",
    "capacity.unknown": "capacity could not be read: listing nodes failed",
    "capacity.shortfall": "Insufficient free cluster capacity",
    "run.datagen_timeout": "wait budget",
    "s3.unreachable#run_reuse": "Cannot check the corpus in bronze before reusing it",
    "run.prereq_failed#operator_not_ready": "Spark Operator not ready",
    "run.verdict_failed#step_failed": "Failed to deploy Spark scripts ConfigMap",
    "run.interrupted": "Interrupted by SIGINT during silver-build",
    "repeat.no_verified_corpus": "no verified corpus to reuse",
    "run.args": "--force-reset only applies to a continuous run",
    "generate.multi_cycle": "does not apply to a multi-cycle config",
    "run.protected_corpus": "never runs on a protected AML corpus",
    "run.namespace_gone": "was deleted mid-run; stopping",
    "config.name_required": "config has no name, so it cannot change data",
    "config.validation": "Config error",
}
# Text that must not appear: a declined prompt is not an unanswered one.
UNEXPECTED_OUTPUT = {"confirm.declined": "Not confirmed", "run.verdict_failed": "ERROR"}


# Every refusal (exit 3) names its path in LB_EXIT_PATH_FILE, so the release
# harness tells refusals apart (incarnation mismatch, unverified cluster,
# lease held) without reading message text. Deploy and destroy step
# refusals exit through typer.Exit and note their paths first. Exit 6 has
# one producer the harness also checks by path.
_PATH_NAMED_CODES = {ExitCode.REFUSED, ExitCode.INCOMPLETE}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_exit_code_paths(name, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)  # journal and state files land here
    monkeypatch.setenv("KUBECONFIG", "/nonexistent/kubeconfig")
    target = tmp_path / "exit-path"
    monkeypatch.setenv(cli_exit.EXIT_PATH_FILE_ENV, str(target))
    result = SCENARIOS[name](monkeypatch, tmp_path)
    expected = exit_codes.path_code(_path_name(name))
    assert result.exit_code == expected, result.output
    assert "Traceback" not in result.output
    if name in EXPECTED_STDERR:
        assert EXPECTED_STDERR[name] in _stderr(result), result.output
    if name in EXPECTED_OUTPUT:
        assert EXPECTED_OUTPUT[name] in result.output, result.output
    if name in UNEXPECTED_OUTPUT:
        assert UNEXPECTED_OUTPUT[name] not in result.output, result.output
    if expected in _PATH_NAMED_CODES:
        code, *paths = target.read_text().splitlines()[-1].split()
        assert code == str(int(expected))
        assert name in paths, (name, paths)


def test_clean_destroy_exits_ok(monkeypatch, tmp_path):
    """Every step removed and the namespace gone: exit 0 with no path named.
    A clean destroy has no named path of its own, so it sits outside the
    table."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("KUBECONFIG", "/nonexistent/kubeconfig")
    target = tmp_path / "exit-path"
    monkeypatch.setenv(cli_exit.EXIT_PATH_FILE_ENV, str(target))
    results = [
        _result("postgres", "success", "removed"),
        _result("namespace", "success", "Namespace v14user deleted"),
    ]
    result = _destroy_with(monkeypatch, results)
    assert result.exit_code == ExitCode.OK, result.output
    assert "Destroy Complete" in result.output
    assert target.read_text().splitlines()[-1] == "0 -"


# -- generated table -----------------------------------------------------------


def _foreign_class(module: str, name: str, base: type[BaseException]) -> type[BaseException]:
    return type(name, (base,), {"__module__": module})


def test_click_family_exit_codes():
    """Click prints its own usage error and exits 2, so the handler passes it
    through (None); Abort from either package is NOT_CONFIRMED."""
    cases = [
        # (module, name, args, expected exit_code_for)
        ("click.exceptions", "UsageError", ("x",), None),  # stock click from a dependency
        ("click.exceptions", "Exit", ("x",), None),
        ("typer._click.exceptions", "NoSuchOption", ("x",), None),
        ("typer._click.exceptions", "RenamedClickException", ("x",), None),  # a later rename
        ("click.exceptions", "Abort", (), ExitCode.NOT_CONFIRMED),
        ("typer._click.exceptions", "Abort", (), ExitCode.NOT_CONFIRMED),
    ]
    for module, name, args, expected in cases:
        exc = _foreign_class(module, name, RuntimeError)(*args)
        assert cli_exit.exit_code_for(exc) == expected, f"{module}.{name}"


def test_non_click_runtime_error_is_failed():
    exc = _foreign_class("somelib.errors", "UsageError", RuntimeError)("x")
    assert cli_exit.exit_code_for(exc) == ExitCode.FAILED


def test_a_failed_stage_whose_log_holds_brackets_exits_failed(monkeypatch, tmp_path):
    """A driver log line such as ``[/tmp/...]`` is printed as text. Read as
    Rich markup it raised MarkupError before the failure was recorded, and
    the run ended on that error instead of exit 1. The "Cause:" status line
    prints its text verbatim: escaped first, it showed a backslash."""
    from tests.harness import run_harness

    real = run_harness.FakeMonitor.wait_for_completion

    def wait(self, *a, **k):
        result = real(self, *a, **k)
        result.driver_logs += (
            "\nRuntimeError: cannot open [/tmp/x]\nspark-submit [/tmp/spark-1234] [main] exited\n"
        )
        return result

    monkeypatch.setattr(run_harness.FakeMonitor, "wait_for_completion", wait)
    result, _rec = run_harness.invoke_scenario(
        run_harness.SCENARIOS["batch_c360_silver_fails"], tmp_path, monkeypatch
    )
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert result.exit_code == 1, result.output
    assert "[/tmp/spark-1234] [main] exited" in result.output
    assert result.stderr.count("Cause: RuntimeError: cannot open [/tmp/x]") == 1, result.stderr
    assert "\\[" not in result.stderr
