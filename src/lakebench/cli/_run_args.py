"""Every ``lakebench run`` argument checked before the first cluster call.

``validate_run_args`` is pure: it reads the options and the loaded config,
and refuses a bad argument or combination with ``UsageError`` (exit 2)
before anything reaches the cluster, so an unknown ``--stage`` or a flag the
chosen mode ignores is caught before anything changes.

The rules are one table, ``RUN_RULES``: a predicate over ``RunArgs`` and the
resolved mode, the refusal, what to do instead, and the line the CLI
reference lists (``tests/test_run_args.py`` checks the reference has exactly
these lines).

``--local`` with a continuous run is an unsupported combination, refused
just after these rules by the support check (``config.support``), as is any
workload, recipe and mode ``run`` does not support; neither makes a cluster
call.

Benchmark settings ``run`` does not honour (another mode, a cold cache,
several streams) are refused when the config loads for ``run``
(``config.schema.BenchmarkConfig``), so they are not repeated here.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from lakebench.exit_codes import UsageError

#: The batch pipeline's stages, in order.
BATCH_STAGES: tuple[str, ...] = ("bronze-verify", "silver-build", "gold-finalize")

#: The shortest continuous window ``--duration`` accepts, in seconds.
MIN_DURATION_S = 60

#: The most repetitions ``--repeat`` runs in one series.
MAX_REPEAT = 20


@dataclass(frozen=True)
class RunArgs:
    """The options ``lakebench run`` was given."""

    stage: str | None = None
    timeout: int | None = None
    skip_benchmark: bool = False
    continuous: bool = False
    sustained: bool = False
    duration: int | None = None
    include_datagen: bool = False
    skip_deploy: bool = False  # --skip-preflight
    skip_infra: bool = False  # --skip-deploy
    allow_stale_bronze: bool = False
    skip_generate: bool = False
    regenerate: bool = False
    skip_maintenance: bool = False
    force_rebuild: bool = False
    force_reset: bool = False
    deploy_only: bool = False
    generate_only: bool = False
    yes: bool = False
    local: bool = False
    repeat: int | None = None


@dataclass(frozen=True)
class RunContext:
    """What the rules read besides the options: the resolved mode and the
    config's cycle count."""

    mode: str  # "batch", "continuous" or "loop"
    cycles: int = 1
    schema: str = "customer360"
    #: Why ``benchmark.investigator_sessions`` cannot run in this mode, or None
    #: (``config.schema.investigator_sessions_problem``, the load check's rule).
    investigators: str | None = None
    #: The mode the config file sets, which ``--continuous`` replaces in
    #: ``mode``; empty when the context is built without a config.
    configured_mode: str = ""


@dataclass(frozen=True)
class RunPlan:
    """What the arguments resolve to: the mode the run uses."""

    mode: str  # "batch", "continuous" or "loop"
    local: bool


@dataclass(frozen=True)
class RunRule:
    """One refused argument or combination."""

    #: True when the arguments break the rule, in the run's context.
    broken: Callable[[RunArgs, RunContext], bool]
    #: What is refused, in one sentence (or built from the arguments).
    message: str | Callable[[RunArgs], str]
    #: What to do instead.
    next: str
    #: The rule as the CLI reference lists it (docs/cli-reference.md).
    doc: str

    def text(self, args: RunArgs) -> str:
        return self.message(args) if callable(self.message) else self.message


def _is_loop(c: RunContext) -> bool:
    """The run is a loop run, whether or not ``--continuous`` replaced the
    config's mode."""
    return (c.configured_mode or c.mode) == "loop"


def _loop_refused_flag(a: RunArgs) -> str:
    """The first argument a loop run refuses and no multi-cycle row already
    refuses, or ''."""
    for flag, given in (
        ("--stage", bool(a.stage)),
        ("--duration", a.duration is not None),
        ("--continuous", a.continuous),
        ("--sustained", a.sustained),
        ("--skip-benchmark", a.skip_benchmark),
        ("--skip-maintenance", a.skip_maintenance),
        ("--deploy-only", a.deploy_only),
    ):
        if given:
            return flag
    return ""


def _bad_stage(a: RunArgs, c: RunContext) -> bool:
    if not a.stage or c.mode != "batch":
        return False
    # Local mode runs the same batch stages as a cluster run.
    return a.stage not in BATCH_STAGES


RUN_RULES: tuple[RunRule, ...] = (
    RunRule(
        _bad_stage,
        lambda a: f"Unknown stage: {a.stage}",
        f"use one of {', '.join(BATCH_STAGES)}",
        "`--stage` that is not `bronze-verify`, `silver-build` or `gold-finalize`",
    ),
    RunRule(
        lambda a, c: bool(a.stage) and c.mode == "continuous",
        "--stage does not apply to a continuous run (its three streams run together)",
        "drop --stage, or run in batch mode",
        "`--stage` with a continuous run (flag or config)",
    ),
    RunRule(
        lambda a, c: a.deploy_only and a.generate_only,
        "--deploy-only and --generate-only cannot be combined",
        "pick one: --generate-only also deploys",
        "`--deploy-only` with `--generate-only`",
    ),
    RunRule(
        lambda a, c: a.deploy_only and (bool(a.stage) or a.include_datagen or a.skip_generate),
        "--deploy-only only deploys: --stage, --generate and --skip-generate do not apply",
        "drop them, or drop --deploy-only",
        "`--deploy-only` with `--stage`, `--generate` or `--skip-generate`",
    ),
    RunRule(
        lambda a, c: a.skip_infra and (a.deploy_only or a.generate_only),
        "--skip-deploy skips the deploy: --deploy-only and --generate-only deploy",
        "drop --skip-deploy, or drop --deploy-only/--generate-only",
        "`--skip-deploy` with `--deploy-only` or `--generate-only`",
    ),
    RunRule(
        lambda a, c: a.generate_only and a.skip_generate,
        "--generate-only and --skip-generate cannot be combined",
        "pick one",
        "`--generate-only` with `--skip-generate`",
    ),
    RunRule(
        lambda a, c: (
            a.local and (a.deploy_only or a.generate_only or a.force_rebuild or a.skip_maintenance)
        ),
        "--local does not deploy, generate on its own, rebuild or run maintenance: "
        "--deploy-only, --generate-only, --force-rebuild and --skip-maintenance do not apply",
        "drop them with --local",
        "`--local` with `--deploy-only`, `--generate-only`, `--force-rebuild` or "
        "`--skip-maintenance`",
    ),
    RunRule(
        lambda a, c: (
            a.regenerate
            and not (a.include_datagen or a.generate_only or _multi_cycle_generates(a, c))
        ),
        "--regenerate only applies when the run generates: --generate, --generate-only, "
        "or a multi-cycle batch or loop run without --skip-generate",
        "drop --regenerate; or add --generate on a single-cycle run; or drop "
        "--skip-generate on a multi-cycle run, which takes --regenerate alone",
        "`--regenerate` on a run that does not generate (only `--generate`, "
        "`--generate-only` or a multi-cycle batch or loop run without `--skip-generate` take it)",
    ),
    RunRule(
        lambda a, c: a.regenerate and (a.local or (c.mode == "continuous" and not a.generate_only)),
        "--regenerate does not apply to a local or continuous run (a continuous run "
        "clears and regenerates its own data)",
        "drop --regenerate",
        "`--regenerate` with `--local`, or with a continuous run other than `--generate-only`",
    ),
    RunRule(
        lambda a, c: a.allow_stale_bronze and not _generates_bronze(a, c),
        "--allow-stale-bronze only applies when the run generates into bronze: --generate, "
        "a multi-cycle batch or loop run without --skip-generate (not --local), or "
        "--generate-only",
        "drop --allow-stale-bronze; or add --generate to a single-cycle batch run that is "
        "not --local; or drop --skip-generate on a multi-cycle run",
        "`--allow-stale-bronze` on a run that does not generate into bronze (only `--generate`, "
        "`--generate-only` or a multi-cycle batch or loop run without `--skip-generate` take it; "
        "not "
        "`--local`, `--deploy-only` or a continuous run other than `--generate-only`)",
    ),
    RunRule(
        lambda a, c: a.skip_generate and a.include_datagen,
        "--skip-generate and --generate cannot be combined",
        "pick one",
        "`--skip-generate` with `--generate`",
    ),
    RunRule(
        lambda a, c: (
            a.include_datagen
            and c.mode in ("batch", "loop")
            and c.cycles > 1
            and not a.local
            and a.repeat is None  # --repeat's own multi-cycle row names it
        ),
        "--generate does not apply to a multi-cycle run: multi-cycle runs generate each "
        "cycle before its stages",
        "drop --generate (use --regenerate to replace an existing corpus), or set "
        "architecture.pipeline.cycles to 1",
        "`--generate` on a multi-cycle batch or loop run (`cycles` above 1)",
    ),
    RunRule(
        lambda a, c: (
            a.generate_only and c.mode in ("batch", "loop") and c.cycles > 1 and not a.local
        ),
        "--generate-only does not apply to a multi-cycle run: multi-cycle runs generate each "
        "cycle before its stages, and a corpus generated in one go would be read as cycle 0",
        "run `lakebench run <config>` (add --regenerate to replace an existing corpus), or "
        "set architecture.pipeline.cycles to 1",
        "`--generate-only` on a multi-cycle batch or loop run (`cycles` above 1)",
    ),
    RunRule(
        lambda a, c: (
            a.skip_generate
            and c.mode in ("batch", "loop")
            and c.cycles > 1
            and c.schema == "financial"
            and not a.local
        ),
        "--skip-generate does not apply to a multi-cycle financial (AML) run: its stages read "
        "the whole bronze prefix every cycle, so a reused corpus would be processed whole "
        "at cycle 0",
        "drop --skip-generate (the run generates each cycle; add --regenerate to replace "
        "the corpus), or set architecture.pipeline.cycles to 1",
        "`--skip-generate` on a multi-cycle financial (AML) batch or loop run",
    ),
    RunRule(
        lambda a, c: a.force_reset and c.mode in ("batch", "loop"),
        "--force-reset only applies to a continuous run, not a batch or loop run",
        "drop --force-reset, or add --continuous",
        "`--force-reset` on a batch or loop run",
    ),
    RunRule(
        lambda a, c: a.force_rebuild and c.mode == "continuous",
        "--force-rebuild only applies to a batch run",
        "drop --force-rebuild, or run in batch mode",
        "`--force-rebuild` on a continuous run",
    ),
    RunRule(
        lambda a, c: a.duration is not None and c.mode == "batch",
        "--duration only applies to a continuous run",
        "drop --duration, or add --continuous",
        "`--duration` on a batch run",
    ),
    RunRule(
        lambda a, c: a.duration is not None and a.duration < MIN_DURATION_S,
        f"--duration is below {MIN_DURATION_S} s",
        f"use --duration {MIN_DURATION_S} or more",
        f"`--duration` below {MIN_DURATION_S}",
    ),
    RunRule(
        lambda a, c: _is_loop(c) and _loop_refused_flag(a) != "",
        lambda a: (
            f"{_loop_refused_flag(a)} does not apply to a loop run: every iteration runs "
            "the whole pipeline and period close, and the run ends with one benchmark"
        ),
        "drop it, or run in batch mode",
        "`--stage`, `--duration`, `--continuous`, `--sustained`, `--skip-benchmark`, "
        "`--skip-maintenance` or `--deploy-only` with a loop run (flag or config)",
    ),
    RunRule(
        lambda a, c: a.timeout is not None and a.timeout < 1,
        "--timeout must be at least 1 s",
        "use a positive --timeout, or leave it out for the scaled default",
        "`--timeout` below 1",
    ),
    RunRule(
        lambda a, c: a.repeat is not None and not (1 <= a.repeat <= MAX_REPEAT),
        f"--repeat must be between 1 and {MAX_REPEAT}",
        f"use --repeat 1 to {MAX_REPEAT}",
        f"`--repeat` below 1 or above {MAX_REPEAT}",
    ),
    RunRule(
        lambda a, c: a.repeat is not None and c.mode == "continuous",
        "--repeat does not apply to a continuous run (it generates its own data every run)",
        "drop --repeat, or run in batch mode",
        "`--repeat` with a continuous run",
    ),
    RunRule(
        lambda a, c: a.repeat is not None and c.cycles > 1,
        "--repeat does not apply to a multi-cycle run (cycles above 1)",
        "set architecture.pipeline.cycles to 1, or drop --repeat",
        "`--repeat` with `cycles` above 1",
    ),
    RunRule(
        lambda a, c: (
            a.repeat is not None and (bool(a.stage) or a.local or a.deploy_only or a.generate_only)
        ),
        "--repeat runs the whole batch pipeline: --stage, --local, --deploy-only and "
        "--generate-only do not apply",
        "drop them with --repeat",
        "`--repeat` with `--stage`, `--local`, `--deploy-only` or `--generate-only`",
    ),
    RunRule(
        lambda a, c: c.investigators is not None,
        "architecture.benchmark.investigator_sessions runs only on an AML continuous run with "
        "TM operations on a trino query engine, or on an AML loop run with the same",
        "run it continuous or loop on a financial config with tm_operations enabled, or "
        "delete the key",
        "`benchmark.investigator_sessions` outside an AML continuous or loop run with TM "
        "operations",
    ),
)


def run_mode(args: RunArgs, cfg: Any) -> str:
    """The mode this run uses: ``--continuous`` (or ``--sustained``) wins
    over the config, which is not written back."""
    if args.continuous or args.sustained:
        return "continuous"
    return _configured_mode(cfg)


def _configured_mode(cfg: Any) -> str:
    """The config's pipeline mode as ``batch``, ``continuous`` or ``loop``."""
    from lakebench.config.schema import PipelineMode, is_continuous_mode

    mode = cfg.architecture.pipeline.mode
    if is_continuous_mode(mode):
        return "continuous"
    return "loop" if getattr(mode, "value", mode) == PipelineMode.LOOP.value else "batch"


def _generates_bronze(a: RunArgs, c: RunContext) -> bool:
    """Whether this run's own datagen writes into bronze through the bronze
    gate, the only place ``--allow-stale-bronze`` is read: ``--generate-only``
    (its generate), or a batch run that is not ``--local`` or
    ``--deploy-only`` and either generates (``--generate`` without
    ``--skip-generate``) or runs more than one cycle without
    ``--skip-generate``. A continuous run's datagen does not take the flag."""
    if a.local or a.deploy_only:
        return False
    if a.generate_only:
        return True
    return c.mode in ("batch", "loop") and (
        (a.include_datagen and not a.skip_generate) or _multi_cycle_generates(a, c)
    )


def _multi_cycle_generates(a: RunArgs, c: RunContext) -> bool:
    """A multi-cycle batch or loop run generates each cycle unless
    ``--skip-generate`` reuses a finished multi-cycle corpus (not ``--local``,
    not ``--deploy-only``)."""
    return (
        c.mode in ("batch", "loop")
        and c.cycles > 1
        and not (a.skip_generate or a.local or a.deploy_only or a.generate_only)
    )


def run_args_problems(args: RunArgs, cfg: Any) -> list[RunRule]:
    """Every rule *args* break (empty when the run may start)."""
    from lakebench.config.c360_run import run_cycles

    mode = run_mode(args, cfg)
    ctx = RunContext(
        mode=mode,
        cycles=run_cycles(cfg),
        schema=_schema(cfg),
        investigators=_investigators(cfg, mode),
        configured_mode=_configured_mode(cfg),
    )
    return [rule for rule in RUN_RULES if rule.broken(args, ctx)]


def _investigators(cfg: Any, mode: str) -> str | None:
    """``investigator_sessions_problem`` for the mode this run resolved
    (``run --continuous`` on a batch config included); None when the config
    sets no sessions."""
    from lakebench.config.schema import investigator_sessions_problem

    bench = getattr(cfg.architecture, "benchmark", None)
    if getattr(bench, "investigator_sessions", None) is None:
        return None
    return investigator_sessions_problem(cfg.architecture, mode)


def _schema(cfg: Any) -> str:
    try:
        return str(cfg.architecture.workload.schema_type.value)
    except AttributeError:
        return "customer360"


def validate_run_args(args: RunArgs, cfg: Any) -> RunPlan:
    """The resolved plan, or ``UsageError`` (exit 2) naming the first broken
    rule (and how many more there are). Makes no cluster call."""
    problems = run_args_problems(args, cfg)
    if problems:
        first = problems[0]
        more = f" ({len(problems) - 1} more refused argument(s))" if len(problems) > 1 else ""
        raise UsageError(f"{first.text(args)}{more}", next=first.next, path="run.args")
    return RunPlan(mode=run_mode(args, cfg), local=args.local)
