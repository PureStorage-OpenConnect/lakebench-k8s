"""Report generation for Lakebench.

The *delivered* HTML report is written into the per-run directory managed by
:class:`MetricsStorage`, once, at the end of a benchmark run::

    lakebench-output/runs/run-<id>/report.html

That file is the artifact operators reference and share; it is never
rewritten in place by a later ``lakebench report`` invocation. Regenerating
the HTML from saved metrics writes a fresh file at::

    lakebench-output/reports/report-<run_id>-<UTC-timestamp>.html

To rewrite the delivered ``report.html`` (or any other pre-existing path),
the caller must both name the target explicitly via ``output_path`` and pass
``force=True``. The ``output_dir`` constructor argument moves the default
scratch directory.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from html import escape as _html_escape
from pathlib import Path
from typing import Any

from lakebench.config.schema import is_continuous_mode
from lakebench.metrics import MetricsStorage, PipelineMetrics
from lakebench.metrics.bounds import binding_caps as _binding_caps
from lakebench.metrics.maintenance_policy import LEGACY_MAINTENANCE_POLICY_ID
from lakebench.metrics.metric_registry import direction_hint
from lakebench.metrics.seed_record import seed_label as _seed_label
from lakebench.reports import copy as _words
from lakebench.reports.formatter import n_runs_of
from lakebench.reports.front_matter import headline_reason, safe_experiment

logger = logging.getLogger(__name__)

# Subdirectory (relative to ``metrics_dir``'s parent) where the timestamped
# rendered reports land when no explicit ``output_path`` is supplied.
_DEFAULT_REPORTS_SUBDIR = "reports"


def _format_duration_ms(ms: float | None) -> str:
    """Format a duration in milliseconds for display.

    Returns seconds when >= 1000ms, milliseconds otherwise, or '-' for zero/None.
    """
    if ms is None:
        return "-"
    if ms >= 1000:
        return f"{ms / 1000:.1f}s"
    elif ms > 0:
        return f"{ms:.0f}ms"
    return "-"


# Above this the batch corpus holds more data than the scale asks for; the
# ratio shows amber, not "Complete".
SCALE_RATIO_HIGH = 1.05


@dataclass
class _SummaryParts:
    """What the scorecard's summary contributes: the run notes that have no
    tile, the guards (qualifiers and direction hints) each score tile
    carries, and the tiles that must read not-measured, with the reason."""

    html: str
    guards: dict[str, str] = field(default_factory=dict)
    not_shown: dict[str, str] = field(default_factory=dict)


def _scale_warning(ratio: float) -> str:
    """The tag beside a batch scale ratio card: red below 0.95, amber above
    1.05, none inside."""
    if 0 < ratio < 0.95:
        return ' <span style="color: var(--danger);">INCOMPLETE</span>'
    if ratio > SCALE_RATIO_HIGH:
        return ' <span style="color: var(--warning);">ABOVE SCALE</span>'
    return ""


def _scale_ratio_pct(ratio: float) -> str:
    """The batch scale ratio as a derived percentage (reports/derived.py)."""
    from lakebench.reports import derived as dv

    return dv.pct(ratio, num_path="pipeline_benchmark.scores.scale_ratio")


_QUERY_ENGINE_NAMES = {"trino": "Trino", "spark-thrift": "Spark Thrift", "duckdb": "DuckDB"}
# A platform value Prometheus did not return: never shown as 0.
_NOT_COLLECTED_CELL = '<span style="color: var(--text-muted);">not collected</span>'


def _query_engine_title(metrics) -> str:
    """The benchmark section title naming the engine that ran it."""
    # What ran the benchmark first (its record's engine), then the
    # experiment block's architecture, then the config snapshot.
    engine = getattr(getattr(metrics, "benchmark", None), "engine", None)
    if not engine:
        qe = (safe_experiment(metrics).get("architecture") or {}).get("query_engine")
        if isinstance(qe, dict):
            engine = qe.get("type")
    if not engine:
        engine = (metrics.config_snapshot or {}).get("query_engine")
    if not engine or str(engine) == "none":
        return "Query benchmark"
    return f"{_QUERY_ENGINE_NAMES.get(str(engine), str(engine))} query benchmark"


def _samples_per_query(bench) -> int | None:
    """Times each query ran inside the run: iterations, once per stream."""
    iterations = int(getattr(bench, "iterations", 0) or 0)
    streams = max(int(getattr(bench, "streams", 1) or 1), 1)
    return iterations * streams or None


def _recorded_samples(metrics) -> int | None:
    """Samples per query the record states (``repetitions.
    benchmark_samples_per_query``, the fewest any successful query had)."""
    n = (safe_experiment(metrics).get("repetitions") or {}).get("benchmark_samples_per_query")
    return n if isinstance(n, int) and not isinstance(n, bool) and n > 0 else None


def _qph_spread_note(pb: Any, bench: Any) -> str:
    """The within-run QpH spread beside a batch QpH (``scores.qph_spread``):
    the QpH of the round its fastest and slowest samples allow. Samples
    inside one run, not independent runs, so it never feeds the confidence
    chip. Empty when the QpH is not the pipeline benchmark's."""
    if bench is None or bench is not getattr(pb, "query_benchmark", None):
        return ""
    queries = getattr(bench, "queries", None) or []
    from lakebench.benchmark.spread import spread

    sp = spread(queries)
    n = sp["samples_per_query"]
    if n <= 0:
        return ""
    if n == 1:
        text = "within-run spread: unmeasured (1 sample/query)"
    else:
        from lakebench.reports import derived as dv

        base = "pipeline_benchmark.scores.qph_spread"
        text = (
            f"within-run spread over {n} samples/query: QpH "
            + dv.total(sp["qph_low"], paths=f"{base}.low", fmt=",.1f")
            + " to "
            + dv.total(sp["qph_high"], paths=f"{base}.high", fmt=",.1f")
            + " (fastest and slowest samples; samples in one run, not runs)"
        )
    return f'<div class="card-hint2">{text}</div>'


def _composite_rounds_html(pb: Any, n: int) -> str:
    """The count of in-stream rounds behind the composite QpH, as a derived
    span: every round with a QpH, or for AML (a fixed query set) the
    recorded ``scores.composite_qph_rounds``."""
    from lakebench.metrics.collector import composite_query_set
    from lakebench.reports import derived as dv

    if composite_query_set(pb.config_snapshot) is None:
        return dv.count(n, path="pipeline_benchmark.benchmark_rounds[*].qph", where="positive")
    return dv.total(n, paths="pipeline_benchmark.scores.composite_qph_rounds", fmt=",d")


def _window_rows_total(pb: Any) -> str:
    """The one total-rows figure of a continuous run: rows the streaming
    stages took in inside the window (``scores.total_rows_processed``),
    labelled because gold re-reads silver every cycle."""
    if pb is None:
        return "not recorded"
    from lakebench.reports import derived as dv

    return (
        dv.total(
            pb.total_rows_processed,
            paths="pipeline_benchmark.scores.total_rows_processed",
            fmt=",d",
        )
        + " across stages (includes gold's re-reads of silver each cycle)"
    )


def _pace_card(pb: Any) -> str:
    """Window seconds per million rows, bronze and end to end (through
    silver). A capacity only when datagen stayed ahead of a busy bronze
    (``datagen_ahead`` and intake_limit ``bronze_capacity``); otherwise the
    pipeline kept pace with what was offered, so it is the offered load's
    pace."""
    bronze = pb.bronze_pace_seconds_per_million_rows
    through = pb.pace_seconds_per_million_rows
    if bronze is None and through is None:
        return ""
    capacity = pb.datagen_ahead is True and pb.intake_limit == "bronze_capacity"
    label = (
        "the pipeline's capacity (datagen ahead, bronze busy)"
        if capacity
        else "the offered load's pace, not a capacity"
    )

    def fmt(v: float | None) -> str:
        return f"{v:,.0f}s" if v is not None else "not measured"

    return f"""
            <div class="card">
                <div class="card-label">Pace (s per million rows)</div>
                <div class="card-value" style="font-size: 1rem;">end to end {fmt(through)}; bronze {fmt(bronze)}</div>
                <div class="card-hint">window seconds per million rows taken in, lower is better; {_html_escape(label)}</div>
                <div class="card-hint2">end to end: rows through silver (edge batches pro rata); gold re-reads silver</div>
            </div>"""


def _time_to_detect_card(pb: Any, metrics: Any) -> str:
    """AML continuous time to detect: from an alert's newest related
    transaction landing to the end of the detection pass that raised it."""
    snap = (pb.config_snapshot or {}) or (getattr(metrics, "config_snapshot", None) or {})
    if snap.get("workload_schema") != "financial":
        return ""
    p50 = pb.time_to_detect_seconds
    if p50 is None:
        value = "not measured"
        hint = "no newly raised alert was timed"
    else:
        p95 = pb.time_to_detect_p95_seconds
        mx = pb.time_to_detect_max_seconds
        value = f"p50 {p50:,.0f}s"
        hint = (
            f"p95 {f'{p95:,.0f}s' if p95 is not None else 'not measured'}, "
            f"max {f'{mx:,.0f}s' if mx is not None else 'not measured'} over "
            f"{pb.time_to_detect_alerts if pb.time_to_detect_alerts is not None else 'unknown'}"
            " newly raised alerts"
        )
    return f"""
            <div class="card">
                <div class="card-label">Time to detect</div>
                <div class="card-value">{value}</div>
                <div class="card-hint">{hint}</div>
                <div class="card-hint2">newest related transaction landing to the end of the detection pass that raised the alert</div>
            </div>"""


def _corpus_note(metrics) -> str:
    """The data size beside a stage-input total, which counts the data once
    per stage that read it: the corpus in bronze (batch). A continuous run's
    bronze bucket at run end holds the landing files and the bronze table
    together, so it is named as that, not as the corpus or the intake."""
    bronze = float(getattr(metrics, "bronze_size_gb", 0) or 0)
    if bronze <= 0:
        return "corpus size not recorded"
    pb = getattr(metrics, "pipeline_benchmark", None)
    if pb is not None and is_continuous_mode(pb.pipeline_mode):
        return f"bronze bucket {bronze:.1f} GiB at run end: landing files plus the bronze table"
    return f"corpus {bronze:.1f} GiB in bronze"


def _stage_inputs_note(metrics) -> str:
    pb = metrics.pipeline_benchmark
    return f"{pb.total_data_processed_gb:.1f} GiB of stage inputs; {_corpus_note(metrics)}"


def _limits_interpretation_html(metrics, look: tuple | None) -> str:
    from lakebench.reports import derived as dv
    from lakebench.reports.front_matter import limits_interpretation

    items = limits_interpretation(
        metrics, count=lambda n, path: dv.count(n, path=path), esc=_html_escape, look=look
    )
    if not items:
        return ""
    lis = "".join(f"<li>{i}</li>" for i in items)
    return (
        '<div class="limits-interpretation" style="margin-top: 1rem;">'
        f'<strong>Limits</strong><ul style="margin: 0.25rem 0 0 1.25rem;">{lis}</ul></div>'
    )


def _passed_of(passed: int, total: int, list_key: str) -> str:
    """ "<passed>/<total> passed" over a record list's ``success`` flags."""
    from lakebench.reports import derived as dv

    return (
        f"{dv.count(passed, path=f'{list_key}[*].success', where='truthy')}/"
        f"{dv.count(total, path=list_key)} passed"
    )


# Continuous Delta runs no effective table maintenance (VACUUM keeps the
# 7 d default while streams are live and OPTIMIZE is skipped); the report
# says so.
DELTA_CONTINUOUS_NO_MAINTENANCE = "no effective table maintenance in continuous mode (v1.6)"


def _post_qph_caveat(pb) -> str:
    """Why post-maintenance QpH is not a clean measurement, or ""."""
    if pb is None:
        return ""
    parts = []
    if getattr(pb, "maintenance_stopped", False):
        parts.append(
            "maintenance stopped before completion ("
            + (getattr(pb, "maintenance_stop_reason", "") or "unknown")
            + "); a statement may still have been running"
        )
    if getattr(pb, "maintenance_live_streams", False):
        parts.append(
            "streams were live during maintenance ("
            + (getattr(pb, "maintenance_live_streams_reason", "") or "unknown")
            + "); the benchmark ran with writers active"
        )
    return "; ".join(parts)


def _ingest_ratio_state(pb: Any) -> str:
    """How a continuous run's ingest ratio reads: unmeasured, trickle_held
    (below 0.95 because the trickle held intake and silver kept pace),
    trickle_unmeasured (the same with silver's pace unmeasured), saturated
    (below 0.95 otherwise), above (over 1.05: past the released-rows
    estimate) or healthy."""
    ratio = pb.ingest_ratio
    if ratio is None:
        return "unmeasured"
    if ratio < 0.95:
        if pb.intake_limit == "trickle_rate" and pb.pipeline_saturated is False:
            return "trickle_held"
        if pb.intake_limit == "trickle_rate" and pb.pipeline_saturated is None:
            return "trickle_unmeasured"
        return "saturated"
    return "above" if ratio > 1.05 else "healthy"


_STAGE_TO_JOB_TYPES = {
    "bronze": ("bronze-verify", "bronze-ingest"),
    "silver": ("silver-build", "silver-stream"),
    "gold": ("gold-finalize", "gold-refresh"),
}


def _stage_matches_cap(stage_name: str, caps_bound: list[str]) -> bool:
    """Whether any cap in *caps_bound* names *stage_name*'s job type.

    The bound lines carry the job type (``bronze-verify: executor cap 28``);
    a stage row only gets a BOUNDED tag when a cap that bound that stage
    is in the list, so a gold stage does not wear a bronze cap's tag. An
    AML rule skipped on a Lakebench cap (``rule W3_round_tripping skipped:
    path-cap``) bounds the gold stage, which runs detection.
    """
    if not caps_bound:
        return False
    job_types = _STAGE_TO_JOB_TYPES.get(stage_name, ())
    for cap in caps_bound:
        text = str(cap)
        if stage_name == "gold" and text.startswith("rule ") and "cap" in text:
            return True
        for jt in job_types:
            if jt in text:
                return True
    return False


_ARROWS = {"higher is better": "&#8593; ", "lower is better": "&#8595; "}


def _direction_hint(key: str, mode: str, detail: str = "") -> str:
    """A card's "<arrow> higher is better | <detail>" line, the direction
    from the metric registry; the detail alone when the metric has no
    better side."""
    hint = direction_hint(key, mode)
    text = f"{_ARROWS[hint]}{hint}" if hint else ""
    if detail:
        return f"{text} | {detail}" if text else detail
    return text


def _qph_stop_warning(metrics) -> str:
    """Warning on a headline QpH measured after a stopped maintenance or with
    streams live."""
    caveat = _post_qph_caveat(getattr(metrics, "pipeline_benchmark", None))
    if not caveat:
        return ""
    return (
        ' <span class="qph-stop-warning" style="color: var(--danger); font-size: 0.5em;" '
        f'title="{_html_escape(caveat)}">'
        f"WARNING: {_html_escape(caveat)}, so this is not a clean measurement</span>"
    )


def _rate_chart_svg(
    read: list[float],
    write: list[float],
    step: float,
    start: datetime,
    end: datetime,
    width: int = 700,
    height: int = 150,
) -> str:
    """Read and written MB/s per time bucket as inline SVG (no scripts).

    The bars are rates over the bucket: the bytes in it over its length. A
    bucket is no finer than the intervals feeding it, so the chart shows
    where bytes were moved, not how evenly.
    """
    n = len(read)
    if n == 0 or not (any(read) or any(write)):
        return ""
    rates_r = [v / step / 1e6 for v in read]
    rates_w = [v / step / 1e6 for v in write]
    top = max(max(rates_r), max(rates_w)) or 1.0
    ml, mr, mt, mb = 56, 12, 14, 30
    pw, ph = width - ml - mr, height - mt - mb
    slot = pw / n
    bar = max(1.0, slot * 0.42)

    def y(v: float) -> float:
        return mt + ph - (v / top) * ph

    bars = ""
    for i in range(n):
        x = ml + i * slot
        for k, (v, color) in enumerate(((rates_r[i], "#2563eb"), (rates_w[i], "#d97706"))):
            if v > 0:
                bars += (
                    f'<rect x="{x + k * bar:.1f}" y="{y(v):.1f}" width="{bar:.1f}" '
                    f'height="{mt + ph - y(v):.1f}" fill="{color}"/>'
                )
    grid = ""
    for frac in (0, 0.5, 1):
        gy = mt + ph - frac * ph
        grid += (
            f'<line x1="{ml}" x2="{ml + pw}" y1="{gy:.1f}" y2="{gy:.1f}" stroke="#e2e8f0"/>'
            f'<text x="{ml - 6}" y="{gy + 3:.1f}" text-anchor="end" fill="#64748b" '
            f'font-size="10">{top * frac:,.1f}</text>'
        )
    axis = (
        f'<text x="{ml}" y="{height - 14}" fill="#64748b" font-size="10">{start:%H:%M:%S} UTC</text>'
        f'<text x="{ml + pw}" y="{height - 14}" text-anchor="end" fill="#64748b" '
        f'font-size="10">{end:%H:%M:%S} UTC</text>'
        f'<text x="{ml + pw / 2}" y="{height - 2}" text-anchor="middle" fill="#64748b" '
        f'font-size="10">MB/s per {step:g} s</text>'
    )
    legend = (
        f'<rect x="{ml}" y="2" width="9" height="9" fill="#2563eb"/>'
        f'<text x="{ml + 13}" y="10" fill="#64748b" font-size="10">read</text>'
        f'<rect x="{ml + 52}" y="2" width="9" height="9" fill="#d97706"/>'
        f'<text x="{ml + 65}" y="10" fill="#64748b" font-size="10">written</text>'
    )
    return (
        f'<svg viewBox="0 0 {width} {height}" xmlns="http://www.w3.org/2000/svg" role="img" '
        f'aria-label="Storage read and write rate over time" '
        f'style="width: 100%; max-width: {width}px; height: auto; margin-top: 0.75rem;">'
        f"<title>Storage read and write rate over time</title>"
        f"{grid}{bars}{axis}{legend}</svg>"
    )


class ReportGenerator:
    """Generates HTML benchmark reports."""

    def __init__(
        self,
        metrics_dir: Path | str | None = None,
        output_dir: Path | str | None = None,
    ):
        """Initialize report generator.

        Args:
            metrics_dir: Directory containing metrics (runs parent).
                         Defaults to MetricsStorage default.
            output_dir:  Directory for timestamped renders, in place of
                         ``<metrics_dir>/../reports/``.
        """
        if metrics_dir is not None:
            self.storage = MetricsStorage(metrics_dir)
        else:
            self.storage = MetricsStorage()
        self._fallback_output_dir = Path(output_dir) if output_dir else None

    def _default_reports_dir(self) -> Path:
        """Directory where timestamped scratch renders land by default.

        The ``output_dir`` passed to the constructor, else
        ``<metrics_dir>/../reports/``.
        """
        if self._fallback_output_dir is not None:
            return self._fallback_output_dir
        return self.storage.metrics_dir.parent / _DEFAULT_REPORTS_SUBDIR

    def _timestamped_report_path(self, run_id: str) -> Path:
        """Compute the default timestamped scratch path for *run_id*.

        Timestamp is UTC ``YYYYMMDD-HHMMSS``. Second-granularity: two
        renders inside the same wall-clock second land on the same path
        and the second refuses unless ``force=True`` (see the module
        docstring).
        """
        ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        return self._default_reports_dir() / f"report-{run_id}-{ts}.html"

    def generate_report(
        self,
        run_id: str | None = None,
        output_path: Path | str | None = None,
        *,
        force: bool = False,
        deployment_name: str | None = None,
    ) -> Path:
        """Generate an HTML report.

        Args:
            run_id: Run ID to report on (default: latest).
            output_path: Where to write the HTML.
                ``None`` (default) writes to a timestamped scratch file at
                ``<metrics_dir>/../reports/report-<run_id>-<ts>.html``; the
                delivered ``<run_dir>/report.html`` is never touched under
                this default. To rewrite the delivered artifact the caller
                must name that path explicitly and pass ``force=True``.
            force: If True, overwrite an existing file at the target path.
                Without ``force``, an existing target raises
                ``FileExistsError`` so the delivered artifact cannot be
                mutated by mistake.
            deployment_name: When ``run_id`` is not supplied, scope the
                "latest run" lookup to this deployment so a parallel
                deployment's newer run is not rendered by mistake. ``None``
                takes the latest run of any deployment.

        Returns:
            Path to the written HTML file.

        Raises:
            ValueError: run not found or no runs saved.
            FileExistsError: target path already exists and ``force`` is False.
        """
        # Load metrics
        if run_id:
            metrics = self.storage.load_run(run_id)
            if not metrics:
                raise ValueError(f"Run not found: {run_id}")
        else:
            metrics = self.storage.get_latest_run_for_deployment(deployment_name)
            if not metrics:
                raise ValueError("No runs found")

        # Resolve target path. Without an explicit override the caller is
        # asking for a fresh timestamped scratch render, so the delivered
        # per-run ``report.html`` is not a candidate.
        if output_path is None:
            target = self._timestamped_report_path(metrics.run_id)
        else:
            target = Path(output_path)

        target.parent.mkdir(parents=True, exist_ok=True)

        if target.exists() and not force:
            raise FileExistsError(
                f"Refusing to overwrite existing report at {target}. "
                "Pass force=True (CLI: --force) to overwrite."
            )

        # Generate HTML (pass platform_metrics if present in the run data)
        html = self._generate_html(metrics, platform_metrics=metrics.platform_metrics)

        target.write_text(html)
        logger.info(f"Generated report: {target}")

        return target

    def _is_sustained(self, metrics: PipelineMetrics) -> bool:
        """Whether this run used the continuous pipeline (records store
        ``pipeline_mode: sustained``); without a pipeline benchmark, whether it
        recorded streaming jobs."""
        if metrics.pipeline_benchmark:
            return is_continuous_mode(metrics.pipeline_benchmark.pipeline_mode)
        return bool(metrics.streaming)

    @staticmethod
    def _bound_with_cap_names(bound: list[str]) -> str:
        """Bound rows with the cap name in [brackets] next to each entry.

        The tooltip reader in the HTML report is code inside a <code> tag,
        so the cap name goes as plain text ([_MAX_EXECUTORS_SAFE=28],
        [w1_max_vertices], ...) rather than a span; the reader sees both
        the reason and the constant name in one row.
        """
        from lakebench.reports.formatter import _cap_short_name

        return "; ".join(f"{b} [{_cap_short_name(b)}]" for b in bound)

    def _generate_read_first_panel(
        self,
        metrics: PipelineMetrics,
        *,
        fm=None,
    ) -> str:
        """The front matter (reports/front_matter.py), before any metric:
        verdict and headline, evidence class, support state with its
        meaning, binding caps, n, provenance, digest; then the verdict's
        qualifiers and what limits interpretation."""
        from lakebench.reports.front_matter import front_matter

        e = _html_escape
        fm = fm if fm is not None else front_matter(metrics)
        colour = {
            "PASSED": "var(--warning)" if fm.warnings else "var(--success)",
        }.get(fm.verdict, "var(--danger)")
        short = {"Support state": fm.support_basis}
        rows = []
        for label, text in fm.lines():
            # The support basis is a paragraph; the page shows the state and
            # keeps the basis as hover text (the terminal report prints it
            # in full).
            if label == "Support state":
                text = fm.support_state
            value = (
                f"<strong style='color: {colour};'>{e(text)}</strong>"
                if label == "Verdict"
                else e(text)
            )
            if label in ("Digest", "Provenance"):
                value = f'<code class="mono">{e(text)}</code>'
            hover = f' title="{e(str(short[label]), quote=True)}"' if label in short else ""
            rows.append(
                f'<div class="fm-{label.lower().replace(" ", "-")}"{hover}>'
                f'<span class="read-first-key" style="color: var(--text-muted);">{e(label)}:</span> '
                f"{value}</div>"
            )
        extra = ""
        # A passed run's first warning is its headline; every other warning
        # and the verdict's qualifiers are listed.
        notes = [*fm.qualifiers, *(fm.warnings[1:] if fm.verdict == "PASSED" else fm.warnings)]
        if notes:
            lis = "".join(f"<li>{e(q)}</li>" for q in notes)
            extra = (
                '<div class="fm-qualifiers" style="margin-top: 1rem;">'
                f'<strong>Notes</strong><ul style="margin: 0.25rem 0 0 1.25rem;">{lis}</ul></div>'
            )
        return f"""
        <section class="read-first front-matter" style="margin-bottom: 1rem; border-left: 3px solid {colour};">
            <h2>Run record</h2>
            <div style="display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 0.5rem 1.5rem;">
                {"".join(rows)}
            </div>
            {extra}
            {_limits_interpretation_html(metrics, fm.look)}
        </section>
        """

    def _generate_run_context(self, metrics: PipelineMetrics) -> str:
        """Generate a one-line run context banner below the header."""
        from lakebench.reports.scorecard import get_scorecard_block

        cs = metrics.config_snapshot or {}
        pb = metrics.pipeline_benchmark
        mode = (
            "Continuous"
            if self._is_sustained(metrics)
            else "Loop"
            if pb and pb.pipeline_mode == "loop"
            else "Batch"
        )
        scale = cs.get("scale", "-")
        catalog = cs.get("catalog", "-")
        table_fmt = cs.get("table_format", "-")
        pipe_engine = cs.get("pipeline_engine", "spark")
        engine = cs.get("query_engine", "-")
        storage = cs.get("storage_backend", "")
        duration_m = int(metrics.total_elapsed_seconds // 60)
        duration_s = int(metrics.total_elapsed_seconds % 60)

        e = _html_escape
        storage_segment = f" | {e(str(storage))}" if storage else ""
        domain_label = get_scorecard_block(cs.get("workload_schema")).domain_label
        kind_note = ""
        if getattr(metrics, "record_kind", "run") == "benchmark":
            parent = _html_escape(str(metrics.parent_run_id or "unknown"), quote=True)
            kind_note = (
                '<div style="margin-bottom: 0.5rem;"><strong>Benchmark record</strong> of run '
                f"<code>{parent}</code>: the query benchmark is this record's own; the "
                "pipeline stages, sizes and timings are that run's.</div>"
            )

        return f"""
        <div style="margin-bottom: 1.5rem; color: var(--text-muted); font-size: 0.875rem;">
            {kind_note}<strong>{mode}</strong> pipeline |
            {domain_label} at scale {e(str(scale))} |
            {e(str(catalog))}-{e(str(table_fmt))}-{e(str(pipe_engine))}-{e(str(engine))}{storage_segment} |
            {duration_m}m {duration_s}s
        </div>
        """

    def _generate_sustained_detail_cards(self, pb, metrics: PipelineMetrics | None = None) -> str:
        """Generate detail cards for Pipeline Stages section (sustained mode only).

        Shows Ingest Ratio below the stage table.  Compute Efficiency and
        Total CPU-hours are now in the Layer 1 summary cards.
        """
        # An unmeasured ratio (no datagen row count) reads N/A, never a status.
        state = _ingest_ratio_state(pb)
        ratio_value = "N/A" if state == "unmeasured" else f"{pb.ingest_ratio:.2f}"
        ratio_badge = {
            "unmeasured": '<span style="color: var(--text-muted);">N/A</span>',
            "trickle_held": (
                '<span style="color: var(--warning);" '
                f'title="{_html_escape(pb.trickle_note() or "", quote=True)}">'
                "Held to trickle rate (not saturated)</span>"
            ),
            "trickle_unmeasured": (
                '<span style="color: var(--warning);">Held to trickle rate '
                "(silver pace unmeasured)</span>"
            ),
            "saturated": '<span style="color: var(--danger);">SATURATED</span>',
            "above": (
                '<span style="color: var(--warning);"'
                ' title="Bronze took more rows than the estimate of rows released by'
                " the window's end. The denominator is a mean-rate estimate (trickle"
                " files x mean rows per file, or continuous datagen's mean rate one"
                ' bronze trigger before the window end), not a count.">'
                f"{ratio_value} (bronze above released-rows estimate)</span>"
            ),
            "healthy": '<span style="color: var(--success);">Healthy</span>',
        }[state]

        from lakebench.reports import derived as dv

        e = _html_escape
        # The collector divides by the rows the trickle released when it
        # counted them, else by the generated corpus rows.
        ratio_basis = (
            "estimate: bronze rows / rows released by the window's end, "
            "estimated at the mean release rate"
            if pb.released_rows is not None
            else "bronze rows / generated corpus rows (released rows not recorded)"
        )
        coverage = pb.corpus_ingest_ratio
        coverage_value = (
            dv.pct(coverage, num_path="pipeline_benchmark.scores.corpus_ingest_ratio")
            if coverage is not None
            else "not recorded"
        )
        window = pb.window_seconds
        window_value = f"{window:,.0f}s" if window else "not recorded"
        sustained = (pb.config_snapshot or {}).get("sustained") or {}
        if metrics is not None and not sustained:
            sustained = (metrics.config_snapshot or {}).get("sustained") or {}
        files = sustained.get("max_files_per_trigger")
        trigger = sustained.get("bronze_trigger_interval")
        trickle = (
            f"trickle {files} file{'s' if files != 1 else ''} per {trigger} bronze trigger"
            if files and trigger
            else ""
        )
        load = (pb.config_snapshot or {}).get("offered_load") or {}
        if metrics is not None and not load:
            load = (metrics.config_snapshot or {}).get("offered_load") or {}
        dg = (pb.stage_capacity or {}).get("datagen") or {}
        parts: list[str] = []
        if load.get("declared_mb_s") is not None:
            parts.append(f"{float(load['declared_mb_s']):.1f} MB/s declared")
        if load.get("sized_mb_s") is not None:
            parts.append(f"{float(load['sized_mb_s']):.1f} MB/s datagen sized")
        if dg.get("measured_mb_s") is not None:
            parts.append(
                f"{float(dg['measured_mb_s']):.1f} MB/s datagen measured"
                + (" (fell short of sized)" if dg.get("fell_short") else "")
            )
        if trickle:
            parts.append(trickle)
        offered = "; ".join(parts) if parts else "not recorded"
        pace_card = _pace_card(pb)
        ttd_card = _time_to_detect_card(pb, metrics)
        excluded_html = ""
        if metrics is not None:
            from lakebench.config.support import MODE_NOTES

            workload = (metrics.config_snapshot or {}).get("workload_schema")
            note = MODE_NOTES.get((str(workload), "continuous"))
            if note:
                excluded_html = (
                    '<p style="color: var(--text-muted); font-size: 0.8rem; margin-top: 0.5rem;">'
                    f"Excluded in continuous mode: {e(note)}</p>"
                )
        return f"""
        <div class="cards" style="margin-top: 1.5rem;">
            <div class="card">
                <div class="card-label">Ingest Ratio{" (estimate)" if pb.released_rows is not None else ""}</div>
                <div class="card-value">{ratio_value}</div>
                <div class="card-delta" style="color: var(--text-muted);">
                    {ratio_badge}
                </div>
                <div class="card-hint">{ratio_basis}</div>
            </div>
            <div class="card">
                <div class="card-label">Corpus coverage</div>
                <div class="card-value">{coverage_value}</div>
                <div class="card-hint">share of the generated corpus the window took in</div>
            </div>
            <div class="card">
                <div class="card-label">Window</div>
                <div class="card-value">{window_value}</div>
                <div class="card-hint">measured continuous window</div>
            </div>
            <div class="card">
                <div class="card-label">Offered load</div>
                <div class="card-value" style="font-size: 1rem;">{e(offered)}</div>
                <div class="card-hint">the load Lakebench offered the pipeline, not a capacity</div>
            </div>
            {pace_card}
            {ttd_card}
        </div>
        {excluded_html}
        """

    # ------------------------------------------------------------------
    # Layer 2: Diagnosis sections
    # ------------------------------------------------------------------

    _STAGE_COLORS = {
        "datagen": "#94a3b8",
        "bronze": "#f59e0b",
        "silver": "#6366f1",
        "gold": "#eab308",
        "query": "#06b6d4",
        "ml-detect": "#ec4899",
        "train": "#10b981",
    }

    def _generate_bottleneck_section(self, metrics: PipelineMetrics) -> str:
        """Generate bottleneck identification section (Layer 2).

        Shows each stage's share of stage time (batch) or of micro-batch
        latency (continuous) and of requested core-seconds, as a stacked bar
        of the core-seconds with a call-out naming the dominant stage.
        """
        pb = metrics.pipeline_benchmark
        if not pb or not pb.stages:
            return ""

        is_sustained = self._is_sustained(metrics)
        e = _html_escape

        # Requested core-seconds: executors x cores x seconds for a Spark
        # stage. The query stage runs on the query engine, which has no
        # executors; on Trino its pod cores come from the config snapshot.
        # Spark Thrift and DuckDB record no query-engine cores, so their
        # query stage has no core-seconds and is left out of the shares.
        cs = metrics.config_snapshot or {}
        query_engine = str(cs.get("query_engine") or "")
        trino_cfg = cs.get("trino") or {}
        coord = trino_cfg.get("coordinator") or {}
        worker = trino_cfg.get("worker") or {}

        def _cores(v) -> float:
            try:
                return float(v)
            except (TypeError, ValueError):
                return 0.0

        trino_total_cores = _cores(coord.get("cpu")) + int(worker.get("replicas") or 0) * _cores(
            worker.get("cpu")
        )

        from lakebench.reports import derived as dv

        def _sp(i: int, key: str) -> str:
            return dv.path("pipeline_benchmark", "stages", i, key)

        stage_data = []
        for i, s in enumerate(pb.stages):
            if s.stage_name == "datagen" and is_sustained:
                continue
            cpu_sec: float | None
            if s.stage_name == "query":
                # Records without query_engine predate the other engines' query
                # stage, which only Trino had.
                if query_engine in ("trino", "") and trino_total_cores > 0:
                    cpu_sec = trino_total_cores * s.elapsed_seconds
                    cpu_terms = []
                    if "cpu" in coord:
                        cpu_terms.append(
                            dv.product(
                                dv.path("config_snapshot", "trino", "coordinator", "cpu"),
                                _sp(i, "elapsed_seconds"),
                            )
                        )
                    if "replicas" in worker and "cpu" in worker:
                        cpu_terms.append(
                            dv.product(
                                dv.path("config_snapshot", "trino", "worker", "replicas"),
                                dv.path("config_snapshot", "trino", "worker", "cpu"),
                                _sp(i, "elapsed_seconds"),
                            )
                        )
                else:
                    cpu_sec, cpu_terms = None, []
            else:
                cpu_sec = s.executor_count * s.executor_cores * s.elapsed_seconds
                cpu_terms = [
                    dv.product(
                        _sp(i, "executor_count"),
                        _sp(i, "executor_cores"),
                        _sp(i, "elapsed_seconds"),
                    )
                ]
            # Continuous: micro-batch latency in ms; a stage without one (the
            # query stage) has no latency and is left out of the latency
            # shares rather than adding its seconds to milliseconds.
            weight: float | None
            if is_sustained:
                use = s.latency_ms is not None and s.latency_ms > 0
                weight = s.latency_ms if use else None
                weight_path = _sp(i, "latency_ms")
            else:
                weight = s.elapsed_seconds
                weight_path = _sp(i, "elapsed_seconds")
            stage_data.append(
                {
                    "name": s.stage_name,
                    "weight": weight,
                    "weight_path": weight_path,
                    "cpu_sec": cpu_sec,
                    "cpu_terms": cpu_terms,
                }
            )

        if not stage_data:
            return ""

        timed = [d for d in stage_data if d["weight"] is not None]
        costed = [d for d in stage_data if d["cpu_sec"] is not None]
        total_weight = sum(d["weight"] for d in timed)
        total_cpu = sum(d["cpu_sec"] for d in costed)
        weight_den = [d["weight_path"] for d in timed]
        cpu_den = [t for d in costed for t in d["cpu_terms"]]

        for d in stage_data:
            d["weight_pct"] = (
                d["weight"] / total_weight * 100
                if total_weight and d["weight"] is not None
                else 0.0
            )
            d["cpu_pct"] = (
                d["cpu_sec"] / total_cpu * 100 if total_cpu and d["cpu_sec"] is not None else 0.0
            )

        def _share(d: dict, key: str, digits: int) -> str:
            if key == "weight":
                if d["weight"] is None:
                    return "-"
                return dv.pct(
                    d["weight"],
                    total_weight,
                    num_path=d["weight_path"],
                    den_path=weight_den,
                    digits=digits,
                    missing="-",
                )
            if d["cpu_sec"] is None:
                return "-"
            return dv.pct(
                d["cpu_sec"],
                total_cpu,
                num_path=d["cpu_terms"],
                den_path=cpu_den,
                digits=digits,
                missing="-",
            )

        time_dim = "micro-batch latency" if is_sustained else "stage time"
        cpu_dim = "requested core-seconds"
        # Continuous stages run at once, so latency is the dimension that
        # names the bottleneck; batch stages run in turn, so core-seconds.
        key = "weight_pct" if is_sustained else "cpu_pct"
        ranked = (
            sorted(timed if is_sustained else costed, key=lambda d: d[key], reverse=True)
            or stage_data
        )
        dominant = ranked[0]
        dim_label = time_dim if is_sustained else cpu_dim
        dom_pct = dominant[key]
        if is_sustained and not timed:
            callout = "No stage recorded a micro-batch latency, so none is named the bottleneck."
        elif len(ranked) >= 2 and abs(ranked[0][key] - ranked[1][key]) < 10:
            callout = (
                f"No single bottleneck: the stages' shares of {dim_label} are within 10 points."
            )
        elif dom_pct >= 50 and dominant["weight"] is not None and dominant["cpu_sec"] is not None:
            callout = (
                f"{e(dominant['name'].capitalize())} took {_share(dominant, 'weight', 0)} "
                f"of {time_dim} and {_share(dominant, 'cpu', 0)} of {cpu_dim}."
            )
        else:
            callout = (
                f"{e(dominant['name'].capitalize())} is the largest stage at "
                f"{_share(dominant, 'weight' if is_sustained else 'cpu', 0)} of {dim_label}."
            )

        # Stacked bar: each stage's share of requested core-seconds. The flex
        # weights are layout, not page text; the legend carries the numbers.
        bar_segments = []
        for d in costed:
            color = self._STAGE_COLORS.get(d["name"], "#94a3b8")
            bar_segments.append(
                f'<div style="flex: {d["cpu_pct"]:.2f}; background: {color}; '
                f'height: 28px; min-width: 0;" '
                f'title="{e(d["name"])}: share of requested core-seconds"></div>'
            )

        legend_items = []
        for d in costed:
            color = self._STAGE_COLORS.get(d["name"], "#94a3b8")
            legend_items.append(
                f'<span style="display: inline-flex; align-items: center; margin-right: 1rem;">'
                f'<span style="width: 12px; height: 12px; background: {color}; '
                f'border-radius: 2px; margin-right: 0.3rem; display: inline-block;"></span>'
                f"{e(d['name'])} ({_share(d, 'cpu', 0)})</span>"
            )
        excluded = [d["name"] for d in stage_data if d["cpu_sec"] is None]
        excluded_note = (
            f" Not in the bar: {e(', '.join(excluded))} (the "
            f"{e(query_engine + ' ' if query_engine else '')}query engine records no cores)."
            if excluded
            else ""
        )

        weight_col = "Latency" if is_sustained else "Time (s)"
        table_rows = ""
        for d in stage_data:
            if d["weight"] is None:
                weight_str = "-"
            elif is_sustained:
                weight_str = _format_duration_ms(d["weight"])
            else:
                weight_str = f"{d['weight']:,.0f}s"
            cpu_str = (
                dv.total(d["cpu_sec"], paths=d["cpu_terms"]) if d["cpu_sec"] is not None else "-"
            )
            table_rows += (
                f"<tr><td>{e(d['name'])}</td>"
                f"<td>{weight_str}</td>"
                f"<td>{_share(d, 'weight', 1)}</td>"
                f"<td>{cpu_str}</td>"
                f"<td>{_share(d, 'cpu', 1)}</td></tr>"
            )
        bar_html = "".join(bar_segments)
        legend_html = "".join(legend_items)

        return f"""
        <section>
            <h2>Bottleneck Identification</h2>
            <p style="margin-bottom: 1rem; color: var(--text-muted); font-style: italic;">
                {callout}
            </p>
            <div style="font-size: 0.75rem; color: var(--text-muted); margin-bottom: 0.25rem;">
                Bar: each stage's share of requested core-seconds (executors x cores x
                seconds; Trino pod cores x seconds for a Trino query stage), not of time.{excluded_note}
            </div>
            <div style="display: flex; width: 100%; border-radius: 4px; overflow: hidden; margin-bottom: 0.75rem;">
                {bar_html}
            </div>
            <div style="font-size: 0.75rem; color: var(--text-muted); margin-bottom: 1rem;">
                {legend_html}
            </div>
            <table>
                <thead>
                    <tr>
                        <th>Stage</th>
                        <th>{weight_col}</th>
                        <th>% of {time_dim}</th>
                        <th>Requested core-sec</th>
                        <th>% of {cpu_dim}</th>
                    </tr>
                </thead>
                <tbody>
                    {table_rows}
                </tbody>
            </table>
        </section>
        """

    def _generate_maintenance_section(self, metrics: PipelineMetrics) -> str:
        """Generate table maintenance scoring section.

        Always states the maintenance policy the run was measured under, and
        for a continuous Delta run that it had no effective maintenance.
        """
        pb = metrics.pipeline_benchmark
        policy_rows = [
            "<tr><td>Maintenance policy</td>"
            f'<td><code class="mono">{_html_escape(metrics.maintenance_policy_id)}</code></td></tr>'
        ]
        cs = metrics.config_snapshot or {}
        # Continuous Delta has no effective maintenance under every policy but
        # the legacy one, which vacuumed at the requested retention.
        delta_limitation = (
            cs.get("table_format") == "delta"
            and metrics.maintenance_policy_id != LEGACY_MAINTENANCE_POLICY_ID
        )
        if self._is_sustained(metrics):
            from lakebench.reports.scorecard import continuous_trend_rows

            if delta_limitation:
                policy_rows.append(
                    "<tr><td>Continuous maintenance</td>"
                    f"<td>{DELTA_CONTINUOUS_NO_MAINTENANCE}</td></tr>"
                )
            policy_rows.extend(continuous_trend_rows(pb, delta_limitation=delta_limitation))
        if not pb:
            return self._maintenance_table(policy_rows)

        maint_elapsed = pb.maintenance_elapsed_seconds
        pre_files = pb.pre_compaction_file_count
        post_files = pb.post_compaction_file_count
        pre_qph = pb.pre_compaction_qph
        post_qph = pb.post_compaction_qph
        value_pct = pb.maintenance_value_pct

        # Only the policy to show if maintenance didn't run
        if maint_elapsed == 0 and pre_files == 0:
            return self._maintenance_table(policy_rows)

        rows = list(policy_rows)
        if pre_files > 0:
            rows.append(f"<tr><td>Files before</td><td>{pre_files:,}</td></tr>")
        if post_files > 0:
            rows.append(f"<tr><td>Files after</td><td>{post_files:,}</td></tr>")
        if pre_files > 0 and post_files > 0:
            from lakebench.reports import derived as dv

            ratio_html = dv.ratio(
                pre_files,
                post_files,
                a_path="pipeline_benchmark.scores.pre_compaction_file_count",
                b_path="pipeline_benchmark.scores.post_compaction_file_count",
            )
            rows.append(f"<tr><td>Compaction ratio</td><td>{ratio_html}</td></tr>")
        if maint_elapsed > 0:
            rows.append(f"<tr><td>Maintenance time</td><td>{maint_elapsed:.0f}s</td></tr>")
        if pb.maintenance_stopped:
            # Holds for the headline QpH too: it was measured after this.
            rows.append(
                "<tr><td>Maintenance outcome</td>"
                '<td style="color: var(--danger); font-weight: 600">stopped before '
                f"completion ({_html_escape(pb.maintenance_stop_reason)}); QpH measured after "
                "maintenance may include a statement still running</td></tr>"
            )
        if pb.maintenance_live_streams:
            rows.append(
                "<tr><td>Streams during maintenance</td>"
                '<td style="color: var(--danger); font-weight: 600">live '
                f"({_html_escape(pb.maintenance_live_streams_reason)}); QpH measured after "
                "maintenance ran with writers active</td></tr>"
            )
        # Pre and post QpH are each over the queries that round ran, which can
        # be different sets (a pre round of 8 against a post round of 12), so
        # each carries its query count and the change is the paired figure,
        # over the queries both rounds ran.
        from lakebench.reports import derived as dv

        pre_bench = pb.pre_compaction_benchmark or {}
        pre_queries = pre_bench.get("queries") if isinstance(pre_bench, dict) else None
        post_queries = pb.query_benchmark.queries if pb.query_benchmark else None

        def _ok_names(queries) -> list[str] | None:
            # QpH is taken over the queries that succeeded.
            if not isinstance(queries, list):
                return None
            return [
                str(q.get("name"))
                for q in queries
                if isinstance(q, dict) and q.get("success", False)
            ]

        pre_ok = _ok_names(pre_queries)
        post_ok = _ok_names(post_queries)
        pre_n = len(pre_ok) if pre_ok is not None else None
        post_n = len(post_ok) if post_ok is not None else None

        def _over(n: int | None, p: str) -> str:
            if not n:
                return ""
            return f" (over {dv.count(n, path=f'{p}[*].success', where='truthy')} queries)"

        if pre_qph > 0:
            rows.append(
                f"<tr><td>Pre-compaction QpH{_over(pre_n, 'pipeline_benchmark.pre_compaction_benchmark.queries')}</td>"
                f"<td>{pre_qph:.1f}</td></tr>"
            )
        if post_qph > 0:
            label = (
                f"Post-compaction QpH{_over(post_n, 'pipeline_benchmark.query_benchmark.queries')}"
            )
            caveat = _post_qph_caveat(pb)
            if caveat:
                rows.append(
                    f"<tr><td>{label}</td><td>{post_qph:.1f} "
                    '<span style="color: var(--danger); font-weight: 600">'
                    f"(warning: {_html_escape(caveat)}, so this is not a clean "
                    "measurement)</span></td></tr>"
                )
            else:
                rows.append(f"<tr><td>{label}</td><td>{post_qph:.1f}</td></tr>")
        if (
            pre_qph > 0
            and post_qph > 0
            and pre_ok is not None
            and post_ok is not None
            and set(pre_ok) != set(post_ok)
        ):
            rows.append(
                "<tr><td>Pre and post QpH</td><td>unpaired: the two rounds' successful "
                "queries differ, so the ratio of these two QpH figures is not the "
                "maintenance effect; only a paired change is</td></tr>"
            )
        paired = pb.maintenance_paired_queries
        paired_label = (
            f"QpH change, paired over {paired:,} queries" if paired else "QpH change, paired"
        )
        if value_pct is not None and pre_qph > 0:
            color = "var(--success)" if value_pct > 0 else "var(--danger)"
            value_html = dv.pct(
                value_pct,
                num_path="pipeline_benchmark.scores.maintenance_value_pct",
                scale=1.0,
                signed=True,
            )
            rows.append(
                f"<tr><td>{paired_label}</td>"
                f'<td style="color: {color}; font-weight: 600">{value_html}</td></tr>'
            )
        elif pre_qph > 0 and pb.maintenance_value_reason:
            rows.append(
                f"<tr><td>{paired_label}</td>"
                f"<td>not reported ({_html_escape(pb.maintenance_value_reason)})</td></tr>"
            )
        settle_s = pb.maintenance_settle_seconds
        if settle_s is not None:
            detail = pb.maintenance_settle or {}
            probes = detail.get("probes") or []
            times = ", ".join(
                "fail" if p.get("seconds") is None else f"{p['seconds']:.1f}s" for p in probes
            )
            if pb.maintenance_settled and pb.maintenance_settle_verified is False:
                state = (
                    f"probes stable after {settle_s:.0f}s (unverified: no "
                    "pre-maintenance time to compare against)"
                )
            elif pb.maintenance_settled:
                state = f"settled after {settle_s:.0f}s"
            elif pb.maintenance_settle_capped:
                state = f"did not settle within {float(detail.get('max_seconds', settle_s)):.0f}s"
            else:
                state = f"did not settle ({detail.get('reason') or 'unknown'})"
            rows.append(
                "<tr><td>Storage settle wait</td>"
                f"<td>{_html_escape(state)}; not counted in time to value</td></tr>"
            )
            if probes:
                rows.append(
                    f"<tr><td>Settle probes ({_html_escape(str(detail.get('probe_query', '')))})</td>"
                    f"<td>{_html_escape(times)}</td></tr>"
                )

        return self._maintenance_table(rows)

    @staticmethod
    def _maintenance_table(rows: list[str]) -> str:
        if not rows:
            return ""
        table_rows = "\n                    ".join(rows)
        return f"""
        <section>
            <h2>Table Maintenance</h2>
            <table>
                <thead>
                    <tr><th>Metric</th><th>Value</th></tr>
                </thead>
                <tbody>
                    {table_rows}
                </tbody>
            </table>
        </section>
        """

    def _generate_data_validity_section(self, metrics: PipelineMetrics) -> str:
        """Generate data validity panel (Layer 2).

        Green/red indicators showing whether the run's numbers can be
        trusted for cross-run comparison.
        """
        pb = metrics.pipeline_benchmark
        is_sustained = self._is_sustained(metrics)

        indicators: list[tuple[str, str, str]] = []  # (label, status_class, value)

        # Scale Ratio / Ingest Ratio
        if is_sustained and pb:
            state = _ingest_ratio_state(pb)
            r = "" if state == "unmeasured" else f"{pb.ingest_ratio:.2f}"
            indicators.append(
                {
                    "unmeasured": ("Ingest Ratio", "status-warning", "N/A unmeasured"),
                    "trickle_held": ("Ingest Ratio", "status-warning", f"{r} held to trickle rate"),
                    "trickle_unmeasured": (
                        "Ingest Ratio",
                        "status-warning",
                        f"{r} trickle, silver unmeasured",
                    ),
                    "saturated": ("Ingest Ratio", "status-failed", f"{r} SATURATED"),
                    "above": (
                        "Ingest Ratio",
                        "status-warning",
                        f'{r} <span title="Bronze took more rows than the'
                        " estimate of rows released by the window's end (a mean-rate"
                        ' estimate, not a count)">(above released-rows estimate)</span>',
                    ),
                    "healthy": ("Ingest Ratio", "status-success", f"{r} Healthy"),
                }[state]
            )
        elif pb:
            ratio = pb.scale_ratio
            if not ratio:
                # 0 means the bronze size was not measured, not a full corpus.
                indicators.append(("Scale Ratio", "status-warning", "Unmeasured"))
            elif ratio < 0.95:
                indicators.append(
                    ("Scale Ratio", "status-failed", f"{_scale_ratio_pct(ratio)} INCOMPLETE")
                )
            elif ratio > SCALE_RATIO_HIGH:
                indicators.append(
                    (
                        "Scale Ratio",
                        "status-warning",
                        f"{_scale_ratio_pct(ratio)} above the scale (more data than the scale asks for)",
                    )
                )
            else:
                indicators.append(
                    ("Scale Ratio", "status-success", f"{_scale_ratio_pct(ratio)} Complete")
                )

        from lakebench.reports import derived as dv

        # Job success
        if is_sustained and metrics.streaming:
            total = len(metrics.streaming)
            passed = len([s for s in metrics.streaming if s.success])
            cls = "status-success" if passed == total else "status-failed"
            indicators.append(("Continuous jobs", cls, _passed_of(passed, total, "streaming")))
        elif metrics.jobs:
            total = len(metrics.jobs)
            passed = len([j for j in metrics.jobs if j.success])
            cls = "status-success" if passed == total else "status-failed"
            indicators.append(("Batch Jobs", cls, _passed_of(passed, total, "jobs")))

        # Failed queries
        if metrics.benchmark_error:
            indicators.append(("Benchmark", "status-failed", "Did not complete, no QpH"))
        if metrics.benchmark:
            failed = len(
                [
                    q
                    for q in (metrics.benchmark.queries or [])
                    if isinstance(q, dict) and not q.get("success", True)
                ]
            )
            cls = "status-success" if failed == 0 else "status-failed"
            failed_html = dv.count(failed, path="benchmark.queries[*].success", where="falsy")
            indicators.append(("Query Failures", cls, f"{failed_html} failed"))

        # Benchmark rounds validity
        if pb and pb.benchmark_rounds:
            n_rounds = len(pb.benchmark_rounds)
            rounds_html = dv.count(n_rounds, path="pipeline_benchmark.benchmark_rounds")
            if n_rounds < 4:
                indicators.append(
                    (
                        "Benchmark Rounds",
                        "status-warning",
                        f"{rounds_html} rounds completed (fewer than 4: no QpH degradation recorded)",
                    )
                )
            else:
                indicators.append(
                    (
                        "Benchmark Rounds",
                        "status-success",
                        f"{rounds_html} rounds completed",
                    )
                )

        if not indicators:
            return ""

        indicator_html = []
        for label, cls, value in indicators:
            # status-warning uses the warning color
            if cls == "status-warning":
                style = "background: #fef3c7; color: var(--warning);"
            elif cls == "status-success":
                style = "background: #dcfce7; color: var(--success);"
            else:
                style = "background: #fecaca; color: var(--danger);"

            indicator_html.append(
                f'<div style="display: flex; align-items: center; gap: 0.5rem; '
                f'padding: 0.5rem 1rem; border-radius: 0.375rem; {style}">'
                f"<strong>{label}:</strong> {value}</div>"
            )

        return f"""
        <section>
            <h2>Data Validity</h2>
            <div style="display: flex; flex-wrap: wrap; gap: 0.75rem;">
                {"".join(indicator_html)}
            </div>
        </section>
        """

    # ------------------------------------------------------------------
    # Layer 2: Stability & Contention (sustained mode only)
    # ------------------------------------------------------------------

    def _render_line_chart_svg(
        self,
        values: list[float],
        label: str,
        color: str = "#2563eb",
        width: int = 700,
        height: int = 200,
        fmt: str = ",.0f",
        first_x: int = 0,
    ) -> str:
        """*values* as an inline SVG line chart with dots (no scripts), or ""
        below two points. *fmt* formats the y labels; *first_x* is the label of
        the first point."""
        if len(values) < 2:
            return ""

        margin_l, margin_r, margin_t, margin_b = 60, 60, 20, 40
        plot_w = width - margin_l - margin_r
        plot_h = height - margin_t - margin_b
        n = len(values)
        lo, hi = min(values), max(values)
        if lo == hi:
            lo -= 1
            hi += 1
        span = hi - lo or 1

        def xy(i: int, v: float) -> tuple[float, float]:
            return (
                margin_l + (i / max(n - 1, 1)) * plot_w,
                margin_t + plot_h - ((v - lo) / span) * plot_h,
            )

        pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in (xy(i, v) for i, v in enumerate(values)))
        dots = "".join(
            f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3" fill="{color}"/>'
            for x, y in (xy(i, v) for i, v in enumerate(values))
        )
        y_labels = ""
        for i in range(3):
            frac = i / 2
            y_labels += (
                f'<text x="{margin_l - 8}" y="{margin_t + plot_h - frac * plot_h + 4}" '
                f'text-anchor="end" fill="{color}" font-size="10">{lo + frac * (hi - lo):{fmt}}</text>'
            )
        x_labels = "".join(
            f'<text x="{margin_l + (i / max(n - 1, 1)) * plot_w}" y="{margin_t + plot_h + 18}" '
            f'text-anchor="middle" fill="#64748b" font-size="10">{first_x + i}</text>'
            for i in range(n)
        )
        return (
            f'<svg viewBox="0 0 {width} {height}" xmlns="http://www.w3.org/2000/svg" '
            f'style="width: 100%; max-width: {width}px; height: auto;">'
            f'<rect x="{margin_l}" y="{margin_t}" width="{plot_w}" height="{plot_h}" '
            f'fill="none" stroke="#e2e8f0"/>'
            f"{y_labels}{x_labels}"
            f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="2"/>'
            f"{dots}"
            f'<text x="{margin_l}" y="{height - 2}" fill="{color}" font-size="11">{label}</text>'
            f"</svg>"
        )

    # ------------------------------------------------------------------
    # Loop mode: the iteration table and the curves over iterations
    # ------------------------------------------------------------------

    _LOOP_STAGE_COLORS = {
        "bronze-verify": "bronze",
        "silver-build": "silver",
        "ml-detect": "ml-detect",
        "gold-finalize": "gold",
        "tag": "datagen",
        "train": "train",
    }

    def _generate_loop_section(self, metrics: PipelineMetrics) -> str:
        """The loop table (the terminal's columns and values), one chart per
        headline curve and the alert volume per iteration. Only a loop run has
        it."""
        pb = metrics.pipeline_benchmark
        if not pb or pb.pipeline_mode != "loop":
            return ""
        cycles = [c for c in metrics.cycles or [] if getattr(c, "loop", None)]
        if not cycles:
            return ""
        from lakebench.metrics import loop_record as LR

        e = _html_escape
        names, rows, n_headline = LR.loop_table_rows(cycles)
        head = "".join(
            f'<th style="{"border-left: 2px solid var(--border);" if i == n_headline else ""}">'
            f"{e(n)}</th>"
            for i, n in enumerate(names)
        )
        body = "".join(
            "<tr>"
            + "".join(
                f'<td style="{"border-left: 2px solid var(--border);" if i == n_headline else ""}">'
                f"{e(v)}</td>"
                for i, v in enumerate(row)
            )
            + "</tr>"
            for row in rows
        )
        hint = "font-size: 0.8rem; color: var(--text-muted); margin-bottom: 0.75rem;"
        table = f"""
            <p style="{hint}">
                One row per iteration. Month is the month the newest data falls in; the
                months before it are complete. A dash is a value that was not measured.
                Columns after the bar are business results: alerts raised, escalations and
                pending alerts from the simulated investigation. ML is the number of
                model alerts raised that iteration; model is the decision: v&lt;k&gt; for
                a promotion, = for a kept model, a dash before the first.
            </p>
            <table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"""

        systems = [(c.loop.get("system") or {}) for c in cycles]
        first_x = int(cycles[0].loop.get("k") or 1)

        def curve(title: str, values: list, label: str, fmt: str, note: str) -> str:
            points = [v for v in values if v is not None]
            if len(points) < 2 or len(points) != len(values):
                chart = (
                    f'<p style="{hint}">Not shown: fewer than two iterations measured it, '
                    f"or one iteration did not.</p>"
                )
            else:
                chart = self._render_line_chart_svg(
                    [float(v) for v in values], e(label), fmt=fmt, first_x=first_x
                )
            return f'<h3>{e(title)}</h3><p style="{hint}">{note} X-axis: iteration.</p>{chart}'

        # Business seconds per million history rows, one bar per iteration
        # stacked by stage; the bar lengths share one scale.
        bars = []
        totals = []
        for c, sys_ in zip(cycles, systems, strict=True):
            mrows = (c.loop.get("history_rows") or 0) / 1e6
            by_stage = ((sys_.get("spark") or {}).get("by_stage")) or {}
            stages = {
                name: st["seconds"] / mrows
                for name, st in by_stage.items()
                if mrows and st.get("load_class") == "business" and st.get("seconds") is not None
            }
            totals.append((sys_.get("normalised") or {}).get("business_seconds_per_mrow"))
            bars.append((c.loop.get("k"), stages))
        scale = max((sum(st.values()) for _, st in bars), default=0.0) or 1.0
        bar_rows = ""
        for (k, stages), total in zip(bars, totals, strict=True):
            segments = "".join(
                f'<div style="flex: {sec:.4f}; background: '
                f"{self._STAGE_COLORS.get(self._LOOP_STAGE_COLORS.get(name, 'datagen'), '#94a3b8')}"
                f'; height: 22px; min-width: 0;" title="{e(name)}: {sec:.1f} s per million rows">'
                f"</div>"
                for name, sec in stages.items()
            )
            width = sum(stages.values()) / scale * 100
            shown = "-" if total is None else f"{total:.1f}"
            bar_rows += (
                '<div style="display: flex; align-items: center; margin-bottom: 0.3rem;">'
                f'<span style="width: 5rem; font-size: 0.8rem;">iteration {e(str(k))}</span>'
                f'<div style="flex: 1;"><div style="display: flex; width: {width:.1f}%; '
                f'border-radius: 3px; overflow: hidden;">{segments}</div></div>'
                f'<span style="width: 5rem; text-align: right; font-size: 0.8rem;">{shown}</span>'
                "</div>"
            )
        legend = "".join(
            f'<span style="display: inline-flex; align-items: center; margin-right: 1rem;">'
            f'<span style="width: 12px; height: 12px; border-radius: 2px; margin-right: 0.3rem; '
            f"display: inline-block; background: "
            f'{self._STAGE_COLORS[color]};"></span>{e(name)}</span>'
            for name, color in self._LOOP_STAGE_COLORS.items()
        )
        business = f"""
            <h3>Business seconds per million history rows, by stage</h3>
            <p style="{hint}">
                Bars: normalised per million rows of silver history, split by stage; the
                number at the right is the total. Below the bars: absolute business seconds
                per iteration.
            </p>
            <div style="font-size: 0.75rem; color: var(--text-muted); margin-bottom: 0.5rem;">
                {legend}
            </div>
            {bar_rows}
            <h3>Business seconds per iteration</h3>
            {
            curve(
                "Business seconds per iteration",
                [(s_.get("spark") or {}).get("business_seconds") for s_ in systems],
                "business seconds",
                ",.0f",
                "Absolute seconds of the business Spark stages.",
            ).split("</h3>", 1)[1]
        }"""

        def series(key: str) -> list:
            return [(s_.get("normalised") or {}).get(key) for s_ in systems]

        curves = (
            curve(
                "Investigator p50 (seconds)",
                [s_.get("investigator_p50_s") for s_ in systems],
                "seconds",
                ",.2f",
                "The slowest investigator query's median over the sessions.",
            )
            + curve(
                "Maintenance seconds per GB of silver",
                series("maintenance_s_per_gb"),
                "seconds per GB",
                ",.2f",
                "Table maintenance time over the current size of silver.",
            )
            + curve(
                "Metadata bytes per GB of silver",
                series("metadata_bytes_per_gb"),
                "bytes per GB",
                ",.0f",
                "Iceberg metadata bytes over the current size of silver.",
            )
        )

        per_rule = [LR.alerts_by_rule(c) for c in cycles]
        rules = sorted({r for counts in per_rule for r in counts})
        iter_head = "".join(f"<th>{e(str(c.loop.get('k')))}</th>" for c in cycles)
        rule_rows = "".join(
            f"<tr><td>{e(rule)}</td>"
            + "".join(f"<td>{counts[rule] if rule in counts else '-'}</td>" for counts in per_rule)
            + "</tr>"
            for rule in rules
        )
        alerts = f"""
            <h3>Alerts per iteration by rule</h3>
            <p style="{hint}">
                Alerts each rule raised in each iteration's gold-finalize. ML1_model is the
                model's alerts. A dash means the rule raised none in that iteration or none
                was recorded.
            </p>
            <table>
                <thead><tr><th>Rule</th>{iter_head}</tr></thead>
                <tbody>{rule_rows}</tbody>
            </table>"""

        return f"""
        <section>
            <h2>Loop iterations</h2>
            {table}
            {business}
            {curves}
            {alerts}
        </section>
        """

    def _generate_stability_section(self, metrics: PipelineMetrics) -> str:
        """Generate stability over time section (Layer 2, sustained mode only).

        Shows the QpH trend across in-stream benchmark rounds. The per-round
        gold event-date age is not plotted: it is corpus event time, not
        freshness, and rises with the wall clock whatever the pipeline does.
        """
        if not self._is_sustained(metrics):
            return ""

        pb = metrics.pipeline_benchmark
        if not pb or not pb.benchmark_rounds:
            return ""
        # The rounds behind the composite (and the degradation figure): a
        # round with no QpH or, for AML, a smaller query set stays out.
        qph_values = [r.qph for r in pb.composite_rounds()]
        if len(qph_values) < 2:
            return ""

        chart = self._render_line_chart_svg(qph_values, "QpH")

        if not chart:
            return ""

        # The degradation the record holds (first-half against second-half
        # median QpH, computed once by the collector); the page computes no
        # trend of its own.
        from lakebench.reports import derived as dv

        degradation = pb.qph_degradation_pct
        if degradation is not None:
            trend = (
                "QpH degradation, first-half to second-half median: "
                + dv.pct(
                    degradation,
                    num_path="pipeline_benchmark.scores.qph_degradation_pct",
                    scale=1.0,
                )
                + " (positive is slower; recorded)."
            )
        else:
            trend = (
                "QpH degradation not recorded (it needs at least 4 rounds and a QpH "
                "in each half of them)."
            )

        trend_html = (
            f'<p style="color: var(--text-muted); font-style: italic; margin-top: 0.75rem;">'
            f"{trend}</p>"
        )

        return f"""
        <section>
            <h2>Stability Over Time</h2>
            <p style="color: var(--text-muted); font-size: 0.8rem; margin-bottom: 0.75rem;">
                X-axis: round index
            </p>
            {chart}
            {trend_html}
        </section>
        """

    def _generate_contention_section(self, metrics: PipelineMetrics) -> str:
        """Generate Q9 contention map (Layer 2, sustained mode only).

        Shows Q9 contention events across benchmark rounds.
        """
        if not self._is_sustained(metrics):
            return ""

        pb = metrics.pipeline_benchmark
        if not pb or not pb.benchmark_rounds:
            return ""

        rounds_with_meta = [(i, r) for i, r in enumerate(pb.benchmark_rounds) if r.round_meta]

        contention_count = len(
            [r for _, r in rounds_with_meta if r.round_meta.q9_contention_observed]
        )

        if contention_count == 0:
            return ""

        total = len(rounds_with_meta)
        from lakebench.reports import derived as dv

        rounds_path = "pipeline_benchmark.benchmark_rounds[*].round_meta"
        contention_html = dv.count(
            contention_count, path=f"{rounds_path}.q9_contention_observed", where="truthy"
        )
        total_html = dv.count(total, path=rounds_path, where="truthy")
        pct_html = dv.pct(
            contention_count,
            total,
            num_path=dv.counted("truthy", f"{rounds_path}.q9_contention_observed"),
            den_path=dv.counted("truthy", rounds_path),
            digits=0,
        )

        rows = []
        for idx, r in rounds_with_meta:
            meta = r.round_meta
            if not meta.q9_contention_observed:
                continue
            ts = _html_escape(str(meta.timestamp or "-"))
            freshness = (
                f"{meta.gold_event_age_seconds / 86400:.1f} d"
                if (meta.gold_event_age_seconds or 0) > 0
                else "-"
            )
            if meta.q9_retry_used:
                status = '<span style="color: var(--warning);">retry</span>'
            else:
                status = '<span style="color: var(--danger);">FAIL</span>'
            rows.append(
                f"<tr><td>{idx}</td><td>{ts}</td><td>{status}</td><td>{freshness}</td></tr>"
            )

        return f"""
        <section>
            <h2>Q9 Contention</h2>
            <p style="margin-bottom: 0.75rem;">
                Q9 contention observed in <strong>{contention_html}</strong> of
                {total_html} rounds ({pct_html}).
            </p>
            <table>
                <thead>
                    <tr>
                        <th>Round</th>
                        <th>Time</th>
                        <th>Q9 Status</th>
                        <th title="Query time minus gold's newest event date: corpus event time, not freshness">Gold event age</th>
                    </tr>
                </thead>
                <tbody>
                    {"".join(rows)}
                </tbody>
            </table>
            <p style="color: var(--text-muted); font-size: 0.75rem; margin-top: 0.75rem; font-style: italic;">
                Gold table was being rewritten during {pct_html} of query rounds.
                Benchmark rounds are offset by half the gold refresh interval to
                minimize overlap.
            </p>
        </section>
        """

    def _generate_html(
        self,
        metrics: PipelineMetrics,
        platform_metrics: dict | None = None,
    ) -> str:
        """Generate HTML content.

        Args:
            metrics: Pipeline metrics
            platform_metrics: Optional platform metrics dict from PlatformCollector

        Returns:
            HTML string
        """
        from lakebench.metrics.verdict import compute_verdict
        from lakebench.reports.front_matter import front_matter

        # Computed once and handed to every section that reads them. The
        # badge says what the front matter says: the strictest of the stored
        # and the recomputed verdict.
        verdict = compute_verdict(metrics)
        fm = front_matter(metrics, verdict)
        try:
            record = metrics.to_dict()
        except Exception:  # noqa: BLE001 - the sections that read it are then left out
            record = None
        parts = self._generate_summary(metrics, fm.verdict, fm.reasons)
        tiles = self._build_tiles(metrics, record, verdict, parts)

        run_context_html = self._generate_run_context(metrics)
        jobs_html = self._generate_jobs_table(metrics)
        streaming_html = self._generate_streaming_table(metrics)
        queries_html = self._generate_queries_table(metrics)
        benchmark_html = self._generate_benchmark_section(metrics)
        benchmark_rounds_html = self._generate_benchmark_rounds_section(metrics)
        pipeline_bench_html = self._generate_pipeline_benchmark_section(metrics, fm.verdict)
        summary_html = parts.html
        config_html = (
            self._generate_storage_io_section(record)
            + self._generate_storage_multiple_section(metrics)
            + self._generate_resources_section(metrics)
            + self._generate_config_section(metrics)
            + self._generate_experiment_section(metrics)
        )
        platform_html = self._generate_platform_section(platform_metrics)
        # Layer 2: Diagnosis
        bottleneck_html = self._generate_bottleneck_section(metrics)
        maintenance_html = self._generate_maintenance_section(metrics)
        validity_html = self._generate_data_validity_section(metrics)
        stability_html = self._generate_stability_section(metrics)
        loop_html = self._generate_loop_section(metrics)
        contention_html = self._generate_contention_section(metrics)
        overall_passed = fm.verdict == "PASSED"
        warnings = fm.warnings
        fail_reasons = fm.reasons
        if overall_passed and not warnings:
            _badge_cls = "status-success"
            _badge_text = "PASSED"
            _badge_tip = "Pipeline completed, data complete (ingest/scale ratio 0.95-1.05), all jobs succeeded, no failed queries"
        elif overall_passed and warnings:
            _badge_cls = "status-warning"
            _badge_text = "WARNING"
            _badge_tip = "; ".join(warnings)
        else:
            _badge_cls = "status-failed"
            _badge_text = fm.verdict
            _badge_tip = "; ".join(fail_reasons)
        _badge_tip = _html_escape(_badge_tip, quote=True)

        # Confidence chip next to the verdict badge: n=1 -> single_run,
        # n>=3 -> replicated_n=N, n>=5 with sub-10% spread -> high.
        from lakebench.reports.formatter import confidence_chip_html

        # The chip counts independent runs only (invariant 7): in-stream
        # rounds and samples inside one run are never replication.
        _n_runs = n_runs_of(metrics) or 1
        _confidence_chip = confidence_chip_html(_n_runs)

        _read_first_html = self._generate_read_first_panel(metrics, fm=fm)
        pace = next((t for t in tiles or () if t.label == "Pace"), None)
        _tabs_html, _replay_html, _score_open, _score_close = self._generate_view_shell(
            record, None if pace is None or pace.evidence == "nr" else pace
        )
        _tiles_html = self._render_tiles(tiles)

        html = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Lakebench Scorecard - {_html_escape(str(metrics.deployment_name))}</title>
    <style>
        :root {{
            --primary: #257553;
            --success: #257553;
            --danger: #dc2626;
            --warning: #d97706;
            --bg: #f2f3ef;
            --card-bg: #ffffff;
            --text: #1c332c;
            --text-muted: #6e8173;
            --border: #dce5dd;
        }}

        * {{
            box-sizing: border-box;
            margin: 0;
            padding: 0;
        }}

        body {{
            font-family: Inter, ui-sans-serif, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
            background: var(--bg);
            color: var(--text);
            line-height: 1.6;
            padding: 2rem;
        }}

        .container {{
            max-width: 1200px;
            margin: 0 auto;
        }}

        header {{
            margin-bottom: 2rem;
            padding-bottom: 1rem;
            border-bottom: 2px solid var(--border);
        }}

        h1 {{
            font-size: 1.875rem;
            font-weight: 700;
            margin-bottom: 0.5rem;
        }}

        .subtitle {{
            color: var(--text-muted);
            font-size: 0.875rem;
        }}

        .status {{
            display: inline-block;
            padding: 0.25rem 0.75rem;
            border-radius: 9999px;
            font-size: 0.75rem;
            font-weight: 600;
            text-transform: uppercase;
        }}

        .status-success {{
            background: #dcfce7;
            color: var(--success);
        }}

        .status-failed {{
            background: #fecaca;
            color: var(--danger);
        }}

        .status-warning {{
            background: #fef3c7;
            color: var(--warning);
        }}

        .cards {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 1rem;
            margin-bottom: 2rem;
        }}

        .card {{
            background: var(--card-bg);
            border-radius: 0.5rem;
            padding: 1.25rem;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }}

        .card-label {{
            font-size: 0.75rem;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            color: var(--text-muted);
            margin-bottom: 0.25rem;
        }}

        .card-value {{
            font-size: 1.5rem;
            font-weight: 700;
        }}

        .card-delta {{
            font-size: 0.75rem;
            margin-top: 0.25rem;
        }}

        .card-hint {{
            font-size: 0.7rem;
            color: var(--text-muted);
            margin-top: 0.25rem;
            font-style: italic;
        }}

        .card-hint2 {{
            font-size: 0.7rem;
            color: var(--text-muted);
            margin-top: 0.125rem;
        }}

        .delta-positive {{
            color: var(--success);
        }}

        .delta-negative {{
            color: var(--danger);
        }}

        section {{
            background: var(--card-bg);
            border-radius: 0.5rem;
            padding: 1.5rem;
            margin-bottom: 1.5rem;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }}

        section h2 {{
            font-size: 1.125rem;
            font-weight: 600;
            margin-bottom: 1rem;
            padding-bottom: 0.5rem;
            border-bottom: 1px solid var(--border);
        }}

        table {{
            width: 100%;
            border-collapse: collapse;
        }}

        th, td {{
            text-align: left;
            padding: 0.75rem;
            border-bottom: 1px solid var(--border);
        }}

        th {{
            font-weight: 600;
            font-size: 0.75rem;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            color: var(--text-muted);
        }}

        tr:last-child td {{
            border-bottom: none;
        }}

        .mono {{
            font-family: 'SF Mono', Monaco, Consolas, monospace;
            font-size: 0.875rem;
        }}

        .config-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
            gap: 1rem;
        }}

        .config-item {{
            display: flex;
            justify-content: space-between;
            padding: 0.5rem 0;
            border-bottom: 1px solid var(--border);
        }}

        .config-key {{
            color: var(--text-muted);
        }}

        footer {{
            text-align: center;
            padding-top: 2rem;
            color: var(--text-muted);
            font-size: 0.75rem;
        }}
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>Lakebench Scorecard</h1>
            <div class="subtitle">
                Deployment: <strong>{_html_escape(str(metrics.deployment_name))}</strong> |
                Run ID: <code class="mono">{metrics.run_id}</code> |
                <span class="status {_badge_cls}" title="{_badge_tip}">
                    {_badge_text}
                </span>
                {_confidence_chip}
            </div>
            {"" if overall_passed and not warnings else '<div style="margin-top: 0.5rem; font-size: 0.8rem; color: ' + ("var(--danger)" if not overall_passed else "var(--warning)") + ';">' + _html_escape("; ".join(fail_reasons or warnings)) + "</div>"}
        </header>

        {_tabs_html}

        {_replay_html}

        {_score_open}

        {_tiles_html}


        {run_context_html}

        {summary_html}

        {bottleneck_html}

        {validity_html}

        {maintenance_html}

        {pipeline_bench_html}

        {jobs_html}

        {streaming_html}

        {queries_html}

        {benchmark_html}

        {benchmark_rounds_html}

        {stability_html}


        {contention_html}

        {loop_html}{platform_html}

        {config_html}

        {_read_first_html}

        {_score_close}

        <footer>
            Generated by Lakebench | {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
        </footer>
    </div>
</body>
</html>"""

        return html

    def _build_tiles(self, metrics: PipelineMetrics, record, verdict, parts) -> list | None:
        """The scorecard's eight tiles (reports/tiles.py), or None when the
        record cannot give them."""
        from lakebench.reports.tiles import build_tiles

        if not isinstance(record, dict):
            return None
        try:
            return build_tiles(
                record,
                mode="continuous" if self._is_sustained(metrics) else "batch",
                gates=dict(verdict.gates),
                metrics=metrics,
                guards=parts.guards,
                not_shown=parts.not_shown,
            )
        except Exception:  # noqa: BLE001 - a tile grid must never break the page
            return None

    @staticmethod
    def _render_tiles(tiles: list | None) -> str:
        from lakebench.reports.tiles import render_tiles

        if tiles is None:
            return ""
        try:
            return render_tiles(tiles)
        except Exception:  # noqa: BLE001 - a tile grid must never break the page
            return ""

    @staticmethod
    def _loop_training_panel(record) -> str:
        """The Training tab's panel, or "" when the record has none."""
        from lakebench.reports.loop_training import build_loop_training, render_loop_training

        try:
            data = build_loop_training(record)
            return render_loop_training(data) if data is not None else ""
        except Exception:  # noqa: BLE001 - a tab must never break the page
            return ""

    def _generate_view_shell(self, record, pace: Any) -> tuple[str, str, str, str]:
        """The Replay / Scorecard tab bar, the replay panel, and the opening
        and closing tags of the Scorecard panel. A record with no replay
        (reports/replay.py) gets none of it and the page is the scorecard
        alone. *pace* is the scorecard's Pace tile, for the replay headline."""
        from lakebench.reports.loop_replay import build_loop_replay, render_loop_replay
        from lakebench.reports.replay import build_replay, render_replay

        is_loop = (
            record is not None
            and (record.get("pipeline_benchmark") or {}).get("pipeline_mode") == "loop"
        )
        try:
            if is_loop:
                data = build_loop_replay(record)
            else:
                data = build_replay(record) if record is not None else None
        except Exception:  # noqa: BLE001 - a tab must never break the page
            data = None
        if data is None:
            return "", "", "", ""
        try:
            panel = render_loop_replay(data) if is_loop else render_replay(data, pace)
        except Exception:  # noqa: BLE001 - a tab must never break the page
            if not is_loop:
                raise
            return "", "", "", ""
        training_tab = training_view = training_panel = ""
        if is_loop:
            training = self._loop_training_panel(record)
            if training:
                training_tab = (
                    '<button type="button" role="tab" data-view="training">Training</button>'
                )
                training_view = "training:document.getElementById('lb-view-training'),"
                training_panel = f'<div id="lb-view-training" hidden>{training}</div>'
        tabs = (
            '<nav class="lb-tabs" role="tablist">'
            '<button type="button" role="tab" data-view="replay">Workload replay</button>'
            + training_tab
            + '<button type="button" role="tab" data-view="scorecard">Scorecard</button>'
            "</nav>"
            "<style>.lb-tabs{display:flex;gap:3px;margin:0 0 1.25rem;border-bottom:1px solid var(--border)}"
            ".lb-tabs button{font:inherit;font-weight:650;font-size:13px;padding:.7rem 1rem;border:0;"
            "border-bottom:3px solid transparent;background:transparent;cursor:pointer;color:#66776c}"
            ".lb-tabs button.on{color:#1f6449;border-bottom-color:#25835d;background:#f6faf7}"
            "</style>"
        )
        script = (
            "<script>(function(){var v={replay:document.getElementById('lb-view-replay'),"
            + training_view
            + "scorecard:document.getElementById('lb-view-scorecard')},b=document.querySelectorAll("
            "'.lb-tabs button');function show(n){for(var k in v)v[k].hidden=(k!==n);"
            "b.forEach(function(x){x.className=x.dataset.view===n?'on':''})}"
            "b.forEach(function(x){x.onclick=function(){show(x.dataset.view)}});show('replay')})();"
            "</script>"
        )
        return (
            tabs,
            f'<div id="lb-view-replay">{panel}</div>{training_panel}',
            '<div id="lb-view-scorecard">',
            "</div>" + script,
        )

    def _generate_summary(
        self, metrics: PipelineMetrics, status: str, reasons: list[str]
    ) -> _SummaryParts:
        """Generate summary cards HTML for the page verdict *status*.

        Sustained mode shows streaming-specific KPIs.
        Batch mode shows the original batch KPIs. A run whose verdict is not
        PASSED shows no headline number: its cards read "-" beside the
        verdict reason, and the failed jobs' errors lead.
        """
        if status != "PASSED":
            return self._generate_failed_summary(metrics, status, reasons)
        if self._is_sustained(metrics):
            return self._generate_sustained_summary(metrics)
        return self._generate_batch_summary(metrics)

    # The score tiles of the grid (reports/tiles.py): a run that did not
    # pass shows none of them.
    _BATCH_CARDS = ("Pace", "Time to value", "Query rate", "Compute", "Efficiency")
    _CONTINUOUS_CARDS = ("Pace", "Freshness", "Query rate", "Compute", "Efficiency")

    def _generate_failed_summary(
        self, metrics: PipelineMetrics, status: str, reasons: list[str]
    ) -> _SummaryParts:
        """The headline for a run that did not pass: the first verdict
        reason, each failed job's error, and the score cards with no
        number, so a failed run's partial figures are not read as results."""
        e = _html_escape
        first = headline_reason(status, reasons)
        errors = [
            (j.job_name, j.error_message or "failed, no error recorded")
            for j in metrics.jobs
            if not j.success
        ] + [
            (s.job_name, s.error_message or "failed, no error recorded")
            for s in metrics.streaming
            if not s.success
        ]
        error_items = "".join(
            f"<li><code class='mono'>{e(str(name))}</code>: {e(str(msg))}</li>"
            for name, msg in errors
        )
        errors_html = (
            f"<ul style='margin: 0.5rem 0 0 1.25rem;'>{error_items}</ul>" if errors else ""
        )
        others = "; ".join(r for r in reasons if r != first)
        others_html = (
            f"<div style='margin-top: 0.5rem; font-size: 0.8rem;'>Also: {e(others)}</div>"
            if others
            else ""
        )
        labels = self._CONTINUOUS_CARDS if self._is_sustained(metrics) else self._BATCH_CARDS
        html = f"""
        <section class="failed-headline" style="border-left: 3px solid var(--danger);">
            <h2 style="color: var(--danger);">Run {e(status)}: {e(first)}</h2>
            {errors_html}
            {others_html}
        </section>
        """
        return _SummaryParts(html, {}, dict.fromkeys(labels, "the run did not pass"))

    def _generate_sustained_summary(self, metrics: PipelineMetrics) -> _SummaryParts:
        """Generate summary cards for sustained/streaming mode.

        Five primary cards (the scores users compare across runs) plus a
        smaller metadata row with contextual info.
        """
        from lakebench.reports.formatter import (
            caps_bound_from,
            format_measurement,
            support_state_of,
            trickle_caps_from,
            trigger_caps_from,
        )

        total_time = metrics.total_elapsed_seconds
        pb = metrics.pipeline_benchmark
        throughput = pb.sustained_throughput_rps if pb else 0.0
        data_gb = pb.total_data_processed_gb if pb else 0.0
        efficiency = pb.compute_efficiency_gb_per_core_hour if pb else 0.0
        core_hours = pb.total_core_hours if pb else 0.0

        caps_bound = caps_bound_from(metrics)
        support_state = support_state_of(metrics)

        qph: float | None = None
        qph_note = ""
        # Rounds and samples are repetition inside this one run, never runs.
        qph_rounds_html: str | None = None
        qph_rounds: int | None = None
        qph_samples: int | None = None
        if pb and pb.benchmark_rounds:
            # Only the rounds behind the composite: QpH > 0 and, for AML,
            # the fixed full query set.
            in_stream = pb.in_stream_qph()
            if in_stream is not None:
                qph = in_stream
                n_rounds = pb.qph_rounds()
                n_html = _composite_rounds_html(pb, n_rounds)
                qph_note = f"median of {n_html} rounds"
                qph_rounds_html = n_html
                qph_rounds = n_rounds
        elif metrics.benchmark and metrics.benchmark.qph > 0:
            qph = metrics.benchmark.qph
            qph_note = "single benchmark"
            qph_samples = _samples_per_query(metrics.benchmark)

        freshness_val: float | None = None
        freshness_hint = "gold freshness at each refresh in the window (readers see up to one refresh interval more)"
        if pb and pb.data_freshness_seconds is not None and pb.data_freshness_seconds > 0:
            freshness_val = pb.data_freshness_seconds

        # Format values -- use N/A for unmeasurable metrics
        avg_throughput = pb.pipeline_throughput_gb_per_second if pb else 0.0
        duration_m = int(total_time // 60)
        duration_s = int(total_time % 60)
        if freshness_val is None:
            freshness_hint = "insufficient gold cycles to measure"
        # Rounds ran but none over the composite's fixed query set (an AML
        # record from before every round ran the full set): not "none ran".
        _no_qph = (
            "no round ran the full query set the composite is over"
            if pb and any(r.qph > 0 for r in (pb.benchmark_rounds or []))
            else "no benchmark rounds completed"
        )
        if qph is None:
            qph_note = _no_qph

        # No pipeline benchmark (it failed to build): nothing below was
        # measured, so no card shows a 0.
        _no_pb = "not measured (the pipeline benchmark was not built)"
        # The trickle bounds intake: the rows/s, GB/s and efficiency figures
        # are the offered load, not capacity (metrics/bounds.py).
        intake_caps = caps_bound + trickle_caps_from(metrics)
        # Rows went through but no bytes were priced: datagen's bytes per
        # row were unknown (no fleet record), so the GiB figures are not
        # measured, never 0.
        bytes_unmeasured = pb is None or (data_gb == 0 and throughput > 0)
        _unmeasured = _no_pb if pb is None else "not measured (no datagen fleet record)"
        stage_inputs_text = (
            _unmeasured
            if bytes_unmeasured
            else f"{data_gb:.2f} GiB (bronze and silver window rows at datagen's bytes per row; "
            f"{_corpus_note(metrics)})"
        )
        avg_throughput_text = (
            _unmeasured
            if bytes_unmeasured
            else format_measurement(
                f"{avg_throughput:.2f} GiB/s",
                "",
                caps_bound=intake_caps if avg_throughput > 0 else None,
            )
        )

        # Derived context values for hint line 2
        _cont = "sustained"
        freshness_hint2 = (
            _direction_hint("data_freshness_seconds", _cont, f"{freshness_val / 60:.1f} min lag")
            if freshness_val is not None
            else "< 2 gold refresh cycles completed"
        )
        cont_record = getattr(metrics, "continuous", None) or {}
        fr = cont_record.get("freshness") or {}
        if fr.get("p50_s") is not None:
            freshness_hint = (
                f"p50 {fr['p50_s']:.0f}s, p95 {fr['p95_s']:.0f}s, max {fr['max_s']:.0f}s "
                f"from {_html_escape(str(fr.get('from') or 'unknown'))}"
            )
        bal = cont_record.get("balance") or {}
        balance_card = ""
        if bal:
            lags = ", ".join(
                (
                    f"{_html_escape(name)} rose {h['second_half_growth_s']:.0f}s "
                    f"(allowed {h['cadence_s']:.0f}s)"
                    if h.get("second_half_growth_s") is not None
                    else f"{_html_escape(name)} {h['end_s']:.0f}s at the end"
                )
                + (" not judged" if h.get("not_judged") else "")
                for name, h in (bal.get("handoffs") or {}).items()
            )
            dg = ((pb.stage_capacity if pb else None) or {}).get("datagen") or {}
            offered = (
                f"; datagen offered {dg['measured_mb_s']:.1f} MB/s of {dg['sized_mb_s']:.1f} "
                f"sized ({dg['declared_mb_s']:.1f} declared)"
                + (
                    ": it fell short, so the stages were offered less than sized"
                    if dg.get("fell_short")
                    else ""
                )
                if dg.get("measured_mb_s") is not None
                else ""
            )
            balance_card = f"""
            <div class="card">
                <div class="card-label">Balance</div>
                <div class="card-value">{"balanced" if bal.get("balanced") else ("not balanced" if bal.get("measured") else "not measured")}</div>
                <div class="card-hint">{_html_escape(str(bal.get("bottleneck") or ""))}</div>
                <div class="card-hint2">lag over the second half: {lags or "none"}{offered}</div>
            </div>"""
        throughput_hint2 = _direction_hint(
            "sustained_throughput_rps",
            _cont,
            f"{throughput * 3600:,.0f} rows/hr" if throughput > 0 else "",
        )
        qph_hint2 = (
            _direction_hint("in_stream_composite_qph", _cont, f"~{qph / 60:.0f} queries/min")
            if qph is not None
            else _no_qph
        )
        # Continuous core-hours follow the window length, so they have no
        # better side (metrics/metric_registry.py). They are executors x
        # cores x window, so the per-day figure divides by the window; the
        # run's wall clock only when the window was not recorded.
        core_span = (pb.window_seconds if pb else None) or total_time
        cpu_hint2 = _direction_hint(
            "total_core_hours",
            _cont,
            f"extrapolates to ~{core_hours * 86400 / core_span:,.0f}/day"
            if pb is not None and core_span > 0
            else "",
        )
        efficiency_hint2 = _direction_hint("compute_efficiency_gb_per_core_hour", _cont)

        qual = lambda **kw: format_measurement("", "", **kw)  # noqa: E731
        guards = {
            "Pace": qual(
                caps_bound=intake_caps if throughput > 0 else None,
                n_runs=1 if throughput > 0 else None,
                support_state=support_state if throughput > 0 else None,
            )
            + f"<div>{throughput_hint2}</div>",
            "Freshness": qual(
                caps_bound=caps_bound + trigger_caps_from(metrics),
                n_runs=1,
                support_state=support_state,
            )
            + f"<div>{freshness_hint}</div><div>{freshness_hint2}</div>"
            if freshness_val is not None
            else "",
            "Query rate": (
                qual(
                    caps_bound=caps_bound,
                    n_runs=n_runs_of(metrics) or 1,
                    samples=qph_samples,
                    rounds=qph_rounds,
                    rounds_html=qph_rounds_html,
                    support_state=support_state,
                )
                + f"<div>{qph_note}</div><div>{qph_hint2}</div>"
                if qph is not None
                else ""
            ),
            "Compute": f"<div>{cpu_hint2}</div>",
            "Efficiency": (
                qual(caps_bound=intake_caps) if efficiency > 0 and not bytes_unmeasured else ""
            )
            + f"<div>{efficiency_hint2}</div>",
        }
        not_shown: dict[str, str] = {}
        if pb is None:
            not_shown = dict.fromkeys(("Pace", "Freshness", "Compute", "Efficiency"), _no_pb)
        if freshness_val is None:
            not_shown["Freshness"] = freshness_hint
        if qph is None:
            not_shown["Query rate"] = _no_qph
        if bytes_unmeasured:
            not_shown["Efficiency"] = _unmeasured
        notes = f"""
        <div class="cards">{balance_card}
        </div>
        <div style="display: flex; gap: 2rem; color: var(--text-muted); font-size: 0.8rem; margin-bottom: 1.5rem;">
            <span>Duration: {duration_m}m {duration_s}s</span>
            <span>Stage inputs processed: {stage_inputs_text}</span>
            <span>Avg stage-input throughput: {avg_throughput_text}</span>
        </div>
        """
        return _SummaryParts(notes, guards, not_shown)

    def _generate_batch_summary(self, metrics: PipelineMetrics) -> _SummaryParts:
        """Generate summary cards for batch mode.

        Five primary cards (the scores users compare across runs) plus a
        smaller metadata row with contextual info.  When pipeline_benchmark
        is absent (old data), falls back to a simple layout.
        """
        from lakebench.reports import derived as dv
        from lakebench.reports.formatter import (
            caps_bound_from,
            format_measurement,
            support_state_of,
        )

        pb = metrics.pipeline_benchmark
        total_time = metrics.total_elapsed_seconds
        job_count = len(metrics.jobs)
        successful = len([j for j in metrics.jobs if j.success])
        jobs_passed_html = (
            f"{dv.count(successful, path='jobs[*].success', where='truthy')}/"
            f"{dv.count(job_count, path='jobs')}"
        )
        caps_bound = caps_bound_from(metrics)
        support_state = support_state_of(metrics)

        if not pb:
            # Fallback for old metrics without pipeline_benchmark
            total_input = sum(j.input_size_gb for j in metrics.jobs)
            qph_card = self._generate_qph_card(metrics)
            return _SummaryParts(
                f"""
            <div class="cards">
                <div class="card">
                    <div class="card-label">Total Time</div>
                    <div class="card-value">{total_time:.1f}s</div>
                </div>
                <div class="card">
                    <div class="card-label">Jobs</div>
                    <div class="card-value">{jobs_passed_html}</div>
                </div>
                <div class="card">
                    <div class="card-label">Data Processed</div>
                    <div class="card-value">{dv.total(total_input, paths="jobs[*].input_size_gb", fmt=".2f", suffix=" GiB")}</div>
                </div>
                <div class="card">
                    <div class="card-label">Avg Throughput</div>
                    <div class="card-value">{dv.ratio(total_input, total_time, a_path="jobs[*].input_size_gb", b_path="total_elapsed_seconds", fmt=".2f", suffix=" GiB/s", missing="0.00 GiB/s")}</div>
                </div>
                {qph_card}
            </div>
            """,
                {},
                {},
            )

        # QpH from pipeline benchmark or standalone benchmark
        qph = pb.query_benchmark.qph if pb.query_benchmark else 0.0
        # Samples per query are iterations inside this run, labelled as such
        # beside the run count, never passed as runs.
        qph_bench = pb.query_benchmark
        if qph == 0.0 and metrics.benchmark:
            qph = metrics.benchmark.qph
            qph_bench = metrics.benchmark
        qph_samples = _recorded_samples(metrics) or _samples_per_query(qph_bench)
        qph_spread_html = _qph_spread_note(pb, qph_bench) if qph > 0 else ""

        scale_warning = _scale_warning(pb.scale_ratio)

        ttv = pb.time_to_value_seconds
        ttv_hint2 = _direction_hint(
            "time_to_value_seconds",
            "batch",
            f"{int(ttv // 60)}m {int(ttv % 60)}s" if ttv > 0 else "",
        )
        qph_hint2 = _direction_hint(
            "composite_qph", "batch", f"~{qph / 60:.0f} queries/min" if qph > 0 else ""
        )
        throughput_hint2 = _direction_hint("pipeline_throughput_gb_per_second", "batch")
        efficiency_hint2 = _direction_hint("compute_efficiency_gb_per_core_hour", "batch")
        pipeline_throughput_display = format_measurement(
            f"{pb.pipeline_throughput_gb_per_second:.3f} GiB/s",
            "",
            caps_bound=caps_bound if pb.pipeline_throughput_gb_per_second > 0 else None,
            n_runs=1 if pb.pipeline_throughput_gb_per_second > 0 else None,
            support_state=support_state if pb.pipeline_throughput_gb_per_second > 0 else None,
        )

        qual = lambda **kw: format_measurement("", "", **kw)  # noqa: E731
        has_bytes = pb.pipeline_throughput_gb_per_second > 0
        guards = {
            "Pace": qual(
                caps_bound=caps_bound if has_bytes else None,
                n_runs=1 if has_bytes else None,
                support_state=support_state if has_bytes else None,
            )
            + f"<div>{throughput_hint2}</div>",
            "Time to value": f"<div>{ttv_hint2}</div>",
            "Query rate": (
                qual(
                    caps_bound=caps_bound,
                    n_runs=n_runs_of(metrics) or 1,
                    samples=qph_samples,
                    support_state=support_state,
                )
                + f"<div>{qph_hint2}</div>{_qph_stop_warning(metrics)}{qph_spread_html}"
                if qph > 0
                else ""
            ),
            "Efficiency": f"<div>{efficiency_hint2}</div>",
        }
        not_shown = {} if qph > 0 else {"Query rate": "no query benchmark in the run record"}
        notes = f"""
        <div class="cards">
            <div class="card">
                <div class="card-label">Pipeline Throughput</div>
                <div class="card-value">{pipeline_throughput_display}</div>
                <div class="card-delta" style="color: var(--text-muted);">
                    {_stage_inputs_note(metrics)}
                </div>
                <div class="card-hint">stage inputs processed per second (bronze, silver and gold reads)</div>
            </div>
            <div class="card">
                <div class="card-label">Scale Ratio</div>
                <div class="card-value">{_scale_ratio_pct(pb.scale_ratio)}{scale_warning}</div>
                <div class="card-hint">actual vs expected data volume</div>
                <div class="card-hint2">1.0 = complete</div>
            </div>
        </div>
        <div style="display: flex; gap: 2rem; color: var(--text-muted); font-size: 0.8rem; margin-bottom: 1.5rem;">
            <span>Total Time: {int(total_time // 60)}m {int(total_time % 60)}s</span>
            <span>Jobs: {jobs_passed_html}</span>
        </div>
        """
        return _SummaryParts(notes, guards, not_shown)

    def _generate_jobs_table(
        self,
        metrics: PipelineMetrics,
    ) -> str:
        """Generate batch jobs table HTML.

        Returns empty string when no batch jobs exist (sustained mode).
        """
        if not metrics.jobs:
            return ""

        rows = []
        for job in metrics.jobs:
            status_class = "status-success" if job.success else "status-failed"
            status_text = "Passed" if job.success else "Failed"

            execs = f"{job.executor_count}" if job.executor_count > 0 else "-"
            cores = f"{job.executor_cores}" if job.executor_cores > 0 else "-"
            cpu_s = f"{job.cpu_seconds_requested:,.0f}" if job.cpu_seconds_requested > 0 else "-"
            elapsed = f"{job.elapsed_seconds:.1f}s"
            n_fail = len(job.submission_failures)
            if n_fail:
                # The stage waited on operator submission retries; say so
                # rather than let it read as a slower stage.
                elapsed += (
                    f"<br><small>incl. {job.submission_retry_seconds:.0f}s on "
                    f"{n_fail} failed submission{'s' if n_fail != 1 else ''}</small>"
                )
            fp_s = getattr(job, "alert_set_seconds", None)
            if fp_s is not None:
                # Lakebench's own scan ran in the stage's pod; the CLI
                # took its seconds off the stage (cli/_run.py).
                elapsed += (
                    f"<br><small>excludes {fp_s:.1f}s of Lakebench's alert-set fingerprint</small>"
                )

            rows.append(f"""
            <tr>
                <td><code class="mono">{_html_escape(str(job.job_name))}</code></td>
                <td><span class="status {status_class}">{status_text}</span></td>
                <td>{elapsed}</td>
                <td>{job.input_size_gb:.2f} GiB</td>
                <td>{job.output_rows:,}</td>
                <td>{job.throughput_gb_per_second:.2f} GiB/s</td>
                <td>{execs}</td>
                <td>{cores}</td>
                <td>{cpu_s}</td>
            </tr>
            """)

        return f"""
        <section>
            <h2>Batch Job Performance</h2>
            <table>
                <thead>
                    <tr>
                        <th>Job</th>
                        <th>Status</th>
                        <th>Duration</th>
                        <th>Input</th>
                        <th>Output Rows</th>
                        <th>Throughput</th>
                        <th>Executors</th>
                        <th>Cores</th>
                        <th>CPU-sec</th>
                    </tr>
                </thead>
                <tbody>
                    {"".join(rows)}
                </tbody>
            </table>
        </section>
        """

    def _generate_streaming_table(self, metrics: PipelineMetrics) -> str:
        """Generate streaming pipeline table HTML.

        Args:
            metrics: Pipeline metrics

        Returns:
            HTML string (empty if no streaming metrics recorded)
        """
        from lakebench.reports.formatter import caps_bound_from, format_measurement

        if not metrics.streaming:
            return ""

        from lakebench.reports.replay import STREAM_STAGE

        # Each stage's index and metrics, for the compute columns.
        stage_at = {
            st.stage_name: (i, st)
            for i, st in enumerate(
                metrics.pipeline_benchmark.stages if metrics.pipeline_benchmark else []
            )
        }

        caps_bound = caps_bound_from(metrics)
        from lakebench.reports.formatter import trickle_caps_from

        # The trickle bounds bronze's intake (metrics/bounds.py).
        trickle_caps = trickle_caps_from(metrics)

        from lakebench.reports import derived as dv

        rows = []
        total_cpu_sec = 0.0
        total_executors = 0
        total_mem_gb = 0.0
        exec_paths: list[str] = []
        cpu_terms: list[str] = []
        mem_terms: list[str] = []
        for si, s in enumerate(metrics.streaming):
            status_class = "status-success" if s.success else "status-failed"
            status_text = "Pass" if s.success else "Fail"
            stage_name = STREAM_STAGE.get(s.job_type, "")

            if s.throughput_rps > 0:
                stage_bound = caps_bound if _stage_matches_cap(stage_name, caps_bound) else []
                if s.job_type == "bronze-ingest":
                    stage_bound = [*stage_bound, *trickle_caps]
                throughput = format_measurement(
                    f"{s.throughput_rps:,.0f} rows/s",
                    "",
                    caps_bound=stage_bound,
                    n_runs=1,
                )
                if stage_name == "gold":
                    throughput += " <small>(re-reads of silver)</small>"
            else:
                throughput = "-"
            freshness = f"{s.freshness_seconds:.0f}s" if s.freshness_seconds else "-"

            # Compute columns from stage metrics
            stage_i, stage = stage_at.get(stage_name, (0, None))
            if stage:
                execs = str(stage.executor_count) if stage.executor_count > 0 else "-"
                cores_mem = (
                    f"{stage.executor_cores}c x {stage.executor_memory_gb:.0f}G"
                    if stage.executor_cores > 0
                    else "-"
                )
                cpu_sec = stage.executor_count * stage.executor_cores * s.elapsed_seconds
                sp = dv.path("pipeline_benchmark", "stages", stage_i)
                cpu_sec_str = dv.total(
                    cpu_sec,
                    paths=dv.product(
                        f"{sp}.executor_count",
                        f"{sp}.executor_cores",
                        dv.path("streaming", si, "elapsed_seconds"),
                    ),
                )
                total_cpu_sec += cpu_sec
                total_executors += stage.executor_count
                total_mem_gb += stage.executor_count * stage.executor_memory_gb
                exec_paths.append(f"{sp}.executor_count")
                cpu_terms.append(
                    dv.product(
                        f"{sp}.executor_count",
                        f"{sp}.executor_cores",
                        dv.path("streaming", si, "elapsed_seconds"),
                        "/3600",
                    )
                )
                mem_terms.append(dv.product(f"{sp}.executor_count", f"{sp}.executor_memory_gb"))
            else:
                execs = "-"
                cores_mem = "-"
                cpu_sec_str = "-"

            rows.append(f"""
            <tr>
                <td><code class="mono">{_html_escape(str(s.job_name))}</code></td>
                <td><span class="status {status_class}">{status_text}</span></td>
                <td>{s.elapsed_seconds:.0f}s</td>
                <td>{s.total_batches:,}</td>
                <td>{s.total_rows_processed:,}</td>
                <td>{throughput}</td>
                <td>{_format_duration_ms(s.micro_batch_duration_ms)}</td>
                <td>{freshness}</td>
                <td>{execs}</td>
                <td>{cores_mem}</td>
                <td>{cpu_sec_str}</td>
            </tr>
            """)

        cpu_hours = total_cpu_sec / 3600
        compute_summary = ""
        if total_executors > 0:
            compute_summary = (
                f'<div style="margin-top: 0.75rem; color: var(--text-muted); font-size: 0.8rem;">'
                f"Total compute: {dv.total(total_executors, paths=exec_paths)} executors | "
                f"{dv.total(cpu_hours, paths=cpu_terms, fmt='.1f')} CPU-hours requested | "
                f"{dv.total(total_mem_gb, paths=mem_terms)} GB memory"
                f"</div>"
            )

        return f"""
        <section>
            <h2>Continuous Pipeline</h2>
            <div style="margin-bottom: 1rem; color: var(--text-muted); font-size: 0.875rem;">
                {dv.count(len(metrics.streaming), path="streaming")} continuous jobs | rows in the window: {_window_rows_total(metrics.pipeline_benchmark)}
            </div>
            <table>
                <thead>
                    <tr>
                        <th>Job</th>
                        <th>Status</th>
                        <th>Duration</th>
                        <th>Batches</th>
                        <th title="Rows the stage took in by the window's end, before it opened included">Rows to window end</th>
                        <th title="Rows taken in inside the window per second; gold's are re-reads of silver">Throughput</th>
                        <th title="Average micro-batch processing time">Avg Batch</th>
                        <th title="Freshness of the stage output at each commit (readers see up to one cadence more)">Freshness</th>
                        <th>Executors</th>
                        <th>Cores x Mem</th>
                        <th title="executor_count x cores x elapsed_seconds">CPU-sec</th>
                    </tr>
                </thead>
                <tbody>
                    {"".join(rows)}
                </tbody>
            </table>
            {compute_summary}
        </section>
        """

    def _generate_queries_table(self, metrics: PipelineMetrics) -> str:
        """Generate query performance table HTML.

        Args:
            metrics: Pipeline metrics

        Returns:
            HTML string (empty if no queries recorded)
        """
        if not metrics.queries:
            return ""

        rows = []
        total_time = 0.0
        for q in metrics.queries:
            status_class = "status-success" if q.success else "status-failed"
            status_text = "Pass" if q.success else "Fail"
            total_time += q.elapsed_seconds

            error_html = ""
            if q.error_message:
                error_html = f'<div style="color: var(--danger); font-size: 0.75rem;">{_html_escape(q.error_message[:120])}</div>'

            rows.append(f"""
            <tr>
                <td><code class="mono">{_html_escape(str(q.query_name))}</code></td>
                <td>{q.elapsed_seconds:.2f}s</td>
                <td>{q.rows_returned:,}</td>
                <td><span class="status {status_class}">{status_text}</span>{error_html}</td>
            </tr>
            """)

        from lakebench.reports import derived as dv

        successful = len([q for q in metrics.queries if q.success])
        total = len(metrics.queries)
        passed_html = (
            f"{dv.count(successful, path='queries[*].success', where='truthy')}/"
            f"{dv.count(total, path='queries')}"
        )
        time_html = dv.total(total_time, paths="queries[*].elapsed_seconds", fmt=".2f", suffix="s")

        return f"""
        <section>
            <h2>Query Performance</h2>
            <div style="margin-bottom: 1rem; color: var(--text-muted); font-size: 0.875rem;">
                {passed_html} queries passed | Total query time: {time_html}
            </div>
            <table>
                <thead>
                    <tr>
                        <th>Query</th>
                        <th>Duration</th>
                        <th>Rows</th>
                        <th>Status</th>
                    </tr>
                </thead>
                <tbody>
                    {"".join(rows)}
                </tbody>
            </table>
        </section>
        """

    def _generate_qph_card(
        self,
        metrics: PipelineMetrics,
    ) -> str:
        """Generate QpH summary card if benchmark data exists.

        Args:
            metrics: Pipeline metrics

        Returns:
            HTML string (empty if no benchmark)
        """
        from lakebench.reports.formatter import (
            caps_bound_from,
            format_measurement,
            support_state_of,
        )

        if not metrics.benchmark:
            return ""

        b = metrics.benchmark
        mode_label = b.mode
        if b.streams > 1:
            mode_label += f", {b.streams} streams"
        qph_display = format_measurement(
            f"{b.qph:.1f}",
            "",
            caps_bound=caps_bound_from(metrics),
            n_runs=n_runs_of(metrics) or 1,
            samples=_samples_per_query(b),
            support_state=support_state_of(metrics),
        )

        return f"""
            <div class="card">
                <div class="card-label">QpH ({b.cache})</div>
                <div class="card-value">{qph_display}{_qph_stop_warning(metrics)}</div>
                <div class="card-delta" style="color: var(--text-muted);">
                    {mode_label}, scale {b.scale}
                </div>
            </div>
        """

    def _generate_benchmark_section(
        self,
        metrics: PipelineMetrics,
    ) -> str:
        """Generate benchmark results section HTML.

        Args:
            metrics: Pipeline metrics

        Returns:
            HTML string (empty if no benchmark data)
        """
        if not metrics.benchmark:
            return ""

        b = metrics.benchmark
        queries = b.queries

        rows = []
        for q in queries:
            status_class = "status-success" if q.get("success") else "status-failed"
            status_text = "Pass" if q.get("success") else "Fail"
            name = q.get("name", "")
            display = q.get("display_name", name)
            qclass = q.get("class", "")
            elapsed = q.get("elapsed_seconds", 0)
            row_count = q.get("rows_returned", 0)

            rows.append(f"""
            <tr>
                <td><code class="mono">{_html_escape(str(name))}</code></td>
                <td>{_html_escape(str(display))}</td>
                <td>{_html_escape(str(qclass))}</td>
                <td>{elapsed:.2f}s</td>
                <td>{row_count:,}</td>
                <td><span class="status {status_class}">{status_text}</span></td>
            </tr>
            """)

        from lakebench.reports import derived as dv

        passed = len([q for q in queries if q.get("success")])
        total = len(queries)
        passed_html = (
            f"{dv.count(passed, path='benchmark.queries[*].success', where='truthy')}/"
            f"{dv.count(total, path='benchmark.queries')}"
        )
        mode_label = b.mode
        if b.streams > 1:
            mode_label += f", {b.streams} streams"

        # Stream results sub-table (when throughput/composite)
        stream_html = ""
        if b.stream_results:
            stream_rows = []
            for sri, sr in enumerate(b.stream_results):
                sr_status_class = "status-success" if sr.get("success") else "status-failed"
                sr_status_text = "Pass" if sr.get("success") else "Fail"
                sr_total = sr.get("total_seconds", 0)
                sr_query_count = len(sr.get("queries", []))
                stream_rows.append(f"""
                <tr>
                    <td>Stream {sr.get("stream_id", "?")}</td>
                    <td>{dv.count(sr_query_count, path=dv.path("benchmark", "stream_results", sri, "queries")) if "queries" in sr else sr_query_count}</td>
                    <td>{sr_total:.1f}s</td>
                    <td><span class="status {sr_status_class}">{sr_status_text}</span></td>
                </tr>
                """)
            stream_html = f"""
            <h3 style="margin-top: 1.5rem;">Stream Results</h3>
            <table>
                <thead>
                    <tr>
                        <th>Stream</th>
                        <th>Queries</th>
                        <th>Duration</th>
                        <th>Status</th>
                    </tr>
                </thead>
                <tbody>
                    {"".join(stream_rows)}
                </tbody>
            </table>
            """

        return f"""
        <section>
            <h2>{_html_escape(_query_engine_title(metrics))}</h2>
            <div style="margin-bottom: 1rem; color: var(--text-muted); font-size: 0.875rem;">
                {passed_html} queries passed |
                QpH: <strong>{b.qph:.1f}</strong> |
                Mode: {mode_label} ({b.iterations} iter) |
                Cache: {b.cache} |
                Total: {b.total_seconds:.2f}s
            </div>
            <table>
                <thead>
                    <tr>
                        <th>Query</th>
                        <th>Description</th>
                        <th>Class</th>
                        <th>Duration</th>
                        <th>Rows</th>
                        <th>Status</th>
                    </tr>
                </thead>
                <tbody>
                    {"".join(rows)}
                </tbody>
            </table>
            {stream_html}
        </section>
        """

    def _generate_benchmark_rounds_section(
        self,
        metrics: PipelineMetrics,
    ) -> str:
        """Generate in-stream benchmark rounds section HTML.

        Transposed layout: queries as rows, rounds as columns.  This fits
        the viewport and naturally groups the comparison users want --
        "how did this query perform across rounds?"

        Only renders when benchmark_rounds is non-empty (sustained mode).
        Batch reports are unaffected.
        """
        if not metrics.benchmark_rounds:
            return ""

        import statistics

        rounds = metrics.benchmark_rounds

        # Collect query names from the first round
        query_names: list[str] = []
        if rounds[0].queries:
            query_names = [q.get("name", "") for q in rounds[0].queries]

        # Build query_name -> [time_per_round] matrix
        query_times: dict[str, list[float | None]] = {qn: [] for qn in query_names}
        query_success: dict[str, list[bool]] = {qn: [] for qn in query_names}
        freshness_values: list[float] = []
        contention_count = 0

        for rnd in rounds:
            meta = rnd.round_meta
            if meta and (meta.gold_event_age_seconds or 0) > 0:
                freshness_values.append(meta.gold_event_age_seconds)
            if meta and meta.q9_contention_observed:
                contention_count += 1

            for qname in query_names:
                matched = next((q for q in rnd.queries if q.get("name") == qname), None)
                if matched:
                    query_times[qname].append(matched.get("elapsed_seconds", 0))
                    query_success[qname].append(matched.get("success", True))
                else:
                    query_times[qname].append(None)
                    query_success[qname].append(True)

        # Sort queries by Round 1 time descending (slowest first)
        sorted_queries = sorted(
            query_names,
            key=lambda q: query_times[q][0] if query_times[q][0] is not None else 0,
            reverse=True,
        )

        # Column headers: Query | Round 1..N | delta
        n_rounds = len(rounds)
        round_headers = "".join(f"<th>Round {i + 1}</th>" for i in range(n_rounds))

        # Query rows
        rows = []
        for qname in sorted_queries:
            times = query_times[qname]
            successes = query_success[qname]
            cells = []
            for i, t in enumerate(times):
                if t is not None:
                    style = ' style="color: var(--danger);"' if not successes[i] else ""
                    cells.append(f"<td{style}>{t:.1f}s</td>")
                else:
                    cells.append("<td>-</td>")

            # Delta: last - first
            first = times[0]
            last = times[-1]
            if first is not None and last is not None and n_rounds > 1:
                delta = last - first
                sign = "+" if delta >= 0 else ""
                color = (
                    "var(--danger)"
                    if delta > 0.5
                    else "var(--success)"
                    if delta < -0.5
                    else "var(--text-muted)"
                )
                delta_cell = f'<td style="color: {color};">{sign}{delta:.1f}s</td>'
            else:
                delta_cell = "<td>-</td>"

            rows.append(
                f"<tr><td><code class='mono'>{_html_escape(qname)}</code></td>{''.join(cells)}{delta_cell}</tr>"
            )

        # QpH summary row
        qph_cells = "".join(f"<td><strong>{rnd.qph:.1f}</strong></td>" for rnd in rounds)
        qph_delta_cell = ""
        if n_rounds > 1:
            qph_delta = rounds[-1].qph - rounds[0].qph
            sign = "+" if qph_delta >= 0 else ""
            color = (
                "var(--success)"
                if qph_delta > 0
                else "var(--danger)"
                if qph_delta < 0
                else "var(--text-muted)"
            )
            qph_delta_cell = (
                f'<td style="color: {color};"><strong>{sign}{qph_delta:.1f}</strong></td>'
            )
        else:
            qph_delta_cell = "<td>-</td>"

        # The headline median covers only the rounds behind the composite
        # (QpH > 0; AML: the fixed full query set); the table shows every round.
        pb = metrics.pipeline_benchmark
        median_qph = pb.in_stream_qph() if pb is not None else None
        composite_n = pb.qph_rounds() if pb is not None else 0
        median_freshness = statistics.median(freshness_values) if freshness_values else 0.0

        from lakebench.reports import derived as dv

        summary_parts = [
            f"{dv.count(n_rounds, path='benchmark_rounds')} in-stream rounds in the window",
            (
                f"Median QpH: <strong>{median_qph:.1f}</strong> over "
                + _composite_rounds_html(pb, composite_n)
                + " composite rounds"
                if median_qph is not None
                else "Median QpH: not measured (no round behind the composite)"
            ),
        ]
        if median_freshness > 0:
            summary_parts.append(
                f"Median gold event age: {median_freshness / 86400:.1f} d "
                "(corpus event time, not freshness)"
            )
        if contention_count > 0:
            n_contention = dv.count(
                contention_count,
                path="benchmark_rounds[*].round_meta.q9_contention_observed",
                where="truthy",
            )
            summary_parts.append(f"Q9 contention: {n_contention}x")

        return f"""
        <section>
            <h2>In-Stream Benchmark Rounds</h2>
            <div style="margin-bottom: 1rem; color: var(--text-muted); font-size: 0.875rem;">
                {" | ".join(summary_parts)}
            </div>
            <table>
                <thead>
                    <tr>
                        <th>Query</th>
                        {round_headers}
                        <th>&#916;</th>
                    </tr>
                </thead>
                <tbody>
                    {"".join(rows)}
                    <tr style="border-top: 2px solid var(--border); font-weight: 600;">
                        <td>QpH</td>
                        {qph_cells}
                        {qph_delta_cell}
                    </tr>
                </tbody>
            </table>
        </section>
        """

    def _generate_pipeline_benchmark_section(
        self, metrics: PipelineMetrics, verdict_status: str
    ) -> str:
        """Generate the pipeline benchmark stage matrix section."""
        from lakebench.reports.formatter import caps_bound_from, format_measurement

        pb = metrics.pipeline_benchmark
        if not pb or not pb.stages:
            return ""

        rows = []
        is_sustained = self._is_sustained(metrics)
        caps_bound = caps_bound_from(metrics)
        from lakebench.reports.formatter import trickle_caps_from

        # The trickle bounds bronze's intake in a continuous run.
        trickle_caps = trickle_caps_from(metrics) if is_sustained else []

        from lakebench.reports import derived as dv

        for si, stage in enumerate(pb.stages):
            status_class = "status-success" if stage.success else "status-failed"
            status_text = "OK" if stage.success else "FAIL"

            in_gb = f"{stage.input_size_gb:.3f}" if stage.input_size_gb > 0 else "-"
            out_gb = f"{stage.output_size_gb:.3f}" if stage.output_size_gb > 0 else "-"
            in_rows = f"{stage.input_rows:,}" if stage.input_rows > 0 else "-"
            if is_sustained:
                # The rate beside it is over the rows taken in inside the
                # window, so the count shown is the same window's.
                if stage.window_input_rows is not None:
                    in_rows = f"{stage.window_input_rows:,}" if stage.window_input_rows > 0 else "-"
                elif stage.input_rows > 0:
                    in_rows += " (to run end; window not recorded)"
            out_rows = f"{stage.output_rows:,}" if stage.output_rows else "-"
            gb_s = (
                f"{stage.throughput_gb_per_second:.4f}"
                if stage.throughput_gb_per_second > 0
                else "-"
            )
            # Per-stage rows/s goes through the shared formatter so a capped
            # stage carries its BOUNDED BY tag next to the throughput cell.
            if stage.throughput_rows_per_second > 0:
                stage_bound = caps_bound if _stage_matches_cap(stage.stage_name, caps_bound) else []
                if stage.stage_name == "bronze":
                    stage_bound = [*stage_bound, *trickle_caps]
                rows_s = format_measurement(
                    f"{stage.throughput_rows_per_second:,.0f}",
                    "",
                    caps_bound=stage_bound,
                    n_runs=1,
                )
                if is_sustained and stage.stage_name == "gold":
                    rows_s += " <small>(re-reads of silver)</small>"
            else:
                rows_s = "-"
            execs = str(stage.executor_count) if stage.executor_count > 0 else "-"
            cores = str(stage.executor_cores) if stage.executor_cores > 0 else "-"
            mem = f"{stage.executor_memory_gb:.0f}" if stage.executor_memory_gb > 0 else "-"
            qph = f"{stage.queries_per_hour:.1f}" if stage.queries_per_hour > 0 else "-"
            latency = _format_duration_ms(stage.latency_ms)
            freshness = (
                f"{stage.freshness_seconds:.1f}"
                if stage.freshness_seconds is not None and stage.freshness_seconds > 0
                else "-"
            )

            # CPU-hours per stage
            if stage.executor_count > 0 and stage.executor_cores > 0:
                stage_core_hours = (
                    stage.executor_count * stage.executor_cores * stage.elapsed_seconds / 3600.0
                )
                sp = dv.path("pipeline_benchmark", "stages", si)
                cpu_hrs = dv.total(
                    stage_core_hours,
                    paths=dv.product(
                        f"{sp}.executor_count",
                        f"{sp}.executor_cores",
                        f"{sp}.elapsed_seconds",
                        "/3600",
                    ),
                    fmt=".1f",
                )
            else:
                cpu_hrs = "-"

            elapsed = f"{stage.elapsed_seconds:.1f}s"
            n_fail = len(stage.submission_failures)
            if is_sustained and n_fail:
                # The stream waited on operator submission retries before
                # the window could open.
                # Records from before lost_seconds was kept: the time is
                # unknown, not zero.
                lost = (
                    f"{stage.submission_retry_seconds:.0f}s before it ran"
                    if all("lost_seconds" in f for f in stage.submission_failures)
                    else "time lost not recorded"
                )
                elapsed += (
                    f"<br><small>{n_fail} failed submission{'s' if n_fail != 1 else ''}, "
                    f"{lost}</small>"
                )

            if is_sustained:
                rows.append(f"""
                <tr>
                    <td><strong>{_html_escape(str(stage.stage_name))}</strong></td>
                    <td>{_html_escape(str(stage.engine))}</td>
                    <td>{elapsed}</td>
                    <td>{in_rows}</td>
                    <td>{rows_s}</td>
                    <td>{latency}</td>
                    <td>{freshness}</td>
                    <td>{execs}</td>
                    <td>{cores} x {mem}G</td>
                    <td>{cpu_hrs}</td>
                    <td>{qph}</td>
                    <td><span class="status {status_class}">{status_text}</span></td>
                </tr>
                """)
            else:
                rows.append(f"""
                <tr>
                    <td><strong>{_html_escape(str(stage.stage_name))}</strong></td>
                    <td>{_html_escape(str(stage.engine))}</td>
                    <td>{stage.elapsed_seconds:.1f}s</td>
                    <td>{in_gb}</td>
                    <td>{out_gb}</td>
                    <td>{in_rows}</td>
                    <td>{out_rows}</td>
                    <td>{gb_s}</td>
                    <td>{rows_s}</td>
                    <td>{execs}</td>
                    <td>{cores} x {mem}G</td>
                    <td>{cpu_hrs}</td>
                    <td>{qph}</td>
                    <td><span class="status {status_class}">{status_text}</span></td>
                </tr>
                """)

        passed = verdict_status == "PASSED"
        if is_sustained:
            section_title = "Pipeline Stages"
            freshness_str = (
                f"{pb.data_freshness_seconds:.1f}s"
                if pb.data_freshness_seconds is not None
                else "N/A"
            )
            summary = (
                f"Freshness: <strong>{freshness_str}</strong> | "
                "Throughput: <strong>"
                + format_measurement(
                    f"{pb.sustained_throughput_rps:,.0f} rows/s",
                    "",
                    caps_bound=(
                        [*caps_bound, *trickle_caps] if pb.sustained_throughput_rps > 0 else None
                    ),
                )
                + "</strong> | "
                f"Data: <strong>{pb.total_data_processed_gb:.1f} GiB</strong> | "
                "Rows in the window: " + _window_rows_total(pb)
            )
            header_row = """
                        <th>Stage</th>
                        <th>Engine</th>
                        <th>Time</th>
                        <th title="Rows taken in inside the measurement window">In Rows (window)</th>
                        <th title="Rows taken in inside the window per second">Rows/s (window)</th>
                        <th title="Average micro-batch processing time">Latency</th>
                        <th title="Freshness of the stage output at each commit (readers see up to one cadence more)">Freshness (s)</th>
                        <th>Executors</th>
                        <th>Cores x Mem</th>
                        <th title="executor_count x cores x elapsed / 3600">CPU-hours</th>
                        <th>QpH</th>
                        <th>Status</th>"""
            detail_cards = self._generate_sustained_detail_cards(pb, metrics)
            if not passed:
                summary = f"headline figures not shown: the run is {_html_escape(verdict_status)}"
        else:
            section_title = "Pipeline Benchmark"
            summary = (
                f"Time-to-Value: <strong>{pb.time_to_value_seconds:.1f}s</strong> | "
                f"Stage-input throughput: <strong>{pb.pipeline_throughput_gb_per_second:.3f} GiB/s</strong> | "
                f"Stage inputs: {pb.total_data_processed_gb:.1f} GiB ({_corpus_note(metrics)})"
            )
            if not passed:
                summary = f"headline figures not shown: the run is {_html_escape(verdict_status)}"
            header_row = """
                        <th>Stage</th>
                        <th>Engine</th>
                        <th>Time</th>
                        <th>In (GiB)</th>
                        <th>Out (GiB)</th>
                        <th>In Rows</th>
                        <th>Out Rows</th>
                        <th>GiB/s</th>
                        <th>Rows/s</th>
                        <th>Executors</th>
                        <th>Cores x Mem</th>
                        <th title="executor_count x cores x elapsed / 3600">CPU-hours</th>
                        <th>QpH</th>
                        <th>Status</th>"""
            detail_cards = ""

        # Per-domain detail (e.g. the AML detection scorecard). Empty string
        # for domains without extra rows. Rendered after the stage table.
        from lakebench.reports.scorecard import get_scorecard_block

        cs = metrics.config_snapshot or {}
        domain_detail = get_scorecard_block(cs.get("workload_schema")).render_detail_html(metrics)

        return f"""
        <section>
            <h2>{section_title}</h2>
            <div style="margin-bottom: 1rem; color: var(--text-muted); font-size: 0.875rem;">
                Mode: {_words.mode_label(pb.pipeline_mode)} | {summary}
            </div>
            <table>
                <thead>
                    <tr>
                        {header_row}
                    </tr>
                </thead>
                <tbody>
                    {"".join(rows)}
                </tbody>
            </table>
            {detail_cards}
            {domain_detail}
        </section>
        """

    def _generate_storage_io_section(self, record) -> str:
        """Storage I/O (metrics/io.py): the bytes the engines reported reading
        from and writing to storage, per source and round, a rate over time,
        and what was not measured. Pod network traffic and storage-array
        telemetry are not part of it."""
        from lakebench.metrics.io import bucket_series
        from lakebench.reports import derived as dv

        io = record.get("io") if isinstance(record, dict) else None
        if not isinstance(io, dict):
            return ""
        intervals = [i for i in io.get("intervals") or [] if isinstance(i, dict)]
        not_measured = [n for n in io.get("not_measured") or [] if isinstance(n, dict)]
        if not intervals and not not_measured:
            return ""
        e = _html_escape

        def size(value, path: str | None, applicable: bool = True) -> str:
            if not applicable:
                return '<span title="this source does not do that">n/a</span>'
            if value is None or not path:
                return '<span title="not measured">not measured</span>'
            if value >= 1024**3:
                return dv.total(
                    value / 1024**3, paths=dv.product(path, "/1073741824"), fmt=".2f", suffix=" GiB"
                )
            return dv.total(
                value / 1024**2, paths=dv.product(path, "/1048576"), fmt=".2f", suffix=" MiB"
            )

        def clock(stamp: str | None) -> datetime | None:
            try:
                return datetime.fromisoformat(stamp.replace("Z", "+00:00")) if stamp else None
            except ValueError:
                return None

        def round_name(label: str) -> str:
            if label == "pre_compaction":
                return "before maintenance"
            if label.startswith("round_"):
                return f"in-stream round {label.split('_', 1)[1]}"
            return label

        sources = {
            "trino": "Trino queries",
            "datagen": "Datagen",
            "spark-thrift": "Spark Thrift queries",
            "duckdb": "DuckDB queries",
        }
        groups: dict[tuple[str, str], list[dict]] = {}
        for iv in intervals:
            groups.setdefault((str(iv.get("source")), str(iv.get("label"))), []).append(iv)

        rows = []
        for (source, label), ivs in groups.items():
            paths = ivs[0].get("paths") or {}
            totals = {}
            for direction in ("read", "write"):
                vals = [
                    i.get(f"{direction}_bytes")
                    for i in ivs
                    if i.get(f"{direction}_bytes") is not None
                ]
                totals[direction] = sum(vals) if vals else None
            starts = [t for t in (clock(i.get("start")) for i in ivs) if t]
            ends = [t for t in (clock(i.get("end")) for i in ivs) if t]
            if starts and ends:
                lo, hi = min(starts), max(ends)
                window = (
                    f"{lo:%H:%M:%S}\u2013{hi:%H:%M:%S} UTC "
                    f"<small>({(hi - lo).total_seconds():,.0f} s)</small>"
                )
            else:
                window = (
                    '<span title="the run did not record when this ran">no window recorded</span>'
                )
            partial = (
                ""
                if all(i.get("complete") for i in ivs)
                else (' <small title="some query samples had no storage report">(partial)</small>')
            )
            basis = sorted(
                {b for i in ivs for b in (i.get("read_basis"), i.get("write_basis")) if b}
            )
            rows.append(
                f"<tr><td>{e(sources.get(source, source))}</td>"
                f"<td>{e(round_name(label) if source != 'datagen' else 'generate')}</td>"
                f"<td>{size(totals['read'], paths.get('read'), bool(ivs[0].get('read_basis')))}</td>"
                f"<td>{size(totals['write'], paths.get('write'), bool(ivs[0].get('write_basis')))}"
                f"{partial}</td>"
                f"<td>{window}</td>"
                f"<td><small>{e(', '.join(b.replace('_', ' ') for b in basis))}</small></td></tr>"
            )
        table = (
            "<table><thead><tr><th>Source</th><th>Round</th><th>Read</th><th>Written</th>"
            "<th>Window</th><th>Basis</th></tr></thead>"
            f"<tbody>{''.join(rows)}</tbody></table>"
            if rows
            else ""
        )

        # A rate over time from the intervals that have a window.
        placed = [i for i in intervals if i.get("start") and i.get("end")]
        chart = ""
        stamps = [t for i in placed for t in (clock(i["start"]), clock(i["end"])) if t]
        if stamps:
            lo, hi = min(stamps), max(stamps)
            span = (hi - lo).total_seconds()
            if span >= 1:
                step = next((s for s in (1, 2, 5, 10, 15, 30, 60, 120, 300) if span / s <= 80), 600)
                series = bucket_series(
                    placed, step_seconds=step, start=lo.isoformat(), end=hi.isoformat()
                )
                chart = _rate_chart_svg(series["read"], series["write"], step, lo, hi)
        unplaced = [
            i
            for i in intervals
            if not (i.get("start") and i.get("end"))
            and (i.get("read_bytes") or i.get("write_bytes"))
        ]
        notes = []
        if unplaced:
            names = ", ".join(
                sorted({sources.get(str(i.get("source")), str(i.get("source"))) for i in unplaced})
            )
            notes.append(f"Not on the chart (no time window recorded): {names}.")
        reasons = {
            "executor_io_not_collected": "executor storage I/O is not collected",
            "engine_not_instrumented": "this query engine does not report storage I/O",
            "io_not_recorded": "this record predates the storage I/O report",
        }
        by_reason: dict[tuple[str, str], list[dict]] = {}
        for n in not_measured:
            by_reason.setdefault((str(n.get("source")), str(n.get("reason"))), []).append(n)
        for (source, reason), entries in sorted(by_reason.items()):
            stages = {str(n.get("stage")) for n in entries}
            if stages == {"query"}:
                # A query engine: name the rounds that have no report.
                rounds = sorted(round_name(str(n["label"])) for n in entries if n.get("label"))
                subject = f"{sources.get(source, source)}"
                detail = ", ".join(dict.fromkeys(rounds))
            else:
                subject = source.capitalize()
                detail = ", ".join(sorted(stages))
                directions = {n.get("direction") for n in entries}
                if directions >= {"read", "write"}:
                    detail += "; read and write"
            notes.append(
                f"Not measured, {e(subject)}{f' ({e(detail)})' if detail else ''}: "
                f"{e(reasons.get(reason, reason))}."
            )
        for problem in io.get("problems") or []:
            notes.append(str(problem))
        notes.append(
            "Bytes are what the engines report reading from and writing to storage. Pod network "
            "traffic and storage-array telemetry are not included, and bytes from different "
            "sources are not added together."
        )
        note_html = "".join(
            f'<p style="color: var(--text-muted); font-size: 0.8125rem;">{n}</p>'
            if n.startswith("Not measured")
            else f'<p style="color: var(--text-muted); font-size: 0.8125rem;">{e(n)}</p>'
            for n in notes
        )
        return f"""
        <section>
            <h2>Storage I/O</h2>
            <p style="font-size: 0.875rem;">Bytes the engines reported reading from and writing
            to storage during the run. A figure that was not measured says so; it is never
            shown as zero.</p>
            {table}
            {chart}
            {note_html}
        </section>
        """

    def _generate_storage_multiple_section(self, metrics: PipelineMetrics) -> str:
        """Storage multiple (metrics/storage_multiple.py): physical over
        logical bytes per table, layer and in total, with the policy that
        produced it and what was excluded."""
        from lakebench.reports import derived as dv

        sm = getattr(metrics, "storage_multiple", None)
        if not isinstance(sm, dict):
            return ""
        e = _html_escape

        def gib(value, path: str) -> str:
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                return "-"
            return dv.total(
                value / (1024**3), paths=dv.product(path, "/1073741824"), fmt=".2f", suffix=" GiB"
            )

        def mult(row: dict, base: str) -> str:
            return dv.ratio(
                row.get("physical_bytes") or 0,
                row.get("current_bytes"),
                a_path=f"{base}.physical_bytes",
                b_path=f"{base}.current_bytes",
                fmt=".2f",
                suffix="x",
                missing="-",
            )

        rows = []
        for i, t in enumerate(sm.get("tables") or []):
            if not isinstance(t, dict):
                continue
            base = dv.path("storage_multiple", "tables", i)
            if t.get("not_measured"):
                rows.append(
                    f"<tr><td><code class='mono'>{e(str(t.get('table')))}</code></td>"
                    f"<td>{e(str(t.get('layer')))}</td>"
                    f"<td colspan='6'>not measured: {e(str(t['not_measured']))}</td></tr>"
                )
                continue
            other = gib(t.get("other_bytes"), f"{base}.other_bytes")
            if t.get("other_label"):
                other += f" <small>({e(str(t['other_label']))})</small>"
            rows.append(
                f"<tr><td><code class='mono'>{e(str(t.get('table')))}</code></td>"
                f"<td>{e(str(t.get('layer')))}</td>"
                f"<td>{gib(t.get('physical_bytes'), f'{base}.physical_bytes')}</td>"
                f"<td>{gib(t.get('current_bytes'), f'{base}.current_bytes')}</td>"
                f"<td>{gib(t.get('retained_bytes'), f'{base}.retained_bytes')}</td>"
                f"<td>{gib(t.get('metadata_bytes'), f'{base}.metadata_bytes')}</td>"
                f"<td>{other}</td><td>{mult(t, base)}</td></tr>"
            )
        for layer, acc in sorted((sm.get("layers") or {}).items()):
            base = dv.path("storage_multiple", "layers", layer)
            rows.append(
                f"<tr><td><strong>{e(layer)} layer</strong></td><td></td>"
                f"<td>{gib(acc.get('physical_bytes'), f'{base}.physical_bytes')}</td>"
                f"<td>{gib(acc.get('current_bytes'), f'{base}.current_bytes')}</td>"
                f"<td colspan='3'></td><td>{mult(acc, base)}</td></tr>"
            )
        total = sm.get("total") or {}
        if total:
            coverage = (
                f" ({total['tables_measured']} of {total['tables']} tables)"
                if isinstance(total.get("tables"), int)
                and total.get("tables_measured") != total.get("tables")
                else ""
            )
            rows.append(
                f"<tr><td><strong>Total{e(coverage)}</strong></td><td></td>"
                f"<td>{gib(total.get('physical_bytes'), 'storage_multiple.total.physical_bytes')}</td>"
                f"<td>{gib(total.get('current_bytes'), 'storage_multiple.total.current_bytes')}</td>"
                f"<td colspan='3'></td><td>{mult(total, 'storage_multiple.total')}</td></tr>"
            )
        notes = []
        if sm.get("not_measured"):
            notes.append(f"Not measured: {sm['not_measured']}.")
        excluded = sm.get("excluded") or {}
        if excluded:
            parts = []
            for label, value in sorted(excluded.items()):
                parts.append(
                    f"{label} (not in object storage)"
                    if value is None
                    else f"{label} {value / (1024**3):.2f} GiB"
                )
            notes.append("Excluded: " + "; ".join(parts) + ".")
        # Continuous datagen keeps writing for the whole window and its files
        # are kept (a bank keeps its raw messages), so the rate sizes a
        # longer run's bucket.
        fleet = getattr(metrics, "datagen_fleet", None) or {}
        wall = fleet.get("wall_elapsed_max_s") if isinstance(fleet, dict) else None
        continuous = bool(getattr(metrics, "streaming", None))
        for layer, value in sorted((sm.get("raw_files") or {}).items()):
            note = (
                f"Raw datagen files in {layer}: {value / (1024**3):.2f} GiB, physical only, "
                "outside the total."
            )
            # Only a run whose own datagen wrote through the window: a fleet
            # loaded for a --skip-generate run times a one-off bulk generate.
            dg_continuous = bool((metrics.config_snapshot or {}).get("datagen_continuous"))
            if (
                continuous
                and dg_continuous
                and isinstance(wall, (int, float))
                and wall > 0
                and value
            ):
                per_hour = value / (1024**3) / wall * 3600
                note += (
                    f" They grew {per_hour:,.0f} GiB per hour of datagen and are kept, "
                    f"so a 24-hour run needs about {per_hour * 24 / 1024:,.1f} TiB for them."
                )
            notes.append(note)
        # One entry per bucket, the name a value (never a key: the fixture
        # scrubber refuses a record keyed by bucket name).
        bucket_rows = sm.get("buckets")
        listing_notes = []
        for b in bucket_rows if isinstance(bucket_rows, list) else []:
            if not isinstance(b, dict):
                continue
            name = b.get("bucket")
            if b.get("listing_error"):
                listing_notes.append(
                    f"Listing of {name} failed ({b['listing_error']}); its tables are not measured."
                )
                continue
            value = b.get("unattributed_bytes")
            if isinstance(value, (int, float)) and not isinstance(value, bool) and value:
                notes.append(f"Unattributed in {name}: {value / (1024**3):.2f} GiB.")
        if sm.get("budget_spent"):
            notes.append(f"Time budget: {sm['budget_spent']}.")
        notes.extend(listing_notes)
        for t in sm.get("tables") or []:
            if isinstance(t, dict) and t.get("retained_error"):
                notes.append(
                    f"{t.get('table')}: retained-snapshot bytes not read ({t['retained_error']})."
                )
        if sm.get("note"):
            notes.append(f"Counts {sm['note']}.")
        note_html = "".join(
            f'<p style="color: var(--text-muted); font-size: 0.8125rem;">{e(n)}</p>' for n in notes
        )
        table = (
            "<table><thead><tr><th>Table</th><th>Layer</th><th>Physical</th>"
            '<th title="Data files of the current snapshot">Current (logical)</th>'
            '<th title="Data files only retained snapshots reference">Retained</th>'
            "<th>Metadata</th><th>Other</th><th>Multiple</th></tr></thead>"
            f"<tbody>{''.join(rows)}</tbody></table>"
            if rows
            else ""
        )
        return f"""
        <section>
            <h2>Storage multiple</h2>
            <p style="font-size: 0.875rem;">Physical bytes over the current snapshot's data
            files, at run end under maintenance policy
            <code class="mono">{e(str(sm.get("policy") or "not recorded"))}</code>
            (engine {e(str(sm.get("engine") or "none"))}). A condition of the policy, not a
            system score.</p>
            {table}
            {note_html}
        </section>
        """

    def _generate_resources_section(self, metrics: PipelineMetrics) -> str:
        """Resources as run: per job, the executors it ran with (the count
        the monitor observed, else the profile's), cores and memory per
        executor from its job profile, and the scratch PVC as the cluster
        held it (``provenance.scratch_as_ran``)."""
        e = _html_escape
        prov = metrics.provenance if isinstance(metrics.provenance, dict) else {}
        scratch_table = prov.get("scratch_as_ran")

        def _scratch(job_type: str) -> str:
            if not isinstance(scratch_table, dict):
                return "not recorded (this record predates it)"
            entry = scratch_table.get(job_type)
            if not isinstance(entry, dict):
                return "not recorded"
            if "not_recorded" in entry:
                return f"not recorded ({entry['not_recorded']})"
            size, sclass = entry.get("size_limit"), entry.get("storage_class")
            if size is None and sclass is None:
                return "no scratch PVC"
            return f"{size or 'size unknown'} on {sclass or 'class unknown'}"

        rows: list[str] = []
        if metrics.jobs:
            for j in metrics.jobs:
                if j.executor_count <= 0 and j.executor_cores <= 0:
                    continue
                rows.append(
                    f"<tr><td><code class='mono'>{e(j.job_type or j.job_name)}</code></td>"
                    f"<td>{j.executor_count or '-'}</td>"
                    f"<td>{j.executor_cores or '-'}</td>"
                    f"<td>{f'{j.executor_memory_gb:.0f} GB' if j.executor_memory_gb else '-'}</td>"
                    f"<td>{e(_scratch(j.job_type))}</td></tr>"
                )
        else:
            from lakebench.reports.replay import STREAM_STAGE

            stages = {
                st.stage_name: st
                for st in (metrics.pipeline_benchmark.stages if metrics.pipeline_benchmark else [])
            }
            for sm in metrics.streaming:
                st = stages.get(STREAM_STAGE.get(sm.job_type, ""))
                if st is None:
                    continue
                rows.append(
                    f"<tr><td><code class='mono'>{e(sm.job_type or sm.job_name)}</code></td>"
                    f"<td>{st.executor_count or '-'}</td>"
                    f"<td>{st.executor_cores or '-'}</td>"
                    f"<td>{f'{st.executor_memory_gb:.0f} GB' if st.executor_memory_gb else '-'}</td>"
                    f"<td>{e(_scratch(sm.job_type))}</td></tr>"
                )
        if not rows:
            return ""
        return f"""
        <section>
            <h2>Resources as run</h2>
            <table>
                <thead>
                    <tr>
                        <th>Job</th>
                        <th title="As recorded: batch, the executors the monitor saw (every executor that ran, replacements included), else the job profile's count; continuous, the count the stream was submitted with">Executors</th>
                        <th>Cores per executor</th>
                        <th>Memory per executor</th>
                        <th>Scratch as ran</th>
                    </tr>
                </thead>
                <tbody>
                    {"".join(rows)}
                </tbody>
            </table>
        </section>
        """

    def _generate_config_section(self, metrics: PipelineMetrics) -> str:
        """Generate configuration section HTML.

        Args:
            metrics: Pipeline metrics

        Returns:
            HTML string
        """
        config = metrics.config_snapshot
        if not config:
            return ""

        items = []

        # Extract key config values (supports both old inline and new snapshot formats)
        config_keys = [
            ("Name", config.get("name")),
            ("Scale", config.get("scale")),
            ("Approx Bronze GB", config.get("approx_bronze_gb")),
            ("Processing Pattern", config.get("processing_pattern")),
            # S3 Endpoint intentionally not rendered: a report.html shared off
            # the operator's host would leak the endpoint value. The storage
            # backend type is already in system_identity for comparability.
            # Executor sizing is in "Resources as run" (what each job ran
            # with), not here: spark.executor in the snapshot sized nothing.
            (
                "Catalog Type",
                config.get("catalog")
                or config.get("architecture", {}).get("catalog", {}).get("type"),
            ),
            (
                "Table Format",
                config.get("table_format")
                or config.get("architecture", {}).get("table_format", {}).get("type"),
            ),
            ("Query Engine", config.get("query_engine")),
            ("Trino Workers", config.get("trino", {}).get("worker", {}).get("replicas")),
            ("Datagen Image", config.get("images", {}).get("datagen")),
        ]

        for label, value in config_keys:
            if value:
                items.append(f"""
                <div class="config-item">
                    <span class="config-key">{label}</span>
                    <span class="mono">{_html_escape(str(value))}</span>
                </div>
                """)

        if not items:
            return ""

        return f"""
        <section>
            <h2>Configuration</h2>
            <div class="config-grid">
                {"".join(items)}
            </div>
        </section>
        """

    def _generate_experiment_section(self, metrics: PipelineMetrics) -> str:
        """The experiment block (metrics/experiment.py): what produced the run."""
        e = _html_escape
        exp = metrics.experiment_block()
        if not exp:
            return (
                "<section><h2>Experiment</h2><p>No provenance: this run was recorded before "
                "the experiment block, so it cannot be compared with another run.</p></section>"
            )
        w = exp.get("workload") or {}
        c = exp.get("corpus") or {}
        dg = c.get("datagen") or {}
        a = exp.get("architecture") or {}
        lim = exp.get("limits") or {}
        st = exp.get("stages") or {}
        rules = exp.get("rules") or {}
        res = exp.get("results") or {}
        sup = exp.get("support") or {}
        eff = exp.get("effective_maintenance") or {}
        rep = exp.get("repetitions") or {}
        eff_reasons = list(eff.get("reasons") or [])
        settings = exp.get("maintenance_settings") or "none"
        pb = metrics.pipeline_benchmark
        if pb and pb.pipeline_mode == "loop":
            # Run-end maintenance is a batch step; a loop run maintains at the
            # close of every iteration.
            eff_reasons = [r for r in eff_reasons if "the run ended before maintenance" not in r]
            settings = (
                "maintenance runs at the close of each iteration and is shown in the Loop section"
            )

        def comp(key: str) -> str:
            v = a.get(key) or {}
            return f"{v.get('type')} ({v.get('version') or v.get('image') or 'version unknown'})"

        digest = dg.get("digest") or f"unresolved: {dg.get('digest_reason', 'unknown')}"
        caps_hit = [x["job_type"] for x in lim.get("executors") or [] if x.get("cap_hit")]
        try:
            from lakebench.metrics.experiment import identity_hash

            ident = identity_hash(exp)
        except Exception:  # noqa: BLE001
            ident = "unresolved"
        rows = [
            ("Experiment identity digest", ident),
            ("Workload", f"{w.get('name')} {w.get('version')}"),
            ("Generator model version", w.get("generator_model_version") or "none"),
            ("Corpus id", c.get("id")),
            ("Seed", _seed_label(c.get("seed"))),
            ("Corpus role", c.get("corpus_role") or "none"),
            ("Scale", c.get("scale")),
            ("Mode", _words.mode_label(exp.get("mode"))),
            ("Datagen image", dg.get("pod_image") or c.get("generator_image")),
            ("Datagen digest", digest),
            ("Recipe", a.get("recipe")),
            ("Catalog", comp("catalog")),
            ("Table format", comp("table_format")),
            ("Pipeline engine", comp("pipeline_engine")),
            ("Query engine", comp("query_engine")),
            ("Query access path", a.get("query_access_path") or "none"),
            ("Support state", f"{sup.get('state', 'unknown')} ({sup.get('basis', '')})"),
            ("Maintenance policy (requested)", exp.get("maintenance_policy_id")),
            (
                "Maintenance (effective, what ran)",
                f"{eff.get('id')} [{eff.get('detail_id') or ''}; {eff.get('basis') or ''}]"
                + (f" -- {'; '.join(eff_reasons)}" if eff_reasons else ""),
            ),
            *(
                [("Maintenance known limitations", "; ".join(eff["known_limitations"]))]
                if eff.get("known_limitations")
                else []
            ),
            ("Maintenance settings", settings),
            *(
                [("In-stream QpH rounds", lim.get("benchmark_rounds"))]
                if exp.get("mode") == "sustained"
                else []
            ),
            ("System", exp.get("system") or "unknown"),
            (
                "Corpus observed",
                "yes (from the datagen pods)"
                if c.get("observed")
                else c.get("observed_note") or "no",
            ),
            ("Corpus problems", "; ".join(c.get("problems") or []) or "none"),
            (
                "Repetitions",
                f"runs n={rep.get('runs', 1)}, benchmark samples per query "
                f"{rep.get('benchmark_samples_per_query') or 'none'}"
                + (
                    f", in-stream rounds {rep['benchmark_rounds']}"
                    if rep.get("benchmark_rounds")
                    else ""
                ),
            ),
            ("Stages executed", ", ".join(st.get("executed") or []) or "none"),
            ("Stages skipped or failed", ", ".join(st.get("skipped") or []) or "none"),
            ("Executor caps hit (Lakebench limit)", ", ".join(caps_hit) or "none"),
            (
                "Lakebench limits that bound the run",
                self._bound_with_cap_names(_binding_caps(metrics)) or "none",
            ),
            (
                "Auto-sizing cuts (Lakebench limit)",
                "; ".join(lim.get("autosize_cuts") or []) or "none",
            ),
            (
                "Query set",
                res.get("query_set_id")
                or ("not recorded" if metrics.benchmark else "none (no benchmark ran)"),
            ),
        ]
        if rules:
            rows.append(("Rules executed", ", ".join(rules.get("executed") or []) or "none"))
            skipped = rules.get("skipped") or {}
            rows.append(
                ("Rules skipped", ", ".join(f"{k} ({v})" for k, v in skipped.items()) or "none")
            )
        if lim.get("max_files_per_trigger") is not None:
            rows.append(("Trickle rate (files per trigger)", lim["max_files_per_trigger"]))
        body = "".join(
            f"<tr><td>{e(str(k))}</td><td><code class='mono'>{e(str(v))}</code></td></tr>"
            for k, v in rows
        )
        return (
            "<section><h2>Experiment</h2>"
            "<p>Two runs can be compared when their workload, corpus, mode and query set "
            "match (and, for an AML batch run, their alert sets are equal). Lakebench does "
            "not compare query answers: read the row counts and numbers of both reports. "
            "The identity digest hashes the workload, corpus, mode, execution conditions "
            "and system; it does not include the recipe or its components, which are "
            "listed separately.</p>"
            f"<table><tbody>{body}</tbody></table>"
            f"{self._alert_set_html(exp)}</section>"
        )

    @staticmethod
    def _alert_set_html(exp: dict) -> str:
        """The AML batch alert set (per rule: alerts and an order-independent
        hash), or why it is missing; "" for a run that records none."""
        from lakebench.metrics.alert_set import alert_set_missing, alert_set_of, shape_problem

        e = _html_escape
        value = alert_set_of(exp)
        if value is None:
            missing = alert_set_missing(exp)
            return f"<h3>Alert set</h3><p>{e(missing)}</p>" if missing else ""
        problem = shape_problem(value)
        if problem is not None:
            return f"<h3>Alert set</h3><p>malformed, not comparable: {e(problem)}</p>"
        by_rule = value.get("by_rule") or {}
        body = "".join(
            f"<tr><td>{e(str(r))}</td><td>{e(str(p.get('rows')))}</td>"
            f"<td><code class='mono'>{e(str(p.get('h')))}</code></td></tr>"
            for r, p in sorted(by_rule.items())
        )
        body += (
            f"<tr><td>total</td><td>{e(str(value.get('rows')))}</td>"
            f"<td><code class='mono'>{e(str(value.get('h')))}</code></td></tr>"
        )
        return (
            "<h3>Alert set</h3>"
            "<table><thead><tr><th>Rule</th><th>Alerts</th><th>Hash</th></tr></thead>"
            f"<tbody>{body}</tbody></table>"
        )

    # Infrastructure pods excluded from the per-stage summary table
    # (observability stack overhead, not pipeline performance data).
    _INFRA_PREFIXES = (
        "alertmanager",
        "grafana",
        "kube-state-metrics",
        "prometheus",
        "node-exporter",
        "operator",
    )

    @staticmethod
    def _classify_pod_stage(pod: dict) -> str:
        """Map a pod to its pipeline stage for aggregation."""
        name = pod.get("pod_name", "")
        component = pod.get("component", "")

        # Spark executor/driver -- stage is in the pod name
        if "spark" in component or "exec" in name or "driver" in name:
            lower = name.lower()
            if "bronze" in lower:
                return "bronze"
            if "silver" in lower:
                return "silver"
            if "gold" in lower:
                return "gold"
            return "spark-other"

        if "trino" in component or "trino" in name:
            return "trino"
        if "duckdb" in component or "duckdb" in name:
            return "duckdb"
        if any(c in component for c in ("hive", "polaris", "postgres")):
            return "catalog"
        if "datagen" in component or "datagen" in name:
            return "datagen"
        return "other"

    def _generate_platform_section(self, platform_metrics: dict | None) -> str:
        """Generate platform metrics section HTML.

        Per-stage summary table as primary view with ghost/infra pod
        filtering at render time.  Full per-pod data in collapsed detail.
        """
        if not platform_metrics:
            return """
        <section>
            <h2>Platform Metrics</h2>
            <p style="color: var(--text-muted); font-size: 0.875rem;">
                Not collected: observability was off for this run, so no per-pod
                CPU or memory was read from Prometheus. Stage figures above come
                from the run's own record.</p>
        </section>
        """

        pods = platform_metrics.get("pods", [])
        if not pods and not platform_metrics.get("collection_error"):
            platform_metrics = {
                **platform_metrics,
                "collection_error": "Prometheus returned no pod series for this namespace",
            }

        duration = platform_metrics.get("duration_seconds", 0)

        # Ghost filter -- render-time only, JSON keeps full list. A value
        # that was not collected (None) is unknown, so it never makes a ghost.
        def _is_ghost(p: dict) -> bool:
            cpu, mem = p.get("cpu_max_cores"), p.get("memory_max_bytes")
            return cpu is not None and mem is not None and cpu < 0.01 and mem < 10 * 1024 * 1024

        from lakebench.reports import derived as dv

        active_idx = [i for i, p in enumerate(pods) if not _is_ghost(p)]
        active_pods = [pods[i] for i in active_idx]
        ghost_count = len(pods) - len(active_pods)

        # Exclude infra pods from the per-stage summary (kept in detail)
        pipeline_idx = [
            i
            for i in active_idx
            if not any(pods[i].get("pod_name", "").startswith(pfx) for pfx in self._INFRA_PREFIXES)
        ]

        def _pod_path(i: int, key: str) -> str:
            return dv.path("platform_metrics", "pods", i, key)

        # The ghost filter is a render rule; the count names the pods it kept.
        active_html = dv.total(
            len(active_idx),
            paths=[dv.counted("count", _pod_path(i, "pod_name")) for i in active_idx] or "0",
            fmt=",d",
        )

        # Aggregate by stage
        stage_agg: dict[str, dict] = {}
        for i in pipeline_idx:
            pod = pods[i]
            stage = self._classify_pod_stage(pod)
            if stage not in stage_agg:
                stage_agg[stage] = {
                    "pods": 0,
                    "idx": [],
                    "cpu_sum": 0.0,
                    "cpu_max": 0.0,
                    "mem_sum": 0,
                    "mem_max": 0,
                }
            agg = stage_agg[stage]
            agg["pods"] += 1
            agg["idx"].append(i)
            agg["cpu_sum"] += pod.get("cpu_avg_cores") or 0
            agg["cpu_max"] += pod.get("cpu_max_cores") or 0
            agg["mem_sum"] += pod.get("memory_avg_bytes") or 0
            agg["mem_max"] += pod.get("memory_max_bytes") or 0

        # Render stage rows in logical order
        _STAGE_ORDER = [
            "bronze",
            "silver",
            "gold",
            "trino",
            "duckdb",
            "catalog",
            "datagen",
            "spark-other",
            "other",
        ]
        stage_rows = []
        for stage in _STAGE_ORDER:
            agg = stage_agg.get(stage)
            if not agg:
                continue
            idx = agg["idx"]

            def _sum(key: str, value: float, *, gib: bool = False, _idx=idx) -> str:
                # Pods without the value are left out of the sum and counted
                # beside it; with none known the sum is not collected.
                known = [i for i in _idx if pods[i].get(key) is not None]
                if not known:
                    return _NOT_COLLECTED_CELL
                partial = len(_idx) - len(known)
                note = (
                    f" ({partial} pod{'s' if partial > 1 else ''} not collected)" if partial else ""
                )
                if gib:
                    return dv.total(
                        value / (1024**3),
                        paths=[dv.product(_pod_path(i, key), "/1073741824") for i in known],
                        fmt=".1f",
                        suffix=" GiB" + note,
                    )
                return dv.total(
                    value, paths=[_pod_path(i, key) for i in known], fmt=".2f", suffix=note
                )

            stage_rows.append(
                f"<tr><td><strong>{stage}</strong></td>"
                f"<td>{dv.total(agg['pods'], paths=[dv.counted('count', _pod_path(i, 'pod_name')) for i in idx], fmt=',d')}</td>"
                f"<td>{_sum('cpu_avg_cores', agg['cpu_sum'])}</td>"
                f"<td>{_sum('cpu_max_cores', agg['cpu_max'])}</td>"
                f"<td>{_sum('memory_avg_bytes', agg['mem_sum'], gib=True)}</td>"
                f"<td>{_sum('memory_max_bytes', agg['mem_max'], gib=True)}</td></tr>"
            )

        # Records collected before the per-container queries summed each
        # pod's cgroup total, its pause container and any duplicate kubelet
        # scrape into the pod, so their figures are inflated by an unknown
        # factor; say so rather than present them under the new labels.
        from lakebench.observability.platform_collector import POD_QUERY_VERSION

        version_note = ""
        if (platform_metrics.get("query_version") or 1) < POD_QUERY_VERSION:
            version_note = (
                '<p style="color: var(--warning); font-size: 0.875rem;">'
                "Collected by an older Lakebench whose queries summed each pod's own "
                "total, its pause container and any duplicate scrape with its "
                "containers: the CPU and memory figures below count containers more "
                "than once and overstate use by an unknown factor.</p>"
            )

        # Collection error
        error_note = ""
        collection_error = platform_metrics.get("collection_error")
        if collection_error:
            error_note = f'<p style="color: var(--warning); font-size: 0.875rem;">Not collected or partial: {_html_escape(str(collection_error))}</p>'

        # Tier 2 status indicator
        engine = platform_metrics.get("engine")
        tier2_items = []
        if engine:
            tc = engine.get("trino_completed_queries")
            tf = engine.get("trino_failed_queries")
            if tc is not None:
                tier2_items.append(
                    f"Trino queries completed during the run: {tc}"
                    + (f" | failed: {tf}" if tf else "")
                )
        tier2_html = ""
        if tier2_items:
            tier2_html = (
                '<div style="margin-bottom: 1rem; padding: 0.75rem; '
                "background: var(--bg); border-radius: 0.25rem; "
                'font-size: 0.85rem;">'
                f"<strong>Engine Metrics (Tier 2):</strong> {' | '.join(tier2_items)}"
                "</div>"
            )
        elif not collection_error:
            tier2_html = (
                '<p style="color: var(--text-muted); font-size: 0.8rem; '
                'margin-bottom: 0.75rem; font-style: italic;">'
                "Engine metrics not collected: Spark's are not exported (pipeline "
                "jobs run with the Spark UI off, which serves them), and Trino's "
                "JMX exporter returned no series for this run.</p>"
            )

        # S3 summary
        s3_html = (
            '<div style="margin-bottom: 1rem; font-size: 0.85rem; color: var(--text-muted);">'
            "S3 request counts and latency: not collected (no source emits them yet). "
            "Bytes stored are in the storage section.</div>"
        )

        # Per-pod detail rows (full list minus true ghosts)
        detail_rows = []

        def _cores(v: float | None) -> str:
            return _NOT_COLLECTED_CELL if v is None else f"{v:.2f}"

        def _gib(v: float | None) -> str:
            return _NOT_COLLECTED_CELL if v is None else f"{v / (1024**3):.1f} GiB"

        for pod in active_pods:
            detail_rows.append(
                f'<tr><td class="mono">{_html_escape(str(pod.get("pod_name", "unknown")))}</td>'
                f"<td>{_html_escape(str(pod.get('component', 'unknown')))}</td>"
                f"<td>{_cores(pod.get('cpu_avg_cores'))}</td>"
                f"<td>{_cores(pod.get('cpu_max_cores'))}</td>"
                f"<td>{_gib(pod.get('memory_avg_bytes'))}</td>"
                f"<td>{_gib(pod.get('memory_max_bytes'))}</td></tr>"
            )

        ghost_note = f" ({ghost_count} ghost pods filtered)" if ghost_count > 0 else ""

        return f"""
        <section>
            <h2>Platform Metrics</h2>
            <div style="margin-bottom: 1rem; color: var(--text-muted); font-size: 0.875rem;">
                Platform metrics collected over {duration:.0f}s | {dv.count(len(pods), path="platform_metrics.pods")} pods observed | {active_html} active{ghost_note}
            </div>
            {version_note}
            {error_note}
            {tier2_html}
            {s3_html}
            <table>
                <thead>
                    <tr>
                        <th>Stage</th>
                        <th>Pods</th>
                        <th title="Sum of each pod's average">CPU Avg (cores, sum of per-pod averages)</th>
                        <th title="Each pod's peak, taken at its own moment, summed; not a concurrent peak">CPU Max (cores, sum of per-pod peaks)</th>
                        <th title="Sum of each pod's average">Mem Avg (sum of per-pod averages)</th>
                        <th title="Each pod's peak, taken at its own moment, summed; not a concurrent peak">Mem Max (sum of per-pod peaks)</th>
                    </tr>
                </thead>
                <tbody>
                    {"".join(stage_rows)}
                </tbody>
            </table>
            <details style="margin-top: 1rem;">
                <summary style="cursor: pointer; color: var(--text-muted); font-size: 0.85rem;">
                    Per-pod detail ({active_html} pods)
                </summary>
                <table style="margin-top: 0.5rem;">
                    <thead>
                        <tr>
                            <th>Pod</th>
                            <th>Component</th>
                            <th>CPU Avg (cores)</th>
                            <th>CPU Max (cores)</th>
                            <th>Mem Avg</th>
                            <th>Mem Max</th>
                        </tr>
                    </thead>
                    <tbody>
                        {"".join(detail_rows)}
                    </tbody>
                </table>
            </details>
        </section>
        """
