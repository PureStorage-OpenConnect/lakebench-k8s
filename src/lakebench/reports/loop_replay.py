"""The data block of the Workload replay for a loop run.

A loop run is one report: N iterations of the AML pipeline over a growing
history. ``build_loop_replay`` turns the serialized run record into the block
the replay will draw: per iteration the datagen, the stage segments, the
investigator sessions, the period close and the values of the cards, then the
run's end (benchmark windows and cleanup) and the loop's own status.

Like ``replay.build_replay``, every element names the record path it came
from and says whether it was recorded or derived, and a value the record does
not hold is ``NR`` (not recorded), never a stand-in. All times are seconds on
the run clock: zero is the record's ``start_time``.

Stage segments are read from each cycle's own jobs, by job type. The record's
``pipeline_benchmark.stages`` reuses the bronze, silver and gold names across
iterations and is not read. A job's recorded start is not trusted to be the
start of its own work, so a segment's window is derived: it ends where the job
ended and begins its recorded elapsed seconds earlier, which makes the
segment's length equal the elapsed seconds the iteration record shows for the
stage. There is no storage-rate lane: the record's write bytes are summed
across iterations onto the last window, so no rate over time can be read.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from html import escape
from typing import Any

from lakebench.metrics.loop_record import (
    HEADLINE_PATHS,
    JOB_STAGES,
    ML_RULE,
    month_label,
    month_number,
)
from lakebench.reports.replay import _CSS, _epoch, _json_for_script, _offset

LOOP_REPLAY_VERSION = 1

RECORDED = "recorded"
NR = "NR: not recorded"
_ELAPSED_BASIS = "derived: start is end minus recorded elapsed"

_MISSING = object()
_PATH_PART = re.compile(r"\[(\d+)\]|([^.\[\]]+)")

#: The stage segments of an iteration in the order it runs them, by stage name.
_SEGMENT_STAGES = tuple(name for name, _ in JOB_STAGES.values())
_JOB_TYPE_OF = {name: job_type for job_type, (name, _) in JOB_STAGES.items()}
_LAYERS = ("bronze", "silver", "gold")
_MODEL_FIELDS = (
    "promoted",
    "version_in_production",
    "ap_challenger",
    "ap_production",
    "train_rows",
    "train_months",
    "evaluate_month",
    "reason",
)
_SUMMARY_FIELDS = ("first", "last", "growth", "slope", "per_iteration")


def _resolve(root: Any, path: str) -> Any:
    """The value at *path* (dotted keys and ``[n]`` indexes) or ``_MISSING``."""
    value = root
    for index, key in _PATH_PART.findall(path):
        if index:
            if not isinstance(value, list) or int(index) >= len(value):
                return _MISSING
            value = value[int(index)]
        else:
            if not isinstance(value, Mapping) or key not in value:
                return _MISSING
            value = value[key]
    return value


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _num(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _round(value: float | None, digits: int = 3) -> float | None:
    return None if value is None else round(value, digits)


def _cell(value: Any, path: str, basis: str = RECORDED, **extra: Any) -> dict[str, Any]:
    """One value with its record path and basis; ``NR`` when there is no value."""
    if value is None:
        return {"value": None, "path": path, "basis": NR, **extra}
    return {"value": value, "path": path, "basis": basis, **extra}


def _at(record: Mapping[str, Any], path: str, basis: str = RECORDED) -> dict[str, Any]:
    value = _resolve(record, path)
    return _cell(None if value is _MISSING else value, path, basis)


def _recorded(record: Mapping[str, Any], path: str) -> dict[str, Any]:
    """Like ``_at``, but a field that is recorded as empty (no failure reason,
    say) stays recorded: None there means nothing to report, not NR."""
    value = _resolve(record, path)
    if value is _MISSING:
        return _cell(None, path)
    return {"value": value, "path": path, "basis": RECORDED}


def _span(
    start: float | None, end: float | None, path: str, basis: str, **extra: Any
) -> dict[str, Any]:
    """A window on the run clock; ``NR`` when either end is not known."""
    if start is None or end is None:
        return {"start": None, "end": None, "path": path, "basis": NR, **extra}
    return {"start": _round(start), "end": _round(end), "path": path, "basis": basis, **extra}


def _newest_month(complete: Any) -> str | None:
    """The newest month in the data as the loop table derives it: the one after
    the last complete month."""
    if not isinstance(complete, list) or not complete:
        return None
    try:
        return month_label(month_number(complete[-1]) + 1)
    except (ValueError, TypeError):
        return None


def _job_window(job: Mapping[str, Any], t0: float) -> tuple[float | None, float | None]:
    """The job's window on the run clock: it ends at its recorded end and
    began its recorded elapsed seconds before."""
    end = _offset(job.get("end_time"), t0)
    elapsed = _num(job.get("elapsed_seconds"))
    if end is None or elapsed is None:
        return None, None
    return end - elapsed, end


def _jobs_by_type(cycle: Mapping[str, Any]) -> dict[str, int]:
    """Index in ``cycle["jobs"]`` of the last job of each type."""
    found: dict[str, int] = {}
    for j, job in enumerate(cycle.get("jobs") or []):
        if isinstance(job, Mapping) and job.get("job_type"):
            found[str(job["job_type"])] = j
    return found


def _segments(
    record: Mapping[str, Any],
    base: str,
    cycle: Mapping[str, Any],
    t0: float,
) -> list[dict[str, Any]]:
    """The stage segments of one cycle. A segment's seconds and status are the
    iteration record's (``loop.stages``) when it has them, else derived from the
    job: a cycle with no iteration record still draws its jobs."""
    by_type = _jobs_by_type(cycle)
    out: list[dict[str, Any]] = []
    for stage in _SEGMENT_STAGES:
        j = by_type.get(_JOB_TYPE_OF[stage])
        if j is None:
            continue
        path = f"{base}.jobs[{j}]"
        job = cycle["jobs"][j]
        start, end = _job_window(job, t0)
        success = job.get("success")
        seconds = _num(job.get("elapsed_seconds"))
        stage_path = f"{base}.loop.stages.{stage}"
        if _resolve(record, f"{stage_path}.seconds") not in (_MISSING, None):
            seconds_cell = _at(record, f"{stage_path}.seconds")
        else:
            seconds_cell = _cell(
                _round(seconds, 2),
                f"{path}.elapsed_seconds",
                "derived: recorded elapsed seconds rounded to 0.01",
            )
        if _resolve(record, f"{stage_path}.status") not in (_MISSING, None):
            status_cell = _at(record, f"{stage_path}.status")
        else:
            status_cell = _cell(
                None if success is None else ("pass" if success else "fail"),
                f"{path}.success",
                "derived: pass when the job succeeded",
            )
        segment: dict[str, Any] = {
            "stage": stage,
            **_span(start, end, path, _ELAPSED_BASIS),
            "seconds": seconds_cell,
            "status": status_cell,
            "input_rows": _at(record, f"{path}.input_rows"),
        }
        if success is False:
            segment["reason"] = _recorded(record, f"{path}.error_message")
        out.append(segment)
    return out


def _investigators(
    record: Mapping[str, Any], loop_path: str, loop: Mapping[str, Any], t0: float
) -> dict[str, Any]:
    path = f"{loop_path}.system.investigators"
    block = (loop.get("system") or {}).get("investigators")
    window = block.get("window") if isinstance(block, Mapping) else None
    start = _offset((window or {}).get("start"), t0)
    end = _offset((window or {}).get("end"), t0)
    reason = block.get("reason") if isinstance(block, Mapping) else None
    return {
        **_span(start, end, f"{path}.window", RECORDED),
        "sessions_run": _at(record, f"{path}.sessions_run"),
        "sessions_requested": _at(record, f"{path}.sessions_requested"),
        "p50_s": _at(record, f"{loop_path}.system.investigator_p50_s"),
        "reason": _recorded(record, f"{path}.reason") if reason is not None else None,
    }


def _period_close(
    record: Mapping[str, Any],
    loop_path: str,
    loop: Mapping[str, Any],
    t0: float,
    segments: list[dict[str, Any]],
    investigators: Mapping[str, Any],
) -> dict[str, Any] | None:
    """The time between the last measured work and the iteration's window end.
    Absent for an iteration that did not pass: the loop stopped there."""
    if loop.get("status") != "pass":
        return None
    end = _offset((loop.get("window") or {}).get("end"), t0)
    if end is None:
        return None
    source = f"{loop_path}.system.investigators.window.end"
    start = investigators["end"]
    if start is None:
        ends = [(s["end"], s["path"]) for s in segments if s["end"] is not None]
        if not ends:
            return None
        start, path = max(ends)
        source = f"{path}.end_time"
    if end <= start:
        return None
    system = loop.get("system") or {}
    reproduce = system.get("reproduce")
    reproduce = reproduce if isinstance(reproduce, Mapping) else {}
    repro_path = f"{loop_path}.system.reproduce"
    if "reproduce_s" in reproduce:
        repro = {
            "status": "ran",
            "seconds": _at(record, f"{repro_path}.reproduce_s"),
            "rows": _at(record, f"{repro_path}.rows"),
        }
    elif "skipped" in reproduce:
        repro = {"status": "skipped", "reason": _at(record, f"{repro_path}.skipped")}
    else:
        repro = {"status": "NR", "reason": _cell(None, repro_path)}
    return {
        **_span(
            start,
            end,
            f"{loop_path}.window.end",
            "derived: from the end of the investigators (or the last job) to the window end",
            sources=[source, f"{loop_path}.window.end"],
        ),
        # Listed, not placed: the record holds how long each took, not when.
        "maintenance_s": _at(record, f"{loop_path}.system.maintenance.maintenance_s"),
        "reproduce": repro,
        "storage": {
            "value": None,
            "path": f"{loop_path}.system.storage",
            "basis": "NR: the storage measurement records no duration",
        },
    }


def _model(record: Mapping[str, Any], loop_path: str, loop: Mapping[str, Any]) -> dict[str, Any]:
    present = isinstance((loop.get("business") or {}).get("model"), Mapping)
    base = f"{loop_path}.business.model"
    if not present:
        return {f: _cell(None, f"{base}.{f}") for f in _MODEL_FIELDS}
    return {f: _at(record, f"{base}.{f}") for f in _MODEL_FIELDS}


def _storage(record: Mapping[str, Any], loop_path: str, loop: Mapping[str, Any]) -> dict[str, Any]:
    base = f"{loop_path}.system.storage"
    storage = (loop.get("system") or {}).get("storage")
    unknown = None
    if isinstance(storage, Mapping) and storage.get("status") == "unknown":
        unknown = str(storage.get("reason"))
    layers: dict[str, Any] = {}
    for layer in _LAYERS:
        layers[layer] = {
            "physical_bytes": _at(record, f"{base}.layers.{layer}.physical_bytes"),
            "current_bytes": _at(record, f"{base}.layers.{layer}.current_bytes"),
        }
    return {"unknown": unknown, "layers": layers, "tags_live": _at(record, f"{base}.tags_live")}


def _platform(record: Mapping[str, Any], loop_path: str, loop: Mapping[str, Any]) -> dict[str, Any]:
    base = f"{loop_path}.system.platform"
    platform = (loop.get("system") or {}).get("platform")
    if not isinstance(platform, Mapping) or not platform:
        return {"status": "NR", "reason": None, "path": base, "basis": NR}
    if "absent" in platform:
        return {"status": "absent", "reason": platform["absent"], "path": base, "basis": RECORDED}
    if platform.get("status") == "unknown":
        return {
            "status": "unknown",
            "reason": platform.get("reason"),
            "path": base,
            "basis": RECORDED,
        }
    return {
        "status": "present",
        "reason": platform.get("collection_error"),
        "duration_seconds": _at(record, f"{base}.duration_seconds"),
        "path": base,
        "basis": RECORDED,
    }


def _cards(
    record: Mapping[str, Any],
    base: str,
    cycle: Mapping[str, Any],
    loop: Mapping[str, Any],
    by_type: Mapping[str, int],
    segments: list[dict[str, Any]],
) -> dict[str, Any]:
    loop_path = f"{base}.loop"
    alerts = (loop.get("business") or {}).get("alerts")
    total = (
        sum(v for v in alerts.values() if _num(v) is not None)
        if isinstance(alerts, Mapping) and alerts
        else None
    )
    gold = by_type.get("gold-finalize")
    gold_path = None if gold is None else f"{base}.jobs[{gold}]"
    bronze = next((s for s in segments if s["stage"] == "bronze-verify"), None)
    return {
        "rows": bronze["input_rows"] if bronze else _cell(None, f"{base}.jobs[*].input_rows"),
        "alerts_total": _cell(
            total,
            f"{loop_path}.business.alerts",
            "derived: sum of the alerts of every rule",
        ),
        "alerts_ml": _at(record, f"{loop_path}.business.alerts.{ML_RULE}"),
        "escalations": (
            _at(record, f"{gold_path}.tm_ops.funnel.escalated")
            if gold_path
            else _cell(None, f"{base}.jobs[*].tm_ops.funnel.escalated")
        ),
        "pending": (
            _at(record, f"{gold_path}.tm_ops.alerts_by_disposition.pending_l1")
            if gold_path
            else _cell(None, f"{base}.jobs[*].tm_ops.alerts_by_disposition.pending_l1")
        ),
        "ml_only_escalations": _at(record, f"{loop_path}.business.ml_only_escalations"),
        "model": _model(record, loop_path, loop),
        "storage": _storage(record, loop_path, loop),
        "platform": _platform(record, loop_path, loop),
        "headline": {
            name: _at(record, f"{loop_path}." + ".".join(path))
            for name, path in HEADLINE_PATHS.items()
        },
    }


def _iteration(
    record: Mapping[str, Any], i: int, cycle: Mapping[str, Any], t0: float
) -> dict[str, Any]:
    base = f"cycles[{i}]"
    loop = cycle.get("loop")
    loop = loop if isinstance(loop, Mapping) and loop else None
    segments = _segments(record, base, cycle, t0)
    datagen_start = _offset(cycle.get("datagen_start"), t0)
    datagen_end = _offset(cycle.get("datagen_end"), t0)
    out: dict[str, Any] = {
        "index": i,
        "path": base,
        "has_record": loop is not None,
        "datagen": _span(
            datagen_start,
            datagen_end,
            f"{base}.datagen_start",
            RECORDED,
            sources=[f"{base}.datagen_start", f"{base}.datagen_end"],
        ),
        "stages": segments,
    }
    if loop is None:
        out["note"] = "no iteration record"
        return out
    loop_path = f"{base}.loop"
    investigators = _investigators(record, loop_path, loop, t0)
    stages = _mapping(loop.get("stages"))
    gold_end = next((s["end"] for s in segments if s["stage"] == "gold-finalize"), None)
    gates = stages.get("gates") if isinstance(stages.get("gates"), Mapping) else None
    window = _mapping(loop.get("window"))
    complete = _mapping(loop.get("months")).get("complete")
    out.update(
        {
            "k": _at(record, f"{loop_path}.k"),
            "newest_month": _cell(
                _newest_month(complete),
                f"{loop_path}.months.complete",
                "derived: the month after the last complete month",
            ),
            "history_rows": _at(record, f"{loop_path}.history_rows"),
            "status": _at(record, f"{loop_path}.status"),
            "reason": _recorded(record, f"{loop_path}.reason"),
            "band": _span(
                _offset(window.get("start"), t0),
                _offset(window.get("end"), t0),
                f"{loop_path}.window",
                RECORDED,
                sources=[f"{loop_path}.window.start", f"{loop_path}.window.end"],
            ),
            "skipped": [
                {"stage": name, "reason": _at(record, f"{loop_path}.stages.{name}.reason")}
                for name, st in stages.items()
                if isinstance(st, Mapping) and st.get("status") == "skipped"
            ],
            "gates": {
                "at": _round(gold_end) if gates is not None and gold_end is not None else None,
                "path": f"{loop_path}.stages.gates",
                "basis": (
                    "derived: zero-width at the end of gold-finalize"
                    if gates is not None and gold_end is not None
                    else NR
                ),
                "status": _at(record, f"{loop_path}.stages.gates.status"),
                "seconds": _at(record, f"{loop_path}.stages.gates.seconds"),
            },
            "investigators": investigators,
            "close": _period_close(record, loop_path, loop, t0, segments, investigators),
            "cards": _cards(record, base, cycle, loop, _jobs_by_type(cycle), segments),
        }
    )
    return out


def _run_end(record: Mapping[str, Any], t0: float) -> dict[str, Any]:
    windows = []
    for n, item in enumerate((record.get("io") or {}).get("intervals") or []):
        if not isinstance(item, Mapping):
            continue
        if item.get("stage") != "query" or item.get("label") != "benchmark":
            continue
        s, e = _offset(item.get("start"), t0), _offset(item.get("end"), t0)
        if s is not None and e is not None:
            windows.append(_span(s, e, f"io.intervals[{n}]", RECORDED))
    cleanup_job = None
    for j, job in enumerate(record.get("jobs") or []):
        if isinstance(job, Mapping) and job.get("job_type") == "loop-cleanup":
            cleanup_job = (j, job)
    if cleanup_job is None:
        cleanup = _span(None, None, "jobs[*]", RECORDED)
    else:
        start, end = _job_window(cleanup_job[1], t0)
        cleanup = _span(start, end, f"jobs[{cleanup_job[0]}]", _ELAPSED_BASIS)
    cleanup["seconds"] = _at(record, "loop.cleanup.seconds")
    cleanup["status"] = _at(record, "loop.cleanup.status")
    return {
        "benchmark": {"windows": windows},
        "cleanup": cleanup,
        "planted_scoring": {
            "timed": False,
            "path": "financial_scoring",
            "basis": "not timed: the record holds no window for the planted scoring",
        },
    }


def _loop_level(record: Mapping[str, Any]) -> dict[str, Any]:
    summary = (record.get("loop") or {}).get("summary")
    series: dict[str, Any] = {}
    if isinstance(summary, Mapping):
        for name, block in summary.items():
            if isinstance(block, Mapping):
                series[name] = {
                    "path": f"loop.summary.{name}",
                    "basis": RECORDED,
                    **{f: block.get(f) for f in _SUMMARY_FIELDS},
                }
    return {
        "status": _at(record, "loop.status"),
        "failed_iteration": _at(record, "loop.failed_iteration"),
        "summary": series,
    }


def build_loop_replay(record: Mapping[str, Any]) -> dict[str, Any] | None:
    """The replay data block for a loop run, or None when *record* is not one
    (another pipeline mode) or has no valid start and end time."""
    if (record.get("pipeline_benchmark") or {}).get("pipeline_mode") != "loop":
        return None
    t0, t1 = _epoch(record.get("start_time")), _epoch(record.get("end_time"))
    if t0 is None or t1 is None or t1 <= t0:
        return None
    cycles = record.get("cycles") or []
    pre_end = (
        _offset(cycles[0].get("datagen_start"), t0)
        if cycles and isinstance(cycles[0], Mapping)
        else None
    )
    return {
        "version": LOOP_REPLAY_VERSION,
        "kind": "loop",
        "mode": "loop",
        "run_id": record.get("run_id"),
        "duration": _cell(
            _round(t1 - t0),
            "start_time",
            "derived: end_time minus start_time",
            sources=["start_time", "end_time"],
        ),
        "pre_loop": _span(
            0.0 if pre_end is not None else None,
            pre_end,
            "cycles[0].datagen_start",
            "derived: start_time to the first datagen start",
            sources=["start_time", "cycles[0].datagen_start"],
        ),
        "iterations": [
            _iteration(record, i, cycle, t0)
            for i, cycle in enumerate(cycles)
            if isinstance(cycle, Mapping)
        ],
        "run_end": _run_end(record, t0),
        "loop": _loop_level(record),
        "not_shown": [
            {
                "lane": "storage rate",
                "reason": "the record sums write bytes across iterations onto the last window",
            }
        ],
    }


# -- the page -----------------------------------------------------------------

_FAIL_COLOR = "#d9534f"
_MEASURE_COLORS = {"gates": "#475569", "investigators": "#a8b5ac", "close": "#c4cfc6"}

#: The ten cards of an iteration in execution order: key, phase caption, title,
#: implementation line, and whether the card is a measurement (drawn muted).
_CARDS = (
    ("datagen", "Generate", "Datagen", "Datagen → S3", False),
    ("bronze-verify", "Ingest", "Bronze", "Spark · verify", False),
    ("silver-build", "Prepare", "Silver", "Spark · build", False),
    ("ml-detect", "Detect", "ML detect", "Spark · ML detect", False),
    ("gold-finalize", "Assemble", "Gold", "Spark · finalize", False),
    ("gates", "Check", "Gates", "Measurement", True),
    ("tag", "Tag", "Tag", "Spark · tag", False),
    ("train", "Train", "Train", "Spark · train", False),
    ("investigators", "Investigate", "Investigators", "Measurement", True),
    ("close", "Close", "Period close", "Measurement · maintenance", True),
)

_CURVES = (
    ("business_seconds_per_mrow", "s per Mrow"),
    ("business_seconds", "business s"),
    ("investigator_p50_s", "investigator p50 s"),
    ("maintenance_s_per_gb", "maintenance s per GB"),
    ("metadata_bytes_per_gb", "metadata B per GB"),
)

_LOOP_CSS = """
#lb-replay.loop .strip{display:flex;gap:6px;overflow-x:auto;padding:10px 12px 12px;position:relative}
#lb-replay.loop .it{flex:0 0 78px;display:flex;flex-direction:column;gap:3px;padding:6px;text-align:left;color:#1c332c;background:#fbfcfa;border:1px solid #dce5de;border-radius:9px}
#lb-replay.loop .it.on{border:2px solid #6ba886;background:#fff;padding:5px}
#lb-replay.loop .it.fail{border-color:#d98a86}
#lb-replay.loop .it b{font-size:12px}
#lb-replay.loop .it span{font-size:11px;color:#778b7d;font-variant-numeric:tabular-nums;white-space:nowrap}
#lb-replay.loop .gantt{position:relative}
#lb-replay.loop .gantt svg{display:block;width:100%;height:34px;background:#f3f8f4;border-radius:4px}
#lb-replay.loop .gantt i{position:absolute;top:0;bottom:0;left:0;width:2px;background:#277353;display:none}
#lb-replay.loop .it.on .gantt i{display:block}
#lb-replay.loop .runsteps.ten{gap:7px}
#lb-replay.loop .ten .step{padding:10px}
#lb-replay.loop .ten .step h2{font-size:clamp(13px,1.3vw,18px);overflow-wrap:anywhere}
#lb-replay.loop .ten .step small{font-size:11px}
#lb-replay.loop .ten .step .value strong{font-size:clamp(14px,1.4vw,19px)}
#lb-replay.loop .ten .step.current .value strong{font-size:clamp(18px,2vw,26px)}
#lb-replay.loop .ten .step .value label{display:block;overflow-wrap:anywhere}
#lb-replay.loop .step.meas{background:#f6f8f6;border-style:dashed}
#lb-replay.loop .step.meas.current{border-style:dashed}
#lb-replay.loop .step.absent{opacity:.55}
#lb-replay.loop .step.bad{border-color:#d98a86;background:#fdf1f0}
#lb-replay.loop .step.bad .value strong{color:#a8463e}
#lb-replay.loop .layer-head span,#lb-replay.loop .layer-head small{min-width:0}
#lb-replay.loop .controls{height:auto;min-height:44px;flex-wrap:wrap}
#lb-replay.loop .seekwrap{position:relative;flex:1;min-width:140px}
#lb-replay.loop .seekwrap input{width:100%;display:block}
#lb-replay.loop .seekwrap i{position:absolute;bottom:0;width:2px;height:7px;background:#9ad2ae;pointer-events:none;left:calc(8px + (100% - 16px) * var(--f))}
#lb-replay.loop .execstrip{--xn:4}
"""


def _window_of(it: Mapping[str, Any]) -> tuple[float, float] | None:
    """The iteration's window on the run clock: its band, or when the band is
    not recorded the extent of whatever else the iteration has a window for."""
    band = it.get("band") or {}
    if band.get("start") is not None and band.get("end") is not None:
        return float(band["start"]), float(band["end"])
    spans = [it.get("datagen"), it.get("investigators"), it.get("close"), *it.get("stages", [])]
    starts = [s["start"] for s in spans if isinstance(s, Mapping) and s.get("start") is not None]
    ends = [s["end"] for s in spans if isinstance(s, Mapping) and s.get("end") is not None]
    if not starts or not ends:
        return None
    return float(min(starts)), float(max(ends))


def _stage_colors() -> dict[str, str]:
    from lakebench.reports.generator import ReportGenerator as G

    colors = {
        name: G._STAGE_COLORS.get(key, "#94a3b8") for name, key in G._LOOP_STAGE_COLORS.items()
    }
    colors["datagen"] = G._STAGE_COLORS["datagen"]
    colors.update(_MEASURE_COLORS)
    return colors


def _bar(
    x0: float,
    x1: float,
    y: int,
    h: int,
    fill: str,
    title: str,
    span: tuple[float, float],
) -> str:
    """One rect of a column's Gantt, placed by its share of the iteration window."""
    lo, hi = span
    width = max(hi - lo, 1e-9)
    a = min(max((x0 - lo) / width, 0.0), 1.0) * 100
    b = min(max((x1 - lo) / width, 0.0), 1.0) * 100
    return (
        f'<rect x="{a:.2f}" y="{y}" width="{max(b - a, 1.2):.2f}" height="{h}" fill="{fill}">'
        f"<title>{escape(title)}</title></rect>"
    )


def _column(i: int, it: Mapping[str, Any], colors: Mapping[str, str]) -> str:
    window = _window_of(it)
    k = (it.get("k") or {}).get("value")
    month = (it.get("newest_month") or {}).get("value")
    rows = (it.get("history_rows") or {}).get("value")
    status = (it.get("status") or {}).get("value")
    parts: list[str] = []
    if window is not None:
        d = it.get("datagen") or {}
        if d.get("start") is not None and d.get("end") is not None:
            parts.append(
                _bar(
                    d["start"],
                    d["end"],
                    2,
                    14,
                    colors["datagen"],
                    f"datagen {d['end'] - d['start']:.0f} s",
                    window,
                )
            )
        for seg in it.get("stages", []):
            if seg.get("start") is None or seg.get("end") is None:
                continue
            failed = (seg.get("status") or {}).get("value") == "fail"
            parts.append(
                _bar(
                    seg["start"],
                    seg["end"],
                    2,
                    14,
                    _FAIL_COLOR if failed else colors.get(seg["stage"], "#94a3b8"),
                    f"{seg['stage']}{' (failed)' if failed else ''} {seg['end'] - seg['start']:.0f} s",
                    window,
                )
            )
        gates_at = (it.get("gates") or {}).get("at")
        if gates_at is not None:
            parts.append(_bar(gates_at, gates_at, 0, 18, colors["gates"], "gates", window))
        for key, label in (("investigators", "investigators"), ("close", "period close")):
            block = it.get(key) or {}
            if block.get("start") is not None and block.get("end") is not None:
                parts.append(_bar(block["start"], block["end"], 19, 5, colors[key], label, window))
        skipped = [s["stage"] for s in it.get("skipped", [])]
        if skipped:
            parts.append(
                '<rect x="0" y="26" width="100" height="4" fill="url(#rp-hatch)">'
                f"<title>skipped: {escape(', '.join(skipped))}</title></rect>"
            )
    gantt = (
        '<div class="gantt"><svg viewBox="0 0 100 30" preserveAspectRatio="none" '
        f'aria-hidden="true">{"".join(parts)}</svg><i></i></div>'
    )
    cls = "it fail" if status not in (None, "pass") else "it"
    bs = "" if window is None else f"{window[0]:.2f}"
    be = "" if window is None else f"{window[1]:.2f}"
    label = f"#{k}" if k is not None else f"#{i + 1}"
    return (
        f'<button type="button" class="{cls}" data-it="{i}" data-bs="{bs}" data-be="{be}">'
        f"<b>{escape(str(label))}</b>{gantt}"
        f"<span>{escape(str(month) if month else 'NR')}</span>"
        f"<span>{'NR' if rows is None else f'{rows / 1e6:.1f}M'}</span></button>"
    )


def _art(color: str) -> str:
    return (
        '<svg viewBox="0 0 200 95" aria-hidden="true">'
        f'<rect x="20" y="38" width="160" height="20" rx="6" fill="{color}" opacity=".28"/>'
        f'<rect class="pf" x="20" y="38" width="0" height="20" rx="6" fill="{color}"/></svg>'
    )


def _clock(seconds: float) -> str:
    n = int(seconds)
    h, rest = divmod(n, 3600)
    return f"{h}:{rest // 60:02d}:{rest % 60:02d}" if h else f"{rest // 60}:{rest % 60:02d}"


_XBOXES = (
    ("Rows", "bronze-verify"),
    ("Alerts", "gold-finalize"),
    ("ML alerts", "ml-detect"),
    ("Escalations", "gold-finalize"),
    ("Pending", "gold-finalize"),
    ("ML-only escalations", "gold-finalize"),
    ("Model", "train"),
    ("Storage", ""),
)

_LOOP_JS = r"""
(function(){
var el=document.getElementById('lb-replay-data');if(!el)return;
var D=JSON.parse(el.textContent),root=document.getElementById('lb-replay'),CO=JSON.parse(root.dataset.colors);
var T=D.duration.value,IT=D.iterations,N=IT.length,t=0,playing=false,speed=1,last=0,sel=null,cur=-1,curve=0;
function $(s){return root.querySelector(s)}
function all(s){return [].slice.call(root.querySelectorAll(s))}
var COLS=all('.it'),CARDS=all('.step'),XB=all('.xbox'),NAV=all('[data-curve]');
if(!COLS.length)return;
var BS=COLS.map(function(c){return c.dataset.bs===''?null:+c.dataset.bs}),BE=COLS.map(function(c){return c.dataset.be===''?null:+c.dataset.be});
var KEYS=['datagen','bronze-verify','silver-build','ml-detect','gold-finalize','gates','tag','train','investigators','close'];
var LBL={datagen:'datagen seconds',gates:'gates',investigators:'sessions',close:'maintenance'};
function fmtT(x){x=Math.max(0,Math.round(x));var h=Math.floor(x/3600),m=Math.floor(x%3600/60),s=x%60,p=function(n){return (n<10?'0':'')+n};return h?h+':'+p(m)+':'+p(s):p(m)+':'+p(s)}
function num(n){return String(Math.round(n)).replace(/\B(?=(\d{3})+(?!\d))/g,',')}
function compact(n){n=Math.round(n);var u=[[1e9,'B'],[1e6,'M'],[1e3,'K']];
 for(var i=0;i<u.length;i++){if(n>=u[i][0]){var x=n/u[i][0];if(x.toFixed(1)==='1000.0'&&i>0)return '1.0'+u[i-1][1];return x.toFixed(1)+u[i][1]}}
 return String(n)}
function fmtS(x){return x<10?x.toFixed(1)+' s':Math.round(x)+' s'}
function fmtV(v){return v>=1000?compact(v):v.toFixed(2)}
function fmtB(b){return b>=1e9?(b/1e9).toFixed(1)+' GB':(b/1e6).toFixed(1)+' MB'}
function ref(c){return c&&c.path?c.path+' | '+c.basis:''}
function seg(it,k){for(var i=0;i<it.stages.length;i++)if(it.stages[i].stage===k)return it.stages[i];return null}
function skipText(it,k){var a=it.skipped||[];for(var i=0;i<a.length;i++)if(a[i].stage===k)return 'skipped: '+(a[i].reason.value==null?'NR':a[i].reason.value);return null}
function absentText(it,k){return it.has_record?(skipText(it,k)||'not run'):'no iteration record'}
function info(it,k){
 var o={s:null,e:null,absent:null,text:'NR',label:LBL[k]||'input rows',tip:'',bad:false,secs:null,sub:''},g;
 if(k==='datagen'){var d=it.datagen;o.s=d.start;o.e=d.end;
  if(d.start!=null){o.secs=d.end-d.start;o.text=fmtS(o.secs);o.tip=d.path+' | derived: end minus start of the recorded datagen window'}
  else{o.tip=d.path+' | '+d.basis;if(!it.has_record)o.absent='no iteration record'}return o}
 if(k==='gates'){if(!it.has_record){o.absent='no iteration record';return o}g=it.gates;
  if(g.at==null){o.absent='not run';return o}o.s=o.e=g.at;o.secs=g.seconds.value;
  o.text=g.status.value==null?'NR':String(g.status.value);o.bad=g.status.value==='fail';o.tip=ref(g.status)+' | window: '+g.basis;return o}
 if(k==='investigators'){if(!it.has_record){o.absent='no iteration record';return o}g=it.investigators;o.s=g.start;o.e=g.end;
  if(g.start==null&&g.reason&&g.reason.value!=null){o.absent='skipped: '+g.reason.value;return o}
  var run=g.sessions_run.value,req=g.sessions_requested.value;
  o.text=run==null?'NR':run+(req==null?'':' of '+req);o.sub=g.p50_s.value==null?'':' · p50 '+fmtS(g.p50_s.value);
  o.secs=g.start==null?null:g.end-g.start;o.tip=ref(g.sessions_run);return o}
 if(k==='close'){if(!it.has_record){o.absent='no iteration record';return o}g=it.close;
  if(g==null){o.absent='not run';return o}o.s=g.start;o.e=g.end;o.secs=g.end-g.start;
  var m=g.maintenance_s;o.text=m.value==null?'NR':fmtS(m.value);var r=g.reproduce,rt;
  rt=r.status==='ran'?'reproduce '+fmtS(r.seconds.value):r.status==='skipped'?'reproduce skipped: '+(r.reason.value==null?'NR':r.reason.value):'reproduce NR';
  o.sub=' · '+rt;o.tip=ref(m);return o}
 g=seg(it,k);if(!g){o.absent=absentText(it,k);return o}
 o.s=g.start;o.e=g.end;o.secs=g.seconds.value;
 if(g.status.value==='fail'){o.bad=true;o.text='failed';o.sub=g.reason&&g.reason.value?' · '+g.reason.value:'';o.tip=ref(g.status)+(g.reason?' | reason: '+ref(g.reason):'');return o}
 var ir=g.input_rows;o.text=ir.value==null?'NR':compact(ir.value);o.tip=ref(ir)+(ir.value==null?'':' | '+num(ir.value));return o}
function cstate(o,i){
 if(o.absent!=null)return 'absent';
 if(o.s==null||o.e==null)return BE[i]!=null&&t>=BE[i]?'done':'waiting';
 return t<o.s?'waiting':t>=o.e?'done':'running'}
function iterAt(){var c=0;for(var i=0;i<N;i++)if(BS[i]!=null&&BS[i]<=t)c=i;return c}
function stateText(ci){
 var f=null,l=null;for(var i=0;i<N;i++)if(BS[i]!=null){if(f===null)f=i;l=i}
 if(f===null)return '';
 if(t<BS[f])return 'before the loop';
 if(ci===l&&BE[l]!=null&&t>=BE[l]){var re=D.run_end,w=re.benchmark.windows;
  for(var j=0;j<w.length;j++)if(t>=w[j].start&&t<w[j].end)return 'run end: benchmark window';
  if(re.cleanup.start!=null&&t>=re.cleanup.start&&t<re.cleanup.end)return 'run end: cleanup';
  return 'after the last iteration'}
 return ''}
function xval(it,j){var c=it.cards,v;
 if(!c)return{text:'NR',tip:''};
 var cells=[c.rows,c.alerts_total,c.alerts_ml,c.escalations,c.pending,c.ml_only_escalations];
 if(j<6){v=cells[j];return{text:v.value==null?'NR':compact(v.value),tip:ref(v)+(v.value==null?'':' | '+num(v.value))}}
 if(j===6){var m=c.model,p=m.promoted;
  if(p.value==null)return{text:'NR',tip:ref(p)};
  var tx=p.value?'promoted '+(m.version_in_production.value==null?'':m.version_in_production.value):'not promoted';
  return{text:tx,tip:ref(p)+(m.reason.value?' | reason: '+m.reason.value:'')}}
 var s=c.storage;if(s.unknown!=null)return{text:'NR',tip:'storage unknown: '+s.unknown};
 var tot=0,ok=true;['bronze','silver','gold'].forEach(function(l){var b=s.layers[l].physical_bytes.value;if(b==null)ok=false;else tot+=b});
 return{text:ok?fmtB(tot):'NR',tip:'sum of the physical bytes of bronze, silver and gold | '+ref(s.layers.bronze.physical_bytes)}}
function curvePts(name){var out=[];for(var i=0;i<N;i++){var c=IT[i].cards;if(!c||BE[i]==null)continue;var h=c.headline[name];if(h&&h.value!=null)out.push({x:BE[i],v:h.value,c:h})}return out}
var CV=D.curve_names.map(curvePts);
var STO=[];for(var i=0;i<N;i++){var c=IT[i].cards;if(!c||BE[i]==null||c.storage.unknown!=null)continue;
 var L=c.storage.layers;if(L.bronze.physical_bytes.value==null||L.silver.physical_bytes.value==null||L.gold.physical_bytes.value==null)continue;
 STO.push({x:BE[i],b:L.bronze.physical_bytes.value,s:L.silver.physical_bytes.value,g:L.gold.physical_bytes.value,c:L.gold.physical_bytes})}
var SMAX=1;STO.forEach(function(p){SMAX=Math.max(SMAX,p.b,p.s,p.g)});
function X(x){return 5+590*x/T}
function frame(o){var cx=X(t);return '<rect width="600" height="80" fill="#f4f8f4"/>'+o+'<line x1="'+cx+'" x2="'+cx+'" y1="2" y2="78" stroke="#277353" stroke-width="2" stroke-dasharray="3 3"/>'}
function drawCurve(){
 var pts=CV[curve],mx=1,d='',dots='',lastp=null;pts.forEach(function(p){mx=Math.max(mx,p.v)});
 pts.forEach(function(p){if(p.x>t)return;var x=X(p.x),y=73-p.v/mx*61;d+=(d?'L':'M')+x.toFixed(1)+','+y.toFixed(1);dots+='<circle cx="'+x.toFixed(1)+'" cy="'+y.toFixed(1)+'" r="2.4" fill="#37876d"/>';lastp=p});
 $('#rp-cplot').innerHTML=frame((d?'<path d="'+d+'" fill="none" stroke="#37876d" stroke-width="2.5" stroke-linejoin="round"/>':'')+dots);
 var v=$('#rp-cval');v.textContent=lastp?fmtV(lastp.v):'-';v.title=lastp?ref(lastp.c):''}
function stepPath(key,col){
 var d='',prev=null;for(var i=0;i<STO.length;i++){var p=STO[i];if(p.x>t)break;var x=X(p.x),y=73-p[key]/SMAX*61;
  d+=prev===null?'M'+x.toFixed(1)+','+y.toFixed(1):'L'+x.toFixed(1)+','+prev.toFixed(1)+'L'+x.toFixed(1)+','+y.toFixed(1);prev=y}
 if(prev!==null)d+='L'+X(t).toFixed(1)+','+prev.toFixed(1);
 return d?'<path d="'+d+'" fill="none" stroke="'+col+'" stroke-width="2.5" stroke-linejoin="round"/>':''}
function drawStorage(){
 $('#rp-splot').innerHTML=frame(stepPath('b',CO.bronze)+stepPath('s',CO.silver)+stepPath('g',CO.gold));
 var lastp=null;STO.forEach(function(p){if(p.x<=t)lastp=p});
 var v=$('#rp-sval');v.textContent=lastp?fmtB(lastp.b+lastp.s+lastp.g)+' physical':'-';v.title=lastp?'sum of the physical bytes of bronze, silver and gold | '+ref(lastp.c):''}
function draw(){
 var ci=iterAt(),it=IT[ci];
 if(ci!==cur){cur=ci;sel=null;COLS.forEach(function(c,i){c.classList.toggle('on',i===ci)});
  var sc=COLS[ci],st=$('.strip');if(sc)st.scrollLeft=sc.offsetLeft-st.clientWidth/2+sc.offsetWidth/2}
 var w=BS[ci]!=null&&BE[ci]!=null&&BE[ci]>BS[ci]?Math.min(1,Math.max(0,(t-BS[ci])/(BE[ci]-BS[ci]))):0;
 COLS[ci].querySelector('i').style.left=(w*100)+'%';
 var runIx=-1,doneIx=-1;
 var infos=KEYS.map(function(k,j){var o=info(it,k);o.st=cstate(o,ci);if(o.st==='running')runIx=j;if(o.st==='done')doneIx=j;return o});
 var focus=sel!==null?sel:runIx>=0?runIx:doneIx>=0?doneIx:0;
 infos.forEach(function(o,j){
  var c=CARDS[j],big=c.querySelector('.value strong'),lab=c.querySelector('.value label'),pf=c.querySelector('.pf');
  c.classList.toggle('current',j===focus);c.classList.toggle('done',o.st==='done');c.classList.toggle('absent',o.st==='absent');c.classList.toggle('bad',o.bad&&o.st==='done');
  var lbl=LBL[KEYS[j]]||'input rows';
  if(o.st==='absent'){big.textContent=o.absent.indexOf('skipped')===0?'skipped':o.absent;lab.textContent=o.absent.indexOf('skipped')===0?o.absent:'';big.title=''}
  else if(o.st==='done'){big.textContent=o.text;lab.textContent=(o.bad?o.sub.slice(3):lbl+o.sub);big.title=o.tip}
  else if(o.st==='running'){var y=o.secs==null?o.e-o.s:o.secs;big.textContent='-';big.title='';
   lab.textContent='running, '+Math.round(Math.min(t-o.s,y))+' s of '+Math.round(y)+' s (recorded elapsed)'}
  else{big.textContent='-';big.title='';lab.textContent=lbl}
  var f=o.st==='done'?1:o.st==='running'?(t-o.s)/Math.max(1e-9,o.e-o.s):0;
  if(pf)pf.setAttribute('width',(160*f).toFixed(1))});
 XB.forEach(function(b,j){var x=xval(it,j),stg=b.dataset.stage,at=null,s0=null;
  if(stg){var g=seg(it,stg);if(g&&g.end!=null){at=g.end;s0=g.start}}
  if(at==null){at=BE[ci];s0=BS[ci]}
  var done=at!=null&&t>=at,fr=at==null?0:done?1:(s0==null||t<=s0)?0:(t-s0)/Math.max(1e-9,at-s0);
  var sv=b.querySelector('strong');sv.textContent=done?x.text:'-';sv.title=done?x.tip:'';
  b.querySelector('.fill').style.width=(fr*100)+'%';
  b.querySelector('span').textContent=done?(stg?'recorded at the end of '+stg:'recorded at the iteration end'):(stg?'after '+stg:'at the iteration end')});
 var k=it.k&&it.k.value!=null?it.k.value:ci+1,m=it.newest_month&&it.newest_month.value,hr=it.history_rows&&it.history_rows.value;
 var hd=$('#rp-ithead');hd.textContent='Iteration '+(ci+1)+' of '+N+' · k '+k+' · newest month '+(m||'NR')+' · history '+(hr==null?'NR':(hr/1e6).toFixed(1)+'M rows');
 hd.title=(it.k?ref(it.k):'')+' | '+(it.newest_month?ref(it.newest_month):'')+' | '+(it.history_rows?ref(it.history_rows):'');
 var stx=stateText(ci);
 if(!stx){stx=runIx>=0?'running: '+KEYS[runIx]:'between stages'}
 if(it.has_record&&it.status.value!=null&&it.status.value!=='pass')stx+=' · iteration '+it.status.value+(it.reason&&it.reason.value?': '+it.reason.value:'');
 $('#rp-state').textContent=stx;
 drawCurve();drawStorage();
 $('[data-act=clock]').textContent=fmtT(t)+' / '+fmtT(T);
 $('[data-act=seek]').value=t}
function tick(now){if(playing){t=Math.max(0,Math.min(T,t+Math.max(0,now-last)/1000*speed));if(t>=T){playing=false;$('[data-act=play]').textContent='Play'}draw()}last=now;requestAnimationFrame(tick)}
function jump(i){if(i<0||i>=N||BS[i]==null)return;t=BS[i];draw()}
COLS.forEach(function(c,i){c.onclick=function(){jump(i)}});
CARDS.forEach(function(c,i){var pick=function(){sel=i;draw()};c.onclick=pick;c.onkeydown=function(e){if(e.key==='Enter'||e.key===' '){e.preventDefault();pick()}}});
NAV.forEach(function(b){b.onclick=function(){curve=+b.dataset.curve;NAV.forEach(function(x){x.classList.toggle('on',x===b)});draw()}});
$('[data-act=play]').onclick=function(e){if(t>=T)t=0;playing=!playing;last=performance.now();e.currentTarget.textContent=playing?'Pause':'Play'};
$('[data-act=prev]').onclick=function(){var c=iterAt(),i=c-1;while(i>=0&&BS[i]==null)i--;jump(i)};
$('[data-act=next]').onclick=function(){var i=iterAt()+1;while(i<N&&BS[i]==null)i++;jump(i)};
var STEPS=[60,300,900,1800,3600],si=0,want=Math.max(1,T/120);
STEPS.forEach(function(v,i){if(Math.abs(Math.log(v/want))<Math.abs(Math.log(STEPS[si]/want)))si=i});
function setSpeed(){speed=STEPS[si];$('[data-act=speed]').textContent=speed+'x real time'}
setSpeed();
$('[data-act=speed]').onclick=function(){si=(si+1)%STEPS.length;setSpeed()};
$('[data-act=restart]').onclick=function(){t=0;sel=null;playing=false;$('[data-act=play]').textContent='Play';draw()};
var sk=$('[data-act=seek]');sk.max=T;sk.oninput=function(e){t=+e.target.value;draw()};
draw();requestAnimationFrame(tick);
})();
"""


def render_loop_replay(data: Mapping[str, Any]) -> str:
    """The replay tab's panel for a loop run: the batch replay's markup and
    styles, an iteration strip, the ten cards of the current iteration and the
    curves over iterations. The same data gives the same bytes."""
    e = escape
    colors = _stage_colors()
    iterations = list(data["iterations"])
    duration = float(data["duration"]["value"] or 0.0)
    strip = "".join(_column(i, it, colors) for i, it in enumerate(iterations))
    ticks = "".join(
        f'<i style="--f:{w[0] / duration:.5f}"></i>'
        for w in (_window_of(it) for it in iterations)
        if w is not None and duration > 0
    )
    steps = "".join(
        f'<article class="step{" meas" if meas else ""}" data-step="{i}" tabindex="0" role="button">'
        f"<small>{e(phase)}</small><h2>{e(title)}</h2>"
        f'<div class="implementation">{e(impl)}</div>'
        f'<div class="art">{_art(colors[key])}</div>'
        '<div class="value"><strong>-</strong><label></label></div></article>'
        for i, (key, phase, title, impl, meas) in enumerate(_CARDS)
    )
    xboxes = "".join(
        f'<div class="xbox" data-x="{i}" data-stage="{e(stage)}"><b>{e(label)}</b>'
        '<div class="track"><div class="fill"></div></div><strong>-</strong><span></span></div>'
        for i, (label, stage) in enumerate(_XBOXES)
    )
    nav = "".join(
        f'<button type="button" data-curve="{i}"{" class=on" if i == 0 else ""}>{e(label)}</button>'
        for i, (_, label) in enumerate(_CURVES)
    )
    legend = "".join(
        f'<span><i style="background:{colors[k]}"></i>{k}</span>'
        for k in ("bronze-verify", "silver-build", "gold-finalize")
    )
    not_shown = " ".join(f"{n['lane']}: {n['reason']}." for n in data.get("not_shown") or [])
    run_id = data.get("run_id")
    minutes = _clock(duration)
    page_data = {**data, "curve_names": [name for name, _ in _CURVES]}
    palette = {
        "bronze": colors["bronze-verify"],
        "silver": colors["silver-build"],
        "gold": colors["gold-finalize"],
    }
    return (
        f"<style>{_CSS}{_LOOP_CSS}</style>"
        '<svg width="0" height="0" style="position:absolute" aria-hidden="true"><defs>'
        '<pattern id="rp-hatch" width="4" height="4" patternUnits="userSpaceOnUse" '
        'patternTransform="rotate(45)"><rect width="4" height="4" fill="#fff"/>'
        '<line x1="0" y1="0" x2="0" y2="4" stroke="#94a3b8" stroke-width="2"/></pattern>'
        "</defs></svg>"
        f'<div id="lb-replay" class="loop" data-colors="{e(json.dumps(palette))}">'
        '<div class="headline"><div>'
        f'<div class="eyebrow">Run {e(str(run_id)) if run_id else "NR"}</div><h1>AML / Loop</h1></div>'
        '<div class="headline-right">'
        f'<div class="mini"><strong>{len(iterations)}</strong><span>iterations</span></div>'
        f'<div class="mini"><strong>{minutes}</strong><span>run length</span></div></div></div>'
        '<div class="canvas"><div class="layer-head">Iterations'
        "<small>click an iteration to jump to it</small></div>"
        f'<div class="strip">{strip}</div></div>'
        '<div class="canvas"><div class="layer-head"><span id="rp-ithead"></span>'
        '<small id="rp-state"></small></div>'
        f'<div class="runsteps ten">{steps}</div></div>'
        '<div class="canvas"><div class="layer-head">Results</div>'
        f'<div class="execstrip">{xboxes}</div></div>'
        '<div class="platform-head">Over the run</div>'
        f'<div class="platform"><div class="platformnav">{nav}</div>'
        '<div class="traces"><div class="graph"><div class="charttitle">'
        '<b>Headline curve, one point per iteration</b><strong id="rp-cval">-</strong></div>'
        '<svg id="rp-cplot" viewBox="0 0 600 80" preserveAspectRatio="none"></svg></div>'
        '<div class="graph"><div class="charttitle"><b>Storage size</b>'
        '<strong id="rp-sval">-</strong></div>'
        '<svg id="rp-splot" viewBox="0 0 600 80" preserveAspectRatio="none"></svg>'
        f'<div class="legend">{legend}</div></div></div></div>'
        f'<div class="note">Not shown: {e(not_shown)}</div>'
        '<div class="controls"><button type="button" data-act="play">Play</button>'
        '<button type="button" data-act="prev">Prev</button>'
        '<button type="button" data-act="next">Next</button>'
        '<button type="button" data-act="speed">60x real time</button>'
        '<button type="button" data-act="restart">Restart</button>'
        f'<div class="seekwrap"><input type="range" min="0" max="0" value="0" step="1" '
        f'data-act="seek" aria-label="Run timeline">{ticks}</div>'
        '<span class="time" data-act="clock"></span></div></div>'
        f'<script type="application/json" id="lb-replay-data">{_json_for_script(page_data)}</script>'
        f"<script>{_LOOP_JS}</script>"
    )
