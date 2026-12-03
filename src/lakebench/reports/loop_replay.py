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

import re
from collections.abc import Mapping
from typing import Any

from lakebench.metrics.loop_record import (
    HEADLINE_PATHS,
    JOB_STAGES,
    ML_RULE,
    month_label,
    month_number,
)
from lakebench.reports.replay import _epoch, _offset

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
