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
from html import escape
from typing import Any

from lakebench.metrics.loop_record import (
    HEADLINE_PATHS,
    JOB_STAGES,
    ML_RULE,
    month_label,
    month_number,
)
from lakebench.reports.replay import _epoch, _json_for_script, _offset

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
    "trained",
    "promoted",
    "version_in_production",
    "ap_challenger",
    "ap_production",
    "train_rows",
    "train_months",
    "evaluate_month",
    "reason",
    "positives",
    "units",
)
_FUNNEL_FIELDS = ("alerts", "cases", "sars")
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
    maintenance = _mapping(system.get("maintenance"))
    operations = [
        op
        for outcome in maintenance.get("outcomes") or []
        if isinstance(outcome, Mapping)
        for op in outcome.get("operations") or []
        if isinstance(op, Mapping)
    ]
    ops_path = f"{loop_path}.system.maintenance.outcomes[*].operations[*]"
    ops_basis = "derived: summed over every operation of every outcome"

    def _ops(field: str) -> dict[str, Any]:
        values = [_num(op.get(field)) for op in operations]
        known = bool(values) and all(v is not None for v in values)
        return _cell(
            int(sum(v for v in values if v is not None)) if known else None,
            f"{ops_path}.{field}",
            ops_basis,
        )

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
        "maintenance_ops": {"succeeded": _ops("succeeded"), "total": _ops("total")},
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
    storage = _mapping(storage)
    buckets = [b for b in storage.get("buckets") or [] if isinstance(b, Mapping)]
    tables = [t for t in storage.get("tables") or [] if isinstance(t, Mapping)]
    layers: dict[str, Any] = {}
    for layer in _LAYERS:
        held = [b for b in buckets if layer in (b.get("layers") or [])]
        bucket_bytes = None
        if held and all(
            list(b.get("layers") or []) == [layer]
            and not b.get("listing_error")
            and _num(b.get("physical_bytes")) is not None
            for b in held
        ):
            bucket_bytes = sum(float(b["physical_bytes"]) for b in held)
        live = [_num(t.get("current_bytes")) for t in tables if t.get("layer") == layer]
        live_bytes = sum(v for v in live if v is not None) if live and None not in live else None
        layers[layer] = {
            "physical_bytes": _at(record, f"{base}.layers.{layer}.physical_bytes"),
            "current_bytes": _at(record, f"{base}.layers.{layer}.current_bytes"),
            "bucket_bytes": _cell(
                bucket_bytes,
                f"{base}.buckets[*].physical_bytes",
                "derived: sum over the buckets that hold this layer and no other",
            ),
            "live_bytes": _cell(
                live_bytes,
                f"{base}.tables[*].current_bytes",
                "derived: sum of the current bytes of the layer's tables",
            ),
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
        "funnel": {
            name: (
                _at(record, f"{gold_path}.tm_ops.funnel.{name}")
                if gold_path
                else _cell(None, f"{base}.jobs[*].tm_ops.funnel.{name}")
            )
            for name in _FUNNEL_FIELDS
        },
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

#: The counters under the diagram: key, label.
_COUNTERS = (
    ("hist", "History rows"),
    ("alerts", "Alerts"),
    ("ml", "ML alerts"),
    ("sar", "SARs filed"),
    ("mlonly", "ML-only escalations"),
    ("model", "Model in production"),
)
#: Investigator figures drawn at most; more sessions light them in proportion.
_MAX_FIGURES = 8


def _value(cell: Any) -> Any:
    return cell.get("value") if isinstance(cell, Mapping) else None


def _parent(cell: Mapping[str, Any]) -> str:
    return str(cell["path"]).rsplit(".", 1)[0]


def _view_iteration(it: Mapping[str, Any]) -> dict[str, Any] | None:
    """One iteration as the diagram reads it: windows, values and the record
    path of each figure it shows. None for an iteration with no record or no
    window: the diagram has nothing to place."""
    band = it.get("band") or {}
    if not it.get("has_record") or band.get("start") is None or band.get("end") is None:
        return None
    cards = it["cards"]
    close = it.get("close")
    inv = it["investigators"]
    storage = cards["storage"]
    layers = storage["layers"]
    store = None
    if storage["unknown"] is None and all(
        _value(layers[layer]["bucket_bytes"]) is not None for layer in _LAYERS
    ):
        store = {
            "disk": {layer: _value(layers[layer]["bucket_bytes"]) for layer in _LAYERS},
            "cur": {layer: _value(layers[layer]["live_bytes"]) for layer in _LAYERS},
            "disk_path": layers["gold"]["bucket_bytes"]["path"],
            "cur_path": layers["gold"]["live_bytes"]["path"],
        }
    maint = repro = None
    if close is not None:
        ops = close["maintenance_ops"]
        maint = {
            "s": _value(close["maintenance_s"]),
            "ok": _value(ops["succeeded"]),
            "ops": _value(ops["total"]),
            "path": close["maintenance_s"]["path"],
        }
        reproduce = close["reproduce"]
        repro = {"s": _value(reproduce["seconds"]) if reproduce["status"] == "ran" else None}
    funnel_cells = cards["funnel"]
    funnel = None
    if all(_value(funnel_cells[name]) is not None for name in _FUNNEL_FIELDS):
        funnel = {name: _value(funnel_cells[name]) for name in _FUNNEL_FIELDS}
        funnel["path"] = _parent(funnel_cells["alerts"])
    model = cards["model"]
    train = None
    if _value(model["trained"]) is not None or _value(model["promoted"]) is not None:
        train = {
            "trained": _value(model["trained"]),
            "promoted": _value(model["promoted"]),
            "reason": _value(model["reason"]),
            "ap_c": _value(model["ap_challenger"]),
            "ap_p": _value(model["ap_production"]),
            "ver": _value(model["version_in_production"]),
            "pos": _value(model["positives"]),
            "units": _value(model["units"]),
            "path": _parent(model["promoted"]),
        }
    gates = it["gates"]
    return {
        "k": _value(it["k"]),
        "month": _value(it["newest_month"]),
        "hist": _value(it["history_rows"]),
        "hist_path": it["history_rows"]["path"],
        "band": [band["start"], band["end"]],
        "datagen": [it["datagen"]["start"], it["datagen"]["end"]],
        "stages": {
            seg["stage"]: {
                "s": seg["start"],
                "e": seg["end"],
                "secs": _value(seg["seconds"]),
                "rows": _value(seg["input_rows"]),
                "status": _value(seg["status"]),
            }
            for seg in it["stages"]
            if seg["start"] is not None
        },
        "gates": {"at": gates["at"], "status": _value(gates["status"])},
        "inv": {
            "s": inv["start"],
            "e": inv["end"],
            "run": _value(inv["sessions_run"]),
            "req": _value(inv["sessions_requested"]),
        },
        "close": None if close is None else {"s": close["start"], "e": close["end"]},
        "maint": maint,
        "repro": repro,
        "store": store,
        "funnel": funnel,
        "train": train,
        "ml": {"v": _value(cards["alerts_ml"]), "path": cards["alerts_ml"]["path"]},
        "mlonly": {
            "v": _value(cards["ml_only_escalations"]),
            "path": cards["ml_only_escalations"]["path"],
        },
    }


def _view(data: Mapping[str, Any]) -> dict[str, Any]:
    """The compact form of the data block the page script draws."""
    iterations = [v for v in (_view_iteration(it) for it in data["iterations"]) if v is not None]
    failed = _value(data["loop"]["failed_iteration"])
    if failed is not None and not isinstance(failed, Mapping):
        failed = {"iteration": failed, "reason": None}
    return {
        "run_id": data.get("run_id"),
        "duration": _value(data["duration"]) or 0.0,
        "status": _value(data["loop"]["status"]),
        "failed": failed,
        "iterations": iterations,
        "bench": [[w["start"], w["end"]] for w in data["run_end"]["benchmark"]["windows"]],
        "figures": max(
            1,
            min(_MAX_FIGURES, max((it["inv"]["req"] or 0 for it in iterations), default=0))
            or _MAX_FIGURES,
        ),
    }


def _clock(seconds: float) -> str:
    n = int(seconds)
    h, rest = divmod(n, 3600)
    return f"{h}:{rest // 60:02d}:{rest % 60:02d}" if h else f"{rest // 60}:{rest % 60:02d}"


def _rows(n: Any) -> str:
    if not isinstance(n, (int, float)):
        return "NR"
    return f"{n / 1e6:.2f}M" if n >= 1e6 else f"{n / 1e3:.1f}K" if n >= 1e3 else str(int(n))


def _chip(i: int, it: Mapping[str, Any]) -> str:
    maint = it.get("maint") or {}
    short = maint.get("ops") is not None and (maint.get("ok") or 0) < maint["ops"]
    notes = []
    if short:
        notes.append(f"maintenance {maint.get('ok')} of {maint['ops']} operations")
    if it.get("store") is None:
        notes.append("storage not measured")
    cls = "chip warn" if notes else "chip"
    title = f' title="{escape("; ".join(notes))}"' if notes else ""
    return (
        f'<button type="button" class="{cls}" data-i="{i}"{title}>'
        f"<b>k{escape(str(it.get('k')))}</b><span>{escape(str(it.get('month') or 'NR'))}</span>"
        f"<span>{_rows(it.get('hist'))} rows</span><i></i></button>"
    )


#: Styles the Training tab (reports/loop_training.py) builds on.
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

_DIAGRAM_CSS = """
#lb-replay.loop {--bg:#0d1614;--panel:#14211e;--line:#2a3b36;--ink:#e6eee9;--mut:#8da199;--flow:#5fd39a;--spark:#f08a4b;--bad:#ff6b5e;background:var(--bg);color:var(--ink);border-radius:16px;padding:16px 18px 18px;font:15px/1.45 "Inter",system-ui,-apple-system,"Segoe UI",Arial,sans-serif}
#lb-replay.loop * {box-sizing:border-box;min-width:0}
#lb-replay.loop .hd {display:flex;flex-wrap:wrap;align-items:end;justify-content:space-between;gap:12px;margin-bottom:12px}
#lb-replay.loop h1 {font-size:clamp(22px,2.6vw,32px);line-height:1.05;margin:0;color:var(--ink)}
#lb-replay.loop h1 small {display:block;font-size:13px;font-weight:500;color:var(--mut);margin-top:6px}
#lb-replay.loop button {font:inherit;color:var(--ink);background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:8px 14px;min-height:40px;cursor:pointer}
#lb-replay.loop button:hover {border-color:#3f5a52}
#lb-replay.loop button:focus-visible {outline:2px solid var(--flow);outline-offset:2px}
#lb-replay.loop .rail {display:flex;gap:6px;overflow-x:auto;padding:4px 0 10px}
#lb-replay.loop .chip {flex:1 0 74px;border-radius:10px;padding:7px 9px 8px;position:relative;text-align:left;min-height:0}
#lb-replay.loop .chip b {font-size:15px}
#lb-replay.loop .chip span {display:block;font-size:12px;color:var(--mut);font-variant-numeric:tabular-nums;white-space:nowrap}
#lb-replay.loop .chip i {position:absolute;left:0;bottom:0;height:3px;background:var(--flow);border-radius:0 0 0 10px;width:0}
#lb-replay.loop .chip.done i {width:100%;background:#3a7f60;border-radius:0 0 10px 10px}
#lb-replay.loop .chip.cur {border-color:var(--flow);background:#173027}
#lb-replay.loop .chip.fail {border-color:var(--bad);background:#2a1514}
#lb-replay.loop .chip.fail b {color:var(--bad)}
#lb-replay.loop .chip.warn::after {content:"";position:absolute;top:8px;right:9px;width:7px;height:7px;border-radius:50%;background:#f2c14e}
#lb-replay.loop .stage {background:radial-gradient(ellipse at 50% 30%,#172a25 0%,var(--bg) 75%);border:1px solid var(--line);border-radius:14px}
#lb-replay.loop svg.dia {display:block;width:100%;height:auto}
#lb-replay.loop .now {display:flex;flex-wrap:wrap;justify-content:space-between;gap:8px;padding:10px 16px;border-top:1px solid var(--line);font-size:15px}
#lb-replay.loop .now b {color:var(--flow);font-weight:600}
#lb-replay.loop .clk {color:var(--mut);font-variant-numeric:tabular-nums}
#lb-replay.loop .banner {display:none;margin:10px 16px 14px;padding:10px 14px;border:1px solid var(--bad);background:#2a1514;border-radius:10px;color:#ffd6d1;font-size:14px}
#lb-replay.loop .banner.show {display:block}
#lb-replay.loop .banner b {color:var(--bad)}
#lb-replay.loop .banner summary {cursor:pointer;color:var(--mut);margin-top:4px}
#lb-replay.loop .banner code {font-size:12px;white-space:pre-wrap;word-break:break-word}
#lb-replay.loop .counters {display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:8px;margin-top:10px}
#lb-replay.loop .ct {background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:10px 12px}
#lb-replay.loop .ct label {display:block;font-size:12px;color:var(--mut)}
#lb-replay.loop .ct strong {display:block;font-size:clamp(18px,2vw,28px);font-variant-numeric:tabular-nums;line-height:1.15;white-space:nowrap}
#lb-replay.loop .ct span {font-size:12px;color:var(--mut)}
#lb-replay.loop .ct.flash strong {color:var(--flow)}
#lb-replay.loop .ctrl {display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-top:12px}
#lb-replay.loop .ctrl input {flex:1;min-width:160px;accent-color:var(--flow)}
#lb-replay.loop .node rect {fill:#15241f;stroke:#35514a;stroke-width:1.5}
#lb-replay.loop .node text {fill:var(--ink);font-size:14px;font-weight:600;text-anchor:middle}
#lb-replay.loop .node text.sub {fill:var(--mut);font-size:11.5px;font-weight:500}
#lb-replay.loop .node.spark rect {stroke:#8a5a3c}
#lb-replay.loop .node.on rect {stroke:var(--flow);stroke-width:2.5;filter:url(#rp-glow)}
#lb-replay.loop .node.spark.on rect {stroke:var(--spark)}
#lb-replay.loop .node.bad rect {stroke:var(--bad);stroke-width:2.5}
#lb-replay.loop .node.case rect {stroke:#6b5a2c}
#lb-replay.loop .node.case.on rect {stroke:#f2c14e;stroke-width:2.5;filter:url(#rp-glow)}
#lb-replay.loop .node.case text.sub {fill:#f2c14e;font-size:13px;font-weight:600}
#lb-replay.loop .node.sar rect {fill:#241a10}
#lb-replay.loop .edge {fill:none;stroke:#2d433c;stroke-width:3;stroke-linecap:round}
#lb-replay.loop .edge.on {stroke:#3b6b58}
#lb-replay.loop .edge.fb {stroke-dasharray:5 6}
#lb-replay.loop .edge.hid {opacity:0;transition:opacity .3s}
#lb-replay.loop .edge.hid.on {opacity:1}
#lb-replay.loop .pill rect {fill:#24170f;stroke:#8a5a3c;stroke-width:1.2}
#lb-replay.loop .pill text {fill:#f6c6a8;font-size:12px;font-weight:600;text-anchor:middle}
#lb-replay.loop .pill text.s {fill:var(--mut);font-weight:500;font-size:11px}
#lb-replay.loop .pill.on rect {fill:#3a2414;stroke:var(--spark);filter:url(#rp-glow)}
#lb-replay.loop .pill.on text {fill:#fff}
#lb-replay.loop .pill.bad rect {stroke:var(--bad)}
#lb-replay.loop .pill.bad text.s {fill:var(--bad)}
#lb-replay.loop .pill.trino rect {fill:#13261e;stroke:#3d6b58}
#lb-replay.loop .pill.trino text {fill:#bfe9d2}
#lb-replay.loop .pill.trino.on rect {fill:#173a2b;stroke:var(--flow)}
#lb-replay.loop .tank .body, #lb-replay.loop .tank .lid {stroke:#3d5650;stroke-width:1.5}
#lb-replay.loop .tank.on .lid {stroke:var(--flow)}
#lb-replay.loop .tank.on .body {stroke:var(--flow);stroke-width:2.5;filter:url(#rp-glow)}
#lb-replay.loop .tank text {fill:var(--ink);font-size:15px;font-weight:700;text-anchor:middle}
#lb-replay.loop .tank text.sub {fill:var(--mut);font-size:12px;font-weight:500}
#lb-replay.loop .who circle {fill:#22332e;stroke:#3d5650}
#lb-replay.loop .who.on circle {fill:var(--flow);stroke:var(--flow)}
#lb-replay.loop .gate circle {fill:#15241f;stroke:#3d5650;stroke-width:1.5}
#lb-replay.loop .gate text {font-size:13px;text-anchor:middle;fill:var(--mut);font-weight:700}
#lb-replay.loop .gate path {fill:none;stroke-width:2.2;stroke-linecap:round;stroke-linejoin:round}
#lb-replay.loop .gate.pass circle {stroke:var(--flow);fill:#173a2b}
#lb-replay.loop .gate.pass path {stroke:var(--flow)}
#lb-replay.loop .gate.fail circle {stroke:var(--bad)}
#lb-replay.loop .gate.fail path {stroke:var(--bad)}
#lb-replay.loop .lbl {fill:var(--mut);font-size:11px;text-anchor:middle}
#lb-replay.loop .flag line {stroke:#b9a7ff;stroke-width:1.6}
#lb-replay.loop .flag path {fill:#b9a7ff}
#lb-replay.loop .flag {transform-box:fill-box;transform-origin:0 100%}
#lb-replay.loop .flag.pop {animation:lb-loop-pop .6s ease-out}
#lb-replay.loop .flag.on path {filter:url(#rp-glow)}
#lb-replay.loop .flag.on line {stroke:#e3dcff}
#lb-replay.loop .score text {font-size:11px;fill:var(--mut)}
#lb-replay.loop .score .lb {text-anchor:end}
#lb-replay.loop .score .track {fill:#1b2b26}
#lb-replay.loop .score .v {fill:var(--ink);font-variant-numeric:tabular-nums}
#lb-replay.loop .score .verdict {font-size:12px;font-weight:700;fill:#8da199}
#lb-replay.loop .score .verdict.win {fill:var(--flow)}
#lb-replay.loop .tok rect {fill:#173a2b;stroke:var(--flow);stroke-width:1.5;filter:url(#rp-glow)}
#lb-replay.loop .tok text {fill:#fff;font-size:11px;font-weight:700;text-anchor:middle}
@keyframes lb-loop-pop {0%{transform:scale(0)}70%{transform:scale(1.4)}100%{transform:scale(1)}}
@media (max-width:900px) {#lb-replay.loop .counters {grid-template-columns:repeat(3,minmax(0,1fr))}}
@media (prefers-reduced-motion:reduce) {#lb-replay.loop .dots {display:none}}
"""

_SVG_DEFS = (
    '<filter id="rp-glow" x="-40%" y="-40%" width="180%" height="180%">'
    '<feGaussianBlur stdDeviation="4" result="b"/><feMerge><feMergeNode in="b"/>'
    '<feMergeNode in="SourceGraphic"/></feMerge></filter>'
    '<linearGradient id="rp-gbr" x1="0" x2="1"><stop offset="0" stop-color="#8a5229"/>'
    '<stop offset=".5" stop-color="#d08a55"/><stop offset="1" stop-color="#8a5229"/></linearGradient>'
    '<linearGradient id="rp-gsi" x1="0" x2="1"><stop offset="0" stop-color="#7d8893"/>'
    '<stop offset=".5" stop-color="#dbe2e8"/><stop offset="1" stop-color="#7d8893"/></linearGradient>'
    '<linearGradient id="rp-ggo" x1="0" x2="1"><stop offset="0" stop-color="#a77d1c"/>'
    '<stop offset=".5" stop-color="#f3cd5e"/><stop offset="1" stop-color="#a77d1c"/></linearGradient>'
    '<marker id="rp-ar" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" '
    'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#3d5650"/></marker>'
)

_LOOP_JS = r"""
(function(){
var root=document.getElementById('lb-replay'),src=document.getElementById('lb-replay-data');if(!root||!src)return;
var R=JSON.parse(src.textContent),IT=R.iterations,T=R.duration;if(!IT.length)return;
var NS='http://www.w3.org/2000/svg';
function Q(id){return root.querySelector('#rp-'+id)}
function esc(s){return String(s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]})}
function el(tag,attrs,parent){var e=document.createElementNS(NS,tag);for(var k in attrs)e.setAttribute(k,attrs[k]);if(parent)parent.appendChild(e);return e}
// geometry
var EDGES={db:'M130,320 H253',bs:'M347,320 H513',sg:'M607,320 H803',
 sm:'M578,265 Q596,170 651,170',mg:'M759,170 Q850,170 850,252',tt:'M800,74 H761',tm:'M705,96 V142',
 gq:'M897,320 H956',qi:'M1054,320 H1078',
 mb:'M1005,344 V440 Q1005,455 990,455 H372 Q358,455 358,440 V380 Q358,372 348,372',
 ms:'M1005,344 V440 Q1005,455 990,455 H632 Q618,455 618,440 V380 Q618,372 608,372',
 mx:'M1005,344 V440 Q1005,455 990,455 H922 Q908,455 908,440 V380 Q908,372 898,372',
 ga:'M850,440 V482',ac:'M902,505 H936',cs:'M1040,505 H1084'};
var MAINT=['mb','ms','mx'],CASE=['ga','ac','cs'];
var TANKS={bronze:[300,'Bronze','rp-gbr'],silver:[560,'Silver','rp-gsi'],gold:[850,'Gold','rp-ggo']};
var PILLS={'bronze-verify':[192,285,'bronze verify',''],'silver-build':[430,285,'silver build',''],'gold-finalize':[705,285,'gold finalize',''],maint:[1005,262,'maintenance',' trino']};
var BOXES={datagen:[20,282,110,76,'Datagen','Rust → S3',''],
 'ml-detect':[651,146,108,50,'ML detect','no model yet',' spark'],tag:[800,52,100,44,'Tag','',' spark'],train:[653,52,104,44,'Train','',' spark'],
 trino:[956,296,98,48,'Trino','query engine',''],
 alerts:[800,482,102,46,'Alerts','',' case'],cases:[938,482,102,46,'Cases','',' case'],sars:[1086,482,104,46,'SARs filed','',' case sar']};
var FLOW={datagen:['db'],'bronze-verify':['db'],'silver-build':['bs'],'ml-detect':['sm','mg'],'gold-finalize':['sg','ga','ac','cs'],
 tag:[],train:['tt'],investigators:['gq','qi'],maint:MAINT,repro:['gq'],measure:[],bench:['gq']};
var gE=Q('edges'),gN=Q('nodes'),gD=Q('dots'),EP={},NODE={},PILL={},TANK={},WHO=[],k;
for(k in EDGES)EP[k]=el('path',{d:EDGES[k],'class':'edge'+(k==='tm'?' fb':'')+(MAINT.indexOf(k)>=0?' fb hid':''),'marker-end':'url(#rp-ar)'},gE);
for(k in BOXES){var B=BOXES[k],isCase=B[6].indexOf('case')>=0,g=el('g',{'class':'node'+B[6]},gN);el('rect',{x:B[0],y:B[1],width:B[2],height:B[3],rx:10},g);
 var tt=el('text',{x:B[0]+B[2]/2,y:B[1]+(B[5]||isCase?B[3]/2-2:B[3]/2+5)},g);tt.textContent=B[4];
 if(B[5]||isCase){el('text',{x:B[0]+B[2]/2,y:B[1]+B[3]/2+15,'class':'sub'},g).textContent=B[5]}
 if(isCase)el('title',{},g);NODE[k]=g}
var BOT=380,HMAX=118,HMIN=60,RX=45,RY=10;
function cyl(cx,top){return 'M'+(cx-RX)+','+top+' V'+BOT+' A'+RX+','+RY+' 0 0 0 '+(cx+RX)+','+BOT+' V'+top}
for(k in TANKS){var A=TANKS[k],tg=el('g',{'class':'tank'},gN);
 TANK[k]={g:tg,cx:A[0],h:HMIN,body:el('path',{'class':'body',d:cyl(A[0],BOT-HMIN),fill:'url(#'+A[2]+')'},tg),
  lid:el('ellipse',{'class':'lid',cx:A[0],cy:BOT-HMIN,rx:RX,ry:RY,fill:'url(#'+A[2]+')'},tg),
  shade:el('ellipse',{cx:A[0],cy:BOT-HMIN,rx:RX-6,ry:RY-3,fill:'#000',opacity:.18},tg)};
 el('text',{x:A[0],y:BOT+33},tg).textContent=A[1];TANK[k].sz=el('text',{x:A[0],y:BOT+51,'class':'sub'},tg);TANK[k].tt=el('title',{},tg)}
for(k in PILLS){var P=PILLS[k],pg=el('g',{'class':'pill'+P[3]},gN);el('rect',{x:P[0]-56,y:P[1]-14,width:112,height:38,rx:19},pg);
 el('text',{x:P[0],y:P[1]+2},pg).textContent=P[2];PILL[k]={g:pg,b:el('text',{x:P[0],y:P[1]+17,'class':'s'},pg)}}
var gate=el('g',{'class':'gate'},gN);el('circle',{cx:926,cy:320,r:13},gate);var gateQ=el('text',{x:926,y:325},gate),gateP=el('path',{d:''},gate);
el('text',{x:926,y:352,'class':'lbl'},gN).textContent='gates';
var NF=R.figures,cols=Math.min(4,NF),x0=1138-(cols-1)*14;
for(var i=0;i<NF;i++){var cx=x0+(i%4)*28,cy=i<4?302:346,wg=el('g',{'class':'who'},gN);el('circle',{cx:cx,cy:cy-6,r:7},wg);
 el('path',{d:'M'+(cx-11)+','+(cy+15)+' q11,-16 22,0',fill:'#22332e',stroke:'#3d5650'},wg);WHO.push(wg)}
el('text',{x:1138,y:392,fill:'#e6eee9','font-size':14,'font-weight':600,'text-anchor':'middle'},gN).textContent='Investigators';
var whoSub=el('text',{x:1138,y:409,'class':'lbl','font-size':11.5},gN);
var modelT=NODE['ml-detect'].querySelector('text.sub');
var FLAG={};['silver','gold'].forEach(function(l){var o=el('g',{},gN),fg=el('g',{'class':'flag'},o);
 el('line',{x1:0,y1:-2,x2:0,y2:-26},fg);el('path',{d:'M0,-26 l15,5 l-15,5 z'},fg);FLAG[l]={o:o,g:fg,tt:el('title',{},fg),n:0}});
var SC=el('g',{'class':'score'},gN),scV=el('text',{x:506,y:44,'class':'verdict'},SC);
var scRows=[['new',64,'#e0915a'],['prod',82,'#5fd39a']].map(function(r){el('text',{x:536,y:r[1]+4,'class':'lb'},SC).textContent=r[0];
 el('rect',{x:540,y:r[1]-5,width:60,height:9,rx:2,'class':'track'},SC);
 return {b:el('rect',{x:540,y:r[1]-5,width:0,height:9,rx:2,fill:r[2]},SC),v:el('text',{x:604,y:r[1]+4,'class':'v'},SC)}});
var scT=el('title',{},SC);
var tok=el('g',{'class':'tok'},gN);el('rect',{x:-16,y:-10,width:32,height:20,rx:10},tok);var tokT=el('text',{x:0,y:4},tok);
// formatting
function fmtN(n){return n==null?'NR':n>=1e9?(n/1e9).toFixed(2)+'B':n>=1e6?(n/1e6).toFixed(2)+'M':n>=1e3?(n/1e3).toFixed(1)+'K':String(Math.round(n))}
function fmtB(b){return b==null?'NR':b>=1e9?(b/1e9).toFixed(2)+' GB':(b/1e6).toFixed(1)+' MB'}
function fmtT(x){x=Math.max(0,Math.round(x));var h=Math.floor(x/3600),m=Math.floor(x%3600/60),s=x%60,p=function(n){return (n<10?'0':'')+n};return (h?h+':'+p(m):m)+':'+p(s)}
function comma(n){return n==null?'NR':String(Math.round(n)).replace(/\B(?=(\d{3})+(?!\d))/g,',')}
// state
var t=0,playing=false,last=0,dots=[],spawn={},dn=0,tokS=null,prevT=0,shown={},TOPS={};
var SPEEDS=[10,30,60,120,300],si=2;
var STEPS=['datagen','bronze-verify','silver-build','ml-detect','gold-finalize','tag','train','investigators','maint','repro','measure'];
var FAST={repro:1,measure:1};
var NOW={datagen:'Datagen writes the new month to S3','bronze-verify':'Spark verifies bronze','silver-build':'Spark builds silver from the new rows',
 'ml-detect':'Spark scores silver with the production model','gold-finalize':'Spark assembles gold: alerts, cases, escalations',
 tag:"Spark tags this period's tables",train:'Spark trains a challenger model',investigators:'Investigator sessions query gold through Trino',
 maint:'Maintenance on Trino: expire snapshots, remove orphan files',repro:'Reproduce check: read gold as of two periods ago',measure:'Measuring storage on S3'};
function win(it,k){
 if(k==='datagen')return it.datagen[0]==null?null:{s:it.datagen[0],e:it.datagen[1]};
 if(k==='investigators')return it.inv.s==null?null:{s:it.inv.s,e:it.inv.e,secs:it.inv.e-it.inv.s};
 if(k==='maint'||k==='repro'||k==='measure'){var c=it.close;if(!c)return null;
  var ms=it.maint&&it.maint.s,rs=it.repro&&it.repro.s,a=c.s,b=Math.min(c.e,a+(ms||0)),d=Math.min(c.e,b+(rs||0));
  if(k==='maint')return ms==null?null:{s:a,e:b,secs:ms,status:it.maint.ops!=null&&it.maint.ok<it.maint.ops?'fail':'pass'};
  if(k==='repro')return rs==null?null:{s:b,e:d,secs:rs};
  return d<c.e?{s:d,e:c.e}:null}
 var g=it.stages[k];return g?{s:g.s,e:g.e,secs:g.secs,rows:g.rows,status:g.status}:null}
var MAX={bronze:1,silver:1,gold:1};IT.forEach(function(it){if(it.store)for(var l in MAX)MAX[l]=Math.max(MAX[l],it.store.disk[l]||0)});
var bands=IT.map(function(it){return it.band[1]-it.band[0]}).sort(function(a,b){return a-b}),MED=bands[Math.floor(bands.length/2)];
var CHIPS=[].slice.call(root.querySelectorAll('.chip'));
CHIPS.forEach(function(c){c.onclick=function(){t=c.dataset.i==='end'?T:IT[+c.dataset.i].band[0];dots=[];draw()}});
function iterAt(){var c=0;for(var i=0;i<IT.length;i++)if(IT[i].band[0]<=t)c=i;return c}
function latest(ci,get){for(var i=ci;i>=0;i--){var r=get(IT[i]);if(r&&r.at!=null&&t>=r.at&&r.v!=null){r.i=i;return r}}return null}
function at(it,k){var w=win(it,k);return w?w.e:null}
var GET={hist:function(it){return {v:it.hist,at:at(it,'bronze-verify'),path:it.hist_path}},
 alerts:function(it){return it.funnel?{v:it.funnel.alerts,at:at(it,'gold-finalize'),path:it.funnel.path+'.alerts'}:null},
 ml:function(it){return {v:it.ml.v,at:at(it,'ml-detect'),path:it.ml.path}},
 sar:function(it){return it.funnel?{v:it.funnel.sars,at:at(it,'gold-finalize'),path:it.funnel.path+'.sars'}:null},
 mlonly:function(it){return {v:it.mlonly.v,at:at(it,'gold-finalize'),path:it.mlonly.path}},
 model:function(it){return it.train?{v:it.train.ver,at:at(it,'train'),path:it.train.path+'.version_in_production',promoted:it.train.promoted}:null}};
function counters(ci){
 for(var key in GET){var r=latest(ci,GET[key]),box=Q('ct-'+key),s=box.querySelector('strong'),sp=box.querySelector('span');
  var txt=r?(key==='model'?String(r.v):comma(r.v)):'-';
  if(shown[key]!==undefined&&shown[key]!==txt){box.classList.add('flash');(function(b){setTimeout(function(){b.classList.remove('flash')},900)})(box)}
  shown[key]=txt;s.textContent=txt;s.title=r?r.path:'';
  sp.textContent=!r?'':key==='model'&&r.i===ci?(r.promoted?'promoted at k'+IT[r.i].k:'challenger not promoted'):'as of k'+IT[r.i].k}}
function tanks(ci){
 for(var l in TANK){var srcIt=null;for(var i=ci;i>=0;i--){var it=IT[i];if(it.close&&t>=it.close.e&&it.store){srcIt=it;break}}
  var T2=TANK[l],v=srcIt?srcIt.store.disk[l]:null,live=srcIt?srcIt.store.cur[l]:null;
  var target=v==null?HMIN:Math.max(HMIN,HMAX*v/MAX[l]);T2.h+=(target-T2.h)*.12;if(Math.abs(target-T2.h)<.3)T2.h=target;
  var top=BOT-T2.h;T2.body.setAttribute('d',cyl(T2.cx,top));T2.lid.setAttribute('cy',top);T2.shade.setAttribute('cy',top);
  T2.sz.textContent=v==null?'':fmtB(v);
  T2.tt.textContent=v==null?'Sizes are measured at the end of each period':l+' at the end of k'+srcIt.k+': '+fmtB(v)+' on S3, '+fmtB(live)+' live table data\n'+srcIt.store.disk_path+'\n'+srcIt.store.cur_path;
  TOPS[l]=top}
 EP.sm.setAttribute('d','M578,'+(TOPS.silver-2)+' Q596,170 651,170');EP.mg.setAttribute('d','M759,170 Q850,170 850,'+(TOPS.gold-14));
 for(var f in FLAG)FLAG[f].o.setAttribute('transform','translate('+(TANK[f].cx-RX+12)+','+TOPS[f]+')')}
function draw(){
 var ci=iterAt(),it=IT[ci],after=t>=IT[IT.length-1].band[1],act=null,actW=null,j,w;
 if(!after)for(j=0;j<STEPS.length;j++){w=win(it,STEPS[j]);if(w&&t>=w.s&&t<w.e){act=STEPS[j];actW=w;break}}
 var bench=after&&R.bench.some(function(b){return t>=b[0]&&t<b[1]});
 NODE.datagen.classList.toggle('on',act==='datagen');
 ['ml-detect','tag','train'].forEach(function(n){NODE[n].classList.toggle('on',act===n);NODE[n].querySelector('rect').setAttribute('stroke-dasharray',win(it,n)?'':'4 4')});
 NODE.trino.classList.toggle('on',act==='investigators'||act==='maint'||act==='repro'||bench);
 for(var p in PILL){var pw=win(it,p),pl=PILL[p],done=pw&&t>=pw.e;pl.g.classList.toggle('on',act===p);pl.g.classList.toggle('bad',!!(done&&pw.status==='fail'));
  pl.b.textContent=p==='maint'&&done&&pw.status==='fail'?it.maint.ok+' / '+it.maint.ops+' ops':done?Math.round(pw.secs)+' s':act===p?Math.round(t-pw.s)+' s':''}
 TANK.bronze.g.classList.toggle('on',act==='bronze-verify'||act==='maint');TANK.silver.g.classList.toggle('on',act==='silver-build'||act==='maint');
 TANK.gold.g.classList.toggle('on',act==='gold-finalize'||act==='repro'||act==='maint');
 for(var e in EP)EP[e].classList.toggle('on',act?(FLOW[act]||[]).indexOf(e)>=0:bench&&e==='gq');
 var ga=it.gates,known=ga.at!=null&&t>=ga.at;gate.setAttribute('class','gate'+(known&&ga.status?' '+ga.status:''));
 gateQ.textContent=known?'':'?';gateP.setAttribute('d',!known?'':ga.status==='pass'?'M920,320 l4,4 l8,-8':'M921,315 l10,10 M931,315 l-10,10');
 // this period's new alerts, cases and SARs, counted up while gold is assembled
 var fu=it.funnel,pf=ci>0?IT[ci-1].funnel:null,gw=win(it,'gold-finalize'),fr=!gw||t<gw.s?0:t>=gw.e?1:(t-gw.s)/(gw.e-gw.s);
 ['alerts','cases','sars'].forEach(function(n){var nd=NODE[n],sub=nd.querySelector('text.sub'),ti=nd.querySelector('title');
  nd.classList.toggle('on',act==='gold-finalize');
  if(!fu){sub.textContent=gw&&t>=gw.s?'NR':'';ti.textContent='not recorded';return}
  var d=fu[n]-(pf?pf[n]:0);sub.textContent=fr>0?'+'+comma(d*fr):'';
  ti.textContent='k'+it.k+': '+comma(d)+' new, '+comma(fu[n])+' in total\n'+fu.path+'.'+n+(ci===0?'\nThe first period builds gold over the whole history':'')});
 // tags: one per period, pinned on silver and gold once the tag step ends
 var nt=0;for(j=0;j<=ci;j++){w=win(IT[j],'tag');if(w&&t>=w.e)nt++}
 for(var fl in FLAG){var F=FLAG[fl];F.o.style.display=nt?'':'none';
  if(nt>F.n&&playing){F.g.classList.remove('pop');void F.g.getBBox();F.g.classList.add('pop')}F.n=nt;
  F.g.classList.toggle('on',act==='tag'||act==='maint');
  F.tt.textContent=nt+' snapshot'+(nt===1?'':'s')+' of '+fl+' pinned by the loop\'s tags; maintenance does not expire them'}
 // train: challenger against production, shown once the decision is in
 var tr=it.train,tw=win(it,'train'),show=!!(tr&&tr.trained&&tw&&t>=tw.e);SC.style.display=show?'':'none';
 if(show){var sc=function(v){return v==null?0:Math.min(60,v/0.2*60)};
  scV.textContent=tr.promoted?(tr.ap_p==null?'first model':'promoted'):'kept '+tr.ver;scV.setAttribute('class','verdict'+(tr.promoted?' win':''));
  scRows[0].b.setAttribute('width',sc(tr.ap_c));scRows[0].v.textContent=tr.ap_c==null?'NR':tr.ap_c.toFixed(3);
  scRows[1].b.setAttribute('width',sc(tr.ap_p));scRows[1].v.textContent=tr.ap_p==null?'none':tr.ap_p.toFixed(3);
  scT.textContent='Average precision on '+it.month+': challenger '+tr.ap_c+', production '+(tr.ap_p==null?'none':tr.ap_p)+'\n'+(tr.reason||'')+'\nTrained on '+comma(tr.pos)+' escalated customer-months of '+comma(tr.units)+'\n'+tr.path}
 if(playing&&tr&&tr.promoted&&tw&&prevT<tw.e&&t>=tw.e)tokS={u:0,ver:tr.ver};prevT=t;
 // investigators
 var inv=it.inv,frac=act==='investigators'?(t-inv.s)/(inv.e-inv.s):(inv.e!=null&&t>=inv.e?1:0),lit=inv.run==null?0:Math.ceil(frac*Math.min(NF,inv.run*NF/Math.max(inv.req||inv.run,1)));
 WHO.forEach(function(wg,i){wg.classList.toggle('on',frac>0&&i<lit)});
 whoSub.textContent=inv.run==null?'not run':inv.run+' of '+inv.req+' sessions';
 var mv=latest(ci,GET.model);modelT.textContent=mv?'model '+mv.v:'no model yet';EP.tm.classList.toggle('on',!!mv);
 tanks(ci);counters(ci);
 // caption
 var now;
 if(t<IT[0].band[0])now=esc('Before the loop: setup');
 else if(after)now=esc(bench?'Run end: benchmark queries on Trino':R.failed?'Loop stopped':'Run complete');
 else if(act){var cap=NOW[act],dur=actW.secs!=null?actW.secs:actW.e-actW.s;
  if(act==='bronze-verify'&&actW.rows)cap+=': '+fmtN(actW.rows)+' rows';
  if(act==='silver-build'&&actW.rows)cap+=': '+fmtN(actW.rows)+' new rows';
  if(act==='maint'&&it.maint.ops)cap+=': '+it.maint.ops+' operations';
  now='<b>'+esc(cap)+'</b> · '+Math.round(t-actW.s)+' s of '+Math.round(dur)+' s'+(FAST[act]?' (sped up)':'')}
 else now='…';
 Q('now').innerHTML=now;
 Q('itclk').textContent=after?'':'k'+it.k+' · '+(it.month||'')+' · '+fmtT(t-it.band[0])+' of '+fmtT(it.band[1]-it.band[0]);
 CHIPS.forEach(function(c){if(c.dataset.i==='end'){c.classList.toggle('cur',after);return}
  var i=+c.dataset.i,b=IT[i].band,cur=i===ci&&!after;c.classList.toggle('cur',cur);c.classList.toggle('done',t>=b[1]);
  c.querySelector('i').style.width=cur?Math.min(100,(t-b[0])/(b[1]-b[0])*100)+'%':''});
 var fb=Q('banner');
 if(R.failed&&after){var rs=R.failed.reason==null?'':String(R.failed.reason);fb.classList.add('show');
  fb.innerHTML='<b>Loop failed at iteration '+esc(R.failed.iteration)+'</b>'+(rs?' · '+esc(rs.split(':')[0].slice(0,120))+'<details><summary>Full error</summary><code>'+esc(rs)+'</code></details>':'');
  NODE.datagen.classList.add('bad')}
 else{fb.classList.remove('show');NODE.datagen.classList.remove('bad')}
 Q('seek').value=t;Q('clk').textContent=fmtT(t)+' / '+fmtT(T);
 return act||(bench?'bench':null)}
function rate(act,it){var w=win(it,act),rows=w&&w.rows?w.rows:0;return rows?Math.min(12,2+Math.log10(rows)):act==='maint'?3:4}
function tick(now){var dt=Math.min(.1,Math.max(0,now-last)/1000);last=now;
 if(playing){var r=SPEEDS[si],it0=IT[iterAt()],a0=null;for(var j=0;j<STEPS.length;j++){var w=win(it0,STEPS[j]);if(w&&t>=w.s&&t<w.e){a0=[STEPS[j],w];break}}
  if(!a0||FAST[a0[0]])r*=4;else r=Math.min(r,Math.max(1,(a0[1].e-a0[1].s)/1.5));
  t=Math.min(T,t+dt*r);if(t>=T){playing=false;Q('play').textContent='Play'}}
 var act=draw(),it=IT[iterAt()];
 if(playing&&act){var rr=act==='bench'?5:rate(act,it);
  (FLOW[act]||[]).forEach(function(e){spawn[e]=(spawn[e]||0)+rr*dt*(e==='ac'?.5:e==='cs'?.25:1);
   while(spawn[e]>=1){spawn[e]--;dots.push({e:e,u:0,v:.55+(dn++*0.618034)%1*.25})}})}
 if(playing)dots.forEach(function(d){d.u+=dt*d.v});
 if(tokS){tokS.u+=dt/1.4;if(tokS.u>=1)tokS=null}
 tok.style.display=tokS?'':'none';
 if(tokS){var L=EP.tm.getTotalLength(),pt=EP.tm.getPointAtLength(L*tokS.u);tok.setAttribute('transform','translate('+pt.x+','+pt.y+')');tokT.textContent=tokS.ver}
 if(tokS&&tokS.u>.75)NODE['ml-detect'].classList.add('on');
 dots=dots.filter(function(d){return d.u<1&&!(EP[d.e].classList.contains('hid')&&!EP[d.e].classList.contains('on'))});
 gD.innerHTML=dots.map(function(d){var p=EP[d.e],pt=p.getPointAtLength(p.getTotalLength()*d.u);
  return '<circle cx="'+pt.x.toFixed(1)+'" cy="'+pt.y.toFixed(1)+'" r="4" fill="'+(CASE.indexOf(d.e)>=0?'#f2c14e':'#5fd39a')+'" opacity="'+(1-Math.abs(d.u-.5)*1.2).toFixed(2)+'"/>'}).join('');
 requestAnimationFrame(tick)}
function setSpeed(){Q('speed').textContent=SPEEDS[si]+'x · one iteration ≈ '+Math.round(MED/SPEEDS[si])+' s'}
Q('speed').onclick=function(){si=(si+1)%SPEEDS.length;setSpeed()};setSpeed();
Q('play').onclick=function(){if(t>=T)t=0;playing=!playing;Q('play').textContent=playing?'Pause':'Play'};
Q('prev').onclick=function(){var c=iterAt();t=IT[Math.max(0,t-IT[c].band[0]<5?c-1:c)].band[0];dots=[];draw()};
Q('next').onclick=function(){var c=iterAt();t=c+1<IT.length?IT[c+1].band[0]:IT[c].band[1];dots=[];draw()};
var sk=Q('seek');sk.max=Math.round(T);sk.oninput=function(e){t=+e.target.value;dots=[];draw()};
draw();requestAnimationFrame(function(n){last=n;tick(n)});
})();
"""


def render_loop_replay(data: Mapping[str, Any]) -> str:
    """The replay tab's panel for a loop run: the lakehouse drawn as a diagram
    whose stages light up as the recorded run plays, an iteration rail, the
    counters and the player. The same data gives the same bytes."""
    e = escape
    view = _view(data)
    iterations = view["iterations"]
    chips = "".join(_chip(i, it) for i, it in enumerate(iterations))
    failed = view["failed"]
    if failed is not None:
        chips += (
            '<button type="button" class="chip fail" data-i="end" title="loop.failed_iteration">'
            f"<b>k{e(str(failed.get('iteration')))}</b><span>failed</span><span>&nbsp;</span>"
            "<i></i></button>"
        )
    counters = "".join(
        f'<div class="ct" id="rp-ct-{key}"><label>{e(label)}</label><strong>-</strong>'
        "<span></span></div>"
        for key, label in _COUNTERS
    )
    run_id = view["run_id"]
    sub = (
        f"Run {e(str(run_id)) if run_id else 'NR'} · {len(iterations)} iterations"
        f" · {_clock(view['duration'])} · loop {e(str(view['status'] or 'NR'))}"
    )
    return (
        f"<style>{_DIAGRAM_CSS}</style>"
        '<div id="lb-replay" class="loop">'
        f'<div class="hd"><h1>AML loop, replayed<small>{sub}</small></h1></div>'
        f'<div class="rail">{chips}</div>'
        '<div class="stage"><svg class="dia" viewBox="0 24 1200 524" role="img" '
        'aria-label="Lakehouse architecture with the running stage highlighted">'
        f'<defs>{_SVG_DEFS}</defs><g id="rp-edges"></g><g id="rp-dots" class="dots"></g>'
        '<g id="rp-nodes"></g></svg>'
        '<div class="now"><span id="rp-now"></span><span class="clk" id="rp-itclk"></span></div>'
        '<div class="banner" id="rp-banner"></div></div>'
        f'<div class="counters">{counters}</div>'
        '<div class="ctrl"><button type="button" id="rp-play">Play</button>'
        '<button type="button" id="rp-prev">Prev iteration</button>'
        '<button type="button" id="rp-next">Next iteration</button>'
        '<button type="button" id="rp-speed"></button>'
        '<input type="range" id="rp-seek" min="0" max="1" step="1" value="0" '
        'aria-label="Run timeline"><span class="clk" id="rp-clk"></span></div></div>'
        f'<script type="application/json" id="lb-replay-data">{_json_for_script(view)}</script>'
        f"<script>{_LOOP_JS}</script>"
    )
