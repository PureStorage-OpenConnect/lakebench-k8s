"""The loop's per-iteration record, built from what the iteration measured.

Loop apps print ``[loop] <json>`` lines in the driver log (``spark/scripts/
loop_common.emit``). This module parses them and builds the iteration's record
(``cycles[k].loop``) from those events, the iteration's job records and what the
CLI measured itself. It is pure Python: no cluster, no Spark.

Months are measured, not assumed. ``loop-tag`` reports the first and last
transaction time of silver at each iteration; the months between them are the
complete ones, and the month the newest transaction falls in is partial. A
stage that was not built is absent from ``stages``, never null.

The record's ``system`` block reads what the platform did: the Spark stages, the
investigator sessions, table maintenance, the storage the tables occupy, the
time-travel read of an older iteration and the platform probe. A source that
returned nothing is ``unknown`` with its reason and never fails the iteration.
Four curves and one companion are the headline of the run; :func:`loop_summary`
holds their series.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

logger = logging.getLogger(__name__)

#: Every loop run asks datagen for sixty slices, so one slice is about one month
#: of the corpus's sixty.
LOOP_SLICES = 60

#: Slices 0 to 15 are the starting history: the fourteen months the features
#: need before the first scorable month, and one more so that month is whole.
HISTORY_SLICES = 16

#: ``[loop]`` events a loop app prints.
LOOP_EVENTS = ("tag", "period", "decision", "skip")

#: The first month a customer is scored in: months 0 to 13 only feed the
#: features of later months.
BURN_IN_MONTHS = 14

#: Stage name and load class of each job a loop iteration runs, by job type.
#: Business work is what a bank does; measurement work only exists to measure.
JOB_STAGES: dict[str, tuple[str, str]] = {
    "bronze-verify": ("bronze-verify", "business"),
    "silver-build": ("silver-build", "business"),
    "loop-ml-detect": ("ml-detect", "business"),
    "gold-finalize": ("gold-finalize", "business"),
    "loop-tag": ("tag", "business"),
    "loop-train": ("train", "business"),
}

#: Stages in the order an iteration runs them, with their load class. ``datagen``
#: and ``gates`` are not Spark jobs of their own: the CLI times them.
STAGE_ORDER: dict[str, str] = {
    "datagen": "business",
    "bronze-verify": "business",
    "silver-build": "business",
    "ml-detect": "business",
    "gold-finalize": "business",
    "gates": "measurement",
    "tag": "business",
    "train": "business",
}

NO_NEW_MONTH = "no new complete month"

#: The rule id of the model's alerts in a gold-finalize job's per-rule counts.
ML_RULE = "ML1_model"

#: The storage measurement's label for the bytes under ``<gold>/_ml_loop/``,
#: which it leaves out of every layer (``metrics/storage_multiple.py``).
ML_LOOP_EXCLUDED = "ML loop (<gold>/_ml_loop/)"

#: What the retained snapshots of a loop cost, and why: silver takes each
#: iteration's new slices as an append, so a tag pins about a month of silver;
#: gold detects incrementally and rewrites part of its tables each period.
STORAGE_LABEL = "silver appended, gold rewritten in part per period"

#: Bytes in a GB as the repository counts them (GiB).
GIB = 1024**3

#: Registry id of each headline series, by the series' name in the summary.
HEADLINE_IDS: dict[str, str] = {
    "loop_business_seconds_per_mrow": "business_seconds_per_mrow",
    "loop_business_seconds": "business_seconds",
    "loop_investigator_p50_seconds": "investigator_p50_s",
    "loop_maintenance_seconds_per_gb": "maintenance_s_per_gb",
    "loop_metadata_bytes_per_gb": "metadata_bytes_per_gb",
}

#: Where each headline series sits in an iteration record.
HEADLINE_PATHS: dict[str, tuple[str, ...]] = {
    "business_seconds_per_mrow": ("system", "normalised", "business_seconds_per_mrow"),
    "business_seconds": ("system", "spark", "business_seconds"),
    "investigator_p50_s": ("system", "investigator_p50_s"),
    "maintenance_s_per_gb": ("system", "normalised", "maintenance_s_per_gb"),
    "metadata_bytes_per_gb": ("system", "normalised", "metadata_bytes_per_gb"),
}


class LoopEventError(ValueError):
    """A ``[loop]`` line that is not a known event."""


def parse_loop_lines(log: str | None, *, strict: bool = False) -> list[dict[str, Any]]:
    """The ``[loop]`` events of a driver log, in order.

    A line that is not JSON, not an object, has no ``event``, or names an event
    outside :data:`LOOP_EVENTS` is a defect in the app that printed it. With
    *strict* (tests) it raises :class:`LoopEventError`; otherwise it is logged
    and left out, so a live run keeps going.
    """
    events: list[dict[str, Any]] = []
    for line in (log or "").splitlines():
        pos = line.find("[loop] ")
        if pos < 0:
            continue
        text = line[pos + len("[loop] ") :].strip()
        problem = None
        event: Any = None
        try:
            event = json.loads(text)
        except ValueError:
            problem = "is not JSON"
        if problem is None and not (isinstance(event, dict) and "event" in event):
            problem = "is not an object with an event"
        if problem is None and event["event"] not in LOOP_EVENTS:
            problem = f"names an unknown event {event['event']!r}"
        if problem is not None:
            message = f"loop line {text[:120]!r} {problem}"
            if strict:
                raise LoopEventError(message)
            logger.warning("%s; ignored", message)
            continue
        events.append(event)
    return events


# -- months ----------------------------------------------------------------

_MONTH = re.compile(r"^(\d{4})-(\d{2})")


def month_number(ts: str) -> int:
    """Months since year 0 of the month a timestamp (``YYYY-MM-...``) is in."""
    m = _MONTH.match(str(ts))
    if m is None or not 1 <= int(m.group(2)) <= 12:
        raise ValueError(f"{ts!r} does not start with YYYY-MM")
    return int(m.group(1)) * 12 + int(m.group(2)) - 1


def month_label(number: int) -> str:
    """``YYYY-MM`` of a month number."""
    return f"{number // 12:04d}-{number % 12 + 1:02d}"


def _by_k(periods: Sequence[Mapping[str, Any]]) -> dict[int, Mapping[str, Any]]:
    return {int(p["k"]): p for p in periods}


def _newest(periods: Sequence[Mapping[str, Any]], k: int) -> int:
    try:
        return month_number(_by_k(periods)[k]["max_ts"])
    except KeyError:
        raise ValueError(f"periods has no entry for iteration {k}") from None


def _first(periods: Sequence[Mapping[str, Any]]) -> int:
    try:
        return month_number(_by_k(periods)[1]["min_ts"])
    except KeyError:
        raise ValueError("periods has no entry for iteration 1") from None


def complete_months(periods: Sequence[Mapping[str, Any]], k: int) -> list[str]:
    """Every complete month at iteration *k*: from the month of the first
    transaction up to, not including, the month of the newest one."""
    return [month_label(m) for m in range(_first(periods), _newest(periods, k))]


def newly_complete(periods: Sequence[Mapping[str, Any]], k: int) -> list[str]:
    """The months that became complete at iteration *k*: from the month of the
    previous iteration's newest transaction (the first transaction's, at
    iteration 1) up to, not including, this one's. Empty when the new slice
    stayed inside one month."""
    start = _first(periods) if k == 1 else _newest(periods, k - 1)
    return [month_label(m) for m in range(start, _newest(periods, k))]


def evaluation_month(periods: Sequence[Mapping[str, Any]], k: int) -> str:
    """The newest complete month at iteration *k*: the month before the one
    the newest transaction falls in."""
    return month_label(_newest(periods, k) - 1)


def month_index(periods: Sequence[Mapping[str, Any]], label: str) -> int:
    """Months from the corpus's first month to *label* (index 0 is the first)."""
    return month_number(label) - _first(periods)


def first_model_iteration(periods: Sequence[Mapping[str, Any]]) -> int | None:
    """The first iteration after the first one whose newest complete month is
    scorable and has a scorable complete month before it to train on, or None
    when no iteration of *periods* does."""
    for p in sorted(periods, key=lambda p: int(p["k"])):
        k = int(p["k"])
        if k >= 2 and month_index(periods, evaluation_month(periods, k)) > BURN_IN_MONTHS:
            return k
    return None


def first_detect_iteration(periods: Sequence[Mapping[str, Any]]) -> int | None:
    """The first iteration after the first model's that completes a scorable
    month: a production model exists and has a month to score. None when no
    iteration of *periods* does."""
    model = first_model_iteration(periods)
    if model is None:
        return None
    for p in sorted(periods, key=lambda p: int(p["k"])):
        k = int(p["k"])
        if k > model and any(
            month_index(periods, m) >= BURN_IN_MONTHS for m in newly_complete(periods, k)
        ):
            return k
    return None


# -- the iteration record --------------------------------------------------

#: What the ``decision`` event says about the model, beside ``trained``.
MODEL_FIELDS = (
    "promoted",
    "reason",
    "ap_challenger",
    "ap_production",
    "version_in_production",
    "units",
    "positives",
    "censored_units",
    "train_rows",
    "sample_fraction",
    "eval_units",
    "eval_positives",
    "train_months",
    "evaluate_month",
)

#: The ``MODEL_FIELDS`` copied only when the decision event has them, so a
#: record made before they existed has no such keys: absent means not recorded.
MODEL_FIELDS_WHEN_PRESENT = ("train_months", "evaluate_month")


def _business(
    events: Sequence[Mapping[str, Any]], jobs: Sequence[Any] = ()
) -> dict[str, Any] | None:
    """The iteration's business block, None when it has nothing to say (a stage
    that did not run is absent, not null).

    ``alerts`` is what gold-finalize raised per rule, the model's ``ML1_model``
    alerts among them when the iteration scored; it is there when the job's log
    gave per-rule counts. ``model`` and ``ml_only_escalations`` come from the
    train stage's ``decision`` event; ``trained`` says whether a challenger was
    fitted: a decision made without training rows says why it kept production
    and trained nothing."""
    business: dict[str, Any] = {}
    gold = next((j for j in jobs if getattr(j, "job_type", "") == "gold-finalize"), None)
    by_rule = getattr(gold, "alerts_by_rule", None)
    if by_rule:
        business["alerts"] = dict(by_rule)
    decisions = [e for e in events if e["event"] == "decision"]
    if decisions:
        last = decisions[-1]
        model: dict[str, Any] = {"trained": bool(last.get("train_rows"))}
        model.update(
            {
                f: last.get(f)
                for f in MODEL_FIELDS
                if f not in MODEL_FIELDS_WHEN_PRESENT or f in last
            }
        )
        model["promoted"] = bool(model["promoted"])
        business["model"] = model
        business["ml_only_escalations"] = last.get("ml_only_escalations")
    return business or None


def _stage(status: str, seconds: float | None, load_class: str, reason: str | None) -> dict:
    return {
        "status": status,
        "seconds": None if seconds is None else round(float(seconds), 2),
        "load_class": load_class,
        "reason": reason,
    }


def _stages(jobs: Iterable[Any], events: Sequence[Mapping[str, Any]], sources: Mapping) -> dict:
    found: dict[str, dict] = {}
    datagen = sources.get("datagen_seconds")
    if datagen is not None:
        found["datagen"] = _stage("pass", datagen, STAGE_ORDER["datagen"], None)
    for job in jobs:
        mapped = JOB_STAGES.get(getattr(job, "job_type", ""))
        if mapped is None:
            continue
        name, load_class = mapped
        ok = bool(getattr(job, "success", False))
        found[name] = _stage(
            "pass" if ok else "fail",
            getattr(job, "elapsed_seconds", None),
            load_class,
            None if ok else (getattr(job, "error_message", None) or "the job failed"),
        )
    gates = sources.get("gates")
    if gates is not None:
        found["gates"] = _stage(
            gates["status"], gates.get("seconds"), STAGE_ORDER["gates"], gates.get("reason")
        )
    for event in events:
        if event["event"] != "skip":
            continue
        name = str(event.get("stage"))
        if name not in STAGE_ORDER:
            raise ValueError(f"skip event for unknown stage {name!r}")
        found[name] = _stage("skipped", None, STAGE_ORDER[name], event.get("reason"))
    return {name: found[name] for name in STAGE_ORDER if name in found}


def unknown(reason: str) -> dict[str, str]:
    """A source that returned nothing: ``unknown`` and why."""
    return {"status": "unknown", "reason": reason}


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _total(values: Iterable[Any]) -> float | None:
    """The sum of the numbers in *values*, None when there are none."""
    found = [n for n in (_number(v) for v in values) if n is not None]
    return sum(found) if found else None


def _per(value: float | None, divisor: float | None) -> float | None:
    if value is None or not divisor:
        return None
    return round(value / divisor, 4)


def _source(sources: Mapping[str, Any], name: str) -> dict[str, Any]:
    """Source *name* as the record keeps it: what the CLI measured, or
    ``unknown`` with its reason when it measured nothing or said it could not."""
    value = sources.get(name)
    label = name.replace("_", " ")
    if not isinstance(value, Mapping) or not value:
        return unknown(f"{label} was not measured")
    if set(value) == {"unknown"}:
        return unknown(str(value["unknown"]))
    return dict(value)


def _spark(stages: Mapping[str, Any], jobs: Sequence[Any]) -> dict[str, Any]:
    """What the iteration's Spark stages cost. Datagen is not a Spark job and
    the gates are measurement, so business seconds are the business-class jobs
    alone."""
    by_stage: dict[str, dict[str, Any]] = {}
    for job in jobs:
        mapped = JOB_STAGES.get(getattr(job, "job_type", ""))
        if mapped is None or mapped[0] not in stages:
            continue
        name, load_class = mapped
        by_stage[name] = {
            "seconds": stages[name]["seconds"],
            "cpu_seconds_requested": _number(getattr(job, "cpu_seconds_requested", None)),
            "executors": getattr(job, "executor_count", None),
            "input_gb": _number(getattr(job, "input_size_gb", None)),
            "output_gb": _number(getattr(job, "output_size_gb", None)),
            "load_class": load_class,
        }
    business = [v for v in by_stage.values() if v["load_class"] == "business"]
    return {
        "business_seconds": _total(v["seconds"] for v in business),
        "business_core_seconds": _total(v["cpu_seconds_requested"] for v in business),
        "measurement_seconds": _total(
            st["seconds"] for st in stages.values() if st["load_class"] == "measurement"
        ),
        "by_stage": by_stage,
    }


def investigator_p50(record: Mapping[str, Any]) -> float | None:
    """The slowest query's median over the sessions: the largest per-query
    ``p50_s`` of the investigator record, the query an analyst waits on longest.
    None when no query has one."""
    latency = record.get("latency")
    if not isinstance(latency, Mapping):
        return None
    found = [
        n
        for q in latency.values()
        if isinstance(q, Mapping) and (n := _number(q.get("p50_s"))) is not None
    ]
    return max(found) if found else None


def _storage(sources: Mapping[str, Any], k: int) -> dict[str, Any]:
    """The storage measurement with the loop's own bytes beside it, or unknown
    when the measurement said it did not measure."""
    block = _source(sources, "storage")
    if block.get("status") == "unknown":
        return block
    if block.get("not_measured"):
        return unknown(str(block["not_measured"]))
    excluded = block.get("excluded")
    loop_bytes = (
        _number(excluded.get(ML_LOOP_EXCLUDED, 0.0)) if isinstance(excluded, Mapping) else None
    )
    return {
        **block,
        "loop_storage_bytes": loop_bytes,
        "tags_live": k,
        "label": STORAGE_LABEL,
    }


def _silver_gb(storage: Mapping[str, Any]) -> float | None:
    layers = storage.get("layers")
    silver = layers.get("silver") if isinstance(layers, Mapping) else None
    current = _number(silver.get("current_bytes")) if isinstance(silver, Mapping) else None
    return current / GIB if current else None


def _metadata_bytes(storage: Mapping[str, Any]) -> float | None:
    """Every object under every table's ``metadata/`` prefix, over bronze,
    silver and gold."""
    tables = storage.get("tables")
    if not isinstance(tables, Sequence):
        return None
    return _total(t.get("metadata_bytes") for t in tables if isinstance(t, Mapping))


def _system(
    k: int,
    stages: Mapping[str, Any],
    jobs: Sequence[Any],
    history_rows: Any,
    sources: Mapping[str, Any],
) -> dict[str, Any]:
    spark = _spark(stages, jobs)
    storage = _storage(sources, k)
    investigators = _source(sources, "investigators")
    maintenance = _source(sources, "maintenance")
    silver_gb = _silver_gb(storage)
    million_rows = (_number(history_rows) or 0.0) / 1e6
    return {
        "spark": spark,
        "normalised": {
            "business_seconds_per_mrow": _per(spark["business_seconds"], million_rows),
            "business_core_seconds_per_mrow": _per(spark["business_core_seconds"], million_rows),
            "metadata_bytes_per_gb": _per(_metadata_bytes(storage), silver_gb),
            "maintenance_s_per_gb": _per(_number(maintenance.get("maintenance_s")), silver_gb),
        },
        "investigators": investigators,
        "investigator_p50_s": investigator_p50(investigators),
        "storage": storage,
        "table_health": _source(sources, "table_health"),
        "maintenance": maintenance,
        "reproduce": _source(sources, "reproduce"),
        "platform": _source(sources, "platform"),
    }


def build_iteration(
    k: int,
    jobs: Iterable[Any],
    events: Sequence[Mapping[str, Any]],
    sources: Mapping[str, Any],
) -> dict[str, Any]:
    """The record of iteration *k* (``cycles[k - 1].loop``).

    *jobs*: the iteration's job records (``job_type``, ``success``,
    ``elapsed_seconds``, ``error_message``, and for the Spark stage figures
    ``cpu_seconds_requested``, ``executor_count``, ``input_size_gb``,
    ``output_size_gb``). *events*: its ``[loop]`` events. *sources*, what the CLI
    measured itself, all optional:

    - ``datagen_seconds``: the iteration's datagen time.
    - ``gates``: ``{status, seconds, reason}`` of the gates.
    - ``periods``: ``[{k, min_ts, max_ts}]`` of every iteration so far.
    - ``window``: ``{start, end}`` of the iteration.
    - ``history_table``: the silver transactions table the history size is read
      from (default ``silver.transactions``).
    - ``investigators``, ``maintenance``, ``storage``, ``table_health``,
      ``reproduce``, ``platform``: the records of the period close. Missing, or
      ``{"unknown": reason}``, they are recorded ``unknown``; a storage
      measurement that says ``not_measured`` is too. A reproduce read that was
      skipped (``{"skipped": reason}``) and a platform probe that is off
      (``{"absent": reason}``) are kept as they are.

    A value that was not measured is None, never a stand-in. The iteration
    fails when a stage did, with the first failing stage's reason; a source of
    the ``system`` block never fails it.
    """
    jobs = list(jobs)
    stages = _stages(jobs, events, sources)
    failing = [s for s in stages.values() if s["status"] == "fail"]
    table = sources.get("history_table") or "silver.transactions"
    history = [e for e in events if e["event"] == "tag" and e.get("table") == table]
    history_rows = history[-1].get("total_records") if history else None
    periods = sources.get("periods") or []
    months: dict[str, Any] | None = None
    if any(int(p["k"]) == k for p in periods):
        new = newly_complete(periods, k)
        months = {"new": new, "complete": complete_months(periods, k)}
        if not new:
            months["reason"] = NO_NEW_MONTH
    record = {
        "k": k,
        "months": months,
        "window": sources.get("window"),
        "history_rows": history_rows,
        "stages": stages,
        "status": "fail" if failing else "pass",
        "reason": failing[0]["reason"] if failing else None,
        "system": _system(k, stages, jobs, history_rows, sources),
    }
    business = _business(events, jobs)
    if business is not None:
        record["business"] = business
    return record


# -- the run's summary ------------------------------------------------------


def _dig(record: Mapping[str, Any], path: Sequence[str]) -> Any:
    value: Any = record
    for key in path:
        if not isinstance(value, Mapping):
            return None
        value = value.get(key)
    return value


def _slope(points: Sequence[tuple[int, float]]) -> float | None:
    """The least-squares slope per iteration, None for fewer than two points."""
    if len(points) < 2:
        return None
    n = len(points)
    mean_x = sum(x for x, _ in points) / n
    mean_y = sum(y for _, y in points) / n
    spread = sum((x - mean_x) ** 2 for x, _ in points)
    if not spread:
        return None
    return round(sum((x - mean_x) * (y - mean_y) for x, y in points) / spread, 6)


def _series_summary(points: Sequence[tuple[int, Any]]) -> dict[str, Any]:
    """One series: every iteration's value, and the trend read from the second
    iteration on, because the first carries the starting history. An iteration
    that measured nothing is None in the list and is left out of the trend."""
    later = [(k, n) for k, v in points if k >= 2 and (n := _number(v)) is not None]
    first = later[0][1] if later else None
    last = later[-1][1] if later else None
    growth = None
    if len(later) >= 2 and first:
        growth = round(last / first, 6)  # type: ignore[operator]
    return {
        "first": first,
        "last": last,
        "growth": growth,
        "slope": _slope(later),
        "per_iteration": [v for _, v in points],
    }


def loop_summary(iterations: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """``loop.summary``: the five headline series over the iteration records.

    Per series: ``per_iteration`` (the value of each iteration in order, None
    where it was not measured), ``first`` and ``last`` (of the second iteration
    on), ``growth`` (last over first, None when first is 0 or there is one
    point) and ``slope`` (least squares per iteration, over the same points).
    Secondary values stay in the iteration records."""
    if not iterations:
        return {}
    return {
        series: _series_summary([(int(rec["k"]), _dig(rec, path)) for rec in iterations])
        for series, path in HEADLINE_PATHS.items()
    }


def headline_value(metric_id: str, iterations: Sequence[Mapping[str, Any]]) -> Any:
    """The value of registry id *metric_id* for a run: its series' value at the
    last iteration, None when there is none or it was not measured. Raises
    ``KeyError`` for an id that is not a loop headline."""
    path = HEADLINE_PATHS[HEADLINE_IDS[metric_id]]
    return _dig(iterations[-1], path) if iterations else None


# -- the loop table -----------------------------------------------------------

_HEADLINE_COLUMNS = (
    ("iter", 4, ">"),
    ("month", 7, "<"),
    ("rows M", 6, ">"),
    ("s/Mrow", 6, ">"),
    ("biz s", 5, ">"),
    ("inv p50", 7, ">"),
    ("maint s/GB", 10, ">"),
    ("meta/GB", 8, ">"),
)
_BUSINESS_COLUMNS = (
    ("alerts", 6, ">"),
    ("ML", 2, ">"),
    ("escal", 5, ">"),
    ("pending", 7, ">"),
    ("model", 5, ">"),
)


def _human_bytes(value: float | None) -> str | None:
    if value is None:
        return None
    for unit in ("B", "KiB", "MiB", "GiB"):
        if value < 1000 or unit == "GiB":
            return f"{value:.0f} {unit}" if value >= 100 or unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    return None  # unreachable


def _fmt(value: Any, spec: str) -> str | None:
    return None if value is None else format(value, spec)


def _gold_job(cycle: Any) -> Any:
    return next((j for j in cycle.jobs if getattr(j, "job_type", "") == "gold-finalize"), None)


def alerts_by_rule(cycle: Any) -> dict[str, int]:
    """The alerts one iteration's gold-finalize raised, per rule; empty when
    it recorded none."""
    return dict(getattr(_gold_job(cycle), "alerts_by_rule", None) or {})


def _model_cell(loop: Mapping[str, Any]) -> str | None:
    """``v<k>`` when the iteration promoted a model, ``=`` when train kept
    production, None (``-``) when train did not decide."""
    model = (loop.get("business") or {}).get("model")
    if not isinstance(model, Mapping):
        return None
    return f"v{loop.get('k')}" if model.get("promoted") else "="


def _table_cells(cycle: Any) -> tuple[list[str | None], list[str | None]]:
    """The cells of one iteration's row: the headline columns, then the
    business ones. None prints as ``-``; ML is ``-`` for an iteration that
    raised no model alert."""
    loop = cycle.loop or {}
    system = loop.get("system") or {}
    norm = system.get("normalised") or {}
    spark = system.get("spark") or {}
    months = loop.get("months") or {}
    complete = months.get("complete") or []
    # The newest month in the data: the one after the last complete month.
    month = month_label(month_number(complete[-1]) + 1) if complete else None
    rows = loop.get("history_rows")
    headline = [
        str(loop.get("k")),
        month,
        _fmt(rows / 1e6 if rows else None, ".1f"),
        _fmt(norm.get("business_seconds_per_mrow"), ".1f"),
        _fmt(spark.get("business_seconds"), ".0f"),
        _fmt(system.get("investigator_p50_s"), ".2f"),
        _fmt(norm.get("maintenance_s_per_gb"), ".2f"),
        _human_bytes(norm.get("metadata_bytes_per_gb")),
    ]
    gold = _gold_job(cycle)
    by_rule = alerts_by_rule(cycle)
    tm_ops = getattr(gold, "tm_ops", None) or {}
    escalated = (tm_ops.get("funnel") or {}).get("escalated")
    dispositions = tm_ops.get("alerts_by_disposition")
    pending = dispositions.get("pending_l1", 0) if isinstance(dispositions, dict) else None
    business = [
        _fmt(sum(by_rule.values()) if by_rule else None, "d"),
        _fmt(by_rule.get(ML_RULE), "d"),
        _fmt(escalated, "d"),
        _fmt(pending, "d"),
        _model_cell(loop),
    ]
    return headline, business


def loop_table_lines(cycles: Sequence[Any]) -> list[str]:
    """The loop table, one line per iteration after the header: the headline
    columns, a bar, then the business ones. A column the run did not measure,
    or a stage that did not run in that iteration, prints ``-``."""

    def line(headline: Sequence[str | None], business: Sequence[str | None]) -> str:
        def cells(columns: Sequence[tuple[str, int, str]], values: Sequence[str | None]) -> str:
            return "  ".join(
                format("-" if value is None else value, f"{align}{width}")
                for (_, width, align), value in zip(columns, values, strict=True)
            )

        return f"{cells(_HEADLINE_COLUMNS, headline)} | {cells(_BUSINESS_COLUMNS, business)}"

    head = line([c[0] for c in _HEADLINE_COLUMNS], [c[0] for c in _BUSINESS_COLUMNS])
    return [head, *(line(*_table_cells(c)) for c in cycles if getattr(c, "loop", None))]


def loop_table_rows(cycles: Sequence[Any]) -> tuple[list[str], list[list[str]], int]:
    """The loop table as cells: the column names, one row per iteration and
    how many leading columns are headline ones (the rest are business). A
    value that was not measured is ``-``."""
    names = [c[0] for c in (*_HEADLINE_COLUMNS, *_BUSINESS_COLUMNS)]
    rows = []
    for cycle in cycles:
        if getattr(cycle, "loop", None):
            headline, business = _table_cells(cycle)
            rows.append(["-" if v is None else v for v in (*headline, *business)])
    return names, rows, len(_HEADLINE_COLUMNS)
