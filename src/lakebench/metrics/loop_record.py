"""The loop's per-iteration record, built from what the iteration measured.

Loop apps print ``[loop] <json>`` lines in the driver log (``spark/scripts/
loop_common.emit``). This module parses them and builds the iteration's record
(``cycles[k].loop``) from those events, the iteration's job records and what the
CLI measured itself. It is pure Python: no cluster, no Spark.

Months are measured, not assumed. ``loop-tag`` reports the first and last
transaction time of silver at each iteration; the months between them are the
complete ones, and the month the newest transaction falls in is partial. A
stage that was not built is absent from ``stages``, never null.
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
LOOP_EVENTS = ("tag", "period", "skip")

#: The first month a customer is scored in: months 0 to 13 only feed the
#: features of later months.
BURN_IN_MONTHS = 14

#: Stage name and load class of each job a loop iteration runs, by job type.
#: Business work is what a bank does; measurement work only exists to measure.
JOB_STAGES: dict[str, tuple[str, str]] = {
    "bronze-verify": ("bronze-verify", "business"),
    "silver-build": ("silver-build", "business"),
    "gold-finalize": ("gold-finalize", "business"),
    "loop-tag": ("tag", "business"),
}

#: Stages in the order an iteration runs them, with their load class. ``datagen``
#: and ``gates`` are not Spark jobs of their own: the CLI times them.
STAGE_ORDER: dict[str, str] = {
    "datagen": "business",
    "bronze-verify": "business",
    "silver-build": "business",
    "gold-finalize": "business",
    "gates": "measurement",
    "tag": "business",
}

NO_NEW_MONTH = "no new complete month"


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


def build_iteration(
    k: int,
    jobs: Iterable[Any],
    events: Sequence[Mapping[str, Any]],
    sources: Mapping[str, Any],
) -> dict[str, Any]:
    """The record of iteration *k* (``cycles[k - 1].loop``).

    *jobs*: the iteration's job records (``job_type``, ``success``,
    ``elapsed_seconds``, ``error_message``). *events*: its ``[loop]`` events.
    *sources*, what the CLI measured itself, all optional:

    - ``datagen_seconds``: the iteration's datagen time.
    - ``gates``: ``{status, seconds, reason}`` of the gates.
    - ``periods``: ``[{k, min_ts, max_ts}]`` of every iteration so far.
    - ``window``: ``{start, end}`` of the iteration.
    - ``history_table``: the silver transactions table the history size is read
      from (default ``silver.transactions``).

    A value that was not measured is None, never a stand-in. The iteration
    fails when a stage did, with the first failing stage's reason.
    """
    stages = _stages(jobs, events, sources)
    failing = [s for s in stages.values() if s["status"] == "fail"]
    table = sources.get("history_table") or "silver.transactions"
    history = [e for e in events if e["event"] == "tag" and e.get("table") == table]
    periods = sources.get("periods") or []
    months: dict[str, Any] | None = None
    if any(int(p["k"]) == k for p in periods):
        new = newly_complete(periods, k)
        months = {"new": new, "complete": complete_months(periods, k)}
        if not new:
            months["reason"] = NO_NEW_MONTH
    return {
        "k": k,
        "months": months,
        "window": sources.get("window"),
        "history_rows": history[-1].get("total_records") if history else None,
        "stages": stages,
        "status": "fail" if failing else "pass",
        "reason": failing[0]["reason"] if failing else None,
    }
