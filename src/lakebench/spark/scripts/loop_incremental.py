"""The incremental detection engine, carried across the drivers of a loop run.

``incremental_detection.IncrementalDetection`` keeps each rule's state for the
ticks of one continuous driver. A loop run starts a new driver every iteration,
so this subclass reloads that state from the manifest the previous iteration
sealed and describes its own for the next one (``restore`` and ``snapshot``).
It also fits the engine to what loop gold needs from it:

- Alerts leave the engine under the current run id. The state frames keep the
  run ids of the iterations that wrote them.
- A state file is deleted only when this iteration wrote it. The files an
  earlier iteration sealed stay until the loop ends, so a retried iteration
  can load them again.
- W4 runs over all of silver, as the batch stage runs it, whatever frame the
  driver hands the incremental rules.
- The sanctions rescreen runs only when the new months hold a list version's
  publication date, and its alerts so far are state of their own. The engine
  writes the screen's alerts by span, so the rescreen alerts dated on a
  publication day are added to the spans a pass rewrites.
"""

from __future__ import annotations

import json
import time
import uuid

from incremental_detection import IncrementalDetection, _alert_columns, _disjoint_spans, _in, _us
from loop_gold_financial import (
    PROPAGATION,
    SCREEN,
    day_spans,
    decode_parts,
    encode_parts,
    rescreen_publications,
)
from pyspark import StorageLevel
from pyspark.sql.functions import col, lit

RESCREEN_TYPE = "sanctions_rescreen"


def publication_days(spark):
    """The dates (days since the epoch) on which the corpus watchlist publishes a
    sanctions list version after the first."""
    from detection_rules import _watchlist_path
    from pyspark.sql import functions as F

    published = (
        spark.read.parquet(_watchlist_path())
        .where((F.col("list_type") == F.lit("sanctions")) & (F.col("list_version") > F.lit(1)))
        .select(
            F.datediff(F.col("version_published_date"), F.lit("1970-01-01").cast("date")).alias("d")
        )
        .distinct()
        .collect()
    )
    return sorted(int(r["d"]) for r in published)


class LoopIncremental(IncrementalDetection):
    """``root``: where this iteration writes state. ``txns``: the sealed silver
    transactions, for the rules that read all of it."""

    def __init__(self, spark, root, run_id, txns):
        super().__init__(spark, root)
        self.run_id = run_id
        self.txns = txns
        # (end of the previous iteration's silver or None, end of this one's).
        self.window: tuple = (None, 0)
        # The publication days this pass rescreened, and whether it rescreened
        # every publication so far.
        self.due: tuple = ()
        self.rescreen_full = False
        # The rescreen alerts so far: {"frame", "path", "schema"}; the pass's
        # own become current when its rule commits.
        self.rescreen: dict | None = None
        self.staged_rescreen: dict | None = None

    def set_window(self, previous_hi, hi):
        self.window = (previous_hi, hi)

    # -- state across drivers -------------------------------------------------

    def restore(self, manifest) -> None:
        """Load the state a sealed manifest names."""
        from pyspark.sql.types import StructType

        for rule_id, frames in manifest["rules"].items():
            state, parts = {}, {}
            for name, frame in frames.items():
                schema = StructType.fromJson(json.loads(frame["schema"]))
                held = decode_parts(frame["parts"])
                parts[name] = held
                state[name] = (
                    self.spark.read.schema(schema).parquet(*sorted(held.values()))
                    if held
                    else self.spark.createDataFrame([], schema)
                )
            self.state[rule_id] = state
            self.parts[rule_id] = parts
        held = manifest.get("rescreen")
        # The rescreen alerts stand with the screen's own state: a screen that
        # has none is detected from scratch, rescreen included.
        if held is not None and SCREEN in self.state:
            schema = StructType.fromJson(json.loads(held["schema"]))
            self.rescreen = {
                "frame": self.spark.read.schema(schema).parquet(held["path"]),
                "path": held["path"],
                "schema": held["schema"],
            }

    def snapshot(self) -> dict:
        """What the next iteration needs of every rule that committed: its frames'
        schemas and part paths."""
        rules = {}
        for rule_id, frames in self.state.items():
            if rule_id in self.dirty:
                continue
            held = self.parts.get(rule_id, {})
            rules[rule_id] = {
                name: {"schema": frame.schema.json(), "parts": encode_parts(held.get(name, {}))}
                for name, frame in frames.items()
            }
        return rules

    def rescreen_entry(self):
        if self.rescreen is None or SCREEN in self.dirty or SCREEN not in self.state:
            return None
        return {"path": self.rescreen["path"], "schema": self.rescreen["schema"]}

    def _delete(self, path: str) -> None:
        if path.startswith(self.root + "/"):
            super()._delete(path)

    # -- the rules ---------------------------------------------------------------

    def read_span_union(self, rule_ids, params_of):
        return super().read_span_union([r for r in rule_ids if r != PROPAGATION], params_of)

    def rule(self, rule_id, fn):
        if rule_id == PROPAGATION:
            return self._whole_history(rule_id, fn)
        inner = super().rule(rule_id, fn)

        def run(frame, **params):
            alerts = inner(frame, **params)
            if rule_id == SCREEN:
                held = self._rescreen(fn, params)
                if held is not None:
                    alerts = alerts.unionByName(held)
            return alerts.withColumn("run_id", lit(self.run_id))

        return run

    def _whole_history(self, rule_id, fn):
        def run(_frame, **params):
            started = time.time()
            alerts = fn(self.txns, **params).persist(StorageLevel.MEMORY_AND_DISK)
            alerts.count()
            self.last[rule_id] = {"mode": "full", "s": round(time.time() - started, 1)}
            return alerts

        return run

    def _rescreen(self, fn, params):
        """The rescreen alerts so far, with those of the publications this pass
        owns added (the screen over all of silver, kept to the rescreen alerts
        dated on those days). None while there are none."""
        previous_hi, hi = self.window
        # A screen with no state is detected from the start, so is its rescreen.
        self.rescreen_full = SCREEN not in self.state or previous_hi is None
        due = rescreen_publications(
            publication_days(self.spark), None if self.rescreen_full else previous_hi, hi
        )
        self.due = tuple(due)
        held = self.rescreen
        if due:
            keep = {k: v for k, v in params.items() if k in ("silver_entities", "run_id")}
            found = _alert_columns(
                fn(self.txns, rescreen=True, **keep).filter(
                    (col("alert_type") == lit(RESCREEN_TYPE))
                    & _in(_us(col("alert_ts")), day_spans(due))
                )
            )
            frame = found if held is None else held["frame"].unionByName(found)
            schema = frame.schema
            path = f"{self.root}/{SCREEN}/rescreen-{uuid.uuid4().hex[:12]}"
            self.staged_paths.setdefault(SCREEN, []).append(path)
            frame.write.mode("overwrite").parquet(path)
            held = {
                "frame": self.spark.read.schema(schema).parquet(path),
                "path": path,
                "schema": schema.json(),
            }
        self.staged_rescreen = held
        return None if held is None else held["frame"]

    def write_spans(self, rule_id):
        spans = super().write_spans(rule_id)
        if spans is None or rule_id != SCREEN or not self.due:
            return spans
        return _disjoint_spans(tuple(spans) + day_spans(self.due))

    def committed(self, rule_id: str) -> None:
        super().committed(rule_id)
        if rule_id == SCREEN:
            self.rescreen = self.staged_rescreen
            self.staged_rescreen = None

    def failed(self, rule_id: str, drop_state: bool = False) -> None:
        super().failed(rule_id, drop_state)
        if rule_id == SCREEN:
            self.staged_rescreen = None
            if drop_state:
                self.rescreen = None
