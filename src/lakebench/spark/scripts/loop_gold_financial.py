"""Loop gold (financial): detect what an iteration's new month can change, carry the rest.

A loop run repeats the AML pipeline over a corpus that grows by about a month
each iteration. The batch gold stage detects every rule over all of silver, so
each iteration would cost more than the one before. This stage writes what the
batch stage writes (gold.alerts, detection_status, the dashboards, the
operations layer and the alert-set line) and detects incrementally only the
rules whose alerts are local in event time:

  W2, W3, W17          alerts equal a full pass over the same silver, while no
                       path cap binds
  W5 screen, W6        one alert per originator, beneficiary and list entry in
                       each 30-day window (the continuous case grain)
  W5 rescreen          computed in the iteration whose new months hold a list
                       version's publication date, over all of silver; its
                       alerts are dated at the publication, so later
                       iterations carry them
  W1, W4, W7, W8       all of silver, every iteration, as the batch stage does
  ML1_model            as the batch stage does (LB_LOOP_ML_ALERTS)

The cut is the event-time days of the rows the iteration's silver stage wrote
(its stream id and batch id), taken from silver itself. Loop months are
complete and sealed, so nothing late is carried.

Run ids. Every stage of iteration k runs as ``<run>-c<k>`` and the rules driver
deletes the alerts of other run ids. Before it runs, the alerts the previous
iteration left for the incremental rules take the current run id in one UPDATE,
so the driver rewrites only the spans the engine names and every reader of the
current run id sees the whole set.

State. Each iteration is a new driver. The engine's state (each rule's frames,
as Parquet parts) and the rescreen alerts so far stay under
``<gold>/_ml_loop/scratch/<run>/gold/c<k>/``, with a manifest written last that
names every file and says the iteration is sealed. Iteration 1 detects every
rule over all of silver. A later iteration reads the manifest of the one before
and refuses to run when it is missing or does not describe that iteration of
this run. The prefix is deleted with the run's other scratch files when the
loop ends. A rule that did not commit leaves no state, so the next iteration
detects it over all of silver.

Environment: the stage run id ``LB_RUN_ID`` (``<run>-c<k>``) and ``LB_GOLD_URI``,
which every pipeline stage has, and ``LB_LOOP_ML_ALERTS`` with its companions
when the iteration scored a month.
"""

from __future__ import annotations

import json
import re
import time

from common import _hadoop_fs, env, iceberg_table_stats, log, log_job_metrics, one_line
from loop_common import LOOP_ROOT, check
from loop_silver_financial import stream_id

DAY_US = 86_400_000_000

#: Bumped when the manifest's shape changes, so a manifest of another shape is refused.
STATE_VERSION = 1
MANIFEST = "manifest.json"

SCREEN = "W5_sanctions_match"
PEP = "W6_pep_counterparty"
STRUCTURING = "W2_structuring"
ROUND_TRIP = "W3_round_tripping"
LAYERING = "W17_layering_chain"
PROPAGATION = "W4_risk_propagation"

#: The rules the engine detects incrementally in a loop. W4 stays out: its batch
#: alert is one per entity over all its history.
INCREMENTAL_RULES = (SCREEN, PEP, STRUCTURING, ROUND_TRIP, LAYERING)

#: The rules whose alerts outside the spans a pass rewrites stand from the
#: previous iteration, so they take the current run id. W2 is rewritten whole.
CARRIED_RULES = (SCREEN, PEP, ROUND_TRIP, LAYERING)

_STAGE_RUN = re.compile(r"^(?P<run>.+)-c(?P<k>[1-9][0-9]*)$")


def rule_overrides():
    """The parameters loop gold sets on top of the rules' defaults: the screens
    cut their cases into windows as the continuous run does, and the sanctions
    rescreen is a separate pass."""
    from detection_rules import SCREEN_CASE_WINDOW_DAYS

    return {
        SCREEN: {"rescreen": False, "case_window_days": SCREEN_CASE_WINDOW_DAYS},
        PEP: {"case_window_days": SCREEN_CASE_WINDOW_DAYS},
    }


# -- where the iteration is and where its state lives -------------------------


def split_run_id(stage_run_id):
    """``(run, k)`` of the ``<run>-c<k>`` run id of an iteration's stages."""
    match = _STAGE_RUN.match(stage_run_id or "")
    check(
        match is not None,
        f"loop gold needs the run id of an iteration (<run>-c<k>), got {stage_run_id!r}",
    )
    assert match is not None
    return match["run"], int(match["k"])


def state_root(gold_uri, run):
    """The prefix under the gold bucket that holds the run's gold state."""
    return f"{gold_uri.rstrip('/')}/{LOOP_ROOT}/scratch/{run}/gold"


def iteration_dir(root, k):
    return f"{root}/c{int(k)}"


def manifest_path(root, k):
    return f"{iteration_dir(root, k)}/{MANIFEST}"


# -- the manifest ---------------------------------------------------------------


def encode_parts(parts):
    """A frame's ``{part: path}`` as a list of pairs a manifest holds; a part
    is a number, or None for a frame stored whole."""
    return [[k, v] for k, v in sorted(parts.items(), key=lambda kv: (kv[0] is None, kv[0] or 0))]


def decode_parts(pairs):
    return {None if k is None else int(k): v for k, v in pairs}


def build_manifest(run, k, hi_us, rules, rescreen):
    """The manifest text of sealed iteration *k*: ``rules`` is
    ``{rule: {frame: {"schema": json, "parts": pairs}}}``, ``rescreen`` the
    rescreen alerts so far (``{"path", "schema"}``) or None, and ``hi_us`` the
    exclusive end, in epoch microseconds, of the event time silver held."""
    return json.dumps(
        {
            "version": STATE_VERSION,
            "sealed": True,
            "run": run,
            "iteration": int(k),
            "hi_us": int(hi_us),
            "rules": rules,
            "rescreen": rescreen,
        },
        sort_keys=True,
    )


def parse_manifest(text, run, k):
    """The manifest of iteration *k* of *run*, refusing a missing one (None), one
    that is not JSON, and one that is unsealed, of another shape, run or
    iteration."""
    where = f"gold state of iteration {k} of run {run}"
    check(text is not None, f"{where} is missing: no manifest was written")
    try:
        manifest = json.loads(text)
    except ValueError:
        manifest = None
    check(isinstance(manifest, dict), f"{where} is not readable: the manifest is not JSON")
    assert isinstance(manifest, dict)
    check(manifest.get("sealed") is True, f"{where} is not sealed")
    check(
        manifest.get("version") == STATE_VERSION,
        f"{where} has version {manifest.get('version')}, this stage reads {STATE_VERSION}",
    )
    check(
        manifest.get("run") == run and manifest.get("iteration") == int(k),
        f"{where} names run {manifest.get('run')} iteration {manifest.get('iteration')}",
    )
    check(
        isinstance(manifest.get("hi_us"), int) and isinstance(manifest.get("rules"), dict),
        f"{where} is incomplete",
    )
    return manifest


# -- the cut and the rescreen ---------------------------------------------------


def day_spans(days):
    """The event-time spans (epoch microseconds, end exclusive) of whole *days*
    given as days since the epoch."""
    return tuple((int(d) * DAY_US, (int(d) + 1) * DAY_US) for d in days)


def window_hi(days, previous_hi):
    """The exclusive end of the event time silver holds once the iteration that
    wrote the rows on *days* is in: the end of the newest day, never earlier
    than *previous_hi* (None for the first iteration)."""
    hi = (max(days) + 1) * DAY_US
    return hi if previous_hi is None else max(hi, int(previous_hi))


def rescreen_publications(published, previous_hi, hi):
    """The publication dates (days since the epoch) of *published* that the
    iteration whose silver ends at *hi* rescreens: those from the end of the
    previous iteration's silver up to *hi*. Each date belongs to exactly one
    iteration, and none before the first (``previous_hi`` None) is left out."""
    low = None if previous_hi is None else int(previous_hi)
    return sorted(
        {int(d) for d in published if (low is None or d * DAY_US >= low) and d * DAY_US < hi}
    )


# -- the log ----------------------------------------------------------------------


def _iso(us):
    import datetime as dt

    return dt.datetime.fromtimestamp(us / 1e6, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def bounds_line(rule_id, last):
    """One incremental rule's pass for the log: its mode (full over all of
    silver, or incremental over the bounds read) and its seconds. *last* is the
    engine's record of the pass, None when nothing ran."""
    head = f"[loop-gold] {rule_id}:"
    if not last:
        return f"{head} mode=unchanged"
    if last.get("mode") == "full":
        return f"{head} mode=full read=all s={last.get('s')}"
    read = last.get("read") or ()
    low = _iso(min(lo for lo, _ in read)) if read else "none"
    high = _iso(max(hi for _, hi in read)) if read else "none"
    return (
        f"{head} mode=incremental from={_iso(last['from_us'])} read={low}..{high} "
        f"spans={last.get('spans')} read_days={last.get('read_days', 0.0):.1f} s={last.get('s')}"
    )


def rescreen_line(due, full):
    """The sanctions rescreen's pass for the log."""
    head = f"[loop-gold] {SCREEN} rescreen:"
    if not due:
        return f"{head} mode=carried publications=none"
    mode = "full" if full else "incremental"
    return f"{head} mode={mode} publications={','.join(_iso(d * DAY_US)[:10] for d in due)}"


# -- the stage ---------------------------------------------------------------------


class HadoopFiles:
    """Small files on the run's file system, through the session's Hadoop file system."""

    def __init__(self, spark):
        self.spark = spark

    def exists(self, path):
        fs, p = _hadoop_fs(self.spark, path)
        return bool(fs.exists(p))

    def read(self, path):
        return self.spark.read.text(path, wholetext=True).first()[0]

    def write(self, path, text):
        fs, p = _hadoop_fs(self.spark, path)
        out = fs.create(p, True)
        try:
            out.write(bytearray(text.encode("utf-8")))
        finally:
            out.close()


def previous_manifest(files, root, run, k):
    """The sealed manifest of iteration k - 1, or None for the first iteration.
    Refuses before anything is written when the history is not there."""
    if k == 1:
        return None
    path = manifest_path(root, k - 1)
    text = files.read(path) if files.exists(path) else None
    return parse_manifest(text, run, k - 1)


def new_days(txns, sid, k):
    """The days (since the epoch, UTC) that hold the rows iteration *k* of
    stream *sid* wrote to silver."""
    from pyspark.sql import functions as F

    day = F.floor(F.unix_micros(F.col("txn_timestamp")) / F.lit(DAY_US)).cast("long")
    rows = (
        txns.where((F.col("_stream_id") == F.lit(sid)) & (F.col("_batch_id") == F.lit(int(k))))
        .select(day.alias("d"))
        .distinct()
        .collect()
    )
    return sorted(int(r["d"]) for r in rows if r["d"] is not None)


def new_engine(spark, root, run_id, txns):
    """The incremental engine for this iteration's pass."""
    from loop_incremental import LoopIncremental

    return LoopIncremental(spark, root, run_id, txns)


def carry_forward(spark, table, run_id, previous):
    """Give the alerts the previous iteration left for the incremental rules
    the current run id, in one commit."""
    rules = ", ".join(f"'{r}'" for r in CARRIED_RULES)
    spark.sql(
        f"UPDATE {table} SET run_id = '{run_id}' "
        f"WHERE run_id = '{previous}' AND rule_id IN ({rules})"
    )
    log(f"[loop-gold] carried {previous} alerts of {', '.join(CARRIED_RULES)} to {run_id}")


def main():
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("lb-gold-finalize-financial").getOrCreate()
    # UTC pin, as the batch stage: a day boundary is in UTC whichever executor
    # computes it.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    start = time.time()

    import gold_finalize_financial as gf
    from common import (
        _delete_uri,
        ensure_alert_columns,
        ensure_namespaces_for_ddl,
        ensure_partition_transform,
    )
    from detection_rules import ALERT_COLUMNS, RULE_TARGET_TYPOLOGY, cleanup_w1_checkpoints
    from incremental_detection import FULL, merge_spans

    run_id = gf.RUN_ID
    run, k = split_run_id(run_id)
    sid = stream_id(run)
    root = state_root(env("LB_GOLD_URI"), run)
    files = HadoopFiles(spark)

    log("=" * 60)
    log("Loop gold (financial)")
    log(f"Run ID: {run_id}")
    log(f"Session TZ: {spark.conf.get('spark.sql.session.timeZone')}")
    log("=" * 60)

    # The previous iteration's state, before any table is touched.
    previous = previous_manifest(files, root, run, k)
    # This iteration's own state starts empty: a retried iteration drops what the
    # failed attempt wrote, and the first one drops an earlier attempt of the run.
    _delete_uri(spark, root if k == 1 else iteration_dir(root, k), "loop-gold")

    ensure_namespaces_for_ddl(
        spark, gf.CATALOG, (gf.DDL_ALERTS, gf.DDL_RISK, gf.DDL_CLUSTERS, gf.DDL_DASH, gf.DDL_STATUS)
    )
    for name, ddl in (
        ("alerts", gf.DDL_ALERTS),
        ("risk_scores", gf.DDL_RISK),
        ("entity_clusters", gf.DDL_CLUSTERS),
        ("daily_dashboards", gf.DDL_DASH),
        ("detection_status", gf.DDL_STATUS),
    ):
        spark.sql(ddl)
        log(f"Bootstrapped gold.{name}")
    alerts_table = f"{gf.CATALOG}.{gf.GOLD_ALERTS}"
    ensure_alert_columns(spark, alerts_table, ALERT_COLUMNS)
    ensure_partition_transform(spark, alerts_table, "days(alert_ts)", "months(alert_ts)")

    txns = gf._sealed_txns(spark, gf.SILVER_TXNS)
    days = new_days(txns, sid, k)
    check(days, f"silver holds no rows of iteration {k} under stream {sid}")
    previous_hi = None if previous is None else previous["hi_us"]
    hi_us = window_hi(days, previous_hi)
    cut = FULL if k == 1 else merge_spans(day_spans(days))
    cut_text = "all of silver" if cut == FULL else f"{len(cut)} span(s)"
    log(
        f"[loop-gold] iteration {k}: new rows on {len(days)} day(s) "
        f"{_iso(days[0] * DAY_US)[:10]}..{_iso(days[-1] * DAY_US)[:10]}, "
        f"silver ends {_iso(hi_us)}, cut {cut_text}"
    )

    baseline = gf.build_baseline_dashboards(txns, run_id)
    spark.sql(f"DELETE FROM {gf.CATALOG}.{gf.GOLD_DASH} WHERE rule_id = 'baseline'")
    baseline.writeTo(f"{gf.CATALOG}.{gf.GOLD_DASH}").append()
    log(f"Wrote {gf.GOLD_DASH} baseline rows")

    inc = new_engine(spark, f"{iteration_dir(root, k)}/state", run_id, txns)
    if previous is not None:
        # Pending first: a stage that dies between the carry and the rules'
        # own pending write must not leave the previous run's status standing
        # over alerts that now carry this run id.
        gf._write_detection_status(
            spark,
            [
                (rule, "pending", None, RULE_TARGET_TYPOLOGY.get(rule), None)
                for rule in gf.DEFAULT_DETECTION_RULES
            ],
            run_id,
        )
        carry_forward(spark, alerts_table, run_id, f"{run}-c{k - 1}")
        inc.restore(previous)
    inc.set_window(previous_hi, hi_us)
    inc.begin_tick(cut, INCREMENTAL_RULES)

    try:
        gf.run_detection_rules(
            spark,
            txns,
            run_id,
            profile_stages=True,
            incremental=inc,
            rule_overrides=rule_overrides(),
        )
    finally:
        cleanup_w1_checkpoints(spark)
    for rule_id in INCREMENTAL_RULES:
        log(bounds_line(rule_id, inc.last.get(rule_id)))
    log(rescreen_line(inc.due, inc.rescreen_full))

    gf._write_loop_ml_alerts(spark, txns)

    from tm_operations import run_tm_operations

    run_tm_operations(spark, txns, run_id)

    log(gf.alert_set_line(spark, run_id))

    # Sealed last: a manifest names only state whose alerts are written.
    files.write(
        manifest_path(root, k),
        build_manifest(run, k, hi_us, inc.snapshot(), inc.rescreen_entry()),
    )
    log(f"[loop-gold] gold state of iteration {k} sealed")

    elapsed = time.time() - start
    log("=" * 60)
    log(f"Gold finalize complete in {elapsed:.1f}s")
    log("=" * 60)
    silver_rows, silver_gb = iceberg_table_stats(spark, f"{gf.CATALOG}.{gf.SILVER_TXNS}")
    try:
        run_alerts = spark.table(alerts_table).where(f"run_id = '{run_id}'").count()
    except Exception as e:  # noqa: BLE001
        log(f"[metrics] alert count unavailable: {one_line(e)}")
        run_alerts = 0
    log_job_metrics(
        "gold-finalize",
        input_size_gb=silver_gb,
        input_rows=silver_rows,
        output_rows=run_alerts,
        elapsed_seconds=elapsed,
    )


if __name__ == "__main__":
    main()
