"""The alerts the loop's model raises, written into gold.alerts by gold-finalize.

A model alert goes to a customer no rule alerted in the month, so it adds work
the rules would never have sent to an analyst. Gold-finalize calls
:func:`write_ml_alerts` after the rules have run and before the operations
layer reads the alerts, so "no rule alerted" is judged on this run's fresh rule
alerts.

For each iteration up to the current one that has scores, and each month it
scored, the candidates are the scored customers that have no rule alert in the
month (an alert whose ``alert_ts`` falls in it) and made at least one payment
in it as originator. ``n`` of them are alerted: ``n`` is the loop's
``ml_alerts.share_of_rule_alerts`` of the month's rule alerts, rounded half up,
taken by score (highest first) and then by a hash of the seed, the customer and
the month, so the same alerts come out whatever the partitioning. An alert's
related payments are the customer's payments in the month, first
``RELATED_LIMIT`` by time and ``uetr``, and its ``alert_ts`` is the customer's
last payment in the month.

Every earlier month is derived again each iteration, because the rules' alerts
are: the delete of other runs' alerts in ``run_detection_rules`` would
otherwise withdraw them. If an earlier month's rule alerts changed, so does
the set of ML alerts for that month, and the operations layer carries the
difference as it does for any alert.

The module imports pyspark only inside functions, so the pure helpers can be
used and tested without it.
"""

import math
import time

from loop_common import catalog, check, pipeline_table

ML_RULE = "ML1_model"
ML_MODEL_ID = "lb-loop-gbt"
ML_ALERT_TYPE = "ml_score"
ML_REASON_CODE = "ML_SCORE"
ML_NARRATIVE = "ML model score in the top share of unalerted customers"
ML_PRIORITY = "MEDIUM"
ML_STATUS = "OPEN"

#: Related payments one alert carries, as the rules cap theirs.
RELATED_LIMIT = 1000

DEFAULT_SHARE = 0.03
DEFAULT_SEED = 7


def alert_count(share, rule_alerts):
    """How many ML alerts a month with *rule_alerts* rule alerts gets:
    *share* of them, rounded half up."""
    return int(math.floor(float(share) * int(rule_alerts) + 0.5))


def settings(cfg):
    """``(share, seed)`` from the loop config *cfg* (the parsed
    ``LB_LOOP_CONFIG_JSON``), with the defaults for a key it does not carry."""
    cfg = cfg or {}
    share = (cfg.get("ml_alerts") or {}).get("share_of_rule_alerts", DEFAULT_SHARE)
    return float(share), int(cfg.get("seed", DEFAULT_SEED))


def month_bounds(month):
    """``(start, end)`` of a ``YYYY-MM`` month as ``YYYY-MM-01`` dates, the end
    being the first day of the next month."""
    year, mon = int(month[:4]), int(month[5:7])
    nxt = (year + mon // 12, mon % 12 + 1)
    return f"{year:04d}-{mon:02d}-01", f"{nxt[0]:04d}-{nxt[1]:02d}-01"


def alert_expressions(score, model_version, entity_id, alert_ts, related, run_id):
    """The Column of every gold.alerts column an ML alert sets, by name. The
    caller passes the columns that vary per alert; the rest are the same for
    every ML alert."""
    from detection_rules import RULE_VERSION
    from pyspark.sql import functions as F

    return {
        "alert_id": F.expr("uuid()"),
        "rule_id": F.lit(ML_RULE),
        "rule_version": F.lit(RULE_VERSION),
        "model_id": F.lit(ML_MODEL_ID),
        "model_version": model_version,
        "entity_id": entity_id.cast("bigint"),
        "related_txn_ids": related.cast("array<string>"),
        "related_entity_ids": F.lit(None).cast("array<bigint>"),
        "alert_ts": alert_ts.cast("timestamp"),
        "alert_score": score.cast("double"),
        "priority": F.lit(ML_PRIORITY),
        "status": F.lit(ML_STATUS),
        "disposition": F.lit(None).cast("string"),
        "alert_type": F.lit(ML_ALERT_TYPE),
        "run_id": F.lit(run_id),
        "narrative": F.lit(ML_NARRATIVE),
        "evidence": F.create_map(
            F.lit("rule"),
            F.lit(ML_RULE),
            F.lit("model_version"),
            model_version,
            F.lit("score"),
            score.cast("string"),
        ),
        "detected_ts": F.current_timestamp(),
        "reason_codes": F.array(F.lit(ML_REASON_CODE)),
    }


def alert_frame(df, run_id):
    """*df* (``score``, ``model_version``, ``entity_id``, ``alert_ts``,
    ``related``) as rows of gold.alerts, built by walking ``ALERT_COLUMNS`` so
    the columns are the table's in its order. A column the builder does not set
    fails here, loudly: a column added to the table needs a value for ML
    alerts too."""
    from detection_rules import ALERT_COLUMNS
    from pyspark.sql import functions as F

    exprs = alert_expressions(
        F.col("score"),
        F.col("model_version"),
        F.col("entity_id"),
        F.col("alert_ts"),
        F.col("related"),
        run_id,
    )
    unset = [name for name, _, _ in ALERT_COLUMNS if name not in exprs]
    check(not unset, f"ML alerts set no value for gold.alerts columns {unset}")
    return df.select(*[exprs[name].alias(name) for name, _, _ in ALERT_COLUMNS])


def _pinned(spark, table):
    """*table* at its current snapshot, so a write that deletes from it does
    not change what a frame built on it reads."""
    rows = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").collect()
    if not rows or rows[0]["snapshot_id"] is None:
        return spark.table(table)
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(rows[0]['snapshot_id'])}")


def month_alerts(spark, txns, scores, rule_alerted, month, n, seed, run_id):
    """The ML alerts of one month: *n* of the customers in *scores* (that
    month's rows) that have a payment in the month and no entry in
    *rule_alerted*, as a frame of gold.alerts rows."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    start, end = month_bounds(month)
    payments = txns.where(
        (F.col("txn_timestamp") >= F.to_timestamp(F.lit(start)))
        & (F.col("txn_timestamp") < F.to_timestamp(F.lit(end)))
    ).select(F.col("originator_id").alias("entity_id"), "uetr", "txn_timestamp")
    candidates = (
        scores.join(payments.select("entity_id").distinct(), "entity_id", "left_semi")
        .join(rule_alerted, "entity_id", "left_anti")
        .select("entity_id", "score", "model_version")
    )
    chosen = candidates.orderBy(
        F.col("score").desc(),
        F.xxhash64(F.lit(seed), F.col("entity_id"), F.lit(month)),
        "entity_id",
    ).limit(n)
    order = Window.partitionBy("entity_id").orderBy("txn_timestamp", "uetr")
    mine = payments.join(chosen.select("entity_id"), "entity_id").withColumn(
        "_rank", F.row_number().over(order)
    )
    per_customer = mine.groupBy("entity_id").agg(
        F.max("txn_timestamp").alias("alert_ts"),
        F.sort_array(
            F.collect_list(F.when(F.col("_rank") <= RELATED_LIMIT, F.struct("_rank", "uetr")))
        ).alias("_first"),
    )
    rows = chosen.join(per_customer, "entity_id").select(
        "entity_id",
        "score",
        "model_version",
        "alert_ts",
        F.transform("_first", lambda x: x["uetr"]).alias("related"),
    )
    return alert_frame(rows, run_id)


def write_ml_alerts(spark, txns, table, run_id, base_run_id, k, cfg, write_fn):
    """Write the ML alerts of every iteration up to *k* into gold.alerts and
    record them in gold.detection_status; returns how many.

    *txns*: the sealed transactions gold-finalize holds. *table*: the scores
    table, ``namespace.table`` (``loops.ml_scores``). *run_id*: the cycle's run
    id (``<run>-c<k>``), which the alerts carry; *base_run_id* the run id the
    scores carry. *cfg*: the loop config. *write_fn*: gold-finalize's
    ``_write_rule_alerts(spark, alerts, rule_id, alert_count)``, which replaces
    the rule's rows; passed in so this module imports nothing from
    gold-finalize.
    """
    from common import log, table_exists
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    start = time.time()
    share, seed = settings(cfg)
    cat = catalog()
    alerts_table = f"{cat}.{pipeline_table('LB_FINANCIAL_GOLD_ALERTS')}"

    # No scores yet (no month was ever scored, or the table is not there) is a
    # run with no model alerts, not an error.
    scores = None
    latest: dict[str, int] = {}
    if table_exists(spark, f"{cat}.{table}"):
        scores = (
            spark.table(f"{cat}.{table}")
            .where((F.col("run_id") == F.lit(base_run_id)) & (F.col("iteration") <= F.lit(k)))
            .select("iteration", "month", "entity_id", "score", "model_version")
        )
        # One scores set per month: the newest iteration at or before k that
        # scored it, so a month scored twice is alerted once.
        for i, month in sorted(
            (int(r["iteration"]), r["month"])
            for r in scores.select("iteration", "month").distinct().collect()
        ):
            latest[month] = i
    months = sorted((i, month) for month, i in latest.items())

    rules = _pinned(spark, alerts_table).where(
        (F.col("run_id") == F.lit(run_id)) & (F.col("rule_id") != F.lit(ML_RULE))
    )
    month_of = F.date_format(F.col("alert_ts"), "yyyy-MM")
    by_month = {
        r["month"]: int(r["n"])
        for r in rules.groupBy(month_of.alias("month")).agg(F.count(F.lit(1)).alias("n")).collect()
    }
    alerted = rules.select("entity_id", month_of.alias("month")).distinct()

    frames = []
    for i, month in months:
        n = alert_count(share, by_month.get(month, 0))
        if n == 0:
            continue
        assert scores is not None
        in_month = scores.where((F.col("iteration") == F.lit(i)) & (F.col("month") == F.lit(month)))
        frames.append(
            month_alerts(
                spark,
                txns,
                in_month,
                alerted.where(F.col("month") == F.lit(month)).select("entity_id"),
                month,
                n,
                seed,
                run_id,
            )
        )
    if frames:
        alerts = frames[0]
        for more in frames[1:]:
            alerts = alerts.unionByName(more)
    else:
        from detection_rules import _empty_alerts_df

        alerts = _empty_alerts_df(spark, run_id)
    alerts = alerts.persist(StorageLevel.MEMORY_AND_DISK)
    total = alerts.count()
    write_fn(spark, alerts, ML_RULE, total)
    alerts.unpersist()

    status = StructType(
        [
            StructField("rule_id", StringType(), False),
            StructField("status", StringType(), False),
            StructField("reason", StringType(), True),
            StructField("target_typology", StringType(), True),
            StructField("alert_count", LongType(), True),
        ]
    )
    (
        spark.createDataFrame([(ML_RULE, "ran", None, None, total)], schema=status)
        .withColumn("run_id", F.lit(run_id))
        .withColumn("computed_ts", F.current_timestamp())
        .writeTo(f"{cat}.{pipeline_table('LB_FINANCIAL_GOLD_DETECTION_STATUS')}")
        .append()
    )
    log(f"[detection] {ML_RULE}: alerts={total} elapsed={time.time() - start:.1f}s")
    return total
