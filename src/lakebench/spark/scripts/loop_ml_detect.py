"""Loop ML detect: score every customer of the months that just became complete
with the model in production.

Runs each iteration that has a model, after silver has taken the iteration's
slices and before gold-finalize, which raises the alerts: a customer no rule
alerted in the month is judged there, on the rules' fresh alerts. This app only
scores.

The months are the ones that became complete at this iteration (the month of
the previous iteration's newest transaction up to, not including, the month of
the newest one now, which is partial and never scored) and are scorable, that
is, at or after the corpus's burn-in. Features are read from silver at its head
by the same code the training used, so the model is scored on what it learned
from. A score is the model's probability of the positive class, rounded to two
decimals so that ties are exact whatever the cluster's shuffle.

The scores go to ``loops.ml_scores`` (run_id, iteration, entity_id, month,
score, model_version), Iceberg v2, partitioned by iteration and written by
replacing that iteration's partition, so a rerun of an iteration replaces its
scores.

Events (``[loop] <json>``):
  skip   reason, when there is no production model or no scorable new month

Contracts: the table reads back with one score for every customer unit of the
months scored, and there is at least one unit.
"""

import json
import time

from common import ICEBERG_V2_SNAPPY_PROPS_SQL, log, set_utc_session
from loop_common import (
    ML_SCORES,
    catalog,
    check,
    emit,
    ensure_loop_namespace,
    env,
    iteration,
    loop_table,
    pipeline_table,
    recreate,
    run_id,
)
from loop_features import (
    NO_NEW_MONTH,
    NO_SCORABLE_MONTH,
    feature_frame,
    month_label,
    month_number,
    unit_of_scoring,
)

# Importing loop_train also makes the numpy MLlib's vectors need importable
# (the driver installs it per job into a directory the Spark image lacks).
from loop_train import HadoopStore, read_pointer  # noqa: E402

STAGE = "ml-detect"
NO_MODEL = "no production model"
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"

DDL_TEMPLATE = (
    "CREATE TABLE IF NOT EXISTS {table} ("
    "run_id STRING, iteration INT, entity_id BIGINT, month STRING, "
    "score DOUBLE, model_version STRING) "
    "USING iceberg PARTITIONED BY (iteration) "
    "TBLPROPERTIES (" + ICEBERG_V2_SNAPPY_PROPS_SQL + ")"
)


def months_to_score(periods, k, newest_ts, burn_in):
    """``(months, skip)``: the scorable months that became complete at
    iteration *k*, oldest first, or the reason there are none.

    *periods* holds an entry for every iteration before *k*, with the
    transactions' first and newest timestamps at its tag; *newest_ts* is the
    newest transaction timestamp of silver now, in iteration *k*. A month is
    scorable from index *burn_in* of the corpus.
    """
    by_k = {int(p["k"]): p for p in periods}
    check(1 in by_k, "periods has no entry for iteration 1")
    check(k == 1 or k - 1 in by_k, f"periods has no entry for iteration {k - 1}")
    first = month_number(by_k[1]["min_ts"])
    before = first if k == 1 else month_number(by_k[k - 1]["max_ts"])
    newest = month_number(newest_ts)
    if newest <= before:
        return [], NO_NEW_MONTH
    months = [month_label(m) for m in range(before, newest) if m >= first + burn_in]
    if not months:
        return [], NO_SCORABLE_MONTH
    return months, None


def newest_timestamp(spark):
    """The newest transaction time of silver now, as ``YYYY-MM-DDTHH:MM:SS``
    (an aggregate Iceberg answers from its column statistics)."""
    from pyspark.sql import functions as F

    table = f"{catalog()}.{pipeline_table('LB_FINANCIAL_SILVER_TRANSACTIONS')}"
    row = (
        spark.table(table)
        .agg(F.date_format(F.max("txn_timestamp"), TS_FORMAT).alias("newest"))
        .first()
    )
    check(row is not None and row["newest"] is not None, f"{table} has no transactions")
    return row["newest"]


def score(model, features, k, version):
    """The scores of *features* (one row per customer and month) in the
    ``loops.ml_scores`` columns."""
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    return model.transform(features).select(
        F.lit(run_id()).alias("run_id"),
        F.lit(k).cast("int").alias("iteration"),
        F.col("entity_id").cast("bigint").alias("entity_id"),
        F.col("month"),
        F.round(vector_to_array("probability")[1], 2).alias("score"),
        F.lit(version).alias("model_version"),
    )


def detect(spark, k, periods):
    """Score iteration *k*'s new months; returns the ``skip`` event to print,
    or None when the scores were written."""
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F

    store = HadoopStore(spark)
    pointer = read_pointer(store, env("LB_LOOP_RUN_DIR"))
    if pointer is None:
        log(f"Loop ml-detect: {NO_MODEL}")
        return {"event": "skip", "stage": STAGE, "k": k, "reason": NO_MODEL}

    burn_in = int(unit_of_scoring()["burn_in_months"])
    newest = newest_timestamp(spark)
    months, skip = months_to_score(periods, k, newest, burn_in)
    if skip is not None:
        log(f"Loop ml-detect: nothing to score ({skip})")
        return {"event": "skip", "stage": STAGE, "k": k, "reason": skip}

    by_k = {int(p["k"]): p for p in periods}
    log(
        f"Loop ml-detect: iteration {k}, model {pointer['model_version']}, "
        f"months {months[0]}..{months[-1]}"
    )
    features = feature_frame(
        spark,
        months,
        first_month=month_label(month_number(by_k[1]["min_ts"])),
        newest_month=month_label(month_number(newest)),
    ).cache()
    units = features.count()
    check(units > 0, f"no customer has a payment in {months[0]}..{months[-1]} to score")

    fq = recreate(spark, ML_SCORES, DDL_TEMPLATE.format(table=loop_table(ML_SCORES)))
    scored = score(PipelineModel.load(pointer["path"]), features, k, pointer["model_version"])
    # Rows of another run are stale (this table is never dropped), and replacing
    # an iteration's partition would take another run's rows at that iteration.
    safe_run = run_id().replace("'", "''")
    spark.sql(f"DELETE FROM {fq} WHERE run_id <> '{safe_run}'")
    scored.writeTo(fq).overwritePartitions()
    features.unpersist()

    written = (
        spark.table(fq)
        .where((F.col("run_id") == F.lit(run_id())) & (F.col("iteration") == F.lit(k)))
        .select("entity_id", "month")
        .distinct()
        .count()
    )
    check(
        written == units,
        f"{fq} holds {written} scored units for iteration {k}, the months have {units}",
    )
    log(f"Loop ml-detect: scored {units} customer-months with {pointer['model_version']}")
    return None


def main():
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("lb-loop-ml-detect").getOrCreate()
    set_utc_session(spark)
    start = time.time()
    k = iteration()
    ensure_loop_namespace(spark)
    event = detect(spark, k, json.loads(env("LB_LOOP_PERIODS_JSON")))
    if event is not None:
        emit(event)
    log(f"Loop ml-detect finished in {time.time() - start:.1f}s")


if __name__ == "__main__":
    main()
