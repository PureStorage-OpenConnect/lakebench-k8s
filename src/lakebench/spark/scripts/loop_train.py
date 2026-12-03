"""Loop train: fit a challenger on the analysts' decisions and promote it only
if it is better.

Runs every iteration from the second, after the tag, whether or not it
promotes: a bank pays for model development every month. It reads silver and
the alert dispositions at the iteration's tag.

The unit is a customer in a month. A unit's label is 1 when any alert on the
customer in the month was escalated by an analyst, 0 otherwise; a unit with an
alert still waiting for its first review is dropped and counted. The labels
come from ``allowed_columns`` over the dispositions, so the app fails if its
plan reads the planted answer or the analysts' hidden truth.

The challenger trains on the scorable complete months before the newest
complete month (at most ``TRAIN_MONTHS``) and is scored on the newest one,
which is also scored by the model in production. Training keeps every positive
and samples the negatives down to ``model.train_max_rows``, weighting them back
up. The challenger is promoted when no model is in production, or when its
average precision beats production's by ``PROMOTE_MARGIN``; with no positive in
the evaluation month the comparison is unknown and production stays.

State carried between iterations is one file, ``model/production.json`` under
the run directory, which names the model in production. It is replaced by
writing a temporary file and renaming it.

Events (``[loop] <json>``):
  decision  promoted, reason, ap_challenger, ap_production, units, positives,
            censored_units, train_rows, sample_fraction, eval_units,
            eval_positives, ml_only_escalations, version_in_production
  skip      reason, when the iteration completed no month or none is scorable

Contracts: the pointer is replaced and reads back as written, and a positive
count that does not fit under the row cap fails the app. An iteration with no
training row or no training positive records an unknown decision and keeps
production; it is not a failure.
"""

import json
import os
import sys
import time

# numpy, which MLlib's vectors need, is installed per job into this directory
# by an init container (job.py REFERENCE_PY_DEPS); the Spark image has none.
_PYDEPS = os.environ.get("LB_PYDEPS_DIR", "/opt/lb-pydeps")
if os.path.isdir(_PYDEPS) and _PYDEPS not in sys.path:
    sys.path.insert(0, _PYDEPS)

from common import _hadoop_fs, log, set_utc_session  # noqa: E402
from loop_common import (  # noqa: E402
    GBT_MAX_DEPTH,
    GBT_MAX_ITER,
    PROMOTE_MARGIN,
    allowed_columns,
    catalog,
    check,
    emit,
    env,
    iteration,
    loop_config,
    loop_seed,
    pipeline_table,
    read_at_tag,
    run_id,
    tag_name,
)
from loop_features import (  # noqa: E402
    feature_frame,
    feature_names,
    month_label,
    month_number,
    plan_months,
    unit_of_scoring,
)

STAGE = "train"
POINTER = "production.json"

#: The columns of the alert dispositions the labels are built from.
LABEL_COLUMNS = (
    "entity_id",
    "is_customer",
    "rule_id",
    "alert_ts",
    "disposition",
    "queue_status",
    "base_run_id",
    "cycle",
)
ESCALATED = "escalated"
PENDING = "pending_l1"
ML_RULE = "ML1_model"

DEFAULT_TRAIN_MAX_ROWS = 20_000_000
#: Negatives are kept when the hash of (seed, customer, month) falls in the
#: first ``threshold`` of this many buckets.
SAMPLE_BUCKETS = 1_000_000
#: The training input's partitions: fixed, so the fit does not follow the
#: cluster's shuffle setting.
TRAIN_PARTITIONS = 64


# -- the decision ---------------------------------------------------------------


def promotion(ap_challenger, ap_production, eval_positives, has_production, margin=PROMOTE_MARGIN):
    """``(promoted, reason)``. Average precisions are compared in thousandths,
    the precision they are recorded at, so a challenger that gained exactly the
    margin is promoted whatever the floats say."""
    if not has_production:
        return True, "no production model"
    if not eval_positives:
        return False, "unknown: no positive in the evaluation month, production kept"
    check(
        ap_challenger is not None and ap_production is not None,
        "an average precision is missing for a month with positives",
    )
    gained = round((ap_challenger - ap_production) * 1000)
    if gained >= round(margin * 1000):
        return True, f"challenger gained {gained / 1000:.3f} over production"
    return False, f"challenger gained {gained / 1000:.3f}, under the {margin} margin"


def sample_threshold(positives, negatives, max_rows):
    """How many of ``SAMPLE_BUCKETS`` buckets of negatives to keep so that the
    positives and the sampled negatives fit under *max_rows*: all of them when
    everything fits."""
    if positives + negatives <= max_rows:
        return SAMPLE_BUCKETS
    room = max_rows - positives
    check(room > 0, f"{positives} positives do not fit under the {max_rows} row cap")
    return max(1, room * SAMPLE_BUCKETS // negatives)


def train_max_rows():
    return int((loop_config().get("model") or {}).get("train_max_rows", DEFAULT_TRAIN_MAX_ROWS))


# -- the model in production ----------------------------------------------------


def model_dir(run_dir):
    return f"{run_dir.rstrip('/')}/model"


def pointer_path(run_dir):
    return f"{model_dir(run_dir)}/{POINTER}"


def model_path(run_dir, k):
    return f"{model_dir(run_dir)}/v{k}/"


def read_pointer(store, run_dir):
    """The ``production.json`` of the run, None while no model is in production."""
    path = pointer_path(run_dir)
    return json.loads(store.read(path)) if store.exists(path) else None


def rewrite_pointer(store, run_dir, pointer):
    """Replace ``production.json`` with *pointer*: write it beside the old one,
    remove the old one, move the new one into place. The store is the Hadoop
    file system in the app (a rename there does not overwrite)."""
    final = pointer_path(run_dir)
    temp = f"{final}.tmp"
    store.write(temp, json.dumps(pointer, sort_keys=True))
    if store.exists(final):
        store.delete(final)
    check(store.rename(temp, final), f"{temp} was not moved to {final}")
    check(read_pointer(store, run_dir) == pointer, f"{final} does not read back as written")


class HadoopStore:
    """Small files on the run's file system, through the Hadoop FileSystem of
    the session."""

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

    def delete(self, path):
        fs, p = _hadoop_fs(self.spark, path)
        fs.delete(p, False)

    def rename(self, src, dst):
        fs, s = _hadoop_fs(self.spark, src)
        _, d = _hadoop_fs(self.spark, dst)
        return bool(fs.rename(s, d))


# -- labels and the unit frame --------------------------------------------------


def analyst_alerts(spark, tag):
    """The customer alerts of this run at *tag*, with the analysts' decisions,
    and only the columns the labels need."""
    from pyspark.sql import functions as F

    table = f"{catalog()}.{pipeline_table('LB_FINANCIAL_GOLD_ALERT_DISPOSITIONS')}"
    alerts = allowed_columns(read_at_tag(spark, table, tag), LABEL_COLUMNS)
    return alerts.where(F.col("is_customer") & (F.col("base_run_id") == F.lit(run_id())))


def month_labels(alerts):
    """One row per (customer, month) with an alert: ``label`` 1 when one of the
    alerts was escalated, ``censored`` 1 when one still waits for its first
    review."""
    from pyspark.sql import functions as F

    return (
        alerts.select(
            "entity_id",
            F.date_format("alert_ts", "yyyy-MM").alias("month"),
            (F.col("disposition") == ESCALATED).cast("int").alias("escalated"),
            (F.col("disposition") == PENDING).cast("int").alias("pending"),
        )
        .groupBy("entity_id", "month")
        .agg(F.max("escalated").alias("label"), F.max("pending").alias("censored"))
    )


def unit_frame(features, labels):
    """The features with a ``label`` and a ``censored`` column: a customer-month
    no alert touched is a negative that was not censored."""
    from pyspark.sql import functions as F

    return (
        features.join(labels, ["entity_id", "month"], "left")
        .withColumn("label", F.coalesce(F.col("label"), F.lit(0)))
        .withColumn("censored", F.coalesce(F.col("censored"), F.lit(0)))
    )


def unit_counts(units, evaluate):
    """``{is_eval: {total, censored, positives}}`` over the unit frame, one
    pass: the evaluation month apart from the training months."""
    from pyspark.sql import functions as F

    rows = (
        units.groupBy((F.col("month") == F.lit(evaluate)).alias("is_eval"))
        .agg(
            F.count(F.lit(1)).alias("total"),
            F.sum("censored").alias("censored"),
            F.sum(F.when(F.col("censored") == 0, F.col("label")).otherwise(0)).alias("positives"),
        )
        .collect()
    )
    out = {True: dict.fromkeys(("total", "censored", "positives"), 0)}
    out[False] = dict(out[True])
    for r in rows:
        out[bool(r["is_eval"])] = {k: int(r[k] or 0) for k in ("total", "censored", "positives")}
    return out


# -- fit and score --------------------------------------------------------------


def training_input(units, train_months, positives, negatives, seed, max_rows):
    """``(frame, threshold)``: the training months' uncensored units with every
    positive and a hash sample of the negatives, weighted so the sample stands
    for all of them, in a fixed number of partitions."""
    from pyspark.sql import functions as F

    frame = units.where(F.col("month").isin(train_months) & (F.col("censored") == 0))
    threshold = sample_threshold(positives, negatives, max_rows)
    weight = F.lit(1.0)
    if threshold < SAMPLE_BUCKETS:
        bucket = F.pmod(
            F.xxhash64(F.lit(seed), F.col("entity_id"), F.col("month")), F.lit(SAMPLE_BUCKETS)
        )
        frame = frame.where((F.col("label") == 1) | (bucket < F.lit(threshold)))
        weight = F.when(F.col("label") == 1, F.lit(1.0)).otherwise(
            F.lit(SAMPLE_BUCKETS / threshold)
        )
    frame = (
        frame.withColumn("weight", weight)
        .withColumn("label", F.col("label").cast("double"))
        .repartition(TRAIN_PARTITIONS, "entity_id")
        .sortWithinPartitions("entity_id", "month")
    )
    return frame, threshold


def fit(frame, seed):
    """The challenger: the features assembled, then a gradient-boosted tree
    classifier, as one pipeline model."""
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import GBTClassifier
    from pyspark.ml.feature import VectorAssembler

    assembler = VectorAssembler(
        inputCols=feature_names(), outputCol="features", handleInvalid="error"
    )
    gbt = GBTClassifier(
        featuresCol="features",
        labelCol="label",
        weightCol="weight",
        maxIter=GBT_MAX_ITER,
        maxDepth=GBT_MAX_DEPTH,
        seed=seed,
    )
    return Pipeline(stages=[assembler, gbt]).fit(frame)


def average_precision(model, frame):
    """Area under the precision-recall curve of *model* on *frame*, from the
    probability of the positive class rounded to two decimals (ties are then
    exact), to three decimals."""
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    scored = model.transform(frame).select(
        F.round(vector_to_array("probability")[1], 2).alias("score"),
        F.col("label").cast("double").alias("label"),
    )
    evaluator = BinaryClassificationEvaluator(
        rawPredictionCol="score", labelCol="label", metricName="areaUnderPR"
    )
    return round(float(evaluator.evaluate(scored)), 3)


# -- the app --------------------------------------------------------------------


def decide(spark, k, periods):
    """Train, evaluate and promote for iteration *k*; returns the ``skip`` or
    ``decision`` event to print."""
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F

    uos = unit_of_scoring()
    train_months, evaluate, skip = plan_months(periods, k, int(uos["burn_in_months"]))
    if skip is not None:
        log(f"Loop train: nothing to train on ({skip})")
        return {
            "event": "skip",
            "stage": STAGE,
            "k": k,
            "reason": skip,
            "train_months": train_months,
            "evaluate_month": evaluate,
        }

    run_dir = env("LB_LOOP_RUN_DIR")
    store = HadoopStore(spark)
    seed = loop_seed()
    max_rows = train_max_rows()
    tag = tag_name(k)
    by_k = {int(p["k"]): p for p in periods}
    first_month = month_label(month_number(by_k[1]["min_ts"]))
    newest_month = month_label(month_number(by_k[k]["max_ts"]))
    log(
        f"Loop train: iteration {k}, train {train_months[0]}..{train_months[-1]}, evaluate {evaluate}"
    )

    alerts = analyst_alerts(spark, tag)
    ml_only = (
        alerts.where((F.col("rule_id") == ML_RULE) & (F.col("disposition") == ESCALATED))
        .select("entity_id", "alert_ts")
        .distinct()
        .count()
    )
    features = feature_frame(
        spark,
        [*train_months, evaluate],
        first_month=first_month,
        newest_month=newest_month,
        tag=tag,
    )
    units = unit_frame(features, month_labels(alerts)).cache()
    counts = unit_counts(units, evaluate)
    train, held = counts[False], counts[True]
    pointer = read_pointer(store, run_dir)
    event = {
        "event": "decision",
        "stage": STAGE,
        "k": k,
        "promoted": False,
        "reason": None,
        "ap_challenger": None,
        "ap_production": None,
        "units": train["total"] - train["censored"] + held["total"] - held["censored"],
        "positives": train["positives"] + held["positives"],
        "censored_units": train["censored"] + held["censored"],
        "train_rows": 0,
        "sample_fraction": None,
        "eval_units": held["total"] - held["censored"],
        "eval_positives": held["positives"],
        "ml_only_escalations": ml_only,
        "version_in_production": pointer["model_version"] if pointer else None,
        "train_months": train_months,
        "evaluate_month": evaluate,
    }
    negatives = train["total"] - train["censored"] - train["positives"]
    if train["positives"] == 0:
        event["reason"] = "unknown: no escalations yet, production kept"
        log("Loop train: no training positive; production kept")
        units.unpersist()
        return event

    frame, threshold = training_input(
        units, train_months, train["positives"], negatives, seed, max_rows
    )
    frame = frame.cache()
    event["train_rows"] = frame.count()
    event["sample_fraction"] = threshold / SAMPLE_BUCKETS
    check(event["train_rows"] > 0, "the training sample is empty")
    model = fit(frame, seed)
    frame.unpersist()

    held_frame = units.where((F.col("month") == F.lit(evaluate)) & (F.col("censored") == 0))
    if held["positives"]:
        event["ap_challenger"] = average_precision(model, held_frame)
        if pointer:
            event["ap_production"] = average_precision(
                PipelineModel.load(pointer["path"]), held_frame
            )
    promoted, reason = promotion(
        event["ap_challenger"], event["ap_production"], held["positives"], pointer is not None
    )
    event.update(promoted=promoted, reason=reason)

    path = model_path(run_dir, k)
    model.write().overwrite().save(path)
    if promoted:
        rewrite_pointer(
            store, run_dir, {"model_version": f"v{k}", "path": path, "trained_iteration": k}
        )
        event["version_in_production"] = f"v{k}"
    units.unpersist()
    log(
        f"Loop train: {'promoted v' + str(k) if promoted else 'kept production'} ({reason}); "
        f"AP challenger {event['ap_challenger']} production {event['ap_production']}"
    )
    return event


def main():
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("lb-loop-train").getOrCreate()
    set_utc_session(spark)
    start = time.time()
    k = iteration()
    periods = json.loads(env("LB_LOOP_PERIODS_JSON"))
    emit(decide(spark, k, periods))
    log(f"Loop train finished in {time.time() - start:.1f}s")


if __name__ == "__main__":
    main()
