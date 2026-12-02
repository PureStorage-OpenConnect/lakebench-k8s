"""The features the loop's model scores a customer in a month on.

``feature_frame`` is shared by the training app and the loop's later scorer,
so a model is always scored on what it was trained on. It is the feature code
of the AML fidelity gate (``aml_features.entity_features`` over the monthly
unit) fed from silver, with three differences that keep it a loop job:

* it reads silver at a tag (training) or at the head (scoring), and only the
  lookback before the first month asked for, not the whole history;
* the month windows are anchored at the corpus's first month, never at the
  transactions it was handed, because a lookback-limited frame would shift
  every month index and apply the burn-in to the wrong month; they reach only
  from the first month asked for to the last, so the work per customer follows
  the months wanted and not the age of the corpus;
* it needs neither ``silver.accounts`` nor the bronze account master, which
  ``aml_features.silver_frames`` reads for the planted-answer id map.

The projection of silver into the gate's normalised frames repeats
``silver_frames``'s own, and a test pins the two to the same rows.

Months are ``YYYY-MM`` labels. The month arithmetic and :func:`plan_months`
are pure Python: the CLI and the tests import this module without pyspark.
"""

import re

from loop_common import TRAIN_MONTHS, catalog, check, lookback, pipeline_table, read_at_tag

NO_NEW_MONTH = "no new complete month"
NO_SCORABLE_MONTH = "no scorable month"

_MONTH = re.compile(r"^(\d{4})-(\d{2})")


def month_number(ts):
    """Months since year 0 of the month a timestamp (``YYYY-MM-...``) is in."""
    m = _MONTH.match(str(ts))
    check(m is not None and 1 <= int(m.group(2)) <= 12, f"{ts!r} does not start with YYYY-MM")
    return int(m.group(1)) * 12 + int(m.group(2)) - 1


def month_label(number):
    """``YYYY-MM`` of a month number."""
    return f"{number // 12:04d}-{number % 12 + 1:02d}"


def plan_months(periods, k, burn_in, train_months=TRAIN_MONTHS):
    """The months iteration *k* trains and evaluates on, from the run's
    ``periods`` (``[{k, min_ts, max_ts}]`` up to *k*).

    Returns ``(train, evaluate, skip)``. *evaluate* is the newest complete
    month: the month before the one the newest transaction falls in, which is
    partial. *train* is up to *train_months* scorable complete months before
    it, oldest first; a month is scorable from index *burn_in* of the corpus.
    *skip* is the reason there is nothing to do, else None: the iteration
    completed no month, or no scorable month precedes the evaluation month.
    """
    by_k = {int(p["k"]): p for p in periods}
    check(1 in by_k and k in by_k, f"periods has no entry for iteration {k}")
    first = month_number(by_k[1]["min_ts"])
    newest = month_number(by_k[k]["max_ts"])
    check(k == 1 or k - 1 in by_k, f"periods has no entry for iteration {k - 1}")
    before = first if k == 1 else month_number(by_k[k - 1]["max_ts"])
    if newest <= before:
        return [], None, NO_NEW_MONTH
    evaluate = newest - 1
    scorable = range(first + burn_in, evaluate)
    train = [month_label(m) for m in scorable][-train_months:]
    if not train:
        return [], month_label(evaluate), NO_SCORABLE_MONTH
    return train, month_label(evaluate), None


def month_bounds(months, first_month, newest_month, burn_in):
    """``(wanted, n_months, first_scored)``: the month indexes of *months*
    (``YYYY-MM`` labels, 0 = *first_month*), one past the last of them, and
    the first of them.

    The windows built from these score exactly the months from the first to
    the last wanted, at the indexes the whole corpus would give them. Every
    month must be scorable (at or after index *burn_in*) and complete (before
    *newest_month*, which is partial), so the bound never widens or shifts
    what is scored.
    """
    check(months, "no months to build features for")
    first = month_number(first_month)
    wanted = [month_number(m) - first for m in months]
    newest = month_number(newest_month) - first
    check(
        min(wanted) >= burn_in,
        f"{min(months)} is before the first scorable month {month_label(first + burn_in)}",
    )
    check(
        max(wanted) < newest,
        f"{max(months)} is not before the newest, partial, month {newest_month}",
    )
    return wanted, max(wanted) + 1, min(wanted)


def unit_of_scoring():
    """The pre-registered unit of scoring: the month windows' lead-in, history
    and burn-in."""
    try:
        from lakebench.aml.fidelity_gate import load_preregistration
    except ImportError:  # the pod ships the module flat
        from fidelity_gate import load_preregistration  # type: ignore[import-not-found,no-redef]
    return load_preregistration()[0]["unit_of_scoring"]


def feature_names():
    """The model's input columns, in the order the model reads them."""
    import aml_features as af

    return [*af.FEATURE_COLUMNS, *af.HISTORY_FEATURE_COLUMNS]


def silver_projection(txns, entities):
    """``(txns, entities)`` in the fidelity gate's normalised frames, from
    silver's transactions and entities. The same projection, column for
    column, as ``aml_features.silver_frames``, over frames already read."""
    from pyspark.sql.functions import col

    ent = entities.select(
        col("entity_id").alias("key"),
        col("is_customer"),
        col("country").alias("home_country"),
        col("customer_type"),
        col("crr_tier"),
    )
    country = ent.select("key", "home_country")
    out = (
        txns.select(
            col("uetr"),
            col("originator_id").alias("orig_key"),
            col("beneficiary_id").alias("bene_key"),
            col("txn_timestamp").alias("ts"),
            col("txn_amount").cast("double").alias("amount"),
            col("txn_currency").alias("currency"),
            col("txn_amount_usd").cast("double").alias("amount_usd"),
        )
        .join(
            country.withColumnRenamed("key", "orig_key").withColumnRenamed(
                "home_country", "orig_country"
            ),
            "orig_key",
            "left",
        )
        .join(
            country.withColumnRenamed("key", "bene_key").withColumnRenamed(
                "home_country", "bene_country"
            ),
            "bene_key",
            "left",
        )
    )
    return out, ent


def feature_frame(spark, months, *, first_month, newest_month, tag=None):
    """``DataFrame[entity_id, month, <features>]``: one row per customer and
    month in *months* (``YYYY-MM`` labels) with at least one payment in the
    month's window, read from silver at *tag* or, without one, at the head.

    *first_month* is the corpus's first month and *newest_month* the month of
    its newest transaction (partial); *first_month* fixes the month indexes
    the burn-in and the windows use. The windows span only the months wanted,
    from the earliest to the latest, so each customer's features are computed
    for those months and not for every month since the corpus began; each
    month's values are the ones a window over the whole corpus gives it. A
    month before the burn-in, or not before *newest_month*, is refused. Nulls,
    which several features have by construction, become -1.0.
    """
    import aml_features as af
    from pyspark.sql import functions as F

    unit = unit_of_scoring()
    wanted, n_months, first_scored = month_bounds(
        months, first_month, newest_month, int(unit["burn_in_months"])
    )
    first = month_number(first_month)
    windows = af.MonthWindows(
        first // 12, first % 12 + 1, n_months, {**unit, "burn_in_months": first_scored}
    )

    def read(name):
        table = f"{catalog()}.{pipeline_table(name)}"
        return read_at_tag(spark, table, tag) if tag else spark.table(table)

    history = lookback(read("LB_FINANCIAL_SILVER_TRANSACTIONS"), f"{min(months)}-01")
    txns, entities = silver_projection(history, read("LB_FINANCIAL_SILVER_ENTITIES"))
    names = feature_names()
    total = F.col("month") + F.lit(first)
    label = F.format_string("%04d-%02d", F.floor(total / 12), total % 12 + 1)
    return (
        af.entity_features(txns, entities, windows)
        .where(F.col("month").isin(wanted))
        .select(
            F.col("key").alias("entity_id"),
            label.alias("month"),
            *[F.col(c).cast("double").alias(c) for c in names],
        )
        .fillna(-1.0, subset=names)
    )
