"""Executed: score_financial_reference.py runs the fidelity gate over silver
tables end to end (silver adapter, labels, gate, report and metrics writers),
the cluster half of the fidelity gate."""

from __future__ import annotations

import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("sklearn")
ROOT = Path(__file__).resolve().parents[2]
PREREG = ROOT / "src/lakebench/spark/data/aml/aml_preregistration.json"
pytestmark = pytest.mark.usefixtures("load_script")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    s = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        # No broadcast joins: late in a long Spark-tier process the 4.1
        # line ran out of driver memory building a broadcast here. The join
        # strategy does not change the gate's inputs.
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .getOrCreate()
    )
    yield s
    s.stop()


def _silver(spark, tmp_path):
    rnd = random.Random(1)
    n = 240
    t0 = datetime(2024, 1, 1, tzinfo=timezone.utc)
    txns = []
    for i in range(3000):
        o, b = rnd.randrange(n), rnd.randrange(n)
        txns.append(
            (
                f"u{i}",
                o,
                b,
                t0 + timedelta(hours=rnd.randrange(24 * 365)),
                100.0 + i,
                "USD",
                100.0 + i,
            )
        )
    ents = [(i, "US" if i % 7 else "CN", i % 2 == 0, "person", "low") for i in range(n)]
    accts = [(f"IB{i}", i) for i in range(n)]
    spark.sql("CREATE DATABASE IF NOT EXISTS refsilver")
    for name, rows, schema in (
        (
            "transactions",
            txns,
            "uetr string, originator_id long, beneficiary_id long, txn_timestamp timestamp, "
            "txn_amount double, txn_currency string, txn_amount_usd double",
        ),
        (
            "entities",
            ents,
            "entity_id long, country string, is_customer boolean, customer_type string, crr_tier string",
        ),
        ("accounts", accts, "iban string, holder_entity_id long"),
    ):
        spark.sql(f"DROP TABLE IF EXISTS refsilver.{name}")
        spark.createDataFrame(rows, schema).write.option("path", str(tmp_path / name)).saveAsTable(
            f"refsilver.{name}"
        )
    acct = str(tmp_path / "account.parquet")
    # Datagen ids are silver id + 10,000; the IBAN is the only link.
    spark.createDataFrame(
        [(i + 10_000, f"IB{i}") for i in range(n)], "holder_entity_id long, iban string"
    ).write.parquet(acct)
    types = [
        "gather_scatter",
        "rapid_layering",
        "stack",
        "dormant_reactivation",
        "micro_structuring",
        "corridor_high_risk",
    ]
    man = [
        (
            f"{t.upper()}_{k}_0000000",
            t,
            [10_000 + ((k * 13 + j) % n) for j in range(24)],
            [f"u{k * 30 + j}" for j in range(3)],
            k + 1,
            t0,
            "datagen-v2-rs-0.2",
        )
        for k, t in enumerate(types)
    ]
    manifest = spark.createDataFrame(
        man,
        "typology_id string, typology_type string, participant_entity_ids array<long>, "
        "participant_uetrs array<string>, seed long, injection_ts_start timestamp, "
        "model_version string",
    )
    return manifest, acct


def _prereg_variant(tmp_path, monkeypatch, **unit):
    """The shipped pre-registration with unit_of_scoring overridden, served
    through LB_AML_PREREG_PATH (the driver's explicit-path hook)."""
    p = json.loads(PREREG.read_text())
    p["unit_of_scoring"] = {**p["unit_of_scoring"], **unit}
    path = tmp_path / "prereg.json"
    path.write_text(json.dumps(p))
    monkeypatch.setenv("LB_AML_PREREG_PATH", str(path))


@pytest.fixture
def silver_ref(spark, tmp_path, monkeypatch):
    """``build(**unit)`` serves the pre-registration with ``unit`` overriding
    its unit_of_scoring, writes the silver fixture and points the driver at
    it; returns ``(score_financial_reference, manifest)``."""

    def build(**unit):
        import score_financial_reference as ref

        _prereg_variant(tmp_path, monkeypatch, **unit)
        manifest, acct = _silver(spark, tmp_path)
        monkeypatch.setattr(ref, "CATALOG", "spark_catalog")
        monkeypatch.setattr(ref, "SILVER_TXNS", "refsilver.transactions")
        monkeypatch.setattr(ref, "SILVER_ENTITIES", "refsilver.entities")
        monkeypatch.setattr(ref, "SILVER_ACCOUNTS", "refsilver.accounts")
        monkeypatch.setattr(ref, "ACCOUNT_PATH", acct)
        return ref, manifest

    return build


def test_leakage_bands_count_each_currency_band(spark, tmp_path, monkeypatch):
    """One grouped job gives every currency's in-band baseline and typology
    counts, inclusive at both edges, and zeros for a currency with none."""
    import score_financial_reference as ref

    rows = [
        ("a", "USD", 9_500.0),  # lower edge, typology
        ("b", "USD", 9_999.0),  # upper edge
        ("c", "USD", 9_999.5),  # above the band
        ("d", "EUR", 14_800.0),
        ("e", "EUR", 9_600.0),  # USD's band, not EUR's
        ("f", "KRW", 9_950_000.0),  # typology
        ("g", None, 9_600.0),
        ("h", "XXX", 9_600.0),
    ]
    spark.sql("CREATE DATABASE IF NOT EXISTS refbands")
    spark.sql("DROP TABLE IF EXISTS refbands.transactions")
    spark.createDataFrame(rows, "uetr string, txn_currency string, txn_amount double").write.option(
        "path", str(tmp_path / "bands")
    ).saveAsTable("refbands.transactions")
    manifest = spark.createDataFrame(
        [(["a", "f"],), (["a", "zz"],)], "participant_uetrs array<string>"
    )
    monkeypatch.setattr(ref, "CATALOG", "spark_catalog")
    got = ref._compute_leakage_bands(spark, "refbands.transactions", manifest)
    assert [r["currency"] for r in got] == list(ref._STRUCTURING_BANDS)
    counts = {r["currency"]: (r["baseline_count"], r["typology_count"]) for r in got}
    assert counts.pop("USD") == (1, 1)
    assert counts.pop("EUR") == (1, 0)
    assert counts.pop("KRW") == (0, 1)
    assert set(counts.values()) == {(0, 0)}
    usd = got[0]
    assert (usd["band_lo"], usd["band_hi"]) == ref._STRUCTURING_BANDS["USD"]


@pytest.mark.slow  # 430 to 450 s; the "AML statistics (slow)" CI job
def test_fidelity_gate_over_silver(spark, tmp_path, silver_ref):
    from threadpoolctl import threadpool_limits

    # The v3.3 lifetime unit with participant labels: known counts.
    ref, manifest = silver_ref(window="lifetime", label_role="participant")
    with threadpool_limits(limits=2):
        report = ref.run_fidelity_gate(
            spark, manifest, cap_rows=10_000, provenance={"git_sha": "x"}
        )
    assert report["verdict"] == "ok"
    assert report["provenance"]["adapter"] == "silver"
    assert report["provenance"]["label_role"] == "participant"
    assert report["provenance"]["duplicate_ibans"] == 0
    assert report["provenance"]["corpus_seed_check"]["claimed_seed"] is None
    assert report["n_groups"] == report["n_scored_customers"]
    assert len(report["provenance"]["aml_features_sha256"]) == 64
    assert report["passes"]["all"] is False
    assert report["provenance"]["model_versions"] == ["datagen-v2-rs-0.2"]
    assert report["n_scored_customers"] == 120
    for t, r in report["typologies"].items():
        # 24 participants, half of them customers.
        assert r["n_positives"] == 12, t
        assert r["status"] == "ok" and r["underpowered"] is True
    assert report["density"]["planted_rows"] == 18
    assert report["level2"]["holds_on_this_corpus"] is False

    rows = ref._metric_rows(report)
    df = spark.createDataFrame(rows, ref._METRIC_SCHEMA)
    got = {r["typology_type"]: r for r in df.collect()}
    assert got[None]["row_kind"] == "aggregate"
    assert got["stack"]["ap"] == pytest.approx(report["typologies"]["stack"]["ap"])
    assert got["stack"]["n_positives"] == 12
    # Customer AP is not rule instance recall: the rule-vs-reference columns stay NULL.
    assert got["stack"]["recall"] is None
    assert got["stack"]["r_precision"] == pytest.approx(
        report["typologies"]["stack"]["r_precision"]
    )

    outputs = report.pop("_model_outputs")
    written = ref._write_model_outputs(spark, f"file://{tmp_path}/mo", outputs)
    back = spark.read.parquet(written["oof_scores"]["path"])
    assert back.count() == 6 * 120 and set(back.columns) >= {"group", "typology", "score", "fold"}
    assert spark.read.parquet(written["feature_importance"]["path"]).count() == 6 * len(
        report["features"]
    )
    out = tmp_path / "aml_gate_report.json"
    ref._write_text(spark, f"file://{out}", json.dumps(report, default=str))
    assert json.loads(out.read_text())["verdict"] == "ok"


def test_cap_keeps_positives_and_weights_negatives(spark, tmp_path, monkeypatch):
    import aml_features as af
    import score_financial_reference as ref

    manifest, acct = _silver(spark, tmp_path)
    txns, ents, id_map = af.silver_frames(
        spark,
        catalog="spark_catalog",
        txns_table="refsilver.transactions",
        entities_table="refsilver.entities",
        accounts_table="refsilver.accounts",
        account_path=acct,
    )
    feats = af.entity_features(txns, ents)
    labels = af.labels_from_participants(manifest, id_map)
    ts = ["stack", "rapid_layering"]
    sampling: dict = {}
    pdf = ref._capped_pull(40, sampling)(feats, labels, ts, False)
    n, frac = sampling["lifetime"]["n_units"], sampling["lifetime"]["negative_fraction"]
    assert n == 120 and 0 < frac < 1
    full = ref._capped_pull(10_000, sampling)(feats, labels, ts, False)
    assert sampling["lifetime"]["negative_fraction"] == 1.0 and len(full) == 120

    def positives(df):
        return df[(df["label:stack"] == 1) | (df["label:rapid_layering"] == 1)]

    pos = positives(pdf)
    # Every labelled customer survives the cap (the two instances overlap).
    assert len(pos) == len(positives(full)) == 18 and (pos["weight"] == 1.0).all()
    neg = pdf.drop(pos.index)
    assert len(neg) > 0 and all(w == pytest.approx(1 / frac) for w in neg["weight"])


def test_fidelity_gate_over_silver_monthly_unit(spark, silver_ref):
    """The DRAFT monthly unit end to end on silver, counts only (burn-in
    shortened to fit a one-year fixture): units, subject labels, the ungated
    lifetime block, and no AP anywhere in the outputs."""
    from threadpoolctl import threadpool_limits

    ref, manifest = silver_ref(burn_in_months=1, history_days=60)
    with threadpool_limits(limits=2):
        report = ref.run_fidelity_gate(
            spark, manifest, cap_rows=100_000, provenance={}, score=False
        )
    assert report["verdict"] == "counts_only" and report["unit"] == "utc_calendar_month"
    u = report["unit_detail"]
    assert u["window"] == "utc_calendar_month" and u["first_scored_month"] == 1
    assert u["n_units"] == report["n_scored_units"] and u["n_customers"] <= 120
    assert report["n_scored_customers"] == u["n_customers"]
    assert report["n_groups"] == u["n_customers"]
    assert report["secondary_lifetime"]["gated"] is False
    assert report["secondary_lifetime"]["unit"] == "lifetime"
    assert report["secondary_lifetime"]["verdict"] == "counts_only"
    for r in report["typologies"].values():
        assert r["n_positives"] <= 1  # one subject per instance
    text = json.dumps(report, default=str) + json.dumps(ref._metric_rows(report), default=str)
    assert '"ap_ci"' not in text and '"ap": 0' not in text and 'r_precision": 0' not in text
    assert all(row["ap"] is None for row in ref._metric_rows(report))

    # Capped: every positive unit survives, other customers are sampled whole.
    with threadpool_limits(limits=2):
        capped = ref.run_fidelity_gate(spark, manifest, cap_rows=300, provenance={}, score=False)
    samp = capped["provenance"]["sampling"]["monthly"]
    assert 0 < samp["negative_fraction"] < 1 and samp["n_pulled"] < u["n_units"]
    for t, r in capped["typologies"].items():
        assert r["n_positives"] == report["typologies"][t]["n_positives"], t


def test_seed_claim_verified_only_by_the_corpus_verdict(spark, silver_ref):
    """A claimed seed is verified only by provenance.corpus_seed_matches_claim,
    the verdict over every manifest row. A provenance without it reads as not
    verified, even when the 200-row sample would match."""
    import aml_features as af
    from threadpoolctl import threadpool_limits

    ref, manifest = silver_ref(window="lifetime", label_role="participant")

    def iseed(tid_j: str) -> int:
        _, tid, j = tid_j.rsplit("_", 2)
        inner = af._splitmix64((0xF100 + int(tid) * af._TID_SEED_STRIDE + int(j)) & af._MASK64)
        v = af._splitmix64(43 ^ inner)
        return v - (1 << 64) if v >= 1 << 63 else v

    rows = [{**r.asDict(), "seed": iseed(r["typology_id"])} for r in manifest.collect()]
    manifest = spark.createDataFrame(rows, manifest.schema)
    assert af.corpus_seed_check(manifest, 43)["matched_share"] == 1
    with threadpool_limits(limits=2):
        bare = ref.run_fidelity_gate(
            spark, manifest, cap_rows=100_000, provenance={"corpus_seed": "43"}, score=False
        )
        verified = ref.run_fidelity_gate(
            spark,
            manifest,
            cap_rows=100_000,
            provenance={"corpus_seed": "43", "corpus_seed_matches_claim": True},
        )
    assert bare["corpus_role"] == "unverified"
    assert verified["corpus_role"] != "unverified"
    assert verified["passes"]["corpus_seed_verified"] is True
