"""The AML results block, the cap label on the AML totals, and the rule
labels in the scorecard and the limits panel.

Expected values are read from the record by the test. The per-reason-code
and covered-recall tables are tested on fixture records edited to carry the
per-code and covered-recall fields (``recall_by_code`` /
``fp_by_code``: ``{rule: {code: fraction}}``; ``mode: "covered"`` with
``covered.typologies[]``), since no stored record holds them yet.
"""

from __future__ import annotations

import re
from datetime import datetime
from html import unescape

import pytest

from lakebench.metrics import PipelineMetrics
from lakebench.metrics.collector import StreamingJobMetrics
from tests.fixtures.report_consistency_helpers import _render_dict, mismatches
from tests.fixtures.report_goldens import page_text, render
from tests.fixtures.stored_records import load_record


def _plain(html: str) -> str:
    html = re.sub(r"<style>.*?</style>", " ", page_text(html), flags=re.S)
    return re.sub(r"\s+", " ", unescape(re.sub(r"<[^>]+>", " ", html)))


def _funnel(text: str) -> str:
    i = text.index("AML results funnel")
    return text[i : text.index("Transaction Monitoring Operations", i)]


def test_aml_block_values():
    """1320bd: funnel counts, their sources and the per-rule recall and
    chance equal the record."""
    record = load_record("1320bd")
    ops = record["tm_operations"]["ops"]
    scoring = record["financial_scoring"]
    text = _plain(render("1320bd"))
    funnel = _funnel(text)
    assert (
        f"Rule alerts (scoring) {scoring['total_alerts']:,} financial_scoring.total_alerts"
        in funnel
    )
    assert (
        f"Rule alerts in gold.alerts (TM) {ops['alerts_total']:,} tm_operations.ops.alerts_total"
        in funnel
    )
    assert f"dispositioned on customers (monitored) {ops['funnel']['alerts']:,}" in funnel
    for k, v in ops["alerts_by_disposition"].items():
        assert f"disposition: {k} {v:,} tm_operations.ops.alerts_by_disposition.{k}" in funnel
    assert f"SARs filed {ops['sars_filed']:,} tm_operations.ops.sars_filed" in funnel
    per = ops["funnel"]["alerts"] / ops["reconciliation"]["completeness.customers"]
    assert f"customer alerts per customer {per:.2f}" in funnel
    # Reconciliation labels.
    assert "scoring and TM rule alerts agree" in funnel
    assert (
        "TM rule alerts = customer + non-customer dispositions - withdrawn carried alerts" in funnel
    )
    assert "dispositions sum to customer + non-customer dispositions" in funnel
    cont = ops["reconciliation"]["funnel.continuing_sars"]
    assert f"SARs filed = {ops['funnel']['sars']:,} on alert cases + {cont:,}" in funnel
    # Per-rule recall with chance beside it.
    recall = next(t for t in scoring["typologies"] if t["typology_type"] == "rapid_layering")
    chance = scoring["chance_by_rule"]["W4_risk_propagation"]
    assert (
        f"W4_risk_propagation rapid_layering 98,479 {recall['recall'] * 100:.1f}% "
        f"{chance * 100:.1f}%" in text
    )


def test_funnel_names_a_difference_it_cannot_explain():
    record = load_record("1320bd")
    record["financial_scoring"]["total_alerts"] += 10
    text = _plain(_render_dict(record))
    assert "scoring rule alerts differ from TM's by +10; the record does not say why" in text


def test_off_target_shows_the_alerts_behind_the_percentage():
    record = load_record("1320bd")
    fs = record["financial_scoring"]
    fs["nonplanted_alerts_by_rule"] = {"W5_sanctions_match": 123}
    html = _render_dict(record)
    text = _plain(html)
    assert f"{fs['fp_rate_by_rule']['W5_sanctions_match'] * 100:.1f}% (123)" in text
    assert f"Off-target alerts: {fs['fp_alerts']:,} | Overall off-target rate" in text
    assert mismatches(record, html) == []
    # A record from before the per-rule count was stored shows the percentage alone.
    del fs["nonplanted_alerts_by_rule"]
    assert "% (123)" not in _plain(_render_dict(record))


def test_reason_code_table():
    record = load_record("1320bd")
    record["financial_scoring"]["recall_by_code"] = {
        "W2_structuring": {"W2.base": 0.099, "W2.split": 0.05}
    }
    record["financial_scoring"]["fp_by_code"] = {"W2_structuring": {"W2.base": 0.993}}
    html = _render_dict(record)
    text = _plain(html)
    assert "By reason code" in text
    assert "W2_structuring W2.base 9.9% 99.3%" in text
    assert "W2_structuring W2.split 5.0% -" in text
    assert mismatches(record, html) == []


def _covered(status: str = "scored") -> dict:
    record = load_record("ebb26f")
    record["financial_scoring"] = {
        "mode": "covered",
        "status": status,
        "reason": "snapshot silver.transactions expired before scoring"
        if status == "not_scored"
        else None,
        "covered": {
            "typologies": [
                {
                    "typology_type": "rapid_layering",
                    "recall_covered": 0.612,
                    "covered_instances": 300,
                    "corpus_instances": 889,
                    "coverage": 0.3375,
                    "no_participant_txns": 0,
                }
            ],
            "excluded_typologies": {},
        },
        "chance_by_rule": {"W4_risk_propagation": 0.05},
    }
    return record


def test_continuous_recall_covered_with_coverage():
    record = _covered()
    html = _render_dict(record)
    text = _plain(html)
    assert "Recall over covered instances (uncalibrated, in-sample)" in text
    assert "rapid_layering 201,503 61.2% covered, coverage 33.8% 5.0%" in text
    assert "Chance (covered)" in text and "Off-target (covered)" in text
    assert "Recall (uncalibrated, in-sample)" not in text
    assert mismatches(record, html) == []


@pytest.mark.parametrize(
    ("rule", "cap", "full"),
    [
        # W1 on vertex-cap is a Lakebench cap the verdict lists in rule_caps:
        # the funnel, Total alerts and off-target rate all carry it.
        ("W1_connected_components", "vertex-cap", True),
        # A cap skip is labelled whether or not the verdict's allowed set lists
        # it (metrics/bounds.py's rule).
        ("W2_structuring", "edge-cap", False),
    ],
)
def test_a_rule_skipped_on_a_cap_labels_the_totals(rule, cap, full):
    record = load_record("1320bd")
    gold = next(j for j in record["jobs"] if j["job_type"] == "gold-finalize")
    gold["rules_skipped"][rule] = cap
    if not full:
        gold["alerts_by_rule"].pop(rule, None)
    text = _plain(_render_dict(record))
    assert f"BOUNDED BY: rule {rule} cap" in text, rule
    if full:
        total = record["financial_scoring"]["total_alerts"]
        assert (
            f"Total alerts over the rules that ran ({rule} skipped: {cap}): "
            f"{total:,} BOUNDED BY: rule {rule} cap" in text
        )
        assert re.search(r"Overall off-target rate .*?: \d+\.\d% BOUNDED BY: rule W1", text)
        funnel = _funnel(text)
        assert f"Rule alerts (scoring) {total:,} BOUNDED BY: rule {rule} cap" in funnel
        assert "Every count here comes from the rules that ran" in funnel


def test_totals_not_capped_on_a_data_skip():
    """giant-component is not a Lakebench cap: the totals say they cover
    the rules that ran, with no BOUNDED BY."""
    text = _plain(render("1320bd"))
    i = text.index("Total alerts")
    line = text[i : text.index("Subject customer check", i)]
    assert "over the rules that ran (W1_connected_components skipped: giant-component)" in line
    assert "BOUNDED BY" not in line


def test_nested_counts_and_withdrawn_alerts_reconcile():
    """tm_operations: undeclared non-customers are inside the non-customer
    count, over-capacity alerts inside the customer count, and withdrawn
    carried alerts are dispositioned but not in gold.alerts. A record with
    all three non-zero still reconciles."""
    record = load_record("1320bd")
    ops = record["tm_operations"]["ops"]
    ops["alerts_noncustomer_undeclared"] = 5
    ops["alerts_over_capacity"] = 50
    ops["alerts_withdrawn_carried"] = 100
    ops["funnel"]["alerts"] += 100
    ops["alerts_by_disposition"]["closed_nfa"] += 100
    text = _plain(_render_dict(record))
    funnel = _funnel(text)
    assert "of which not declared as counterparties 5" in funnel
    assert "of which over the per-customer cap (held back, not worked) 50 " in funnel
    assert "of which withdrawn, carried from an earlier cycle 100" in funnel
    # The cap bounds what was worked after it.
    sars = ops["sars_filed"]
    assert f"SARs filed {sars:,} BOUNDED BY: tm_max_alerts_per_customer" in funnel
    assert "TM rule alerts = customer + non-customer dispositions - withdrawn" in funnel
    assert "dispositions sum to customer + non-customer dispositions" in funnel
    assert "differ" not in funnel


def test_continuous_totals_name_their_scope():
    record = _covered()
    record["financial_scoring"].update(total_alerts=39075, fp_rate=0.9)
    text = _plain(_render_dict(record))
    assert "Total alerts over the rules continuous mode runs: 39,075" in text
    assert "Overall off-target rate (covered)" in text


# The AML continuous scorecard shows the per-rule counts gold-refresh
# measured, and per-rule recall whenever the run carries scoring data.


def _metrics(run_id="20260925-000000-abcdef", **kw):
    return PipelineMetrics(
        run_id=run_id,
        deployment_name="p14",
        start_time=datetime(2026, 9, 25, 0, 0, 0),
        end_time=datetime(2026, 9, 25, 0, 30, 0),
        **kw,
    )


def _aml_continuous(scoring=None):
    gold = StreamingJobMetrics(
        job_name="lakebench-gold-refresh",
        job_type="gold-refresh",
        ttd_by_rule={
            "W2_structuring": {"alerts": 17993, "p50_seconds": 200.0},
            "W17_layering_chain": {"alerts": 215296, "p50_seconds": 470.0},
        },
        success=True,
    )
    return _metrics(
        success=True,
        streaming=[gold],
        config_snapshot={"workload": {"schema": "financial"}, "pipeline_mode": "sustained"},
        financial_scoring=scoring,
    )


def _scorecard_text(m):
    from lakebench.reports.scorecard import get_scorecard_block

    html = get_scorecard_block("financial").render_detail_html(m)
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))


def test_aml_continuous_renders_per_rule_recall_from_scoring():
    scoring = {
        "total_alerts": 233289,
        "fp_rate": 0.5,
        "typologies": [
            {
                "typology_type": "micro_structuring",
                "recall": 0.98,
                "incidental_recall": 0.99,
                "detection_status": "scored",
            },
            {
                "typology_type": "stack",
                "recall": 0.75,
                "incidental_recall": 0.8,
                "detection_status": "scored",
            },
        ],
    }
    text = _scorecard_text(_aml_continuous(scoring))
    assert "W2_structuring micro_structuring 17,993 98.0%" in text
    assert "W17_layering_chain stack 215,296 75.0%" in text
    assert "Recall is not scored" not in text


# ---------------------------------------------------------------------------
# Rule labels in the scorecard and the limits panel
# ---------------------------------------------------------------------------


def _text(run_id: str) -> str:
    return _plain(render(run_id))


def _section(text: str, start: str, end: str) -> str:
    i = text.index(start)
    return text[i : text.index(end, i + len(start))]


def test_continuous_excluded_rules_are_not_no_data_and_counted():
    """A record keeps the rules its run excluded: ebb26f ran before W5 and
    W6 joined continuous, so they read excluded, never no data, and the limits
    panel counts the excluded rules that did not run."""
    from lakebench.metrics.storage import MetricsStorage
    from lakebench.metrics.verdict import continuous_excluded_rules

    record = load_record("ebb26f")
    excluded = continuous_excluded_rules(
        MetricsStorage.__new__(MetricsStorage)._dict_to_metrics(record)
    )
    assert {"W5_sanctions_match", "W6_pep_counterparty"} <= excluded
    text = _text("ebb26f")
    table = _section(text, "Detection Scorecard", "Continuous run: counts")
    for rule in excluded:
        row = re.search(rf"{rule} \S+ (.*?)(?= W\d|$)", table)
        assert row and "excluded in continuous mode" in row.group(1), rule
    assert "no data" not in table
    executed = set(record["experiment"]["rules"]["executed"])
    not_run = [r for r in excluded if r not in executed]
    panel = _section(text, "Limits", "Generated by Lakebench")
    assert f"{len(not_run)} detection rules not run in continuous mode" in panel


def test_aml_recall_labelled_and_skips_counted():
    record = load_record("1320bd")
    skipped = record["experiment"]["rules"]["skipped"]
    check = record["financial_scoring"]["subject_customer_check"]
    text = _text("1320bd")
    panel = _section(text, "Limits", "Generated by Lakebench")
    names = ", ".join(f"{k} ({v})" for k, v in sorted(skipped.items()))
    assert f"{len(skipped)} detection rule(s) skipped: {names}" in panel
    assert "AML recall is uncalibrated and in-sample" in panel
    assert "Recall (uncalibrated, in-sample)" in text
    assert (
        f"Subject customer check: {check['status']} ({check['subjects']:,} planted subjects" in text
    )


def test_rescreen_only_instances_left_out_are_counted_on_the_page():
    """Covered recall leaves out the sanctions instances only a rescreen
    finds (continuous W5 screens on arrival); the page says how many."""
    from lakebench.benchmark.aml_queries import RULE_TARGETS

    record = load_record("ebb26f")
    typ = RULE_TARGETS["W5_sanctions_match"]
    record["financial_scoring"] = {
        "mode": "covered",
        "status": "scored",
        "covered": {
            "rules": [{"rule_id": "W5_sanctions_match", "status": "ran", "reason": None}],
            "typologies": [
                {
                    "typology_type": typ,
                    "recall_covered": 0.5,
                    "covered_instances": 10,
                    "corpus_instances": 20,
                    "coverage": 0.5,
                    "rescreen_only_excluded": 3,
                    "detection_status": "scored",
                    "designated_rules": "W5_sanctions_match",
                }
            ],
        },
    }
    text = _plain(_render_dict(record))
    assert "3 rescreen-only instances left out" in text
