"""D8 pure helpers on known answers, in the fast tier: the weighted KS
statistic, the scale estimate's standard error and interval, the shard plan
check and the summary lines. The end-to-end D8 tests are in
test_aml_scale_invariance.py (slow tier)."""

from __future__ import annotations

import copy
import json

import numpy as np
import pytest

pytest.importorskip("scipy")

from scipy.stats import ks_2samp  # noqa: E402
from scipy.stats import t as student_t  # noqa: E402

from lakebench.aml import fidelity_gate as fg  # noqa: E402
from lakebench.aml import scale_invariance as si  # noqa: E402

PREREG = json.loads(si._packaged_prereg_path().read_text())
SI = PREREG["scale_invariance"]
N_SHARDS = SI["n_shards"]


def _logit(p):
    return float(np.log(p / (1 - p)))


# ---------------------------------------------------------------------------
# weighted_ks
# ---------------------------------------------------------------------------


def test_ks_of_identical_samples_is_zero_and_of_disjoint_samples_is_one():
    x = [1.0, 2.0, 3.0]
    assert si.weighted_ks(x, [1, 1, 1], x, [1, 1, 1]) == 0.0
    assert si.weighted_ks([1, 2], [1, 1], [10, 11], [1, 1]) == 1.0


def test_ks_known_answer_with_equal_weights():
    # F_a steps 1/3 at 1, 2, 3; F_b steps 1/2 at 2 and 3. At x=1: |1/3 - 0|;
    # at x=2: |2/3 - 1/2|; at x=3: 0. The sup is 1/3.
    assert si.weighted_ks([1, 2, 3], [1, 1, 1], [2, 3], [1, 1]) == pytest.approx(1 / 3)


def test_ks_matches_scipy_on_unweighted_samples():
    rng = np.random.default_rng(3)
    a, b = rng.normal(size=300), rng.normal(0.3, 1.2, size=200)
    got = si.weighted_ks(a, np.ones(300), b, np.ones(200))
    assert got == pytest.approx(ks_2samp(a, b).statistic)


def test_ks_weights_shift_mass_and_scale_does_not_matter():
    a, b = [0.0, 1.0], [0.0, 1.0]
    # All of a's mass on 0 against b's even split: |1 - 1/2| at x = 0.
    assert si.weighted_ks(a, [1, 0.0], b, [1, 1]) == pytest.approx(0.5)
    assert si.weighted_ks(a, [3, 1], b, [30, 10]) == 0.0


def test_ks_treats_nan_as_a_point_mass_below_every_finite_value():
    nan = float("nan")
    # a is 1/2 NaN, b has none: the gap at the NaN point is 1/2.
    assert si.weighted_ks([nan, 1.0], [1, 1], [1.0, 1.0], [1, 1]) == pytest.approx(0.5)
    # Equal NaN shares in both agree.
    assert si.weighted_ks([nan, 1.0], [1, 1], [nan, 1.0], [1, 1]) == 0.0
    # Below every finite value: against b = {0, 0, 0, 1}, a's NaN half is the
    # sup gap (0.5 at the NaN point); if NaN sat above, the gap would be 0.75.
    got = si.weighted_ks([nan, 1.0], [1, 1], [0.0, 0.0, 0.0, 1.0], [1, 1, 1, 1])
    assert got == pytest.approx(0.5)


# ---------------------------------------------------------------------------
# scale_estimate
# ---------------------------------------------------------------------------


def test_scale_estimate_bootstrap_dominates_when_runs_agree():
    runs = [{"logit": 0.5, "boot_sd_logit": 0.2}] * 4
    e = si.scale_estimate(runs, 0.95)
    assert e["n_runs"] == 4 and e["df"] == 3
    assert e["logit_mean"] == pytest.approx(0.5) and e["ap"] == pytest.approx(si.expit(0.5))
    assert e["se_bootstrap"] == pytest.approx(np.sqrt(4 * 0.04) / 4)
    assert e["se_between"] == 0.0 and e["se_source"] == "bootstrap"
    assert e["se"] == pytest.approx(0.1)


def test_scale_estimate_between_run_spread_dominates_when_runs_disagree():
    logits = [0.0, 1.0, 2.0]
    runs = [{"logit": x, "boot_sd_logit": 0.01} for x in logits]
    e = si.scale_estimate(runs, 0.9)
    assert e["se_between"] == pytest.approx(1.0 / np.sqrt(3))  # sd 1 over sqrt(n)
    assert e["se_source"] == "between" and e["se"] == e["se_between"]
    assert e["run_logits"] == logits
    crit = student_t.ppf(0.95, 2)
    assert e["t_crit"] == pytest.approx(crit)
    lo, hi = e["logit_ci"]
    assert (lo, hi) == pytest.approx((1.0 - crit * e["se"], 1.0 + crit * e["se"]))
    assert e["ap_ci"] == pytest.approx([si.expit(lo), si.expit(hi)])


def test_scale_estimate_interval_widens_with_the_confidence_level():
    runs = [{"logit": x, "boot_sd_logit": 0.1} for x in (0.2, 0.4, 0.3)]
    narrow, wide = si.scale_estimate(runs, 0.8), si.scale_estimate(runs, 0.99)
    assert wide["logit_ci"][0] < narrow["logit_ci"][0] < narrow["logit_ci"][1] < wide["logit_ci"][1]


# ---------------------------------------------------------------------------
# shard_plan_errors
# ---------------------------------------------------------------------------


@pytest.fixture
def prereg():
    p = copy.deepcopy(PREREG)
    p["behavioural_subset"], p["definitional_subset"] = ["beh", "def_b"][:1], []
    return p


def _plan(**over):
    plan = {
        "salt": SI["shard_salt"],
        "n_shards": N_SHARDS,
        "typologies": ["beh"],
        "spanning_instances": 0,
        "customers_per_shard": [1000] * N_SHARDS,
        "n_customers": 1000 * N_SHARDS,
        "largest_component": 3,
    }
    return {**plan, **over}


def test_registered_plan_has_no_errors(prereg):
    assert si.shard_plan_errors(_plan(), prereg) == []


@pytest.mark.parametrize("info", [None, "plan", [], 3])
def test_missing_plan_is_one_error(prereg, info):
    assert si.shard_plan_errors(info, prereg) == ["no shard plan recorded"]


def test_wrong_salt_or_shard_count_is_refused(prereg):
    assert any("salt or n_shards" in e for e in si.shard_plan_errors(_plan(salt="x"), prereg))
    bad = _plan(n_shards=N_SHARDS + 1)
    assert any("salt or n_shards" in e for e in si.shard_plan_errors(bad, prereg))


def test_plan_built_from_other_typologies_is_refused(prereg):
    errs = si.shard_plan_errors(_plan(typologies=["beh", "other"]), prereg)
    assert any("scored typologies" in e for e in errs)
    # The registered list is compared sorted.
    prereg["behavioural_subset"] = ["b", "a"]
    ok = _plan(typologies=sorted(fg.in_scope_typologies(prereg)))
    assert si.shard_plan_errors(ok, prereg) == []


def test_any_spanning_instance_is_refused(prereg):
    errs = si.shard_plan_errors(_plan(spanning_instances=2), prereg)
    assert errs == ["2 instance(s) span shards"]
    assert si.shard_plan_errors(_plan(spanning_instances=None), prereg)


@pytest.mark.parametrize(
    "over",
    [
        {"customers_per_shard": None},
        {"customers_per_shard": [1000] * (N_SHARDS - 1)},
        {"customers_per_shard": [1000] * (N_SHARDS - 1) + [0]},
        {"n_customers": 0},
        {"n_customers": None},
    ],
)
def test_missing_or_empty_shards_are_refused(prereg, over):
    errs = si.shard_plan_errors(_plan(**over), prereg)
    assert "customers_per_shard missing or a shard is empty" in errs


def test_shard_balance_is_the_largest_over_the_mean(prereg):
    limit = SI["shard_balance_max_ratio"]
    total = 1000 * N_SHARDS
    just_under = [int(1000 * limit * 0.99)] + [0] * (N_SHARDS - 1)
    rest = (total - just_under[0]) // (N_SHARDS - 1)
    cps = [just_under[0]] + [rest] * (N_SHARDS - 1)
    mean = sum(cps) / N_SHARDS
    assert max(cps) / mean <= limit
    assert si.shard_plan_errors(_plan(customers_per_shard=cps, n_customers=sum(cps)), prereg) == []
    over = [int(1000 * limit * 1.2)] + [rest] * (N_SHARDS - 1)
    errs = si.shard_plan_errors(_plan(customers_per_shard=over, n_customers=sum(over)), prereg)
    assert any("shard_balance_max_ratio" in e for e in errs)


def test_a_giant_component_means_the_instance_graph_percolates(prereg):
    n = 1000 * N_SHARDS
    cap = SI["largest_component_share_max"]
    assert si.shard_plan_errors(_plan(largest_component=int(n * cap)), prereg) == []
    errs = si.shard_plan_errors(_plan(largest_component=int(n * cap) + 50), prereg)
    assert any("percolates" in e for e in errs)
    assert any(
        "percolates" in e for e in si.shard_plan_errors(_plan(largest_component=None), prereg)
    )


# ---------------------------------------------------------------------------
# summary_lines
# ---------------------------------------------------------------------------


def _gated_row(**over):
    row = {
        "ap_s2": 0.5, "ap_s10": 0.52, "ap_ci_s2": [0.4, 0.6], "ap_ci_s10": [0.42, 0.62],
        "logit_diff": 0.08, "logit_diff_ci_width": 0.3, "gated": True,
        "detectable_power": 0.8, "detectable_logit_shift": 0.4,
        "detectable_ap_shift": [-0.09, 0.1], "pass": True, "reasons": [],
    }  # fmt: skip
    return {**row, **over}


def test_summary_header_lists_errors_and_the_closing_caveat():
    lines = si.summary_lines({"verdict": "fail", "pass": False, "errors": ["a", "b"]})
    assert lines[0] == "D8 scale invariance: verdict fail pass=False"
    assert lines[1:3] == ["  error: a", "  error: b"]
    assert "not an equivalence test" in lines[-1]
    assert len(lines) == 4


def test_summary_gated_typology_line_shows_both_scales_and_detectable_shift():
    v = {"verdict": "pass", "pass": True, "typologies": {"stack": _gated_row()}}
    line = si.summary_lines(v)[1]
    assert line.startswith("  stack: AP s2=0.500 [0.400, 0.600] s10=0.520 [0.420, 0.620]")
    assert "dlogit=0.080 CI width=0.300" in line
    assert "detectable shift (power 0.8): logit 0.400, AP -0.090/+0.100" in line
    assert line.endswith("pass=True ")


def test_summary_out_of_band_typology_line_shows_sides_and_ratio():
    row = _gated_row(
        gated=False, side_s2="below", side_s10="above", ap_ratio=1.25, **{"pass": False},
        reasons=["out of band on opposite sides (below vs above)"],
    )  # fmt: skip
    line = si.summary_lines({"typologies": {"t": row}})[1]
    assert "out of band below/above, ratio 1.250" in line
    assert "detectable" not in line
    assert line.endswith("pass=False out of band on opposite sides (below vs above)")


def test_summary_unmeasured_typology_shows_only_pass_and_reasons():
    row = {"pass": False, "reasons": ["no s10 runs", "x"]}
    assert si.summary_lines({"typologies": {"t": row}})[1] == "  t: pass=False no s10 runs; x"


def test_summary_prints_none_for_missing_numbers():
    line = si.summary_lines({"typologies": {"t": _gated_row(logit_diff=None, ap_s2=None)}})[1]
    assert "AP s2=None " in line and "dlogit=None" in line


def test_summary_ks_line_names_the_worst_feature_and_the_failing_ones():
    feats = {
        "a": {"ks": 0.01, "pass": True},
        "b": {"ks": 0.2, "pass": False},
        "c": {"ks": 0.1, "pass": False},
    }
    ks = [x for x in si.summary_lines({"features": feats}) if "KS:" in x]
    assert ks == ["  KS: worst b=0.2000; failing: b, c"]
    ok = {"a": {"ks": 0.01, "pass": True}}
    assert "failing: none" in [x for x in si.summary_lines({"features": ok}) if "KS:" in x][0]
