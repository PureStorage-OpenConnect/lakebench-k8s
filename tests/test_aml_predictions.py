"""Level-2 predictions from the calibration runs: the interval's arithmetic and
every provenance refusal that stops predictions from being committed from an
unclean run. Runs are real report files plus real oof_scores parquet files."""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("scipy")
pytest.importorskip("pyarrow")

from scipy.stats import t as student_t  # noqa: E402

from lakebench.aml import fidelity_gate as fg  # noqa: E402
from lakebench.aml import predictions as pr  # noqa: E402
from lakebench.aml import scale_invariance as si  # noqa: E402

PREREG_PATH = si._packaged_prereg_path()
PREREG = json.loads(PREREG_PATH.read_text())
PREREG_SHA = hashlib.sha256(PREREG_PATH.read_bytes()).hexdigest()
CORPORA = PREREG["corpora"]
SEEDS = [int(CORPORA["calibration_seed"]), *map(int, CORPORA["calibration_replicate_seeds"])]
TYPOLOGIES = PREREG["behavioural_subset"]
N_ENTITIES = round(CORPORA["entities_per_scale_unit"] * CORPORA["gate_scale"])
IMAGE = "registry.example/datagen@sha256:" + "a" * 64


def _logit(p):
    return float(np.log(p / (1 - p)))


def _scores(seed, shift=0.0, rows=120):
    """One run's oof_scores: every typology, customers with 1 to 2 rows each."""
    rng = np.random.default_rng(seed)
    frames = []
    for t in TYPOLOGIES:
        y = (rng.random(rows) < 0.3).astype(int)
        score = rng.normal(size=rows) + (1.0 + shift) * y
        frames.append(
            pd.DataFrame(
                {
                    "typology": t,
                    "group": np.arange(rows) // 2,
                    "label": y,
                    "score": score,
                    "weight": 1.0,
                }
            )
        )
    return pd.concat(frames, ignore_index=True)


def _write_run(tmp_path, seed, scores, *, mutate=None, tag=None):
    tag = tag or str(seed)
    parquet = tmp_path / f"scores-{tag}.parquet"
    scores.to_parquet(parquet)
    fps = {
        t: fg.fingerprint(scores[scores["typology"] == t], fg.SCORES_FINGERPRINT_COLUMNS)
        for t in TYPOLOGIES
    }
    report = {
        "verdict": "ok",
        "prereg_sha256": PREREG_SHA,
        "corpus_role": "calibration",
        "unit": "customer_month",
        "libraries": {},
        "gate_code_sha256": si._gate_code_sha(),
        "features": list(PREREG["features"]),
        "passes": {
            "corpus_fully_keyed": True,
            "corpus_seed_verified": True,
            "registered_label_role": True,
        },
        "typologies": {t: {"status": "ok"} for t in TYPOLOGIES},
        "model_outputs": {"oof_scores": {"path": str(parquet), "fingerprint": fps}},
        "provenance": {
            "label_role": PREREG["unit_of_scoring"]["label_role"],
            "corpus_seed": seed,
            "corpus_seed_check": {"matched_share": 1},
            "corpus_scale": {"n_entities": N_ENTITIES},
            "adapter": "financial",
            "aml_features_sha256": "f" * 64,
            "model_versions": {"lightgbm": "4.5.0"},
            "generator_image": IMAGE,
            "sampling": {},
        },
    }
    if mutate:
        mutate(report)
    path = tmp_path / f"report-{tag}.json"
    path.write_text(json.dumps(report))
    return str(path)


@pytest.fixture(scope="module")
def runs_dir(tmp_path_factory):
    """Five clean calibration runs written once; tests that change one write
    their own copy of that run next to these."""
    d = tmp_path_factory.mktemp("calibration")
    reports = [_write_run(d, s, _scores(s, shift=0.1 * i)) for i, s in enumerate(SEEDS)]
    return d, reports


@pytest.fixture(scope="module")
def prediction(runs_dir):
    return pr.compute_predictions(runs_dir[1], prereg_path=str(PREREG_PATH))


def test_prediction_block_carries_method_provenance_and_inputs(prediction, runs_dir):
    p = prediction
    assert p["pi_level"] == PREREG["level2"]["predictions"]["pi_level"]
    assert p["method"] == PREREG["level2"]["predictions"]["method"]
    assert p["prereg_sha256"] == PREREG_SHA and p["prereg_version"] == PREREG.get("version")
    assert p["generator_image"] == IMAGE and p["model_versions"] == {"lightgbm": "4.5.0"}
    assert [i["seed"] for i in p["inputs"]] == sorted(SEEDS)
    by_seed = {i["seed"]: i for i in p["inputs"]}
    for seed, report in zip(SEEDS, runs_dir[1], strict=True):
        assert by_seed[seed]["report"] == report
        assert by_seed[seed]["sha256"] == hashlib.sha256(Path(report).read_bytes()).hexdigest()
    assert set(p["typologies"]) == set(TYPOLOGIES)
    assert p["created_utc"].endswith("Z") and len(p["created_utc"]) == 20


def test_interval_is_the_t_interval_for_one_further_run(prediction):
    q = (1 + prediction["pi_level"]) / 2
    for t, r in prediction["typologies"].items():
        n = len(SEEDS)
        lg = np.array([_logit(ap) for ap in r["run_aps"]])
        assert r["n_runs"] == n and len(r["run_aps"]) == n
        assert r["logit_mean"] == pytest.approx(lg.mean())
        assert r["predicted_ap"] == pytest.approx(si.expit(lg.mean()))
        assert r["s_run"] >= np.std(lg, ddof=1) - 1e-12
        half = student_t.ppf(q, n - 1) * r["s_run"] * np.sqrt(1 + 1 / n)
        lo, hi = r["pi"]
        assert _logit(hi) - r["logit_mean"] == pytest.approx(half)
        assert r["logit_mean"] - _logit(lo) == pytest.approx(half)
        assert 0 < lo < r["predicted_ap"] < hi < 1, t


def test_s_run_is_the_larger_of_between_run_and_bootstrap_spread(runs_dir, monkeypatch):
    calls = {"n": 0}

    def fake(arrays, iterations, rng, spread):
        calls["n"] += 1
        i = (calls["n"] - 1) % len(SEEDS)
        return {"ap": 0.5, "logit": [0.0, 0.2, 0.4, 0.6, 0.8][i], "boot_sd_logit": spread}

    lg = np.array([0.0, 0.2, 0.4, 0.6, 0.8])
    between = float(np.std(lg, ddof=1))
    # Runs are visited in seed order for each typology, so the stat is per run.
    monkeypatch.setattr(si, "run_logit_stats", lambda a, it, r: fake(a, it, r, 0.01))
    small = pr.compute_predictions(runs_dir[1], prereg_path=str(PREREG_PATH))
    assert small["typologies"][TYPOLOGIES[0]]["s_run"] == pytest.approx(between)
    calls["n"] = 0
    monkeypatch.setattr(si, "run_logit_stats", lambda a, it, r: fake(a, it, r, 1.0))
    big = pr.compute_predictions(runs_dir[1], prereg_path=str(PREREG_PATH))
    assert big["typologies"][TYPOLOGIES[0]]["s_run"] == pytest.approx(1.0)  # rms of equal sds


def test_report_order_does_not_change_the_prediction(runs_dir, prediction):
    again = pr.compute_predictions(list(reversed(runs_dir[1])), prereg_path=str(PREREG_PATH))
    assert again["typologies"] == prediction["typologies"]
    assert again["inputs"] == prediction["inputs"]


def test_refuses_any_preregistration_but_the_packaged_one(runs_dir, tmp_path):
    other = copy.deepcopy(PREREG)
    other["power"]["ci_level"] = 0.5
    path = tmp_path / "prereg.json"
    path.write_text(json.dumps(other))
    with pytest.raises(ValueError, match="packaged pre-registration only"):
        pr.compute_predictions(runs_dir[1], prereg_path=str(path))


def test_refuses_a_missing_or_extra_calibration_run(runs_dir):
    with pytest.raises(ValueError, match="exactly seeds"):
        pr.compute_predictions(runs_dir[1][:-1], prereg_path=str(PREREG_PATH))
    with pytest.raises(ValueError, match="exactly seeds"):
        pr.compute_predictions([*runs_dir[1], runs_dir[1][0]], prereg_path=str(PREREG_PATH))


def _replace_last(runs_dir, tmp_path, mutate, scores=None, tag="bad"):
    d, reports = runs_dir
    scores = scores if scores is not None else _scores(SEEDS[-1], shift=0.4)
    return [*reports[:-1], _write_run(tmp_path, SEEDS[-1], scores, mutate=mutate, tag=tag)]


@pytest.mark.parametrize(
    "mutate,match",
    [
        (lambda r: r.update(verdict="fail"), "verdict"),
        (lambda r: r["passes"].update(corpus_seed_verified=False), "corpus_seed_verified"),
        (lambda r: r.update(corpus_role="evaluation"), "corpus_role"),
        (lambda r: r.update(prereg_sha256="0" * 64), "different pre-registration"),
        (lambda r: r["provenance"].update(diagnostic=True), "diagnostic"),
        (lambda r: r["provenance"].update(generator_image="datagen:latest"), "digest-pinned"),
        (lambda r: r["provenance"]["corpus_seed_check"].update(matched_share=0.5), "matched_share"),
        (lambda r: r.update(features=["x"]), "feature list"),
        (
            lambda r: r["provenance"].update(sampling={"customer": {"negative_fraction": 0.1}}),
            "negative_fraction",
        ),
    ],
)
def test_refuses_a_run_that_fails_provenance(runs_dir, tmp_path, mutate, match):
    reports = _replace_last(runs_dir, tmp_path, mutate)
    with pytest.raises(ValueError, match=match) as e:
        pr.compute_predictions(reports, prereg_path=str(PREREG_PATH))
    assert "report-bad.json" in str(e.value)


@pytest.mark.parametrize(
    "mutate,match",
    [
        (lambda r: r["provenance"].update(adapter="other"), "differ in adapter"),
        (
            lambda r: r["provenance"].update(model_versions={"lightgbm": "9"}),
            "differ in model_versions",
        ),
        (
            lambda r: r["provenance"].update(generator_image=IMAGE[:-1] + "b"),
            "differ in generator_image",
        ),
        (
            lambda r: r["provenance"]["corpus_scale"].update(n_entities=N_ENTITIES * 5),
            "differ in n_entities",
        ),
        (lambda r: r.update(gate_code_sha256="1" * 64), "differ in gate_code_sha256"),
    ],
)
def test_refuses_runs_that_differ_in_a_shared_fact(runs_dir, tmp_path, mutate, match):
    reports = _replace_last(runs_dir, tmp_path, mutate)
    with pytest.raises(ValueError, match=match):
        pr.compute_predictions(reports, prereg_path=str(PREREG_PATH))


def test_refuses_runs_not_at_the_gate_scale(tmp_path):
    d = tmp_path
    reports = [
        _write_run(
            d,
            s,
            _scores(s),
            mutate=lambda r: r["provenance"]["corpus_scale"].update(n_entities=999),
        )
        for s in SEEDS
    ]
    with pytest.raises(ValueError, match="not at corpora.gate_scale"):
        pr.compute_predictions(reports, prereg_path=str(PREREG_PATH))


def test_refuses_runs_scored_by_other_gate_code(tmp_path):
    reports = [
        _write_run(tmp_path, s, _scores(s), mutate=lambda r: r.update(gate_code_sha256="1" * 64))
        for s in SEEDS
    ]
    with pytest.raises(ValueError, match="other fidelity_gate code"):
        pr.compute_predictions(reports, prereg_path=str(PREREG_PATH))


def test_refuses_scores_that_do_not_match_the_recorded_fingerprint(runs_dir, tmp_path):
    stale = _scores(SEEDS[-1], shift=0.4)
    reports = _replace_last(runs_dir, tmp_path, None, scores=stale, tag="stale")
    # Overwrite the parquet the report points at with other scores.
    other = _scores(SEEDS[-1] + 1, shift=0.4)
    other.to_parquet(tmp_path / "scores-stale.parquet")
    with pytest.raises(ValueError, match="do not match the fingerprint"):
        pr.compute_predictions(reports, prereg_path=str(PREREG_PATH))


def test_refuses_a_typology_whose_status_is_not_ok(runs_dir, tmp_path):
    t = TYPOLOGIES[0]
    reports = _replace_last(
        runs_dir, tmp_path, lambda r: r["typologies"][t].update(status="insufficient_positives")
    )
    with pytest.raises(ValueError, match=rf"{t} status 'insufficient_positives'"):
        pr.compute_predictions(reports, prereg_path=str(PREREG_PATH))


def test_refuses_an_undefined_bootstrap(runs_dir, monkeypatch):
    monkeypatch.setattr(
        si,
        "run_logit_stats",
        lambda a, it, r: {"ap": 0.5, "logit": 0.0, "boot_sd_logit": None},
    )
    with pytest.raises(ValueError, match="bootstrap undefined"):
        pr.compute_predictions(runs_dir[1], prereg_path=str(PREREG_PATH))


def test_refuses_a_report_without_the_oof_scores_path(runs_dir, tmp_path):
    reports = _replace_last(runs_dir, tmp_path, lambda r: r["model_outputs"].pop("oof_scores"))
    with pytest.raises(ValueError, match="model_outputs.oof_scores"):
        pr.compute_predictions(reports, prereg_path=str(PREREG_PATH))
