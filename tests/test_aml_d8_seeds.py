"""D8 replicate calibration seeds and the registered-look record (prereg 3.6.0).

The replicate seeds (corpora.calibration_replicate_seeds) must not alias any
registered or spent seed through the generator's seed arithmetic, and must
pass the AML seed guard. A registered evaluation or robustness look records
its seed when it starts and its report sha256 before any verdict is printed;
every recorded seed is spent.
"""

from __future__ import annotations

import itertools
import json
from pathlib import Path

import numpy as np
import pytest

from lakebench.config import datagen_seed as ds
from tests.fixtures import heldout_test_seeds as ts

ROOT = Path(__file__).resolve().parents[1]
PREREG = json.loads((ROOT / "src/lakebench/spark/data/aml/aml_preregistration.json").read_text())
CORPORA = PREREG["corpora"]
# The plaintext held-out keys are dropped so no assertion can print them.
for _k in ("evaluation_seed", "robustness_seed"):
    CORPORA.pop(_k, None)
REPLICATES = CORPORA["calibration_replicate_seeds"]
# The evaluation and robustness seeds are known only as salted hashes, so the
# arithmetic checks below cover the calibration and spent seeds; the
# replicates were checked against the held-out seeds when prereg 3.6.0
# registered them, and test_replicates_are_not_held_out checks them by hash.
FIXED = sorted({CORPORA["calibration_seed"], *CORPORA["spent_seeds"]})
# Test-only held-out seeds (tests/fixtures/heldout_test.json) for the look record.
EV, RB = ts.TEST_EVALUATION_SEED, ts.TEST_ROBUSTNESS_SEED
TID_SEED_STRIDE = 100_000_000  # datagen_rs::typology::TID_SEED_STRIDE
N_TIDS = 15  # datagen_rs typology tids 0..=14
SALT_SPAN = 2048  # datagen salts are seed + offsets below this (world.rs, kyc.rs, realism.rs)
POPULATION_BITS = 24  # 2^24 > round(111111 x 100) entities at scale 100


def _gap_ok(a: int, b: int) -> bool:
    r = abs(a - b) % TID_SEED_STRIDE
    return min(r, TID_SEED_STRIDE - r) >= PREREG["seed_guard"]["max_n_inst_scale100"]


@pytest.fixture(autouse=True)
def _fixture_heldout(monkeypatch):
    ts.use_fixture(monkeypatch)


def test_replicate_seed_set_is_clean():
    # No replicate is a held-out seed.
    heldout = ds.load_heldout()
    for s in REPLICATES:
        assert ds.heldout_role(s, heldout) is None, s
    # The replicates are distinct and share nothing with calibration or spent
    # seeds.
    assert len(REPLICATES) == len(set(REPLICATES))
    assert not set(REPLICATES) & set(FIXED)


@pytest.mark.parametrize("seed", REPLICATES)
def test_replicate_passes_the_seed_guard(seed):
    assert ds.aml_seed_error(CORPORA, seed) is None
    for other in [*FIXED, *REPLICATES]:
        if other != seed:
            assert _gap_ok(seed, other), (seed, other)
            assert abs(seed - other) > 2 * SALT_SPAN, (seed, other)


def test_replicates_cannot_alias_through_xor_salted_hashes():
    offs = np.arange(SALT_SPAN, dtype=np.int64)
    for a in REPLICATES:
        for b in [*FIXED, *REPLICATES]:
            if a == b:
                continue
            x = (np.int64(a) + offs)[:, None] ^ (np.int64(b) + offs)[None, :]
            assert int(np.abs(x).min()) >= 1 << POPULATION_BITS, (a, b)


def _splitmix64(x):
    x = np.asarray(x, dtype=np.uint64)
    with np.errstate(over="ignore"):
        z = x + np.uint64(0x9E3779B97F4A7C15)
        z = (z ^ (z >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
        z = (z ^ (z >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
    return z ^ (z >> np.uint64(31))


def _sorted_unique(a):
    # np.unique's hash path is two orders of magnitude slower than a sort on
    # these 3M-element uint64 arrays.
    a = np.sort(a)
    return a[np.concatenate(([True], a[1:] != a[:-1]))]


def test_replicate_instance_seeds_are_disjoint_at_scale_100():
    """D10 for the new seeds: typology.rs iseed = splitmix64(seed ^
    splitmix64(0xF100 + tid x TID_SEED_STRIDE + j)), n_inst up to
    seed_guard.max_n_inst_scale100 per tid."""
    n = PREREG["seed_guard"]["max_n_inst_scale100"]
    j = np.arange(n, dtype=np.uint64)
    inner = _splitmix64(
        np.concatenate(
            [
                np.uint64(0xF100) + np.uint64(t) * np.uint64(TID_SEED_STRIDE) + j
                for t in range(N_TIDS)
            ]
        )
    )
    sets = {s: _sorted_unique(_splitmix64(np.uint64(s) ^ inner)) for s in [*FIXED, *REPLICATES]}
    for a, b in itertools.combinations(sets, 2):
        if a in REPLICATES or b in REPLICATES:
            assert len(np.intersect1d(sets[a], sets[b], assume_unique=True)) == 0, (a, b)


def test_replicates_are_calibration_to_the_gate():
    from lakebench.aml.fidelity_gate import corpus_role

    for s in REPLICATES:
        assert corpus_role(s, PREREG) == "calibration"
    assert corpus_role(7777, PREREG) == "other"


# ---------------------------------------------------------------------------
# Registered-look record
# ---------------------------------------------------------------------------


@pytest.fixture
def record(tmp_path):
    p = tmp_path / ds.LOOKS_FILENAME
    p.write_text(json.dumps({"_doc": "test", "looks": []}))
    return p


def test_claim_then_complete_spends_the_seed(record):
    ev = EV
    ds.claim_look("evaluation", ev, {"out": "/x/gate.json"}, path=record)
    assert ev in ds.recorded_seeds(record)
    merged = ds.with_recorded_looks(CORPORA, record)
    assert "spent" in ds.aml_seed_error(merged, ev, "evaluation", [ev], claim_verified=True)
    with pytest.raises(ValueError, match="already has a recorded look"):
        ds.claim_look("evaluation", ev, path=record)
    e = ds.complete_look("evaluation", ev, "a" * 64, "/x/gate.json", path=record)
    assert e["state"] == "complete" and e["report_sha256"] == "a" * 64
    with pytest.raises(ValueError, match="already complete"):
        ds.complete_look("evaluation", ev, "b" * 64, "/x/gate.json", path=record)
    assert ds.load_looks(record)[0]["report_sha256"] == "a" * 64


def test_complete_without_a_started_look_is_refused(record):
    rb = RB
    with pytest.raises(ValueError, match="no started look"):
        ds.complete_look("robustness", rb, "c" * 64, "/x/r.json", path=record)
    assert ds.recorded_seeds(record) == frozenset()


def test_role_mismatch_and_calibration_are_refused(record):
    ev = EV
    ds.claim_look("evaluation", ev, path=record)
    with pytest.raises(ValueError, match="claimed as"):
        ds.complete_look("robustness", ev, "d" * 64, "/x", path=record)
    with pytest.raises(ValueError, match="only"):
        ds.claim_look("calibration", CORPORA["calibration_seed"], path=record)


def test_malformed_or_missing_record_fails_closed(record, monkeypatch, tmp_path):
    record.write_text(json.dumps({"looks": [{"seed": str(EV), "role": "evaluation"}]}))
    with pytest.raises(ValueError, match="malformed"):
        ds.load_looks(record)
    record.write_text(json.dumps({"looks": {}}))
    with pytest.raises(ValueError):
        ds.recorded_seeds(record)
    monkeypatch.setattr(ds, "_PREREG_PATH", tmp_path / "nowhere" / "prereg.json")
    with pytest.raises(FileNotFoundError):
        ds.looks_path()


def _runner():
    from tests.conftest import exec_repo_script

    return exec_repo_script(ROOT / "scripts/aml_gate.py", "aml_gate_runner")


def test_registered_look_records_the_hash_before_printing_the_verdict(
    record, tmp_path, monkeypatch
):
    mod = _runner()
    ev = EV
    ds.claim_look("evaluation", ev, path=record)
    real_complete = ds.complete_look
    monkeypatch.setattr(
        ds, "complete_look", lambda *a, **k: real_complete(*a, **{**k, "path": record})
    )
    monkeypatch.setattr(ds, "load_predictions", lambda *a, **k: ({}, "p" * 64))
    out = tmp_path / "gate.json"
    printed = []

    def summary(report):
        # The verdict lines are generated only after the record holds the hash.
        entry = ds.load_looks(record)[0]
        assert entry["state"] == "complete"
        import hashlib

        assert entry["report_sha256"] == hashlib.sha256(out.read_bytes()).hexdigest()
        return ["VERDICT"]

    ok = mod.emit_report(
        {"verdict": "ok"},
        out,
        "evaluation",
        ev,
        summary,
        print_fn=printed.append,
        predictions_sha="p" * 64,
    )
    assert ok is True and "VERDICT" in printed


def test_registered_look_withholds_the_verdict_when_the_record_fails(tmp_path, monkeypatch):
    mod = _runner()

    def boom(*a, **k):
        raise OSError("read-only record")

    monkeypatch.setattr(ds, "complete_look", boom)
    monkeypatch.setattr(ds, "load_predictions", lambda *a, **k: ({}, "p" * 64))
    printed = []

    def summary(report):
        raise AssertionError("the verdict must not be printed")

    ok = mod.emit_report(
        {"verdict": "ok"},
        tmp_path / "gate.json",
        "evaluation",
        EV,
        summary,
        print_fn=lambda *a, **k: printed.append(a[0]),
        predictions_sha="p" * 64,
    )
    assert ok is False and any("verdict withheld" in p for p in printed)


def test_registered_look_withholds_the_verdict_when_predictions_change(
    record, tmp_path, monkeypatch
):
    mod = _runner()
    ev = EV
    ds.claim_look("evaluation", ev, path=record)
    monkeypatch.setattr(ds, "load_predictions", lambda *a, **k: ({}, "q" * 64))
    printed = []

    def summary(report):
        raise AssertionError("the verdict must not be printed")

    ok = mod.emit_report(
        {"verdict": "ok"},
        tmp_path / "gate.json",
        "evaluation",
        ev,
        summary,
        print_fn=lambda *a, **k: printed.append(a[0]),
        predictions_sha="p" * 64,
    )
    assert ok is False and any("predictions changed" in p for p in printed)
    assert ds.load_looks(record)[0]["state"] == "started"


# ---------------------------------------------------------------------------
# Level-2 predictions record (#46 D-8)
# ---------------------------------------------------------------------------


def _pred_doc(**over):
    pred = {
        "prereg_sha256": "s" * 64,
        "generator_image": "img@sha256:" + "a" * 64,
        "pi_level": 0.95,
        "typologies": {"gather_scatter": {"predicted_ap": 0.7, "pi": [0.6, 0.8]}},
    }
    pred.update(over)
    return {"predictions": pred}


def test_predictions_are_validated(tmp_path):
    p = tmp_path / ds.PREDICTIONS_FILENAME
    p.write_text(json.dumps(_pred_doc()))
    pred, sha = ds.load_predictions(p, typologies=["gather_scatter"])
    import hashlib

    assert sha == hashlib.sha256(p.read_bytes()).hexdigest()
    with pytest.raises(ValueError, match="no prediction"):
        ds.load_predictions(p, typologies=["gather_scatter", "stack"])
    bad = _pred_doc(typologies={"gather_scatter": {"predicted_ap": 0.9, "pi": [0.6, 0.8]}})
    p.write_text(json.dumps(bad))
    with pytest.raises(ValueError, match="malformed"):
        ds.load_predictions(p)
    p.write_text(json.dumps(_pred_doc(generator_image="")))
    with pytest.raises(ValueError, match="generator_image"):
        ds.load_predictions(p)


@pytest.fixture
def predictions_file(tmp_path, monkeypatch):
    p = tmp_path / ds.PREDICTIONS_FILENAME
    monkeypatch.setattr(ds, "predictions_path", lambda: p)
    return p


def _registered_predictions(**over):
    from lakebench.aml.fidelity_gate import in_scope_typologies, load_preregistration

    prereg, sha = load_preregistration()
    per = {t: {"predicted_ap": 0.7, "pi": [0.6, 0.8]} for t in in_scope_typologies(prereg)}
    return _pred_doc(**{"prereg_sha256": sha, "typologies": per, "generator_image": IMAGE, **over})


IMAGE = "img@sha256:" + "a" * 64


def test_look_refused_without_committed_predictions(predictions_file):
    predictions_file.write_text(json.dumps({"_doc": "no predictions block"}))
    with pytest.raises(ValueError):
        ds.load_predictions()
    assert _runner().predictions_error(IMAGE) is not None


@pytest.mark.parametrize(
    "over, image, refused",
    [
        pytest.param({}, IMAGE, False, id="matching"),
        pytest.param({"prereg_sha256": "0" * 64}, IMAGE, True, id="prereg-changed"),
        pytest.param({}, "other@sha256:" + "b" * 64, True, id="image-differs"),
    ],
)
def test_look_predictions_must_match_prereg_and_image(predictions_file, over, image, refused):
    predictions_file.write_text(json.dumps(_registered_predictions(**over)))
    assert (_runner().predictions_error(image) is not None) is refused


def test_replication_reports_observed_against_the_interval():
    pred = _pred_doc()["predictions"]
    rep = ds.replication({"gather_scatter": {"ap": 0.85}}, pred)
    assert rep["gated"] is False
    assert rep["typologies"]["gather_scatter"]["inside_pi"] is False
    rep = ds.replication({"gather_scatter": {"ap": 0.65}}, pred)
    assert rep["typologies"]["gather_scatter"]["inside_pi"] is True


def test_level2_reports_the_original_four_beside_k_of_6():
    from lakebench.aml.fidelity_gate import _level2

    beh = PREREG["behavioural_subset"]
    in_band = {"gather_scatter", "dormant_reactivation", "micro_structuring", "corridor_high_risk"}
    per = {
        t: {"status": "ok", "in_band": t in in_band, "underpowered": False, "leakage_pass": True}
        for t in beh
    }
    out = _level2(per, PREREG)
    assert out["k_in_band"] == 4 and out["holds_on_this_corpus"] is True
    four = out["original_four"]
    assert four["gated"] is False and four["n"] == 4 and four["k_required"] == 3
    assert four["k_in_band"] == 2 and four["holds_on_this_corpus"] is False


@pytest.mark.parametrize("dirty", [False, True], ids=["clean", "dirty"])
def test_registered_look_needs_a_clean_checkout(tmp_path, monkeypatch, dirty):
    import subprocess

    git = ["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "init", "-q"], check=True)
    (tmp_path / "tracked.json").write_text("{}")
    subprocess.run([*git, "add", "tracked.json"], check=True)
    subprocess.run([*git, "-c", "commit.gpgsign=false", "commit", "-q", "-m", "x"], check=True)
    if dirty:
        (tmp_path / "tracked.json").write_text('{"changed": 1}')
    mod = _runner()
    monkeypatch.setattr(mod, "ROOT", tmp_path)
    assert (mod.clean_checkout_error() is not None) is dirty


def test_out_of_tree_ledger_keeps_a_seed_spent(tmp_path, monkeypatch):
    mod = _runner()
    monkeypatch.setenv("LB_AML_LOOKS_LEDGER", str(tmp_path / "ledger.jsonl"))
    # The ledger is under test; the git-history half needs a full clone (CI
    # checks out at depth 1, where it refuses) and is tested on a temp repo.
    from lakebench.config import datagen_seed as ds

    monkeypatch.setattr(ds, "_look_commit", lambda rec, seed: None)
    ev = EV
    assert mod.seed_ever_recorded(ev) is None  # no ledger, no commit of the record
    mod.append_ledger({"role": "evaluation", "seed": ev})
    assert "ledger" in mod.seed_ever_recorded(ev)
    assert mod.seed_ever_recorded(RB) is None
