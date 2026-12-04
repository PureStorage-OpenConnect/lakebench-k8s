"""Loop mode's gold: the script each mode runs for gold-finalize, and the pure
helpers of the loop's gold script (the run id it reads, where its state lives,
which iteration rescreens a list publication, what a manifest must say before
the next iteration trusts it, and its log lines).

The script's detections are checked against full passes in
tests/spark/test_loop_gold.py.
"""

from __future__ import annotations

import json

import pytest

from lakebench.modules.pipeline_engines.spark.job import JobType, SparkJobManager
from tests.conftest import make_config
from tests.fixtures.spark_helpers import _mock_k8s

RECIPE = "polaris-iceberg-spark-trino"
RUN = "run-20261101-000000-abc123"
DAY_US = 86_400_000_000
BASE_DAY = 19_723  # 2024-01-01 in days since the epoch


def _config(mode):
    pipeline = {"mode": mode}
    workload = {"schema": "financial"}
    if mode == "loop":
        pipeline["cycles"] = 4
        workload["loop"] = {}
    return make_config(recipe=RECIPE, architecture={"pipeline": pipeline}, workload=workload)


def _spec(mode, job_type, cycle_env=None):
    manager = SparkJobManager(_config(mode), _mock_k8s())
    return manager._build_manifest(job_type, cycle_env=cycle_env)["spec"]


def _env(spec):
    return {e["name"]: e.get("value") for e in spec["driver"]["env"]}


# ---------------------------------------------------------------------------
# Which script a mode runs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("mode", "script"),
    [
        pytest.param("batch", "gold_finalize_financial.py", id="batch"),
        pytest.param("continuous", "gold_finalize_financial.py", id="continuous"),
        pytest.param("loop", "loop_gold_financial.py", id="loop"),
    ],
)
def test_gold_finalize_runs_the_script_of_its_mode(mode, script):
    spec = _spec(mode, JobType.GOLD_FINALIZE, {"LB_RUN_ID": f"{RUN}-c2"})
    assert spec["mainApplicationFile"] == f"local:///opt/spark/scripts/{script}"


@pytest.mark.parametrize("mode", ["batch", "continuous"])
def test_the_continuous_gold_refresh_script_is_the_same_in_every_mode_but_loop(mode):
    spec = _spec(mode, JobType.GOLD_REFRESH)
    assert spec["mainApplicationFile"] == "local:///opt/spark/scripts/gold_refresh_financial.py"


def test_a_loop_gold_stage_gets_the_environment_of_the_batch_one():
    """The loop's gold script reads its place in the run from the run id every
    stage carries, so the stage gets no variable the batch stage does not."""
    cycle = {"LB_RUN_ID": f"{RUN}-c2"}
    loop = _env(_spec("loop", JobType.GOLD_FINALIZE, cycle))
    batch = _env(_spec("batch", JobType.GOLD_FINALIZE, cycle))
    assert set(loop) == set(batch)
    assert loop["LB_RUN_ID"] == f"{RUN}-c2"
    assert loop["LB_GOLD_URI"].startswith("s3a://")


@pytest.mark.parametrize("mode", ["batch", "continuous"])
def test_batch_and_continuous_gold_get_no_loop_environment(mode):
    env = _env(_spec(mode, JobType.GOLD_FINALIZE, {"LB_RUN_ID": f"{RUN}-c2"}))
    assert [name for name in env if name.startswith("LB_LOOP_")] == []


def test_the_stage_and_the_application_keep_their_names_in_loop_mode():
    manifest = SparkJobManager(_config("loop"), _mock_k8s())._build_manifest(
        JobType.GOLD_FINALIZE, cycle_env={"LB_RUN_ID": f"{RUN}-c2"}
    )
    assert manifest["metadata"]["name"] == "lakebench-gold-finalize"
    assert JobType.GOLD_FINALIZE.value == "gold-finalize"


# ---------------------------------------------------------------------------
# Where the iteration is
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("stage_run_id", "run", "k"),
    [
        pytest.param(f"{RUN}-c1", RUN, 1, id="plain"),
        pytest.param("run-20261129-215337-c562ee-c12", "run-20261129-215337-c562ee", 12, id="hex"),
        pytest.param("my-c3-run-c7", "my-c3-run", 7, id="inner-c"),
    ],
)
def test_the_stage_run_id_names_the_run_and_the_iteration(load_script, stage_run_id, run, k):
    assert load_script("loop_gold_financial").split_run_id(stage_run_id) == (run, k)


@pytest.mark.parametrize("stage_run_id", [None, "", RUN, f"{RUN}-c", f"{RUN}-cx", f"{RUN}-c0"])
def test_a_run_id_without_an_iteration_is_refused(load_script, stage_run_id):
    error = load_script("loop_common").LoopContractError
    with pytest.raises(error, match="run id of an iteration"):
        load_script("loop_gold_financial").split_run_id(stage_run_id)


def test_the_state_sits_under_the_prefix_the_loop_cleanup_deletes(load_script, monkeypatch):
    gold = load_script("loop_gold_financial")
    common = load_script("loop_common")
    monkeypatch.setenv("LB_LOOP_RUN_ID", RUN)
    monkeypatch.setenv("LB_LOOP_RUN_DIR", f"s3a://lb-gold/_ml_loop/runs/{RUN}/")
    root = gold.state_root("s3a://lb-gold/", RUN)
    assert root == f"s3a://lb-gold/_ml_loop/scratch/{RUN}/gold"
    assert root.startswith(common.scratch_uri().rstrip("/") + "/")
    assert gold.iteration_dir(root, 3) == f"{root}/c3"
    assert gold.manifest_path(root, 3) == f"{root}/c3/manifest.json"


def test_the_state_of_one_run_is_never_the_state_of_another(load_script):
    gold = load_script("loop_gold_financial")
    assert gold.state_root("s3a://g/", "run-a") != gold.state_root("s3a://g/", "run-b")


# ---------------------------------------------------------------------------
# The rules the iteration detects incrementally
# ---------------------------------------------------------------------------


def test_the_incremental_rules_are_the_ones_the_engine_runs_in_a_loop(load_script):
    gold = load_script("loop_gold_financial")
    assert set(gold.INCREMENTAL_RULES) == {
        "W2_structuring",
        "W3_round_tripping",
        "W5_sanctions_match",
        "W6_pep_counterparty",
        "W17_layering_chain",
    }
    # W2 writes its alerts whole, so nothing of it is carried between runs ids.
    assert set(gold.CARRIED_RULES) == set(gold.INCREMENTAL_RULES) - {"W2_structuring"}
    assert "W4_risk_propagation" not in gold.INCREMENTAL_RULES


# ---------------------------------------------------------------------------
# Which iteration rescreens a list publication
# ---------------------------------------------------------------------------


def _hi(day):
    """The end of the event time silver holds when its newest day is *day*."""
    return (day + 1) * DAY_US


def test_the_iteration_whose_new_months_hold_a_publication_rescreens_it(load_script):
    gold = load_script("loop_gold_financial")
    published = [BASE_DAY + 75]
    # Iteration 1 ends before the publication, iteration 2 spans it, iteration 3 is after.
    ends = [_hi(BASE_DAY + 59), _hi(BASE_DAY + 89), _hi(BASE_DAY + 119)]
    picked = [
        gold.rescreen_publications(published, previous, hi)
        for previous, hi in zip([None, *ends[:-1]], ends, strict=True)
    ]
    assert picked == [[], [BASE_DAY + 75], []]


def test_a_month_with_no_publication_rescreens_nothing(load_script):
    gold = load_script("loop_gold_financial")
    assert (
        gold.rescreen_publications([BASE_DAY + 200], _hi(BASE_DAY + 59), _hi(BASE_DAY + 89)) == []
    )
    assert gold.rescreen_publications([], None, _hi(BASE_DAY + 89)) == []


def test_the_first_iteration_rescreens_every_publication_in_its_history(load_script):
    gold = load_script("loop_gold_financial")
    published = [BASE_DAY - 400, BASE_DAY + 10, BASE_DAY + 200]
    assert gold.rescreen_publications(published, None, _hi(BASE_DAY + 59)) == published[:2]


def test_a_publication_on_an_iteration_boundary_belongs_to_exactly_one(load_script):
    gold = load_script("loop_gold_financial")
    boundary = BASE_DAY + 60
    first = gold.rescreen_publications([boundary], None, boundary * DAY_US)
    second = gold.rescreen_publications([boundary], boundary * DAY_US, _hi(BASE_DAY + 89))
    assert (first, second) == ([], [boundary])


def test_a_publication_date_listed_twice_is_rescreened_once(load_script):
    gold = load_script("loop_gold_financial")
    got = gold.rescreen_publications([BASE_DAY + 5, BASE_DAY + 5], None, _hi(BASE_DAY + 59))
    assert got == [BASE_DAY + 5]


def test_silver_ends_at_the_newest_day_and_never_earlier_than_before(load_script):
    gold = load_script("loop_gold_financial")
    assert gold.window_hi([BASE_DAY + 1, BASE_DAY + 30], None) == _hi(BASE_DAY + 30)
    assert gold.window_hi([BASE_DAY + 1, BASE_DAY + 30], _hi(BASE_DAY + 40)) == _hi(BASE_DAY + 40)


def test_the_days_of_the_cut_become_whole_day_spans(load_script):
    gold = load_script("loop_gold_financial")
    assert gold.day_spans([5, 7]) == ((5 * DAY_US, 6 * DAY_US), (7 * DAY_US, 8 * DAY_US))


# ---------------------------------------------------------------------------
# What the previous iteration must have left
# ---------------------------------------------------------------------------


def _manifest(gold, **changes):
    text = json.loads(
        gold.build_manifest(
            RUN,
            2,
            _hi(BASE_DAY + 59),
            {"W3_round_tripping": {"alerts": {"schema": "{}", "parts": [[3, "s3a://g/a"]]}}},
            None,
        )
    )
    text.update(changes)
    return json.dumps(text)


def test_a_sealed_manifest_of_the_previous_iteration_is_accepted(load_script):
    gold = load_script("loop_gold_financial")
    got = gold.parse_manifest(_manifest(gold), RUN, 2)
    assert got["hi_us"] == _hi(BASE_DAY + 59)
    assert set(got["rules"]) == {"W3_round_tripping"}
    assert got["rescreen"] is None


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        pytest.param({"sealed": False}, "is not sealed", id="unsealed"),
        pytest.param({"sealed": "yes"}, "is not sealed", id="sealed-not-true"),
        pytest.param({"version": 0}, "has version 0", id="other-version"),
        pytest.param({"run": "another-run"}, "names run another-run", id="other-run"),
        pytest.param({"iteration": 1}, "iteration 1", id="other-iteration"),
        pytest.param({"hi_us": "soon"}, "is incomplete", id="no-end"),
        pytest.param({"rules": []}, "is incomplete", id="no-rules"),
    ],
)
def test_a_manifest_that_does_not_describe_the_previous_iteration_is_refused(
    load_script, changes, reason
):
    gold = load_script("loop_gold_financial")
    with pytest.raises(load_script("loop_common").LoopContractError, match=reason):
        gold.parse_manifest(_manifest(gold, **changes), RUN, 2)


@pytest.mark.parametrize("text", ["", "{", "[]", "3"])
def test_a_manifest_that_is_not_a_json_object_is_refused(load_script, text):
    gold = load_script("loop_gold_financial")
    with pytest.raises(load_script("loop_common").LoopContractError, match="not JSON|not readable"):
        gold.parse_manifest(text, RUN, 2)


def test_a_missing_manifest_is_refused(load_script):
    gold = load_script("loop_gold_financial")
    with pytest.raises(load_script("loop_common").LoopContractError, match="is missing"):
        gold.parse_manifest(None, RUN, 2)


class _Files:
    def __init__(self, held):
        self.held = held
        self.reads = []

    def exists(self, path):
        return path in self.held

    def read(self, path):
        self.reads.append(path)
        return self.held[path]


def test_the_first_iteration_reads_no_history(load_script):
    gold = load_script("loop_gold_financial")
    files = _Files({})
    assert gold.previous_manifest(files, "s3a://g/root", RUN, 1) is None
    assert files.reads == []


def test_a_later_iteration_reads_the_manifest_of_the_one_before(load_script):
    gold = load_script("loop_gold_financial")
    path = "s3a://g/root/c2/manifest.json"
    files = _Files({path: _manifest(gold), "s3a://g/root/c1/manifest.json": "{}"})
    got = gold.previous_manifest(files, "s3a://g/root", RUN, 3)
    assert got["iteration"] == 2
    assert files.reads == [path]


def test_a_later_iteration_refuses_when_the_one_before_left_no_manifest(load_script):
    gold = load_script("loop_gold_financial")
    # Iteration 1's manifest is there; iteration 2's never was written.
    files = _Files({"s3a://g/root/c1/manifest.json": _manifest(gold, iteration=1)})
    with pytest.raises(load_script("loop_common").LoopContractError, match="iteration 2 of run"):
        gold.previous_manifest(files, "s3a://g/root", RUN, 3)


def test_a_later_iteration_refuses_a_manifest_that_is_not_sealed(load_script):
    gold = load_script("loop_gold_financial")
    files = _Files({"s3a://g/root/c2/manifest.json": _manifest(gold, sealed=False)})
    with pytest.raises(load_script("loop_common").LoopContractError, match="is not sealed"):
        gold.previous_manifest(files, "s3a://g/root", RUN, 3)


def test_a_manifest_round_trips_its_parts_including_a_frame_stored_whole(load_script):
    gold = load_script("loop_gold_financial")
    parts = {None: "s3a://g/w", 12: "s3a://g/p12", 3: "s3a://g/p3"}
    pairs = gold.encode_parts(parts)
    assert pairs == [[3, "s3a://g/p3"], [12, "s3a://g/p12"], [None, "s3a://g/w"]]
    assert gold.decode_parts(json.loads(json.dumps(pairs))) == parts


# ---------------------------------------------------------------------------
# The log
# ---------------------------------------------------------------------------


def test_a_full_pass_says_it_read_all_of_silver(load_script):
    gold = load_script("loop_gold_financial")
    line = gold.bounds_line("W3_round_tripping", {"mode": "full", "s": 4.2})
    assert line == "[loop-gold] W3_round_tripping: mode=full read=all s=4.2"


def test_an_incremental_pass_says_what_it_read(load_script):
    gold = load_script("loop_gold_financial")
    day = BASE_DAY * DAY_US
    last = {
        "mode": "region",
        "from_us": day + 10 * DAY_US,
        "read": ((day + 5 * DAY_US, day + 20 * DAY_US), (day + 40 * DAY_US, day + 50 * DAY_US)),
        "spans": 1,
        "read_days": 25.0,
        "s": 7.5,
    }
    line = gold.bounds_line("W17_layering_chain", last)
    assert line == (
        "[loop-gold] W17_layering_chain: mode=incremental from=2024-01-11T00:00:00Z "
        "read=2024-01-06T00:00:00Z..2024-02-20T00:00:00Z spans=1 read_days=25.0 s=7.5"
    )


def test_a_rule_with_nothing_new_says_unchanged(load_script):
    gold = load_script("loop_gold_financial")
    assert gold.bounds_line("W2_structuring", None) == "[loop-gold] W2_structuring: mode=unchanged"


@pytest.mark.parametrize(
    ("due", "full", "line"),
    [
        pytest.param(
            [BASE_DAY + 60],
            False,
            "[loop-gold] W5_sanctions_match rescreen: mode=incremental publications=2024-03-01",
            id="one-publication",
        ),
        pytest.param(
            [BASE_DAY + 10, BASE_DAY + 60],
            True,
            "[loop-gold] W5_sanctions_match rescreen: mode=full publications=2024-01-11,2024-03-01",
            id="first-iteration",
        ),
        pytest.param(
            [],
            False,
            "[loop-gold] W5_sanctions_match rescreen: mode=carried publications=none",
            id="none",
        ),
    ],
)
def test_the_rescreen_line_says_which_publications_it_ran_for(load_script, due, full, line):
    assert load_script("loop_gold_financial").rescreen_line(due, full) == line
