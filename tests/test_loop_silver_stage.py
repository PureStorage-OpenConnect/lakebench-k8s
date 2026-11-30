"""Loop mode's silver: the script each mode runs for silver-build, the slices an
iteration reads, the environment that carries them, and the pure helpers of the
loop's silver script (its file names, its stream id).

The script's own writes are checked against the batch build in
tests/spark/test_loop_silver.py.
"""

from __future__ import annotations

import pytest

from lakebench.cli import _loop
from lakebench.metrics import loop_record as LR
from lakebench.modules.pipeline_engines.spark.job import JobType, SparkJobManager
from tests.conftest import make_config
from tests.fixtures.spark_helpers import _mock_k8s

RECIPE = "polaris-iceberg-spark-trino"
RUN = "run-20261101-000000-abc123"


def _config(mode):
    """A financial config in *mode* (a loop config also carries its loop block)."""
    pipeline = {"mode": mode}
    workload = {"schema": "financial"}
    if mode == "loop":
        pipeline["cycles"] = 4
        workload["loop"] = {}
    return make_config(recipe=RECIPE, architecture={"pipeline": pipeline}, workload=workload)


def _manifest(mode, job_type, cycle_env=None):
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
        pytest.param("batch", "silver_build_financial.py", id="batch"),
        pytest.param("continuous", "silver_build_financial.py", id="continuous"),
        pytest.param("loop", "loop_silver_financial.py", id="loop"),
    ],
)
def test_silver_build_runs_the_script_of_its_mode(mode, script):
    spec = _manifest(mode, JobType.SILVER_BUILD, {"LB_RUN_ID": f"{RUN}-c1"})
    assert spec["mainApplicationFile"] == f"local:///opt/spark/scripts/{script}"


@pytest.mark.parametrize(
    ("job_type", "script"),
    [
        pytest.param(JobType.BRONZE_VERIFY, "bronze_verify_financial.py", id="bronze-verify"),
        pytest.param(JobType.GOLD_FINALIZE, "gold_finalize_financial.py", id="gold-finalize"),
        pytest.param(JobType.SILVER_STREAM, "silver_stream_financial.py", id="silver-stream"),
    ],
)
def test_loop_changes_the_script_of_silver_build_only(job_type, script):
    spec = _manifest("loop", job_type, {"LB_RUN_ID": f"{RUN}-c1"})
    assert spec["mainApplicationFile"] == f"local:///opt/spark/scripts/{script}"


def test_the_stage_and_the_application_keep_their_names_in_loop_mode():
    manager = SparkJobManager(_config("loop"), _mock_k8s())
    manifest = manager._build_manifest(JobType.SILVER_BUILD, cycle_env={"LB_RUN_ID": f"{RUN}-c2"})
    assert manifest["metadata"]["name"] == "lakebench-silver-build"
    assert JobType.SILVER_BUILD.value == "silver-build"


# ---------------------------------------------------------------------------
# The slices an iteration reads
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("k", "slices"),
    [
        pytest.param(1, list(range(16)), id="first-sixteen"),
        pytest.param(2, [16], id="second"),
        pytest.param(3, [17], id="third"),
        pytest.param(45, [59], id="last-possible"),
    ],
)
def test_an_iteration_reads_the_slices_it_deployed(k, slices):
    env = _loop.silver_env(RUN, k)
    assert env["LB_LOOP_SLICES"] == ",".join(str(s) for s in slices)
    assert [int(s) for s in env["LB_LOOP_SLICES"].split(",")] == _loop.slices_for(k)
    assert env["LB_LOOP_RUN_ID"] == RUN
    assert env["LB_LOOP_ITERATION"] == str(k)
    # The slices are of the sixty the corpus has.
    assert max(slices) < LR.LOOP_SLICES


@pytest.mark.parametrize(
    ("stage_run_id", "run", "k"),
    [
        pytest.param(f"{RUN}-c1", RUN, 1, id="plain"),
        pytest.param("run-20261129-215337-c562ee-c12", "run-20261129-215337-c562ee", 12, id="hex"),
        pytest.param("my-c3-run-c7", "my-c3-run", 7, id="inner-c"),
    ],
)
def test_the_stage_run_id_names_the_run_and_the_iteration(stage_run_id, run, k):
    env = _loop.silver_env_for(stage_run_id)
    assert (env["LB_LOOP_RUN_ID"], env["LB_LOOP_ITERATION"]) == (run, str(k))
    assert env == _loop.silver_env(run, k)


@pytest.mark.parametrize("stage_run_id", [None, "", RUN, f"{RUN}-c", f"{RUN}-cx", f"{RUN}-c0"])
def test_a_stage_run_id_without_an_iteration_is_refused(stage_run_id):
    with pytest.raises(ValueError, match="iteration"):
        _loop.silver_env_for(stage_run_id)


def test_the_loop_silver_stage_gets_the_slice_environment():
    spec = _manifest("loop", JobType.SILVER_BUILD, {"LB_RUN_ID": f"{RUN}-c3"})
    env = _env(spec)
    assert env["LB_LOOP_RUN_ID"] == RUN
    assert env["LB_LOOP_ITERATION"] == "3"
    assert env["LB_LOOP_SLICES"] == "17"
    # The cycle environment the stage loop sets is still there.
    assert env["LB_RUN_ID"] == f"{RUN}-c3"


@pytest.mark.parametrize("mode", ["batch", "continuous"])
def test_batch_and_continuous_get_no_slice_environment(mode):
    env = _env(_manifest(mode, JobType.SILVER_BUILD, {"LB_RUN_ID": f"{RUN}-c1"}))
    assert [name for name in env if name.startswith("LB_LOOP_")] == []


@pytest.mark.parametrize("job_type", [JobType.BRONZE_VERIFY, JobType.GOLD_FINALIZE])
def test_the_other_stages_of_a_loop_get_no_slice_environment(job_type):
    env = _env(_manifest("loop", job_type, {"LB_RUN_ID": f"{RUN}-c2"}))
    assert [name for name in env if name.startswith("LB_LOOP_")] == []


def test_a_loop_silver_stage_without_a_cycle_run_id_cannot_be_built():
    with pytest.raises(ValueError, match="iteration"):
        _manifest("loop", JobType.SILVER_BUILD, None)


# ---------------------------------------------------------------------------
# The script's pure helpers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "slice_"),
    [
        pytest.param("part-000000.parquet", 0, id="slice-zero-has-no-prefix"),
        pytest.param("part-004217.parquet", 0, id="slice-zero-high-file"),
        pytest.param("part-c001-000000.parquet", 1, id="one"),
        pytest.param("part-c016-000012.parquet", 16, id="sixteen"),
        pytest.param("part-c059-000003.parquet", 59, id="last"),
    ],
)
def test_a_bronze_file_name_gives_its_slice(load_script, name, slice_):
    loop_silver = load_script("loop_silver_financial")
    assert loop_silver.slice_of(name) == slice_


@pytest.mark.parametrize(
    "name",
    [
        "part-c16-000012.parquet",
        "part-c0016-000012.parquet",
        "part-c016-12.parquet",
        "part-c016-000012.parquet.crc",
        "_SUCCESS",
        "manifest.parquet",
        "xpart-c016-000012.parquet",
    ],
)
def test_a_name_that_is_not_a_slice_file_has_no_slice(load_script, name):
    assert load_script("loop_silver_financial").slice_of(name) is None


def test_slice_sixteen_does_not_take_the_files_of_slice_one_hundred_sixty(load_script):
    """A cut by name matches the whole slice number, never a prefix of it."""
    loop_silver = load_script("loop_silver_financial")
    names = [f"part-c{s:03d}-{f:06d}.parquet" for s in (1, 16, 17, 59) for f in (0, 1)]
    names.append("part-000000.parquet")
    paths = [f"s3a://bronze/pacs008/bronze/pacs008/{n}" for n in names]
    assert loop_silver.cut(paths, [16]) == [p for p in paths if "-c016-" in p]
    assert loop_silver.cut(paths, [0]) == [
        "s3a://bronze/pacs008/bronze/pacs008/part-000000.parquet"
    ]
    assert loop_silver.cut(paths, [1, 16]) == [p for p in paths if "-c001-" in p or "-c016-" in p]


def test_a_cut_refuses_a_file_it_cannot_place(load_script):
    loop_silver = load_script("loop_silver_financial")
    with pytest.raises(
        load_script("loop_common").LoopContractError, match="not a bronze slice file"
    ):
        loop_silver.cut(["s3a://b/p/part-c016-000001.parquet", "s3a://b/p/stray.parquet"], [16])


def test_a_cut_refuses_a_slice_with_no_files(load_script):
    loop_silver = load_script("loop_silver_financial")
    with pytest.raises(
        load_script("loop_common").LoopContractError, match="slice 17 has no bronze files"
    ):
        loop_silver.cut(["s3a://b/p/part-c016-000001.parquet"], [16, 17])


def test_the_slices_come_from_the_environment(load_script, monkeypatch):
    loop_silver = load_script("loop_silver_financial")
    monkeypatch.setenv("LB_LOOP_SLICES", "0,1,2")
    assert loop_silver.slices() == [0, 1, 2]
    monkeypatch.setenv("LB_LOOP_SLICES", "17")
    assert loop_silver.slices() == [17]
    for bad in ("", "a", "1,,2", "3,3", "-1"):
        monkeypatch.setenv("LB_LOOP_SLICES", bad)
        with pytest.raises(load_script("loop_common").LoopContractError, match="LB_LOOP_SLICES"):
            loop_silver.slices()


def test_one_stream_id_per_run_and_a_safe_sql_literal(load_script):
    loop_silver = load_script("loop_silver_financial")
    assert loop_silver.stream_id(RUN) == f"loop-{RUN}"
    assert loop_silver.stream_id(RUN) == loop_silver.stream_id(RUN)
    assert loop_silver.stream_id("a'b c") == "loop-a_b_c"


# ---------------------------------------------------------------------------
# The storage label
# ---------------------------------------------------------------------------


def test_the_storage_label_says_silver_is_appended():
    assert LR.STORAGE_LABEL == "silver appended, gold rebuilt per period"
