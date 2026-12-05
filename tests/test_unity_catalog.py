"""Unity Catalog recipes: the combinations, the Secret, the engine configs and the
bootstrap Job, each held to what a deployment depends on."""

from __future__ import annotations

import base64
import subprocess

import pytest
import yaml
from pydantic import ValidationError

from lakebench.config import LakebenchConfig, schema
from lakebench.config import recipes as rc
from lakebench.config.schema import explain_combination
from lakebench.deploy import deployment_secrets as ds
from lakebench.deploy.engine import TemplateRenderer
from lakebench.deps import request as req
from lakebench.modules.pipeline_engines.spark.job import JobType
from lakebench.modules.query_engines.duckdb.executor import DuckDBExecutor
from tests.conftest import make_config
from tests.fixtures.deployment_secrets_helpers import FakeCore
from tests.fixtures.functional_templates_helpers import _enrich_context, _make_engine
from tests.test_spark_conf_user import _conf

UNITY_RECIPES = (
    "unity-iceberg-spark-trino",
    "unity-iceberg-spark-thrift",
    "unity-iceberg-spark-duckdb",
    "unity-iceberg-spark-none",
)
REST_URI_TAIL = "/api/2.1/unity-catalog/iceberg"


@pytest.fixture(autouse=True)
def _released(unity_released):
    """Every test here runs as if Unity were released, as it will be in 1.8.2."""


@pytest.fixture
def renderer() -> TemplateRenderer:
    return TemplateRenderer()


def _ctx(recipe: str = "unity-iceberg-spark-trino", *, openshift: bool = False) -> dict:
    ctx = _enrich_context(_make_engine(recipe=recipe))
    ctx["openshift_mode"] = openshift
    return ctx


# --- recipes and combinations -------------------------------------------------


@pytest.mark.parametrize("recipe", UNITY_RECIPES)
def test_unity_recipes_are_iceberg_on_spark(recipe):
    parts = rc.recipe_components(recipe)
    assert parts["architecture.catalog.type"] == "unity"
    assert parts["architecture.table_format.type"] == "iceberg"
    assert parts["architecture.pipeline_engine"] == "spark"
    assert rc.get_recipe_note(recipe) is not None
    assert recipe in rc.RECIPE_DESCRIPTIONS
    cfg = make_config(recipe=recipe)
    assert cfg.architecture.catalog.type.value == "unity"


def test_unity_on_delta_is_refused_with_the_reason():
    with pytest.raises(ValidationError):
        LakebenchConfig(
            name="test",
            architecture={
                "catalog": {"type": "unity"},
                "table_format": {"type": "delta"},
                "query_engine": {"type": "trino"},
            },
        )
    note = explain_combination("unity", "delta", "spark", "trino")
    assert "Delta on Unity Catalog" in note
    assert "unity-iceberg-spark-trino" in note


def test_supported_combinations_order_is_fixed_by_catalog_then_engine():
    """Polaris and Unity both rank below Hive; with only a catalog test on Hive the
    order of the two tied on the query engine and followed set iteration."""
    iceberg = [c for c in schema._SUPPORTED_COMBINATIONS if c[1] == "iceberg"]
    assert [c[0] for c in iceberg] == sorted(
        (c[0] for c in iceberg), key=("hive", "polaris", "unity").index
    )
    unity = [c for c in iceberg if c[0] == "unity"]
    assert [c[3] for c in unity] == ["trino", "spark-thrift", "duckdb", "none"]


def test_connector_version_key_is_removed():
    from lakebench.config.schema import UnityConfig

    assert "spark_connector_version" not in UnityConfig.model_fields
    assert "spark_connector_version" in UnityConfig._removed_keys


def test_unity_spark_gets_no_connector_jar():
    cfg = make_config(recipe="unity-iceberg-spark-trino")
    assert not [c for c in req.jar_coordinates(cfg) if "unitycatalog" in c]


# --- the encryption key Secret ------------------------------------------------


def test_encryption_key_is_32_random_bytes_in_base64_and_created_once():
    cfg = make_config(recipe="unity-iceberg-spark-trino")
    core = FakeCore()
    first = ds.ensure_unity_encryption_key(core, cfg, "ns")
    assert len(base64.b64decode(first, validate=True)) == 32
    assert ds.ensure_unity_encryption_key(core, cfg, "ns") == first
    assert len(core.creates) == 1
    assert core.creates[0]["metadata"]["name"] == ds.UNITY_ENCRYPTION_SECRET


def test_an_existing_encryption_key_is_never_replaced():
    cfg = make_config(recipe="unity-iceberg-spark-trino")
    core = FakeCore({("ns", ds.UNITY_ENCRYPTION_SECRET): {ds.UNITY_ENCRYPTION_KEY: "stored"}})
    assert ds.ensure_unity_encryption_key(core, cfg, "ns") == "stored"
    assert not core.creates and not core.replaces


# --- engine configuration -----------------------------------------------------


def test_spark_job_uses_the_iceberg_rest_endpoint_with_static_s3_keys():
    cfg = make_config(recipe="unity-iceberg-spark-trino")
    conf = _conf(cfg, JobType.SILVER_BUILD)
    uri_keys = [k for k in conf if k.startswith("spark.sql.catalog.") and k.endswith(".uri")]
    assert len(uri_keys) == 1
    prefix = uri_keys[0][: -len(".uri")]
    assert conf[uri_keys[0]].endswith(REST_URI_TAIL)
    assert conf[prefix] == "org.apache.iceberg.spark.SparkCatalog"
    assert conf[f"{prefix}.catalog-impl"] == "org.apache.iceberg.rest.RESTCatalog"
    assert conf[f"{prefix}.io-impl"] == "org.apache.iceberg.aws.s3.S3FileIO"
    assert conf[f"{prefix}.warehouse"] == prefix.rsplit(".", 1)[1]
    # Unity vends the endpoint and no keys, so the catalog carries them.
    assert f"{prefix}.s3.access-key-id" in conf and f"{prefix}.s3.secret-access-key" in conf
    # REST tables are s3:// locations; Hadoop needs the same S3A mapping as Polaris.
    assert conf["spark.hadoop.fs.s3.impl"] == "org.apache.hadoop.fs.s3a.S3AFileSystem"
    assert f"{prefix}.token" not in conf
    assert not [v for v in conf.values() if "unitycatalog" in str(v).lower()]


def test_thrift_template_attaches_unity_over_iceberg_rest(renderer):
    rendered = renderer.render(
        "spark-thrift/sparkapplication.yaml.j2", _ctx("unity-iceberg-spark-thrift")
    )
    assert "wait-for-unity" in rendered
    assert f"{REST_URI_TAIL} \\" in rendered
    assert ".type=rest" in rendered
    assert "UCSingleCatalog" not in rendered


def test_trino_catalog_is_the_unity_rest_endpoint_without_auth(renderer):
    cm = yaml.safe_load(renderer.render("trino/configmap.yaml.j2", _ctx()))
    props = dict(
        line.split("=", 1)
        for line in cm["data"]["lakehouse.properties"].splitlines()
        if "=" in line
    )
    assert props["connector.name"] == "iceberg"
    assert props["iceberg.catalog.type"] == "rest"
    assert props["iceberg.rest-catalog.uri"].rstrip("/").endswith(REST_URI_TAIL)
    assert props["iceberg.rest-catalog.security"] == "NONE"


def _duckdb(**kw) -> DuckDBExecutor:
    return DuckDBExecutor(
        namespace="ns",
        catalog_name="lakehouse",
        s3_endpoint="http://s3:80",
        s3_buckets={"silver": "lb-silver"},
        table_names={"silver": "silver.t"},
        **kw,
    )


def test_duckdb_attaches_unity_with_credential_delegation_off():
    uri = "http://lakebench-unity.ns.svc.cluster.local:8080" + REST_URI_TAIL
    ex = _duckdb(catalog_type="unity", catalog_uri=uri)
    script = ex._build_python_script("SELECT 1")
    assert f"ATTACH 'lakehouse' AS lakehouse (TYPE iceberg, ENDPOINT '{uri}'" in script
    # With the default DuckDB gets no keys from endpoint-only vending and reads 403.
    assert "ACCESS_DELEGATION_MODE 'none'" in script
    assert script.index("ATTACH") > script.index("s3_secret_access_key")
    # The attached catalog resolves the table, so the name is not rewritten to a path.
    sql = "SELECT count(*) FROM lakehouse.silver.t"
    assert ex.adapt_query(sql) == sql


@pytest.mark.parametrize("catalog_type", ["hive", "polaris", "unity"])
def test_duckdb_script_is_valid_python_for_every_catalog(catalog_type):
    """The script runs in the pod as one `python -c`; a bad splice fails every query."""
    import ast

    uri = "http://lakebench-unity.ns.svc.cluster.local:8080" + REST_URI_TAIL
    ex = _duckdb(catalog_type=catalog_type, catalog_uri=uri if catalog_type == "unity" else "")
    for timeout in (None, 60):
        ast.parse(ex._build_python_script("SELECT 1", timeout=timeout))


@pytest.mark.parametrize("catalog_type", ["hive", "polaris"])
def test_duckdb_still_scans_a_path_for_the_other_catalogs(catalog_type):
    ex = _duckdb(catalog_type=catalog_type)
    assert "ATTACH" not in ex._build_python_script("SELECT 1")
    assert "iceberg_scan('s3://lb-silver/" in ex.adapt_query("SELECT * FROM lakehouse.silver.t")


def test_executor_factory_hands_duckdb_the_unity_rest_uri():
    from lakebench.benchmark.executor import _unity_rest_uri

    cfg = make_config(recipe="unity-iceberg-spark-duckdb")
    uri = _unity_rest_uri(cfg, "ns")
    assert uri == (
        f"http://lakebench-unity.ns.svc.cluster.local:{cfg.architecture.catalog.unity.port}"
        + REST_URI_TAIL
    )


# --- the server templates -----------------------------------------------------


def test_unity_config_holds_no_object_store_keys(renderer):
    cm = yaml.safe_load(renderer.render("unity/configmap.yaml.j2", _ctx()))
    props = cm["data"]["server.properties"]
    assert "server.s3-compatible-storage.enabled=true" in props
    assert "server.s3-compatible-storage.static-key-vending=endpoint-only" in props
    assert "server.iceberg-table.enabled=true" in props
    assert "accessKey" not in props and "secretKey" not in props
    assert "s3.bucketPath" not in props


@pytest.mark.parametrize("openshift", [True, False])
def test_unity_runs_as_its_own_account_with_the_key_from_a_secret(renderer, openshift):
    ctx = _ctx(openshift=openshift)
    spec = yaml.safe_load(renderer.render("unity/deployment.yaml.j2", ctx))["spec"]["template"][
        "spec"
    ]
    assert spec["serviceAccountName"] == "lakebench-unity"
    ref = spec["containers"][0]["env"][0]
    assert ref["name"] == "UC_SERVER_CREDENTIAL_ENCRYPTION_KEY"
    assert ref["valueFrom"]["secretKeyRef"] == {"name": ds.UNITY_ENCRYPTION_SECRET, "key": "key"}
    assert spec["containers"][0]["command"][-2:] == ["--port", str(ctx["unity_port"])]
    if openshift:
        # The anyuid grant on this account lets the image's own user run.
        assert "securityContext" not in spec
    else:
        assert spec["securityContext"] == {"runAsUser": 100, "runAsGroup": 101, "fsGroup": 101}
    sa = yaml.safe_load(renderer.render("unity/serviceaccount.yaml.j2", ctx))
    assert sa["kind"] == "ServiceAccount" and sa["metadata"]["name"] == "lakebench-unity"


def test_unity_creates_its_schema_before_the_server_starts(renderer):
    """0.8.0 refuses a database with no Unity schema; the init step creates it."""
    spec = yaml.safe_load(renderer.render("unity/deployment.yaml.j2", _ctx()))["spec"]["template"][
        "spec"
    ]
    inits = {c["name"]: c for c in spec["initContainers"]}
    assert [c["name"] for c in spec["initContainers"]] == ["copy-config", "upgrade-schema"]
    assert inits["upgrade-schema"]["command"] == ["./bin/start-uc-server", "--upgrade-schema"]
    mounts = {m["name"]: m["mountPath"] for m in inits["upgrade-schema"]["volumeMounts"]}
    assert mounts["config"] == "/home/unitycatalog/etc/conf"


def test_anyuid_is_granted_before_the_pod_is_created(monkeypatch, renderer):
    """A pod's SCC is chosen at creation, so a late grant leaves it stuck on restricted-v2."""
    from unittest.mock import MagicMock

    from lakebench.modules.catalogs.unity import deployer as dep

    events: list[str] = []
    cfg = MagicMock()
    cfg.get_namespace.return_value = "ns"
    cfg.architecture.catalog.type.value = "unity"
    engine = MagicMock(dry_run=False, config=cfg, renderer=renderer)
    engine.context = _ctx(openshift=True)
    engine.k8s.apply_manifest.side_effect = lambda doc, namespace: events.append(
        f"apply:{doc['kind']}"
    )
    monkeypatch.setattr(dep, "ensure_unity_encryption_key", lambda *a, **k: "k")
    monkeypatch.setattr(
        dep, "ensure_scc_rolebinding", lambda *a, **k: events.append(f"scc:{a[2]}:{a[3]}")
    )
    monkeypatch.setattr(dep, "wait_for_deployment_ready", lambda *a, **k: MagicMock(status=None))
    d = dep.UnityDeployer(engine)
    monkeypatch.setattr(d, "_create_unity_db", lambda ns: None)
    try:
        d.deploy()
    except Exception:  # only the order of the first calls matters here
        pass
    assert events[0] == "scc:lakebench-unity:anyuid"
    assert "apply:Deployment" in events


# --- the bootstrap Job, run against a fake curl -------------------------------

_FAKE_CURL = r"""#!/bin/sh
case "$*" in *-sf*) exit 0 ;; esac
method=GET; url=
while [ $# -gt 0 ]; do
  case "$1" in -X) method=$2; shift ;; http*) url=$1 ;; esac
  shift
done
path=${url#*unity-catalog}
echo "$method $path" >> "$CALLS"
code=200; body='{}'
case "$MODE" in
  exists)
    if [ "$method" = POST ]; then
      code=400; body='{"error_code":"THING_ALREADY_EXISTS"}'
    fi ;;
  bad_location)
    if [ "$method" = POST ] && [ "$path" = /external-locations ]; then
      code=400; body='{"error_code":"INVALID_ARGUMENT","message":"overlaps"}'
    fi ;;
esac
printf '%s\n%s' "$body" "$code"
"""


def _run_bootstrap(tmp_path, renderer, mode, **env_overrides):
    job = yaml.safe_load(renderer.render("unity/bootstrap-job.yaml.j2", _ctx()))
    container = job["spec"]["template"]["spec"]["containers"][0]
    script = container["args"][0]
    env = {e["name"]: e["value"] for e in container["env"] if "value" in e}
    env.update(ACCESS_KEY="AKTEST", SECRET_KEY="s3cr3t-value")
    env.update(env_overrides)
    fake = tmp_path / "curl"
    fake.write_text(_FAKE_CURL)
    fake.chmod(0o755)
    calls = tmp_path / "calls"
    env.update(PATH=f"{tmp_path}:/usr/bin:/bin", CALLS=str(calls), MODE=mode)
    result = subprocess.run(
        ["/bin/sh", "-c", script], env=env, capture_output=True, text=True, timeout=60
    )
    made = calls.read_text().splitlines() if calls.exists() else []
    return result, made


def test_bootstrap_creates_credential_locations_catalog_and_schemas(tmp_path, renderer):
    result, calls = _run_bootstrap(tmp_path, renderer, "fresh")
    assert result.returncode == 0, result.stdout + result.stderr
    assert calls[0] == "POST /credentials"
    assert calls.count("POST /external-locations") == 3
    assert calls.count("POST /catalogs") == 1
    assert calls.count("POST /schemas") == 4
    assert "credential created" in result.stdout
    # default exists because a catalog made through the REST API has none.
    assert "schema default created" in result.stdout


def test_bootstrap_rerun_updates_the_credential_and_accepts_what_exists(tmp_path, renderer):
    """Unity answers 400 *_ALREADY_EXISTS, not 409. The stored credential is replaced
    so a rotated key, or a new encryption key, heals on the next deploy."""
    result, calls = _run_bootstrap(tmp_path, renderer, "exists")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "PATCH /credentials/lakebench-s3" in calls
    assert "credential updated" in result.stdout
    assert result.stdout.count(" exists") == 8


def test_bootstrap_stops_on_any_other_error_and_never_prints_the_key(tmp_path, renderer):
    result, _ = _run_bootstrap(tmp_path, renderer, "bad_location")
    assert result.returncode != 0
    assert "ERROR: external location" in result.stdout and "HTTP 400" in result.stdout
    assert "s3cr3t-value" not in result.stdout + result.stderr


def test_bootstrap_registers_one_location_per_distinct_bucket(tmp_path, renderer):
    """Unity refuses a second external location over the same URL."""
    same = {"BUCKET_BRONZE": "one", "BUCKET_SILVER": "one", "BUCKET_GOLD": "one"}
    result, calls = _run_bootstrap(tmp_path, renderer, "fresh", **same)
    assert result.returncode == 0, result.stdout + result.stderr
    assert calls.count("POST /external-locations") == 1
