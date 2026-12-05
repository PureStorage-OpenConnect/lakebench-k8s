# Recipes

Guide: the 11 recipes, how to choose one and its catalog, and where support states
are listed.

A **recipe** is a validated combination of catalog, table format, pipeline
engine and query engine. Config load rejects any architecture outside the
recipe list, with the reason. A recipe says nothing about which workloads and
modes it supports; see [Pipeline modes and support states](#pipeline-modes-and-support-states).

## Setting a recipe

Set `recipe:` instead of `catalog`, `table_format`, `pipeline_engine` and
`query_engine`:

```yaml
name: my-lakehouse
recipe: polaris-iceberg-spark-trino    # sets catalog, format, engine and query engine
```

- `lakebench init` writes `recipe: polaris-iceberg-spark-trino` unless
  `--recipe` names another.
- A config with no `recipe:`, or `recipe: default`, resolves to
  `hive-iceberg-spark-trino` with a deprecation note. 1.8 requires
  `recipe:`.
- Recipe defaults merge without overwriting: images,
  versions and engine resources set in the config take precedence.
- The four recipe-owned keys (`architecture.catalog.type`,
  `architecture.table_format.type`, `architecture.pipeline_engine`,
  `architecture.query_engine.type`) may be left out or set to the recipe's
  value. A different value is refused at load, naming both keys.

## Quick Reference

Every recipe uses Spark as the pipeline engine. Image defaults:
[Compatibility Matrix](compatibility-matrix.md#component-version-matrix).

| Name | `recipe:` | Catalog | Format | Query engine | Best for |
|---|---|---|---|---|---|
| **Standard** | `hive-iceberg-spark-trino` (`default`) | hive | iceberg | trino | Ad-hoc SQL analytics |
| **Standard Headless** | `hive-iceberg-spark-none` | hive | iceberg | none | ETL-only workloads |
| **Spark SQL** | `hive-iceberg-spark-thrift` | hive | iceberg | spark-thrift | Spark-native analytics |
| **DuckDB** | `hive-iceberg-spark-duckdb` | hive | iceberg | duckdb | Lightweight single-node analytics |
| **Polaris** | `polaris-iceberg-spark-trino` | polaris | iceberg | trino | Multi-engine catalog sharing, fine-grained access control |
| **Polaris Headless** | `polaris-iceberg-spark-none` | polaris | iceberg | none | REST catalog ETL |
| **Polaris Spark SQL** | `polaris-iceberg-spark-thrift` | polaris | iceberg | spark-thrift | Spark-native with REST catalog |
| **Polaris DuckDB** | `polaris-iceberg-spark-duckdb` | polaris | iceberg | duckdb | Lightweight analytics with REST catalog |
| **Hive Delta Trino** | `hive-delta-spark-trino` | hive | delta | trino | Databricks-comparable analytics |
| **Hive Delta Spark SQL** | `hive-delta-spark-thrift` | hive | delta | spark-thrift | Delta + Spark-native analytics |
| **Hive Delta Headless** | `hive-delta-spark-none` | hive | delta | none | Delta ETL-only workloads |

- No DuckDB + Delta recipe: DuckDB cannot read Delta on non-AWS S3.
- No Polaris + Delta recipe: Polaris is Iceberg-only.
- The Hive Delta recipes differ from their Iceberg twins in table format
  and run Customer 360 only.

## Choosing a Recipe

- **Ad-hoc SQL after the pipeline?** Use `trino` (Standard, Polaris or Unity).
- **REST catalog API, or Stackable Hive Operator already installed?** See
  [Choosing a catalog](#choosing-a-catalog).
- **ETL only, no interactive queries?** Use a `none` recipe (Standard
  Headless, Polaris Headless, Unity Headless or Hive Delta Headless). No
  query engine is deployed.
- **AML (financial) workload?** Use a Trino + Iceberg recipe (Standard,
  Polaris or Unity). The financial workload scores recall and precision with SQL on
  Trino, so a config on Delta, or on a `none`, `duckdb` or `spark-thrift`
  recipe, is refused at config load.

## Choosing a catalog

| Consideration | Hive Metastore | Apache Polaris | Unity Catalog |
|---|---|---|---|
| Lakebench default | With no recipe set | Of `lakebench init` | No |
| Setup | Stackable operators (commons, secret, listener, hive) | None: Lakebench deploys Polaris | None: Lakebench deploys Unity |
| Protocol | Thrift (binary, port 9083) | Iceberg REST/HTTP (JSON, port 8181), OAuth2 client credentials | Iceberg REST/HTTP (JSON, port 8080), no authorization |
| Table formats | Iceberg, Delta (the only catalog for Delta) | Iceberg | Iceberg |
| Multi-engine sharing | Spark and Trino in the same cluster | Any engine with Iceberg REST support | Any engine with Iceberg REST support |
| Governance | Basic | Access control | Authorization is off in these recipes |
| Multi-tenancy | Single catalog namespace | Namespace-level isolation | One catalog, a schema per layer |
| Credential vending | No; credentials injected via SecretClass | No: `stsUnavailable: true`, and Spark and Trino keep static S3 credentials | No: Unity vends the endpoint and no keys, and Spark and Trino keep static S3 credentials |
| Table paths | `warehouse/<namespace>.db/<table>` | `<namespace>/<table>` | Generated: `__unitystorage/schemas/<id>/tables/<id>` |
| PostgreSQL backend | `hive` database | Separate `polaris` database | Separate `unity` database |

- **Choose Hive** for the simplest deployment, a single compute cluster, or Delta.
- **Choose Polaris** for REST access to the catalog, or to share tables across engines or clusters. Lakebench does not use Polaris credential vending.
- **Choose Unity** to run the Unity Catalog OSS Iceberg REST catalog. It needs Unity Catalog 0.8.0 or later and is Iceberg only. Lakebench does not use Unity credential vending or authorization.
- Nessie is not implemented.
- Details: [Hive Metastore](component-hive.md), [Polaris](component-polaris.md).

## Recipe Details

Every recipe deploys PostgreSQL (the catalog backend) and Spark RBAC.

| Recipe | Also deploys | Does not deploy |
|---|---|---|
| Standard | Hive Metastore (Stackable HiveCluster), Trino coordinator + workers | Polaris |
| Standard Headless | Hive Metastore | Trino, Polaris |
| Spark SQL | Hive Metastore, Spark Thrift Server | Trino, Polaris |
| DuckDB | Hive Metastore, DuckDB pod | Trino, Polaris |
| Polaris | Polaris server + bootstrap Job (realm, catalog, roles), Trino with the REST catalog connector | Hive Metastore |
| Polaris Headless | Polaris server + bootstrap Job | Hive Metastore, Trino |
| Polaris Spark SQL | Polaris server + bootstrap Job, Spark Thrift Server | Hive Metastore, Trino |
| Polaris DuckDB | Polaris server + bootstrap Job, DuckDB pod | Hive Metastore, Trino |
| Unity | Unity server + bootstrap Job (credential, external locations, catalog, schemas), Trino with the REST catalog connector | Hive Metastore, Polaris |
| Unity Headless | Unity server + bootstrap Job | Hive Metastore, Polaris, Trino |
| Unity Spark SQL | Unity server + bootstrap Job, Spark Thrift Server | Hive Metastore, Polaris, Trino |
| Unity DuckDB | Unity server + bootstrap Job, DuckDB pod | Hive Metastore, Polaris, Trino |
| Hive Delta Trino | Hive Metastore, Trino coordinator + workers | Polaris |
| Hive Delta Spark SQL | Hive Metastore, Spark Thrift Server | Trino, Polaris |
| Hive Delta Headless | Hive Metastore | Trino, Polaris |

### Hive and Polaris recipes

- Hive recipes need the Stackable Hive Operator CRD (`hiveclusters.hive.stackable.tech`) and the commons, listener and secret operators. A cluster admin installs them once: [Stackable operator](component-hive.md#stackable-operator).
- Polaris recipes: version floors, the client secret and the STS settings are in [Polaris](component-polaris.md). Spark Thrift reaches Polaris through the REST catalog API.

### Unity recipes

- Need Unity Catalog 0.8.0 or later (`images.unity`). The bootstrap Job stores the object store keys in Unity as an `s3_compatible` storage credential, which earlier releases do not have and which is experimental upstream. Unity keeps the secret encrypted under a key in the Secret `lakebench-unity-encryption`, which deploy generates once.
- Unity hands engines the object store endpoint and no keys, so Spark and Trino keep static S3 credentials, as with Polaris. DuckDB attaches the catalog with credential delegation off and its own S3 secret; with the default it reads no data and fails with HTTP 403.
- Unity places each table at a generated path, so a tool that guesses a table's location from its name does not work. DuckDB resolves tables through the catalog on every query.
- On OpenShift the Unity pod runs under the `anyuid` SCC on its own ServiceAccount, `lakebench-unity`, because the image's files are readable only by its own user.
- Delta is not supported on Unity: see [Excluded Combinations](compatibility-matrix.md#excluded-combinations).

### Headless recipes (`none`)

- The full bronze-silver-gold pipeline runs; downstream consumers read the
  tables directly.
- The query benchmark stage is skipped automatically, or pass
  `--skip-benchmark` to `lakebench run`.

### Spark Thrift and DuckDB recipes

- Defaults and auto-sizing: [Spark Thrift](component-spark-thrift.md#configuration-keys), [DuckDB](component-duckdb.md#configuration-keys).

## Pipeline Modes and Support States

The pipeline mode, `batch`, `continuous` or `loop`, sets how data flows:

| Mode | Stages |
|---|---|
| `batch` | bronze-verify, silver-build, gold-finalize, then the benchmark. The default. |
| `continuous` | bronze-ingest, silver-stream and gold-refresh run concurrently over a corpus that keeps arriving, for `architecture.pipeline.continuous.run_duration`. |
| `loop` | The AML workload only: the batch stages once per month over a corpus that grows, then one benchmark. See [AML spec 4.6](benchmarks/aml/loop.md#46-loop-mode). |

```yaml
architecture:
  pipeline:
    mode: continuous   # or batch, or loop (AML only)
```

- `lakebench run <config> --continuous` runs one config in continuous mode
  without editing it.
- `sustained` is a deprecated alias of `continuous`.

See [Compatibility matrix](compatibility-matrix.md) for support states and platform requirements.

## Using `lakebench config recommend`

`config recommend` shows the largest scale your cluster can hold for a
config, and what a larger scale needs.

```bash
lakebench config recommend
lakebench config recommend my-config.yaml
```

- It sizes the config as written (recipe, workload, mode, datagen settings)
  at each scale, with the same function as the `run` capacity check.
- It does not select a recipe.
- The config file is optional (default `lakebench.yaml`). A config that does
  not load is an error.
- The top-level `lakebench recommend` is deprecated and hidden from help.

## Advanced Configuration

A recipe sets the four architecture axes. Every other setting can be
overridden without leaving the recipe:

```yaml
name: my-lakehouse
recipe: polaris-iceberg-spark-trino     # recipe sets the architecture

platform:
  compute:
    spark:
      silver_executors: 16             # sizes silver-build (batch) or silver-stream (continuous)
      gold_executors: 12

architecture:
  query_engine:
    trino:
      worker:
        replicas: 4                    # more Trino workers than default
        memory: 32Gi

  pipeline:
    mode: continuous                    # continuous instead of batch

workload:
  datagen:
    scale: 100                       # 1 TB test

observability:
  enabled: true                        # per-deployment Prometheus, Grafana, Pushgateway
```

Full YAML schema: [Configuration Reference](configuration.md).

## See also

[Getting started](getting-started.md), [Trino](component-trino.md), [Spark](component-spark.md).
