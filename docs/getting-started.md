# Getting Started

Tutorial: from an empty cluster to a first report and back. Install the CLI,
write a configuration, deploy, run the pipeline at scale 1, read the report
and destroy the deployment. The default stack is Polaris, Iceberg, Spark and
Trino, configured from one YAML file.

Terms used below:

- **Bronze, silver and gold** are the three S3 buckets of a deployment and
  the three stages that fill them. Bronze holds the raw data, silver the
  cleaned and enriched tables, and gold the aggregated tables.
- **Corpus** is the synthetic dataset Lakebench generates into bronze. It is
  identified by the generator, the seed and the scale
  ([Glossary](glossary.md#corpus-id)).

## Before you start

You need:

- **A Kubernetes cluster, 1.26 or later,** and permission to create a
  namespace. `deploy` creates its own and refuses one it did not create (see
  [Operations](operations.md)). Which platforms are tested is stated in
  [Platform Requirements](compatibility-matrix.md#platform-requirements).
  On OpenShift, Lakebench grants the `anyuid` Security Context Constraint to
  its Spark and PostgreSQL service accounts, and stops the deploy if that
  grant is refused.
- **`kubectl` and `helm` on PATH.** `kubectl` does all Kubernetes
  operations. `helm` installs the Spark Operator and the Stackable
  operators (Hive catalog). Lakebench does not need `oc`, even on
  OpenShift.
- **A default StorageClass,** or set `postgres.storage_class` and
  `deps.storage_class` in your config. Check with `kubectl get sc`.
- **S3-compatible object storage:** an endpoint URL, an access key and a
  secret key, with access to the bronze, silver and gold buckets. The
  validated and expected stores are listed in
  [Storage Backends](storage-backends.md).
- **Room for the run.** [Sizing](sizing.md) has the minimum cluster per
  workload, mode and scale, and `lakebench plan` computes it for your
  config.

Every cluster check, and the fix for each, is on the
[Prerequisites](prerequisites.md) page.

## 1. Install the CLI

```bash
pip install lakebench-k8s
lakebench version
```

Binaries that need no Python (Linux amd64, macOS amd64 and arm64), the
install script and source installs are in
[Deployment](deployment.md#installing-the-cli).

## 2. Generate a configuration file

```bash
lakebench init --name my-first-lakehouse --endpoint http://your-s3-endpoint:80
export LAKEBENCH_S3_ACCESS_KEY=YOUR_ACCESS_KEY
export LAKEBENCH_S3_SECRET_KEY=YOUR_SECRET_KEY
```

`init` writes `lakebench.yaml` in the current directory and prints what it
chose on stderr.

- Without `--name`, the name is `lb-<user>-<4 hex>`, new on every `init`.
- Without `--recipe`, the recipe is `polaris-iceberg-spark-trino`.
- Credentials are `${VAR}` references, never plaintext. `--credentials-env
  PREFIX` picks other variable names. `--access-key` and `--secret-key` are
  refused.
- The recipe sets the catalog, table format, pipeline engine and query
  engine. A component with a different value (say `catalog.type: hive`
  under this recipe) is refused at load, naming both keys. Pick another
  recipe with `lakebench init --recipe` instead.

You do not need to edit the file for this tutorial. How to read it and how
to set a key it leaves commented out:
[Generating a Starter Config](configuration.md#generating-a-starter-config).

## 3. Install the shared cluster components

A cluster admin does this once per cluster. The command reads the config
file from step 2:

```bash
lakebench admin install --component all lakebench.yaml --dry-run   # what it would install
lakebench admin install --component all lakebench.yaml             # once per cluster
lakebench admin doctor lakebench.yaml                              # confirm everything is in place
```

What each piece is and when it is needed:
[Operations](operations.md#installing-the-shared-pieces). For Polaris, see
the [Polaris Quick Start](component-polaris.md).

## 4. Plan and validate

```bash
lakebench plan lakebench.yaml
lakebench config validate lakebench.yaml
```

- `plan` shows the minimum cluster, the cluster prerequisites, the Polaris
  client secret's source and the hosts the deploy contacts. A missing
  scratch StorageClass, Spark Operator or Stackable fails with the
  `admin install` command a cluster admin runs. `--offline` sizes without a
  cluster.
- `config validate` checks YAML syntax, the schema, Kubernetes connectivity
  and S3 reachability. Fix any errors before you continue.
- Before the first deploy, its Spark Operator section reports that the
  namespace is not watched yet. That is expected: `deploy` adds it.

## 5. Run

```bash
lakebench run lakebench.yaml --yes
```

- `run` fills the bronze bucket with the corpus first. To rerun over the
  same corpus, add `--skip-generate`; a bronze bucket that already holds
  data is refused (exit 3) unless you pass `--skip-generate` or
  `--regenerate`.
- `--yes` lets `run` deploy the namespace and components. Without it `run`
  refuses and asks you to run `lakebench deploy` first.
- Scale 1 (about 10 GB) exercises every stage.

`run` executes three Spark jobs in sequence, then the query benchmark:

1. **bronze-verify** validates and deduplicates the raw Parquet data.
2. **silver-build** enriches, normalizes and writes an Iceberg table.
3. **gold-finalize** aggregates into an executive dashboard.
4. **benchmark** runs 8 analytical queries (12 for AML) against the silver
   and gold tables through the query engine (Trino by default).

To run the steps one at a time:

```bash
lakebench deploy lakebench.yaml --yes         # deploy infrastructure
lakebench status lakebench.yaml               # verify deployment
lakebench generate lakebench.yaml             # generate test data
lakebench run lakebench.yaml --skip-generate  # run pipeline + benchmark
```

To re-run one stage, see [Running Pipelines](running-pipelines.md).

## 6. Read the report

```bash
lakebench report lakebench.yaml
```

- Every run writes `lakebench-output/runs/run-<id>/report.html`: job
  performance, query latencies, throughput, storage I/O and a configuration
  snapshot.
- `lakebench report` prints the latest run's summary and the path to that
  file.
- `lakebench report --render` writes a fresh copy under
  `lakebench-output/reports/` without touching the original.
- `lakebench report --list` lists all recorded runs.
- `lakebench report lakebench.yaml --format table` prints the stage matrix
  (`--format json` or `csv` for scripts).

What the numbers mean: [Benchmarking](benchmarking.md).

## 7. Tear down

```bash
lakebench destroy lakebench.yaml --yes
```

`destroy` asks first; `--yes` skips the prompt (`--force` is the same flag).
It removes only what this deployment created:

- It stops the Spark jobs and datagen pods, and removes the tables from the
  catalog without deleting files.
- It empties the buckets and deletes the ones Lakebench created. Buckets that
  existed before deploy are kept.
- It tears down the components and deletes the namespace.

The full order and the bucket ownership rules are in
[Deployment](deployment.md#destroy-order).

## What next

- **A step failed.** [Troubleshooting](troubleshooting.md#a-step-of-a-first-run-fails)
  lists the recovery for each step of this tutorial.
- **Compare two configurations.**
  [Comparing runs](benchmarking/comparing.md#a-worked-comparison) runs a
  second recipe and says when the two reports can be compared.
- **Run without a cluster.** [Local mode](deployment.md#local-mode-no-cluster)
  runs Customer 360 batch on podman or docker.
- **Scale up.** Change `scale` in the config; see
  [Data generation](data-generation.md) for scale factors and row counts.
  `lakebench config recommend lakebench.yaml` gives the largest scale your
  cluster holds, and the `generate` and `run` timeouts grow with scale
  ([Operations](operations.md#several-deployments-on-one-cluster)).
- **Other recipes and workloads.** [Recipes](recipes.md) lists the recipes;
  `lakebench init` writes `polaris-iceberg-spark-trino`, and a config with no
  recipe falls back to Hive, Iceberg and Trino. Component versions and
  overrides: [Supported Components](compatibility-matrix.md#components).
- **AML (financial crime).** Any Iceberg recipe with a Trino query engine
  runs it; `none`, `duckdb` and `spark-thrift` are refused at load, because
  recall and precision are scored with SQL on Trino. Set
  `workload.schema: financial`, or start from
  [`examples/polaris-iceberg-spark-financial.yaml`](../examples/polaris-iceberg-spark-financial.yaml).
  `run` scores the nine detection rules (W1-W8 and W17) with SQL after
  gold-finalize. Recall and precision from the default seed, 43, are
  in-sample and uncalibrated; see [AML Scoring](aml-scoring.md).
- **Inspect a deployment.** `lakebench status`, `lakebench config show`,
  `lakebench logs lakebench.yaml trino --follow` and `lakebench query`; the
  last takes `--example revenue`, `channels`, `engagement` or `clv`, or your
  own `--sql`. Every command and flag: [CLI Reference](cli-reference.md).
- [Running Pipelines](running-pipelines.md): batch, continuous and AML loop modes
- [Configuration](configuration.md): every YAML field
- [Choosing a catalog](recipes.md#choosing-a-catalog): Hive or Polaris
