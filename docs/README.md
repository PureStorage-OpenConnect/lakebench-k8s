# Lakebench Documentation

Lakebench evaluates lakehouse architectures through the workloads they
execute. The measurements are the product; these pages show how to run a
workload and read its results.

Most pages open with their type: Tutorial, Guide (a task), Reference or
Explanation. New here: do the [Getting Started](getting-started.md)
tutorial. Something failed: [Troubleshooting](troubleshooting.md) lists
errors and fixes by symptom.

## Tutorial

- [Getting Started](getting-started.md): prerequisites, install, first run,
  first report, teardown

## Guides

Deploy and operate:

- [Deployment](deployment.md): install the CLI, deploy, status, destroy,
  local mode
- [Operations](operations.md): shared clusters, shared components,
  ownership, parallel deployments, cleanup
- [Storage Backends](storage-backends.md): S3 configuration, path style,
  validated stores
- [Recipes](recipes.md): the 11 recipes and how to choose a catalog, table
  format and engine

Run and compare:

- [Running Pipelines](running-pipelines.md): pipeline stages, batch,
  continuous and AML loop modes
- [Data Generation](data-generation.md): scale factors, batch and
  continuous corpora, re-running and reuse
- [Custom Datagen Images](datagen-custom-images.md): building, pushing and
  configuring a datagen image
- [Tuning a continuous pipeline](benchmarking/continuous-tuning.md): levers
  when a stage falls behind
- [Comparing runs](benchmarking/comparing.md): comparability rules and
  disclosed differences

## Reference

Commands and configuration:

- [CLI Reference](cli-reference.md): every command and flag
- [Configuration](configuration.md): every YAML field and its default
- [Exit Codes](exit-codes.md): what each exit code means
- [Prerequisites](prerequisites.md): every cluster check and its fix
- [Sizing](sizing.md): minimum cluster per workload, mode and scale
- [Compatibility Matrix](compatibility-matrix.md): support states, tested
  platforms, component versions and images
- [Glossary](glossary.md): terms used in reports and records

Workloads. Read a workload's overview first, then its specification:

- Customer 360: [overview](benchmarks/c360-overview.md) (what the workload
  is, what each stage stresses, why you would run it), then the
  [specification](benchmarks/C360.md) (data model, pipeline stages, queries,
  metrics and comparability)
- AML: [overview](benchmarks/aml-overview.md), then the
  [specification](benchmarks/AML.md) (data model, seed policy, detection
  rules, scoring and comparability)

Scoring and records:

- [Benchmarking](benchmarking.md): what Lakebench measures, with links to
  each page below
- [Batch scorecard](benchmarking/scorecard.md): stage timing, throughput,
  efficiency
- [Continuous scores](benchmarking/continuous.md): freshness, sustained
  throughput, time-to-detect
- [Query benchmark](benchmarking/query-benchmark.md): per-query latency and
  QpH
- [Verdict](benchmarking/verdict.md): pass criteria and what they check
- [Maintenance and limits](benchmarking/maintenance.md): compaction, expiry,
  executor caps
- [Run records](benchmarking/records.md): provenance and the experiment
  block
- [HTML report layout](benchmarking/html-report.md): sections and how to
  read them

Components:

- Query engines: [Trino](component-trino.md),
  [Spark Thrift Server](component-spark-thrift.md),
  [DuckDB](component-duckdb.md)
- Catalogs: [Hive Metastore](component-hive.md),
  [Apache Polaris](component-polaris.md)
- Infrastructure: [Spark](component-spark.md),
  [PostgreSQL](component-postgres.md),
  [Observability](component-observability.md)

## Explanation

- [Architecture](architecture.md): how catalogs, table formats, pipeline
  engines and query engines fit together
- [AML Scoring](aml-scoring.md): how to read recall and precision, what the
  numbers mean and how to cite them
- [Development Guide](development.md): code map, CI, extension points and
  why the code is built as it is

## Contributing

- [Contributing](../CONTRIBUTING.md): setup, test tiers, pull requests and
  style
