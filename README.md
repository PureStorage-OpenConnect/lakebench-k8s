# Lakebench

[![Python 3.10+](https://img.shields.io/badge/python-3.10%20|%203.11%20|%203.12%20|%203.13-blue)](https://www.python.org/downloads/)
[![License](https://img.shields.io/badge/license-Apache%202.0-green)](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/LICENSE)

**Evaluate lakehouse architectures through the workloads they execute.**

Lakebench runs defined data workloads against configurable lakehouse
architectures on Kubernetes. It measures how the assembled system behaves,
where time and resources go, and how results change when the architecture or
operating conditions change. It produces measurements and supporting
context, not a verdict on the best architecture or its production
suitability.

## How Lakebench works

An experiment combines four elements:

- **Workload:** the data, processing, queries and outcomes that exercise the
  architecture.
- **Architecture:** the composition of processing engines, table formats,
  catalogs and query engines.
- **System:** the Kubernetes, compute, network and storage environment.
- **Execution conditions:** scale, resource allocations, execution mode and
  other controls.

`Workload x Architecture x System x Execution conditions -> Evidence`

Lakebench deploys the components, generates data, runs the workload,
collects measurements and writes reports.

## Workloads

- **Customer 360:** a retail analytics workload. Customer interactions are
  ingested, validated, transformed, aggregated and queried.
  ([overview](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/benchmarks/c360-overview.md))
- **Financial Crime / AML:** transaction-monitoring over synthetic financial
  transactions: ingestion, transformation, detection and analytical queries.
  It evaluates how the architecture executes the workload, not the
  effectiveness of a production AML system.
  ([overview](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/benchmarks/aml-overview.md))

## Running an experiment

### Install

```bash
pip install lakebench-k8s
```

Binaries that need no Python are on
[GitHub Releases](https://github.com/PureStorage-OpenConnect/lakebench-k8s/releases).

### Run

```bash
lakebench init --endpoint http://your-s3-endpoint:80    # writes lakebench.yaml
export LAKEBENCH_S3_ACCESS_KEY=...
export LAKEBENCH_S3_SECRET_KEY=...
lakebench admin install --component all lakebench.yaml  # once per cluster
lakebench run lakebench.yaml --generate --yes           # deploy, generate, run workload
lakebench report lakebench.yaml                         # print results
lakebench destroy lakebench.yaml --yes                  # remove what this deployment created
```

`--recipe <name>` selects the architecture and `--workload financial` selects
the AML workload; `lakebench config recipes` lists the 11 recipes with their
support state. [Getting Started](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/getting-started.md) walks through
each step, with what it does and how to recover when one fails.

## Results

Depending on the workload, a run records outcomes and correctness, stage
timings, throughput, query or detection performance, storage I/O, and
compute and memory use. Results describe behaviour under the conditions of
that run. Compare runs only when their execution conditions and workload
semantics match.

`lakebench report` prints a summary and the path to the HTML report.
`--render` writes a fresh copy; `--format json` or `csv` is for scripts.

## Prerequisites

Lakebench does not provision the Kubernetes cluster or the storage. You need
`kubectl` and `helm` on PATH, Kubernetes 1.26+ with permission to create a
namespace, S3-compatible object storage with an endpoint URL, access key and
secret key, and cluster capacity for the workload. `lakebench plan` checks
the cluster, [Sizing](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/sizing.md) lists the minimum cluster per
workload, mode and scale, and [Prerequisites](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/prerequisites.md) lists
every check and its fix. Tested platforms and storage:
[Compatibility Matrix](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/compatibility-matrix.md#platform-requirements).

## Documentation

- [Getting Started](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/getting-started.md): install, first run, teardown
- [Documentation index](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/README.md): full navigation
- [Troubleshooting](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/troubleshooting.md): errors and fixes, by symptom
- [Configuration](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/configuration.md): every YAML field
- [CLI Reference](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/cli-reference.md): every command and flag
- Workloads: [Customer 360](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/benchmarks/c360-overview.md) and
  [AML](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/benchmarks/aml-overview.md)
- [Recipes](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/recipes.md): the architectural compositions
- [Benchmarking](https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/benchmarking.md): what is measured and how to read it

## License

Apache 2.0
