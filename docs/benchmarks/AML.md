# AML (financial) Pipeline Benchmark Specification

- Workload version `aml-3` (`experiment.workload.version`).
- Generator model `datagen-v2-rs-0.4`.
- Query sets `qs12-910d16a91962` (batch with TM operations) and `qs8-ffe2bc1a012e` (FQ1 to FQ8).
- Maintenance policy `m2-2026-09-26`.

New here? Start with the [AML overview](aml-overview.md), which explains what
the workload is, what each stage stresses, and why you would run it.

The specification for engineers who run or compare the benchmark. It
describes the code of this release. For how to read the scores, see
[aml-scoring.md](../aml-scoring.md).

## Pages

1. [Purpose and scope](#1-purpose-and-scope)
2. [Data model](aml/data-model.md)
3. Data generation: [generator, scale, delivery, content](aml/generation.md) (3.1, 3.2, 3.4, 3.5, 3.7); [seed policy](aml/seed-policy.md) (3.3); [typologies and planting](aml/typologies.md) (3.6, 3.8, 3.9)
4. Pipeline: [batch, continuous, out-of-run commands, tick records](aml/pipeline.md) (4.1, 4.3, 4.4, 4.5); [detection rules](aml/rules.md) (4.2); [loop mode](aml/loop.md) (4.6)
5. [Correctness contract](aml/correctness.md)
6. [Query set](aml/queries.md)
7. [Execution rules](aml/execution-rules.md)
8. Metrics: [batch and both modes](aml/metrics.md) (8.1, 8.3); [continuous](aml/continuous-metrics.md) (8.2); [scoring, alert set, reference detector](aml/scoring.md) (8.4, 8.7, 8.8); [TM operations](aml/tm-operations.md) (8.5); [gold-finalize timing](aml/gold-timing.md) (8.6)
9. [Disclosure](aml/comparability.md#9-disclosure-requirements) and 10. [Comparability](aml/comparability.md#10-comparability)
11. [Supported compositions](#11-supported-compositions)
12. [Known limitations](aml/limitations.md)

## 1. Purpose and scope

Per architecture (catalog x table format x pipeline engine x query engine, on
a known system), the workload measures:

| Mode | Measures |
|---|---|
| Batch | time to turn a fixed raw corpus into queryable gold (`time_to_value_seconds`); data volume and requested compute used; query-set speed (`composite_qph`) |
| Continuous | gold staleness while datagen writes at the scale's offered load (`data_freshness_seconds`); time from a planted pattern's payments landing to its alert (`time_to_detect_seconds`); the ingest rate bronze holds; QpH while tables are written |
| Loop | per month of a growing history: business seconds per million history rows, investigator query p50, maintenance seconds and metadata bytes per GB; compares only with another loop run ([4.6](aml/loop.md#46-loop-mode)) |

Figures are valid only when the verdict passes
([5](aml/correctness.md#5-correctness-contract)); the conditions for comparing
two runs are in [10](aml/comparability.md#10-comparability).

What it does not claim:

- **It is not an AML product.** The rules are illustrative detectors with
  fixed parameters. The TM workflow is a seeded simulation with default
  analyst (0.90) and investigator (0.95) accuracies. Both are configurable
  and hashed into the workload parameters, so a change makes two runs not
  comparable ([7.3](aml/execution-rules.md#73-prohibited-changes-invalidate-a-result-or-are-refused)).
- **Detection quality is not an architecture property.** Recall and
  false-positive rate belong to the corpus and the rules. They are reported
  beside a run and never decide its verdict. These fail a run
  ([5](aml/correctness.md#5-correctness-contract)):
  - batch: rule errors, disallowed skips, expected rules that did not run,
    or zero alerts;
  - continuous: a mode-excluded rule that ran, an expected rule that
    skipped, errored or did not run on the scored [tick](../glossary.md#tick), or zero alerts.
- **Capped figures measure the cap.** Lakebench imposes executor ceilings,
  rule caps, the continuous [trickle](../glossary.md#trickle) and the TM
  per-customer alert cap ([7.4](aml/execution-rules.md#74-lakebench-imposed-caps)).
- **The fidelity gate and [registered looks](../glossary.md#look) measure
  generator realism**, not an architecture. Neither runs inside
  `lakebench run`.
  - On a development seed the gate runs on the cluster with
    `lakebench financial reference-score`.
  - A registered evaluation or robustness look is refused there. It runs
    only through `scripts/aml_gate.py --registered`, which records the look
    ([3.3](aml/seed-policy.md#33-seed-policy)).

## 11. Supported compositions

AML runs on Iceberg with a Trino query engine only, in batch, continuous and loop.
Recall and precision are scored with SQL on Trino, so a financial config on
any other query engine is refused at load.

The generated [support table](../compatibility-matrix.md#support-states)
lists support states per recipe and mode. AML is supported only on the cells
it lists; every other valid combination is unverified.

| Recipe | Query access path | Spark image | Notes |
|---|---|---|---|
| hive-iceberg-spark-trino (`default`) | catalog | 4.1.4 | |
| polaris-iceberg-spark-trino | catalog | 4.1.4 | |
| hive/polaris-iceberg-spark-{thrift,duckdb,none} | -- | -- | refused at load: the financial workload requires a Trino query engine to score recall and precision |
| hive-delta-spark-{trino,thrift,none} | -- | -- | refused at load: the AML stage scripts and DDL are Iceberg-only |

- The pipeline engine is Spark in every recipe. Every recipe uses
  `apache/spark:4.1.4-python3`; a config that sets `images.spark` runs that
  image.
- The release matrix's AML rows: batch
  hive-iceberg-spark-trino at scale 1 and 10, batch
  polaris-iceberg-spark-trino, continuous hive-iceberg-spark-trino,
  continuous polaris-iceberg-spark-trino, and loop on both
  hive-iceberg-spark-trino and polaris-iceberg-spark-trino.
- Continuous mode runs W2, W3, W4, W5 (transaction screen only, no rescreen),
  W6 and W17 on every recipe.
- `--local` is refused for AML; local mode runs Customer 360 batch only.
