# AML benchmark: loop mode

See also: batch in [4.1](pipeline.md#41-batch-mode), continuous in [4.3](pipeline.md#43-continuous-mode), loop records in [8.1](metrics.md#81-batch).

## 4.6 Loop mode

`lakebench run` with `pipeline.mode: loop` answers one question: what happens
to my platform as my bank runs month after month? Batch times one pass over a
fixed corpus and continuous times a stream. A loop run repeats the pipeline
once per month over a corpus that grows, and records how each stage, the
tables and the analysts' queries change as the history gets longer.

A loop run is its own comparison group. It compares only with another loop run
of the same configuration, never with batch or continuous
([10](comparability.md#10-comparability)). A rerun on the same deployment needs
`lakebench run --regenerate`, because bronze holds the previous run's slices.
Only one loop run can use a deployment at a time: the scores table and the
gold state are per deployment.

### Months and iterations

The corpus is the fixed 60-month batch corpus, cut into 60 slices of about one
month each (by calendar mass, not exact month boundaries). Iteration 1 deploys
slices 0 to 15, the starting history. Iteration k after it deploys slice
14 + k. `architecture.pipeline.cycles` is the number of iterations, 3 to 45.

- The first 14 months only feed the features of later ones. Month 14 is the
  first a customer is scored in.
- The newest month at any iteration is partial and is never scored. Months are
  read from the data at each iteration's tag, not assumed.
- Iteration 1 has one scorable month and no model. Iteration 2 trains the
  first model. Iteration 3 is the first to score with one.

### One iteration

| # | Stage | What it does | Counted as |
|---|---|---|---|
| 1 | datagen | deploys the iteration's slices (16 in iteration 1, else one) | left out of business seconds |
| 2 | bronze-verify | as [4.1](pipeline.md#41-batch-mode) | business |
| 3 | silver-build | appends the iteration's new month to silver and merges the dimensions (merge-on-read); silver is not rebuilt | business |
| 4 | ml-detect, from iteration 3 | scores the customers of the months that just became complete with the model in production | business |
| 5 | gold-finalize | detects the rules, writes the operations layer, then adds the model's alerts | business |
| 6 | gates | the AML batch gate and the TM verdict over the iteration's gold | measurement |
| 7 | tag | pins silver and gold at the iteration's snapshots | business |
| 8 | train, from iteration 2 | fits a challenger on the analysts' decisions and promotes it only if it is better | business |
| 9 | investigators | `benchmark.investigator_sessions` concurrent sessions run IQ1 to IQ4 over the case and alert history so far | measurement |
| 10 | period close | table maintenance, a time-travel read of iteration k - 2 from iteration 3, the storage measurement and the platform probe (needs `observability.enabled`) | measurement |

An iteration passes when its stages and gates pass. The run stops at the first
failed iteration and still cleans up. The benchmark and the planted-answer
scoring run once, after the last iteration, as in batch. A probe that returns
nothing is recorded `unknown` with its reason and never fails an iteration.

Gold is incremental, and it matches what a full pass would raise except where
noted:

- W2, W3 and W17 detect only what the new month can change, carrying state
  between iterations, and give the same alerts as a full pass over silver.
- W5 and W6 raise one alert per 30-day window per case, as continuous does
  ([4.3](pipeline.md#43-continuous-mode)). Loop W5 and W6 alert counts
  therefore differ from batch; compare a loop run with a loop run.
- The sanctions rescreen runs in the iteration whose months hold a list
  publication.
- W1, W4, W7 and W8 read all of silver every iteration.

### Train and promote

Training learns from what an analyst decided, never from the answer key. A
unit is a customer in a month, labelled 1 when an analyst escalated any alert on
the customer that month and 0 otherwise. A unit with an alert still waiting for
its first review is left out and counted. The job fails if its plan reads the
planted answer or the analysts' hidden truth.

- The challenger trains on up to 12 complete scorable months before the newest
  one (fewer until the history holds 12, then a flat window) and is evaluated
  on the newest complete month, which the model in production also scores.
- Training keeps every positive and samples the negatives down to
  `workload.loop.model.train_max_rows` (default 20,000,000); the record states
  the fraction kept when the cap binds.
- The first challenger is promoted when no model is in production. After that
  a challenger is promoted when its average precision beats production's by
  0.01. With no positive in the evaluation month the comparison is `unknown`
  and production stays.
- Iterations record `promoted`, `ap_challenger` and `ap_production`, and the
  loop table shows `v<k>` for a promotion and `=` for a kept model. They also
  record the months the challenger trained on (`train_months`) and the month it
  was evaluated on (`evaluate_month`); a run stored before these fields existed
  has neither.

Decisions are simulated ([8.5](tm-operations.md#85-tm-operations)), so model
average precision and rule yield describe the simulation, not detection quality.

### ML alerts

From the first iteration with a promoted model, gold-finalize raises model
alerts (rule `ML1_model`) after the rules. For each month the model scored,
`workload.loop.ml_alerts.share_of_rule_alerts` (default 0.03) of that month's
rule alerts, rounded half up, go to the highest-scored customers that no rule
alerted that month and that made a payment in it. The model therefore adds work
the rules would not have sent to an analyst. Earlier months are derived again
each iteration, so a month's model alerts follow its rule alerts if those
change. A value of 0 scores customers and raises none.

Planted-typology scoring counts model alerts like any alert.

### Tags and cleanup

Maintenance expires every snapshot nothing references, so each iteration's tag
pins its silver and gold snapshots long enough to be read later: the tags are
what the time-travel read of iteration k - 2 uses. `tags_live` is k, one set
per iteration, until cleanup.

At the end of the run, after the last measurement or after a failed iteration,
cleanup drops every loop tag, expires the snapshots only they held and deletes
the run's scratch prefix under `<gold>/_ml_loop/`. The outcome is `loop.cleanup`;
a failed cleanup fails the run and prints the tag prefix. An interrupted run
submits nothing: the next loop run of the configuration drops leftover tags in
its first iteration. The `_ml_loop/` bytes are reported as `loop_storage_bytes`
and are not part of any layer's size.

### Reading the curves

The record keeps a series per iteration, and the report draws five curves:

| Curve | Reads |
|---|---|
| business seconds per million history rows, stacked by stage | Spark time of the business stages per million rows in silver at the tag |
| business seconds | the same time, absolute, drawn beside the first |
| investigator p50 | the slowest of IQ1 to IQ4's median over the sessions (absolute) |
| maintenance seconds per GB | the iteration's maintenance time over silver's current GB |
| metadata bytes per GB | the table metadata of bronze, silver and gold over silver's current GB |

- A flat normalised line means the cost grows in proportion to history. A rising
  one means the platform costs more per unit of work: more files, metadata or
  snapshots.
- Flat per million rows is not a flat monthly bill. W1, W4, W7 and W8 and the
  operations layer read all of silver, so business seconds grow with history
  even when the normalised line is flat. Read the absolute line beside it.
- The investigator curve is absolute and expected to move with data.
- `growth` and `slope` in `loop.summary` leave out iteration 1, which carries
  the starting history.

Run-to-run noise was measured by repeating the same four-iteration, scale 1
configuration on one deployment. Between repeats, business seconds moved
0.5 to 2.9%, maintenance seconds per GB 0.7 to 1.7% and investigator p50 4 to
9%. Metadata bytes per GB moved 1.7 to 2.7% on Hive. The first iteration of a
fresh deployment is noisier: investigator p50 moved 28% there. Treat a move
inside these bands as noise. On Polaris, a rerun on the same deployment keeps
the previous run's table metadata files under the table location, because
Polaris refuses PURGE and drops are plain drops. The storage listing counts
them, so metadata bytes per GB is not comparable across reruns on one Polaris
deployment.

Short runs hide slow trends. Twelve iterations take history from 16 to 28
months, under twice its starting size, so slow build-up (small files,
metadata) can stay inside run-to-run noise. A longer run, up to 45 iterations,
shows more.

### Replay and Training in the report

A loop run's report has a Workload replay tab and a Training tab beside the
Scorecard. Hover a figure for its record path and whether it is recorded or
derived; a value the record does not hold shows NR, never a stand-in.

The replay plays the run back by iteration. A strip has one column per
iteration (k, newest month, history rows, a small bar per stage), and play,
pause, previous, next, a speed button and a scrubber move through the run's
clock. Clicking a column jumps to that iteration. The ten stage cards show the
current iteration, in the order it runs them:

| Card | Shows | Field |
|---|---|---|
| Datagen | seconds of the datagen window | `datagen_start`, `datagen_end` (derived: end minus start) |
| Bronze, Silver, ML detect, Gold, Tag, Train | input rows of the stage's job, or failed and its reason | `jobs[*].input_rows` of the cycle; status from `loop.stages.<stage>` |
| Gates | pass or fail | `loop.stages.gates` |
| Investigators | sessions run of requested, p50 | `loop.system.investigators` |
| Period close | maintenance seconds, and the reproduce step's seconds or why it was skipped | `loop.system.maintenance.maintenance_s`, `loop.system.reproduce` |

A card changes at its stage's recorded end. While the stage runs it shows only
the seconds elapsed of the recorded total; the record holds no counts inside a
stage. A stage's start is drawn as its end minus its recorded elapsed seconds,
because a job's recorded start is not the start of its work. A stage that did
not run reads "not run", "skipped" with its reason, or "no iteration record".

Under the cards, the rows at bronze, alerts, escalations and pending alerts at
gold-finalize, ML alerts at ml-detect, the model decision at train and the
physical bytes of bronze, silver and gold at the iteration's end appear when
that stage ends. The curves of Reading the curves grow one point per iteration,
at the iteration's recorded window end, with a button for each curve. A storage
chart steps up the physical bytes of bronze, silver and gold the same way. There
is no storage-rate lane, because the record sums write bytes across iterations
onto the last window, so no rate over time can be read.

The Training tab has one section per question, each with a chart and a table
by iteration:

- **Train seconds and training months**: `loop.stages.train.seconds` and the
  number of months in `business.model.train_months`. A line is fitted to the
  iterations that trained, seconds = fixed + per-month x months, by least
  squares (derived). It is not fitted with fewer than three distinct training
  month counts, and the tab says so.
- **Throughput**: train rows and units per train second (derived). A sample
  fraction below 1 means the training row cap bound and the rate is of the
  sampled set.
- **Model quality**: challenger and production average precision
  (`business.model`) with the 0.01 promotion margin drawn above production's
  and the promotions marked. The margin is documented in Train and promote, not
  recorded.
- **Model in production**: `version_in_production`, and the model each
  iteration's ML detect scores with, which is the one from the iteration
  before.
- **Model output**: ML1_model alerts, ML-only escalations and ML detect
  seconds.
- **Label supply**: `units`, `positives` and `censored_units`.

The months and the fit need the `train_months` field, which records stored before
it was added lack. Those records show NR for
the months and no fit; the other figures render unchanged.

### Limits

Figures from one hive run at scale 10 over twelve iterations, history 71 to 120
million rows. A run longer than twelve iterations was not tested.

- Silver grew about 1.9 GB physical per iteration, one month, from 27.5 to
  48.8 GB. A 45-iteration run projects to about 113 GB.
- Gold physical size grew from 1.4 to 18.8 GB, mostly snapshots the iteration
  tags keep until cleanup. Its current data grew from 1.1 to 2.0 GB.
- Gold-finalize took 660 s at iteration 2 and 857 s at iteration 12, growing
  20 to 35 s per iteration from the rules that still read all of silver and the
  operations layer. If that holds, about 1,800 s by iteration 45.
- Model scoring took 195 to 209 s per iteration from iteration 3 and does not
  grow with history: it computes features only for the months it scores.
- Training took 288 s at iteration 2 and 768 s at iteration 12 and was still
  growing. Its window of 12 months is not full until iteration 13, so a run of
  twelve iterations cannot show it level off.
- Labels exist only where a detector alerted: an analyst never decides a
  customer no rule and no model alerted.

### What is not measured

- Catalog commit latency and commit retries (writes are serial).
- Per-month benchmark throughput: the benchmark runs once at the end, as in
  batch. The investigator curve is the per-month query measure.
- Entity resolution, rule retuning, analyst backlog under limited capacity and
  queries contending with the month's batch.
- Streaming or real-time detection.
- Detection quality: decisions are simulated, and planted recall is a labelled
  secondary figure.

### The example and the loop table

`examples/aml-loop.yaml` is the AML recipe on Polaris with observability on:
`mode: loop`, `cycles: 12`, `investigator_sessions: 8` and `workload.loop: {}`,
so every loop setting takes its default. A loop config needs the AML workload on
Spark and Trino over Iceberg with a Hive or Polaris catalog, TM operations on
and pre-benchmark maintenance on, and `workload.retention_workload` off (the
iteration tags keep the snapshots the run needs, and the option would make each
maintenance round keep every snapshot); `--local` is refused.

The run prints one line of the loop table as each iteration ends, and the whole
table again after the scorecard; the report shows the same table. On a terminal
(standard output and standard error both, without `--json`) a panel also stays
at the bottom of the screen while the run goes: the iteration, each stage so
far with its time and the one running, the latest rows of the table (on a
terminal at least 112 columns wide) and the headline curves from iteration 2 as
one character per iteration. The panel reads only what the run has recorded,
so a run's numbers are the same with or without it.

```
iter  month  rows M  s/Mrow  biz s  inv p50  maint s/GB  meta/GB | alerts  ML  escal  pending  model
```

The columns before the bar are the curves above, with `month` the newest month
in the data and `rows M` the history size. After the bar: alerts raised that
iteration, how many are model alerts, how many were escalated, how many still
wait for a first review, and the model decision. A value not measured prints
`-`.
