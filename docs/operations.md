# Operations

Guide: running Lakebench on a shared cluster: one-time setup, what each command owns, parallel deployments and cleanup.

- First run on a new cluster: [Getting Started](getting-started.md).
- Deploy and destroy steps in order: [Deployment](deployment.md).

---

## Before the first deploy

**A cluster admin installs the shared pieces once:** the Spark Operator, the Stackable operators (Hive recipes), the scratch StorageClass and the kubelet-metrics ClusterRole for observability. Prometheus, Grafana and the Pushgateway are not shared; each deployment runs its own in its namespace.

- `deploy` never installs them. It checks they exist and stops with the install command when one is missing. The exception is the ClusterRole: its absence is a warning.
- The admin installs each with `lakebench admin install --component <name>`. On OpenShift this also grants the Spark Operator's service accounts the `anyuid` SCC.
- [Prerequisites](prerequisites.md) lists every check.

**Size the cluster with `lakebench plan`.**

- `lakebench plan <config>` prints the components, the minimum cluster and the prerequisites for a config.
- It checks the current cluster, or none with `--offline` or `--cores`/`--memory`.
- Its figures come from the sizing function behind the `run` capacity check.
- [Sizing](sizing.md) has the defaults per workload, mode and scale.

**Give scratch and metadata different storage classes.**

- Spark recomputes shuffle and spill on failure, so the scratch class should keep one replica (`platform.storage.scratch.storage_class`, `px-csi-scratch` with `repl=1` on Portworx). More replicas only multiply the storage used. See [Scratch StorageClass](#installing-the-shared-pieces).
- PostgreSQL holds the catalog metadata for every table, so give it a replicated class (`platform.compute.postgres.storage_class`, for example `px-csi-db` with `repl=3`).
- See [PostgreSQL](component-postgres.md) and [Spark](component-spark.md#scratch-storage-shuffle-pvcs).

---

## Installing the shared pieces

A cluster admin runs this once per cluster:

```bash
lakebench admin install --component all lakebench.yaml --dry-run   # what it would install
lakebench admin install --component all lakebench.yaml
lakebench admin doctor lakebench.yaml                              # confirm everything is in place
```

`--component all` installs what the config uses:

- the scratch StorageClass, when scratch is on (below)
- the Spark Operator
- the Stackable operators (Hive recipes)
- the kubelet-metrics ClusterRole (`lakebench-kubelet-metrics`), when `observability.enabled` is set

Name one with `--component scratch-storage-class`, `spark-operator`,
`stackable` or `observability` (repeatable).

Re-running is safe:

- A component that is already installed is left as it is, whatever version
  the config names; it warns when the versions differ.
- On a cluster with everything installed and ready, it changes nothing and
  exits 0.

Developers then run `lakebench deploy`, `run` and `destroy` without
cluster-admin rights.

**The cluster lease.** Every `admin` mutation holds the cluster lease, so
two admins do not race each other. Deploys and destroys wait while it is
held: [Several deployments on one cluster](#several-deployments-on-one-cluster).

**Scratch StorageClass.** Scratch PVCs are on by default for a batch run at scale 50 and above, or when the config sets an executor scratch size; off otherwise.

- Set `platform.storage.scratch.enabled` to choose explicitly. Setting only the class does nothing.
- When scratch is on, the named `StorageClass` must exist before `deploy` runs.
- `deploy` refuses with an error naming the fix rather than creating it, because parallel deploys racing to create it could remove it under an in-flight run.
- Install it with `lakebench admin install --component scratch-storage-class lakebench.yaml`.

**Spark Operator.** The Kubeflow Spark Operator v2.x (2.6.0 is the current
default) must be installed cluster-wide before any `lakebench deploy`.

- `deploy` adds its own namespace to the operator's `spark.jobNamespaces`
  watch list under the cluster lease. `destroy` removes it again.
- Never edit that list by hand with `helm upgrade --reuse-values`. It skips
  the lease and can drop another deployment's entry.
- `admin install --component spark-operator` takes the lease and runs
  `helm install` (never an upgrade) at the config's
  `platform.compute.spark.operator.version`.
- `--version` naming another version than the installed one is refused:
  exit 2, or exit 3 with `--allow-version-change`, which lists the
  deployments using it and any deleted namespaces still in its watch list.
- Lakebench does not automate a version change: `helm upgrade` leaves the
  chart's `crds/` at the installed version.

**Stackable operators** (Hive recipes only).

- The admin installs all four (commons, listener, secret, hive) once with `lakebench admin install --component stackable lakebench.yaml`.
- The version is the config's `architecture.catalog.hive.operator.version` (SDP 25.7.0 by default).
- The 1.6 key `architecture.catalog.hive.operator.install: true` is refused, and the error names this command.
- Polaris recipes need no catalog operator; Lakebench deploys Polaris directly.

---

## What each command owns

**One config is one deployment.** A deployment is its namespace, everything in it, and the S3 buckets it owns.

- `deploy` creates the namespace and stamps it with the deployment's identity (its name and the cluster's API-server fingerprint) and a per-deploy nonce. It adds the namespace to the Spark Operator's watch list.
- `destroy` re-checks the nonce and the namespace UID before every step. It stops with `Destroy NOT completed` when another deploy has taken the namespace over.
- A destroy racing a redeploy of the same name therefore stops instead of deleting the new deployment. Re-running it is safe.
- Deploy keeps its state in `.lakebench/` beside the config file. Keep the config and that directory together, or a later `run` or `destroy` cannot find the deployment.

**Let `deploy` create the namespace.**

- A namespace you create by hand carries no identity stamp, so `deploy` refuses to adopt it unless you pass `--force-legacy`.
- Run `lakebench deploy <config>` (or `lakebench run <config> --yes`, which deploys first) against a namespace that does not exist yet. It creates, stamps and registers the namespace.
- Where users cannot create namespaces, an admin creates an empty one and the config sets `platform.kubernetes.create_namespace: false`. The first deploy claims it with `--force-legacy`.
- Pass that flag only when the namespace and every bucket the config names are empty and yours. It also claims the config's existing untagged buckets, and `destroy` later empties them.

**`run` checks its inputs before it starts.** Each refusal names the flag or command that resolves it. It refuses when:

- the config or node quantities cannot be read for the capacity check. A capacity shortfall itself prints `WARNING: estimated capacity shortfall, continuing` and the run goes on; `deploy` runs the same check without datagen.
- the deployment's dependency set is not verified.
- on a run that generates, the datagen prefix of the bronze bucket already holds objects. On a bucket the deployment can prove it owns, `--regenerate` clears the prefix and `--skip-generate` reuses it. On one it cannot prove it owns, `--allow-stale-bronze` generates over the objects and records that.

A run that exits 0 still needs reading: the record's verdict and the stage row counts say whether it produced the output it should.

---

## Several deployments on one cluster

**Use one namespace and one config per deployment.** Deployments in different namespaces share only the cluster-wide pieces above.

- Changes to shared mutable state, the Spark Operator's `spark.jobNamespaces`, go through the cluster lease: the `lakebench-cluster-lock` ConfigMap in `lakebench-system`. Two deploys or destroys at once cannot lose each other's watch-list entry.

**A deploy or destroy can wait on the lease.**

- A deploy or destroy has a hold budget of 750 s; an `admin` command 1,800 s.
- A watch-list change waits for up to three deploy or destroy holds (3 x 750 s = 2,250 s; a deploy's wait counts against its `--timeout`), then fails naming the holder, with nothing shared changed. A long admin hold can outlast that wait.
- A crashed holder's lease expires an hour after it was taken. That can be later than a waiting deploy gives up; re-run the deploy once `lakebench admin status` shows the lease expired.
- `lakebench admin status` shows who holds the lease. `lakebench admin release-lock` clears an expired one, and with `--force` a live one; it is for a cluster admin who has checked the holder is gone.

**Leave headroom.**

- The capacity check counts free allocatable capacity when `run` starts, not what other deployments will request later. Deployments started together can each pass and then compete.
- Check the sum of their `lakebench plan` minimums against the cluster before starting them.
- `run --timeout` is per job. It defaults to an hour or two minutes per scale unit, whichever is larger (for AML, longer, and never under 90 minutes).
- A value below the default shortens it. When runs share the cluster, raise it rather than lower it.

**Stagger deploys.**

- Each deploy resolves its jars and wheels once, in the deployment's dependency server, from Maven Central (with its Google mirror) and PyPI. Many deploys at once can be rate-limited; later runs fetch nothing from outside.
- On a cluster that runs many, point `platform.deps.maven_repository` and `platform.deps.pypi_index` at a mirror. See [Prerequisites](prerequisites.md#egress-for-the-dependency-resolve).

---

## Cleaning up

**Check where you are pointing before anything destructive.**

- Lakebench pins one kubeconfig context per command (`platform.kubernetes.context`, or the current context when that is empty) and refuses to switch mid-command.
- `destroy` also refuses when the cluster's API server does not match the one the deployment was made on.
- Still confirm the context yourself first (`kubectl config current-context`, and `oc whoami` on OpenShift).

**Destroy with `lakebench destroy <config>`, never `kubectl delete namespace`.**

- Destroy takes the namespace off the operator's watch list under the lease before it deletes it.
- It keeps the namespace when an operator pod still watches it. Deleting a watched namespace crash-loops the operator for every deployment on the cluster.
- Which buckets it empties and deletes: [Bucket ownership](deployment.md#bucket-ownership).
- A `kubectl delete namespace`, or a delete by name prefix, skips the watch-list removal and the ownership checks.
- Step by step: [Deployment](deployment.md#destroy-order).

**Remove data without removing the deployment with `lakebench clean`.** It
empties the silver or gold layer and leaves the infrastructure up. Bronze
regeneration and deleting local evidence are refused. See
[Deployment](deployment.md#selective-cleanup).

---

## Where the output goes

Every command writes under `lakebench-output/` in the working directory.

- `runs/run-<id>/` holds each run's `metrics.json` and `report.html`.
- `journal/` holds the session provenance logs.
- Keep that directory: `report` reads the records in it.
- Layout: [Run records](benchmarking/records.md).
