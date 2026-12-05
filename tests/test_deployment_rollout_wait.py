"""A redeploy waits on the new revision, not on the pods it replaces."""

from __future__ import annotations

from types import SimpleNamespace as NS
from unittest.mock import patch

import pytest

from lakebench.k8s import wait
from lakebench.k8s.wait import WaitStatus, _rollout_pending, wait_for_deployment_ready

SELECTOR = {"app": "unity"}


def _deployment(*, desired=1, ready=0, updated=0, total=0, generation=2, observed=2):
    return NS(
        metadata=NS(generation=generation),
        spec=NS(replicas=desired, selector=NS(match_labels=SELECTOR)),
        status=NS(
            ready_replicas=ready,
            updated_replicas=updated,
            replicas=total,
            observed_generation=observed,
        ),
    )


def _pod(name, template_hash, *, waiting=None, restarts=0, ready=False):
    state = NS(waiting=NS(reason=waiting, message="back-off") if waiting else None)
    status = NS(state=state, restart_count=restarts, ready=ready)
    return NS(
        metadata=NS(name=name, labels={"pod-template-hash": template_hash}),
        status=NS(container_statuses=[status], phase="Running", conditions=[]),
    )


def _replica_set(template_hash, revision):
    return NS(
        metadata=NS(
            annotations={"deployment.kubernetes.io/revision": str(revision)},
            labels={"pod-template-hash": template_hash},
        )
    )


class _Core:
    def __init__(self, pods):
        self.pods = pods

    def list_namespaced_pod(self, namespace, label_selector):
        wanted = dict(p.split("=", 1) for p in label_selector.split(","))
        keep = [
            p
            for p in self.pods
            if all(p.metadata.labels.get(k) == v for k, v in wanted.items() if k != "app")
        ]
        return NS(items=keep)


class _Apps:
    def __init__(self, deployment, replica_sets):
        self.deployment = deployment
        self.replica_sets = replica_sets

    def read_namespaced_deployment(self, name, namespace):
        return self.deployment

    def list_namespaced_replica_set(self, namespace, label_selector):
        return NS(items=self.replica_sets)


def _wait(deployment, pods, replica_sets, timeout=0.2):
    apps = _Apps(deployment, replica_sets)
    with (
        patch("kubernetes.client.AppsV1Api", return_value=apps),
        patch("kubernetes.client.CoreV1Api", return_value=_Core(pods)),
    ):
        return wait_for_deployment_ready(
            None, "unity", "ns", timeout_seconds=timeout, poll_interval=0
        )


OLD_RS = _replica_set("old", 1)
NEW_RS = _replica_set("new", 2)


def test_crash_looping_old_pod_does_not_fail_a_healthy_new_revision():
    deployment = _deployment(ready=1, updated=1, total=1)
    pods = [
        _pod("old", "old", waiting="CrashLoopBackOff", restarts=40),
        _pod("new", "new", ready=True),
    ]
    assert _wait(deployment, pods, [OLD_RS, NEW_RS]).status is WaitStatus.READY


def test_a_ready_old_pod_does_not_make_a_broken_new_revision_ready():
    # The old pod still serves, so ready_replicas is 1, but nothing runs the
    # new template: that is not a finished deploy.
    deployment = _deployment(ready=1, updated=0, total=1)
    pods = [_pod("old", "old", ready=True)]
    result = _wait(deployment, pods, [OLD_RS, NEW_RS])
    assert result.status is WaitStatus.TIMEOUT
    assert "rollout pending" in result.message


def test_crash_loop_of_the_new_revision_still_fails_fast():
    deployment = _deployment(ready=0, updated=1, total=2)
    pods = [
        _pod("old", "old", ready=True),
        _pod("new", "new", waiting="CrashLoopBackOff", restarts=40),
    ]
    result = _wait(deployment, pods, [OLD_RS, NEW_RS])
    assert result.status is WaitStatus.FAILED
    assert "new" in result.message and "CrashLoopBackOff" in result.message


def test_old_crash_loop_alone_does_not_end_the_wait_early():
    # New pod has not been created yet; the old crash loop must not be blamed.
    deployment = _deployment(ready=0, updated=0, total=1)
    pods = [_pod("old", "old", waiting="CrashLoopBackOff", restarts=40)]
    assert _wait(deployment, pods, [OLD_RS, NEW_RS]).status is WaitStatus.TIMEOUT


def test_unreadable_replica_sets_keep_the_previous_behavior():
    class _Broken(_Apps):
        def list_namespaced_replica_set(self, namespace, label_selector):
            raise RuntimeError("forbidden")

    deployment = _deployment(ready=0, updated=1, total=1)
    pods = [_pod("only", "x", waiting="CrashLoopBackOff", restarts=40)]
    with (
        patch("kubernetes.client.AppsV1Api", return_value=_Broken(deployment, [])),
        patch("kubernetes.client.CoreV1Api", return_value=_Core(pods)),
    ):
        result = wait_for_deployment_ready(None, "unity", "ns", timeout_seconds=1, poll_interval=0)
    assert result.status is WaitStatus.FAILED


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({"ready": 1, "updated": 1, "total": 1}, None),
        ({"ready": 1, "updated": 1, "total": 1, "generation": 3, "observed": 2}, "not yet seen"),
        ({"ready": 1, "updated": 0, "total": 1}, "0/1 replicas run the latest revision"),
        ({"ready": 1, "updated": 1, "total": 2}, "1 replicas of an older revision"),
    ],
)
def test_rollout_pending(kwargs, expected):
    pending = _rollout_pending(_deployment(**kwargs))
    if expected is None:
        assert pending is None
    else:
        assert expected in pending


def test_statefulsets_keep_the_plain_ready_check():
    # The rollout guard is a Deployment concept; a StatefulSet is unchanged.
    sts = NS(
        spec=NS(replicas=1, selector=NS(match_labels=SELECTOR)),
        status=NS(ready_replicas=1),
    )

    class _SApps:
        def read_namespaced_stateful_set(self, name, namespace):
            return sts

    with patch("kubernetes.client.AppsV1Api", return_value=_SApps()):
        result = wait.wait_for_statefulset_ready(
            None, "db", "ns", timeout_seconds=1, poll_interval=0
        )
    assert result.status is WaitStatus.READY
