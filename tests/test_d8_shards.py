"""D8 shard plan helpers: instances become connected components that each go
to one shard whole, and a plan in which an instance spans shards is refused."""

from __future__ import annotations

import pytest

from lakebench.aml import d8_shards as d8


def test_components_representative_is_the_smallest_key_of_the_component():
    reps = d8.components([[5, 3, 9], [9, 12], [20, 21]])
    assert reps == {5: 3, 3: 3, 9: 3, 12: 3, 20: 20, 21: 20}


def test_components_chain_merges_through_a_later_bridging_instance():
    # {1,2} and {8,9} are separate until [2, 8] joins them.
    assert set(d8.components([[1, 2], [8, 9]]).values()) == {1, 8}
    reps = d8.components([[1, 2], [8, 9], [2, 8]])
    assert set(reps.values()) == {1}
    assert set(reps) == {1, 2, 8, 9}


def test_components_larger_key_arriving_first_still_yields_the_smallest_root():
    reps = d8.components([[9, 7], [7, 2], [2, 5]])
    assert set(reps.values()) == {2}


def test_components_independent_of_instance_and_key_order():
    inst = [[4, 1], [7, 8], [8, 1], [30, 31]]
    forward = d8.components(inst)
    backward = d8.components([list(reversed(i)) for i in reversed(inst)])
    assert forward == backward


def test_components_ignores_none_keys_and_empty_instances():
    reps = d8.components([[None, 4, None, 6], [], [None], [6, 9]])
    assert reps == {4: 4, 6: 4, 9: 4}
    assert d8.components([]) == {}


def test_components_single_key_instance_and_repeated_key():
    assert d8.components([[7]]) == {7: 7}
    assert d8.components([[7, 7, 7]]) == {7: 7}


def test_components_accepts_string_keys_and_generators():
    reps = d8.components(iter([iter(["b", "a"]), iter(["c"])]))
    assert reps == {"b": "a", "a": "a", "c": "c"}


def test_component_sizes_counts_keys_per_representative():
    reps = d8.components([[5, 3, 9], [9, 12], [20, 21], [40]])
    assert d8.component_sizes(reps) == {3: 4, 20: 2, 40: 1}
    assert d8.component_sizes({}) == {}


def test_a_plan_built_from_components_never_leaks():
    instances = {"a": [1, 2], "b": [2, 3], "c": [7, 8], "d": [10]}
    reps = d8.components(instances.values())
    # Each component goes to a shard whole.
    shard_of = {k: r % 3 for k, r in reps.items()}
    assert d8.spanning_instances(instances, shard_of) == []
    d8.check_plan(instances, shard_of)


def test_spanning_instances_lists_each_leaking_instance_sorted():
    instances = {"b": [1, 2], "a": [3, 4], "c": [5, 6]}
    shard_of = {1: 0, 2: 1, 3: 0, 4: 1, 5: 2, 6: 2}
    assert d8.spanning_instances(instances, shard_of) == ["a", "b"]


def test_spanning_instances_ignores_keys_without_a_shard():
    # Party 99 is not a customer, so it is never scored and never spans.
    assert d8.spanning_instances({"x": [1, 99]}, {1: 0}) == []
    assert d8.spanning_instances({"x": [98, 99]}, {}) == []


def test_spanning_instances_sorts_mixed_ids_by_text():
    instances = {10: [1, 2], 9: [3, 4]}
    shard_of = {1: 0, 2: 1, 3: 0, 4: 1}
    assert d8.spanning_instances(instances, shard_of) == [10, 9]


def test_check_plan_refuses_a_leak_and_names_the_count_and_first_instance():
    instances = {"a": [1, 2], "b": [3, 4], "ok": [5, 6]}
    shard_of = {1: 0, 2: 1, 3: 0, 4: 1, 5: 0, 6: 0}
    with pytest.raises(ValueError) as e:
        d8.check_plan(instances, shard_of)
    msg = str(e.value)
    assert "2 planted instance(s) span shards" in msg
    assert "first: a" in msg and "refusing to score" in msg


def test_check_plan_accepts_empty_plan():
    d8.check_plan({}, {})
