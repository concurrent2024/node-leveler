"""Victim selection, quota gates and cross-shape placement.

Balancing has no pool layer any more: a node is hot or it is not, a target has room or it does
not, and a pod from a 4C node may land on a 16C node exactly like it may land on another 4C
node. These tests pin that shape.
"""
import balancer as B
from conftest import fill, make_node, make_pod


def _candidate(ns="app1", name="app1", owner_uid="rs-1", **kw):
    p = make_pod(name, ns=ns, owner_uid=owner_uid, **kw)
    p["_act"] = (0.01, 32 * 1024 ** 2)
    p["_act_known"] = True
    return p


def _world(src_pods, target_pods, *, single=True):
    src = fill(make_node(name="small", cpu=4, mem_gb=16, pods=46), src_pods - 1)
    pod = _candidate()
    src.add(pod)
    src.finalize()
    tgt = fill(make_node(name="large", cpu=16, mem_gb=64, pods=211, group="pool-b"), target_pods)
    rs = {pod["metadata"]["ownerReferences"][0]["uid"]: 1 if single else 2}
    return src, pod, tgt, rs, {"small": src, "large": tgt}


def _quota(**kw):
    q = {"cycle": 4, "single": 1, "sts": 0, "per_node": {}, "per_ns": {}, "daily": 100}
    q.update(kw)
    return q


def test_slot_pressure_moves_a_pod_onto_a_larger_shape():
    """A 4C node at 87% of its slots may offload to a 16C node with room.

    The old design compared percentages across machine shapes and vetoed this move; it is the
    exact geometry that produced a whole round with zero moves.
    """
    src, pod, tgt, rs, world = _world(40, 183)
    c, t = B.choose_move(src, "pod", [tgt], rs, world, {"cooldowns": {}, "moves": []},
                         _quota(), set(), {})
    assert c is not None and c["pod"]["metadata"]["uid"] == pod["metadata"]["uid"]
    assert t.name == "large"


def test_a_target_that_is_only_slightly_emptier_is_still_accepted():
    """No "must be N points better than the source" rule: the absolute ceilings alone decide."""
    src, _, _, rs, world = _world(40, 188)          # target 189/211 = 89.6% after the move
    ok, _ = B.choose_move(src, "pod", [world["large"]], rs, world, {"cooldowns": {}, "moves": []},
                          _quota(), set(), {})
    assert ok is not None

    src2, _, _, rs2, world2 = _world(40, 189)       # target 190/211 = 90.0% -> over the ceiling
    bad, _ = B.choose_move(src2, "pod", [world2["large"]], rs2, world2,
                           {"cooldowns": {}, "moves": []}, _quota(), set(), {})
    assert bad is None


def test_single_replica_quota_blocks_the_move():
    src, _, tgt, rs, world = _world(40, 183)
    c, _ = B.choose_move(src, "pod", [tgt], rs, world, {"cooldowns": {}, "moves": []},
                         _quota(single=0), set(), {})
    assert c is None


def test_multi_replica_pods_are_not_limited_by_the_single_quota():
    src, _, tgt, rs, world = _world(40, 183, single=False)
    c, _ = B.choose_move(src, "pod", [tgt], rs, world, {"cooldowns": {}, "moves": []},
                         _quota(single=0), set(), {})
    assert c is not None


def test_statefulsets_need_their_own_quota():
    src = fill(make_node(name="small", cpu=4, mem_gb=16, pods=46), 39)
    pod = make_pod("db-0", ns="app1", owner="StatefulSet", owner_name="db", owner_uid="st-1")
    pod["_act"] = (0.01, 64 * 1024 ** 2)
    pod["_act_known"] = True
    src.add(pod)
    src.finalize()
    tgt = fill(make_node(name="large", cpu=16, mem_gb=64, pods=211, group="pool-b"), 100)
    rs = {"st-1": 1}
    # ALLOW_STS_NS must be open, otherwise the pod is filtered out earlier
    B.CFG["allow_sts_ns"] = "^(app|batch)\\d+$"
    state = {"cooldowns": {}, "moves": []}
    assert B.choose_move(src, "pod", [tgt], rs, {"small": src, "large": tgt},
                         state, _quota(sts=0, single=5), set(), {})[0] is None
    assert B.choose_move(src, "pod", [tgt], rs, {"small": src, "large": tgt},
                         state, _quota(sts=1, single=5), set(), {})[0] is not None


def test_a_cooled_down_workload_is_skipped():
    src, _, tgt, rs, world = _world(40, 183)
    from balancer import workload_key
    key = workload_key(src.pods[-1])
    state = {"cooldowns": {key: B.now_ts() + 3600}, "moves": []}
    c, _ = B.choose_move(src, "pod", [tgt], rs, world, state, _quota(), set(), {})
    assert c is None


def test_already_tried_pods_are_not_retried():
    src, pod, tgt, rs, world = _world(40, 183)
    c, _ = B.choose_move(src, "pod", [tgt], rs, world, {"cooldowns": {}, "moves": []},
                         _quota(), {pod["metadata"]["uid"]}, {})
    assert c is None


def _big_world(src_pods=188, target_pods=150):
    """Two equal-shape nodes: one eviction is worth 0.47 percentage points."""
    src = fill(make_node(name="big-src", cpu=16, mem_gb=64, pods=211), src_pods - 1)
    pod = _candidate()
    src.add(pod)
    src.finalize()
    tgt = fill(make_node(name="big-tgt", cpu=16, mem_gb=64, pods=211), target_pods)
    rs = {pod["metadata"]["ownerReferences"][0]["uid"]: 1}
    return src, pod, tgt, rs, {"big-src": src, "big-tgt": tgt}


def test_slot_dimension_takes_no_benefit_floor():
    """Regression: a percentage-point floor is unreachable on large machines.

    One eviction on a 211-slot node relieves 0.47 points, so a 0.5 floor (or any value
    above it) used to reject every candidate and leave the whole cluster frozen.
    """
    src, pod, tgt, rs, world = _big_world()
    B.CFG["relief_cores"] = B.CFG["relief_gi"] = 2.0   # any floor value: slots ignore it
    c, t = B.choose_move(src, "pod", [tgt], rs, world, {"cooldowns": {}, "moves": []},
                         _quota(), set(), {})
    B.CFG["relief_cores"] = B.CFG["relief_gi"] = 0.5
    assert c is not None and c["pod"]["metadata"]["uid"] == pod["metadata"]["uid"]
    assert t.name == "big-tgt"


def test_cpu_dimension_still_honours_the_minimum_benefit_floor():
    """Only slot dimensions skip the floor; a tiny CPU relief is still rejected."""
    src = fill(make_node(name="big-src", cpu=16, mem_gb=64, pods=211, actual_cpu_pct=90), 50)
    pod = _candidate()                               # 0.01 core on 16 cores = 0.06 points
    src.add(pod)
    src.finalize()
    tgt = fill(make_node(name="big-tgt", cpu=16, mem_gb=64, pods=211, actual_cpu_pct=20), 50)
    rs = {pod["metadata"]["ownerReferences"][0]["uid"]: 1}
    B.CFG["relief_cores"] = 0.5

    c, _ = B.choose_move(src, "act_cpu", [tgt], rs, {"big-src": src, "big-tgt": tgt},
                         {"cooldowns": {}, "moves": []}, _quota(), set(), {})
    assert c is None


def test_memory_dimension_uses_absolute_gib_not_percentage_points():
    """RELIEF_GI is a GiB amount, so the same pod is judged the same on any machine size."""
    src = fill(make_node(name="big-src", cpu=16, mem_gb=64, pods=211, actual_mem_pct=92), 60)
    pod = _candidate()
    pod["_act"] = (0.01, 200 * 1024 ** 2)            # 0.2 GiB
    src.add(pod)
    src.finalize()
    tgt = fill(make_node(name="big-tgt", cpu=16, mem_gb=64, pods=211, actual_mem_pct=20), 60)
    rs = {pod["metadata"]["ownerReferences"][0]["uid"]: 1}
    world = {"big-src": src, "big-tgt": tgt}
    B.CFG["relief_gi"] = 0.5

    c, _ = B.choose_move(src, "act_mem", [tgt], rs, world,
                         {"cooldowns": {}, "moves": []}, _quota(), set(), {})
    assert c is None                                 # 0.2 GiB < 0.5 GiB, however small the node
