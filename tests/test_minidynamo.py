import time
from minidynamo import Coordinator


def setup_cluster(n=3):
    c = Coordinator(replication_factor=n, read_quorum=2, write_quorum=2, vnodes=32)
    for i in range(n):
        c.add_node(f"node{i}")
    return c


def test_ring_successors():
    c = setup_cluster(4)
    owners = c.ring.successors("somekey", 3)
    assert len(owners) == 3
    assert len(set(owners)) == 3


def test_quorum_put_get():
    c = setup_cluster(3)
    r = c.put("a", "1")
    assert r["ok"] is True
    g = c.get("a")
    assert g["ok"] is True
    assert g["values"] == ["1"]


def test_sloppy_and_hinted_handoff():
    c = setup_cluster(3)
    # Find primary owners for k
    key = "x"
    primaries = c.ring.successors(key, 3)
    # Bring first primary down
    c.set_node_up(primaries[0], False)
    r = c.put(key, "v")
    assert r["ok"] is True
    # Bring node back and process hinted handoff
    c.set_node_up(primaries[0], True)
    c.hinted_handoff_tick()
    # Now primary should have the value
    versions = c.nodes[primaries[0]].get_versions(key)
    assert versions and versions[0].value == "v"


def test_hinted_handoff_with_spare_node():
    """Hinted handoff requires at least one spare physical node beyond replication factor."""
    # Coordinator with replication factor 3 but 4 physical nodes
    c = Coordinator(replication_factor=3, read_quorum=2, write_quorum=2, vnodes=32)
    for i in range(4):
        c.add_node(f"node{i}")
    key = "late-spare"
    primaries = c.ring.successors(key, 3)
    down_primary = primaries[-1]
    c.set_node_up(down_primary, False)
    r = c.put(key, "value")
    assert r["ok"] is True
    # Bring primary back and process hints
    c.set_node_up(down_primary, True)
    c.hinted_handoff_tick()
    versions = c.nodes[down_primary].get_versions(key)
    # With a spare node available, the hint should have landed and be handed off
    assert versions and any(v.value == "value" for v in versions)


def test_vector_clock_conflict_and_lww():
    c = setup_cluster(3)
    c.conflict_resolution = "multi"
    c.put("k", "v1", origin="A")
    c.put("k", "v2", origin="B")
    g = c.get("k")
    assert sorted(g["values"]) == ["v1", "v2"]
    # Switch to LWW
    c.conflict_resolution = "lww"
    g2 = c.get("k")
    assert len(g2["values"]) == 1
    assert g2["values"][0] in {"v1", "v2"}


def test_anti_entropy_converges():
    c = setup_cluster(3)
    # Create a write while one node is down so it misses data
    primaries = c.ring.successors("z", 3)
    c.set_node_up(primaries[1], False)
    c.put("z", "val")
    # Bring back node but don't run hinted handoff
    c.set_node_up(primaries[1], True)
    # That node may be missing the key, run anti-entropy to converge
    c.anti_entropy_sync_keyspace(["z"])
    vals = [v.value for v in c.nodes[primaries[1]].get_versions("z")]
    assert vals == ["val"]
