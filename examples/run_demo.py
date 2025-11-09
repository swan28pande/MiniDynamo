from minidynamo import Coordinator


def main():
    c = Coordinator(replication_factor=3, read_quorum=2, write_quorum=2, vnodes=64)
    for i in range(3):
        c.add_node(f"node{i}")

    print("Putting key=k1, value=hello")
    res = c.put("k1", "hello")
    print("PUT:", res)

    print("Reading k1")
    r = c.get("k1")
    print("GET:", r)

    # Simulate failure of one primary, sloppy quorum and hinted handoff
    print("\nSimulate node0 down and write k2=world (sloppy quorum)")
    c.set_node_up("node0", False)
    res2 = c.put("k2", "world")
    print("PUT (sloppy):", res2)
    print("Has hints anywhere:", [(nid, n.has_hints()) for nid, n in c.nodes.items()])

    print("Bring node0 back and process hinted handoff")
    c.set_node_up("node0", True)
    c.hinted_handoff_tick()
    print("Node0 versions for k2:", [v.value for v in c.nodes["node0"].get_versions("k2")])

    # Conflicting writes
    print("\nConflicting writes to k3")
    c.put("k3", "v1", origin="clientA")
    c.put("k3", "v2", origin="clientB")
    r2 = c.get("k3")
    print("GET k3 (multi):", r2)

    # Anti-entropy sync (no-op demo here, but callable)
    c.anti_entropy_sync_keyspace(["k1", "k2", "k3"])


if __name__ == "__main__":
    main()