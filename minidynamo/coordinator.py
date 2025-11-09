from __future__ import annotations

import time
from typing import Dict, List, Tuple, Optional

from .hashring import ConsistentHashRing
from .node import Node, Version
from .vectorclock import VectorClock


class Coordinator:
    def __init__(
        self,
        replication_factor: int = 3,
        read_quorum: int = 2,
        write_quorum: int = 2,
        vnodes: int = 64,
        conflict_resolution: str = "multi",  # or "lww"
    ):
        self.N = replication_factor
        self.R = read_quorum
        self.W = write_quorum
        self.conflict_resolution = conflict_resolution
        self.ring = ConsistentHashRing(vnodes=vnodes)
        self.nodes: Dict[str, Node] = {}

    # Cluster management
    def add_node(self, node_id: str) -> None:
        if node_id in self.nodes:
            return
        self.nodes[node_id] = Node(node_id)
        self.ring.add_node(node_id)

    def remove_node(self, node_id: str) -> None:
        self.nodes.pop(node_id, None)
        self.ring.remove_node(node_id)

    def set_node_up(self, node_id: str, up: bool) -> None:
        if node_id in self.nodes:
            self.nodes[node_id].set_up(up)

    def alive(self, node_id: str) -> bool:
        n = self.nodes[node_id]
        return n.up

    # Replica selection with sloppy quorum fallback
    def _preference_list(self, key: str) -> List[str]:
        # Walk ring successors beyond N to allow sloppy fallback
        # Use 3N nodes as a cap to search
        pref = self.ring.successors(key, max(self.N * 3, self.N))
        return pref

    # Client API
    def put(self, key: str, value: str, context: Optional[VectorClock] = None, origin: str = "client") -> Dict:
        ts = time.time()
        clock = VectorClock(context.to_dict() if isinstance(context, VectorClock) else None)
        clock.increment(origin)

        pref = self._preference_list(key)
        acks = 0
        written_to: List[str] = []
        # Determine primary targets explicitly (first N distinct nodes)
        targets: List[str] = []
        for nid in pref:
            if nid not in targets:
                targets.append(nid)
            if len(targets) >= self.N:
                break

        used: set[str] = set()
        # First, attempt writes to each primary (process all primaries to create hints even if quorum already met)
        for nid in targets:
            intended = nid
            if self.alive(nid):
                target_nid = nid
            else:
                # Find a surrogate among preference list not yet used and alive
                target_nid = None
                for sid in pref:
                    if sid in used:
                        continue
                    if not self.alive(sid):
                        continue
                    target_nid = sid
                    break
            if target_nid is None:
                continue  # could not satisfy this primary right now
            node = self.nodes[target_nid]
            version = Version(value=value, clock=clock, timestamp=ts)
            node.put_version(key, version)
            if target_nid != intended:
                node.add_hint(intended, key, version)
            if target_nid not in used:
                # Count ack only first time we use this physical node
                used.add(target_nid)
                written_to.append(target_nid)
                if acks < self.W:
                    acks += 1

        # If we still haven't met W, fall back to additional alive nodes (extended preference list) without creating hints
        if acks < self.W:
            for sid in pref:
                if acks >= self.W:
                    break
                if sid in used:
                    continue
                if not self.alive(sid):
                    continue
                node = self.nodes[sid]
                version = Version(value=value, clock=clock, timestamp=ts)
                node.put_version(key, version)
                used.add(sid)
                written_to.append(sid)
                acks += 1

        success = acks >= self.W
        return {
            "ok": success,
            "acks": acks,
            "written_to": written_to,
            "clock": clock.to_dict(),
            "timestamp": ts,
        }

    def get(self, key: str, origin: str = "client") -> Dict:
        pref = self._preference_list(key)
        responses: List[Tuple[str, List[Version]]] = []
        for nid in pref:
            if len(responses) >= self.R:
                break
            if not self.alive(nid):
                # Try sloppy read from available next
                fallback = None
                for sid in pref:
                    if sid == nid:
                        continue
                    if self.alive(sid) and (sid, None) not in responses:
                        fallback = sid
                        break
                if fallback is None:
                    continue
                versions = self.nodes[fallback].get_versions(key)
                responses.append((fallback, versions))
            else:
                versions = self.nodes[nid].get_versions(key)
                responses.append((nid, versions))

        # Merge siblings via vector clocks; if multiple concurrent, return them all or LWW
        all_versions: List[Version] = []
        for _, vs in responses:
            all_versions.extend(vs)

        # Remove dominated versions
        minimal: List[Version] = []
        for v in all_versions:
            keep = True
            for u in all_versions:
                if u is v:
                    continue
                if u.clock.dominates(v.clock):
                    keep = False
                    break
            if keep and not any(v.clock.compare(m.clock) == "equal" for m in minimal):
                minimal.append(v)

        if self.conflict_resolution == "lww" and minimal:
            winner = max(minimal, key=lambda v: v.timestamp)
            minimal = [winner]

        return {
            "ok": len(responses) >= self.R,
            "nodes": [nid for nid, _ in responses],
            "values": [v.value for v in minimal],
            "clocks": [v.clock.to_dict() for v in minimal],
        }

    # Maintenance
    def hinted_handoff_tick(self) -> None:
        # For each node_with_hints, if target available, forward
        for sid, s in self.nodes.items():
            if not s.has_hints():
                continue
            # Copy keys to avoid modification during iteration
            for target in list(s._hints.keys()):
                if target in self.nodes and self.alive(target):
                    hints = s.drain_hints_for(target)
                    tnode = self.nodes[target]
                    for key, version in hints:
                        tnode.put_version(key, version)

    def anti_entropy_sync_keyspace(self, keyspace: List[str]) -> None:
        """Very simple anti-entropy: for each key, ensure replicas converge by timestamp.

        This is not a full Merkle walk; for the small dataset typical here it is acceptable.
        """
        for key in keyspace:
            pref = self.ring.successors(key, self.N)
            # Gather all versions from all replicas (even if down, skip)
            all_versions: List[Version] = []
            live_nodes: List[Node] = []
            for nid in pref:
                if self.alive(nid):
                    node = self.nodes[nid]
                    live_nodes.append(node)
                    all_versions.extend(node.get_versions(key))
            if not all_versions:
                continue
            # Keep minimal non-dominated
            minimal: List[Version] = []
            for v in all_versions:
                keep = True
                for u in all_versions:
                    if u is v:
                        continue
                    if u.clock.dominates(v.clock):
                        keep = False
                        break
                if keep and not any(v.clock.compare(m.clock) == "equal" for m in minimal):
                    minimal.append(v)
            # Write back to all live replicas
            for node in live_nodes:
                for v in minimal:
                    node.put_version(key, v)
