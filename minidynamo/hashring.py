from __future__ import annotations

import hashlib
import bisect
from dataclasses import dataclass
from typing import Dict, List, Iterable, Tuple


def _hash(value: str) -> int:
    return int(hashlib.sha1(value.encode("utf-8")).hexdigest(), 16)


@dataclass(frozen=True)
class RingNode:
    node_id: str
    vnode: int
    position: int


class ConsistentHashRing:
    """Consistent hash ring with virtual nodes.

    - Keys and nodes are placed on a ring using SHA-1.
    - Each physical node is represented by `vnodes` positions.
    - `successors` returns the replica list for a given key.
    """

    def __init__(self, vnodes: int = 64):
        self.vnodes = vnodes
        self._positions: List[int] = []
        self._ring: Dict[int, RingNode] = {}
        self._nodes: Dict[str, List[int]] = {}

    def add_node(self, node_id: str) -> None:
        if node_id in self._nodes:
            return
        positions: List[int] = []
        for i in range(self.vnodes):
            token = f"{node_id}#{i}"
            pos = _hash(token)
            # Handle extremely rare collisions by shifting
            while pos in self._ring:
                token += "*"
                pos = _hash(token)
            rn = RingNode(node_id=node_id, vnode=i, position=pos)
            bisect.insort(self._positions, pos)
            self._ring[pos] = rn
            positions.append(pos)
        self._nodes[node_id] = positions

    def remove_node(self, node_id: str) -> None:
        positions = self._nodes.pop(node_id, [])
        for pos in positions:
            self._ring.pop(pos, None)
            idx = bisect.bisect_left(self._positions, pos)
            if idx < len(self._positions) and self._positions[idx] == pos:
                self._positions.pop(idx)

    def nodes(self) -> List[str]:
        return list(self._nodes.keys())

    def _first_position_at_or_after(self, key_hash: int) -> int:
        if not self._positions:
            raise ValueError("ring is empty")
        idx = bisect.bisect_left(self._positions, key_hash)
        if idx == len(self._positions):
            idx = 0
        return self._positions[idx]

    def successors(self, key: str, n: int) -> List[str]:
        """Return up to n distinct physical node_ids that own replicas for key."""
        if not self._positions:
            raise ValueError("ring is empty")
        h = _hash(key)
        start = self._first_position_at_or_after(h)
        result: List[str] = []
        seen: set[str] = set()
        # Walk clockwise around the ring collecting distinct physical nodes
        if not self._positions:
            return result
        idx = bisect.bisect_left(self._positions, start)
        while len(result) < n:
            pos = self._positions[idx % len(self._positions)]
            node_id = self._ring[pos].node_id
            if node_id not in seen:
                seen.add(node_id)
                result.append(node_id)
            idx += 1
            if idx - bisect.bisect_left(self._positions, start) > len(self._positions) * 2:
                # Safety break in case of unforeseen logic error
                break
        return result

    def iter_ring(self) -> Iterable[Tuple[int, str]]:
        for pos in self._positions:
            yield pos, self._ring[pos].node_id
