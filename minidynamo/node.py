from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from .vectorclock import VectorClock
from .merkle import simple_bucket_hashes


@dataclass
class Version:
    value: str
    clock: VectorClock
    timestamp: float


class Node:
    """A single in-process storage node.

    Stores versions per key (siblings). Maintains hinted handoff queue per target node.
    """

    def __init__(self, node_id: str):
        self.node_id = node_id
        self._store: Dict[str, List[Version]] = {}
        self._hints: Dict[str, List[Tuple[str, Version]]] = {}
        self.up: bool = True
        self.last_heartbeat: float = time.time()

    def set_up(self, up: bool) -> None:
        self.up = up
        self.last_heartbeat = time.time()

    # Storage operations
    def get_versions(self, key: str) -> List[Version]:
        return list(self._store.get(key, []))

    def put_version(self, key: str, version: Version) -> None:
        siblings = self._store.get(key, [])
        # Remove dominated versions by vector clocks
        new_siblings: List[Version] = []
        dominated = []
        for v in siblings:
            rel = version.clock.compare(v.clock)
            if rel == "descendant":
                # new version dominates old one -> drop old
                continue
            elif rel == "ancestor":
                # old dominates new -> keep old
                dominated.append("new")
                new_siblings.append(v)
            elif rel == "equal":
                # keep the one with latest timestamp
                if v.timestamp >= version.timestamp:
                    new_siblings.append(v)
                else:
                    # replace
                    pass
            else:  # concurrent
                new_siblings.append(v)
        if "new" not in dominated:
            new_siblings.append(version)
        # de-duplicate equals
        uniq: List[Version] = []
        for v in new_siblings:
            if not any(v.clock.compare(u.clock) == "equal" and v.value == u.value for u in uniq):
                uniq.append(v)
        self._store[key] = uniq

    # Hinted handoff
    def add_hint(self, target_node_id: str, key: str, version: Version) -> None:
        self._hints.setdefault(target_node_id, []).append((key, version))

    def drain_hints_for(self, target_node_id: str) -> List[Tuple[str, Version]]:
        return self._hints.pop(target_node_id, [])

    def has_hints(self) -> bool:
        return any(self._hints.values())

    # Merkle summary
    def merkle_buckets(self) -> Dict[int, str]:
        items = []
        for k, versions in self._store.items():
            # Combine current siblings' clocks and values into a hash per key
            # For simplicity, use latest timestamp version when multiple concurrent versions exist
            latest = max(versions, key=lambda v: v.timestamp, default=None)
            if latest is None:
                continue
            value_hash = str(hash((latest.value, tuple(sorted(latest.clock.to_dict().items())))))
            items.append((k, value_hash))
        return simple_bucket_hashes(items)
