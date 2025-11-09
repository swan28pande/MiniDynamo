from __future__ import annotations

from typing import Dict, Iterable


class VectorClock:
    """Vector clock for causal version tracking.

    Internally stored as dict[node_id] = counter.
    """

    def __init__(self, clock: Dict[str, int] | None = None):
        self._clock: Dict[str, int] = dict(clock) if clock else {}

    def increment(self, node_id: str) -> None:
        self._clock[node_id] = self._clock.get(node_id, 0) + 1

    def merge(self, other: VectorClock) -> VectorClock:
        merged = {}
        for k in set(self._clock) | set(other._clock):
            merged[k] = max(self._clock.get(k, 0), other._clock.get(k, 0))
        return VectorClock(merged)

    def compare(self, other: VectorClock) -> str:
        """Compare causal relationship.

        Returns one of: 'equal', 'descendant', 'ancestor', 'concurrent'.
        """
        a = self._clock
        b = other._clock
        a_leq_b = all(a.get(k, 0) <= b.get(k, 0) for k in set(a) | set(b))
        b_leq_a = all(b.get(k, 0) <= a.get(k, 0) for k in set(a) | set(b))
        if a_leq_b and b_leq_a:
            return "equal"
        if a_leq_b and not b_leq_a:
            return "ancestor"
        if b_leq_a and not a_leq_b:
            return "descendant"
        return "concurrent"

    def dominates(self, other: VectorClock) -> bool:
        return self.compare(other) in {"descendant"}

    def to_dict(self) -> Dict[str, int]:
        return dict(self._clock)

    def __repr__(self) -> str:  # pragma: no cover - debug aid
        parts = ", ".join(f"{k}:{v}" for k, v in sorted(self._clock.items()))
        return f"<{parts}>"

    @staticmethod
    def reconcile(clocks: Iterable[VectorClock]) -> list[VectorClock]:
        """Return minimal set of concurrent clocks (remove dominated)."""
        clocks = list(clocks)
        survivors: list[VectorClock] = []
        for c in clocks:
            dominated = False
            for other in clocks:
                if other is c:
                    continue
                if other.dominates(c):
                    dominated = True
                    break
            if not dominated:
                # Ensure not already present (equal ones)
                if not any(c.compare(o) == "equal" for o in survivors):
                    survivors.append(c)
        return survivors
