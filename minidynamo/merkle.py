from __future__ import annotations

import hashlib
from typing import Dict, Iterable, Tuple, List


def _h(data: bytes) -> str:
    return hashlib.sha1(data).hexdigest()


def hash_kv(key: str, value_hash: str) -> str:
    return _h(f"{key}:{value_hash}".encode())


def simple_bucket_hashes(items: Iterable[Tuple[str, str]], buckets: int = 16) -> Dict[int, str]:
    """Return bucket -> hash over (key, value_hash) items.

    Buckets are by SHA-1(key) modulo buckets. Values are combined by pairwise hashing
    into a simple Merkle-like digest per bucket. Good enough for small simulations.
    """
    bucket_vals: Dict[int, List[str]] = {i: [] for i in range(buckets)}
    for k, vhash in items:
        b = int(hashlib.sha1(k.encode()).hexdigest(), 16) % buckets
        bucket_vals[b].append(hash_kv(k, vhash))
    out: Dict[int, str] = {}
    for b, vals in bucket_vals.items():
        if not vals:
            out[b] = _h(b"empty")
            continue
        # Deterministic order
        vals.sort()
        acc = vals[0].encode()
        for v in vals[1:]:
            acc = _h(acc + v.encode()).encode()
        out[b] = acc.decode()
    return out
