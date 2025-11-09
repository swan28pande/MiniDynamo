# MiniDynamo

A minimal, in-process simulation of Amazon Dynamo-style key-value store featuring:

- Consistent hashing partitioning
- Replication (N)
- Vector clocks
- Quorum-based reads/writes (R/W)
- Hinted handoff
- Sloppy quorum
- Conflict resolution (multi-version return or LWW)
- Simple failure detection
- Anti-entropy reconciliation (Merkle trees)

This project is designed for learning and experimentation. It keeps all nodes in a single process and simulates failures without networking.

## Quick start

- Python 3.10+

Install dev deps and run tests:

```
pip install -r requirements.txt
pytest -q
```

Run the demo:

```
python -m examples.run_demo
```

## Concepts

- Ring: Nodes arranged on a hash ring using SHA-1. Keys map to the first node clockwise; N replicas are the next N-1 nodes.
- Vector clocks: Track version causality for writes and resolve conflicts.
- Quorum: R read responses, W write acks required; sloppy quorum writes to available replicas when some are down.
- Hinted handoff: If a primary replica is down, write is stored with a hint on a surrogate node and forwarded later.
- Anti-entropy: Periodic or on-demand Merkle tree comparison to reconcile divergent replicas.

## Config

- Replication factor N (default 3)
- R and W quorums (defaults R=2, W=2 for N=3)
- Virtual nodes per physical node for better distribution (default 64)

## Limitations

- In-memory only, single process, no network IO
- Simplified failure detector (manual up/down state plus optional heartbeat timestamps)
- Simplified Merkle tree suitable for small datasets

## License

MIT