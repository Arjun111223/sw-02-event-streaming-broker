# Event Streaming Broker — Kafka-Style Commit Log

A log-structured message broker built on the filesystem, implementing the
storage and delivery semantics that make Kafka work.

## Implemented
- **Append-only commit log** split into segments, each with a **sparse offset index** (`offset → byte position`) and binary search, so a read seeks instead of scanning
- **Partitions** with key-hash partitioning — guarantees per-key ordering
- **Consumer groups**: range assignment, offset commits, **rebalance** on join/leave with the invariant that every partition is owned exactly once
- **At-least-once delivery**: a crash before commit redelivers the identical batch
- **Idempotent produce**: `(producer_id, sequence)` dedupe window → effectively-once
- **Replication** to follower replicas with a **high-water mark** — consumers can never read past what the in-sync replica set has acknowledged
- **Retention** by size and age, enforced at segment granularity
- **CRC32 per record** covering the header *and* body

## Verified behaviour
| Test | Result |
|---|---|
| Per-key ordering | all `customer-3` records on one partition, offsets strictly ascending |
| Crash before commit | identical batch redelivered |
| Rebalance (3 joins, 1 leave) | every partition owned exactly once |
| Replica lagging by 5 | HWM 21 — the 5 unacknowledged records are invisible to consumers |
| Retried produce | same offset returned, nothing appended, broker counts the duplicate |
| Retention | 2 segments reclaimed, earliest offset advances to 114 |

### Corruption detection
Checksumming only the body is not enough — a bit flip in the **length field**
truncates the read silently. The CRC covers the metadata header as well:

```
bit flip in the record body                detected: CRC mismatch at offset 291
bit flip in the length field in the header detected: CRC mismatch
```

## Throughput (single-threaded, CPU, with fsync-flush per record)
```
produce   5,570 records/sec
consume  20,557 records/sec
consumer lag at end: {0: 0, 1: 0, 2: 0, 3: 0}
```
Keeping the active segment's file handle open instead of reopening per append
improved write throughput **4.3×**.

## Run
```
python main.py
```
