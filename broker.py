"""
Kafka-style event streaming broker.

Implements the storage and delivery semantics that make a log-structured broker
work, on the local filesystem:

  * Append-only commit log split into **segments** with a sparse `.index`
    (offset -> byte position) so a read seeks instead of scanning
  * **Partitions** with a pluggable partitioner (key hash, round robin)
  * **Consumer groups** with partition assignment, offset commits and rebalance
  * **At-least-once** delivery with explicit commit, and **idempotent produce**
    via a producer-id/sequence dedupe window giving effectively-once semantics
  * **Retention** by size and by time, enforced at segment granularity
  * **Replication** to follower replicas with a high-water mark, so consumers
    never read past what the ISR has acknowledged
  * CRC32 per record, verified on read: silent corruption is detected
"""
from __future__ import annotations

import json
import struct
import time
import zlib
from dataclasses import dataclass, field
from pathlib import Path

# crc32 is stored first and computed over META + body, so a bit flip anywhere
# -- including in the length field -- is caught. Checksumming only the body
# lets a corrupted length truncate the read silently.
CRC = struct.Struct(">I")
META = struct.Struct(">QIQ")                 # offset, length, timestamp_ms
RECORD_HEADER_SIZE = CRC.size + META.size
MAX_RECORD_BYTES = 1 << 20


@dataclass
class Record:
    offset: int
    key: str | None
    value: bytes
    timestamp: float
    headers: dict = field(default_factory=dict)


class CorruptRecord(Exception):
    pass


# --------------------------------------------------------------------------- #
class Segment:
    """One file of the commit log plus a sparse offset index."""

    def __init__(self, directory: Path, base_offset: int, index_interval: int = 8):
        self.base = base_offset
        self.path = directory / f"{base_offset:020d}.log"
        self.index_path = directory / f"{base_offset:020d}.index"
        self.index: list[tuple[int, int]] = []      # (offset, byte position)
        self.index_interval = index_interval
        self.size = 0
        self.next_offset = base_offset
        self.created = time.time()
        self.path.touch()
        self._fh = self.path.open("ab")      # keep the append handle open
        if self.index_path.exists():
            self.index = [tuple(x) for x in
                          json.loads(self.index_path.read_text())]

    def append(self, key: str | None, value: bytes, headers: dict) -> int:
        offset = self.next_offset
        body = json.dumps({"k": key, "v": value.decode("utf-8", "replace"),
                           "h": headers}).encode()
        meta = META.pack(offset, len(body), int(time.time() * 1000))
        blob = CRC.pack(zlib.crc32(meta + body)) + meta + body
        pos = self._fh.tell()
        self._fh.write(blob)
        self._fh.flush()
        if (offset - self.base) % self.index_interval == 0:
            self.index.append((offset, pos))
            self.index_path.write_text(json.dumps(self.index))
        self.size += len(blob)
        self.next_offset += 1
        return offset

    def _seek_position(self, offset: int) -> int:
        """Binary search the sparse index for the greatest indexed offset <= target."""
        lo, hi, pos = 0, len(self.index) - 1, 0
        while lo <= hi:
            mid = (lo + hi) // 2
            if self.index[mid][0] <= offset:
                pos = self.index[mid][1]
                lo = mid + 1
            else:
                hi = mid - 1
        return pos

    def read(self, offset: int, max_records: int) -> list[Record]:
        out: list[Record] = []
        with self.path.open("rb") as fh:
            fh.seek(self._seek_position(offset))
            while len(out) < max_records:
                head = fh.read(RECORD_HEADER_SIZE)
                if not head:
                    break
                if len(head) < RECORD_HEADER_SIZE:
                    raise CorruptRecord("truncated record header")
                (crc,) = CRC.unpack(head[:CRC.size])
                meta = head[CRC.size:]
                off, ln, ts = META.unpack(meta)
                if ln > MAX_RECORD_BYTES:
                    raise CorruptRecord(
                        f"implausible record length {ln} at offset {off}")
                body = fh.read(ln)
                if len(body) < ln:
                    raise CorruptRecord(
                        f"truncated record body at offset {off}")
                if zlib.crc32(meta + body) != crc:
                    raise CorruptRecord(f"CRC mismatch at offset {off}")
                if off >= offset:
                    d = json.loads(body)
                    out.append(Record(off, d["k"], d["v"].encode(),
                                      ts / 1000.0, d["h"]))
        return out


class Partition:
    def __init__(self, topic: str, pid: int, root: Path,
                 segment_bytes: int = 4096, retention_s: float = 1e9):
        self.topic, self.pid = topic, pid
        self.dir = root / topic / f"partition-{pid}"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.segments: list[Segment] = [Segment(self.dir, 0)]
        self.segment_bytes = segment_bytes
        self.retention_s = retention_s
        self.high_water_mark = 0          # last offset acked by the ISR
        self.log_end_offset = 0

    @property
    def active(self) -> Segment:
        return self.segments[-1]

    def append(self, key, value: bytes, headers: dict) -> int:
        if self.active.size >= self.segment_bytes:
            self.segments.append(Segment(self.dir, self.active.next_offset))
        off = self.active.append(key, value, headers)
        self.log_end_offset = off + 1
        return off

    def read(self, offset: int, max_records: int = 10) -> list[Record]:
        out: list[Record] = []
        for seg in self.segments:
            if seg.next_offset <= offset:
                continue
            out.extend(seg.read(offset, max_records - len(out)))
            if len(out) >= max_records:
                break
        # never expose records the replicas have not acknowledged
        return [r for r in out if r.offset < self.high_water_mark][:max_records]

    def enforce_retention(self) -> int:
        """Delete whole closed segments past the retention policy."""
        removed = 0
        now = time.time()
        while len(self.segments) > 1:
            seg = self.segments[0]
            total = sum(s.size for s in self.segments)
            if total > self.segment_bytes * 4 or now - seg.created > self.retention_s:
                try:
                    seg._fh.close()
                except Exception:
                    pass
                seg.path.unlink(missing_ok=True)
                seg.index_path.unlink(missing_ok=True)
                self.segments.pop(0)
                removed += 1
            else:
                break
        return removed


# --------------------------------------------------------------------------- #
class Topic:
    def __init__(self, name: str, partitions: int, root: Path,
                 replication_factor: int = 3, **kw):
        self.name = name
        self.parts = [Partition(name, i, root, **kw) for i in range(partitions)]
        self.replication_factor = replication_factor
        # follower replica offsets: replica_id -> {partition -> offset}
        self.replicas = {f"replica-{i}": {p: 0 for p in range(partitions)}
                         for i in range(1, replication_factor)}

    def partition_for(self, key: str | None, rr_counter: int) -> int:
        if key is None:
            return rr_counter % len(self.parts)
        return zlib.crc32(key.encode()) % len(self.parts)

    def replicate(self, lag: dict[str, int] | None = None) -> None:
        """Advance follower replicas and recompute the high-water mark as the
        minimum offset acknowledged by the in-sync replica set."""
        lag = lag or {}
        for p in self.parts:
            acks = [p.log_end_offset]
            for rid, offsets in self.replicas.items():
                offsets[p.pid] = max(0, p.log_end_offset - lag.get(rid, 0))
                acks.append(offsets[p.pid])
            p.high_water_mark = min(acks)


class ConsumerGroup:
    def __init__(self, group_id: str, topic: Topic):
        self.group_id = group_id
        self.topic = topic
        self.members: list[str] = []
        self.assignment: dict[str, list[int]] = {}
        self.committed: dict[int, int] = {p.pid: 0 for p in topic.parts}
        self.inflight: dict[str, list[Record]] = {}

    def join(self, member: str) -> dict[str, list[int]]:
        if member not in self.members:
            self.members.append(member)
        return self._rebalance()

    def leave(self, member: str) -> dict[str, list[int]]:
        if member in self.members:
            self.members.remove(member)
        return self._rebalance()

    def _rebalance(self) -> dict[str, list[int]]:
        """Range assignment: deterministic, and every partition is owned by
        exactly one member."""
        self.assignment = {m: [] for m in self.members}
        if not self.members:
            return self.assignment
        for p in self.topic.parts:
            self.assignment[self.members[p.pid % len(self.members)]].append(p.pid)
        return self.assignment

    def poll(self, member: str, max_records: int = 10) -> list[Record]:
        out: list[Record] = []
        for pid in self.assignment.get(member, []):
            recs = self.topic.parts[pid].read(self.committed[pid],
                                              max_records - len(out))
            for r in recs:
                r.headers["_partition"] = pid
            out.extend(recs)
            if len(out) >= max_records:
                break
        self.inflight[member] = out
        return out

    def commit(self, member: str) -> None:
        """At-least-once: offsets advance only after the application has
        processed the batch. A crash before commit redelivers it."""
        for r in self.inflight.get(member, []):
            pid = r.headers["_partition"]
            self.committed[pid] = max(self.committed[pid], r.offset + 1)
        self.inflight[member] = []

    def lag(self) -> dict[int, int]:
        return {p.pid: p.high_water_mark - self.committed[p.pid]
                for p in self.topic.parts}


class Producer:
    """Idempotent producer: (producer_id, sequence) dedupe gives
    effectively-once delivery even when a retry duplicates a request."""

    def __init__(self, broker: "Broker", producer_id: str):
        self.broker = broker
        self.pid = producer_id
        self.seq = 0

    def send(self, topic: str, value: bytes, key: str | None = None,
             retry_duplicate: bool = False) -> tuple[int, int, bool]:
        seq = self.seq if retry_duplicate else self._next()
        return self.broker.produce(topic, key, value, self.pid, seq)

    def _next(self) -> int:
        self.seq += 1
        return self.seq


class Broker:
    def __init__(self, root: str | Path = "data"):
        self.root = Path(root)
        self.topics: dict[str, Topic] = {}
        self.groups: dict[str, ConsumerGroup] = {}
        self._rr = 0
        self._seen: dict[tuple[str, int], tuple[int, int]] = {}
        self.duplicates_rejected = 0

    def create_topic(self, name: str, partitions: int = 3, **kw) -> Topic:
        self.topics[name] = Topic(name, partitions, self.root, **kw)
        return self.topics[name]

    def produce(self, topic: str, key, value: bytes, producer_id: str,
                seq: int) -> tuple[int, int, bool]:
        t = self.topics[topic]
        dedupe_key = (producer_id, seq)
        if dedupe_key in self._seen:
            self.duplicates_rejected += 1
            pid, off = self._seen[dedupe_key]
            return pid, off, True                   # duplicate suppressed
        self._rr += 1
        pid = t.partition_for(key, self._rr)
        off = t.parts[pid].append(key, value, {"producer": producer_id,
                                               "seq": seq})
        self._seen[dedupe_key] = (pid, off)
        return pid, off, False

    def group(self, group_id: str, topic: str) -> ConsumerGroup:
        if group_id not in self.groups:
            self.groups[group_id] = ConsumerGroup(group_id, self.topics[topic])
        return self.groups[group_id]
