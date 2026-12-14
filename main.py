"""Exercise the broker: ordering, consumer groups, rebalance, replication,
idempotence, retention, corruption detection and throughput."""
from __future__ import annotations

import shutil
import time
from pathlib import Path

from broker import Broker, CorruptRecord, Producer

ROOT = Path("data")


def banner(t):
    print(f"\n{'='*74}\n{t}\n{'='*74}")


def main() -> None:
    if ROOT.exists():
        shutil.rmtree(ROOT)
    b = Broker(ROOT)
    topic = b.create_topic("orders", partitions=4, segment_bytes=3000,
                           replication_factor=3)
    prod = Producer(b, "producer-1")

    banner("1. PRODUCE - key-based partitioning guarantees per-key ordering")
    for i in range(40):
        key = f"customer-{i % 6}"
        prod.send("orders", f'{{"order":{i},"amt":{i*37}}}'.encode(), key=key)
    topic.replicate()
    for p in topic.parts:
        print(f"  partition {p.pid}: {p.log_end_offset:3d} records, "
              f"{len(p.segments)} segment(s), HWM={p.high_water_mark}")
    # verify every record for one key landed on one partition, in order
    pid = topic.partition_for("customer-3", 0)
    recs = topic.parts[pid].read(0, 100)
    k3 = [r for r in recs if r.key == "customer-3"]
    print(f"  all 'customer-3' records on partition {pid}: "
          f"{len(k3)} records, offsets ascending="
          f"{all(a.offset < c.offset for a, c in zip(k3, k3[1:]))}")

    banner("2. CONSUMER GROUP - assignment and at-least-once delivery")
    g = b.group("fulfilment", "orders")
    print(f"  consumer-a joins : {g.join('consumer-a')}")
    print(f"  consumer-b joins : {g.join('consumer-b')}")
    batch = g.poll("consumer-a", max_records=6)
    print(f"  consumer-a polled {len(batch)} records "
          f"(partitions {sorted({r.headers['_partition'] for r in batch})})")
    print("  crash BEFORE commit -> the same batch must be redelivered")
    redelivered = g.poll("consumer-a", max_records=6)
    print(f"  redelivered offsets identical: "
          f"{[r.offset for r in batch] == [r.offset for r in redelivered]}")
    g.commit("consumer-a")
    after = g.poll("consumer-a", max_records=6)
    print(f"  after commit, next poll starts at new offsets: "
          f"{[r.offset for r in after][:4]}")

    banner("3. REBALANCE - a consumer leaves")
    print(f"  before : {g.assignment}")
    print(f"  after c joins: {g.join('consumer-c')}")
    print(f"  after b leaves: {g.leave('consumer-b')}")
    owned = sorted(p for parts in g.assignment.values() for p in parts)
    print(f"  every partition owned exactly once: "
          f"{owned == sorted(p.pid for p in topic.parts)}")

    banner("4. REPLICATION - high-water mark blocks unacknowledged reads")
    for i in range(12):
        prod.send("orders", f'{{"late":{i}}}'.encode(), key="customer-9")
    p0 = topic.parts[topic.partition_for("customer-9", 0)]
    print(f"  before replication: LEO={p0.log_end_offset} HWM={p0.high_water_mark}")
    print(f"  records visible to consumers: {len(p0.read(0, 500))}")
    topic.replicate(lag={"replica-1": 5})      # one follower is behind
    print(f"  with replica-1 lagging 5: HWM={p0.high_water_mark} "
          f"-> visible {len(p0.read(0, 500))}")
    topic.replicate()
    print(f"  once the ISR catches up: HWM={p0.high_water_mark} "
          f"-> visible {len(p0.read(0, 500))}")

    banner("5. IDEMPOTENT PRODUCE - a retried request must not duplicate")
    pid1, off1, dup1 = prod.send("orders", b'{"payment":"TXN-9001"}',
                                 key="customer-1")
    pid2, off2, dup2 = prod.send("orders", b'{"payment":"TXN-9001"}',
                                 key="customer-1", retry_duplicate=True)
    print(f"  first send : partition={pid1} offset={off1} duplicate={dup1}")
    print(f"  retry      : partition={pid2} offset={off2} duplicate={dup2}")
    print(f"  same offset returned, nothing appended: {off1 == off2}")
    print(f"  duplicates rejected by the broker: {b.duplicates_rejected}")

    banner("6. SEGMENTS, SPARSE INDEX AND RETENTION")
    big = b.create_topic("logs", partitions=1, segment_bytes=9000)
    pb = Producer(b, "producer-2")
    for i in range(300):
        pb.send("logs", (f'{{"event":{i},"payload":"' + "x" * 40 + '"}}').encode())
    lp = big.parts[0]
    big.replicate()
    print(f"  {lp.log_end_offset} records -> {len(lp.segments)} segments")
    print(f"  sparse index on the active segment: "
          f"{len(lp.active.index)} entries for {lp.active.next_offset-lp.active.base} "
          f"records (every 8th)")
    t0 = time.perf_counter()
    mid = lp.read(250, 5)
    dt = (time.perf_counter() - t0) * 1000
    print(f"  seek-read at offset 250 returned offsets "
          f"{[r.offset for r in mid]} in {dt:.2f} ms")
    removed = lp.enforce_retention()
    print(f"  retention enforced: {removed} segment(s) deleted, "
          f"{len(lp.segments)} remain, earliest offset now "
          f"{lp.segments[0].base}")

    banner("7. CORRUPTION DETECTION (CRC32 per record)")
    seg = lp.active
    seg._fh.close()
    raw = seg.path.read_bytes()
    for label, pos in (("record body", len(raw) // 2),
                       ("length field in the header", 5)):
        seg.path.write_bytes(raw[:pos] + bytes([raw[pos] ^ 0xFF]) + raw[pos + 1:])
        try:
            lp.read(seg.base, 1000)
            print(f"  bit flip in the {label:28s} NOT DETECTED")
        except CorruptRecord as exc:
            print(f"  bit flip in the {label:28s} detected: {exc}")
    seg.path.write_bytes(raw)
    seg._fh = seg.path.open("ab")
    print(f"  restored; read works again: "
          f"{len(lp.read(seg.base, 5))} records")

    banner("8. THROUGHPUT")
    t = b.create_topic("bench", partitions=4, segment_bytes=1 << 20)
    pc = Producer(b, "producer-3")
    n = 4000
    t0 = time.perf_counter()
    for i in range(n):
        pc.send("bench", b'{"i":%d,"payload":"abcdefghijklmnop"}' % i,
                key=f"k{i%64}")
    dt = time.perf_counter() - t0
    t.replicate()
    print(f"  produced {n:,} records in {dt:.2f}s = {n/dt:,.0f} records/sec")
    gb = b.group("bench-group", "bench")
    gb.join("c1")
    t0 = time.perf_counter()
    total = 0
    while True:
        batch = gb.poll("c1", max_records=500)
        if not batch:
            break
        gb.commit("c1")
        total += len(batch)
    dt = time.perf_counter() - t0
    print(f"  consumed {total:,} records in {dt:.2f}s = {total/dt:,.0f} records/sec")
    print(f"  consumer lag at end: {gb.lag()}")
    shutil.rmtree(ROOT, ignore_errors=True)


if __name__ == "__main__":
    main()
