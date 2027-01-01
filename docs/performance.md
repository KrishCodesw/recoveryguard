# Performance and scale benchmark contract

**Scope:** Observer collection and SQLite persistence benchmark harness, workload profiles, published limits, and what remains unmeasured.  
**Status:** Synthetic benchmark harness and unit tests exist. A real Kafka/Lab workload benchmark has **not** been run for this change. Do not use synthetic results as production capacity or throughput claims.

## 1. Benchmark harness

`com.recoveryguard.observer.ObserverBenchmarkMain` is a repeatable in-process harness that drives the real `KafkaMetadataSnapshotCollector` and `SQLiteEvidenceStore` against a deterministic synthetic `AdminApi` fixture (`SyntheticAdmin`).

It measures:

- per-poll collection duration in milliseconds (nearest-rank p50, p95, p99);
- Admin API method calls per poll;
- serialized snapshot payload bytes;
- heap used after each poll;
- SQLite database plus `-wal`/`-shm` growth per observation;
- optional concurrent investigations against one SQLite database, reporting successes, failures, and duration percentiles;
- process CPU time and host/JVM metadata (OS, architecture, CPUs, Java version, max heap);
- raw per-repetition JSON under `raw/` and aggregate `summary.json` and `summary.md`.

The synthetic fixture returns broker, topic, partition, ISR, reassignment, quorum, and log-directory metadata. Kafka's `FeatureMetadata` constructor is not public, so the fixture returns a null feature response and the collector records the feature source as explicitly failed. Synthetic polls are therefore `PARTIAL` by design; this does not represent a real cluster failure or a healthy complete poll.

### Commands

Run from `recoveryguard/`:

```bash
mvn --batch-mode --no-transfer-progress -o -DskipTests compile
mvn --batch-mode --no-transfer-progress -o exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.ObserverBenchmarkMain \
  '-Dexec.args=--profile small --output-dir target/benchmarks/small --repetitions 3 --concurrency 1,2,4'

mvn --batch-mode --no-transfer-progress -o exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.ObserverBenchmarkMain \
  '-Dexec.args=--profile medium --output-dir target/benchmarks/medium --repetitions 3 --concurrency 1,2,4'

mvn --batch-mode --no-transfer-progress -o exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.ObserverBenchmarkMain \
  '-Dexec.args=--profile stress --output-dir target/benchmarks/stress --repetitions 1 --concurrency 1,2'
```

The shaded JAR can also invoke the class:

```bash
java -cp target/recoveryguard-0.1.0-SNAPSHOT.jar \
  com.recoveryguard.observer.ObserverBenchmarkMain \
  --profile small --output-dir target/benchmarks/small
```

All numeric bounds are validated before work starts: observations 2–200, repetitions 1–20, brokers 1–32, topics 1–100, partitions per topic 1–500, total synthetic partitions ≤ 5,000, timeout 100–120,000 ms, concurrency levels 1–8, investigations per thread 1–20. Invalid input exits with code `30`.

| Profile | Brokers | Topics | Partitions/topic | Total partitions | Default observations | Purpose |
|---|---:|---:|---:|---:|---:|---|
| `small` | 3 | 2 | 16 | 32 | 5 | Quick local/CI regression of collection and persistence cost |
| `medium` | 6 | 10 | 50 | 500 | 10 | Moderate metadata/evaluation size |
| `stress` | 12 | 50 | 100 | 5,000 | 5 | Upper synthetic partition bound allowed by the collector |

The `.github/workflows/benchmark.yml` workflow runs `small` and `medium` on Linux/Java 17 and uploads raw JSON and summaries as CI artifacts. `stress` is run only on explicit workflow dispatch input and is not a default PR gate.

## 2. What the synthetic harness does and does not measure

Measured by the synthetic harness:

- serialization and mapping CPU for realistic broker/topic/partition response objects;
- SQLite write, hash, and WAL growth behavior;
- relative scaling as partition/topic/broker counts increase;
- basic concurrent-investigation write contention within one JVM/process.

Not measured by the synthetic harness:

- Kafka network round-trip latency, broker/controller CPU, disk I/O, replication lag, or leader-election timing;
- request authorization and rate limiting in a real Kafka cluster;
- Lab producer throughput and latency percentiles, broker resource use, replication lag, or recovery time;
- true multi-process contention beyond SQLite's busy timeout;
- real TLS/SASL overhead.

Do not describe synthetic harness output as a Kafka cluster benchmark. Do not claim scale or high throughput without retained real-harness results.

## 3. Published practical bounds (enforced by code and tests)

These are **configured input bounds**, not measured performance limits. They fail closed and are covered by parser/collector tests.

| Limit | Bound | Source |
|---|---|---|
| Observations per investigation | 2–200 | `RecoveryCaptureMain` CLI validation |
| Poll interval | 0–600,000 ms | `RecoveryCaptureMain` CLI validation |
| Admin request timeout | 100–120,000 ms | CLI and collector validation |
| Overall investigation deadline | timeout–3,600,000 ms | `RecoveryCaptureMain` CLI validation |
| Maximum sample age | 0–3,600,000 ms | `RecoveryCaptureMain` CLI validation |
| Brokers per snapshot | 1,000 | `KafkaMetadataSnapshotCollector` |
| Topics per snapshot | 5,000 | `KafkaMetadataSnapshotCollector` |
| Partitions per snapshot | 5,000 | `KafkaMetadataSnapshotCollector` |
| Partition membership entries | 50,000 | `KafkaMetadataSnapshotCollector` |
| Features per snapshot | 1,000 | `KafkaMetadataSnapshotCollector` |
| Max Admin request attempts | 3 (bounded backoff; authorization not retried) | `KafkaMetadataSnapshotCollector` |
| Export/evidence bundle input size | 64 MiB | `EvidenceLifecycleService`, `JsonRecordIntegrityEvidenceSource` |
| Concurrent writer processes per database path | 1 per process lock; SQLite `busy_timeout=5000` ms | `CaptureLock`, `SQLiteEvidenceStore` |

Concurrent investigations within one process/process lock are supported subject to SQLite write serialization; the synthetic concurrency result reports the maximum tested no-failure thread count, not a production guarantee. Actual `capture-id` writes serialize through SQLite's write lock.

## 4. Required evidence before DoD L193–L202 can close

Before any performance/scale DoD item is checked:

1. A retained CI run of `.github/workflows/benchmark.yml` on the exact PR head with `summary.json`/`raw/*.json` artifacts.
2. A retained real Kafka fixed-hardware benchmark run from the Lab repository (host profile, Docker/Kafka/JDK revisions, broker CPU/memory/disk, workload size, repeated runs, variance analysis).
3. A Lab workload benchmark measuring producer throughput, latency percentiles, broker resource use, replication lag, and recovery time.
4. A published limits report scoped to the exact hardware and topology, including p50/p95/p99, confidence/variance, and unsupported extrapolations.

None of those retained runs exist for this change. Docker/Lab infrastructure was unavailable locally, and no CI run has been recorded yet. Therefore the P14.5 DoD items remain open in [status.md](status.md).

## 5. Known limitations

- No thermal/noisy-neighbor control; JVM heap and CPU vary by host and GC.
- Synthetic fixture uses one fixed metadata shape per poll; it does not model broker failures or retries.
- No real network latency simulation.
- Synthetic benchmark does not replace the Lab end-to-end workload benchmark.
