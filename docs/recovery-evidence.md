# Recovery Evidence Model

**Scope:** Metadata snapshots, change detection, timeline reconstruction, and persistence  
**Status:** Implemented Stage 3 evidence path

## 1. Purpose

This document defines the evidence that the current Observer collects and how RecoveryGuard records observed changes.

The current evidence model describes Kafka metadata. It does not prove record-level integrity, acknowledged-write durability, or application correctness.

## 2. Metadata snapshot

A cluster snapshot records the Kafka cluster ID, observation timestamp, broker IDs returned by Kafka, broker rack labels when Kafka reports them, and partition metadata keyed by topic and partition.

Each partition entry records:

- leader broker ID, or no leader;
- assigned replica broker IDs;
- in-sync replica (ISR) broker IDs;
- Eligible Leader Replica (ELR) candidate broker IDs; and
- last-known ELR candidate broker IDs.

The snapshot also stores `DescribeFeatures` evidence. This includes supported feature ranges for the selected source broker, finalized feature ranges for the cluster, the source broker ID, the observation time, the finalized feature epoch, and a collection status.

The `FeatureMetadataEvidence` status is `COLLECTED`, `UNAVAILABLE`, or `ERROR`. A missing ELR entry is `NOT_REPORTED`; it is not proof that ELR is disabled. A supported ELR version without a finalized ELR level is `SUPPORTED_NOT_FINALIZED`. A positive finalized level is recorded as `ENABLED`.

The snapshot model is immutable. The ISR set, ELR candidate sets, and last-known ELR candidate sets must be subsets of the assigned replica set. A leader, when present, must be one of the assigned replicas. Broker rack labels are recorded only for brokers whose metadata includes a non-empty rack value.

A snapshot uses multiple Admin API requests. It is not an atomic view of all brokers and partitions. The supported feature range belongs to the selected source broker; the finalized feature range and epoch are cluster-level evidence.

## 3. Change detection

`RecoveryChangeDetector` is a pure Java component. It compares two snapshots from the same cluster.

| Signal | Detection rule |
|---|---|
| `BROKER_UNAVAILABLE` | Broker ID exists in the previous broker set but not in the current set |
| `BROKER_AVAILABLE` | Broker ID exists in the current broker set but not in the previous set |
| `LEADER_CHANGED` | A partition exists in both snapshots and its leader ID changed |
| `ISR_CHANGED` | A partition exists in both snapshots and its ISR set changed |
| `UNCLASSIFIED_CHANGE` | A snapshot field changes and no classified detector covers that field |

Each event uses the current snapshot timestamp. Broker events include the broker ID and partitions assigned to that broker in either snapshot. Leader events include previous and current leader IDs. ISR events include broker IDs added to or removed from the ISR.

### Snapshot field detector coverage

The detector audit covers every field in the current immutable snapshot model.

| Snapshot field | Current detector coverage | Result when changed |
|---|---|---|
| `clusterId` | Identity gate; cross-cluster comparisons are rejected | Invalid comparison, not a transition |
| `observedAt` | Ordering validation only | Timestamp order is validated; time change alone is not a metadata event |
| `brokerIds` | Broker membership detector | `BROKER_UNAVAILABLE` / `BROKER_AVAILABLE` |
| `brokerRacks` | No classified rack-change detector | `UNCLASSIFIED_CHANGE` |
| `partitions` keys | No classified partition-create/delete detector | `UNCLASSIFIED_CHANGE` |
| partition `leaderId` | Leader detector | `LEADER_CHANGED` |
| partition `replicaIds` | No replica-assignment detector | `UNCLASSIFIED_CHANGE` |
| partition `isrIds` | ISR detector | `ISR_CHANGED` |
| partition `eligibleLeaderReplicaIds` | No ELR-change detector | `UNCLASSIFIED_CHANGE` |
| partition `lastKnownEligibleLeaderReplicaIds` | No last-known ELR-change detector | `UNCLASSIFIED_CHANGE` |
| feature evidence `sourceNodeId` | No classified source-change detector | `UNCLASSIFIED_CHANGE` |
| feature evidence `status` | No classified collection-status detector | `UNCLASSIFIED_CHANGE` |
| feature evidence `features` | No classified feature-version detector | `UNCLASSIFIED_CHANGE` |
| feature evidence `finalizedFeaturesEpoch` | No classified epoch-change detector | `UNCLASSIFIED_CHANGE` |
| feature evidence `error` | No classified feature-error detector | `UNCLASSIFIED_CHANGE` |
| feature evidence `observedAt` | Timestamp is excluded from semantic comparison | Time change alone is not a metadata event |

An unclassified event is attached to the later observation. Both adjacent snapshots remain as separate timeline snapshot entries. The event does not claim an intermediate state or a cause. The required `UNCLASSIFIED_METADATA_CHANGE` evidence gate returns `INCONCLUSIVE` when such an event exists.

### Detection limits

- Broker membership is based on metadata returned by Kafka. It is not a process-health check.
- Two observations cannot detect a transition that occurs and reverses between them.
- A partition created or deleted between snapshots is not treated as a leader or ISR transition.
- A missing partition is not compared.
- The detector does not infer data loss or recovery correctness.
- The detector does not create a verdict.
- Both snapshots must identify the same cluster and have valid timestamp order.

## 4. Timeline reconstruction

`RecoveryTimelineReconstructor` builds an immutable timeline from an ordered list of snapshots.

The timeline contains one entry for each snapshot, detected broker and partition events, a contiguous sequence number, input observation index, observation timestamp, and ordering confidence.

### Ordering rules

1. All snapshots must identify the same cluster.
2. Input timestamps must be non-decreasing.
3. Input observation order is retained.
4. A snapshot entry precedes events detected from that snapshot.
5. Events from one observation use stable ordering: broker unavailable, broker available, leader changed, then ISR changed. Entity IDs provide tie-breaking.
6. Events from one observation use `SAME_OBSERVATION`. This is not proof of causality.
7. Observations with equal timestamps use `UNKNOWN_ORDER`. Input order is retained only for deterministic output.
8. `observedAt` is copied from the snapshot. `occurredAt` remains absent unless a trusted source supplies a transition time.
9. The reconstructor does not invent intermediate states or unobserved transitions.

| Ordering value | Meaning |
|---|---|
| `OBSERVED_ORDER` | Observation timestamp is unique in the timeline |
| `SAME_OBSERVATION` | Event was detected from the same observation as other entries |
| `UNKNOWN_ORDER` | Multiple observations share the same timestamp |

A sequence number gives each entry a stable position. It does not establish causality.

## 5. SQLite persistence

`SQLiteEvidenceStore` stores evidence in a local SQLite database.

| Table | Contents |
|---|---|
| `investigations` | Investigation ID, Kafka cluster ID, lifecycle status, timestamps, schema version, and RecoveryGuard version |
| `observations` | Raw metadata snapshots in collection order |
| `timeline_entries` | Reconstructed timeline entries linked to source observations |

Observation indexes start at zero and must be contiguous. Timeline rows must link to an observation from the same investigation.

### Lifecycle

1. Create an investigation with `IN_PROGRESS`.
2. Append each snapshot in its own transaction.
3. Reconstruct the timeline from stored observations.
4. Persist timeline entries in one transaction.
5. Verify evidence hashes.
6. Mark the investigation `COMPLETED`.

At startup, `recoverInterruptedInvestigations()` changes remaining `IN_PROGRESS` investigations to `INTERRUPTED`. Interrupted investigations are not resumed. A new investigation receives a new UUID.

### Integrity and write rules

- Observation and timeline rows are append-only through SQLite triggers.
- Evidence hashes cover payloads and associated observation or timeline metadata.
- Evidence reads verify hashes before returning data.
- Timeline persistence is atomic.
- Completion verifies evidence in the transaction that changes investigation status.
- SHA-256 detects changes when the stored hash is not also changed.
- SHA-256 does not protect against an actor who can rewrite both evidence and hashes.

The implementation uses SQLite WAL mode, full synchronous writes, and a five-second busy timeout. It targets one RecoveryGuard process per database file. It is not a distributed database service.

## 6. Evidence integrity is not data integrity

| Term | Meaning |
|---|---|
| Evidence integrity | Stored RecoveryGuard evidence matches its stored hashes |
| Source authenticity | Evidence came from the source it claims to represent |
| Kafka record integrity | Kafka records match an independent record-level expectation |
| Application correctness | The application preserved its defined business invariants |

The current product verifies stored evidence hashes. The Lab verifier tests record preservation in controlled experiments. A customer-facing record-integrity check requires an approved application evidence contract.

## 7. Lab validation

The Lab provides an independent acknowledgement ledger and record verifier. The product integration workflow checks evidence capture while the Lab injects a controlled leader failure.

An RG-00 result applies only to its recorded topology, configuration, workload, and failure sequence. It does not prove that all Kafka failure modes are safe.

## 8. Tests

Product tests cover snapshot validation, broker changes, leader changes, ISR changes, unchanged metadata, partition creation and deletion boundaries, cluster identity, timestamp order, timeline ordering, SQLite persistence, lifecycle transitions, and evidence hash verification.


## Poll-attempt and source evidence

Each capture poll is stored independently from the investigation identity. The
append-only SQLite `poll_attempts` table uses a capture UUID. This supports a
failed first poll before Kafka cluster identity is known. Each attempt records
its index, overall start and completion times, status, optional sample time,
source results, and error detail. Each requested source records request start
and completion times, status, evidence reference, and detail. Sources that were
not attempted have no request timestamps.

Core source results cover cluster identity, broker metadata, topic listing,
partition metadata, and feature metadata. A failed request is FAILED. Sources
completed before it remain COMPLETE. Later sources are UNAVAILABLE. A missing
topic list is not represented as an empty partition set.

The deterministic observation-gap gate reports missing poll indexes, failed
polls, partial source collection, conflicting snapshots, and stale samples.
Elapsed idle-delay checks require configured cadence. Stale-sample checks
require a configured maximum sample age. A gap makes dependent recovery proof
INCONCLUSIVE. A proven invariant violation retains precedence.

SQLite schema v4 adds the poll ledger and migrates the timeline entry
constraint for `UNCLASSIFIED_CHANGE`. Existing schema-v3 evidence remains
readable. Poll payload hashes protect stored evidence integrity, not source
authenticity.
