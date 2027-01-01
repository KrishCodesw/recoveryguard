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

The snapshot also stores `DescribeFeatures` evidence. This includes supported feature ranges for the responding broker or controller, finalized feature ranges for the cluster, the observation time, the finalized feature epoch, and a collection status. RecoveryGuard uses Kafka Admin's automatic node selection so an unavailable broker does not block this request while another broker or controller is available. Kafka does not expose the responding node ID for this request; `sourceNodeId` is therefore unknown and is stored as null.

The snapshot also stores KRaft metadata quorum evidence from the read-only
`Admin.describeMetadataQuorum()` API. It records the observed leader ID and
leader epoch, current voters, current observers, high watermark, each replica's
known log end offset, and its lag behind the leader. Replica lag is calculated
as the leader's known log end offset minus that replica's known log end offset.
The evidence retains last-fetch and last-caught-up timestamps when Kafka
provides them.

The quorum collection status is one of:

| Status | Meaning |
|---|---|
| `COLLECTED` | Kafka returned a valid quorum response. Individual values can still be unknown. |
| `UNSUPPORTED` | Kafka or the connected broker does not support the API. |
| `UNAVAILABLE` | No broker or quorum response was available. |
| `ERROR` | The request failed or Kafka returned malformed quorum data. |

An unknown Kafka sentinel such as leader ID or log end offset `-1` is stored as
unavailable data, not as zero. An unknown leader or high watermark remains
unknown. A non-collected result has no voter or observer list. It is not an
empty healthy quorum. The Observer records this source status in poll evidence.
The API call only reads metadata; it does not change quorum membership or
trigger an election.

The snapshot also stores two Kafka operational metadata sources:

- **Partition reassignment evidence** from `Admin.listPartitionReassignments()`.
  Status is `COLLECTED`, `UNSUPPORTED`, `UNAVAILABLE`, or `ERROR`. For a
  `COLLECTED` snapshot, each in-progress reassignment records replicas, adding
  replicas, and removing replicas keyed by topic and partition. An empty map is
  valid only for `COLLECTED`; unsupported, unavailable, and error states keep a
  null map plus explicit detail. It describes in-progress reassignments only;
  it does not prove that an ownership transfer completed, that data was copied,
  or that a partition is healthy.
- **Replica log-directory evidence** from `Admin.describeLogDirs(brokerIds)`.
  Status is `COLLECTED`, `PARTIAL`, `UNSUPPORTED`, `UNAVAILABLE`, or `ERROR`.
  Per-broker status is `COLLECTED`, `FAILED`, `UNAVAILABLE`, or `UNSUPPORTED`.
  Each log directory records path, offline flag, Kafka error detail, replica
  size and offset lag, and whether the replica is a future replica. A negative
  Kafka offset-lag sentinel is mapped to unknown (`null`), never zero. An
  offline directory or failed broker produces `PARTIAL`, not healthy. These
  values are per-observation metadata; they do not prove durability or broker
  health.

The current SQLite evidence schema is v6. Older snapshot payloads that do not
contain quorum or operational metadata fields are read with those evidence
statuses as `UNAVAILABLE`; the reader does not infer an empty or healthy state
from a missing field. Schema versions 3–6 are migrated or read by tests; newer
or older unsupported versions are rejected. See
[persistence-lifecycle.md](persistence-lifecycle.md) for the migration and
compatibility policy.

`OperationalMetadataComparator` produces deterministic deltas for reassignment
and log-directory evidence. It compares only observations with `COLLECTED`
scope and the same broker scope; non-collected states, different clusters,
reversed timestamps, or different broker sets are recorded as comparison
limitations and do not infer a transition. These advisory comparisons do not
change `VerdictEngine` verdicts. The high-level report v5 keeps its existing
fields and generic limitations text; the detailed operational evidence is in
persisted snapshots and evaluated through the existing snapshot-field
`UNCLASSIFIED_CHANGE` path when values change.

The `FeatureMetadataEvidence` status is `COLLECTED`, `UNAVAILABLE`, or `ERROR`. A missing ELR entry is `NOT_REPORTED`; it is not proof that ELR is disabled. A supported ELR version without a finalized ELR level is `SUPPORTED_NOT_FINALIZED`. A positive finalized level is recorded as `ENABLED`.

The snapshot model is immutable. The ISR set, ELR candidate sets, and last-known ELR candidate sets must be subsets of the assigned replica set. A leader, when present, must be one of the assigned replicas. Broker rack labels are recorded only for brokers whose metadata includes a non-empty rack value.

A snapshot uses multiple Admin API requests. It is not an atomic view of all brokers and partitions. The supported feature range belongs to the selected source broker; the finalized feature range is cluster-wide evidence. Kafka's finalized feature epoch is retained as source evidence, but RecoveryGuard does not compare it across observations. In Kafka 4.4, loading a metadata snapshot always creates a `FeaturesDelta` through `MetadataDelta.finishSnapshot()`. `FeaturesPublisher` then sets the epoch to the snapshot's last-contained offset, even when finalized feature values are unchanged. An epoch-only difference can therefore describe a snapshot reload rather than a feature change.

## 3. Change detection

`RecoveryChangeDetector` is a pure Java component. It compares two snapshots from the same cluster.

| Signal | Detection rule |
|---|---|
| `BROKER_UNAVAILABLE` | Broker ID exists in the previous broker set but not in the current set |
| `BROKER_AVAILABLE` | Broker ID exists in the current broker set but not in the previous set |
| `LEADER_CHANGED` | A partition exists in both snapshots and its leader ID changed |
| `ISR_CHANGED` | A partition exists in both snapshots and its ISR set changed |
| `QUORUM_LEADER_CHANGED` | Both adjacent quorum observations are collected and the nullable leader state changes |
| `QUORUM_VOTERS_CHANGED` | Both adjacent quorum observations are collected and the voter ID set changes |
| `QUORUM_REPLICA_LAG_CHANGED` | Both adjacent quorum observations are collected; the same voter has a known lag value in both; and its lag value changes |
| `UNCLASSIFIED_CHANGE` | A snapshot field changes and no classified detector covers that field |

Each event uses the current snapshot timestamp. Broker events include the broker ID and partitions assigned to that broker in either snapshot. Leader events include previous and current leader IDs. ISR events include broker IDs added to or removed from the ISR. Quorum leader events include the previous and current leader IDs. Quorum voter events include the symmetric difference between the previous and current voter ID sets. Quorum replica lag events identify the voter whose known lag-behind-leader value changed. A lag event is not emitted when either lag value is unknown. Quorum comparisons are skipped if either adjacent quorum result is not `COLLECTED`. A leader event is emitted when the nullable leader state changes; the event lists only the leader IDs that Kafka reported. If both leader IDs are unknown, no leader event is emitted. These events describe observed metadata differences only; they do not state why a leader or voter changed.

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
| feature evidence `sourceNodeId` | The Admin API does not expose the automatically selected response node | No event by itself; may be unknown |
| feature evidence `status` | Collection-status transition | `UNCLASSIFIED_CHANGE` |
| feature evidence `features.finalized` | Cluster-wide finalized feature levels differ | `UNCLASSIFIED_CHANGE` |
| feature evidence `features.supported` | Supported ranges differ for the same known responding broker | `UNCLASSIFIED_CHANGE`; otherwise no event because the source cannot be attributed |
| feature evidence `finalizedFeaturesEpoch` | Kafka's finalized-feature epoch differs | No event by itself; retained in adjacent snapshots because snapshot reloads can change it without changing feature levels |
| feature evidence `error` | Error detail changes without a status transition | No event by itself |
| feature evidence `observedAt` | Timestamp is excluded from semantic comparison | Time change alone is not a metadata event |
| quorum evidence status or detail | No change event | Collection state is retained as source evidence |
| quorum leader ID | Quorum leader detector | `QUORUM_LEADER_CHANGED` when the nullable leader state changes |
| quorum voter IDs | Quorum voter detector | `QUORUM_VOTERS_CHANGED` |
| quorum observer membership, offsets, and high watermark | No classified change detector | Values remain in adjacent snapshots; no causal event is inferred |
| quorum voter lag | Quorum voter lag detector | `QUORUM_REPLICA_LAG_CHANGED` when a common voter's known lag value changes |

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

The timeline contains one entry for each snapshot, detected broker, partition, and quorum events, a contiguous sequence number, input observation index, observation timestamp, and ordering confidence.

### Timeline entry types

| Type | Meaning |
|---|---|
| `SNAPSHOT` | One stored metadata observation |
| `BROKER_EVENT` | Broker availability change |
| `PARTITION_EVENT` | Partition leader or ISR change |
| `QUORUM_EVENT` | KRaft quorum leader or voter-set change |
| `UNCLASSIFIED_CHANGE` | A metadata change without a classified detector |

### Ordering rules

1. All snapshots must identify the same cluster.
2. Input timestamps must be non-decreasing.
3. Input observation order is retained.
4. A snapshot entry precedes events detected from that snapshot.
5. Events from one observation use stable ordering: broker unavailable, broker available, partition leader changed, ISR changed, quorum leader changed, quorum voter set changed, then unclassified change. Entity IDs provide tie-breaking.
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
| `investigations` | Investigation ID, optional capture ID and requested observation count, Kafka cluster ID, lifecycle status, timestamps, schema version, and RecoveryGuard version |
| `observations` | Raw metadata snapshots in collection order |
| `timeline_entries` | Reconstructed timeline entries linked to source observations |
| `poll_attempts` | Append-only poll-attempt ledger keyed by capture ID |
| `audit_events` | Append-only access, export, import, deletion, configuration, backup/restore, encryption, and authorization events |

Observation indexes start at zero and must be contiguous. Timeline rows must link to an observation from the same investigation.

The current schema is version 6. Migration, rollback, writer locking, retention, export/import, backup/restore, and corruption behaviour are defined in [persistence-lifecycle.md](persistence-lifecycle.md). Export/deletion controls, roles, audit events, encryption, and the threat model are in [evidence-security.md](evidence-security.md).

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

- Every write transaction acquires SQLite's write lock before dependent reads; concurrent writers cannot append duplicate indexes.
- Failed writes roll back and preserve the last valid evidence state. Corrupt rows are rejected, never repaired into a positive verdict.

See [persistence-lifecycle.md](persistence-lifecycle.md) for the exact write, migration, retention, export, and backup rules.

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

Product tests cover snapshot validation, broker changes, leader changes, ISR changes, KRaft quorum collection states, quorum leader and voter changes, reassignment and log-directory collection states, malformed/timeout/authorization/partial operational responses, unchanged metadata, partition creation and deletion boundaries, cluster identity, timestamp order, deterministic timeline ordering, SQLite persistence, legacy schema read/migration compatibility, lifecycle transitions, evidence hash verification, tamper detection, and failed-write rollback.


## Poll-attempt and source evidence

Each capture poll is stored independently from the investigation identity. The
append-only SQLite `poll_attempts` table uses a capture UUID. This supports a
failed first poll before Kafka cluster identity is known. Each attempt records
its index, overall start and completion times, status, optional sample time,
source results, and error detail. Each requested source records request start
and completion times, status, evidence reference, and detail. Sources that were
not attempted have no request timestamps.

Core source results cover cluster identity, broker metadata, topic listing,
partition metadata, feature metadata, quorum metadata, reassignment metadata,
and log-directory metadata. An error is FAILED; unsupported and unavailable
results keep their own statuses. A partial log-directory response is PARTIAL.
Sources completed before a failed request remain COMPLETE. Later sources are
UNAVAILABLE. A missing topic list is not represented as an empty partition
set.

The deterministic observation-gap gate reports missing poll indexes, failed
polls, partial source collection, conflicting snapshots, and stale samples.
Elapsed idle-delay checks require configured cadence. Stale-sample checks
require a configured maximum sample age. A gap makes dependent recovery proof
INCONCLUSIVE. A proven invariant violation retains precedence.

SQLite schema v4 adds the poll ledger and supports the additive
`UNCLASSIFIED_CHANGE` and `QUORUM_EVENT` timeline types. Existing schema-v3
evidence remains readable. Snapshot payloads without quorum fields decode the
quorum source as `UNAVAILABLE`. Poll payload hashes protect stored evidence
integrity, not source authenticity.
