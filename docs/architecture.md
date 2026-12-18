# RecoveryGuard Product Architecture

**Document type:** Product architecture  
**Status:** Current code and target direction are separate  
**Last reviewed:** 2026-12-16  
**Implementation baseline:** Product main commit [3a36eb3](https://github.com/KrishCodesw/recoveryguard/commit/3a36eb3f6e7b9bd5ce5f94f837952bbf3a59a362)

## 1. Purpose

RecoveryGuard collects Kafka metadata around a recovery event. It stores the observations, builds a timeline of changes, and evaluates evidence against explicit checks.

Kafka service recovery does not prove that acknowledged writes remain available. RecoveryGuard keeps metadata recovery and record integrity in separate validation scopes.

RecoveryGuard is a read-only research prototype. It does not select or execute Kafka recovery actions. It is not approved for production use.

## 2. Architecture principles

1. **Read-only observation.** The Observer uses Kafka Admin APIs. It does not consume or produce records.
2. **Evidence before verdict.** Each check has an outcome, evidence references, and limitations.
3. **Separate proof scopes.** Metadata recovery and record integrity have separate verdicts.
4. **Independent ground truth.** The Lab owns workload generation, fault injection, the acknowledgement ledger, readback, and record verification.
5. **No unsupported inference.** A missing observation does not prove that an event did not occur.
6. **Visible uncertainty.** Missing, partial, stale, conflicting, or unordered evidence remains visible.
7. **Deterministic decision.** VerdictEngine is a pure function of immutable check results.
8. **Repository separation.** Product does not import or depend on Lab code, images, or build outputs.

## 3. System context

```mermaid
flowchart TD
    K[Kafka cluster] -->|Read-only Admin API| O[Product Observer]
    O --> S[Metadata snapshots and poll attempts]
    S --> D[Change detection and timeline]
    D --> P[(SQLite evidence store)]
    P --> H[Stored-evidence hash checks]
    H --> M[Metadata evidence model]
    L[Separate RecoveryGuard Lab] --> W[Workload and controlled failures]
    W --> G[Independent producer ledger and readback]
    G --> X[Record evidence bundle]
    M --> E[Recovery evidence evaluator]
    X --> I[Record-integrity evidence evaluator]
    E --> C[Immutable check results]
    I --> C
    C --> V[Pure VerdictEngine]
    V --> R[Version 5 JSON report]
```

The Lab is an independent test system. Product accepts a supplied record-evidence bundle; Product does not use Lab code as a runtime dependency and does not read Kafka records.

## 4. Current implementation

| Component | Current responsibility |
|---|---|
| Observer command-line entry points | Run bounded Kafka metadata collection and produce JSON reports |
| `KafkaMetadataSnapshotCollector` | Collect cluster, broker, topic, partition, feature, and KRaft quorum metadata through Kafka Admin APIs |
| `RecoveryChangeDetector` | Detect broker, leader, ISR, KRaft quorum leader, voter-set, and voter-lag changes between observations |
| `RecoveryTimelineReconstructor` | Build a deterministic timeline from observed snapshots and source results |
| Poll-attempt and gap model | Record request attempts, source status, timing, and observation-gap findings |
| `SQLiteEvidenceStore` | Persist investigations, snapshots, timeline entries, and poll evidence |
| Evidence codec and report writer | Serialize evidence and emit report schema v5 |
| `RecoveryEvidenceEvaluator` | Evaluate metadata evidence and produce immutable check results |
| `RecordIntegrityEvidenceEvaluator` | Evaluate a separately supplied expected-write/readback evidence bundle |
| `VerdictEngine` | Select separate recovery and data-integrity verdicts from check results |

The runtime is a local Java 17 CLI with SQLite persistence. It is not a distributed Agent platform or central service.

## 5. Current evidence flow

1. The operator supplies bootstrap endpoints, bounded capture settings, and optional Kafka client properties.
2. The Observer creates a Kafka Admin client.
3. The collector issues read-only metadata requests and records their result and timing.
4. The collector maps returned cluster, broker, partition, feature, and quorum values into immutable evidence objects.
5. The change detector and timeline reconstructor compare the ordered observations.
6. SQLite stores the investigation, observations, timeline, and poll evidence.
7. The capture path checks stored evidence hashes and evaluates metadata checks.
8. When a separate record-evidence bundle is supplied, Product validates its identity and scope and evaluates it independently.
9. VerdictEngine selects the recovery and data-integrity verdicts.
10. The command writes a version 5 JSON report and returns its declared exit code.

The collector and evaluator do not share responsibilities. VerdictEngine receives check results; it does not connect to Kafka, read files, access SQLite, inspect a clock, or use the network.

## 6. Kafka API and safety boundary

The Observer uses this read-only Kafka Admin API allowlist:

| Admin API method | Purpose |
|---|---|
| `describeCluster` | Cluster ID and broker metadata |
| `listTopics` | Topic names |
| `describeTopics` | Topic and partition metadata |
| `describeConfigs` | Topic configuration metadata |
| `describeFeatures` | Broker-supported and cluster-finalized feature metadata |
| `describeMetadataQuorum` | KRaft quorum metadata |
| `close` | Release the Admin client |

An automated test checks direct calls on Kafka `Admin` variables against this allowlist. A negative test checks that a mutating call such as `deleteTopics` is rejected. See [Observer operations and safety](observer.md#91-automated-admin-api-allowlist).

The Observer must not:

- create a Kafka Consumer, subscribe, assign partitions, or poll records;
- join a consumer group or commit offsets;
- produce records;
- create or delete topics;
- change topic or broker configuration;
- change partition assignments; or
- trigger leader election or recovery.

A reachable bootstrap endpoint does not prove that every advertised broker endpoint is reachable. The client network must permit access to the broker endpoints returned by metadata.

## 7. Current evidence model

The current collector can record:

- Kafka cluster ID, observation time, and source collection results;
- broker IDs and broker rack labels returned by Kafka;
- topic names and topic configuration values;
- partition leaders, assigned replicas, and ISR membership;
- partition ELR and last-known ELR candidate IDs when returned;
- broker-supported and cluster-finalized Kafka feature ranges, source broker ID, and finalized feature epoch;
- KRaft quorum leader, epoch, voters, observers, high watermark, and replica offsets/lag where returned; and
- poll attempts, request timing, source status, and observation-gap findings.

A field that is absent or unavailable remains unavailable. A missing ELR value is not proof that ELR is disabled. Broker membership in a metadata response is not a direct process-health check.

Metadata cannot prove record payload integrity, acknowledged-write durability, transaction correctness, or application business invariants. Those claims require a separate expected-write source and independent readback evidence.

## 8. Persistence and evidence integrity

The Product uses SQLite. The current persisted model includes schema version 4 evidence fields for extended metadata and poll evidence. The command emits a version 5 JSON report.

Stored SHA-256 checks compare stored data with its stored hash. They can detect a changed payload when the stored hash remains unchanged. They do not authenticate the source or protect against an actor who can rewrite both the data and its hash.

The database is local to the CLI process and its configured file path. It is not a distributed evidence service. Operators must protect the database, WAL/SHM sidecars, reports, and backups with restrictive file permissions.

## 9. Validation and verdict model

Metadata evaluation and record-integrity evaluation are separate:

- `RecoveryEvidenceEvaluator` evaluates capture completion, cluster identity, observation coverage, unclassified changes, final leader state, and observed recovery transitions.
- `RecordIntegrityEvidenceEvaluator` evaluates a separately supplied evidence bundle. Product checks run identity, cluster identity, completeness, source separation, topic scope, producer outcomes, readback coverage, payload, and location evidence according to the current bundle contract.
- `VerdictEngine` evaluates immutable check results and returns a recovery verdict and a separate data-integrity verdict.

Recovery verdicts are `RECOVERY_VALIDATED`, `RECOVERY_FAILURE`, `RECOVERY_NOT_OBSERVED`, `INCONCLUSIVE`, and `VALIDATION_ERROR`.

Data-integrity verdicts are `NOT_ASSESSED`, `DATA_INTEGRITY_VALIDATED`, `DATA_INTEGRITY_FAILURE`, `INCONCLUSIVE`, and `VALIDATION_ERROR`.

A `RECOVERY_VALIDATED` result does not prove record integrity. An unknown producer outcome remains inconclusive. The current CLI contract is the version 5 report and exit-code contract; it is not a public service API. See [Validation Contract](validation-contract.md), [Verdict Engine Decision Table](engine-decision-table.md), and [CLI reference](cli.md).

## 10. Observation and causality limits

- A snapshot uses multiple Admin API requests. It is not an atomic cluster-wide transaction.
- An event can start and end between observations.
- A later healthy state does not prove that no transient failure occurred.
- Timeline order is observed order, not proof of causal order.
- A missing broker from a metadata response does not prove that its process is stopped.
- A successful capture does not mean Kafka is healthy. The report keeps Observer health separate from Kafka health; Kafka health remains `NOT_ASSESSED`.
- A complete capture with no observed recovery transition can return `RECOVERY_NOT_OBSERVED`. This means no transition was observed in the sampled evidence. It does not prove that no transition occurred.

## 11. Target architecture — not implemented

The longer-term target may include:

- a customer-side control service and a local collection Agent;
- authenticated evidence transfer and source provenance;
- a relational evidence catalog and object storage;
- scheduled collection and incident windows;
- customer-approved application evidence contracts;
- access control, audit, retention, and deletion controls; and
- managed deployment and operating procedures.

These are target capabilities. They are not current Product features. Do not describe them as implemented until code, tests, and operating evidence exist.

## 12. Release controls and compatibility limits

The current repository has CI, a pinned Product/Lab integration workflow, a Java 17 build, a Security minimum workflow, and a KRaft quorum integration workflow. These checks do not complete the remaining Level A scenario gates or the Level B release controls.

Before any production use, the project still requires the approved security, deployment, compatibility, support, and operations controls in the Definition of Done. The current tested integration profile is Apache Kafka 4.4.0 with the recorded Docker Compose KRaft topologies and JDK 17. It does not establish support for other versions, distributions, security modes, or deployment topologies.

See [Final Experiment Report](final-report.md) for scenario results and limitations, and [Status Register](status.md) for open requirements.
