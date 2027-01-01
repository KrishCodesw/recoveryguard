# Kafka Observer Operations

**Component:** RecoveryGuard Observer  
**Interface:** Java command-line tools  
**Access model:** Kafka Admin API only

## 1. Purpose

The Observer collects Kafka metadata for recovery investigations. It does not perform recovery actions and does not read Kafka records.

## 2. Requirements

- JDK 17
- Maven 3.9 or later
- Network access to the Kafka bootstrap endpoint
- Network access to broker endpoints returned by Kafka metadata
- Kafka permissions for the requested metadata operations

The client must resolve and reach advertised broker endpoints. A reachable bootstrap endpoint does not prove that all broker endpoints are reachable.

## 3. Commands

### Cluster metadata

`ClusterInfoMain` calls `describeCluster()` and reports the cluster ID, controller, and broker endpoints.

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.ClusterInfoMain \
  '-Dexec.args=--bootstrap-server localhost:29092'
```

### Topic and partition metadata

`TopicPartitionInfoMain` lists topics and describes partitions. It reports partition counts, leaders, assigned replicas, and ISR membership.

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.TopicPartitionInfoMain \
  '-Dexec.args=--bootstrap-server localhost:29092'
```

### Topic configuration metadata

`TopicConfigInfoMain` calls `describeConfigs()`. It reports configuration keys, values, sources, and sensitivity flags. Sensitive values are redacted.

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.TopicConfigInfoMain \
  '-Dexec.args=--bootstrap-server localhost:29092'
```

### Metadata snapshot

`MetadataSnapshotMain` prints cluster identity, observation timestamp, broker IDs, partition leaders, assigned replicas, and ISR membership.

The underlying immutable snapshot also stores extended metadata for bounded capture:

- broker rack labels when Kafka returns a non-empty rack value;
- ELR and last-known ELR candidate IDs for each partition;
- broker-supported feature ranges from Kafka `DescribeFeatures`;
- cluster-finalized feature ranges and finalized feature epoch;
- in-progress partition reassignment state (`replicas`, `addingReplicas`, `removingReplicas`) with `COLLECTED`/`UNSUPPORTED`/`UNAVAILABLE`/`ERROR` status;
- per-broker log-directory state: path, offline flag, error detail, replica size, offset lag, and future-replica flag, with overall `COLLECTED`/`PARTIAL`/`UNSUPPORTED`/`UNAVAILABLE`/`ERROR` status; and
- source broker, collection status, and any feature-collection error.

The supported range is tied to the selected source broker. The finalized range is cluster-level evidence. A missing ELR entry is reported as `NOT_REPORTED`, not as proof that ELR is disabled. Reassignment and log-directory evidence is persisted in SQLite schema v6; negative Kafka offset-lag values are stored as unknown, not zero. `PARTIAL` log-directory evidence is retained when a broker fails or a directory is offline. These fields are not added to report schema v5; the current line-oriented `MetadataSnapshotMain` output and high-level JSON report do not expose the complete extended snapshot. Snapshot changes are still visible to change detection as `UNCLASSIFIED_CHANGE`; the advisory comparator records non-comparable scope without inferring transitions and does not change verdicts.

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.MetadataSnapshotMain \
  '-Dexec.args=--bootstrap-server localhost:29092'
```

### Bounded evidence capture

`RecoveryCaptureMain` collects multiple snapshots, persists them in SQLite, reconstructs the timeline, verifies stored hashes, completes the investigation, and writes a JSON report.

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  '-Dexec.args=--bootstrap-server localhost:29092 --observations 20 --interval-ms 1000 --timeout-ms 10000 --deadline-ms 300000 --database ./data/recoveryguard.db --report ./reports/investigation.json'
```

| Option | Description | Default / range |
|---|---|---|
| `--bootstrap-server` | Kafka bootstrap endpoints | Required |
| `--client-config` | Kafka client properties file | Not set |
| `--observations` | Number of snapshots | 5; 2–200 |
| `--interval-ms` | Delay between snapshots | 1000; 0–600000 |
| `--timeout-ms` | Timeout for each Admin API request | 10000; 100–120000 |
| `--deadline-ms` | Overall investigation deadline, including polls and interval waits | 300000; from `--timeout-ms` to 3600000 |
| `--database` | SQLite database path | `recoveryguard-evidence.db` |
| `--report` | JSON report path | Standard output |

## 4. Runtime resilience

- Each Admin API request has its own timeout. The collector retries a transient timeout or Kafka retriable error at most three times. Backoff is 100 ms, then 200 ms.
- The overall `--deadline-ms` limit applies across the capture. A request receives only the time that remains before this deadline. If the deadline expires before a scheduled poll starts, the collector does not create an Admin client. It records that poll and all later scheduled polls as failed scheduler attempts.
- Authorization failures are not retried. The failed source and exception type are retained in the poll evidence.
- Operational metadata failure states are explicit: reassignment failure records `UNSUPPORTED`, `UNAVAILABLE`, or `ERROR`; log-directory failure records `PARTIAL` when another broker or directory succeeded, and keeps offline/error detail. Missing futures, malformed responses, and null maps are not converted to empty healthy results.
- A null, malformed, or incomplete response is not converted to an empty collection. The affected source is marked failed. If earlier sources completed, the poll is marked partial. A partial poll cannot support a healthy observer status.
- The Admin client closes after each poll. Its close wait uses the remaining investigation deadline and is capped at five seconds. After the deadline, the client receives an immediate-close request.
- SQLite connections are opened for one store operation and closed by try-with-resources.
- A sidecar file lock serializes captures that use the same SQLite database. A second capture fails fast. The lock uses the canonical database target, so database symlinks and parent-directory symlinks cannot create separate locks for the same SQLite file. Different database paths use separate locks and evidence.
- A capture is limited to 200 observations. Each snapshot is limited to 1000 brokers, 5000 topics, 5000 partitions, 50000 partition-membership entries, and 1000 feature entries. These limits bound retained capture history and metadata size.
- `observerHealth` reports the collection process. `kafkaHealth` is `NOT_ASSESSED`; successful metadata collection does not prove Kafka is healthy.
## 5. TLS and SASL

Use `--client-config <path>` to supply Kafka client properties.

Example structure:

```properties
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=<secret supplied by deployment>
ssl.truststore.location=<path>
ssl.truststore.password=<secret supplied by deployment>
```

Sensitive values (`sasl.jaas.config`, `ssl.key.password`, any `.password`, `.secret`, or `.token` property) must not be written literally. Use secret indirection instead:

```properties
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=env:RECOVERYGUARD_KAFKA_JAAS
ssl.truststore.location=/etc/recoveryguard/truststore.jks
ssl.truststore.password=file:/run/secrets/truststore-password
```

- `env:NAME` reads the value from the process environment.
- `file:/path` reads the first line of a restricted file.
- Literal credential values are rejected with a diagnostic naming only the property, never the value.
- Configuration is resolved at process start. To rotate a secret, update the environment variable or file and start a new invocation; active clients are not hot-reloaded.

Supported protocol/mechanism configuration validation: `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`; `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`. Only `PLAINTEXT` has real Kafka integration evidence today; secured modes are not yet claimed in [compatibility.md](compatibility.md). See [kafka-security.md](kafka-security.md) for the ACL permission matrix, denial behaviour, rotation procedure, and the pending real secured-profile integration requirement.

## 6. Capture lifecycle

The capture command calls `recoverInterruptedInvestigations()` before it starts a new investigation.

1. A new investigation starts as `IN_PROGRESS`.
2. Each snapshot is appended as an observation.
3. The timeline is reconstructed and persisted.
4. Evidence hashes are verified.
5. A successful capture is marked `COMPLETED`.
6. An investigation still marked `IN_PROGRESS` at the next startup is marked `INTERRUPTED`.

Interrupted investigations are not resumed. Start a new investigation to collect new observations.

## 7. Report interpretation

The version 5 report includes investigation identity, cluster identity, capture counts, detected signals, timeline entries, evidence-integrity status, Observer safety flags, `observerHealth`, and `kafkaHealth`. `observerHealth` can be `HEALTHY` or `DEGRADED`. `kafkaHealth` remains `NOT_ASSESSED`; the Observer does not convert collection success into a Kafka health claim.

`evidenceIntegrity=VERIFIED` means that stored observation and timeline hashes passed the SQLite integrity checks. It does not prove source authenticity, Kafka record preservation, or application correctness.

## 8. Snapshot and timeline limits

- A snapshot uses multiple Admin API requests. It is not an atomic cluster-wide transaction.
- The observation timestamp is recorded after the metadata requests complete.
- A broker missing from the returned broker list is not proof that its process is stopped.
- A transition that starts and ends between polls may not be observed.
- Events from one observation have no proven causal order.
- Equal observation timestamps have unknown order.
- A timeline sequence number provides stable display order, not causality.

## 9. Observer safety contract

The Observer must not create a Kafka Consumer, subscribe or assign partitions, poll records, join groups, commit offsets, produce records, create or delete topics, alter configuration, change assignments, or trigger leader election.

Every new Admin API call requires a review of permissions, request cost, timeout, polling frequency, and failure behaviour.

## 9.1 Automated Admin API allowlist

The Observer's direct Kafka `Admin` calls are restricted to this read-only allowlist:

| Admin API method | Purpose |
|---|---|
| `describeCluster` | Cluster identity and broker metadata |
| `listTopics` | Enumerate topic names |
| `describeTopics` | Read topic/partition metadata |
| `describeFeatures` | Read broker and finalized feature metadata |
| `describeMetadataQuorum` | Read KRaft quorum metadata |
| `describeConfigs` | Read topic configuration metadata |
| `listPartitionReassignments` | Read in-progress partition reassignment state and progress |
| `describeLogDirs` | Read broker log directories, offline directory state, and replica lag |
| `close` | Release the Admin client |

The Maven test `ObserverAdminReadOnlyBoundaryTest` scans Observer production sources for calls on variables typed as Kafka `Admin` and rejects methods outside this allowlist. A negative regression case proves that a mutating call such as `deleteTopics` is rejected. Any new Admin API method requires security review and a corresponding allowlist/documentation update.

## 10. Operational security

- Use a dedicated least-privilege Kafka identity.
- Protect client configuration and evidence files.
- Do not store secrets in command history or logs; use `env:`/`file:` indirection from [kafka-security.md](kafka-security.md).
- Keep the database outside the monitored Kafka cluster.
- Restrict access to investigation reports and exports.
- Use TLS and approved authentication outside local test environments.
- Monitor disk capacity for database, report, backup, and export output; see [persistence-lifecycle.md](persistence-lifecycle.md).
- Do not expose Kafka endpoints to untrusted networks.
- Use the role-gated lifecycle CLI for verified export/import, controlled deletion, retention cleanup, and backup/restore; see [evidence-security.md](evidence-security.md).

## 11. Troubleshooting

| Symptom | Check |
|---|---|
| Bootstrap connection fails | Endpoint, route, listener, and security protocol |
| Metadata call times out | Broker reachability and advertised listeners |
| Authorization error | Kafka ACLs for the requested Admin API operations |
| Partial metadata | Broker availability, request errors, and collection timing |
| Investigation is `INTERRUPTED` | Process termination; start a new investigation |
| Hash verification fails | Preserve the database and investigate storage or evidence changes |
| Data loss is suspected despite `VERIFIED` | Obtain independent record-level evidence |

## 12. Integration test

Product CI tests bounded Observer capture against the pinned RecoveryGuard Lab. The integration path exercises metadata collection, SQLite persistence, stored-hash checks, leader and follower failures, independent record-evidence evaluation, acknowledgement uncertainty, and observation gaps.

The P13 completion candidate is [PR #39](https://github.com/KrishCodesw/recoveryguard/pull/39). It pins Lab commit [e1179c2add3d9a150f3493eca4a1eb29dd86e2c3](https://github.com/KrishCodesw/recoveryguard-lab/commit/e1179c2add3d9a150f3493eca4a1eb29dd86e2c3). It runs RG-00, RG-01, RG-02, RG-04, RG-05, RG-06, and RG-08. The new RG-04 path checks observed KRaft voter lag changes. The new RG-05 path checks observed leader and ISR changes. The full candidate workflow is pending. No new scenario pass is claimed.

The post-merge Observer integration on Product main is [run 49321002581](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581). Its first attempt received HTTP 429 from Maven Central. Its retry was cancelled before the Observer step completed. The run uploaded [artifact 16777091198](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581/artifacts/16777091198), but the artifact does not prove scenario completion.

The historical Product integration results include five RG-06 evaluations in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and five RG-08 comparisons in [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604). These historical runs do not replace verification of the current P13 integration job.

The Lab is a test fixture, not a Product runtime dependency. Product evaluates supplied record-evidence bundles. It does not read Kafka records.
 
## 13. Evidence file access controls

The SQLite database, its `-wal`/`-shm` sidecars, JSON reports, backups, and exports contain sensitive operational metadata. Store them in owner-controlled directories. On POSIX systems, use `0700` for database/report directories and `0600` for database, sidecar, and report files; use equivalent restrictive ACLs on Windows. Grant access only to the RecoveryGuard service account and authorized investigators. Apply the same restrictions to backups and exports. Do not publish real evidence as CI artifacts; repository CI uses synthetic fixtures. These permissions are operator-enforced and are not automatically configured by the prototype. For encrypted exports, host-volume encryption for the live database, deletion limits, roles, audit events, and the threat model, see [evidence-security.md](evidence-security.md).
