# RecoveryGuard

**Independent Kafka recovery evidence and validation**

RecoveryGuard is a read-only system for collecting Kafka metadata around recovery events, preserving observations, reconstructing observed changes, and evaluating evidence against explicit validation rules.

Kafka can restore service after a failure. Service restoration alone does not prove that acknowledged writes were preserved. RecoveryGuard is designed to make the available evidence, the validation scope, and the remaining uncertainty explicit — so operators and engineers can distinguish between "the cluster is back" and "the data is intact."

## What is RecoveryGuard?

RecoveryGuard is a **research prototype** for validating Kafka recovery correctness. It connects to a Kafka cluster through the Kafka Admin API only, collects bounded sequences of metadata snapshots, stores them in a local SQLite evidence store, reconstructs a recovery timeline, and runs the evidence through a pure, deterministic verdict engine. It produces a version 5 JSON report with two separate verdicts:

- **Recovery verdict** — whether metadata recovery is supported by sufficient evidence (`RECOVERY_VALIDATED`, `RECOVERY_FAILURE`, `RECOVERY_NOT_OBSERVED`, `INCONCLUSIVE`, `VALIDATION_ERROR`)
- **Data-integrity verdict** — whether independent record-level evidence proves acknowledged writes survived (`DATA_INTEGRITY_VALIDATED`, `DATA_INTEGRITY_FAILURE`, `NOT_ASSESSED`, `INCONCLUSIVE`, `VALIDATION_ERROR`)

RecoveryGuard does **not** read Kafka records, join consumer groups, commit offsets, produce records, or trigger recovery. It observes Kafka metadata from the outside and reports what the evidence supports — nothing more.

RecoveryGuard is paired with [**RecoveryGuard Lab**](https://github.com/KrishCodesw/recoveryguard-lab), an independent test environment that runs controlled Kafka failure experiments, maintains an independent acknowledgement ledger, and verifies records after recovery. The two repositories are deliberately separate: the Product never imports Lab code, and the Lab never uses Product verdicts as ground truth.

## Evidence flow

```
Kafka cluster
     |
     | Read-only Admin API
     v
RecoveryGuard Observer
     |
     | Metadata snapshots + poll evidence
     v
Change detection + timeline reconstruction
     |
     v
SQLite evidence store (schema v4)
     |
     | Stored-evidence hash checks
     v
Recovery evidence evaluator
     |
     | Immutable check results
     v
Pure VerdictEngine
     |
     | Separate recovery + data-integrity verdicts
     v
Version 5 JSON report
```

The Lab runs independently:

```
RecoveryGuard Lab
     |
     | Workload + controlled failures
     v
Independent ledger + readback
     |
     | External record-evidence bundle
     v
Record-integrity evaluator
     |
     | Immutable check results
     v
Pure VerdictEngine (shared decision input)
```

The Lab is a separate test system. The Product does not import or depend on Lab code, packages, images, or build artifacts.

## Core principles

- **Read-only observation.** The Observer uses Kafka Admin APIs only. It never consumes records, joins consumer groups, commits offsets, produces records, or changes Kafka state.
- **Evidence before verdict.** Every result identifies its checks and supporting evidence. No result claims more than the evidence proves.
- **Separate verdict scopes.** Metadata recovery and data integrity are reported independently. A positive recovery verdict never implies records were preserved.
- **Visible uncertainty.** Missing, partial, stale, or unordered evidence remains visible. Unknown producer outcomes are never converted into acknowledgements or rejections.
- **Deterministic evaluation.** The verdict engine is a pure function of its inputs — no Kafka, storage, clock, or network access.
- **Independent ground truth.** The Lab owns failure injection and record verification. Product verdicts are never used as Lab ground truth.

## Capabilities

- Collect cluster identity, brokers, rack labels, topics, partitions, leaders, replicas, ISR, and topic configuration through Kafka Admin APIs.
- Collect partition ELR (Eligible Leader Replica) and last-known ELR candidate IDs when Kafka returns them.
- Collect broker-supported and cluster-finalized feature ranges through `DescribeFeatures`.
- Collect KRaft quorum leader, epoch, voters, observers, high watermark, replica offsets, and lag through `describeMetadataQuorum`.
- Record poll attempts, per-source collection status, request timing, and observation-gap findings.
- Detect classified broker, leader, ISR, and quorum leader/voter changes. Preserve unclassified metadata changes as evidence.
- Reconstruct a deterministic timeline without claiming unobserved causality.
- Persist investigations, snapshots, poll evidence, and timeline entries in SQLite schema v4.
- Verify stored evidence hashes. These checks verify stored-evidence integrity, not source authenticity.
- Generate a version 5 JSON report from a bounded capture.
- Evaluate a separate expected-write/readback evidence bundle through `RecordIntegrityEvidenceEvaluator`. Product does not read Kafka records.
- Evaluate immutable check results through the pure Java `VerdictEngine`. Keep recovery and data-integrity verdicts separate.

## Safety and evidence boundaries

> **Read-only Observer.** RecoveryGuard connects to Kafka as a metadata observer only. It does not create Kafka consumers, join consumer groups, read records, commit offsets, or produce records. It does not create or delete topics, alter configuration, change assignments, or trigger recovery. It does not install broker plugins and does not require customer application changes.

- **Kafka metadata cannot prove record integrity, acknowledged-write durability, or application correctness.**
- **ELR candidate and finalized feature metadata alone do not prove an election.** The Lab has now accepted RG-05 for a controlled network-isolation experiment. This does not prove broker-process, host, or storage failure.
- **Broker rack labels do not prove independent physical or cloud failure domains.**
- **Evidence hashes verify stored evidence against stored hashes. They do not prove source authenticity.**
- **Record-level claims require independent evidence,** such as the Lab ground-truth ledger or a customer-approved application contract.

## Scenario status (RG-00 through RG-09)

The table below separates Lab scenario acceptance from Product validation. Results apply only to the recorded Kafka 4.4.0 Docker Compose KRaft profiles. A green Lab result is not a Product release claim.

| Scenario | Lab evidence | Product evidence | Status |
|---|---|---|---|
| **RG-00** — Abrupt leader failure | 3 Lab repetitions passed | P13 current-code Product job cancelled | Accepted (Lab) |
| **RG-01** — Sustained load during follower recovery | 3 Lab repetitions passed | P13 current-code Product job cancelled | Accepted (Lab) |
| **RG-02** — Throttled reassignment + second broker failure | 3 repetitions; 96,000/96,000 confirmed writes preserved | 3 Product evidence comparisons passed (P13) | Accepted (Lab + Product) |
| **RG-06** — Producer acknowledgement uncertainty | 5 Lab repetitions; unknown outcome retained in each run | Historical Product evaluations passed; P13 current-code job cancelled | Accepted (Lab; historical Product evidence) |
| **RG-08** — Observation gaps | 5 Lab repetitions; 75,000/75,000 confirmed writes preserved | Historical Product comparisons passed; P13 current-code job cancelled | Accepted (Lab; historical Product evidence) |
| **RG-03** — Log-directory failure | Not available — separate data/metadata storage and controlled volume failure not available | Not run | BLOCKED |
| **RG-04** — KRaft controller quorum loss | 3 isolated dedicated-controller repetitions passed ([run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526)) | Not run | Accepted (Lab) |
| **RG-05** — ELR-aware recovery | 3 isolated network-isolation repetitions passed ([run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386)) | Not run | Accepted (Lab; network isolation only) |
| **RG-07** — Rack / availability-zone loss | Not available — no independent VM or cloud failure domains | Not run | BLOCKED |
| **RG-09** — Transaction coordinator recovery | Not available — no transactional workload or independent `read_committed` verifier | Not run | BLOCKED |

RG-02, RG-04, and RG-05 use the dedicated-controller/six-broker profile. RG-04 is a controller-only fault experiment. RG-05 uses network isolation while broker processes remain running. These Lab results do not prove Product integration.

See the [Final Experiment Report](docs/final-report.md) and [Status Register](docs/status.md) for topology, repetitions, evidence, claim limits, and the built-versus-target architecture. See [Kafka compatibility](docs/compatibility.md) for the tested runtime profile.

## Quick start

### Build

From the `recoveryguard/` directory:

```bash
mvn --batch-mode --no-transfer-progress clean verify
```

### Run a bounded evidence capture

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  '-Dexec.args=--bootstrap-server localhost:29092 --observations 20 --interval-ms 1000 --database ./data/recoveryguard.db --report ./reports/investigation.json'
```

This collects 20 metadata snapshots at 1-second intervals, stores them in `./data/recoveryguard.db`, and writes a version 5 JSON report to `./reports/investigation.json`.

See [Observer Operations](docs/observer.md) for command options, authentication properties, output, and limitations.

## Repository structure

| Path | Responsibility |
|---|---|
| `src/main/java/com/recoveryguard/observer` | Kafka Admin API collection and command-line entry points |
| `src/main/java/com/recoveryguard/evidence` | Snapshots, change detection, and timeline reconstruction |
| `src/main/java/com/recoveryguard/persistence` | SQLite evidence storage and JSON serialization |
| `src/main/java/com/recoveryguard/engine` | Pure verdict decision model |
| `src/test` | Unit and integration tests |
| `docs/` | Architecture, operation, evidence, decision rules, and contribution standards |
| `.github/workflows/` | Continuous integration and Lab-backed Observer integration |
| `scripts/` | Product/Lab integration runners |

## Documentation

- [Product architecture](docs/architecture.md)
- [Observer operations and safety](docs/observer.md)
- [CLI configuration and exit codes](docs/cli.md)
- [Versioned report schema v5](docs/report-v5.schema.json)
- [Recovery evidence and persistence](docs/recovery-evidence.md)
- [Persistence and evidence lifecycle](docs/persistence-lifecycle.md)
- [Secure Kafka connection and ACL matrix](docs/kafka-security.md)
- [Evidence security, access controls, and threat model](docs/evidence-security.md)
- [Vulnerability and dependency update policy](docs/vulnerability-policy.md)
- [Validation contract and candidate check catalogue](docs/validation-contract.md)
- [Verdict Engine decision table](docs/engine-decision-table.md)
- [Glossary](docs/glossary.md)
- [Engineering and contribution standard](docs/contributing.md)
- [Kafka compatibility and support matrix](docs/compatibility.md)
- [Performance and scale benchmark contract](docs/performance.md)
- [Operations, telemetry, and runbooks](docs/operations.md) / [Runbooks](docs/runbooks.md)
- [Release policy, API boundary, and supply chain](docs/release-policy.md)
- [Support policy and known limitations](docs/support-policy.md)
- [Topology profiles and external blockers](docs/blockers.md)
- [Security policy](SECURITY.md)
- [Definition of Done](docs/definition-of-done.md)
- [Status Register](docs/status.md)

## Related repository

[RecoveryGuard Lab](https://github.com/KrishCodesw/recoveryguard-lab) contains the isolated Kafka test environment, controlled failure procedures, workload, independent ground-truth ledger, and record verifier. It is not a product runtime dependency.

## Contributing

1. Create a focused branch from `main`.
2. Add or update tests for changed behaviour.
3. Update affected contracts and documentation.
4. Run the relevant Maven checks.
5. Open a pull request with design notes, test evidence, and known limitations.
6. Wait for maintainer approval before merge.

Do not push directly to `main`. Definition of Done items require code, tests, documentation, and a retained CI workflow-run link before they can be checked off.

## License

[Apache License 2.0](LICENSE)

## Security

See [Security Policy](SECURITY.md) for vulnerability reporting and security design requirements. RecoveryGuard is a research prototype, not a production-ready security product.
