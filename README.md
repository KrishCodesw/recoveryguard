# RecoveryGuard

**Independent Kafka recovery evidence and validation**

RecoveryGuard is a read-only system for collecting Kafka metadata around recovery events, preserving observations, reconstructing observed changes, and evaluating evidence against explicit validation rules.

Kafka can restore service after a failure. Service restoration alone does not prove that acknowledged writes were preserved. RecoveryGuard is designed to make the available evidence, validation scope, and remaining uncertainty explicit.

> **Development status (2026-12-14):** Research prototype. Product main is [05760df](https://github.com/KrishCodesw/recoveryguard/commit/05760dfdc1fca1d305073fe0de7718cb6107f09a). Product Maven CI [run 49321002149](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002149), KRaft quorum integration [run 49321002306](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002306), and Security minimum [run 49321002947](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002947) passed on this commit. Post-merge Observer integration [run 49321002581](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581) did not complete. Its retry was cancelled during the Observer step after the first attempt received HTTP 429 from Maven Central; the run uploaded [artifact 16777091198](https://github.com/KrishCodesw/recoveryguard/actions/runs/49321002581/artifacts/16777091198), but it is not a scenario pass. P13 pinned Product/Lab integration [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) passed the RG-02 three-run Product comparison; its RG-00/RG-01/RG-06/RG-08 observer job was still running at this review. The pinned Lab revision is [599116f](https://github.com/KrishCodesw/recoveryguard-lab/commit/599116fe715903177d48cbbea8a6e62d34bf9e09). Lab acceptance is recorded for RG-00, RG-01, RG-02, RG-06, and RG-08. RG-04 has an implementation and three-run workflow but no accepted three-run result. RG-05 preflight passed, but its corrected three-run ELR recovery result is pending. RG-03, RG-07, and RG-09 are blocked by missing storage, independent failure-domain, and transactional test infrastructure. **Level A is not signed off.** See [Final Experiment Report](docs/final-report.md) and [Status Register](docs/status.md).


## Verified experiment milestone

The current report separates Lab scenario acceptance from Product validation. These results apply only to the recorded Kafka 4.4.0 Docker Compose KRaft profiles.

| Scenario | Lab evidence | Product evidence |
|---|---|---|
| RG-00 | 3 repetitions; 30,000/30,000 confirmed writes preserved ([run 47515998490](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490)) | Historical Lab-backed Product run [47785940783](https://github.com/KrishCodesw/recoveryguard/actions/runs/47785940783); P13 current-code job pending in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) |
| RG-01 | 3 repetitions; 30,000/30,000 confirmed writes preserved ([run 47515998505](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505)) | Product follower-outage result [47756013708](https://github.com/KrishCodesw/recoveryguard/actions/runs/47756013708); P13 current-code job pending in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) |
| RG-02 | 3 repetitions; 96,000/96,000 confirmed writes preserved ([run 47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601)) | 3 Product evidence comparisons passed in [P13 run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) |
| RG-06 | 5 repetitions; unknown outcome retained in each run ([run 47515998412](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412)) | 5 Product evaluations passed in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475); P13 current-code job pending in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) |
| RG-08 | 5 repetitions; 75,000/75,000 confirmed writes preserved ([run 47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838)) | 5 Product comparisons passed in [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604); P13 current-code job pending in [run 49298305048](https://github.com/KrishCodesw/recoveryguard/actions/runs/49298305048) |
| RG-03 | BLOCKED: separate data and metadata storage plus a controlled volume failure are not available | Not run |
| RG-04 | OPEN: runner and three-run workflow exist; no accepted run is recorded | Not run |
| RG-05 | OPEN: ELR preflight passed; corrected three-run election sequence is not yet accepted | Not run |
| RG-07 | BLOCKED: no independent VM or cloud failure domains | Not run |
| RG-09 | BLOCKED: no transactional workload or independent `read_committed` verifier | Not run |

RG-02 uses three dedicated controllers and six brokers. The other listed accepted Lab scenarios use the three-node combined KRaft profile. RG-04 and RG-05 are not closed by RG-02 evidence. Lab acceptance is not a Product release claim.

See [Final Experiment Report](docs/final-report.md) for topology, repetitions, evidence, claim limits, and the built-versus-target architecture. See [Kafka compatibility](docs/compatibility.md) for the tested runtime profile.

## Capabilities implemented

- Collect cluster identity, brokers, rack labels, topics, partitions, leaders, replicas, ISR and topic configuration through Kafka Admin APIs.
- Collect partition ELR and last-known ELR candidate IDs when Kafka returns them.
- Collect broker-supported and cluster-finalized feature ranges through `DescribeFeatures`.
- Collect KRaft quorum leader, epoch, voters, observers, high watermark, replica offsets and lag through `describeMetadataQuorum`.
- Record poll attempts, per-source collection status, request timing and observation-gap findings.
- Detect classified broker, leader, ISR, and quorum leader/voter changes. Preserve unclassified metadata changes as evidence.
- Reconstruct a deterministic timeline without claiming unobserved causality.
- Persist investigations, snapshots, poll evidence and timeline entries in SQLite schema v4.
- Verify stored evidence hashes. These checks do not prove source authenticity.
- Generate a version 5 JSON report from a bounded capture.
- Evaluate a separate expected-write/readback evidence bundle through `RecordIntegrityEvidenceEvaluator`. Product does not read Kafka records.
- Evaluate immutable check results through the pure Java `VerdictEngine`. Keep recovery and data-integrity verdicts separate.

## Safety and evidence boundaries

- The Observer does not create Kafka consumers, join consumer groups, read records, commit offsets, or produce records.
- The Observer does not create or delete topics, alter configuration, change assignments, or trigger recovery.
- RecoveryGuard does not install broker plugins or require customer application changes for metadata collection.
- Kafka metadata cannot prove record integrity, acknowledged-write durability, or application correctness.
- ELR candidate and finalized feature metadata do not prove that a later leader election used an eligible candidate. RG-05 still needs a controlled recovery experiment.
- Broker rack labels do not prove independent physical or cloud failure domains.
- Evidence hashes verify stored evidence against stored hashes. They do not prove source authenticity.
- Record-level claims require independent evidence, such as the Lab ground-truth ledger or a customer-approved application contract.

## System view

```mermaid
flowchart TD
    K[Kafka cluster] -->|Read-only Admin API| O[RecoveryGuard Observer]
    O --> S[Metadata snapshots and poll evidence]
    S --> D[Change detection and timeline]
    D --> P[(SQLite evidence store)]
    P --> H[Stored-evidence hash checks]
    H --> M[Recovery evidence evaluator]
    L[Independent RecoveryGuard Lab] --> F[Workload and controlled failures]
    F --> G[Independent ledger and readback]
    G --> X[External record-evidence bundle]
    X --> I[Record-integrity evidence evaluator]
    M --> C[Immutable check results]
    I --> C
    C --> V[Pure VerdictEngine]
    V --> R[Version 5 JSON report with separate verdicts]
```

The Lab is a separate test system. The product does not import or depend on Lab code, packages, images, or build artifacts.

## Repository map

| Path | Responsibility |
|---|---|
| `src/main/java/com/recoveryguard/observer` | Kafka Admin API collection and command-line entry points |
| `src/main/java/com/recoveryguard/evidence` | Snapshots, change detection, and timeline reconstruction |
| `src/main/java/com/recoveryguard/persistence` | SQLite evidence storage and JSON serialization |
| `src/main/java/com/recoveryguard/engine` | Pure verdict decision model |
| `src/test` | Unit and integration tests |
| `docs/` | Architecture, operation, evidence, decision rules, and contribution standards |
| `.github/workflows/` | Continuous integration and Lab-backed Observer integration |

## Requirements

- JDK 17
- Maven 3.9 or later
- Network access to the Kafka bootstrap endpoint and all broker endpoints returned by Kafka metadata

## Build and test

Run from the repository root:

```bash
mvn --batch-mode --no-transfer-progress clean verify
```

## Run bounded evidence capture

```bash
mvn --batch-mode --no-transfer-progress exec:java \
  -Dexec.mainClass=com.recoveryguard.observer.RecoveryCaptureMain \
  '-Dexec.args=--bootstrap-server localhost:29092 --observations 20 --interval-ms 1000 --database ./data/recoveryguard.db --report ./reports/investigation.json'
```

See [Observer Operations](docs/observer.md) for command options, authentication properties, output, and limitations.

## Technical documentation

- [Product architecture](docs/architecture.md)
- [Observer operations and safety](docs/observer.md)
- [CLI configuration and exit codes](docs/cli.md)
- [Versioned report schema v5](docs/report-v5.schema.json)
- [Recovery evidence and persistence](docs/recovery-evidence.md)
- [Validation contract and candidate check catalogue](docs/validation-contract.md)
- [Verdict Engine decision table](docs/engine-decision-table.md)
- [Glossary](docs/glossary.md)
- [Engineering and contribution standard](docs/contributing.md)
- [Kafka compatibility](docs/compatibility.md)
- [Security policy](SECURITY.md)

## Related repository

[RecoveryGuard Lab](https://github.com/KrishCodesw/recoveryguard-lab) contains the isolated Kafka test environment, controlled failure procedures, workload, independent ground-truth ledger, and record verifier. It is not a product runtime dependency.

## Contribution workflow

1. Create a focused branch from `main`.
2. Add or update tests for changed behaviour.
3. Update affected contracts and documentation.
4. Run the relevant Maven checks.
5. Open a pull request with design notes, test evidence, and known limitations.
6. Wait for maintainer approval before merge.

Do not push directly to `main`.
