# RecoveryGuard

**Independent Kafka recovery evidence and validation**

RecoveryGuard is a read-only system for collecting Kafka metadata around recovery events, preserving observations, reconstructing observed changes, and evaluating evidence against explicit validation rules.

Kafka can restore service after a failure. Service restoration alone does not prove that acknowledged writes were preserved. RecoveryGuard is designed to make the available evidence, validation scope, and remaining uncertainty explicit.

> **Development status (2026-12-05):** Active engineering prototype. Product CI passes 103 unit tests. The Observer integration passes against the Lab Kafka 4.4.0 cluster. It validates RG-00 leader failure, RG-01 follower recovery, and RG-06 acknowledgement uncertainty. The integration evaluates five isolated RG-06 evidence bundles. Product and Lab both return `INCONCLUSIVE` for each unknown acknowledgement. Product is not production ready. Advanced Kafka metadata sources, RG-02 through RG-05 and RG-07 through RG-09, security profiles, public API, and release packaging remain incomplete.


##  Verified experiment milestone

Lab and Product CI provide the following evidence on 2026-12-05:

| Scenario | Lab result | Product result |
|---|---|---|
| RG-00 | 3 isolated runs; 30,000 confirmed writes and 30,000 preserved writes; no reported mismatch | Controlled leader-failure observation and separate record-evidence evaluation passed in Product integration |
| RG-01 | 3 isolated runs; 30,000 confirmed writes and 30,000 preserved writes; ISR returned to 3 | Follower outage, ISR change, recovery, and independent record-evidence evaluation passed in Product integration |
| RG-06 | 5 isolated runs; each preserved one confirmed write and found one unknown outcome; Lab verdict `INCONCLUSIVE` | Product evaluated all 5 bundles and returned data-integrity `INCONCLUSIVE` for each |

These results apply to the three-node combined broker/controller KRaft profile using Apache Kafka 4.4.0. They do not prove dedicated-controller, storage-replacement, reassignment, ELR, availability-zone, observation-gap, or transaction recovery.

Workflow records:
- [Product integration with five RG-06 evaluations](https://github.com/KrishCodesw/recoveryguard/actions/runs/47516360411)
- [Product unit CI](https://github.com/KrishCodesw/recoveryguard/actions/runs/47516360535)
- [Lab RG-00 repetitions](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490)
- [Lab RG-01 repetitions](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505)
- [Lab RG-06 repetitions](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412)

## Capabilities implemented

- Collect cluster, topic, partition, leader, replica, ISR, and topic configuration metadata through Kafka Admin APIs.
- Compare metadata snapshots and detect broker membership, leader, and ISR changes.
- Reconstruct a deterministic timeline without claiming unobserved causality.
- Persist investigations, observations, and timeline entries in SQLite.
- Verify stored evidence hashes.
- Generate a JSON report from a bounded capture.
- Evaluate supplied check results through a pure Java VerdictEngine.

## Safety and evidence boundaries

- The Observer does not create Kafka consumers, join consumer groups, read records, commit offsets, or produce records.
- The Observer does not create or delete topics, alter configuration, change assignments, or trigger recovery.
- RecoveryGuard does not install broker plugins or require customer application changes for metadata collection.
- Kafka metadata cannot prove record integrity, acknowledged-write durability, or application correctness.
- Evidence hashes verify stored evidence against stored hashes. They do not prove source authenticity.
- Record-level claims require independent evidence, such as the Lab ground-truth ledger or a customer-approved application contract.

## System view

```mermaid
flowchart TD
    K[Kafka cluster] -->|Kafka Admin API| O[RecoveryGuard Observer]
    O --> S[Metadata snapshots]
    S --> D[Change detection]
    D --> T[Recovery timeline]
    T --> P[(SQLite evidence store)]
    P --> H[Evidence hash verification]
    H --> R[JSON evidence report]
    R --> V[VerdictEngine prototype]

    L[Independent RecoveryGuard Lab] --> F[Controlled failure injection]
    L --> G[Ground-truth ledger]
    G --> Q[Record verifier]
    Q --> X[Independent experiment result]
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
