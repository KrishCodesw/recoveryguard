# RecoveryGuard

**Independent Kafka recovery evidence and validation**

RecoveryGuard is a read-only system for collecting Kafka metadata around recovery events, preserving observations, reconstructing observed changes, and evaluating evidence against explicit validation rules.

Kafka can restore service after a failure. Service restoration alone does not prove that acknowledged writes were preserved. RecoveryGuard is designed to make the available evidence, validation scope, and remaining uncertainty explicit.

> **Development status (2026-12-10):** Active engineering prototype. Product `main` is `096d60d`. Maven CI passes 154 tests in [run 48487406846](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406846). P3, P4, and P5 are merged. Their post-merge Maven runs passed: [P3 run 48369296784](https://github.com/KrishCodesw/recoveryguard/actions/runs/48369296784), [P4 run 48406690015](https://github.com/KrishCodesw/recoveryguard/actions/runs/48406690015), and [P5 run 48487406846](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406846). The latest post-merge Observer integration run [48487406795](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406795) was cancelled. It is not a pass. The last retained passing Product integration runs [47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and [47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604) cover five RG-06 evaluations and five RG-08 comparisons. Lab RG-02 acceptance passed three clean repetitions; 96,000/96,000 confirmed writes were preserved. Product-side RG-02 comparison has not run. Product is not production ready. RG-03, RG-04, RG-05, RG-07, and RG-09 remain open or blocked. Security and release controls remain incomplete.


##  Verified experiment milestone

Lab and Product CI provide the following verified evidence as of 2026-12-10:

| Scenario | Lab result | Product result |
|---|---|---|
| RG-00 | 3 isolated runs; 30,000 confirmed writes and 30,000 preserved writes; no reported mismatch | Controlled leader-failure observation and separate record-evidence evaluation passed |
| RG-01 | 3 isolated runs; 30,000 confirmed writes and 30,000 preserved writes; ISR returned to 3 | Follower outage, ISR change, recovery, and independent record-evidence evaluation passed |
| RG-06 | 5 isolated runs; each preserved one confirmed write and found one unknown outcome; Lab verdict `INCONCLUSIVE` | Product evaluated all 5 bundles and returned data-integrity `INCONCLUSIVE` for each |
| RG-08 | 5 isolated runs; 75,000 confirmed writes and 75,000 preserved writes; the Lab monitor saw ISR 3→2→3 inside the observation gap | All 5 Product comparisons passed. Product saw no transition in the sparse samples, as expected |
| RG-02 | 3 clean isolated runs; 96,000/96,000 confirmed writes preserved; active reassignment during second broker failure; target placement and throttle cleanup verified | Product-side comparison not run |

RG-00, RG-01, RG-06, and RG-08 use the three-node combined broker/controller KRaft profile with Apache Kafka 4.4.0. RG-02 uses a separate topology with three dedicated controllers and six broker-only nodes. Lab acceptance passed for the recorded P2 assertions. Product-side RG-02 comparison has not run. These results do not prove storage replacement, ELR-aware election, real availability-zone failure, or transaction recovery.

Workflow records:
- [Product Observer integration — 5 RG-06 and 5 RG-08 comparisons](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475)
- [Product Maven CI — 154 tests on current main](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406846)
- [Product P3 Maven CI — 120 tests](https://github.com/KrishCodesw/recoveryguard/actions/runs/48369296784)
- [Product P4 Maven CI — 138 tests](https://github.com/KrishCodesw/recoveryguard/actions/runs/48406690015)
- [Product Observer integration — latest main run cancelled, not a pass](https://github.com/KrishCodesw/recoveryguard/actions/runs/48487406795)
- [Lab RG-02 acceptance — three repetitions](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601)
- [Lab RG-02 acceptance — second three-run set](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47628225997)
- [Lab RG-00 repetitions](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998490)
- [Lab RG-01 repetitions](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998505)
- [Lab RG-06 repetitions](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47515998412)
- [Lab RG-08 repetitions](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47522454251)
- [Lab RG-02 acceptance — three repetitions](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601)

## Capabilities implemented

- Collect cluster, topic, partition, leader, replica, ISR, topic configuration, and broker rack metadata through Kafka Admin APIs.
- Persist partition ELR and last-known ELR candidate IDs, plus Kafka supported/finalized feature levels and finalized feature epoch from `DescribeFeatures`.
- Record feature metadata as collected, unavailable, or error. A missing ELR entry is not treated as proof that ELR is disabled.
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
- ELR candidate and finalized feature metadata do not prove that a later leader election used an eligible candidate. RG-05 still needs a controlled recovery experiment.
- Broker rack labels do not prove independent physical or cloud failure domains.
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
