# External blockers and topology profiles (P14.8)

**Status:** Contract/design and blocker records only. RG-03, RG-07, and RG-09 remain **BLOCKED**. No simulation or rack label is substituted for real infrastructure evidence. These records do not close DoD L316, L319, or L320.

## 1. Blocker records

| Scenario | Status | Owner | Required infrastructure | Acceptance test | Evidence plan |
|---|---|---|---|---|---|
| RG-03 — separate data/metadata storage with controlled volume failure | **BLOCKED** | Repository owner (Krish Jain); infrastructure sponsor to be named | Kafka 4.4.0 KRaft cluster where broker data logs and KRaft metadata log reside on separately addressable volumes/devices, plus a fault injector able to fail/detach only one target volume for a bounded window. Docker Compose local tmpfs is not sufficient evidence. | Declared topology manifest proves separate mount/device identities; controlled failure of the metadata volume and separately the broker data volume; independent Lab ledger/readback and Product observation; safe cleanup restores volumes and cluster; retained raw logs/artifacts. | Lab scenario workflow pinned to an exact commit, fixed host/storage profile, repeated runs (3 deterministic, 5 timing-sensitive), artifact upload with `if-no-files-found: error`, and Product capture/report paired to the same run/cluster scope. |
| RG-07 — independent physical or cloud failure domains | **BLOCKED** | Repository owner (Krish Jain); infrastructure sponsor to be named | Real multi-zone/multi-host infrastructure with independently verified failure domains (separate power/network/host or cloud availability zones). Kafka rack labels alone are **not** accepted as proof. | External authoritative mapping (for example provider placement API plus host inventory) maps every observed rack label to a verified failure domain; topology manifest and mapping are reviewed; controlled failure of one failure domain with independent ground truth and safe cleanup; Product report cites the mapping source, method, and timestamp. | Retain provider/placement export, host inventory, mapping review record, Lab run artifacts, and Product `FailureDomainAssessment` evidence. Any unmapped observed rack yields `INCOMPLETE_MAPPING` and blocks an availability-zone claim. |
| RG-09 — transactional workload and `read_committed` verifier | **BLOCKED** | Repository owner (Krish Jain); workload/verifier owner to be named | Independent transactional producer workload with coordinator fault procedure, plus an independent `read_committed` verifier that does not consume Product verdicts. | Transaction evidence contract (`TransactionEvidenceContract`) records explicit COMMITTED/ABORTED/PENDING/UNKNOWN states with source provenance; independent verifier confirms acceptable records/payload hashes and transaction boundaries; coordinator failure and recovery are recorded; no UNKNOWN/PENDING state is coerced to terminal; safe cleanup is verified. | Lab/verifier run artifacts, raw transaction state list, verifier report, and paired Product evidence bundle. Product metadata-only evaluation must keep data integrity `NOT_ASSESSED` unless the independent verifier evidence is supplied. |

### What is implemented now (contracts/gap tests only)

- Failure-domain contract: `FailureDomainMapping` and `FailureDomainAssessment` require an externally supplied authoritative mapping with source, method, and verification timestamp; observed Kafka rack labels alone yield `UNVERIFIED_LABEL_ONLY`.
- Transaction evidence contract: `TransactionEvidenceContract` models COMMITTED, ABORTED, PENDING, and UNKNOWN states with explicit provenance; only `INDEPENDENT_READ_COMMITTED_VERIFIER` with all terminal states can report independent data-integrity verification. The Observer does not collect transaction state and does not read records.
- Source-level observation gaps: `ObservationGapAnalyzer` emits `SOURCE_FAILURE`, `SOURCE_PARTIAL`, and `SOURCE_UNAVAILABLE` findings alongside failed/partial poll findings, with unit tests. This is unit-level evidence only, not a real-cluster scenario run.

None of the above closes RG-03, RG-07, or RG-09.

## 2. Topology profiles

The Lab owns the actual Compose/workload scripts; this Product document records what the Product expects from each profile and its resource requirements. See [topology.md](topology.md) for the current default profiles and limits.

| Profile | Broker/controller layout | Storage | Status / requirement |
|---|---|---|---|
| Three-broker combined KRaft | 3 nodes `broker,controller` | Broker data and metadata local to node | Existing default local profile; used by RG-00/01/06/08. |
| Six-broker reassignment | 6 broker-only nodes + 3 controller-only nodes | Separate processes; local node volumes | Existing `docker-compose.rg02.yml` profile for RG-02/04/05. |
| Dedicated-controller profile | 3+ controller-only voters, 3+ broker-only nodes | Controller metadata log isolated from broker data path | Present in RG-02 topology (six brokers, three controllers); controller-only resource isolation and quorum health must be verified per run. |
| Separate-storage profile | Broker data logs and KRaft metadata log on independently addressable volumes/devices | Separate data vs metadata storage per broker/controller | **BLOCKED for RG-03**: requires real separated volumes and a controlled volume failure procedure; not provided by the current Compose profiles. |

### Resource guidance (not a performance claim)

- Local Compose profiles require Docker with enough memory/CPU to run 3–9 Kafka nodes plus Toxiproxy; exact host sizing for a benchmark run must be recorded with the benchmark results (see [performance.md](performance.md)).
- Plan disk for the Kafka log directories, Lab runs, SQLite database plus WAL, reports/exports/backups, and broker logs; monitor free space.
- Separate-storage profiles additionally require distinct block devices or cloud volumes with independent failure injection; resource sizing is part of the RG-03 infrastructure record, not this document.
- Six-broker/dedicated-controller resource limits and health checks are validated by the Lab profile scripts, not by Product code.
