# Support policy and known limitations

**Owner:** Repository owner (Krish Jain) until a named maintainer is assigned.  
**Status:** Research prototype support statement. There is no production SLA, 24x7 support, warranty, or guaranteed response time. Do not present RecoveryGuard as production-ready.

## 1. Supported configurations

The detailed tested/compatible/unsupported/blocked matrix is in [compatibility.md](compatibility.md). Summary:

| Area | Supported/tested scope | Compatible but untested (not claimed) | Unsupported/blocked |
|---|---|---|---|
| Kafka distribution/version | Apache Kafka 4.4.0 KRaft in declared Lab Compose profiles | Other Kafka 4.x versions/distributions, ZooKeeper mode, managed Kafka variants | Kafka versions outside tested API surface; any production guarantee |
| Security protocol | `PLAINTEXT` integration-tested in Lab only | Configuration validation for `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` with `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` | Claiming secured modes tested until the secured integration profile passes |
| JDK | Java 17 (Eclipse Temurin 17 in CI/Lab) | Other Java 17 distributions | Java <17 and >17 not claimed/tested |
| Deployment | Local Java CLI with local SQLite, operator-controlled host permissions | Local service-account scheduler wrapping CLI | Container image (decision: not provided), distributed Agent/service platform, multi-tenant service |
| Topologies | Three-node combined KRaft; six-broker + three dedicated controllers for declared scenarios | Other KRaft broker/controller counts | RG-03 separate storage/volume failure, RG-07 independent failure domains, RG-09 transactional workload/verifier remain BLOCKED |
| Evidence | Metadata snapshots, poll ledger, timeline, operational metadata, verified export/import, backup/restore, roles/audit | Secured cluster integration and multi-host concurrency | Claiming record-level integrity without independent record-evidence bundle |
| OS | Cross-platform Java 17 CLI; unit tests run locally on Windows and CI Linux | POSIX/Windows host hardening | Unverified platform-specific filesystem ACL automation |

## 2. Support expectations

- Supported scope is limited to documented, tested behavior on the exact revisions recorded in [compatibility.md](compatibility.md).
- Security vulnerability reports follow [vulnerability-policy.md](vulnerability-policy.md). Response targets there are best-effort for this prototype, not contractual SLAs.
- Operational questions and bug reports use repository issues; do not include credentials, real evidence, or cluster-sensitive data.
- Fixes/security patches are applied to the current supported minor line at the owner's discretion; no guaranteed release cadence or response time is offered.
- Compatibility with customer-specific Kafka distributions, ACL managers, storage, or secret stores is the operator's responsibility to validate.

## 3. End-of-support

- A version reaches end of support when a newer minor/major release is published and the owner announces the retired version in `CHANGELOG.md`/release notes.
- Security fixes for the older version are not guaranteed after end-of-support; operators must upgrade or roll back using [runbooks.md](runbooks.md).
- Evidence persisted by retired versions remains readable only within the documented SQLite schema compatibility range; keep a backup before upgrading and migrate/export on a supported build.

## 4. Known limitations

- Read-only research prototype; no production approval; no distributed Agent or service API.
- Metadata does not prove acknowledged-write durability, record payload integrity, transaction correctness, or application invariants.
- `RECOVERY_VALIDATED` does not imply `DATA_INTEGRITY_VALIDATED`; metadata-only investigations report `NOT_ASSESSED` for data integrity.
- Unknown producer outcomes remain `UNKNOWN`/unresolved.
- Unsupported/unavailable/partial metadata remains explicit; missing fields are never treated as empty/healthy.
- Auto-topic/group/record reads are forbidden; the Observer uses Admin API only.
- SQLite is single-host local storage without replication; database file encryption is delegated to host volume encryption; backups are plain SQLite files.
- Secure Kafka modes (`SSL`, `SASL_*`) are configuration-validated but lack real secured integration evidence in this change.
- Rack labels are not proof of independent failure domains; RG-03/RG-07/RG-09 remain BLOCKED.
- No automatic retention, disk-space alerting, metrics endpoint, or structured JSON-lines application log.
- Synthetic benchmark harness is not a real Kafka/Lab workload performance measurement.
- Hashes verify stored integrity, not source authenticity.
- OS filesystem ACLs are operator-enforced and not automatically configured.
