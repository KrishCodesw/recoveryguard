# Supported deployment model and operations

**Component:** RecoveryGuard Product  
**Deployment model decision:** Local Java 17 command-line application with local SQLite evidence storage.  
**Status:** Operating model and telemetry contract are defined and unit-tested. Clean-environment installation, upgrade/rollback, and alert integration have **not** been executed in retained CI or a production-like environment. Do not describe RecoveryGuard as a distributed Agent platform, service, or production-ready product.

## 1. Deployment model

The only supported deployment mode is a local Java 17 CLI invoked by an operator or scheduler on a host that has network access to Kafka Admin endpoints.

| Boundary | Decision |
|---|---|
| Runtime | Local JVM process; one CLI invocation per capture or lifecycle action |
| Long-running service | No. There is no daemon, HTTP service, queue consumer, or leader election |
| State | Local SQLite database file plus `-wal`/`-shm` sidecars; optional reports/exports/backups |
| Kafka access | Read-only Kafka Admin API through validated client properties; PLAINTEXT has real integration evidence, secured modes have configuration validation only until the secured integration profile runs |
| Secret injection | `env:` or `file:` indirection only; literal credential values are rejected |
| Identity/access | Operating-system account/file permissions are the authentication boundary; role policy (`VIEWER`/`OPERATOR`/`ADMIN`) gates lifecycle actions and writes audit events |
| Network exposure | No inbound listener. The process initiates outbound Kafka Admin connections only |
| Filesystem | Needs restrictive owner-only directory for database, reports, exports, backups; database encryption is delegated to host volume encryption |

### Container image decision

**Decision: no container image is provided in this release.**

Reasoning:

- The product is a short-lived local CLI, not a daemon; a container image adds image supply-chain, volume-ownership, secret-injection, and network-policy complexity without a runtime requirement.
- The security model depends on local OS identity, restrictive host filesystem permissions, and operator-supplied environment/file secret indirection. Those boundaries are already defined for a local CLI.
- DoD L259 permits a container image only after runtime and security model approval. The runtime is defined, but the repository has not approved image base-image lifecycle, registry, vulnerability scanning, signing, or container security policy, so no image is claimed or tested.
- Revisit this decision only with an approved container runtime/security design, reproducible image build, non-root user, read-only root filesystem, encrypted volume mount, secret injection test, and image scanning/signing evidence.

No `Dockerfile` or container deployment artifact is provided, and no container support is claimed.

## 2. Host prerequisites

- JDK 17 (verified with Eclipse Temurin 17 in prior CI) and Maven 3.9+ for building from source, or the shaded JAR.
- Outbound network access to Kafka bootstrap/controller/broker endpoints returned by metadata.
- A dedicated service-account directory for the database, reports, exports, and backups, readable/writable only by the service account and authorized operators (POSIX `0700` directories, `0600` files, or Windows equivalent ACLs).
- `jq` is not required at runtime; shell examples in docs use standard tools. Lab integration scripts require Bash, `jq`, and Docker, but that is Lab infrastructure, not the Product runtime.
- Kafka ACLs listed in [kafka-security.md](kafka-security.md); mutation permissions are never required.
- Enough free disk space for the database, WAL growth, report/export output, and backups; disk-full behavior is documented in [persistence-lifecycle.md](persistence-lifecycle.md).

## 3. Health checks

There is no HTTP readiness/liveness endpoint because there is no long-running service.

| Health aspect | Signal | Meaning / limitation |
|---|---|---|
| Process outcome | Exit code `0` validated, `10` failure, `20` inconclusive/not observed, `30` invalid input, `40` execution error | Non-zero is not always a crash; `10` is a valid evaluation with a proven violation; `20` means evidence was incomplete/not observed |
| Observer health | Report `observerHealth` and telemetry `observerHealth`: `HEALTHY` only when all poll attempts completed with complete sources and no gap findings; otherwise `DEGRADED` | `DEGRADED` is a capture-completeness signal, not a Kafka health verdict |
| Kafka health | Report `kafkaHealth` = `NOT_ASSESSED`; telemetry `kafkaHealth` = `NOT_ASSESSED` | Observer metadata does not prove broker or workload health |
| Capture completeness | `pollAttemptStatusCounts`, gaps list, telemetry `collection` and `gaps` | Missing/partial/failed polls remain visible and block positive claims |
| Storage health | Successful `verifyIntegrity`/`completeInvestigation`, `EvidenceLifecycleService.verifyExport`, SQLite `PRAGMA integrity_check` in backup/restore; telemetry `storage.healthy` and file bytes | Telemetry is written after capture/evaluation; an early storage failure returns exit `40` without a telemetry file |
| Evidence security | Stored hashes, append-only triggers, audit events | Hashes detect modification but do not authenticate the source |

For a one-shot capture, liveness is the process still running before its configured deadline; readiness is not applicable. Use an external scheduler/job monitor for process supervision, exit-code capture, and alerting.

## 4. Structured telemetry

The version 5 report schema is unchanged. Supply `--metrics <path>` on `RecoveryCaptureMain` to write a separate JSON telemetry document (schema version `1`) for the completed capture or stored-evidence evaluation.

Fields:

- `schemaVersion` (`1`), `productVersion`, `captureId`, `investigationId`, `clusterId`, `status`, `generatedAt`;
- `observerHealth` (`HEALTHY`/`DEGRADED`) and `kafkaHealth` (`NOT_ASSESSED`);
- `collection`: `pollAttemptCount`, `totalCollectionDurationMs`, `maxPollDurationMs`, `pollDurationMs` (count/min/p50/p95/p99/max/mean), `pollStatusCounts`, `sourceStatusCounts` per source/status, `nonCompleteSources`;
- `gaps`: `count` and `typeCounts`;
- `storage`: `healthy` boolean and `databaseFileBytes` (database plus `-wal`/`-shm` when present);
- `verdict`: `recoveryVerdict`, `dataIntegrityVerdict`, `checkOutcomeCounts` by `Outcome`;
- `limitations` describing local-only telemetry scope.

The telemetry writer is covered by `RecoveryCaptureMainTest.writesStructuredOperationalTelemetrySeparatelyFromReportSchema`.

### Process logs

The CLI writes human-readable diagnostics and summaries to stderr and machine output to stdout/file. Kafka client library logs use SLF4J Simple (`slf4j-simple`) and must not include resolved secrets; secret indirection and redaction are covered in [kafka-security.md](kafka-security.md). A stable JSON-lines application log format is **not** implemented; use exit codes, report JSON, telemetry JSON, and host job logs for monitoring. Redact or restrict access to logs because error text may include cluster identifiers and topic names; sensitive configuration values are redacted before output.

## 5. Alerting

Alerts supplement, and never replace, operational monitoring and evidence review. Never alert on a positive verdict as a substitute for Kafka health monitoring.

Suggested alert signals and response:

| Signal | Suggested trigger | Response |
|---|---|---|
| Capture execution failure | Exit code `40` from capture/evaluation | Check stderr logs, database permissions/disk space, report/metrics path; preserve database sidecars; follow incident runbook |
| Invalid configuration/access | Exit code `30` mentioning config/access/authorization | Verify secret indirection variables/files, ACLs, role; do not echo secret values; inspect audit events |
| Evidence integrity failure | Exit `30`/`40` with hash/integrity failure, or backup/restore verification failure | Stop new captures, preserve files, restore verified backup, record incident |
| Capture health degraded | Telemetry `observerHealth=DEGRADED`, failed/partial poll counts > 0, or non-empty `gaps` | Inspect failed sources/authorization/timeouts; do not treat as positive recovery evidence |
| Storage capacity | Volume free space below operator policy (for example <20% or <2 GiB) | Run audited retention cleanup only within policy; expand or move storage; take/verify backup |
| Backup stale/failing | Scheduled backup missing, older than policy, or `restore` verification test fails | Investigate storage/permissions; create a fresh verified backup; do not delete source evidence |
| Export transfer verification failure | `verify-export` fails after transfer | Quarantine export, re-export from verified database, investigate transfer/storage |
| Repeated authorization denials | Audit `AUTHORIZATION_DENIED` or Kafka `AuthorizationException` spike | Review role/ACL configuration; verify no over-privileged change was made |
| Unexpected deletion | Audit `DELETE` or cleanup count differs from approved retention run | Escalate as security incident; restore backup if needed and preserve audit events |

Alert thresholds are operator policy; the product does not include a Prometheus endpoint or alert manager integration.

## 6. Limitations

- Telemetry is per-invocation only; there is no built-in aggregator or metrics endpoint.
- No service health endpoint exists; process exit and capture completeness are the health signals.
- Structured host/job logs depend on the scheduler or host; the application does not emit JSON-lines logs.
- Clean-environment install/upgrade/rollback and alerting were not executed in retained CI.
- Host volume encryption is operator-supplied and not verified by repository tests.
- See [runbooks.md](runbooks.md) for exact procedures.
