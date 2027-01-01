# Operating runbooks

**Scope:** RecoveryGuard Product local CLI installation, upgrade, rollback, uninstall, backup, restore, retention, and incident response.  
**Status:** Procedures are defined and match implemented commands/tests. A clean-environment install/upgrade/rollback exercise has not been retained in CI; treat these as operator procedures requiring validation on the target host before production reliance.

Run all commands from the Product repository root unless stated otherwise. Replace paths, UUIDs, and version strings. Never paste secrets into command arguments; use `env:`/`file:` indirection.

## 1. Install

1. Verify prerequisites: JDK 17, Maven 3.9+ (if building), outbound Kafka endpoint access.
2. Create a dedicated owner-only directory:

   ```bash
   install -d -m 0700 /opt/recoveryguard /var/lib/recoveryguard /var/log/recoveryguard
   ```

   On Windows, restrict NTFS ACLs to the service account and authorized operators to the equivalent of `0700`/`0600`.
3. Build or obtain the release artifact and verify checksum (see [release-policy.md](release-policy.md)):

   ```bash
   mvn --batch-mode --no-transfer-progress clean verify
   cp target/recoveryguard-0.1.0-SNAPSHOT.jar /opt/recoveryguard/recoveryguard-0.1.0-SNAPSHOT.jar
   sha256sum /opt/recoveryguard/recoveryguard-0.1.0-SNAPSHOT.jar
   ```
4. Smoke test without Kafka:

   ```bash
   java -jar /opt/recoveryguard/recoveryguard-0.1.0-SNAPSHOT.jar --help
   ```
5. Prepare a placeholder client properties file using secret indirection (see [kafka-security.md](kafka-security.md)); do not store literal credentials.
6. Run a bounded capture against a non-production/approved Kafka cluster:

   ```bash
   java -jar /opt/recoveryguard/recoveryguard-0.1.0-SNAPSHOT.jar \
     --bootstrap-server <bootstrap-host:port> \
     --observations 5 --interval-ms 1000 --timeout-ms 10000 --deadline-ms 120000 \
     --database /var/lib/recoveryguard/evidence.db \
     --report /var/lib/recoveryguard/reports/install-smoke.json \
     --metrics /var/lib/recoveryguard/reports/install-smoke-metrics.json
   ```
7. Confirm the report, telemetry, database, and audit log were written with restrictive permissions; verify audit via `EvidenceLifecycleMain audit --database ... --role VIEWER`.

## 2. Upgrade

1. Announce a capture window; stop scheduled captures so no capture is writing the database.
2. Take and verify a backup using the current installed version:

   ```bash
   java -jar /opt/recoveryguard/recoveryguard-<old-version>.jar \
     --help >/dev/null
   java -cp /opt/recoveryguard/recoveryguard-<old-version>.jar \
     com.recoveryguard.observer.EvidenceLifecycleMain backup \
     --database /var/lib/recoveryguard/evidence.db \
     --output /var/lib/recoveryguard/backups/pre-upgrade-<timestamp>.db \
     --role OPERATOR --actor <operator>
   ```
3. Record the current JAR checksum and version; keep the old JAR for rollback.
4. Install the new JAR atomically:

   ```bash
   cp target/recoveryguard-<new-version>.jar /opt/recoveryguard/recoveryguard-<new-version>.jar
   sha256sum /opt/recoveryguard/recoveryguard-<new-version>.jar
   ln -sfn /opt/recoveryguard/recoveryguard-<new-version>.jar /opt/recoveryguard/recoveryguard.jar
   ```
5. Start a small capture/evaluation. `SQLiteEvidenceStore.initialize()` runs forward-only migrations in one transaction and rejects unsupported schema versions. Migration policy and rollback behavior are in [persistence-lifecycle.md](persistence-lifecycle.md).
6. Verify the generated report, telemetry, and `audit` output. If migration fails, the transaction rolls back; do not edit schema rows manually.

## 3. Rollback

Schema migrations are forward-only; the new build may migrate the database. To return to an older build, restore the pre-upgrade backup, do not open the migrated database with the older build.

1. Stop captures.
2. Point the symlink back to the old JAR:

   ```bash
   ln -sfn /opt/recoveryguard/recoveryguard-<old-version>.jar /opt/recoveryguard/recoveryguard.jar
   ```
3. Restore the pre-upgrade backup into a new file, verify it, then move it into place during a stopped-capture window:

   ```bash
   java -cp /opt/recoveryguard/recoveryguard-<old-version>.jar \
     com.recoveryguard.observer.EvidenceLifecycleMain restore \
     --database /var/lib/recoveryguard/evidence.db \
     --input /var/lib/recoveryguard/backups/pre-upgrade-<timestamp>.db \
     --role ADMIN --actor <operator>
   ```
4. Run a smoke evaluation; record the rollback reason and the backup used.

## 4. Uninstall

1. Export any investigations required by retention policy and verify exports:

   ```bash
   java -cp /opt/recoveryguard/recoveryguard.jar \
     com.recoveryguard.observer.EvidenceLifecycleMain export \
     --database /var/lib/recoveryguard/evidence.db \
     --investigation <uuid> --output /secure/path/export.json \
     --role OPERATOR --actor <operator>
   java -cp /opt/recoveryguard/recoveryguard.jar \
     com.recoveryguard.observer.EvidenceLifecycleMain verify-export \
     --input /secure/path/export.json --role VIEWER
   ```
2. Remove scheduled jobs and symlink; then remove JARs only after confirmation.
3. Do **not** delete the database, `-wal`/`-shm`, backups, exports, reports, or audit history without an approved retention decision. Deletion/cleanup is role-gated and audited.
4. If secure removal is required, follow host storage sanitization policy (SQLite free pages, filesystem snapshots, and backups may retain data).

## 5. Backup and restore

- Schedule backups according to retention policy, for example daily and before every upgrade/migration. Use `EvidenceLifecycleMain backup`; it uses SQLite `VACUUM INTO` for a consistent online snapshot and verifies `PRAGMA integrity_check`.
- Store backups on encrypted storage with restrictive access controls, separate from the encrypted-export key. Backups are plain SQLite files, not encrypted by RecoveryGuard.
- Periodically run a restore test into a temporary path and verify an investigation's hashes:

  ```bash
  java -cp /opt/recoveryguard/recoveryguard.jar \
    com.recoveryguard.observer.EvidenceLifecycleMain backup \
    --database /var/lib/recoveryguard/evidence.db \
    --output /var/lib/recoveryguard/backups/scheduled-<date>.db \
    --role OPERATOR --actor <operator>
  java -cp /opt/recoveryguard/recoveryguard.jar \
    com.recoveryguard.observer.EvidenceLifecycleMain restore \
    --database /var/lib/recoveryguard/restore-test/restored.db \
    --input /var/lib/recoveryguard/backups/scheduled-<date>.db \
    --role ADMIN --actor <operator>
  java -cp /opt/recoveryguard/recoveryguard.jar \
    com.recoveryguard.observer.EvidenceLifecycleMain audit \
    --database /var/lib/recoveryguard/restore-test/restored.db --role VIEWER
  ```
- A corrupt backup is rejected and must not replace a working database. Restore writes through a temporary file and removes stale sidecars when replacing an existing target.
- Restoring replaces the target file; stop captures first. Preserve the pre-restore file for incident review.

## 6. Retention and cleanup

- `cleanup` deletes only completed investigations older than the policy age beyond retained count; `IN_PROGRESS` investigations and held IDs are retained and reported. Audit events are retained independently.
- Put legal/incident holds on investigation IDs before running cleanup until resolution.
- Exports and backups are outside SQLite cleanup; delete them under a separate documented retention schedule.
- Disk-full behavior: writes fail closed and roll back; there is no automatic deletion. Monitor free space and run approved cleanup before exhaustion.

## 7. Incident response

### 7.1 Failure detection and triage

1. Capture the exit code, stderr, report/telemetry paths, host time, and operator action. Do not include secrets or full config in tickets.
2. Classify:
   - **Execution/storage failure (40):** permissions, disk full, unreadable config, database corruption.
   - **Invalid input/access (30):** argument error, role denial, secret indirection missing, unsupported schema, invalid evidence.
   - **Degraded observation (report/telemetry DEGRADED, gaps):** failed/partial sources, missing polls, stale/conflicting samples. Evidence remains unusable for positive claims; do not waive it.
   - **Proven violation (10):** valid evaluation found a declared failure; follow the declared validation contract, do not "fix" evidence.
   - **Inconclusive/not observed (20):** incomplete evidence or no required transition observed.
3. Check audit events:

   ```bash
   java -cp /opt/recoveryguard/recoveryguard.jar \
     com.recoveryguard.observer.EvidenceLifecycleMain audit \
     --database /var/lib/recoveryguard/evidence.db --role VIEWER
   ```

### 7.2 Evidence preservation

- Stop scheduled captures; do not delete or edit the database, sidecars, reports, telemetry, exports, backups, or host logs.
- Make a verified backup of the current database before remediation and record its SHA-256 checksum outside the file.
- For suspected tampering, preserve the host/volume to the extent possible and compare stored evidence hashes; remember hashes are tamper-evident, not source authentication.

### 7.3 Recovery

- Storage/permissions: correct issue, restore latest verified backup if data is corrupted, then re-run capture. Do not reuse an interrupted investigation as complete; interrupted investigations are marked `INTERRUPTED` and remain incomplete.
- Secret failure/rotation: update environment variable or secret file, restart invocation with new value; verify no secret appears in logs or diagnostics. Do not hot-edit a running process.
- Kafka connectivity/authorization: inspect failed source detail (e.g., `AuthorizationException`, timeout); restore least-privilege ACL/network; do not broaden to mutation permissions.
- Evidence bundle mismatch: use the exact Lab run ID/cluster/topic scope; never edit hashes to force acceptance.

### 7.4 Escalation and post-incident review

- Escalate suspected credential exposure, unauthorized deletion/access, evidence tampering, or schema/data corruption to the repository owner/security contact in [vulnerability-policy.md](vulnerability-policy.md); rotate any exposed credentials immediately.
- Record timeline, affected investigations, commands run, backup/restore verification, root cause, and corrective actions.
- Review whether alert thresholds, retention policy, secret rotation cadence, or runbooks need updates. Record follow-up owners and dates.

## 8. Limitations

- No automatic alerting, supervision, or backup scheduler is implemented; use the host scheduler and monitor.
- Backup/restore preserves evidence but is not a distributed high-availability solution.
- Restore replaces the target file; concurrent writers must be stopped.
- Exact POSIX/Windows permission commands depend on target host; verify with the OS security team.
