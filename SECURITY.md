# Security Policy

## Scope and prototype status

RecoveryGuard connects to Kafka clusters and stores operational evidence. Treat Kafka metadata, cluster identifiers, topic names, configuration values, investigation reports, and evidence databases as customer-sensitive information.

This repository is a research prototype under active development, not a production-ready security product. P11 establishes a minimum baseline, not a full security assessment.

## Reporting a vulnerability

Do not publish credentials, customer data, exploit details, or an unpatched vulnerability in a public issue. Use GitHub's private vulnerability reporting feature when enabled; otherwise contact maintainers privately before public disclosure.

Include the affected repository and commit, component and configuration, impact and prerequisites, safe reproduction steps, relevant redacted logs, and a suggested mitigation where known.

## Security design requirements

- Use least-privilege Kafka identities and grant only the metadata permissions required by the Observer.
- Keep credentials out of source control, command output, reports, evidence, and logs.
- Redact SASL JAAS, password, secret, token, keystore, truststore, and private-key configuration values before output.
- Keep evidence storage outside the monitored Kafka cluster.
- Restrict access to evidence databases, SQLite sidecar files, report directories, and exported reports.
- Preserve the Observer's read-only Admin API allowlist; automated tests reject unapproved Admin methods.
- Pin third-party GitHub Actions to full commit SHAs.
- Run dependency vulnerability, secret scanning, static analysis, and automated tests in CI.
- Treat evidence hashes as integrity checks, not source authentication.
- Do not expose local plaintext Lab listeners to untrusted networks.

## Evidence database and report access controls

Evidence databases and reports can contain cluster identifiers, broker addresses, topic names, topology, recovery timelines, and operational details. Treat them as confidential operational records.

- Store the SQLite database in a dedicated directory owned by the RecoveryGuard account. On POSIX systems, use directory permissions `0700` and database/report file permissions `0600` (owner read/write only). Apply equivalent restrictive ACLs on Windows.
- Restrict the parent directory as well as the database. SQLite may create `-wal` and `-shm` sidecar files; keep them in the same restricted directory and do not loosen their permissions.
- Store JSON reports in a dedicated owner-only report directory. Do not write reports to a public web root, shared temporary directory, source repository, or broadly shared network location.
- Limit access to the service account and explicitly authorized investigators. Do not grant access to all local users or general CI artifacts.
- Protect backups and exported copies with the same access policy. Remove temporary exports under the operator's retention policy.
- CI must use synthetic, secret-free fixtures; do not upload real cluster evidence as public workflow artifacts.

These are operator-enforced filesystem and account controls. The prototype does not automatically configure operating-system ACLs.

## Explicitly out of scope for P11

P11 does not add TLS/SASL support, encryption at rest, or audit logging (Level B). Operators must use deployment-controlled Kafka security settings and storage protections appropriate to their environment. Do not represent the prototype as providing those controls.

## Supported release status

RecoveryGuard is not currently declared production-ready. Security controls, supported deployment modes, and vulnerability response commitments must be reviewed before a production release.
