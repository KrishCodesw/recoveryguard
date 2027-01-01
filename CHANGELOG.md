# Changelog — RecoveryGuard Product

All notable changes to the RecoveryGuard Product repository are documented in this file.

## [0.1.0-SNAPSHOT] — Unreleased

### Added
- Shaded runnable Product JAR (`recoveryguard-${project.version}.jar`) with `Main-Class` manifest entry, built by `maven-shade-plugin` at the `package` phase.
- CI smoke test: builds the shaded JAR and runs `java -jar ... --help` asserting exit code 0.
- `docs/packaging.md`: prerequisites, exact build and capture commands, exit codes, and how to reproduce sample report and evidence bundle from a real Lab run.
- `docs/samples/config/example-client.properties`: placeholder-only Kafka client configuration with no secrets.
- `docs/topology.md`: supported local topology (3-node Kafka 4.4.0 combined KRaft) and explicit limits.
- `CHANGELOG.md`: this changelog.
- `LICENSE`: Apache License 2.0.

- `ObserverBenchmarkMain` synthetic benchmark harness (`--profile small|medium|stress`, raw + summary JSON/Markdown with p50/p95/p99, concurrency levels, host/JVM metadata) and `docs/performance.md`; synthetic results are explicitly not real Kafka/Lab workload measurements.
- `CaptureTelemetry` version 1 separate operational telemetry contract written by `RecoveryCaptureMain --metrics <path>` (collection duration percentiles, poll/source status counts, gaps, storage bytes, observer health, verdict outcomes); report schema v5 is unchanged.
- `docs/operations.md`, `docs/runbooks.md`, `docs/release-policy.md`, `docs/support-policy.md`, `docs/blockers.md`: deployment model (local CLI; no container image), install/upgrade/rollback/uninstall, health/logs/metrics/alerting, backup/restore/retention/incident runbooks, compatibility support matrix, public API boundary, semantic versioning, SBOM/checksums/provenance/release process, and topology/blocker records.
- `scripts/generate-sbom.sh` (CycloneDX 1.5 JSON for runtime dependencies with fail-closed license allowlist), `scripts/generate-release.sh` (release candidate with SBOM, SHA256SUMS, provenance), and `.github/workflows/benchmark.yml` and `.github/workflows/release.yml`.
- Failure-domain contract (`FailureDomainMapping`, `FailureDomainAssessment`) requiring externally verified mapping; Kafka rack labels alone never verify failure domains.
- Transaction evidence contract (`TransactionEvidenceContract`) distinguishing COMMITTED/ABORTED/PENDING/UNKNOWN states; contract only, not collected by Observer.
- Observation-gap analyzer source-level findings (`SOURCE_FAILURE`, `SOURCE_PARTIAL`, `SOURCE_UNAVAILABLE`) with tests.
- `docs/performance.md`, `docs/operations.md`, `docs/runbooks.md`, `docs/release-policy.md`, `docs/support-policy.md`, `docs/blockers.md`.

### Changed
- CI (`ci.yml`) now packages the shaded JAR and runs the `--help` smoke test in addition to `mvn clean verify`.

### Removed
- None.

### Deprecated
- None.

### Fixed
- None.

### Security
- No secrets committed; example configuration uses placeholder values only.
- Evidence hashes are stored-evidence integrity checks, not source authentication.
