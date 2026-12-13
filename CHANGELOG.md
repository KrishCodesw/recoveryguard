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
