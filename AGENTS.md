# RecoveryGuard engineering instructions

## Purpose

RecoveryGuard is a read-only Kafka recovery-assurance research prototype. It observes Kafka metadata, preserves evidence, and evaluates only claims supported by that evidence. It must not claim that recovery preserved records unless independent record-integrity evidence proves that result.

The Product and Lab are separate repositories. Product code must not import or depend on Lab code. Lab ground truth must not use Product verdicts.

## Hard rules

1. Use one short-lived branch and one pull request for each milestone.
2. Never push directly to `main`. Never merge a pull request.
3. Keep each pull request small and focused. CI must pass before the milestone is ready.
4. Do not tick a Definition of Done item without implementation, tests, documentation, and a retained CI workflow-run link.
5. Do not weaken assertions. Do not report a simulation as a real failure-domain test.
6. Do not convert unknown outcomes into pass or fail outcomes.
7. Keep the Observer read-only. Do not consume records, join consumer groups, commit offsets, produce records, change Kafka configuration or assignments, or trigger recovery.
8. Keep verdict selection in the pure, deterministic `VerdictEngine`. Advisory checks must not change verdicts.
9. Record unsupported or unavailable data as unavailable. Do not treat it as empty or healthy.
10. Do not commit secrets, broker data, run output, or generated evidence.
11. If a requirement cannot be met, mark it BLOCKED with the reason. Do not use a workaround that weakens the requirement.

## Build and test

Requirements: Java 17 and Maven.

Run the full Product build and test suite:

```bash
mvn --batch-mode --no-transfer-progress clean verify
```

Run unit tests:

```bash
mvn --batch-mode --no-transfer-progress test
```

Check the Product Lab-integration script syntax:

```bash
bash -n scripts/verify-lab-observer.sh
```

The Lab-backed integration test runs in the GitHub Actions workflow `.github/workflows/observer-integration.yml`. It checks out a pinned Lab commit. Do not replace that pin with an unreviewed moving branch.

## Repository map

- `src/main/java/com/recoveryguard/observer`: Kafka Admin API collection and command entry points.
- `src/main/java/com/recoveryguard/evidence`: immutable metadata evidence, change detection, and timeline reconstruction.
- `src/main/java/com/recoveryguard/persistence`: SQLite evidence storage and JSON encoding.
- `src/main/java/com/recoveryguard/engine`: check evaluation, record-integrity evaluation, and verdict selection.
- `src/test/java`: JUnit 5 tests for the Product packages.
- `docs/definition-of-done.md`: authoritative completion checklist and current audit baseline.
- `docs/status.md`: every unchecked Definition of Done requirement, its status, reason, owner, and closing milestone.
- `docs/contributing.md`: contribution and review rules.
- `.github/workflows/ci.yml`: Java 17 Maven CI.
- `.github/workflows/observer-integration.yml`: Product integration test against a pinned Lab revision.
- `scripts/verify-lab-observer.sh`: integration runner.

## Pull request workflow

1. Read this file, Section 14 of `docs/definition-of-done.md`, and the files named by the milestone.
2. Verify the current implementation and relevant CI runs. Report incorrect status claims before editing.
3. Create one branch for the milestone from current `main`.
4. Make only the milestone changes. Add or update tests and documentation when required.
5. Run the required local checks. Do not claim a check passed unless it ran.
6. Open one pull request to `main` with the title format `P<number>: <summary>`.
7. The description must state changes, Definition of Done items touched, tests added, CI run links, known limitations, and work deliberately not done.
8. Wait for CI. Do not merge. Stop after the pull request is ready for review.

## Completion authority

Use `docs/definition-of-done.md` as the only completion checklist. Do not use README claims, informal status messages, or green workflow status alone as proof that a scenario is accepted.
