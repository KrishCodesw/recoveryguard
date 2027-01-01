# Secure Kafka connection

**Scope:** TLS and SASL configuration, secret injection and rotation, least-privilege Admin API permissions, denial behaviour.  
**Status:** Configuration loading, secret indirection, validation, and denial handling are implemented and unit-tested. A real secured Kafka profile integration test (TLS and each claimed SASL mode against Kafka) is **NOT YET RUN** and remains required before DoD L181/L182/L183 can close.

## 1. Client configuration

Pass a properties file with `--client-config <path>`. The explicit `--bootstrap-server` flag always overrides `bootstrap.servers` from the file. `--timeout-ms` drives per-request Admin timeouts.

Supported `security.protocol` values for configuration validation:

- `PLAINTEXT`
- `SSL`
- `SASL_PLAINTEXT`
- `SASL_SSL`

Supported `sasl.mechanism` values for configuration validation:

- `PLAIN`
- `SCRAM-SHA-256`
- `SCRAM-SHA-512`

Only `PLAINTEXT` has real Kafka integration evidence today. The other modes are accepted by configuration validation but are **not** claimed as tested support in [compatibility.md](compatibility.md) until the secured integration profile runs and its CI link is recorded.

Validation rejects:

- unknown protocols or mechanisms;
- `sasl.*` or `ssl.*` properties combined with an incompatible protocol;
- SASL protocols without `sasl.mechanism` or `sasl.jaas.config`;
- literal credential values for sensitive keys;
- missing environment variables or unreadable/empty secret files.

## 2. Secret injection

Sensitive Kafka property values must use indirection:

- `env:VARIABLE_NAME` reads the secret from the process environment.
- `file:/absolute/or/relative/path` reads the first line from a file (restrict permissions).

Sensitive keys include `sasl.jaas.config`, `sasl.oauthbearer.config`, `ssl.keystore.key`, and any key ending in `.password`, `.passwd`, `.secret`, or `.token`.

Rules:

- Secrets are never accepted as literal values in the properties file, command-line arguments, source, tests, reports, or logs.
- Error messages name only the property key or environment variable, never the secret value.
- The resolved configuration is not printed or persisted.
- `docs/samples/config/example-client.properties` contains placeholders only.

## 3. Rotation behaviour

- Configuration is resolved at process start for each CLI invocation. To rotate a secret, update the environment variable value or secret file content, then start a new capture/command. There is no long-lived process holding a secret between invocations.
- A process does not hot-reload credentials over an established Admin client. Finish or bound the current capture (deadlines and observation caps limit its lifetime), then restart with the new value.
- Rotation is safe when the old credential remains valid until the current capture exits. If the old credential is revoked first, active Admin requests fail safely as authentication/authorization errors and the poll records failed sources; the capture does not loop forever.
- Rollback is restoring the previous secret value and restarting. There is no secret state written by RecoveryGuard.
- If a secret file is replaced, replace it atomically and keep restrictive permissions.
- Unit test `KafkaClientPropertiesTest.rotationReloadsNewSecretMaterialWithoutChangingConfigurationShape` verifies a fresh load picks up the new secret material and does not retain the old value.
- A real broker-credential rotation test remains part of the pending secured integration profile.

## 4. Least-privilege Admin API permission matrix

The ACL entries below are the intended least-privilege Kafka ACLs for the read-only Observer. They are **not yet verified against a real secured Kafka cluster**. Kafka ACL names and required operations depend on the Kafka version and authorization setup; review on the target distribution before use.

| Observer Admin API | Kafka operation(s) | Resource pattern | Purpose / notes |
|---|---|---|---|
| `describeCluster` | `DESCRIBE` on Cluster | Cluster `kafka-cluster` | Cluster ID, controller, broker list (includes `describeLogDirs` broker targeting) |
| `listTopics` | `DESCRIBE` on Topic | Literal or prefixed topics under observation | Topic names |
| `describeTopics` | `DESCRIBE` on Topic | Topics under observation | Partition leaders, replicas, ISR, ELR fields |
| `describeConfigs` | `DESCRIBE` on Topic (or Cluster for broker config if requested) | Inspector CLI topic config only; capture does not call it | Topic configs; sensitive values redacted before output |
| `describeFeatures` | `DESCRIBE` on Cluster | Cluster `kafka-cluster` | Broker supported and finalized feature ranges |
| `describeMetadataQuorum` | `DESCRIBE` on Cluster | Cluster `kafka-cluster` | KRaft quorum leader, voters, observers, HWM/lag |
| `listPartitionReassignments` | `DESCRIBE` on Topic; `DESCRIBE` on Cluster for broader visibility | Intended `CLUSTER_ACTION`/`ALTER` must **not** be required; operator verifies exact API authorization on target Kafka | In-progress reassignment state. If denied, evidence is explicit `ERROR` and source `FAILED`; capture continues |
| `describeLogDirs` | `DESCRIBE` on Cluster and/or `DESCRIBE` on Topic (Kafka checks broker `CLUSTER_ACTION` only for `describeLogDirs` in some versions; verify on target) | Broker-specific API. On target Kafka, `describeLogDirs` may require `DESCRIBE` on Cluster; mutation permission (`ALTER`) is never needed nor requested | Log directories, offline state, replica size and offset lag |
| `close` | none | none | Local client shutdown |

Explicit non-permissions: the Observer never needs or uses `CREATE`, `DELETE`, `ALTER`, `ALTER_CONFIGS`, `WRITE`, `READ`, `IDEMPOTENT_WRITE`, or group permissions. The boundary test `ObserverAdminReadOnlyBoundaryTest` rejects Admin methods outside this allowlist.

### Denial behaviour

- Authorization failures are not retried. The collector records `AuthorizationException` in source detail and marks the affected source failed or the operational evidence `ERROR`/`PARTIAL`.
- Existing Level A tests cover authorization failure without endless retries for collection sources. `OperationalMetadataCollectorTest.reassignmentAuthorizationFailureIsErrorNotUnavailable` and `deniedLogDirectoryAccessFailsWithoutRetryingAsPartial` cover the new operational sources.
- A denied operational metadata source does not abort the whole capture if other sources succeed; the snapshot records the partial/error state explicitly. It is never converted to empty or healthy.

## 5. Pending real secured profile

Before DoD L181–L183 can be marked complete, an integration profile must run against real Kafka with:

- test-only certificates and credentials (no production secrets);
- certificate validation: valid chain, untrusted/invalid certificate, expired certificate;
- each claimed SASL mode: valid credentials, invalid credentials, missing ACL;
- secret injection via environment/file and a rotation test without exposing values;
- confirmation that each Admin API succeeds with minimum permission and fails safely when permission is removed;
- a secret scan of source and artifacts (existing Security minimum workflow scans repository history and working tree with Gitleaks; a separate built-artifact secret scanner is not yet configured and remains a gap).

This profile is not included in PR 1 and has not been run. The blocker is recorded here and in [status.md](status.md).
