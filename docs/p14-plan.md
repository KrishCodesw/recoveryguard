# P14 — Level B plan

**Status:** In progress  
**Base:** Product `main` after P13 PR #42  
**Branch:** `p14/level-b-foundation`

## Objective

Build the production-readiness evidence in small, reviewable slices. P14 is the Level B workstream. It does not sign off Level A and does not make RecoveryGuard production-ready by itself.

## Entry conditions

- P13 Product/Lab integration PR #42 is merged.
- The feature-metadata change detector no longer treats epoch-only changes as semantic changes.
- The Observer remains read-only. New evidence must come from Kafka Admin APIs.
- No Level B requirement is complete without implementation or an approved operating procedure, tests, and retained CI evidence.

## Work order

| Slice | Scope | Definition of Done |
|---|---|---|
| P14.1 | Replica reassignment, replica lag/catch-up, and offline log-directory evidence | DOD-L130, DOD-L131, DOD-L132 |
| P14.2 | Secured Kafka access: TLS/SASL, least-privilege ACLs, secret injection and rotation | DOD-L181–L183 |
| P14.3 | Evidence lifecycle: migrations, locking, retention, export, backup/restore, interrupted writes and corruption | Section 9 requirements |
| P14.4 | Performance and scale limits with repeatable benchmarks | Section 8 requirements |
| P14.5 | Deployment, access control, audit, threat model, and supply-chain operations | Sections 7, 11, and 12 requirements |
| P14.6 | External infrastructure and advanced evidence: failure-domain mapping, broader observation gaps, transactions, and topology profiles | DOD-L137–L139, DOD-L156 |

## P14.1 acceptance rules

- Use read-only Kafka Admin APIs. Do not change replica assignments or broker state.
- Represent unsupported, unavailable, and failed collection separately. Do not convert unknown Kafka values into zero or empty success values.
- Persist evidence with explicit schema compatibility behaviour.
- Compare adjacent observations only when their source and scope are comparable.
- Add unit tests for collected, unsupported, unavailable, error, and unknown-value cases.
- Add a real Kafka integration test for each API path that the Lab can support.
- Keep recovery and data-integrity verdict semantics unchanged unless a separate approved design requires a change.
- Do not claim replica recovery from metadata alone. Report observed state and limits.

## Delivery rules

- One branch and one pull request per P14 slice.
- Do not push to `main`.
- Do not merge the pull request.
- Do not mark Definition of Done items complete until the required CI evidence is retained and reviewed.
- Keep Level A closeout in P15. Do not move open Level A requirements into Level B.

## Known boundaries

P14 is a production-readiness engineering workstream, not a production release approval. TLS/SASL tests, ACL tests, encryption, access control, audit, deployment, and operational controls need real test evidence. A local Docker profile cannot prove independent physical failure domains or external infrastructure behaviour.
