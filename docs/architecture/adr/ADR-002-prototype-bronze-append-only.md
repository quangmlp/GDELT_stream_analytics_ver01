# ADR-002: Application append-only Bronze for the coursework prototype

- Status: **Accepted; superseded for new deployments** by [ADR-005](ADR-005-bronze-on-gcs.md), which was accepted
  through [ADR-008](ADR-008-continuous-slot-incremental-spark.md) on 2026-12-11.
  - It still governs legacy SeaweedFS Bronze (attempt 8 and earlier).
  - SeaweedFS is not part of the B′ target storage. It is retired after GCS Iceberg qualification (ADR-008 A15/A16).
- Date: 2026-11-21.
- Decision owner: project owner/user.
- Approval evidence: the owner explicitly instructed to keep SeaweedFS, generate unique keys, prevent normal pipeline overwrites, and document an application append-only convention rather than storage-enforced immutability. The owner excluded retention, Object Lock, versioning and anti-deletion policies and directed continuation to M04c/M05, with M06 out of scope.

## Context

The recovered `6bcf617` baseline writes original ZIPs, source manifests and batch manifests through ordinary S3. SeaweedFS 4.53 supports useful conditional requests, but its tested policy behavior did not enforce the former strict create-only boundary. The historical containment policy blocks BRONZE PUT entirely.

## Decision

Keep the existing SeaweedFS deployment, PostgreSQL control/JDBC catalog and Spark/Iceberg architecture. Supersede only ADR-001's storage-enforced Bronze expectation for this prototype:

- Retain original archive bytes and SHA-256/length/ZIP validation.
- Retain content-addressed archive keys, source-version manifest keys and unique batch IDs. Retries reuse their original keys and frozen manifest bytes.
- Before PUT, verify whether the key contains the expected bytes. Reuse matching objects without PUT; reject conflicts and read failures. Verify new objects before registration. Retain `If-None-Match: *` as an additional supported accidental-write guard, without claiming credentials cannot bypass it.
- Existing PostgreSQL acquisition/batch locks serialize normal writers for their logical keys. Direct callers must obey the same single-writer convention. GET-before-PUT is not atomic authorization.
- Use BRONZE credentials for acquisition/publication and OWNER credentials for managed Spark archive reads and curated FileIO. No automatic ADMIN upload fallback.
- Remove only the known deny-only containment policy, after exact readback comparison and backup, enabling the existing identity's bucket-scoped Write grant. Do not install replacement retention/anti-deletion policies or change identities.

## Consequences and limits

Bronze is **application-level append-only**, not storage-enforced immutable. A credential holder or administrator can modify/delete objects outside the application convention. No WORM, protected recovery-copy, versioning, multi-zone durability or production-security claim follows. Local persistence is unchanged. Keep provenance/checksum checks and ordinary backup practices; do not silently skip corrupt or missing data.

Historical C06 remains FAIL / INCOMPLETE, not a prototype gate. Its destructive denial probes are disabled. Practical acceptance covers new writes, readback, matching retry without PUT, conflict rejection, registration ordering, uncertain outcomes and downstream archive access. These tests do not relabel C06 as PASS.

Batch artifact bindings, source identities, Kafka delivery semantics, canonical ownership, per-table Iceberg transactions and accepted-head requirements are unchanged. M04c and M05 follow M04b practical acceptance; M06 remains excluded.

## Alternatives

Deny-all containment prevents the chosen workflow. A storage fork, replacement backend, extra environment or production-capability abstraction adds work outside the approved prototype objective. These alternatives are not pursued.
