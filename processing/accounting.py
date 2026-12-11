"""ADR-004 D1: exactly one disposition per source row (SRI = file_version_id, row_number).

Dispositions: ACCEPTED (Silver observation), TYPED_REJECT (Silver quarantine) or PARSER_REJECT
(persisted [row_number, reason] in the publication bound). Count- or gap-only accounting is not
enough: a lost accepted row disguised as a reject balances the counts, so the audit re-parses the
frozen Bronze bytes and requires the exact Bronze reject set and reasons.
"""
from collections import Counter

from ingestion.parsers import RejectedRow
from ingestion.publisher.parsing import PARSERS


def bronze_dispositions(lines, dataset, version):
    """Re-derive (total, {row_number: reason}) from Bronze member lines, enumerated like both paths."""
    total, rejects = 0, {}
    for number, raw in enumerate(lines, 1):
        total = number
        result = PARSERS[dataset](raw, source_id=version, row_number=number)
        if isinstance(result, RejectedRow):
            rejects[number] = result.reason_code
    return total, rejects


def completion_violations(total, silver_rows, recorded, rejected_count):
    """Structural checks M06 can run without Bronze. silver_rows keeps multiplicity."""
    if recorded is None:
        return ['publication has no persisted parser-reject identities']
    violations = []
    rows = Counter(silver_rows)
    rejects = [n for n, _ in recorded]
    if any(c > 1 for c in rows.values()):
        violations.append('duplicate source row in Silver')
    if len(set(rejects)) != len(rejects):
        violations.append('duplicate persisted reject')
    if len(rejects) != rejected_count:
        violations.append('persisted rejects differ from the rejected count')
    if any(not 1 <= n <= total for n in list(rows) + rejects):
        violations.append('row number outside the source')
    if set(rows) & set(rejects):
        violations.append('row both in Silver and rejected')
    if len(set(rows)) + len(set(rejects)) != total or set(rows) | set(rejects) != set(range(1, total + 1)):
        violations.append('rows without exactly one disposition (missing or total mismatch)')
    return violations


def audit_source(lines, dataset, version, total, silver_rows, recorded):
    """Audit-time accounting: completion checks plus independent Bronze recount and re-derivation."""
    bronze_total, bronze_rejects = bronze_dispositions(lines, dataset, version)
    recorded = recorded or []
    violations = completion_violations(total, silver_rows, recorded, len(recorded))
    if bronze_total != total:
        violations.append(f'Bronze has {bronze_total} rows, publication claims {total}')
    persisted = {n: reason for n, reason in recorded}
    if persisted != bronze_rejects:
        missing = sorted(set(bronze_rejects) - set(persisted))[:10]
        foreign = sorted(set(persisted) - set(bronze_rejects))[:10]
        changed = sorted(n for n in set(persisted) & set(bronze_rejects) if persisted[n] != bronze_rejects[n])[:10]
        violations.append(f'persisted rejects are not the Bronze rejects (unrecorded {missing}, '
                          f'not re-derivable {foreign}, reason changed {changed})')
    return violations
