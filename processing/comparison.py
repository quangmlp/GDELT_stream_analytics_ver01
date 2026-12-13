"""Approved numeric tolerance and explicitly declared operational exclusions."""
ATOL=1e-10
RTOL=1e-9
TOLERANCE_STATUS='approved by owner in Phase 3 implementation conversation, 2026-11-22'
# B' equivalence profile, owner-approved 2026-12-12: ATOL 1e-10, RTOL 1e-12. Threshold and
# near-zero boundary cases are reported separately, not failed on their own.
B_PRIME_ATOL=1e-10
B_PRIME_RTOL=1e-12
GOLD_EXCLUSIONS={'generation_id':'execution-specific immutable generation identity'}
SILVER_EXCLUSIONS={}  # Shared frozen batch timestamp makes even ingested_at comparable.


def compare(actual,expected,excluded=None):
    """Full multiset equality with tolerant float matching, preserving null and multiplicity."""
    import math
    from collections import defaultdict
    from storage.local import dumps
    excluded=excluded or {}
    if actual.schema!=expected.schema:raise AssertionError('Comparison schemas differ')
    columns=[f for f in actual.schema.fields if f.name not in excluded]
    floats=[f.name for f in columns if f.dataType.typeName() in ('double','float')]
    exact=[f.name for f in columns if f.name not in floats]
    # Validation only: retain bounded result groups, never raw input on the compute driver.
    def groups(frame):
        result=defaultdict(list)
        for row in frame.select(*[f.name for f in columns]).toLocalIterator():
            value=row.asDict();result[dumps({k:value[k] for k in exact})].append([value[k] for k in floats])
        return result
    left,right=groups(actual),groups(expected)
    if left.keys()!=right.keys():raise AssertionError('Exact fields/dimensions differ')
    def equal(a,b):
        return all((x is None and y is None) or (x is not None and y is not None and
                   math.isfinite(x) and math.isfinite(y) and abs(x-y)<=ATOL+RTOL*abs(y)) for x,y in zip(a,b))
    for key,values in left.items():
        remaining=list(right[key])
        for value in values:
            match=next((n for n,other in enumerate(remaining) if equal(value,other)),None)
            if match is None:raise AssertionError('Float/multiplicity mismatch for '+key[:200])
            remaining.pop(match)
        if remaining:raise AssertionError('Missing reference rows')
    return {'rows':sum(map(len,left.values())),'atol':ATOL,'rtol':RTOL,'excluded':excluded}


def compare_all(actual,expected,excluded=None,limit=20,atol=ATOL,rtol=RTOL):
    """ADR-004 V6: the same tolerant multiset comparison as compare(), but report EVERY difference.

    Returns result PASS/FAIL, row counts, mismatch_count = unmatched actual rows + unmatched expected
    rows, and up to `limit` example mismatches. Never stops at the first difference."""
    import math
    from collections import defaultdict
    from storage.local import dumps
    excluded=excluded or {}
    base={'atol':atol,'rtol':rtol,'excluded':excluded}
    if actual.schema!=expected.schema:
        return {**base,'result':'FAIL','mismatch_count':None,'mismatches':['schemas differ'],'rows':None}
    columns=[f for f in actual.schema.fields if f.name not in excluded]
    floats=[f.name for f in columns if f.dataType.typeName() in ('double','float')]
    exact=[f.name for f in columns if f.name not in floats]
    def groups(frame):
        result=defaultdict(list)
        for row in frame.select(*[f.name for f in columns]).toLocalIterator():
            value=row.asDict();result[dumps({k:value[k] for k in exact})].append([value[k] for k in floats])
        return result
    def equal(a,b):
        return all((x is None and y is None) or (x is not None and y is not None and
                   math.isfinite(x) and math.isfinite(y) and abs(x-y)<=atol+rtol*abs(y)) for x,y in zip(a,b))
    left,right=groups(actual),groups(expected);mismatches=[];count=0
    for key in sorted(set(left)|set(right)):
        remaining=list(right.get(key,[]));unmatched=[]
        for value in left.get(key,[]):
            match=next((n for n,other in enumerate(remaining) if equal(value,other)),None)
            if match is None:unmatched.append(value)
            else:remaining.pop(match)
        for side,values in (('actual-only',unmatched),('expected-only',remaining)):
            count+=len(values)
            for value in values:
                if len(mismatches)<limit:mismatches.append({'side':side,'exact':key[:300],'floats':value})
    return {**base,'result':'PASS' if count==0 else 'FAIL','rows':sum(map(len,left.values())),
            'expected_rows':sum(map(len,right.values())),'mismatch_count':count,'mismatches':mismatches}
