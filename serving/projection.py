"""Canonical JSON transport representation, preserving every upstream metric field."""
from datetime import datetime,timezone
import hashlib
import json
import math


def canonical(value):
    if isinstance(value,datetime):
        if value.tzinfo:value=value.astimezone(timezone.utc).replace(tzinfo=None)
        return value.strftime('%Y-%m-%d %H:%M:%S.%f')
    if isinstance(value,float) and not math.isfinite(value):raise ValueError('Non-finite Gold value')
    if isinstance(value,dict):return {k:canonical(v) for k,v in value.items()}
    if isinstance(value,(list,tuple)):return [canonical(v) for v in value]
    return value


def encoded(value):
    return json.dumps(canonical(value),ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def digest(rows):
    values=sorted(hashlib.sha256(encoded(r).encode()).hexdigest() for r in rows)
    return len(values),hashlib.sha256(('\n'.join(values)+('\n' if values else '')).encode()).hexdigest()


def row_key(name,row):
    keys=['window_end','width_minutes','dimension_kind','dimension']+(['metric'] if name=='windows' else [])
    return hashlib.sha256(encoded({k:row[k] for k in keys}).encode()).hexdigest()


def project(name,rows,scope,publication):
    result=[];seen=set()
    for value in rows:
        value=canonical(value);key=row_key(name,value)
        if key in seen:raise ValueError('Duplicate Gold dimensional key')
        seen.add(key);result.append({'scope':scope,'publication_id':publication,'row_key':key,**value})
    return result
