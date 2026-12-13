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


# ---------------------------------------------------------------- streaming inventory (bounded payload memory)
# One projected row at a time. Only fixed-width 32-byte digests are retained (about 70 bytes per row each for
# the key list and the hash list in CPython): the payload itself is never accumulated. The inventory digest is
# byte-for-byte the definition of digest(): SHA-256 over the sorted hex row hashes, each followed by a newline.

def project_row(name,value,scope,publication):
    value=canonical(value)
    return {'scope':scope,'publication_id':publication,'row_key':row_key(name,value),**value}


def row_hash(row):
    """Raw SHA-256 of the canonical encoding; hex order equals raw-byte order for equal lengths."""
    return hashlib.sha256(encoded(row).encode()).digest()


def digest_sorted(hashes):
    """digest() over already sorted raw row hashes, without building the joined string."""
    total=hashlib.sha256()
    for value in hashes:total.update(value.hex().encode()+b'\n')
    return len(hashes),total.hexdigest()


class Inventory:
    """Exact inventory of one projected relation: duplicate-key check, row count and digest() value.

    Memory is linear in rows (one 32-byte key digest and one 32-byte row hash per row, as bytes objects) and
    independent of row width. `fingerprint` is an order-independent multiset summary used to prove that a second
    read of the pinned snapshot yields the same rows; the exact authority stays the sorted-hash digest.
    """
    def __init__(self):
        self.keys=[];self.hashes=[];self.fingerprint=Fingerprint();self.sorted=False

    def add(self,row):
        if self.sorted:raise ValueError('Inventory already finalized')
        self.keys.append(bytes.fromhex(row['row_key']));value=row_hash(row)
        self.hashes.append(value);self.fingerprint.add(value)

    def finalize(self):
        self.keys.sort()
        for a,b in zip(self.keys,self.keys[1:]):
            if a==b:raise ValueError('Duplicate Gold dimensional key')
        self.keys=None  # duplicate detection done; release the key index
        self.hashes.sort();self.sorted=True
        return digest_sorted(self.hashes)

    def contains(self,value):
        import bisect
        i=bisect.bisect_left(self.hashes,value)
        return i<len(self.hashes) and self.hashes[i]==value

    def index_bytes(self):
        """Measured index memory: list storage plus every retained bytes object."""
        import sys
        size=sys.getsizeof(self.hashes)+sum(sys.getsizeof(v) for v in self.hashes)
        if self.keys is not None:size+=sys.getsizeof(self.keys)+sum(sys.getsizeof(v) for v in self.keys)
        return size


class Fingerprint:
    """Order-independent multiset summary: count, XOR and sum modulo 2^256 of the row hashes."""
    def __init__(self):self.count=0;self.xor=0;self.sum=0

    def add(self,value):
        number=int.from_bytes(value,'big');self.count+=1;self.xor^=number;self.sum=(self.sum+number)%(1<<256)

    def __eq__(self,other):
        return (self.count,self.xor,self.sum)==(other.count,other.xor,other.sum)
