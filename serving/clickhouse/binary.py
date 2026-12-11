"""Exact RowBinary encoding for the existing Gold projection schema."""
from datetime import datetime,timezone
import struct


def varint(value):
    result=bytearray()
    while value>127:result.append((value&127)|128);value>>=7
    result.append(value);return bytes(result)


def value(kind,item):
    if kind.startswith('Nullable('):
        return b'\x01' if item is None else b'\x00'+value(kind[9:-1],item)
    if kind.startswith('Array('):return varint(len(item))+b''.join(value(kind[6:-1],v) for v in item)
    if kind=='String':
        raw=item.encode('utf-8');return varint(len(raw))+raw
    if kind.startswith('DateTime64('):
        stamp=datetime.fromisoformat(item)
        stamp=stamp.replace(tzinfo=timezone.utc) if stamp.tzinfo is None else stamp.astimezone(timezone.utc)
        delta=stamp-datetime(1970,1,1,tzinfo=timezone.utc)
        return struct.pack('<q',(delta.days*86400+delta.seconds)*1000000+delta.microseconds)
    return struct.pack({'Int32':'<i','Int64':'<q','Float64':'<d','Bool':'<?'}[kind],item)


def rows(columns,records):
    return b''.join(value(kind,row[name]) for row in records for name,kind in columns)
