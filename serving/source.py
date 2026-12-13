"""Only the existing accepted-Gold interface can supply serving payloads."""
from dataclasses import replace
from storage.config import Settings
from storage.control import Control
from storage.objects import Objects
from storage.bronze.remote import Bronze
from storage.gold import Gold,OUTPUTS,verify_content
from processing.streaming.job import spark_session
from .projection import canonical


def export_frame(frame):
    """Format UTC timestamps inside Spark, before Python's local-time conversion."""
    from pyspark.sql import functions as F,types as T
    if frame.sparkSession.conf.get('spark.sql.session.timeZone')!='UTC':
        raise ValueError('Gold export requires a UTC Spark session')
    pattern='yyyy-MM-dd HH:mm:ss.SSSSSS'
    fields=[]
    for field in frame.schema.fields:
        column=F.col(field.name)
        if isinstance(field.dataType,T.TimestampType):column=F.date_format(column,pattern)
        elif isinstance(field.dataType,T.ArrayType) and isinstance(field.dataType.elementType,T.TimestampType):
            column=F.transform(column,lambda item:F.date_format(item,pattern))
        fields.append(column.alias(field.name))
    return frame.select(*fields)


def verify_outputs(manifest,frames):
    """Re-verify every pinned output against its receipt under the manifest's own hash policy version.

    Existing manifests carry 'sorted-row-sha256-v1' and keep verifying with v1; a missing or unknown version is
    refused (storage.gold.content_digest), never guessed."""
    version=manifest.get('hash_policy_version')
    for name in OUTPUTS:
        receipt=manifest['outputs'][name]
        if not verify_content(frames[name],version,receipt['row_count'],receipt['content_hash']):
            raise ValueError('Pinned Gold content does not match accepted receipt')


class Source:
    def __init__(self,namespace,ivy='.local-data/phase3/ivy'):
        self.settings=Settings.environment('CANONICAL')
        self.control=Control(self.settings.control_dsn)
        self.namespace=namespace
        # Validate the accepted pointer before starting Spark.
        head=self.control.get('heads','gold:'+namespace)
        if not head:raise ValueError('No accepted Gold head')
        record=self.control.get('operations',head['operation_id'])
        if not record or record.get('generation_state')!='ACCEPTED' or record['state']!='COMPLETE':
            raise ValueError('Source Gold is not accepted')
        self.settings=replace(self.settings,namespace=record['plan']['silver_head'])
        self.spark=spark_session(self.settings,ivy)
        self.bronze=Bronze(self.settings,Objects(self.settings,role='OWNER'),self.control)
        self.gold=Gold(self.settings,self.bronze,self.spark,namespace)

    def load(self):
        before=self.control.get('heads',self.gold.head_key)
        manifest,frames=self.gold.read()
        if self.control.get('heads',self.gold.head_key)!=before or manifest['generation_id']!=before['generation_id']:
            raise ValueError('Accepted Gold changed during discovery; retry')
        rows={}
        verify_outputs(manifest,frames)
        for name in OUTPUTS:
            rows[name]=PinnedRows(frames[name])
        return before,manifest,rows

    def close(self):
        self.spark.stop();self.control.close()


class PinnedRows:
    """Re-iterable rows of one pinned Gold output (Iceberg versionAsOf the accepted receipt).

    Each iteration re-reads the same immutable snapshot partition by partition (no prefetch), so the driver
    holds one partition and Python holds one row at a time. The publisher proves that two iterations yield the
    same multiset; it never assumes it.
    """
    def __init__(self,frame):self.frame=frame

    def __iter__(self):
        for r in export_frame(self.frame).toLocalIterator(prefetchPartitions=False):
            yield canonical(r.asDict(recursive=True))
