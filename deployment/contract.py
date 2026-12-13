"""Deployment admission checks for an existing frozen M06 contract; no planning."""
from datetime import datetime
from storage.config import Settings
from serving.config import identifier


def validate(c,value):
    required={'schema','artifact','batch_id','query_epoch','bootstrap','cluster_id','destination',
              'silver_namespace','gold_namespace','initial_offsets','publications','ends','as_of'}
    if not isinstance(value,dict) or not required<=set(value):raise ValueError('Incomplete M06 execution contract')
    if value['schema']!='m06-checkpoint-v1' or value['artifact']!=c['application_artifact']:
        raise ValueError('Frozen contract schema/artifact mismatch')
    address=f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093'
    if value['bootstrap']!=address or value['cluster_id']!=c['kafka_cluster_id']:
        raise ValueError('Frozen Kafka cluster binding differs')
    Settings(namespace=value['silver_namespace']);identifier(value['gold_namespace'])
    if not all(isinstance(value[k],str) and value[k] for k in ('batch_id','query_epoch')):raise ValueError('Missing frozen run identity')
    if not isinstance(value['publications'],dict) or not isinstance(value['ends'],list) or not value['ends']:
        raise ValueError('Frozen source publications/window endpoints required')
    for stamp in [value['as_of'],*value['ends']]:
        if datetime.fromisoformat(stamp).tzinfo is None:raise ValueError('Explicit timezones required')
    if 'max_offsets' in value:
        from .planner import MAX_FROZEN_EPOCH_OFFSETS
        cap=value['max_offsets']
        if isinstance(cap,bool) or not isinstance(cap,int) or not 1<=cap<=MAX_FROZEN_EPOCH_OFFSETS:
            raise ValueError('Frozen max_offsets must be an integer between 1 and '+str(MAX_FROZEN_EPOCH_OFFSETS))
    expected={c['topic_prefix']+'.'+dataset for dataset in ('events','mentions','gkg')}
    offsets=value['initial_offsets'];destination=value['destination']
    if not isinstance(offsets,dict) or not offsets or not set(offsets)<=expected:raise ValueError('Frozen topic selection differs')
    if not isinstance(destination,dict) or destination.get('cluster_id')!=c['kafka_cluster_id'] or not destination.get('epoch'):
        raise ValueError('Destination cluster/managed epoch missing')
    for topic,parts in offsets.items():
        if not isinstance(parts,dict) or set(parts)!={str(p) for p in range(c['topic_partitions'])}:
            raise ValueError('Frozen partition inventory differs')
        if any(not isinstance(v,int) or isinstance(v,bool) or v<0 for v in parts.values()):raise ValueError('Explicit nonnegative offsets required')
        bound=destination.get('topics',{}).get(topic,{})
        if not bound.get('id') or bound.get('partitions')!=list(range(c['topic_partitions'])):
            raise ValueError('Frozen topic identity/partitions missing')
    return value
