"""Explicit isolated run cloning and controlled replay for execution experiments."""
from ingestion.publisher.security import client_config
from dataclasses import asdict
from datetime import timedelta
import json
from pathlib import Path
import uuid
import zipfile

from ingestion.parsers import PARSER_VERSION,RejectedRow
from ingestion.publisher.kafka import KafkaPublisher,KafkaSettings,message
from ingestion.publisher.parsing import PARSERS
from ingestion.downloader.sources import Source
from storage.config import Settings
from storage.control import Control
from storage.bronze.remote import Bronze
from storage.objects import Objects
from storage.manifests import artifact,identity
from storage.local import atomic_json,now,dumps
from storage.publication import publish,destination
from .fixtures import rows,promote_fixture
from .demo import T


def clone(source_contract,directory,*,training=False):
    root=Path(directory).resolve();root.mkdir(parents=True,exist_ok=False)
    old=json.loads(Path(source_contract).read_text());key=uuid.uuid4().hex[:12]
    settings=Settings.environment('INGESTION');c=Control(settings.control_dsn)
    b=Bronze(settings,Objects(settings,role='BRONZE'),c)
    try:
        source_batch=b.load_batch(old['batch_id']);versions=list(source_batch['versions']);pubs=dict(old['publications'])
        extras={}
        if training:
            slot=(T+timedelta(minutes=15)).strftime('%Y%m%d%H%M%S')
            remove=[v for v in versions if (m:=b.registered(v))['dataset']=='gkg' and
                    m['feed']=='main' and m['source_slot_utc']==slot]
            assert len(remove)==1
            versions.remove(remove[0]);pubs.pop(remove[0])
            stamp=(T-timedelta(days=1,minutes=15)).strftime('%Y%m%d%H%M%S')
            raw=next(rows('gkg',stamp,theme='X',prefix=key+'training')).decode().removesuffix('\n').split('\t')
            raw[0]=stamp+'-9999'
            added=promote_fixture(b,root/'archives',key,'gkg',slot,'\t'.join(raw).encode()+b'\n')['id']
            versions.append(added)
            prefix=next(iter(old['initial_offsets'])).rsplit('.',1)[0]
            pubs[added]=identity('m04-publication-v1',added,PARSER_VERSION,old['bootstrap'],prefix,old['destination']['epoch'])
            extras={'training_late_version':added}
            # Fresh transport epoch makes repeated late-data experiments independent.
            from confluent_kafka.admin import AdminClient,NewTopic
            prefix='p3-timer-'+key
            topics=[prefix+'.'+d for d in ('events','mentions','gkg')]
            admin=AdminClient(client_config(old['bootstrap']))
            for f in admin.create_topics([NewTopic(t,3,1) for t in topics]).values():f.result(15)
            publisher=KafkaPublisher(KafkaSettings(bootstrap_servers=old['bootstrap'],topic_prefix=prefix))
            try:
                dest=destination(publisher,key)
                pubs={v:identity('m04-publication-v1',v,PARSER_VERSION,old['bootstrap'],prefix,key) for v in versions}
                for n,v in enumerate(versions):
                    if v not in (old['late_version'],added):publish(b,v,publisher,key,incarnation=dest)
                    if n%100==0:print('replayed fixture sources',n,flush=True)
            finally:publisher.close()
            extras.update(destination=dest,cluster_id=dest['cluster_id'],
                          initial_offsets={t:{str(p):0 for p in range(3)} for t in topics})
        batch=(c.get('batches',old['batch_id']) if not training and source_batch['artifact_digest']==artifact()[1]
               else b.freeze('p3_run_'+key,versions,*artifact()))
        contract={**old,**extras,'query_epoch':key,'batch_id':batch['id'],'artifact':artifact()[1],
                  'silver_namespace':'p3_live_'+key,'gold_namespace':'p3_gold_'+key,
                  'publications':pubs,'as_of':now() if training else old['as_of']}
        if training:
            contract.update(ends=[(T-timedelta(hours=2,minutes=45)).isoformat(),T.isoformat()],
                            initial_clock=T.isoformat(),scheduled_ends=[(T+timedelta(minutes=m)).isoformat() for m in (15,30)])
        from .evidence import snapshot
        contract['source_artifact']=snapshot()
        atomic_json(root/'contract.json',contract)
        atomic_json(root/'clone-evidence.json',{'source_contract':str(source_contract),'command':'clone-run',
            'created_at':now(),'source_batch':source_batch['batch_id'],'new_batch':batch['id'],
            'versions':versions,'artifact':artifact()[1],'old_bindings_preserved':True})
        return root/'contract.json'
    finally:c.close()


def publish_late(contract_path):
    contract=json.loads(Path(contract_path).read_text());s=Settings.environment('INGESTION');c=Control(s.control_dsn)
    b=Bronze(s,Objects(s,role='BRONZE'),c);prefix=next(iter(contract['initial_offsets'])).rsplit('.',1)[0]
    publisher=KafkaPublisher(KafkaSettings(bootstrap_servers=contract['bootstrap'],topic_prefix=prefix))
    try:
        results=[publish(b,contract[key],publisher,contract['destination']['epoch'])
                 for key in ('late_version','training_late_version') if contract.get(key)]
        atomic_json(Path(contract_path).parent/'late-publication.json',{'at':now(),'publications':results})
        return results
    finally:publisher.close();c.close()


def duplicate_current(contract_path):
    contract=json.loads(Path(contract_path).read_text());s=Settings.environment('INGESTION');c=Control(s.control_dsn)
    b=Bronze(s,Objects(s,role='BRONZE'),c);prefix=next(iter(contract['initial_offsets'])).rsplit('.',1)[0]
    publisher=KafkaPublisher(KafkaSettings(bootstrap_servers=contract['bootstrap'],topic_prefix=prefix))
    try:
        manifests=[b.registered(v) for v in b.load_batch(contract['batch_id'])['versions']]
        m=next(m for m in manifests if m['dataset']=='gkg' and m['feed']=='main' and
               m['source_slot_utc']==(T-timedelta(minutes=15)).strftime('%Y%m%d%H%M%S'))
        source=Source(m['dataset'],m['feed'],m['source_slot_utc'],m['source_filename'],m['source_url'])
        with b.objects.download(m['object_uri'],m['sha256'],m['compressed_size_bytes']) as p:
            with zipfile.ZipFile(p) as archive,archive.open(m['zip_member']) as f:
                raw=f.readline()
        parsed=PARSERS['gkg'](raw,source_id=m['file_version_id'],row_number=1)
        record={'schema_version':PARSER_VERSION,'dataset':source.dataset,'feed':source.feed,'file_id':source.file_id,
                'file_version_id':m['file_version_id'],'source_url':source.url,'source_sha256':m['sha256'],
                'record':json.loads(dumps(asdict(parsed)))}
        routing,value=message(record,source,'controlled-m06-duplicate')
        receipts=publisher.publish_batch([(prefix+'.gkg',routing,value,1)]*2)
        assert not any(r['error'] for r in receipts)
        atomic_json(Path(contract_path).parent/'duplicates.json',{'receipts':receipts,'record_id':json.loads(value)['record_id']})
    finally:publisher.close();c.close()
