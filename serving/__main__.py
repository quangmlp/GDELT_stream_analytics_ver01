"""Explicit provisioning, asynchronous accepted-head publication and recovery CLI."""
import argparse
from pathlib import Path
import signal
import sys
from threading import Event
import time
from storage.local import atomic_json,now
from storage.control import Control
from storage.config import Settings as StorageSettings
from storage.objects import Objects
from .config import Settings
from .clickhouse.client import Client
from .publisher import Publisher


def main():
    parser=argparse.ArgumentParser(description=__doc__);sub=parser.add_subparsers(dest='command',required=True)
    sub.add_parser('init',help='Create serving tables/views/roles using explicitly selected admin credentials')
    ab=sub.add_parser('abandon',help='Supersede a never-authorized publication (PLANNED/VALIDATED); staged rows stay invisible')
    ab.add_argument('--gold-namespace',required=True);ab.add_argument('--publication',required=True);ab.add_argument('--reason',required=True)
    for name in ('publish','watch','refresh','resume'):
        p=sub.add_parser(name);p.add_argument('--gold-namespace',required=True)
        p.add_argument('--directory',type=Path,default=Path('.local-data/phase4/publication'))
        p.add_argument('--ivy',default='.local-data/phase3/ivy')
        if name=='publish':p.add_argument('--fault',choices=['EXPORT:windows','CHUNK:windows:1','CHUNK:bursts:1','STAGED:windows','VALIDATED','AUTHORIZED','ACTIVATED'])
        if name=='watch':p.add_argument('--interval',type=float,default=60)
    args=parser.parse_args()
    if args.command=='init':
        from .clickhouse.schema import initialize
        initialize(Settings.environment('admin'));print('Serving schema and local roles initialized');return
    from storage.gold import Gold
    if args.command=='watch' and args.interval<=0:parser.error('interval must be positive')
    stop=Event()
    for sig in (signal.SIGTERM,signal.SIGINT):signal.signal(sig,lambda *_:stop.set())
    storage=StorageSettings.environment('CANONICAL');c=Control(storage.control_dsn)
    publisher=Publisher(c,Client(Settings.environment()),Objects(storage,role='OWNER'),args.gold_namespace)
    try:
        if args.command=='abandon':
            import json
            record=publisher.abandon(args.publication,args.reason)
            print(json.dumps({k:record.get(k) for k in ('state','abandoned_from','abandoned_at','abandon_reason')}));return
        if args.command=='resume':
            print(publisher.resume_authorized());return
        if args.command=='refresh':
            with c.lock('m07-writer:'+publisher.target):print(publisher.refresh())
            return
        while not stop.is_set():
            started=now();begun=time.monotonic()
            try:
                publisher.resume_authorized()
                head=c.get('heads','gold:'+args.gold_namespace)
                if not head:raise ValueError('No accepted Gold generation')
                active=publisher.ch.query('SELECT source_generation FROM active_releases WHERE scope={scope:String}',{'scope':args.gold_namespace})
                if args.command=='watch' and active and active[0]['source_generation']==head['generation_id']:
                    with c.lock('m07-writer:'+publisher.target):publisher.refresh()
                else:
                    from .source import Source
                    source=Source(args.gold_namespace,args.ivy)
                    try:
                        pointer,manifest,rows=source.load()
                        def inject(stage):
                            if stage==getattr(args,'fault',None):raise InterruptedError('Controlled serving interruption: '+stage)
                        record=publisher.publish(pointer,manifest,rows,inject)
                    finally:source.close()
                    result={'result':'PASS','started_at':started,'finished_at':now(),
                            'duration_seconds':time.monotonic()-begun,'command':sys.argv,
                            'publication_id':record['plan']['publication_id'],'activation':record['activation'],
                            'counts':{n:v['count'] for n,v in record['plan']['inventory'].items()},'exit_status':0}
                    atomic_json(args.directory/(record['plan']['publication_id']+'.json'),result)
                    print('Serving active:',record['plan']['publication_id'],flush=True)
            except Exception as exc:
                atomic_json(args.directory/('failure-'+started.replace(':','-')+'.json'),{
                    'started_at':started,'finished_at':now(),'command':sys.argv,'exit_status':1,
                    'error_type':type(exc).__name__,'duration_seconds':time.monotonic()-begun})
                if args.command!='watch':raise
                print('Serving polling failed:',type(exc).__name__,'; last accepted serving release retained',flush=True)
            if args.command!='watch':break
            stop.wait(args.interval)
    finally:c.close()


if __name__=='__main__':main()
