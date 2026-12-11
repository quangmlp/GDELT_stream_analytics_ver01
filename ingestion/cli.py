"""Run with python3 -m ingestion; all date ranges are end-exclusive UTC."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path

from .coordinator import run, load_report
from .downloader import Client
from .downloader.sources import DATASETS, FEEDS
from .config import RuntimePaths, REPOSITORY_ROOT, absolute
from .downloader.fixtures import fixture_client
from .publisher import KafkaSettings


def utc(value):
    stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    return stamp.replace(tzinfo=timezone.utc) if stamp.tzinfo is None else stamp.astimezone(timezone.utc)


def main(argv=None):
    parser = argparse.ArgumentParser(description='GDELT ingestion: download, incremental Kafka publication and historical replay')
    parser.add_argument('--root', type=Path, default=Path('.local-data'))
    parser.add_argument('--bronze-dir', type=Path)
    parser.add_argument('--intermediate-dir', type=Path)
    parser.add_argument('--manifest-dir', type=Path)
    parser.add_argument('--log-dir', type=Path, default=REPOSITORY_ROOT / 'logs' / 'ingestion')
    parser.add_argument('--fixture-dir', type=Path, help='Source HTTP transport uses local URL-basename fixtures, never GDELT')
    parser.add_argument('--details', action='store_true', help='Print human-readable saved run summary')
    parser.add_argument('--timeout', type=float, default=30)
    parser.add_argument('--retries', type=int, default=2)
    sub = parser.add_subparsers(dest='mode', required=True)
    for name in ('historical', 'incremental', 'replay', 'reprocess', 'resume', 'summary'):
        command = sub.add_parser(name)
        if name in ('resume', 'summary'):
            command.add_argument('run_id')
        else:
            command.add_argument('--datasets', nargs='+', choices=DATASETS, default=list(DATASETS))
            command.add_argument('--feeds', nargs='+', choices=FEEDS, default=list(FEEDS))
        if name in ('historical', 'replay', 'incremental'):
            command.add_argument('--start', type=utc, required=name!='incremental')
            command.add_argument('--end', type=utc, required=name!='incremental')
        if name == 'incremental':
            command.add_argument('--hours', type=float, default=1, help='Recent lookback (0,168]; ignored with an explicit range')
        if name == 'replay':
            command.add_argument('--rate', type=float, default=0, help='Accepted records/s; 0 means maximum speed')
        if name in ('replay', 'incremental'):
            command.add_argument('--bootstrap-servers', default='localhost:9092')
            command.add_argument('--topic-prefix', default='gdelt-replay' if name=='replay' else 'gdelt')
            command.add_argument('--batch-size', type=int, default=500)
            command.add_argument('--delivery-timeout-ms', type=int, default=10000)
    args = parser.parse_args(argv)
    paths = RuntimePaths.create(args.root, bronze=args.bronze_dir, intermediate=args.intermediate_dir,
                                manifests=args.manifest_dir, logs=args.log_dir)
    try:
        if args.mode == 'summary':
            report = load_report(paths, args.run_id)
        else:
            client = (fixture_client(absolute(args.fixture_dir), timeout=args.timeout, retries=args.retries)
                      if args.fixture_dir else Client(timeout=args.timeout, retries=args.retries))
            kafka = (KafkaSettings(args.bootstrap_servers, args.topic_prefix, args.batch_size, args.delivery_timeout_ms)
                     if args.mode in ('incremental', 'replay') else None)
            report = run(paths, client, operation=args.mode if args.mode != 'resume' else None,
                         start=getattr(args,'start',None), end=getattr(args,'end',None),
                         recent_hours=args.hours if args.mode=='incremental' else None,
                         datasets=getattr(args,'datasets',DATASETS), feeds=getattr(args,'feeds',FEEDS),
                         resume=args.run_id if args.mode=='resume' else None,
                         rate=getattr(args,'rate',0), kafka=kafka)
    except (OSError, ValueError, RuntimeError) as exc:
        parser.exit(2, f'ingestion error: {exc}\n')
    if args.details:
        summary = paths.manifests / 'runs' / report['run_id'] / 'summary.txt'
        print(summary.read_text() if summary.exists() else json.dumps(report, indent=2))
    else:
        print(json.dumps({k:report.get(k) for k in ('run_id','operation','state','statuses','rows','publication','metrics')}, sort_keys=True))
    return 0 if report.get('state') == 'complete' else 1


if __name__ == '__main__':
    raise SystemExit(main())
