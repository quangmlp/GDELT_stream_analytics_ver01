import argparse


def main():
    parser = argparse.ArgumentParser(description='GDELT processing and isolated verification')
    sub = parser.add_subparsers(dest='command', required=True)
    spike = sub.add_parser('spike', help='Isolated Kafka/Spark checkpoint experiment; no canonical writes')
    spike.add_argument('--directory', required=True)
    spike.add_argument('--bootstrap', default='localhost:9092')
    spike.add_argument('--ivy', default='.local-data/phase3/ivy')
    spike.add_argument('--phase', type=int, choices=(1,2), required=True)
    silver = sub.add_parser('verify-silver', help='Real isolated canonical Kafka/archive parity gate')
    silver.add_argument('--directory', required=True)
    silver.add_argument('--bootstrap', default='localhost:9092')
    silver.add_argument('--ivy', default='.local-data/phase3/ivy')
    silver.add_argument('--completion',action='store_true',help='Milestone 3: split inputs across batches and verify completion')
    control=sub.add_parser('verify-control',help='Isolated real SQL/native empty/completion/claim gate')
    control.add_argument('--directory',required=True)
    control.add_argument('--bootstrap',default='localhost:9092')
    control.add_argument('--ivy',default='.local-data/phase3/ivy')
    prepare=sub.add_parser('prepare-demo',help='Register/publish isolated deterministic historical fixture')
    prepare.add_argument('--directory',required=True)
    prepare.add_argument('--bootstrap',default='localhost:9092')
    demo=sub.add_parser('demo',help='Run the prepared historical streaming analytics gate')
    demo.add_argument('--directory',required=True)
    demo.add_argument('--ivy',default='.local-data/phase3/ivy')
    demo.add_argument('--check-only',action='store_true',help='Read accepted fixture Gold and check arithmetic without writes')
    running=sub.add_parser('run',help='Structured Streaming with serialized quarter-hour timer and recovery evidence')
    running.add_argument('--contract',required=True);running.add_argument('--directory',required=True)
    running.add_argument('--ivy',default='.local-data/phase3/ivy')
    running.add_argument('--seconds',type=float);running.add_argument('--available-now',action='store_true')
    running.add_argument('--clock-file');running.add_argument('--timer-interval',type=float,default=60)
    running.add_argument('--gold-mode',choices=('per-batch','epoch'),default='per-batch',
                         help="'epoch': frozen epoch, Silver per micro-batch then Gold once (ADR-006 option A)")
    running.add_argument('--fault',choices=('SILVER:COMMITTED:observations','AFTER_SILVER','COMPLETION_PLANNED',
                                          'GOLD:windows','GOLD:accepted','TIMER_PLANNED'))
    cloning=sub.add_parser('clone-run',help='Freeze compatible input inventory in a new isolated execution contract')
    cloning.add_argument('--source-contract',required=True);cloning.add_argument('--directory',required=True)
    cloning.add_argument('--training-correction',action='store_true')
    recovery=sub.add_parser('recover-fixture',help='Explicit stopped-process proof recovery, isolated p3 fixtures only')
    recovery.add_argument('--proof',required=True)
    timer=sub.add_parser('verify-timer',help='Real idle/late/serialized timer and interrupted-plan gate')
    timer.add_argument('--source-contract',required=True);timer.add_argument('--directory',required=True)
    timer.add_argument('--ivy',default='.local-data/phase3/ivy')
    reference=sub.add_parser('reference',help='Independent direct-Bronze Silver/Gold parity verification')
    reference.add_argument('--contract',required=True);reference.add_argument('--directory',required=True)
    reference.add_argument('--ivy',default='.local-data/phase3/ivy')
    args = parser.parse_args()
    if args.command == 'spike':
        from .spike import run
        run(args.directory, args.bootstrap, args.ivy, args.phase)
    elif args.command == 'verify-silver':
        from .verify_silver import run
        run(args.directory,args.bootstrap,args.ivy,args.completion)
    elif args.command=='verify-control':
        from .verify_control import run
        run(args.directory,args.bootstrap,args.ivy)
    elif args.command=='prepare-demo':
        from .demo import prepare
        prepare(args.directory,args.bootstrap)
    elif args.command=='demo':
        from .demo import run,check
        (check if args.check_only else run)(args.directory,args.ivy)
    elif args.command=='run':
        from .streaming.runtime import run
        run(args.contract,args.directory,args.ivy,seconds=args.seconds,available_now=args.available_now,
            clock_file=args.clock_file,timer_interval=args.timer_interval,fault_stage=args.fault,gold_mode=args.gold_mode)
    elif args.command=='clone-run':
        from .experiments import clone
        print(clone(args.source_contract,args.directory,training=args.training_correction))
    elif args.command=='recover-fixture':
        from .streaming.runtime import recover_fixture
        recover_fixture(args.proof)
    elif args.command=='verify-timer':
        from .verify_timer import run
        run(args.source_contract,args.directory,args.ivy)
    elif args.command=='reference':
        from .batch.reference import run
        run(args.contract,args.directory,args.ivy)


if __name__ == '__main__':
    main()
