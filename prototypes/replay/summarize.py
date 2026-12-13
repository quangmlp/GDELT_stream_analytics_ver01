"""Summarize replay-Gold ledgers: per-run substages, persistence operations, outputs, memory and comparisons.

  python -m prototypes.replay.summarize LEDGER [LEDGER ...]
"""
import json
import sys


def runs(path):
    for line in open(path):
        r = json.loads(line)
        if r.get('kind') == 'stage' and r['status'] == 'COMPLETE':
            yield r


def main(paths):
    for path in paths:
        print(f'== {path}')
        for r in runs(path):
            res, rs, sp = r['result'], r['resources'], r.get('spark') or {}
            head = (f"{r['stage']:38s} {r['seconds']:7.1f}s  rssPeak {rs['process_tree_rss_peak_mib']:6.0f}MiB  "
                    f"cpuBusy {rs['machine_cpu_busy_mean']:.2f}  shufW {sp.get('shuffle_write_mb', 0):7.1f}MB  "
                    f"spill {sp.get('spill_disk_mb', 0):6.1f}MB  gc {sp.get('jvm_gc_s', 0):5.1f}s  skew {sp.get('max_task_skew')}  "
                    f"driverPyCPU {rs['driver_python_cpu_s']}s")
            print(head)
            if isinstance(res, dict) and 'substages' in res:
                for k, v in res['substages'].items():
                    print(f"    {k:28s} {v['seconds']:7.1f}s  execRun {v.get('executor_run_s')}s  shufW {v.get('shuffle_write_mb')}MB  "
                          f"spill {v.get('spill_disk_mb')}MB  gc {v.get('jvm_gc_s')}s")
                print('    persistence', res.get('persistence'), 'store_occ', res.get('store_occ'))
                for k, v in res['persistence_steps'].items():
                    print(f'      {k:36s} {v:7.2f}s')
                for k, v in res['outputs'].items():
                    print(f"    out {k:10s} rows {v['rows']:>9}  bytes {v.get('table_bytes')}  digest {v['digest'][:16]}")
            if isinstance(res, dict) and 'exact' in res:
                print('    exact', res['exact'], {k: (v['only_candidate'], v['only_oracle'], v['candidate_rows'])
                                                  for k, v in res.items() if isinstance(v, dict)})


if __name__ == '__main__':
    main(sys.argv[1:])
