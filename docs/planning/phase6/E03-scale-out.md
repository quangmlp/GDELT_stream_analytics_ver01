# E03 — Distributed scale-out

Status: specification only; execution depends on M10. Incorporates the
[common methodology](methodology.md), [artifact contract](artifacts.md) and
[readiness gates](implementation-roadmap.md).

## Experimental contract

| Item | Specification |
| --- | --- |
| Objective | Measure the benefit and cost of independent processing workers |
| Research question | Does adding equally provisioned workers reduce elapsed time or increase useful throughput for this exact hybrid workload? |
| Hypothesis | Parallel scans/shuffles benefit until skew, source partitions, storage, driver or serialized canonical acceptance dominate; efficiency need not increase |
| Independent variable | Static processing worker count n = 1, 2, 4, 8, subject to available independent hosts |
| Controlled variables | Software, per-worker CPU/RAM, executor layout, partitions, source/sink services, driver resources/placement, endpoint scope, policies, clocks, cache policy, input order and workload mode |
| Dependent variables | Aggregate acknowledged/processed throughput, completion and ready-window latency, per-worker CPU/RSS, task utilization, shuffle/network, coordination/owner wait, scaling efficiency |
| Workload | Separate fixed-work strong-scaling and proportionally expanded weak-scaling blocks; separately identify bounded computation and finite incremental pipeline runs |
| Dataset/provenance | Checksum-bound real source sets; strong scaling uses identical N; weak scaling uses genuine nested datasets N(n)=n*N(1), with documented density/skew/history differences |
| Infrastructure | M10 deployed distributed Spark, reachable shared storage/catalog/Kafka and fixed serving services; independently placed workers verified below |
| Measurement boundaries | Same predeclared start/stop and drain/acceptance boundaries for every n; report setup separately; throughput excludes neither queueing nor serialized acceptance when claiming pipeline capacity |
| Warm-up | Common excluded warm trial per n/block; report executor registration and cache policy; all required workers ready before measurement |
| Repetitions | Five per n/block; block by day/topology and randomize order where practical |
| Collection | M10 placement/resource inventory, Spark executor/task events, per-partition progress, M06 acceptance spans, host resource samples and reference audit |
| Raw artifacts | Node identities, placement snapshot, resource requests/limits, executor mappings, input/output inventories, telemetry, logs, correctness results |
| Aggregation | Median/IQR completion and latency; compute speedup/efficiency from matched baselines; retain per-worker imbalance and all failures |
| Interpretation | Speedup conditional on the fixed source/storage/driver services and topology; distinguish task scaling from total pipeline scaling |
| Threats | Shared physical hosts, noisy neighbors, partition ceiling, data skew, changing storage locality/caches, heterogeneous nodes, network bottlenecks and serialized canonical ownership |
| Acceptance | Placement proved, constant per-worker resources, valid one-worker baseline, correctness PASS per run, actual measured levels identified; no extrapolated eight-worker result |

## Worker identity and placement proof

A worker is a separately scheduled Spark compute worker/executor allocation with
declared CPU/memory and stable executor-to-node mapping. For the primary comparison,
use one equal compute allocation per distinct compute host. Record host/node IDs,
physical or cloud-instance identities, executor IDs, addresses, CPU topology,
container/cgroup limits, start/end registration and actual task placement. M10 must
document any co-location, oversubscription or heterogeneous hardware. The driver and
Kafka/storage/serving services retain fixed independent resource envelopes.

`local[4]`, four executor processes or four containers on one laptop are local
parallelism diagnostics, not four-node scalability evidence. Distinct VM names alone
do not prove independent capacity when the underlying host is shared. If only two
independent hosts exist, run 1/2 and mark 4/8 NOT_RUN.

Freeze executor cores/memory and static allocation; an autoscaled run with changing
workers is a different experiment. Verify placement through both M10 inventory and
Spark task events, not configuration intent alone. Keep source partition count
constant across levels. The existing three-partition local Kafka setup can limit
source parallelism; an adequately partitioned isolated campaign topic requires an
M10 implementation decision before running, not a configuration change in this task.

## Strong and weak scaling

Strong scaling: fixed immutable input N, same target endpoints/training scopes and
full output families. Let T(n) be measured completion time. Report `S(n)=T(1)/T(n)`
and `efficiency=S(n)/n`. For fixed-duration throughput runs report `Q(n)/Q(1)` and
`Q(n)/(n*Q(1))` separately; do not substitute saturated offered load for achieved Q.

Weak scaling: increase genuine work with n at constant per-worker resources.
Report `T(1)/T(n)` and `(Q(n)/n)/Q(1)` as weak-scaling measures, with exact realized
volume ratios if N(n) is approximate. This is not strong-scaling speedup. Different
time coverage/fan-out in expanded real data is a confound to report, not erase.

1. Pass M10 deployment, clock synchronization and storage/checkpoint accessibility
   checks; freeze the topology, data and telemetry contracts.
2. Establish the distributed **one-worker** baseline on the same platform. A local
   laptop measurement cannot serve as its denominator.
3. Execute randomized repeated strong-scaling cells, drain, accept complete Gold and
   independently verify canonical/Gold results before admitting timings.
4. Execute weak-scaling cells only where genuine data and hardware support them.
5. Report driver, source, storage, network and owner-wait saturation alongside worker
   utilization. Preserve M06 single canonical owner: more workers do not authorize
   competing Silver writers or parallel acceptance.

Outputs: strong/weak tables, speedup/efficiency curves, per-worker utilization and
imbalance plots, placement evidence and explicit unavailable levels. Automatic
failover and production deployment hardening remain outside this experiment.
