# Performance Benchmarks

This report records an earlier staging run. It is not a performance guarantee
for the current release. The charts below preserve the reported observations;
the server revision and complete run configuration are not recorded here, so
the figures cannot be reproduced from this page alone.

## Historical Results (2026-01-29, Staging)

| Metric | Value |
|--------|-------|
| **Total Transactions** | 44,490,000 |
| **Average Throughput** | ~106,000 tx/s |
| **Peak Throughput** | ~120,000 tx/s |
| **Cluster Size** | 3 Raft nodes |
| **Virtual Users (k6)** | 100 |

### Latency

| Percentile | Latency |
|------------|---------|
| p50 (median) | ~38-40 ms |
| p90 | ~48-50 ms |
| p95 | ~59-63 ms |
| p99 | ~72-74 ms |

### Infrastructure (per node)

| Parameter | Value |
|-----------|-------|
| CPU | 8 cores |
| Memory | 4 GiB |
| Storage | AWS gp3 |

### CPU Utilization

| Node | Role | CPU Usage |
|------|------|-----------|
| Node 1 | Follower | ~20% |
| Node 2 | Follower | ~20% |
| Node 3 | Leader | ~30-45% |

The reported leader CPU range is higher than the followers’ range. These observations alone do not establish the cause or the capacity available under a different workload.

### Charted Go Memory Usage

- **Peak**: ~1.5-2 GiB per node
- **Pattern**: Staircase growth (batch allocations) with periodic GC

The screenshot charts Go memory categories rather than process RSS or the full
container memory footprint.

## Test Configuration

### k6 Load Test

| Parameter | Value |
|-----------|-------|
| Script | [`any_unbounded_to_any.js`](../../tests/perf/scripts/any_unbounded_to_any.js) |
| Parallelism | 3 pods |
| Virtual Users | 100 |
| Stages | 1m ramp-up, 5m steady, 1m ramp-down |
| Bulk Size | 50 transactions/request |
| Atomic Mode | Enabled |

The reported run used `BULK_SIZE=50` and `BULK_ATOMIC=true`. The current script
defaults to a bulk size of 1, so select these values explicitly when comparing
workloads.

The script simulates transactions from variable sources to variable destinations with unbounded overdraft. Each iteration sends a bulk of 50 transactions with unique source/destination pairs.

### HTTP Request Rate

- **Peak**: ~2,500 req/s
- **Sustained**: ~2,300-2,400 req/s

Each HTTP request is a bulk operation containing 50 transactions.

## Interpreting the results

- **High throughput**: >100K tx/s sustained on a 3-node cluster with 8 cores per node
- **Low latency**: p99 < 75ms in the reported workload
- **Stability**: No visible degradation during the 7-minute test
- **CPU observations**: reported utilization stayed below 50%; this does not establish additional capacity
- **Balanced distribution**: All 3 nodes process the same load (Raft replication)

## Charts

![Logs per Second](./benchmarks-assets/2026-01-29-staging/logs-per-second.png)
![HTTP TTFB](./benchmarks-assets/2026-01-29-staging/http-ttfb.png)
![HTTP Request Rate](./benchmarks-assets/2026-01-29-staging/http-request-rate.png)
![Performance Overview](./benchmarks-assets/2026-01-29-staging/performance-overview.png)
![CPU Usage](./benchmarks-assets/2026-01-29-staging/cpu-usage.png)
![Memory Usage](./benchmarks-assets/2026-01-29-staging/memory-usage.png)
