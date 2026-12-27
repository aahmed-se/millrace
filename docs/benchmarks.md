# Measuring Millrace

These are single-machine observations on Apple silicon macOS with Blood 0.0.24, Python 3.15.3 and JDK 27.0.1.1. All network traffic used loopback. Run benchmarks separately from tests. Storage, scheduler load and batch size affect the results.

## Local throughput

```sh
make bench
```

[The local harness](../tests/bench.py) uses one closed-loop client, eight warmup batches, 50 measured batches of 1,024 events, 64 keys and four logical shards. Every batch closes its windows. The timer covers the client round trip through a durable commit. It excludes startup, input generation and client-side receipt validation.

| Pipeline | Events/s | Median batch | p95 batch |
| --- | ---: | ---: | ---: |
| Python transforms, two reducers, acknowledged Python journal | 33,977 | 29.55 ms | 36.66 ms |
| Python transforms, two reducers, stdout | 87,424 | 11.59 ms | 12.62 ms |
| Two Blood reducers, stdout | 114,262 | 8.87 ms | 10.30 ms |
| In-process Blood, stdout | 123,466 | 8.49 ms | 9.69 ms |

The journal flushes each receipt before acknowledging. A sink-backed batch persists input, output and confirmation separately. Stdout jobs make one checkpoint and rely on the caller for downstream delivery.

## Cluster batch time

Build the [Oxia server and client](build.md#optional-oxia-adapter), then run the following.

```sh
make bench-cluster
```

[The cluster harness](../tests/cluster_bench.py) starts one agent, a four-shard Oxia server, the checkout pipeline with five named outputs and a journal. Each stage has three registered endpoints and one active replica. The client submits one batch at a time. After five warmups it measures 30 batches of 256 orders across four regions. This workload and timer differ from the local benchmark.

| Phase | Median per batch | Share of measured time |
| --- | ---: | ---: |
| Oxia checkpoint publication and ownership check | 48.40 ms | 56.7% |
| Immutable snapshot writes | 25.23 ms | 28.2% |
| Python transforms, including RPCs | 4.67 ms | 5.0% |
| Window stage | 0.49 ms | 0.6% |
| Sink delivery, excluding ownership check | 0.49 ms | 0.6% |
| Remaining work, including serialization and output file | 8.06 ms | 9.0% |
| **Entire timed interval** | **87.47 ms** | **100%** |

Shares use total time across the run. Individual medians need not add up to the median total. The coordinator timer starts after reading the assignment and restoring the checkpoint. It ends after persisting the output receipt. Enqueue, initial scheduling, idle polling and monitor file writes are outside this interval.

The measured job occupied 1,925 bytes in a 2,070-byte control record. Thirty-five acknowledged batches left 105 snapshot files. See [the design review](design/limits.md) for implications and the next experiments.
