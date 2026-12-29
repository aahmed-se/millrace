# Processing and recovery

Millrace uses [Storm's operator and grouping model](https://storm.apache.org/releases/current/Concepts.html), [Flink's state and checkpoint model](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/) and the separate worker processes associated with [Heron](https://github.com/apache/incubator-heron) as design references. The first goal is reproducible recovery across language boundaries. No comparative performance claim has been established.

See [cluster coordination and recovery](../cluster.md#coordination-and-recovery) for the shared input queue, assignment epochs, fenced checkpoint publication and recovery on a replacement node.

## Components

| Component | Responsibility |
| --- | --- |
| [Coordinator](../../engine/flow.blood) | Runs a single batch through the transform and window barriers |
| [State](../state.md) | Commits the delivery head and changed window shards and exports immutable backups |
| [Operator hosts](../operators.md) | Run the named transforms and sinks for one language per pipeline |
| [Worker](../../engine/reduce.blood) | Computes one shard from supplied prior state and events |
| [Delivery](../../engine/delivery.blood) | Resumes an interrupted batch or resends a committed receipt |
| [Agent](../../engine/agent.blood) | Hosts a reducer and runs assigned coordinator slots |
| [Scheduler](../../engine/scheduler.blood) | Places jobs on live nodes and invalidates stale ownership |
| [Control store](../../engine/coordination.blood) | Uses [oxia-blood](https://github.com/aahmed-se/oxia-blood) to conditionally publish the cluster board |

See [reliability and capacity](limits.md), [Jet design notes](jet.md) and [the proposed transport experiment](transport.md). Current connections use framed TCP.

## Standalone input contract

One newline-delimited JSON batch advances a single ordered source. Offsets start at 1 and increase by one. Send the next batch only after receiving a successful receipt. Retain the original bytes until then. The source can retry the same final offset with the same decoded contents and receive the saved receipt. A gap, a conflicting replay or a stale offset fails. Changing the job, semantic revision, pipeline mode, state backend, window width, shard count or stage and sink IDs invalidates the plan. Display names and output stream labels travel with the job descriptor and stay out of checkpoints and data frames. Keep the same logical job identity across retries. Use a fresh identity and state directory for a new computation.

```json
{"offset":1,"watermark":1000,"events":[{"key":"east","ts":300,"value":7}]}
```

Times are milliseconds. A stateless job returns the surviving events in order without classifying late data. In a stateful job a batch first processes events against the previous watermark, then advances it and closes windows with end less than or equal to the new watermark. Windows include their start and exclude their end. Events for previously closed windows go to the receipt's late array. Send an empty batch to advance time without events. EOF leaves open windows intact.

The coordinator uses ordered stateless transform stages. A standalone stage without a positive `instances` count rotates one request per batch among its replicas. For explicit parallelism or a cluster assignment the coordinator partitions the batch into contiguous slices across up to the selected number of replicas. It sends the slices concurrently, retries transport failures against the remaining registered endpoints and combines successful outputs in slice order. It skips empty stages. A failed slice aborts the transition. Changes in parallelism leave the semantic plan and checkpoint identity intact. For a stateful pipeline the coordinator hashes the transformed UTF-8 key using FNV-1a modulo the configured logical shard count. Blood runs partition transitions in parallel and combines results in shard order. Reducers receive prior open windows and return replacement windows, closed results and late events. They keep no worker-local state. A failed request tries another worker. Changing the physical addresses is safe at restart. A single in-flight batch limits pressure on the runtime. The memory backend sends all open windows on each transition. Blood KV sends windows for shards with new data or a due window. Each selected shard still travels in full.

## Delivery state machine

| Point of failure | Durable state | Recovery |
| --- | --- | --- |
| Before input persistence | Previous checkpoint | Caller resends the unconfirmed batch |
| During transforms or reduce | Previous state plus pending input | Run the same transition again |
| After state commit, before sink ACK | New state plus unacknowledged receipt | Send saved output with identical ID |
| After sink write, before durable ACK | Same unacknowledged receipt | The consumer may see a duplicate |
| After ACK commit, before stdout | New state and confirmed receipt | Return the saved receipt on last-offset replay |

The table assumes a configured sink. The ID is `job/revision/offset`. A successful callback must mean the destination has durably accepted the complete receipt. Deduplicate using that ID in the same transaction as any side effect when possible. A replica must implement the same logical operation as its peers. Side effects inside map and filter functions can repeat. The journal examples show the contract and are not a transactional database.

Failed sink attempts rotate through replicas for three rounds with 100 and 200 ms delays. A missing or mismatched ACK cannot clear the outbox. After exhaustion, the process exits nonzero with the pending delivery still durable. Restart the coordinator with the same state, job and metadata service. The next run always retries outstanding work before consuming new input. Recovery requires a live consumer, available state and eventual successful processing. Standalone runs require a caller or supervisor to restart them. Cluster agents automatically retry and reassign jobs. Permanently invalid transformations block progress. No automatic skip or dead-letter policy discards them.

Without a sink, one checkpoint stores state, the last input and its stdout receipt. Configure a sink before the first run for at-least-once delivery. Stdout alone has no consumer ACK.

## Storage

Local storage takes an exclusive advisory lock on the job directory's writer file. With the memory backend, Blood's durable file replacement flushes the snapshot, renames it and syncs the parent directory. A local Blood KV job uses a stable write batch for the head and changed shards. Oxia mode first writes any changed KV pages and a unique immutable snapshot to shared storage. It then creates or conditionally updates `/millrace/v1/JOB/head` against the observed version. Stale writers lose that race. The next process resolves the committed head even after an ambiguous network error. Never delete the head, mix backends, reset source identity or change namespaces under a live job. CAS fences checkpoint publication. It cannot prevent repeated external effects during competing recovery attempts.

## Protocol and limits

One request and response per TCP connection. Both frames have a four-byte unsigned big-endian length followed by up to 8 MiB of UTF-8. Reducer payloads are the JSON structs in [reduce.blood](../../engine/reduce.blood). The SDK contracts use tab-separated fields. LF terminates each transform row.

```text
MR1<TAB>stage<LF>                         request header
ts<TAB>value<TAB>key<LF>                 repeated rows
OK<TAB>stage<LF>                          response header followed by surviving rows
S1<TAB>sink<TAB>delivery_id<LF>JSON       output delivery
ACK<TAB>delivery_id<LF>                   successful durable acceptance
```

Use 1–64 logical shards, up to 16 transforms and 1–32 endpoints per pool. Job, stage, revision and sink identifiers use 1–64 ASCII letters, digits, underscores or hyphens. Keys use 1–128 UTF-8 bytes without ASCII controls. Values and sums use checked signed 64-bit integers. Each input line is at most 8 MiB and 8,192 events. Limits are 8,192 open windows per shard and 32,768 in total. Watermarks cannot regress. Each RPC has a three-second deadline. Tune batch size and advance watermarks to bound active keys.

## Current boundaries

The coordinator serializes each entire snapshot. Large state, high-latency storage and skewed keys are important stress cases. Future work includes incremental state, external source offsets, authenticated transport, automatic leader election, general DAGs, joins and automatic state retention. Multi-host performance, network partitions and power-loss behavior need separate testing.
