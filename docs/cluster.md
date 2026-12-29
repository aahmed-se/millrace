# Run the Blood cluster scheduler

## Local demonstration

Follow the [Oxia build steps](build.md#optional-oxia-adapter) first. Millrace uses [oxia-blood](https://github.com/aahmed-se/oxia-blood) to read and conditionally update coordination records.

Run `make cluster-dashboard` and open [Cluster](http://127.0.0.1:7431/#@cluster). This launches a temporary four-shard Oxia standalone, three Blood nodes, three operator hosts per language, three journal sinks and three synthetic sources. Periodic bursts create input lag. Watch the queue change, inspect the operator instance counts, then select a pipeline to see its topology and source. The demo uses loopback ports and temporary state. Ctrl+C stops it.

Use `make test-cluster` for a separate, destructive failure simulation confined to disposable processes and files. Override `OXIA_BIN` and `OXIA_CLIENT` to use a different server executable or compatible adapter. The scheduler itself is in Blood. Python starts and exercises the demo processes.

## Placement and pipeline state

Both [pipeline modes](state.md) occupy one coordinator slot. Stateless jobs scale transform replicas with no reducer pool or `@window` operator. For stateful jobs using `bloodkv`, set `MILLRACE_KV_DIR` on each agent for the node-local cache. The fenced shared checkpoint and referenced pages allow a replacement agent to recover with an empty cache. For scheduled object backups configure `MILLRACE_OBJECT_CLIENT` and its endpoint on every agent before starting the job. Keep all agents on the same version.

## Run your own cluster

Use the same trusted Oxia namespace and the same shared storage on every node, producer and monitoring host. The filesystem needs durable atomic rename, coherent reads and advisory locks visible to all producers. Keep host clocks synchronized. The current transport is plaintext. Restrict it to a trusted network.

Build Millrace and point the CLI at Oxia in every terminal. Choose a fresh group and state directory for a new cluster.

```sh
make build
export MILLRACE_OXIA_CLIENT="$PWD/../oxia-blood/oxia-blood"
export OXIA_ADDR=127.0.0.1:6648
export OXIA_NAMESPACE=default
export STATE="$PWD/.state"
```

For a local exercise start Oxia on that address in its own terminal. Use a fresh state directory.

```sh
mkdir -p "$STATE"
../oxia/bin/oxia standalone --public-addr "$OXIA_ADDR" --metrics-addr 127.0.0.1:0 --data-dir "$STATE/db" --wal-dir "$STATE/wal"
```

Run each agent in its own terminal. The last argument is the number of coordinator slots. Replace loopback addresses with reachable private addresses for separate hosts.

```sh
.build/millrace agent west "$STATE" node-a 127.0.0.1:7511 2
.build/millrace agent west "$STATE" node-b 127.0.0.1:7512 2
```

Start a Python journal service in another terminal. The two commands below use the same dedicated directory.

```sh
mkdir -p "$STATE"
PYTHONPATH=sdk/python python3 examples/python/launcher.py journal 127.0.0.1 7430 "$STATE/west.log"
```

Submit a pipeline, enqueue three ordered batches and start the monitor.

```sh
.build/millrace submit west "$STATE" examples/jobs/reliable.json
.build/millrace enqueue west "$STATE" accounting < examples/data/input.ndjson
.build/millrace cluster west
make ui CLUSTER=west STATE="$STATE"
```

Enqueue prints each persisted offset. Each receipt appears after completion at `$STATE/west/accounting/output/<offset>.json`. Inputs live in the matching `input` directory. Repeating an identical input is safe. A conflicting offset or gap fails. Each invocation accepts at most 64 MiB of NDJSON and persists each batch independently. If an invocation fails, retry the same bytes. It may have persisted a prefix. Keep the original ordered source and avoid deleting any unconfirmed input. The optional sink receives a stable job/revision/offset ID and must return only after durable persistence. Deduplicate by ID at the destination if repeated effects are unacceptable.

To see a takeover, stop the agent listed as owner in Cluster. The surviving agent acquires its work after the heartbeat timeout if a slot is free. To stop or restart a job while retaining all state, use the same Oxia environment.

```sh
.build/millrace pause west accounting
.build/millrace resume west accounting
```

Pause revokes the current grant. A request already sent can still complete externally. On resume, a new epoch continues from the last published checkpoint. Repeating submit with the same descriptor is safe. Use a new job identity for changed definitions. Submit replaces the standalone metadata and worker settings with Oxia and the registered node pool. All external stages and the sink must declare the same `runtime`, one of `Blood`, `Python` or `Java`. Include reachable replica addresses. A native Blood window-only job may omit external operators.

## Coordination and recovery

* Each agent runs a reducer server, a heartbeat loop and independent coordinator slots. Every agent can reconcile placement. There is no separate scheduler host. Every successful heartbeat updates the shared record, checks eligibility and fills empty slots. A node that misses five seconds of heartbeats becomes ineligible. Boot IDs distinguish multiple processes using the same node ID.
* Place jobs on the least occupied available node. Retain healthy placements across heartbeats. A join can move work if assigned job counts differ by more than one and the destination has spare slots. A full cluster queues additional jobs. A failed execution releases its slot, waits at least 1.5 seconds and prefers another live node. The next owner retries any pending input or unconfirmed output first.
* The Oxia key `/millrace/v1/clusters/GROUP` contains membership, pipeline descriptors, assignments, scale state and checkpoint pointers. Checkpoint files are immutable. Publication checks the current owner, boot ID, epoch, previous pointer and live registration, then compares the Oxia version. Revocation or another commit invalidates a stale write. A writer retries explicit conflicts with a fresh read. On uncertain publication it reloads authoritative state. An old process can still have a sink request in flight, so delivery remains at least once.
* Each job uses one in-flight batch. The committed watermark closes keyed tumbling count/sum windows after all logical shards finish. Pending inboxes, unacknowledged receipts, open windows, offsets and cumulative counters survive placement changes. The scheduler can change the number of physical reducers without changing the key-to-shard mapping.
* A monitor reads `millrace cluster GROUP` and the current epoch's telemetry. `/api/cluster` returns the cluster view. `/api/jobs` includes both jobs and cluster state. If Oxia is unreachable the UI marks the retained view stale. Treat placement as last known when coordination is unavailable.

## Standalone Oxia checkpoints

For a single coordinator with shared checkpoints, start the services from [the distributed example](deployment.md#connect-processes-on-different-hosts) and use [oxia.json](../examples/jobs/oxia.json) in place of the local descriptor. Keep the same `MILLRACE_OXIA_CLIENT`, `OXIA_ADDR` and storage directory for `run` and `inspect`. This uses versioned metadata without scheduling. Add a sink before the first batch if you need at-least-once delivery.

## Operator controls

The cluster demo enables previews and controls. For your own jobs, set `MILLRACE_PREVIEW=1` on each agent to capture samples if the data is safe to expose. The monitor is read-only and hides records by default. Enable the two features independently with `PREVIEW=1` and `CONTROLS=1`. The monitor binds to loopback. Only enable controls on a trusted machine because local processes can change cluster parallelism.

```sh
make ui STATE=/shared/millrace CLUSTER=production PREVIEW=1 CONTROLS=1
```

Select a transform or Window in the job graph. The − and + buttons set a manual count for that operator. Auto removes the pin. Use the stable operator ID in CLI commands. For example, **Net cents** produces `orders.net` and its ID is `net-cents`.

```sh
.build/millrace scale production checkout-revenue net-cents 2
.build/millrace scale production checkout-revenue @window 2
.build/millrace scale production checkout-revenue net-cents auto
.build/millrace scale production checkout-revenue @window auto
```

Every stage uses its own registered `replicas` array. Each address must run the same deterministic operator. A positive optional `instances` field in the submitted stage sets an initial pin. Scale requests update the Oxia assignment and take effect on the next batch without changing the coordinator epoch or checkpoint. A count larger than the registered pool is rejected. The window count is bounded by live agents and logical shards. A dropped node reduces available capacity even when a higher count is pinned. The input and sink each handle a single ordered stream.

## Autoscaling and limits

The pressure signal is source lag in whole batches. It is the persisted tail minus the committed offset, plus one when an external acknowledgment is outstanding. The scheduler samples at most once per second across all agents. Two consecutive samples of three or more queued batches add one instance to each automatic operator that has spare capacity. Ten consecutive samples of zero or one queued batch remove one, down to one. An unavailable reducer drops out on the next placement read. Changes apply at batch boundaries.

This scales concurrent requests within existing capacity. The controller uses job-wide backlog and cannot isolate the bottleneck. Extra SDK processes remain available for failover after scale-in. The controller does not start or terminate processes, provision machines, split a single hot shard or parallelize the ordered sink. Slots limit concurrent coordinators. Reducer processes are shared across jobs. Placement moves the coordinator and selects reducer addresses. Deploy and supervise the Blood, Python or Java operator hosts and their replicas separately. Their executable code is never fetched from Oxia.

The current control record is limited to 48 KiB, 32 node identities, 16 slots per node and at most 64 jobs. Real descriptors can fill the byte budget much earlier. Check the dashboard or compare `board_bytes` with `board_limit` in the cluster response. See [capacity and storage](design/limits.md). Leave space for future assignments and checkpoint pointers. Every commit touches this record through the Oxia CLI, so a busy cluster can contend. There is no automated production retention policy. Budget for retained source batches, output files and checkpoint snapshots. Only the isolated demo prunes its own generated history. The tests use processes on one Mac and do not establish multi-host partition behavior, high availability of the Oxia service or shared filesystem durability.
