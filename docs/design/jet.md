# Lessons from Hazelcast Jet for Millrace

Millrace currently runs one ordered source and one batch at a time. A coordinator dispatches all transforms and shard transitions. The [Blood scheduler](../cluster.md) now places coordinators automatically and recovers jobs on surviving agents. The demo and failure tests use loopback.

## What we used

Jet lets an operator inspect a vertex from the [job graph in Management Center](https://docs.hazelcast.com/management-center/5.13/monitor-streaming/jobs). Millrace now records the input count, output count and round-trip time of each executed transform for the last successful batch. Select a node to inspect its actual implementation, per-instance endpoints and measurements. A filter's input minus output explains dropped events. A slow round trip includes serialization, network transit, replica retries and operator work. It cannot isolate CPU time. Counters and source catalogs stay outside the recovery checkpoint.

## Design priorities

1. **Fence ownership before automating restarts.** Jet provides [membership-driven scaling and split-brain controls](https://docs.hazelcast.com/hazelcast/5.7/pipelines/configuring-jobs). Give each Millrace worker agent a stable ID and a fresh boot ID. Advertise capacity and supported runtimes through expiring registrations. Persist desired job revision, source identity, owner epoch and checkpoint head together under versioned ownership. A scheduler must atomically advance the epoch on takeover. Agents must reject stale assignments. An old coordinator must lose the ability to publish a checkpoint or acknowledge input. A delivery ID must stay stable across epochs so a receiving sink can deduplicate retries. Millrace now fences checkpoint publication with an owner boot ID, epoch and previous snapshot pointer in one Oxia CAS. Heartbeat expiry drives reassignment. Runtime-aware placement and downstream fencing of external effects still require work.
2. **Separate logical stages from execution placement.** Jet [compiles pipeline operations into a graph](https://docs.hazelcast.com/hazelcast/5.7/architecture/distributed-computing). Preserve stage IDs across deployments. Place adjacent stateless transforms of the same runtime together when capacity allows. Fuse their transport into one request while preserving per-stage counters. Keep a network boundary at key redistribution. Drain work at a checkpoint before moving logical shards. First compare CPU, bytes per batch and p99 latency with the existing coordinator path.
3. **Add bounded channels before increasing concurrency.** Jet's [cooperative execution model](https://docs.hazelcast.com/hazelcast/5.7/architecture/execution-engine) lets a full output queue suspend a producer. Limit each Millrace edge by bytes and outstanding batches, and expose blocked time. Keep slow Python and Java calls off the scheduling loop. Retain the current single in-flight batch as the baseline until a stalled sink test proves bounded memory and ordered replay.
4. **Add partition-aware source progress.** Jet [accounts for idle partitions when combining watermarks](https://docs.hazelcast.com/hazelcast/5.7/architecture/event-time-processing). Checkpoint an offset, watermark and idle marker per source partition. Use the minimum watermark across active partitions, never move backward, and hold time steady while all partitions are idle. Persist transitions to idle so replay makes the same decision. Route events returning behind a closed window to late output. Introduce this only alongside a partitioned source interface.
5. **Keep the delivery boundary explicit.** Jet's [fault tolerance guidance](https://docs.hazelcast.com/hazelcast/5.7/fault-tolerance/fault-tolerance) ties recovery to the source and destination contracts. With multiple inputs, align a barrier on each incoming edge before publishing state and offsets. Retain unacknowledged output. Never advance external source offsets before recovery is possible. A transactional or idempotent destination is still needed to suppress duplicate effects.

## Scheduler acceptance criteria

| Failure | Required result |
| --- | --- |
| Pause an old coordinator, elect its successor, then resume it | Only the successor can publish the next state or acknowledge upstream |
| Kill a worker while migrating shards | The recovered window sums match the serial oracle, with no missing receipts |
| Stop a sink after its durable write and before its reply | The same delivery ID is retried and memory stays bounded |
| Make one partition idle, then resume it with old events | The watermark stays monotonic and closed windows stay closed |
| Add a worker during a large batch | Placement changes at a checkpoint and no partial assignment runs |

The current live examples run separate processes on loopback. They do not establish behavior during host loss or a network partition.
