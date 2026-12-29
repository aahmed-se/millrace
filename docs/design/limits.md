# Reliability and performance review

This review covers the current process-per-call Oxia client, shared checkpoint files and bounded connection readers. The [benchmark harness](../benchmarks.md) makes the timing and growth observations reproducible.

## Idle connections

The previous reducer and SDK servers accepted one connection and read it to completion before accepting another. One idle peer could consume the three-second RPC deadline.

The [Blood reducer](../../engine/transport.blood), [native pipeline host](../../sdk/blood/host.blood), [Python host](../../sdk/python/millrace.py) and [Java host](../../sdk/java/io/millrace/Operator.java) now use four concurrent socket readers per endpoint. The reducer operates on independent partitions. Each SDK serializes calls into the operator or sink, preserving the existing callback contract. This bounds the number of frames in progress. Four stalled readers can still delay service. The listeners belong on trusted networks.

[The regression test](../../tests/connections.py) holds two unfinished connections open at each endpoint while a valid batch uses a single Blood reducer, two transforms and an acknowledged journal. It checks that all three language variants finish before a single three-second timeout and verifies the persisted receipt.

## Cluster overhead

An uncontended acknowledged batch publishes three immutable checkpoints. Each [publication](../../engine/coordination.blood) reads the board and conditionally updates it. [Delivery](../../engine/delivery.blood) also checks ownership before sending the receipt. That makes **seven client launches inside the timer** and an additional assignment read at the beginning of a slot tick. Heartbeats, retries and conflicts can add calls.

In the measured run, metadata and snapshot writes consumed 84.9% of the timed interval. Transform replicas only divide the transform work. The existing autoscaler sees job backlog and may add replicas when storage or coordination is slow. Check phase timings before increasing parallelism.

The next experiment is to keep an Oxia channel open across calls. Compare the result against `make bench-cluster` and rerun stale-owner, lost-ACK and conflicting-write tests. Preserve the ownership check before delivery and the version check on every publication. A shared channel also needs explicit reconnect and shard reassignment behavior.

## Control record capacity

A cluster has both a 64-job count limit and a 49,152-byte serialized control record limit. The first limit reached wins. The record includes membership, job descriptors, endpoints, assignment fields, scaling state and head pointers. The measured checkout assignment grew from 1,569 bytes in the earlier run to 1,925 bytes with five named outputs. With that small membership, about 25 such assignments fit before allowing for growth. Operator names and stream labels share this budget with replica addresses. Longer descriptors can exhaust space much sooner.

Use `millrace cluster GROUP` to compare `board_bytes` with `board_limit`. The dashboard flags usage at 80%. Leave room for longer owner IDs, checkpoint names, counters and membership changes. A full record can prevent a heartbeat or publication. Use separate groups for independent deployments. Moving immutable descriptors out of the board is a future option, provided the referenced revision is validated before executing work.

## Snapshot retention

A cluster job with a sink creates one immutable file for the durable inbox, another for the unacknowledged receipt and a third for confirmation. Retries can leave additional unpublished files. Inputs, output receipts and journal entries also consume disk. Standalone memory jobs replace `latest`. Standalone Blood KV jobs keep a head and mutable logical slots inside their LSM directory. In a cluster, [Blood KV](../state.md) adds content-addressed pages to shared storage. Retain every page referenced by any checkpoint you keep. Optional remote backups have their own retention requirements.

There is no automatic production garbage collector. Only the disposable demo prunes its own files. Age alone cannot establish that a snapshot is safe to delete. A reader may still hold an older head and a writer may be between file creation and publication. Monitor volume growth and provision space for retained snapshots, inputs and outputs. A future collector must preserve live heads, in-flight writers and active readers across retries and failover. Test recovery from every delivery phase before enabling reclamation.

## Operating boundaries

Transport is plaintext and unauthenticated. There is no automatic poison-batch bypass. A permanently failing transform stops progress until the input or implementation issue is resolved. The integration suite uses independent processes on one host. Network partition behavior, multi-host filesystem durability and power loss remain unverified.
