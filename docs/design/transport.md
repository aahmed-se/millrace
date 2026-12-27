# Millrace transport direction

## Current implementation

The [Blood transport](../../engine/transport.blood) opens a TCP connection for one batch request and one response. Length prefixes are big-endian u32 values. An MR1 transform batch consists of timestamp, signed value and UTF-8 key rows. Reducers receive JSON with logical shard, window boundaries, prior state and events. The S1 request carries a receipt and stable delivery ID. The coordinator waits for the sink's durable acknowledgment before accepting the next transition. The full framing is in [DESIGN.md](README.md#protocol-and-limits).

## Proposed QUIC experiment

Keep placement and checkpoint publication in Oxia. Introduce an optional transport between Blood coordinators and Blood reducers first. Preserve MR1 and S1 over TCP so Python and Java operators keep the existing standard-library dependencies.

1. Encapsulate shard RPC behind a transport interface and benchmark the current path against a connection pool using identical request bodies. Measure handshake cost separately from serialization and checkpoint latency.
2. Use [Blood's QUIC package](https://github.com/anomalyco/blood/tree/v0.0.24/pkg/quic) for an opt-in prototype. It depends on ngtcp2 and OpenSSL. Maintain one authenticated connection per peer and open one reliable bidirectional stream per shard request. [QUIC streams](https://www.rfc-editor.org/rfc/rfc9000.html#section-2) have separate flow control and ordered bytes within each stream. Keep the 8 MiB payload limit and explicit request deadlines.
3. Version a Millrace envelope with message type, job, revision, owner epoch, offset, logical shard and request ID. Reject stale replies before merging results. Bound total in-flight bytes per peer and measure time blocked on flow control. Delivery IDs must remain independent of transport request IDs and ownership epochs.
4. Use verified server identities and explicit peer authorization. Blood 0.0.24's early QUIC package lacks client certificates and Windows support. Do not deploy a public listener without a reviewed authentication strategy. Transport acknowledgments alone cannot establish sink durability.
5. Test packet loss, reconnects, sustained queue growth, stopped nodes, duplicate requests, stale epochs and malformed lengths. Compare CPU, allocation, throughput, wire bytes and p95/p99 end-to-end latency against both TCP baselines across machines. Keep TCP as the default until the data justifies a change.

A later direct shuffle between operators would need separately coordinated barriers, channel replay and per-edge pressure accounting. QUIC alone would not provide those semantics. See [Flink's network architecture](https://flink.apache.org/2019/06/05/a-deep-dive-into-flinks-network-stack/) for the distinction between record serialization, buffering and task-to-task channels.
