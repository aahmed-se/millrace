# Millrace

A stream processor written in [Blood](https://github.com/anomalyco/blood). Write a pipeline in **Blood, Python or Java**, then deliver transformed records in order or compute keyed counts and sums in event-time windows. Run locally with one binary or distribute work across Blood agents coordinated by [oxia-blood](https://github.com/aahmed-se/oxia-blood).

```mermaid
flowchart LR
    input[Ordered batches] --> map[Map]
    map --> filter[Filter]
    filter --> key[Key by]
    key -->|stateful| window[Window]
    key -->|stateless| sink
    window --> sink[Journal sink]
```

**Status** · Experimental. Each job has one ordered source, one language and one in-flight batch. Use a trusted network. Transport is plaintext. An acknowledged sink provides at-least-once delivery, so destinations must tolerate repeated delivery IDs.

## Run your first job

Install [Blood 0.0.24 and Make](docs/build.md), then run the following commands.

```sh
git clone https://github.com/aahmed-se/millrace.git
cd millrace
make quickstart
```

The job reads [three small batches](examples/data/input.ndjson) with a one-second window. At offset 2, the east window sums to **9** and the west window sums to **2**. At offset 3, a west event arrives after its window has closed. Find it in `late`. Each run uses fresh temporary state.

Continue with the [hands-on tutorial](docs/tutorial.md) to inspect a checkpoint, replay a batch, run a real sink, and view the live pipeline.

## Try a pipeline

| Command | What to look for |
| --- | --- |
| `make example-stateless` | Send cleaned readings directly to a journal, preserving order |
| `make example-kv` | Reopen window state in a second process using the native Blood LSM store |
| `make demo` | Normalize and scale measurements with two Blood reducers |
| `make example-blood` | Convert meter pulses and journal 250 Wh with the native Blood SDK |
| `make example-python` | Validate orders, apply discounts and journal 1,201 cents for east |
| `make example-java` | Convert temperatures and journal 250 tenths of a degree of excess heat |
| `make dashboard` | Inspect all three jobs and hover over named streams to see records |
| `make cluster-dashboard` | Run three agents and adjust operator instances with Oxia |
| `make help` | List build, test and benchmark targets |

The live demos serve the [dashboard](http://127.0.0.1:7431/) on loopback. They use synthetic data and disposable state. The cluster demo needs an [Oxia server executable and the Blood client](docs/build.md#optional-oxia-adapter). Stop a demo with Ctrl+C.

## Choose how to keep state

Use a stateless pipeline to return ordered `events` after the last transform. Stateful pipelines close keyed windows using the watermark. Existing jobs keep the memory backend and durable snapshots. Set `"backend":"bloodkv"` to persist just the changed window shards with each new checkpoint. Both modes retain delivery and replay information.

The [state and recovery guide](docs/state.md) covers the three SDKs, optional object-store backups, and restoring a verified checkpoint to a new job directory.

## Name operators and streams

In the [Blood pipeline](examples/blood/grid.blood), the ID `watt-hours` stays stable for routing, recovery and scaling. The dashboard shows **Watt hours** on the operator and **usage.wh** on its outgoing connection.

```blood
.then(.Map { name: "watt-hours", apply: watt_hours })
.named("Watt hours").output("usage.wh")
```

The [Python](examples/python/checkout.py) and [Java](examples/java/SensorAlerts.java) builders use the same naming methods. Each language has a single example launcher. Operator files contain the business logic and pipeline composition.

## How it works

- The coordinator splits a batch across the selected operator replicas and reassembles replies in input order. Stateless reducers close keyed windows as the watermark advances.
- With a sink configured, the coordinator saves input before processing, commits a pending receipt, and records its acknowledgment. A restarted job resumes from its checkpoint.
- Agents use Oxia to coordinate assignments and fence stale writers. Backlog can increase concurrency within registered capacity. Manual counts apply at batch boundaries.
- The dashboard renders the logical topology in Blood compiled to WebAssembly. Record previews and scaling controls are opt-in for your own jobs.

## Documentation

| Start here | Continue with |
| --- | --- |
| [Build and test](docs/build.md) | [Runnable examples](examples/README.md) · [Tutorial](docs/tutorial.md) |
| [Blood, Python and Java operators](docs/operators.md) | [Standalone deployment](docs/deployment.md) · [Cluster setup](docs/cluster.md) |
| [Dashboard](docs/dashboard.md) | [Measurement and benchmarks](docs/benchmarks.md) |
| [Design and recovery](docs/design/README.md) | [Current limits](docs/design/limits.md) · [Jet design notes](docs/design/jet.md) · [Transport proposal](docs/design/transport.md) |

## Source map

Read [flow.blood](engine/flow.blood) for a batch transition, [delivery.blood](engine/delivery.blood) for durable delivery, and [scheduler.blood](engine/scheduler.blood) for placement. The [SDKs](sdk), [dashboard](web) and [tests](tests) live alongside the [engine](engine).
