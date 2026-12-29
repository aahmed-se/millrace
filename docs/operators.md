# Compose operators and name streams

Choose one language per job. A [stateless pipeline](state.md) returns the transformed events in order. A stateful pipeline aggregates them by key in a tumbling event-time window. Both support an optional sink. Each operator has a stable ID. Put `.named(...)` and `.output(...)` immediately after a step to label the operator and its outgoing stream.

## Blood

[Grid usage](../examples/blood/grid.blood) converts meter pulses to watt-hours. [The native SDK](../sdk/blood/operators.blood) uses typed function values for transforms and a service for durable delivery.

```blood
millrace_sdk.Pipeline.stateful("grid-usage")
    .then(.Map { name: "normalize", apply: normalize })
    .named("Clean meters").output("meters.clean")
    .then(.Filter { name: "valid-meter", keep: valid_meter })
    .named("Valid meter").output("meters.valid")
    .then(.Map { name: "watt-hours", apply: watt_hours })
    .named("Watt hours").output("usage.wh")
    .then(.KeyBy { name: "by-zone", key: zone })
    .named("By zone").output("usage.zone")
    .window(5000, 8).named("Zone totals").output("energy.5s")
```

Use the [example package](../examples/blood/package.blood) as a template for a local path dependency. The [launcher](../examples/blood/launcher.blood) provides `std.sys.Host`, `std.tasks.PoolTasks` and the [Journal layer](../examples/blood/journal.blood). It calls `grid().to("journal", path).named("Local journal").host(millrace_sdk.Host {})?` for an attached sink. The default host binds an ephemeral loopback port and uses a local reducer. Set `Host.bind` to a reachable IP and port when deploying on another machine. Each copy of the Blood host uses one listener and dispatches by operator ID.

## Python

The [checkout example](../examples/python/checkout.py) subclasses the [SDK base classes](../sdk/python/millrace.py). The factory returns a pipeline so the [launcher](../examples/python/launcher.py) can choose its sink and workers.

```python
def checkout() -> Pipeline:
    return (StatefulPipeline("checkout-revenue")
            .then(Standardize("standardize")).named("Clean orders").output("orders.clean")
            .then(ValidOrder("valid-order")).named("Valid order").output("orders.valid")
            .then(ApplyDiscount("net-cents")).named("Net cents").output("orders.net")
            .then(ByRegion("by-region")).named("By region").output("orders.regional")
            .window(5000, shards=8).named("Revenue").output("revenue.5s"))
```

## Java

In [SensorAlerts](../examples/java/SensorAlerts.java), each operator passes its stable ID to its base class constructor. The [launcher](../examples/java/Launcher.java) calls the factory and hosts the [pipeline](../sdk/java/io/millrace/Pipeline.java).

```java
public static Pipeline pipeline() {
    long threshold = 800;
    return new StatefulPipeline("thermal-alerts", "v1")
        .then(new ValidProbe()).named("Check probe").output("probes.valid")
        .then(new ToCelsius()).named("To Celsius").output("celsius")
        .then(new Above(threshold)).named("Above 80°C").output("alerts.hot")
        .then(new ExcessHeat(threshold)).named("Excess heat").output("excess")
        .then(new BySite()).named("By site").output("alerts.site")
        .window(10000, 8).named("Site totals").output("heat.10s");
}
```

## Operator contract

| Blood | Python and Java | Result |
| --- | --- | --- |
| `.Map` | `MapOperator.map(event)` | A new event, or `.None` / `None` / `null` to discard |
| `.Filter` | `FilterOperator.keep(event)` | Keep the original record when true |
| `.KeyBy` | `KeyByOperator.key(event)` | Replace only the key |
| `SinkOperator` layer | `SinkOperator.write(deliveryId, receipt)` | Persist the whole receipt before returning |

Keep transforms deterministic. A sink must signal failure if it cannot finish a write. Blood's sink receives its configuration as the first argument. The host acknowledges only successful writes. An interrupted acknowledgment can lead to redelivery, so use the delivery ID to handle duplicates.

## Names and identity

- Give each operator and sink a unique ID of 1–64 ASCII letters, digits, underscores or hyphens. Millrace uses the ID for routing, checkpoints, source lookup and scaling. Keep IDs stable across retries. Change the job revision when the computation changes.
- `.named("Net cents")` sets the display name. `.output("orders.net")` names the one stream that feeds the next step. The dashboard shows both in the topology and inspector. Jobs stay linear. A stream name does not create a topic or branch.
- Before the first transform these calls label the input. After `.then(...)` they label the last operator added. After `.window(...)` they label the aggregate and its output. An attached `.to(...)` sink accepts `.named(...)` only.
- Use nonblank labels up to 64 UTF-8 bytes without ASCII control characters. Each output stream name must be unique within the job. Omit the labels for automatic operator titles and unnamed edges.

A handwritten descriptor can include an optional `labels` array. Its keys are transform IDs or the reserved IDs `@input`, `@window` and `@sink`. A label can include a name, a stream or both.

```json
{"labels":[{"operator":"net-cents","name":"Net cents","stream":"orders.net"}]}
```

Standalone checkpoint identity excludes these labels. Cluster submission compares the entire descriptor, so choose your labels before submission and use a fresh job identity for a changed definition.

## Run a pipeline by hand

Run `make example-blood`, `make example-python` or `make example-java` for a self-contained run. To inspect the job descriptor, start a host in one terminal. Choose **one** command after creating the state directory. Each host publishes its descriptor once the listener is ready and stays running.

```sh
make build blood-sdk java
mkdir -p .state
.build/grid-usage grid --journal=.state/grid.log local > .state/grid.json
PYTHONPATH=sdk/python python3 examples/python/launcher.py checkout --journal=.state/checkout.log local > .state/checkout.json
java -cp .build/java Launcher thermal --journal=.state/thermal.log local > .state/thermal.json
```

Run the matching coordinator command in a second terminal. Check the receipt against the journal, then stop the host with Ctrl+C.

```sh
.build/millrace run .state/grid.json .state < examples/data/grid.ndjson
.build/millrace run .state/checkout.json .state < examples/data/checkout.ndjson
.build/millrace run .state/thermal.json .state < examples/data/thermal.ndjson
```

Replace `--journal=PATH` with `-` for stdout delivery or a matching journal address such as `127.0.0.1:7430` for a remote sink. To use remote reducers, replace `local` with their space-separated addresses. The [deployment guide](deployment.md) shows the individual listeners.
