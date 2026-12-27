# Compose Python and Java operators

Start with [the Python builder](../sdk/python/millrace.py) or [the Java builder](../sdk/java/io/millrace/Pipeline.java). Each map, predicate or key selection becomes a separate addressable operator with a name. Window aggregation runs in Blood. The builders create local listeners on ephemeral ports and print a single job descriptor to stdout once bound. The hosts stay running until stopped. The [live launcher](../examples/live.py) connects the descriptor to the coordinator.

| Base class | Override | Result |
| --- | --- | --- |
| `MapOperator` | `map(event)` | A new event, or `None` / `null` to discard |
| `FilterOperator` | `keep(event)` | Pass the original event only when true |
| `KeyByOperator` | `key(event)` | Replace the key and preserve time and value |
| `SinkOperator` | `write(deliveryId, receipt)` | Return after durable persistence, throw on failure |

Compose instances in order with `.then(...)`, set a Blood window with `.window(...)` and optionally attach a local `.to(sink)`. A sink consumes a whole committed receipt on a separate listener. The examples also accept a remote journal address. Use either an attached sink or a remote sink for a single job. Function-based map, filter and key selection remain supported. Give each transform a unique stable name. Change the job revision when changing logic and start with compatible state.

```python
pipeline = (Pipeline("checkout-revenue")
    .then(Standardize("standardize"), ValidOrder("valid-order"),
          ApplyDiscount("net-cents"), ByRegion("by-region"))
    .window(5000, shards=8)
    .to(Journal(".state/checkout.log")))
pipeline.host(["local"])
```

```java
new Pipeline("thermal-alerts", "v1")
    .then(new ValidProbe(), new ToCelsius(), new Above(800),
          new ExcessHeat(800), new BySite())
    .window(10000, 8)
    .to(new Journal(java.nio.file.Path.of(".state/thermal.log")))
    .host(java.util.List.of("local"));
```

The complete classes live in [checkout.py](../examples/python/checkout.py) and [SensorAlerts.java](../examples/java/SensorAlerts.java).

## Launch a pipeline

Build the engine and Java classes with `make build java`. Run either complete example with its attached sink in a separate terminal.

```sh
mkdir -p .state
PYTHONPATH=sdk/python python3 examples/python/checkout.py --journal=.state/checkout.log local > .state/checkout.json
# Java alternative
java -cp .build/java SensorAlerts --journal=.state/thermal.log local > .state/thermal.json
```

With two reducers already listening on ports 7411 and 7412, start a matching journal sink on 7430. In another terminal, run one of these hosts. Use a different journal for each independent job.

```sh
PYTHONPATH=sdk/python python3 examples/python/checkout.py 127.0.0.1:7430 127.0.0.1:7411 127.0.0.1:7412 > .state/checkout.json
# Java alternative
java -cp .build/java SensorAlerts 127.0.0.1:7430 127.0.0.1:7411 127.0.0.1:7412 > .state/thermal.json
```

For the Python job, run the following in a separate terminal. A 10% discount on 1,000 cents produces a window sum of 900. Use a fresh job or advance offsets when repeating the example.

```sh
echo '{"offset":1,"watermark":5000,"events":[{"key":"east/store-7/10","ts":100,"value":1000}]}' | MILLRACE_MONITOR=1 .build/millrace run .state/checkout.json .state
```

For Java, a reading of 2,120 tenths of °F is 100°C, so this batch should emit an excess of 200 tenths of °C.

```sh
echo '{"offset":1,"watermark":10000,"events":[{"key":"site-2/probe-1","ts":100,"value":2120}]}' | MILLRACE_MONITOR=1 .build/millrace run .state/thermal.json .state
```
