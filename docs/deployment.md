# Run standalone jobs

## Run an acknowledged job

Build with `make build blood-sdk java`. In one terminal start **one** of these equivalent journal consumers. Use a dedicated journal path for this job. The example descriptor selects Python. If you choose another language, set the sink runtime to `Java` or `Blood` in a copy of the descriptor before the first run.

```sh
mkdir -p .state
PYTHONPATH=sdk/python python3 examples/python/launcher.py journal 127.0.0.1 7430 .state/journal.log
# Java alternative
java -cp .build/java Launcher journal 127.0.0.1 7430 .state/journal.log
# Blood alternative
.build/grid-usage journal 127.0.0.1 7430 .state/journal.log
```

In a second terminal, run the coordinator once on a fresh state directory.

```sh
.build/millrace run examples/jobs/reliable.json .state < examples/data/input.ndjson
.build/millrace inspect examples/jobs/reliable.json .state
cat .state/journal.log
```

Each journal line contains a stable delivery ID, a tab and a JSON receipt. The example consumers flush writes to disk before returning. They deliberately allow duplicate IDs so recovery is observable. Keep all replicas of a logical sink pointed at the same logical destination.

To test recovery, start the job with the sink offline. After retries fail, inspect the job, start a consumer and run the following. Startup drains pending work before it reads another input line.

```sh
.build/millrace run examples/jobs/reliable.json .state </dev/null
.build/millrace inspect examples/jobs/reliable.json .state
```

Only the accepted batch is recoverable from the coordinator. A redirected input file may contain later rows that the coordinator never accepted. Retain your input until its receipt arrives. Resume with the last uncertain offset and then the following offsets. Do not replay an entire file into a job that has already advanced past its first offset.

## Connect processes on different hosts

The coordinator uses the shared [Blood TCP transport](../engine/transport.blood) built on `std.sys.Net`. It processes one stage at a time, splits each batch across the selected replicas, and merges the replies in input order. Stateful jobs then fan out keyed partitions to reducers. [Stateless jobs](state.md) pass the ordered events to delivery directly. The workers do not forward data to each other. The transport uses a fresh connection and a four-byte big-endian length per request and response. There is a three-second RPC deadline. See [wire formats and limits](design/README.md#protocol-and-limits).

Use an isolated network. Each command below runs in a separate terminal from the project directory. Change loopback to the appropriate private IPs on separate hosts and update the endpoints in a copy of [cluster.json](../examples/jobs/cluster.json).

```sh
.build/millrace worker 127.0.0.1:7411
.build/millrace worker 127.0.0.1:7412
PYTHONPATH=sdk/python python3 examples/python/launcher.py normalize 127.0.0.1 7421
PYTHONPATH=sdk/python python3 examples/python/launcher.py scale 127.0.0.1 7422
.build/millrace run examples/jobs/cluster.json .state < examples/data/input.ndjson
```

For Java, replace `PYTHONPATH=sdk/python python3 examples/python/launcher.py` with `java -cp .build/java Launcher`. For Blood, use `.build/grid-usage`. Keep the `normalize` and `scale` arguments and set the runtime of each stage and any sink to the chosen language. Add the `sink` field from [reliable.json](../examples/jobs/reliable.json) before starting a new job for at-least-once delivery. [Blood](../sdk/blood/operators.blood), [Python](../sdk/python/millrace.py) and [Java](../sdk/java/io/millrace/Operator.java) support both transforms and sinks. A transform returns an event, or returns `.None`, `None` or `null` to drop it. Use pure deterministic transforms. A sink callback returns after a durable write and raises or throws on failure. Do not enqueue a write in memory and return early.
