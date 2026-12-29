# Tutorial · From a batch to an acknowledged stream

Start in the Millrace repository root. The first three exercises use [Blood 0.0.24 and Make](build.md). The next exercises add Python, Java and the dashboard. All times below are milliseconds.

## 1. Close a window

```sh
make quickstart
```

Open [the input](../examples/data/input.ndjson) and compare each line with its receipt. An event has a string `key`, an event timestamp `ts` and a signed integer `value`. A batch has a sequential `offset` and a `watermark` that says how far event time can advance.

| Offset | Watermark | What the receipt means |
| ---: | ---: | --- |
| 1 | 600 | Three windows remain open. The east event at 1,100 belongs to the next second. |
| 2 | 1,000 | Two east values sum to 9. Two west values sum to 2. The later east window stays open. |
| 3 | 2,000 | The later east window closes with 7. A west value of 6 at time 900 appears in `late`. |

The engine processes a batch against the previous watermark and then advances time. The interval [0, 1000) includes 0 and excludes 1000. Finishing the input stream leaves any remaining open windows intact.

Run `make example-stateless` to see a pipeline that delivers its transformed records directly. Try `make example-kv` for the same three batches as the quickstart with a restart after the first batch. The [state guide](state.md) explains how to restore a backup.

## 2. Keep state across a restart

Build the engine, create an isolated directory and run only the first two lines. Keep the same shell for the rest of this exercise.

```sh
make build
state=$(mktemp -d)
job=examples/jobs/local.json
input=examples/data/input.ndjson
head -n 2 "$input" | .build/millrace run "$job" "$state"
.build/millrace inspect "$job" "$state"
```

Find offset 2 and the open east window in the saved checkpoint. Pretend the coordinator stopped just before your program received the second receipt. Resend the last uncertain line and continue.

```sh
sed -n '2p' "$input" | .build/millrace run "$job" "$state"
tail -n 1 "$input" | .build/millrace run "$job" "$state"
```

The repeated line returns the same receipt. The following line produces offset 3. Millrace rejects a different batch at the same offset. Keep the original input until your application has received its receipt.

Try an empty batch that advances the watermark. The offset must still advance by one.

```sh
printf '%s\n' '{"offset":4,"watermark":3000,"events":[]}' | .build/millrace run "$job" "$state"
```

Inspect the checkpoint again or discard the temporary tutorial directory when finished.

## 3. Convert meter pulses with Blood

```sh
make example-blood
```

Open [the native pipeline](../examples/blood/grid.blood) and [its four readings](../examples/data/grid.ndjson). One count is negative and one meter key lacks a slash. The valid meters contribute 18 and 7 pulses. At 10 Wh per pulse the east zone contributes **250 Wh**. The [journal](../examples/blood/journal.blood) syncs the receipt before acknowledging `grid-usage/v1/1`. The example checks the recorded ID and compares the entire receipt.

Find `.named("Watt hours").output("usage.wh")` in the pipeline. The operator has the stable ID `watt-hours`. Its output becomes the input to **By zone**. The [launcher](../examples/blood/launcher.blood) supplies the host and journal separately.

## 4. Follow an order through Python operators

```sh
make example-python
```

The [checkout pipeline](../examples/python/checkout.py) reads [four orders](../examples/data/checkout.ndjson). Standardize normalizes the three-part key. ValidOrder checks the price and discount. ApplyDiscount rounds the result to cents. ByRegion replaces each key with its region before the five-second window.

The first order contributes 900 cents after a 10% discount. The second contributes 301. One order has a 105% discount and one has an invalid key. Look for `filtered: 2`, a count of 2, and a sum of 1,201. The launcher verifies that [the journal](../examples/python/journal.py) received the same receipt with delivery ID `checkout-revenue/v1/1`.

## 5. Follow temperature readings through Java operators

```sh
make example-java
```

Read [SensorAlerts.java](../examples/java/SensorAlerts.java) alongside [the readings](../examples/data/thermal.ndjson). The pipeline converts tenths of a degree Fahrenheit to tenths of a degree Celsius. Two valid readings of 100°C and 85°C exceed 80°C by a combined 25°C. A reading exactly at 80°C is filtered out. The fourth reading is outside the accepted range. The receipt reports `rack1`, count 2 and sum 250.

All three languages use the same [operator model](operators.md). Try changing the Java threshold in the example and predicting the result before running it. The finite launcher checks the shipped result, so update its expectation for your experiment and restore both changes afterwards.

## 6. Inspect a live job

```sh
make dashboard
```

Open [Checkout revenue](http://127.0.0.1:7431/#checkout-revenue). Hover over **orders.valid** between **Valid order** and **Net cents** to see a gross price. Click the connection and select **To · Net cents**. Compare its input and output keys and values. Use **View source** to find the rounding calculation. Press Escape to close the inspector.

Click **revenue.5s** between **Revenue** and **Journal**. A new aggregate appears when event time crosses a window boundary. The inspector labels the latest observed emission with its original batch number. Stop the demo with Ctrl+C.

## 7. Change parallelism

Once the [Oxia dependencies](build.md#optional-oxia-adapter) are built, run `make cluster-dashboard`. Open the same job and select **Net cents**. Use **+** or **−** within the available capacity. Watch **Last batch requests** on the next batch to see how the rows are divided across endpoints. Choose **Auto** to resume backlog-based scaling.

The **Cluster** view shows placement, queue depth, and control-record size. Stop the demo with Ctrl+C. To explore failure recovery, use the [offline sink exercise](deployment.md#run-an-acknowledged-job) or run `make test-cluster` on disposable infrastructure.
