# Monitor live jobs

Run `make dashboard` and open [the local monitor](http://127.0.0.1:7431/). This starts three example coordinators, two shared Blood workers, Blood, Python and Java transform hosts and three journal sinks. All three jobs process continuously generated **synthetic** events and wait for real durable sink acknowledgements. The demo uses temporary directories. Stop it with Ctrl+C to clean up the jobs, listeners and example state. Use `PORT=7432` to change the listener.

| Example | Transformation | Window output |
| --- | --- | --- |
| [Grid usage](../examples/blood/grid.blood) · Blood | Validate meters, convert pulses to watt-hours and group by zone | 5-second count and sum in Wh |
| [Checkout revenue](../examples/python/checkout.py) · Python | Normalize region/store/discount, validate order, calculate discounted cents and group by region | 5-second count and net revenue in cents |
| [Thermal alerts](../examples/java/SensorAlerts.java) · Java | Validate probes, convert tenths of °F to tenths of °C, keep readings above 80°C, compute excess and group by site | 10-second count and sum of excess in tenths of °C |

## Inspect a pipeline

The topology shows the logical path from input through transforms to delivery. A [stateful job](state.md) includes a window operator and shows the state backend. Stateless jobs show event previews at the sink and count output records. Each × count is the selected parallelism. [Operator and stream names](operators.md#names-and-identity) appear on nodes and connections. Select **Watt hours** in Grid usage to compare `meters.valid` with `usage.wh`. The inspector retains the stable ID for source lookup and scaling. Hover over an operator or a connection for a sample, or select it to keep the inspector open as records arrive. Operators show input and output, timings, per-instance requests and source when available. Connections show the upstream output and links to both operators. Window previews retain the most recent observed emission with its batch number. Use Escape to close. Pause freezes only the display. The Cluster view keeps track of the physical nodes.

In `make cluster-dashboard`, use **−** or **+** on a transform or Window to set its instance count. **Auto** hands it back to the backlog controller. The ordered input and acknowledged sink remain serial. The selected count can exceed the actual requests in a small batch. Retries can also redirect a request to a different endpoint. Inspect **Last batch requests** for the actual transform traffic.

The monitor samples cumulative counters every second. Input and after-filter rates use observed elapsed time and exclude replays. Batch latency includes the coordinator's checkpoint and sink work. The graph represents configured routing. Failovers count extra reducer attempts on successful transitions. The dashboard cannot establish the health of each individual endpoint.

## Monitor an existing job

For your own workloads, run `make ui STATE=.state` and start coordinators with `MILLRACE_MONITOR=1`, for example `MILLRACE_MONITOR=1 .build/millrace run examples/jobs/local.json .state < examples/data/input.ndjson`. Use a fresh state directory for the example. The UI reads each job's atomic `monitor.json` snapshot. By default it exposes only topology, endpoints and counters to local clients. A process that stops posting for five seconds is shown as idle unless it reported an exit. A finite job can finish between samples. Its totals remain visible but the server cannot reconstruct past rates. Up to 900 samples stay in server memory and reset when it restarts.

## Record visibility

Both synthetic demos enable record previews. For other jobs set `MILLRACE_PREVIEW=1` on the agents or monitored coordinator and pass `PREVIEW=1` to `make ui`. Capture writes up to three records per stream to the monitor file, including keys, values and timestamps. Limit access to the state directory. With previews enabled the local HTTP API can expose these records to other local users. Leave capture and display off for sensitive jobs. To enable scaling on a local cluster monitor, see [operator controls](cluster.md#operator-controls).

## How the dashboard works

The [Blood UI package](../web/package.blood) builds to a browser WebAssembly module. The [Blood view](../web/page.blood), [chart](../web/chart.blood), [topology](../web/topology.blood), [inspector](../web/preview.blood), [source reader](../web/source.blood) and [interaction state](../web/bridge.blood) use the dark palette from Blood’s [ui.tokens](https://github.com/anomalyco/blood/tree/v0.0.24/pkg/ui/tokens) and escaping from [html](https://github.com/anomalyco/blood/tree/v0.0.24/pkg/html). They emit semantic HTML and SVG so the browser can handle text selection, native controls and scrolling. The JavaScript host loads Wasm, polls the loopback server, passes browser events and updates the DOM. The Python standard library collects metrics and serves files. The UI needs a browser with WebAssembly. No npm install is required.

Building the web module needs Blood 0.0.24 and `wasm-ld`. Make detects versioned Homebrew lld installations. Override `WASM_LD_DIR` if necessary. The first build fetches two official dependencies pinned in [the lockfile](../web/package.lock). `make web-test` runs Blood tests and uses Node.js to verify the compiled browser module.

## Source visibility

The demo loads [dashboard.sources.json](../dashboard.sources.json) once at startup. Normal `make ui` exposes **no source by default**. To supply local code, run `make ui STATE=.state SOURCES=dashboard.sources.json` with your own reviewed manifest. Each entry specifies a job, revision and mapping from stage name to a file and symbol. Reserved names are `@input`, `@window` and `@sink`. For example,

```json
[{"job":"checkout-revenue","revision":"v1","nodes":{"net-cents":["examples/python/checkout.py","ApplyDiscount"]}}]
```

The source reader supports top-level Python functions/classes and conventionally indented Java classes and Blood functions. For other layouts, provide an inclusive line range such as `["examples/python/checkout.py","ApplyDiscount",19,22]`. All files must be beneath the manifest directory. Local clients can read all registered snippets at `/api/sources`. Omit secrets. No HTTP request chooses a filesystem path. A source catalog captures local files when the monitor starts. It does not verify deployed binaries. Rebuild, update the revision and restart the monitor when behavior changes.
