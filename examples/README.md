# Example pipelines

Run commands from the repository root. Each finite example uses a new temporary directory and prints one JSON receipt per batch. The distributed examples start real processes on ephemeral loopback ports. The launcher checks the acknowledged receipts against the journals before cleaning up.

| Command | Input | Source | Expected result |
| --- | --- | --- | --- |
| `make quickstart` | [Measurements](data/input.ndjson) | [Local job](jobs/local.json) | Offset 2 closes east at 9 and west at 2 |
| `make demo` | [Measurements](data/input.ndjson) | [Normalize](python/normalize.py) and [scale](python/scale.py) | Offset 2 closes east at 90 and west at 30 |
| `make example-python` | [Orders](data/checkout.ndjson) | [Checkout](python/checkout.py) and [journal](python/journal.py) | Two east orders total 1,201 cents |
| `make example-java` | [Readings](data/thermal.ndjson) | [Sensor alerts](java/SensorAlerts.java) and [journal](java/Journal.java) | Two rack1 readings total 250 tenths of a degree |

Run `make examples` for all four. The [finite launcher](run.py) connects the jobs to their fixtures. The [live launcher](live.py) and [cluster launcher](cluster_demo.py) generate continuous synthetic data for the [dashboard](../docs/dashboard.md).

## Fixed endpoint descriptors

The [distributed job](jobs/cluster.json) expects two Blood reducers and two Python listeners. The [acknowledged job](jobs/reliable.json) uses a local reducer and a separate journal. The [Oxia job](jobs/oxia.json) adds shared checkpoint coordination to the distributed example. The [deployment guide](../docs/deployment.md) covers the listener commands. The [tutorial](../docs/tutorial.md) shows how to inspect a receipt and test recovery.
