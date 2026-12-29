# Pipeline state and object checkpoints

## Choose a pipeline

| Mode | Result in each receipt | State retained across batches |
| --- | --- | --- |
| `stateless` | `events` in source order after transforms and filtering | Source position, last input, receipt, delivery state and counters |
| `stateful` | `closed` counts and sums, `late` records and `open_count` | The same recovery information plus keyed event-time windows |

Both modes can have a sink. Both check offsets and nondecreasing watermarks. A stateless pipeline accepts a record with an old timestamp because it has no closed window. It skips reducers entirely. Stateless jobs omit `window_ms`, `shards` and `workers` or set them to zero, zero and an empty list. The dashboard connects the final transform directly to the sink. A stateful job uses the existing tumbling sum and count operator. User-defined operators still process one record at a time, without a persistent state API.

Try the [stateless Blood example](../examples/blood/clean.blood) with `make example-stateless`. It trims and normalizes the keys, drops the negative reading, scales the survivors to 40 and 20, and delivers both under `clean-readings/v1/1`. The [Python](../examples/python/clean.py) and [Java](../examples/java/Clean.java) examples implement the same pipeline. All three launchers accept `clean --journal=PATH` without reducer addresses.

| SDK | Stateless | Stateful with Blood KV |
| --- | --- | --- |
| Blood | `millrace_sdk.Pipeline.stateless("clean")` | `millrace_sdk.Pipeline.stateful("usage").window(1000, 4).state_backend("bloodkv")` |
| Python | `StatelessPipeline("clean")` | `StatefulPipeline("usage").window(1000, 4).state_backend("bloodkv")` |
| Java | `new StatelessPipeline("clean")` | `new StatefulPipeline("usage").window(1000, 4).stateBackend("bloodkv")` |

For existing jobs, `Pipeline` and descriptors without `mode` or `backend` default to `stateful` and `memory`. The memory backend keeps all windows in the coordinator and saves them inline in durable snapshots. Changing mode, backend, revision, logical shard count, window width or operator IDs requires a fresh job or a matching checkpoint. Reducer placement, display labels and the backup interval can change on standalone restart. Drain pending deliveries before upgrading. Receipts now include `events`, empty for window jobs.

## Resume a window from disk

Run `make example-kv` or inspect the [job](../examples/jobs/kv.json) between two runs.

```sh
make build
app=.build/millrace
job=examples/jobs/kv.json
state=$(mktemp -d)
head -1 examples/data/input.ndjson | "$app" run "$job" "$state"
"$app" inspect "$job" "$state"
tail -n +2 examples/data/input.ndjson | "$app" run "$job" "$state"
```

The first run leaves three windows open. The second process closes east at 9 and west at 2, then closes the next east window at 7. An empty batch can advance the watermark and close windows too. `inspect` reads all referenced windows to populate `open`. Stop the standalone KV writer before inspecting or manually exporting it.

The [storage adapter](../state) uses the [pure Blood LSM engine](https://github.com/anomalyco/blood/tree/41b020de0f8213cccfbd1d538d937ca0eb4b9c1a/pkg/kv) pinned in [package.lock](../package.lock). It stores the manifest at `head` and each nonempty logical shard at `s/N`. A reference contains a digest, a count and the earliest window end. The [coordinator](../engine/flow.blood) reads only shards with incoming events or a due window. A stable write batch commits changed shards, deletes emptied ones and advances the head together. Durable inbox and acknowledgment updates can change just the head. The DB lives at `STATE_DIR/JOB/kv`. Reopening the DB and serializing whole changed shards both have a cost. The [window limits](design/README.md) still apply.

In [Oxia mode](cluster.md), the authoritative checkpoint is the published shared manifest plus immutable `page-ID` files. An agent writes changed pages before publishing the head with the ownership and version checks. Its KV directory is a cache. Set `MILLRACE_KV_DIR` to a writable node-local directory on each agent, or use the default `cache-OWNER` under the shared job path. When a new owner needs a missing or stale slot it verifies the referenced shared page and fills its cache. Keep the shared storage available. Keep old pages while any retained manifest can reference them. Millrace has no automatic page or remote object garbage collector.

## Back up to object storage

Backups are optional. The coordinator always commits the live checkpoint on each transition. Use the separate [Blood object client](../objects/main.blood) for an HTTPS gateway or a command that issues presigned URLs. Test the full path with disposable data before relying on it. The integration tests use a loopback HTTP store.

```sh
make objects
export MILLRACE_OBJECT_CLIENT="$PWD/.build/millrace-objects"
export MILLRACE_OBJECT_SIGNER=/path/to/your-presigner
```

Supply exactly one endpoint option.

- `MILLRACE_OBJECT_SIGNER` names an executable. It receives `GET ID` or `PUT ID` as two arguments and writes one short-lived HTTPS URL to stdout. Sign the conditional header `If-None-Match: *` if your service requires it for PUT. Keep credentials out of descriptors, source files and logs.
- `MILLRACE_OBJECT_BASE` is an HTTPS prefix without a trailing slash. The client appends `/ID`. Restrict access at the gateway. The helper adds no authentication headers.

An absent object must return 404. The client reads and verifies existing objects, uploads only missing ones using conditional PUT and verifies a competing write on 412. It caps objects at 16 MiB. It buffers each object, and checking unchanged pages still transfers their contents. `MILLRACE_OBJECT_TEST_PORT` permits plain HTTP only to loopback for the test fixture. A custom `MILLRACE_OBJECT_CLIENT` can instead implement `put ID FILE` and `get ID FILE`, exiting zero only on success. Each call has a 60-second timeout. IDs are lowercase hex BLAKE3 digests derived with context `millrace state v1`. Treat manifests and pages as sensitive. A digest checks integrity given a trusted ID. Store IDs securely.

After the local exercise above, use a configured client and an empty destination.

```sh
id=$("$app" backup "$job" "$state") || exit 1
printf '%s\n' "$id"
fresh=$(mktemp -d)
"$app" restore "$job" "$fresh" "$id"
"$app" inspect "$job" "$fresh"
```

The [exporter](../engine/backup.blood) uploads all referenced pages before publishing the manifest. Save the manifest ID outside the job directory. There is no mutable remote latest pointer. Restore verifies the digest, compatible plan and every referenced shard before committing to a fresh standalone local job. It refuses to overwrite an existing checkpoint. For a cluster backup use the same job semantics with `metadata` set to `local`, remove `MILLRACE_OXIA_CLIENT` from the restore process and provide local or reachable reducer addresses for window jobs. Restore does not change a live Oxia head or recreate cluster inputs. Stop any competing producer before resuming output. Replay the durable source from the next uncommitted offset. An outstanding inbox or outbox resumes on startup, even with empty stdin. Sinks must deduplicate by delivery ID.

## Periodic backups

Set `checkpoint_every` in a job descriptor, `.checkpoint_every(100)` on a Blood or Python builder, or `.checkpointEvery(100)` in Java. Zero disables the feature. A value of 100 schedules an export at offsets 100, 200 and so on after processing and any sink acknowledgment. Configure the client on every eligible agent. Missing client configuration prevents the job from running. Each export runs synchronously and can delay the next batch. Success prints the manifest ID to stderr and writes `backup-OFFSET-ID` under the job directory. On transfer failure the engine logs the error and keeps its committed state. The next scheduled export is a new attempt. A crash can skip an export. Cluster failover always uses the fenced shared checkpoint. Object backups are for explicit recovery and can lag behind the source.
