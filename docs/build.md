# Build and test Millrace

Run Make from the repository root. The [root workspace](../workspace.blood) contains the [engine](../engine/package.blood), [Blood KV adapter](../state/package.blood), [native SDK](../sdk/blood/package.blood) and [grid example](../examples/blood/package.blood). The [web UI](../web/package.blood) and [object client](../objects/package.blood) build separately. Use Blood 0.0.24 and allow network access for the initial locked package fetch. The engine uses the upstream pure Blood `kv` package. It needs no RocksDB installation.

## Choose a target

| Target | Prerequisites |
| --- | --- |
| `make build`, `make quickstart`, `make blood-sdk`, `make example-blood`, `make check` | Blood 0.0.24, native toolchain, GNU Make |
| `make example-stateless`, `make example-kv`, `make objects` | Same as `make build` |
| `make demo`, `make example-python` | Engine prerequisites and Python 3.10+ |
| `make example-java`, `make examples` | Also a JDK 17+ with `java` and `javac` on PATH |
| `make web-build` | Blood, `wasm-ld` and network access for the initial locked package fetch |
| `make dashboard` | Examples and web prerequisites |
| `make test` | All of the above and Node.js 20+ for the compiled WebAssembly tests |
| `make test-all`, `make cluster-dashboard` | Also the Oxia server and client described below |

The reference environment is Apple silicon macOS with Python 3.15 and JDK 27. Java compilation targets release 17. The process runners use POSIX signals and pipes. Native Windows is untested.

## Build the engine

Use the [pinned Blood release](https://github.com/anomalyco/blood/releases/tag/v0.0.24). On macOS, install Xcode Command Line Tools if needed. If you use the upstream installer, download and review the pinned script first.

```sh
curl -fsSL https://raw.githubusercontent.com/anomalyco/blood/v0.0.24/tools/install/install.sh -o /tmp/install-blood-0.0.24.sh
less /tmp/install-blood-0.0.24.sh
sh /tmp/install-blood-0.0.24.sh --version 0.0.24
export PATH="$HOME/.blood/bin:$PATH"
blood --version
make build check
.build/millrace --help
make quickstart
make example-blood
```

`make build` produces `.build/millrace`. `make objects` builds `.build/millrace-objects` for [optional object checkpoints](state.md). `make blood-sdk` compiles the native pipeline and launcher to `.build/grid-usage`. `make java` compiles the SDK and examples to `.build/java`. `make web-build` produces `.build/dashboard.wasm`. The Makefile detects Homebrew's `lld` installation. Set `WASM_LD_DIR` to the directory containing `wasm-ld` if necessary. No npm or pip install is needed.

```sh
make examples
make test
make dashboard PORT=7431
```

`make clean` removes the generated `.build` directory. It leaves job state, journals and the Blood package cache intact. Run `make help` to list the available targets.

## Optional Oxia adapter

Use [oxia-blood v0.1.1](https://github.com/aahmed-se/oxia-blood/tree/1df272e922cf9c977008130d9506659bf6c4a85c) and the official [Oxia server](https://github.com/oxia-db/oxia). The following setup builds both in new sibling directories. Skip the clone and checkout for projects you already have. Building this Oxia revision from source needs Go 1.26 or later.

```sh
git clone https://github.com/oxia-db/oxia.git ../oxia
git -C ../oxia checkout --detach 9011f11ffee385e6133b43e72ab5f3796768689e
make -C ../oxia build
git clone https://github.com/aahmed-se/oxia-blood.git ../oxia-blood
git -C ../oxia-blood checkout --detach 1df272e922cf9c977008130d9506659bf6c4a85c
(cd ../oxia-blood && OXIA_BIN="$PWD/../oxia/bin/oxia" ./build.sh test)
make test-oxia test-cluster
make cluster-dashboard
```

Make detects `../oxia/bin/oxia` and `../oxia-blood/oxia-blood`, then falls back to PATH. For other locations pass absolute paths with `OXIA_BIN` and `OXIA_CLIENT`. The earlier `OXIA_BLOOD` variable remains supported. For an existing cluster, the runtime itself uses `MILLRACE_OXIA_CLIENT` and `OXIA_ADDR`. See [cluster setup](cluster.md).

## Verify a change

`make check` runs Blood checks, tests and lint in the root workspace. `make test` adds SDK integration, idle-connection regression tests, journal recovery, Blood KV restart, loopback object backup and restore, dashboard rendering, documentation checks and all finite examples. `make test-all` adds real Oxia and agent failover. All network tests start isolated services on loopback.

`make test-latest` forces a rebuild of the full suite and checks for Python 3.15 and JDK 27. Set `PYTHON315` and `JAVA27_HOME` to override detection. For other supported local installations use `make test PYTHON=python3` with the desired JDK on PATH. Run [the benchmarks](benchmarks.md) separately from the test suite.
