# Run from the repository root. Only the requested components are built.
BLOOD ?= blood
PYTHON ?= python3
JAVAC ?= javac
NODE ?= node
PORT ?= 7431
STATE ?= .state
APP := .build/millrace
WASM := .build/dashboard.wasm
GRID := .build/grid-usage
JAVA_STAMP := .build/java/.compiled
JAVA_SOURCES := $(wildcard sdk/java/io/millrace/*.java examples/java/*.java)
export PYTHONDONTWRITEBYTECODE := 1

# Override these for toolchains outside PATH or Homebrew.
WASM_LD_DIR ?= $(firstword $(dir $(wildcard /opt/homebrew/opt/lld/bin/wasm-ld /opt/homebrew/opt/lld@*/bin/wasm-ld /usr/local/opt/lld*/bin/wasm-ld)))
PYTHON315 ?= python3.15
JAVA27_HOME ?= $(firstword $(wildcard /opt/homebrew/opt/openjdk@27 /usr/local/opt/openjdk@27))
OXIA_SRC ?= ../oxia
OXIA_BIN ?= $(if $(wildcard $(OXIA_SRC)/bin/oxia),$(abspath $(OXIA_SRC)/bin/oxia),oxia)
OXIA_CLIENT ?= $(or $(OXIA_BLOOD),$(firstword $(abspath $(wildcard ../oxia-blood/oxia-blood))),oxia-blood)
OXIA_ENV = OXIA_BIN="$(OXIA_BIN)" OXIA_BLOOD="$(OXIA_CLIENT)"
UI_ARGS = --port "$(PORT)" --state "$(STATE)" $(if $(SOURCES),--sources "$(SOURCES)") \
          $(if $(CLUSTER),--cluster "$(CLUSTER)") $(if $(filter 1,$(PREVIEW)),--preview) \
          $(if $(filter 1,$(CONTROLS)),--controls)

.PHONY: all build help blood-sdk java web-build clean
.PHONY: quickstart demo example-blood example-python example-java examples ui dashboard cluster-dashboard
.PHONY: check integration web-test docs-test test test-oxia test-cluster test-all test-latest bench

all: build

help:
	@printf '%s\n' \
	  'make build              Build the Blood coordinator and worker' \
	  'make quickstart         Run three local batches with temporary state' \
	  'make examples           Run the local, distributed, Blood, Python and Java examples' \
	  'make example-blood      Run grid usage with a native Blood journal' \
	  'make example-python     Run checkout revenue with a journal sink' \
	  'make example-java       Run thermal alerts with a journal sink' \
	  'make dashboard          Monitor three synthetic jobs on loopback' \
	  'make cluster-dashboard  Start three agents, three jobs and disposable Oxia' \
	  'make ui                 Monitor an existing STATE directory' \
	  'make check              Check, test and lint the Blood engine' \
	  'make test               Test the engine, SDKs, dashboard, examples and docs' \
	  'make test-all           Also run Oxia and cluster tests' \
	  'make test-latest        Require Python 3.15 and JDK 27 for the full suite' \
	  'make bench              Measure loopback throughput and latency' \
	  'make bench-cluster      Measure cluster batch time and snapshot growth' \
	  'make clean              Remove generated files in .build only'

build: $(APP)
$(APP): $(wildcard engine/*.blood) Makefile
	mkdir -p .build
	cd engine && $(BLOOD) build millrace.main --opt 2 -o ../$@

blood-sdk: $(GRID)
$(GRID): workspace.blood $(wildcard sdk/blood/*.blood examples/blood/*.blood) Makefile
	mkdir -p .build
	$(BLOOD) build grid_usage.main --opt 2 -o $@

java: $(JAVA_STAMP)
$(JAVA_STAMP): $(JAVA_SOURCES) Makefile
	mkdir -p .build/java
	$(JAVAC) -encoding UTF-8 --release 17 -d .build/java $(JAVA_SOURCES)
	touch $@

web-build: $(WASM)
$(WASM): $(wildcard web/*.blood) web/package.lock Makefile
	mkdir -p .build
	cd web && $(BLOOD) pkg fetch
	cd web && PATH="$(if $(WASM_LD_DIR),$(WASM_LD_DIR):)$$PATH" $(BLOOD) build dashboard.draw --target wasm32-unknown-unknown --emit cdylib --opt 2 -o ../$@

clean:
	rm -rf .build

# Finite examples and live monitors
quickstart: build
	@set -eu; d=$$(mktemp -d); trap 'rm -rf "$$d"' EXIT; \
	  $(APP) run examples/jobs/local.json "$$d" < examples/data/input.ndjson

demo: build
	$(PYTHON) examples/run.py distributed

# Only native executables and the shell participate in this example.
example-blood: build blood-sdk
	@set -eu; d=$$(mktemp -d); \
	  $(GRID) grid --journal="$$d/journal" local > "$$d/job" & pid=$$!; \
	  trap 'kill "$$pid" 2>/dev/null || :; wait "$$pid" 2>/dev/null || :; rm -rf "$$d"' EXIT; \
	  n=0; until grep -q '^{' "$$d/job" 2>/dev/null; do \
	    kill -0 "$$pid"; n=$$((n+1)); test "$$n" -lt 100; sleep .05; done; \
	  $(APP) run "$$d/job" "$$d" < examples/data/grid.ndjson > "$$d/result"; \
	  cat "$$d/result"; grep -q '"sum":250' "$$d/result"; \
	  test "$$(cut -f1 "$$d/journal")" = grid-usage/v1/1; \
	  cut -f2- "$$d/journal" | cmp - "$$d/result"; echo 'Acknowledged grid-usage/v1/1' >&2

example-python: build
	$(PYTHON) examples/run.py checkout

example-java: build java
	$(PYTHON) examples/run.py thermal

examples: quickstart demo example-blood example-python example-java

ui: web-build $(if $(CLUSTER),build)
	$(PYTHON) web/server.py $(UI_ARGS)

dashboard: build blood-sdk java web-build
	$(PYTHON) web/server.py --demo --port "$(PORT)"

cluster-dashboard: build blood-sdk java web-build
	$(OXIA_ENV) $(PYTHON) web/server.py --cluster-demo --port "$(PORT)"

# Test groups
check:
	$(BLOOD) check && $(BLOOD) test && $(BLOOD) lint
	cd engine && $(BLOOD) check && $(BLOOD) test && $(BLOOD) lint

integration: build blood-sdk java web-build
	$(PYTHON) tests/integration.py
	$(PYTHON) tests/connections.py
	$(PYTHON) tests/delivery.py
	$(PYTHON) tests/dashboard.py

web-test: web-build
	cd web && $(BLOOD) check && $(BLOOD) test && $(BLOOD) lint
	$(NODE) tests/dashboard.mjs

docs-test: build
	$(PYTHON) tests/docs.py

test: check integration web-test docs-test examples

test-oxia: build blood-sdk java
	$(OXIA_ENV) $(PYTHON) tests/oxia_test.py

test-cluster: build
	$(OXIA_ENV) $(PYTHON) tests/cluster.py

test-all: test test-oxia test-cluster

test-latest:
	@set -eu; \
	if [ -n "$(JAVA27_HOME)" ]; then export PATH="$(JAVA27_HOME)/bin:$$PATH"; fi; \
	$(PYTHON315) -c 'import sys; print(sys.version); assert sys.version_info[:2] == (3,15) and sys.version_info.releaselevel == "final"'; \
	java --version | head -1 | grep -E '^(openjdk|java) 27([. ]|$$)'; \
	javac -version | grep -E '^javac 27([.]|$$)'; \
	$(MAKE) -B test-all PYTHON="$(PYTHON315)" JAVAC=javac

bench: build java
	$(PYTHON) tests/bench.py

.PHONY: bench-cluster
bench-cluster: build
	$(OXIA_ENV) $(PYTHON) tests/cluster_bench.py
