set shell := ["bash", "-eu", "-o", "pipefail", "-c"]
set dotenv-load := false

export PATH := env("HOME") + "/.cargo/bin:" + env("HOME") + "/.local/bin:" + env("PATH")

# The scenarios `just bench-code` counts, one benchmark file each. Every one of them is gated: a run
# against a baseline holds it to the instruction limit, and every run holds it to its allocation
# floor.
code_benches := "--bench consume --bench reply --bench batch --bench list --bench pubsub --bench pipeline_stream --bench pipeline_list --bench pipeline_pubsub --bench pipeline_pattern"

default: check

check:
    cargo fmt --all -- --check
    # The benchmark package is left out of the all-features legs on purpose: it is built with the
    # feature set a service ships, and the framework's harness feature is a compile error in it.
    # Its own leg follows.
    cargo clippy --workspace --exclude ruststream-fred-bench --all-targets --all-features -- -D warnings
    cargo clippy -p ruststream-fred-bench --all-targets -- -D warnings
    cargo check --workspace --exclude ruststream-fred-bench --all-targets --all-features
    cargo check --workspace --no-default-features

test:
    # The examples' tests are modules of one test binary, so `--tests` builds none per example;
    # `check` compiles every example on its own. `--tests` leaves the doc examples out, so they
    # run on their own line.
    cargo test --workspace --all-features --tests
    cargo test --workspace --all-features --doc

brokers-up:
    docker compose -f docker-compose.test.yml up -d --wait

brokers-down:
    docker compose -f docker-compose.test.yml down -v

# Runs the suites against the whole compose stand: the plain standalone, the Redis 8.4 one, the
# password-protected one, the cluster and the sentinel set, at the addresses that file exposes.
# RUSTSTREAM_REQUIRE_LIVE turns a skipped live test into a failure, so a topology that does not run
# is reported instead of passing quietly.
test-brokers: brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    export REDIS_TEST_URL=redis://127.0.0.1:6379
    export REDIS_84_TEST_URL=redis://127.0.0.1:6386
    export REDIS_AUTH_TEST_URL=redis://127.0.0.1:6385
    export REDIS_CLUSTER_TEST_URL=127.0.0.1:7000
    export REDIS_SENTINEL_TEST_URL=127.0.0.1:26379
    export RUSTSTREAM_REQUIRE_LIVE=1
    cargo test --workspace --all-features --tests -- --test-threads=1
    # The build a service ships, without the `testing` feature.
    cargo test -p ruststream-fred --features json --test suite -- \
        --test-threads=1 integration_fred:: integration_claiming:: integration_pubsub::

# What this crate costs over the `fred` client it wraps: each scenario run as a RustStream service
# and as a hand-written loop, against the standalone server in the compose stand. On demand only -
# it takes minutes and it wants the machine to itself. It feeds the site's benchmarks pages.
bench *ARGS: brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    mkdir -p target
    # RUSTFLAGS is cleared so the numbers are not tied to this machine's CPU: a binary built with
    # `-C target-cpu=native` cannot be reproduced anywhere else.
    RUSTFLAGS="" REDIS_TEST_URL=redis://127.0.0.1:6379 \
    REDIS_CLUSTER_TEST_URL=127.0.0.1:7000 \
    REDIS_SENTINEL_TEST_URL=127.0.0.1:26379 \
    RUSTSTREAM_BENCH_OUT="$PWD/target/bench-paired.json" \
        cargo bench -p ruststream-fred-bench --bench paired {{ ARGS }}
    python3 scripts/bench_results.py target/bench-paired.json docs/benchmarks/results.json

# What this crate's own code costs per message, counted under valgrind: instructions through
# callgrind and allocations through DHAT, each scenario a service on the production broker against
# the standalone server of the compose stand. The counts cover the service's thread, fred's work on
# it included, and not the server. It feeds the code table of the site's benchmarks pages.
# RUSTFLAGS is cleared because valgrind aborts on the instructions a recent CPU advertises. Needs
# valgrind.
#
# The benchmarks hand the measurement to gungraun's runner, which has to be the release of the
# library the lock file pins. The recipe installs that release into `target/gungraun-runner` on
# the first run and after the library moves, and puts it first on PATH, where the benchmarks look
# the runner up. A `GUNGRAUN_RUNNER` in the environment would win over PATH when the benchmarks
# build, so the recipe clears it.
#
# The arguments reach the runner: `just bench-code --save-baseline=main` records a baseline,
# `just bench-code --baseline=main` measures against it.
#
# A run against a baseline, named with `--baseline` or in `GUNGRAUN_BASELINE`, fails on two
# percent more instructions than the baseline in a scenario. The limit is relative, so it applies
# only there: a plain run would be held to whichever run came before it, and a count taken against
# a real server moves a little from run to run. The allocation limits are absolute, and every run
# is held to them.
#
# A benchmark that breaches a limit fails the run, and the run still goes to the end: the table
# prints, every breach under it with the value it was compared against beside the new one, and the
# recipe fails after that. A build error stops it before anything runs.
[positional-arguments]
bench-code *ARGS: brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    mkdir -p target
    version="$(cargo pkgid gungraun)"
    version="${version##*@}"
    runner="$PWD/target/gungraun-runner"
    installed="$("$runner/bin/gungraun-runner" --version 2> /dev/null || true)"
    if [ "$installed" != "gungraun-runner $version" ]; then
        cargo install --locked --root "$runner" gungraun-runner --version "=$version"
    fi
    unset GUNGRAUN_RUNNER
    export PATH="$runner/bin:$PATH" RUSTFLAGS="" REDIS_TEST_URL=redis://127.0.0.1:6379
    # A baseline named on the command line or in the environment brings the instruction limit.
    baseline="${GUNGRAUN_BASELINE:-}"
    for arg in "$@"; do
        case "$arg" in --baseline | --baseline=*) baseline="$arg" ;; esac
    done
    limits=()
    if [ -n "$baseline" ]; then
        limits=(--callgrind-limits='ir=2.0%')
    fi
    cargo bench -p ruststream-fred-bench {{ code_benches }} --no-run
    status=0
    cargo bench -p ruststream-fred-bench {{ code_benches }} --no-fail-fast \
        -- --output-format=json "${limits[@]}" "$@" > target/bench-code.json || status=$?
    python3 scripts/bench_results.py --code target/bench-code.json docs/benchmarks/results.json
    exit "$status"

fmt:
    cargo fmt --all

build:
    cargo build --workspace --release

security: deny zizmor

# Dependency-graph checks (advisories, licenses, duplicates, sources).
# Needs cargo-deny: cargo install cargo-deny --locked
deny:
    cargo deny check

zizmor:
    uvx zizmor .github/workflows

typo:
    uvx codespell

clean:
    cargo clean
    rm -rf dist wheels

ci: check test typo security
