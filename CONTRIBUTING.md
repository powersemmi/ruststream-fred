# Contributing to ruststream-fred

`ruststream-fred` is the Redis and Valkey broker crate of RustStream. The framework's core crate lives in
[`powersemmi/ruststream`](https://github.com/powersemmi/ruststream), and each of the other broker
crates in a repository of its own. This page covers the environment, the checks a change passes
before review, and how a change is tested against a local checkout of the core.

## Repositories

This crate depends on the core through crates.io and builds on its own. To work on both, clone
them side by side in one directory:

```text
RustStream/
  ruststream/
  ruststream-fred/
  ...           the other broker crates, when a change reaches them too
```

```bash
mkdir RustStream && cd RustStream
git clone https://github.com/powersemmi/ruststream.git
git clone https://github.com/powersemmi/ruststream-fred.git
```

## Environment

- **Rust** through rustup. `rust-toolchain.toml` selects stable with rustfmt and clippy. The
  minimum supported version is 1.95, the `rust-version` in `Cargo.toml`:
  `rustup toolchain install 1.95` builds against it with
  `cargo +1.95 check --workspace --all-features`.
- **just**, which runs every recipe below.
- **Docker** with Compose, for the Redis stand the live suite and the benchmarks run against: standalone on 7.x and on 8.4, a six-node cluster and a sentinel set, on host networking.
- Per task:

| Task | Tool | Install |
| --- | --- | --- |
| `just deny` | cargo-deny | `cargo install cargo-deny --locked` |
| `just typo`, `just zizmor` | uv | the uv documentation |
| rendering a scaffold under `templates/` | cargo-generate | `cargo install cargo-generate --locked` |
| `just bench` | Python 3 | the system package manager |
| `just bench-code` | valgrind | the system package manager; the recipe installs the benchmark runner itself, at the release `Cargo.lock` pins |
| the documentation site | Node.js 22 and Python 3 | `scripts/site_rustdoc.sh` (the rustdoc the API links resolve against), then `npm ci` in `website/` and `npm start` (one language) or `npm run build` (all three, strict); `npm run test` and `npm run typecheck` check the site's own code |

## Checking a change

```bash
just check          # rustfmt, clippy, cargo check with all features and with none
just test           # the suite in process, with the live tests skipped
just test-brokers   # the live suite against every Redis topology
just ci             # check and test, plus codespell, cargo deny and zizmor
```

`just test` runs the suite in process; the live tests skip themselves there. `just test-brokers`
starts the Compose stand, runs the whole suite against it with the live tests required, runs the
integration suites again without the `testing` feature, and stops the stand.

The `redis-stream`, `redis-pubsub` and `redis-list` scaffolds under `templates/` are rendered and
compiled by CI's lint job whenever they or the crate change, patched to this branch and to the
core's `main`. `cargo generate --path templates/redis-stream --name smoke` renders one locally.

`just bench` measures what this crate and the framework's runtime cost over the raw `fred` client
on the same stand and rewrites `docs/benchmarks/results.json`. It takes minutes and wants the
machine to itself. `just bench-code` counts what this crate's own code costs per message, in
instructions and allocations, on the production broker against the same stand, and rewrites the
code table of the same document.

## Testing against a local core

A change in the core is tested here before it is released, with the `ruststream` dependency
patched to the checkout next to this one:

```bash
cargo test --workspace --all-features --config "patch.crates-io.ruststream.path='../ruststream/crates/ruststream'"
```

From the core, `just brokers fred` runs the same command against the core's working tree.

For the live suite against the local core, start the stand, run the command `test-brokers` runs
with the core patched in, and stop the stand:

```bash
just brokers-up
REDIS_TEST_URL=redis://127.0.0.1:6379 \
REDIS_84_TEST_URL=redis://127.0.0.1:6386 \
REDIS_AUTH_TEST_URL=redis://127.0.0.1:6385 \
REDIS_CLUSTER_TEST_URL=127.0.0.1:7000 \
REDIS_SENTINEL_TEST_URL=127.0.0.1:26379 \
RUSTSTREAM_REQUIRE_LIVE=1 \
    cargo test --workspace --all-features \
    --config "patch.crates-io.ruststream.path='../ruststream/crates/ruststream'" -- --test-threads=1
just brokers-down
```

## Pull requests

- One logical change per pull request.
- Open it as a draft. CI runs when it is marked ready for review.
- A pull request merges as one squashed commit, after the `CI result` check and one approving
  review. Commits are signed.
- Documentation changes with the code. An item's rustdoc says what it is and does, and the crate's
  overview maps each topic to its page on the site. The site in `docs/` holds the guides, one page
  per component and the architecture with the benchmarks, in English, Russian and Chinese
  (`website/i18n/`), and an edit reaches all three. Its code blocks come from the compiled
  examples in `crates/ruststream-fred/examples/`. `scripts/lint_doc_fences.py`,
  `scripts/check_doc_parity.py` and `scripts/check_doc_i18n.py` check the fences and the
  translations.
