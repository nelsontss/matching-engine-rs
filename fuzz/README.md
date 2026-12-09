# Fuzzing

The fuzz target decodes arbitrary bytes into submit/cancel commands, runs the
engine and the naive `ReferenceEngine` side by side, and checks results, fills,
book levels, live orders and internal invariants after every command.

## Requirements

- A nightly toolchain.
- `cargo-fuzz`:

```sh
cargo install cargo-fuzz
```

## Run

From the repository root:

```sh
cargo fuzz run engine
```

A bounded smoke run:

```sh
cargo fuzz run engine -- -max_total_time=60 -rss_limit_mb=4096
```

Crashes and timeouts are written to `fuzz/artifacts/engine/`. The corpus grows
in `fuzz/corpus/engine/`; keep it to make future runs start from interesting
states.

The `fuzzing` feature exposes `Engine::check_invariants` and the
`reference::ReferenceEngine` oracle. It is not part of the stable library API.
