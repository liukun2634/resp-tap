# Contributing to `resp-tap`

Thank you for your interest in contributing to `resp-tap`!

## Architecture Rules

1. **`crates/resp-codec` and `crates/resp-analytics` are pure Sans-IO / pure Rust libraries**: never add `tokio` or networking dependencies to them.
2. **Zero `unsafe` code**: `#![forbid(unsafe_code)]` is required across all crates.
3. **Never block the proxy forwarding path**: telemetry channels must stay bounded and use non-blocking `try_send`.

## Development Checks

Run all checks locally before opening a pull request:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

For performance-sensitive changes to `resp-codec` or `proxy.rs`, run the built-in benchmark before and after:

```bash
cargo build --release
./target/release/resp-tap bench --standalone --clients 16 --requests 50000 --pipeline 1
./target/release/resp-tap bench --standalone --clients 16 --requests 100000 --pipeline 16
```
