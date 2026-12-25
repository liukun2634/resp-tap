# Changelog

All notable changes to `resp-tap` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-25

### Added
- **Full TLS support (`rustls`, zero OpenSSL dependency)**:
  - Upstream TLS flags: `--upstream-tls`, `--upstream-sni`, `--upstream-ca`, `--upstream-insecure`.
  - Downstream listener TLS flags: `--listen-tls-cert`, `--listen-tls-key`.
- **Production privacy (`--redact`)**: automatically scrubs `AUTH`, `HELLO ... AUTH`, `ACL SETUSER`, and sensitive `CONFIG SET` credentials plus write payload values in `--record` JSONL files.
- **Prometheus `/metrics` & `/healthz` HTTP exporter (`--metrics-listen`)**: zero-dependency exposition of commands, errors, error kinds, cache hit/miss counters, active clients, dropped telemetry, and latency quantiles.
- **CI regression gate (`resp-tap diff <before.json> <after.json>`)**: compares two JSON diagnostic reports with `--fail-on-p99-pct` and `--fail-on-error-increase`.
- **Cache Hit / Miss analytics**: global and per-Key-Pattern cache hit rates for read lookups (`GET`, `HGET`, `GETDEL`, `GETEX`, `GETSET`, `LINDEX`, `ZSCORE`).
- **Error Kind breakdown**: groups Redis/Valkey/Cluster errors by prefix (`WRONGTYPE`, `MOVED`, `ASK`, `CROSSSLOT`, `OOM`, `NOSCRIPT`, `ERR`, etc.).
- **Protocol completeness**: RESP3 streamed strings (`$?`) & streamed aggregates (`*?`/`%?`/`~?`/`>?`), plus `CLIENT REPLY ON|OFF|SKIP` state tracking without FIFO pairing drift.
- **Safe read-only replay (`replay --read-only`)**: skips mutating commands during traffic replay.
- **Streaming stdin analysis (`analyze -`)**: pipe live `redis-cli MONITOR` streams directly into `resp-tap analyze - --from-monitor`.
- **TUI upgrades**: new `7:Clients` per-client breakdown tab, Cache Hit Rate & Error Kinds in Overview, and `[s]` sort-order toggle (`count` / `latency` / `bytes` / `errors`).
- **Connection governance**: `--connect-timeout-ms`, `--idle-timeout-secs`, `--max-connections`, and graceful in-flight draining on shutdown.
- `#![forbid(unsafe_code)]` enforced across all workspace crates.

### Changed
- **Single-task `tokio::select!` fast connection loop**: owns `ConnectionState` directly on stack, eliminating cross-task `Mutex` contention and cutting `pipeline=16` proxy P99 overhead from `+1213 us` to `+470 us`.
- Upgraded GitHub Actions workflows to latest Node 24-native action releases and added `SHA256SUMS.txt` checksums to Release assets.

## [0.1.0] - 2026-12-24

### Added
- Initial Rust workspace (`resp-codec`, `resp-analytics`, `resp-tap`).
- Pure Sans-IO RESP2/RESP3 frame scanner, parser, key-pattern normalizer, and pipelined/PubSub/RESP3-Push state machine with `proptest` fuzzing.
- Bounded-memory Space-Saving Top-K hot keys, key pattern aggregation, big payload tracking, `HdrHistogram` percentiles, slow-command ring buffer, and `redis-cli MONITOR` parser.
- CLI subcommands: `proxy` (`--standalone`, `--tui`, `--record`, `--report-json`, `--report-md`, fault injection), `standalone`, `replay`, `analyze`, and `bench`.
