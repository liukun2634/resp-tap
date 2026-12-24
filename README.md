# resp-tap

[![CI](https://github.com/liukun2634/resp-tap/actions/workflows/ci.yml/badge.svg)](https://github.com/liukun2634/resp-tap/actions/workflows/ci.yml)
[![Release](https://github.com/liukun2634/resp-tap/actions/workflows/release.yml/badge.svg)](https://github.com/liukun2634/resp-tap/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-Edition%202024-orange.svg)](https://www.rust-lang.org/)

**Zero-copy RESP2/RESP3 transparent diagnostic proxy, traffic recorder/replayer, offline `MONITOR` analyzer, and real-time TUI for Redis, Valkey, Dragonfly, and Garnet.**

Shipped as a single ~3.3 MiB Rust binary with zero runtime dependencies. Built around a pure **Sans-IO** RESP2/RESP3 codec, bounded-memory **Space-Saving Top-K** hot-key detection, and **HdrHistogram** microsecond latency percentiles.

---

## Why `resp-tap`?

| Capability | `resp-tap` | `redis-cli MONITOR` | `redis-faina` (archived) |
|---|:---:|:---:|:---:|
| Zero impact on Redis main event loop | Yes (transparent proxy) | No (blocks single-threaded Redis ~50%) | Offline only (depends on `MONITOR`) |
| Full RESP2 + RESP3 (`Map`, `Set`, `Attribute`, `Push`) | Yes | Partial (text dump) | RESP2 `MONITOR` only |
| Real-time P50 / P95 / P99 / Max latency | Yes (`HdrHistogram`) | No | No (timestamps only) |
| Bounded-memory Hot Keys under millions of keys | Yes (Space-Saving Top-K) | No | No (unbounded Python dicts) |
| Key Pattern normalization (`user:{id}:cart`, `{uuid}`, `{hex}`) | Yes | No | Basic prefix split |
| Big Values / Payload size detection | Yes (request + response bytes) | No | No |
| Pipelining, `MULTI/EXEC`, Pub/Sub & RESP3 `>` Push safe | Yes | N/A | N/A |
| Record & Replay JSONL traffic with latency diff | Yes | No | No |
| Fault injection (latency, jitter, error rate, key prefix) | Yes | No | No |
| Offline `redis-cli MONITOR` log analyzer | Yes (`analyze --from-monitor`) | N/A | Yes (Python 2/3) |
| Zero-Docker embedded dev server (`--standalone`) | Yes | No | No |

---

## Architecture

```mermaid
flowchart LR
    Client["Redis / Valkey Client"] <-->|"Raw TCP bytes (zero re-encode)"| Proxy

    subgraph resp-tap ["resp-tap (Single Rust Binary)"]
        Proxy["Tokio Transparent Proxy\n(TCP_NODELAY + batched write_all)"]
        Codec["resp-codec (Pure Sans-IO)\nRESP2/3 Scanner + Key Normalizer\n+ Pipelined/PubSub/Push State Machine"]
        Chan["Bounded MPSC Channel\n(non-blocking try_send;\ndrops telemetry before stalling)"]
        Analytics["resp-analytics (Pure Rust)\nSpace-Saving Top-K + Pattern Aggregator\n+ Big Values + HdrHistogram"]
        Outputs["Ratatui 6-Tab TUI\nJSONL Recorder\nJSON / Markdown Reports"]

        Proxy -->|"zero-copy slice"| Codec
        Codec -->|"CommandTelemetry"| Chan
        Chan --> Analytics
        Analytics --> Outputs
    end

    Proxy <-->|"Original wire bytes untouched"| Upstream["Redis / Valkey / Dragonfly / Garnet\n(or embedded --standalone server)"]
```

- **Zero-re-encode forwarding**: `resp-codec::scan_frame` locates exact RESP2/RESP3 frame boundaries without allocating or re-serializing payloads; the proxy forwards the original wire bytes verbatim.
- **Non-blocking telemetry**: Proxy workers strictly use bounded `try_send`. If the TUI or disk recorder falls behind, telemetry events are counted as `dropped_events` rather than adding tail latency to client traffic.
- **Bounded memory**: Hot-key and key-pattern tables use the Metwally **Space-Saving** algorithm with fixed capacity, guaranteeing constant memory even under millions of random keys.

---

## Quickstart (Zero Docker Required)

### Build from source

```bash
git clone https://github.com/liukun2634/resp-tap.git
cd resp-tap
cargo install --path crates/resp-tap
```

### 1. Try the TUI immediately with the embedded dev server

No Redis or Docker installation needed:

```bash
resp-tap proxy --listen 127.0.0.1:6380 --standalone --tui
```

Then point any Redis client (`redis-cli -p 6380`, `valkey-cli -p 6380`, or your app) at `127.0.0.1:6380`.

### 2. Run the built-in Direct vs Proxy benchmark

```bash
resp-tap bench --standalone --clients 16 --requests 50000 --pipeline 1
resp-tap bench --standalone --clients 16 --requests 100000 --pipeline 16
```

---

## CLI Usage

### Transparent Diagnostic Proxy (`proxy`)

```bash
# Live Ratatui dashboard in front of Redis / Valkey / Dragonfly / Garnet
resp-tap proxy --listen 127.0.0.1:6380 --upstream 127.0.0.1:6379 --tui --slow-ms 5

# Headless proxy with JSONL traffic recording and shutdown reports
resp-tap proxy \
  --listen 127.0.0.1:6380 \
  --upstream 127.0.0.1:6379 \
  --record traffic.jsonl \
  --report-json report.json \
  --report-md report.md

# Targeted chaos / fault injection (zero overhead when flags are omitted)
resp-tap proxy \
  --listen 127.0.0.1:6380 \
  --upstream 127.0.0.1:6379 \
  --inject-latency-ms 25 \
  --inject-jitter-ms 10 \
  --inject-error-rate 0.05 \
  --inject-key-prefix "checkout:"
```

#### Interactive TUI Shortcuts

| Key | Action |
|---|---|
| `Tab` / `Shift+Tab` / `1`–`6` | Switch tabs (`1:Overview`, `2:Hot Keys`, `3:Key Patterns`, `4:Big Values`, `5:Slow Commands`, `6:Live Stream`) |
| `Space` | Pause / resume live updates |
| `/` | Filter current tab by command or key (`Enter`/`Esc` to apply) |
| `r` | Reset all counters, histograms, and leaderboards |
| `q` / `Esc` | Quit cleanly (and flush `--report-json` / `--report-md` if configured) |

### Embedded Standalone Dev Server (`standalone`)

Supports Strings, TTL/`EXPIRE`/`PSETEX`, Hashes, Lists, Sets, Pub/Sub (RESP2 & RESP3 `>` Push), `MULTI/EXEC/DISCARD`, `HELLO 2|3`, `PING`, `INFO`, `SELECT`, `KEYS`, and `SCAN`:

```bash
resp-tap standalone --listen 127.0.0.1:6379 --tui
```

### Traffic Replay (`replay`)

Replay recorded `.jsonl` traffic against staging, Valkey, Dragonfly, or Garnet and compare P50/P95/P99 latency and error counts:

```bash
# Replay at original timing
resp-tap replay traffic.jsonl --target 127.0.0.1:6379 --speed 1.0

# Stress-replay at maximum speed across 8 concurrent connections
resp-tap replay traffic.jsonl --target 127.0.0.1:6379 --speed 0 --concurrency 8
```

### Offline Analyzer (`analyze`)

Modern, fast Rust successor to `redis-faina` supporting both `resp-tap` `.jsonl` recordings and raw `redis-cli MONITOR` logs:

```bash
# Analyze a resp-tap JSONL recording
resp-tap analyze traffic.jsonl --format markdown --top 20

# Analyze a redis-cli MONITOR dump
redis-cli MONITOR > monitor.log
resp-tap analyze monitor.log --from-monitor --format table --top 20
```

---

## Benchmarks

Measured using the built-in reproducible benchmark (`cargo build --release`, `resp-tap bench --standalone`) on Windows 11, AMD EPYC 7763 64-Core Processor, 16 concurrent clients, 80% `GET` / 20% `SET`, 64-byte values, loopback TCP:

| Workload | Target | Throughput | P50 | P95 | P99 | Max |
|---|---|---:|---:|---:|---:|---:|
| 50,000 ops, `pipeline=1` | Direct (standalone) | 29,492 rps | 488 us | 959 us | 1.28 ms | 5.63 ms |
| 50,000 ops, `pipeline=1` | **`resp-tap proxy`** | **14,733 rps** | **1.05 ms** | **1.50 ms** | **1.81 ms** | **4.33 ms** |
| 100,000 ops, `pipeline=16` | Direct (standalone) | 447,520 rps | 512 us | 960 us | 1.40 ms | 2.08 ms |
| 100,000 ops, `pipeline=16` | **`resp-tap proxy`** | **203,767 rps** | **1.18 ms** | **1.76 ms** | **2.62 ms** | **5.46 ms** |

> Both Direct and `resp-tap proxy` phases run with full zero-copy RESP2/RESP3 scanning, key-pattern normalization, Space-Saving Top-K hot-key tracking, big-value detection, and `HdrHistogram` percentile recording enabled on the proxy. Proxy P50 overhead is ~0.56–0.67 ms (dominated by the additional OS loopback TCP round-trip).

---

## Workspace Structure

- **`crates/resp-codec`** — Pure Sans-IO library (`bytes` + `thiserror`, zero `tokio`): incremental RESP2/RESP3 boundary scanner & parser, command/key extractor, key-pattern normalizer, and per-connection protocol state machine with `proptest` chunk-boundary fuzzing.
- **`crates/resp-analytics`** — Pure analytics library (zero `tokio`): bounded-memory Space-Saving Top-K tracker, key-pattern aggregator, big-payload leaderboard, per-command `HdrHistogram` percentiles, slow-command ring buffer, 60s rolling sparklines, and `redis-cli MONITOR` log parser.
- **`crates/resp-tap`** — Single-binary CLI combining the Tokio zero-re-encode proxy, embedded standalone server, JSONL recorder/replayer, offline analyzer, benchmark runner, and Ratatui TUI.

---

## License

MIT — see [LICENSE](LICENSE).
