# resp-tap

[![CI](https://github.com/liukun2634/resp-tap/actions/workflows/ci.yml/badge.svg)](https://github.com/liukun2634/resp-tap/actions/workflows/ci.yml)
[![Release](https://github.com/liukun2634/resp-tap/actions/workflows/release.yml/badge.svg)](https://github.com/liukun2634/resp-tap/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-Edition%202024-orange.svg)](https://www.rust-lang.org/)

**Zero-copy RESP2/RESP3 transparent diagnostic proxy, traffic recorder/replayer, offline `MONITOR` analyzer, and real-time TUI for Redis, Valkey, Dragonfly, and Garnet.**

Shipped as a single ~5.3 MiB Rust binary (`#![forbid(unsafe_code)]`, built-in `rustls` TLS, zero OpenSSL/runtime dependencies). Built around a pure **Sans-IO** RESP2/RESP3 codec, bounded-memory **Space-Saving Top-K** hot-key detection, and **HdrHistogram** microsecond latency percentiles.

---

## Why `resp-tap`?

| Capability | `resp-tap` | `redis-cli MONITOR` | `redis-faina` (archived) |
|---|:---:|:---:|:---:|
| Zero impact on Redis main event loop | Yes (transparent proxy) | No (blocks single-threaded Redis ~50%) | Offline only (depends on `MONITOR`) |
| Full RESP2 + RESP3 (incl. streamed `$?`/`*?`, `Push`) | Yes | Partial (text dump) | RESP2 `MONITOR` only |
| Real-time P50 / P95 / P99 / Max latency | Yes (`HdrHistogram`) | No | No (timestamps only) |
| Cache Hit / Miss ratio (global & per Key Pattern) | Yes | No | No |
| Error Kind & Cluster Redirect breakdown (`MOVED`/`ASK`) | Yes | No | No |
| Bounded-memory Hot Keys under millions of keys | Yes (Space-Saving Top-K) | No | No (unbounded Python dicts) |
| Key Pattern normalization (`user:{id}:cart`, `{uuid}`, `{hex}`) | Yes | No | Basic prefix split |
| Big Values / Payload size detection | Yes (request + response bytes) | No | No |
| Pipelining, `MULTI/EXEC`, Pub/Sub, `CLIENT REPLY OFF/SKIP` | Yes | N/A | N/A |
| Upstream & Listener TLS (`rustls`, custom CA, SNI) | Yes | Limited | N/A |
| Redacted Record (`--redact`) & Read-Only Replay (`--read-only`) | Yes | No | No |
| Prometheus `/metrics` endpoint & CI `diff` regression gate | Yes | No | No |
| Fault injection (latency, jitter, error rate, key prefix) | Yes | No | No |
| Offline & piped stdin `MONITOR` analyzer (`analyze -`) | Yes (`analyze --from-monitor`) | N/A | Yes (Python 2/3) |
| Zero-Docker embedded dev server (`--standalone`) | Yes | No | No |

---

## Architecture

```mermaid
flowchart LR
    Client["Redis / Valkey Client\n(Plain TCP or TLS)"] <-->|"Raw wire bytes (zero re-encode)"| Proxy

    subgraph resp-tap ["resp-tap (Single Rust Binary, #![forbid(unsafe_code)])"]
        Proxy["Single-Task Zero-Lock Proxy\n(tokio::select! + rustls TLS + Graceful Drain)"]
        Codec["resp-codec (Pure Sans-IO)\nRESP2/3 + Stream Scanner + Key Normalizer\n+ Pipelined/PubSub/Push/ReplyMode State Machine"]
        Chan["Bounded MPSC Channel\n(non-blocking try_send;\ndrops telemetry before stalling)"]
        Analytics["resp-analytics (Pure Rust)\nSpace-Saving Top-K + Pattern Hit Rate\n+ Error Kinds + Per-Client + HdrHistogram"]
        Outputs["Ratatui 7-Tab TUI\nPrometheus /metrics\nRedacted JSONL Recorder\nJSON / Markdown / Diff Reports"]

        Proxy -->|"zero-copy slice"| Codec
        Codec -->|"CommandTelemetry"| Chan
        Chan --> Analytics
        Analytics --> Outputs
    end

    Proxy <-->|"Original wire bytes untouched (TCP or TLS)"| Upstream["Redis / Valkey / Dragonfly / Garnet\n(or embedded --standalone server)"]
```

- **Zero-re-encode, zero-lock forwarding**: `resp-codec::scan_frame` locates exact RESP2/RESP3 frame boundaries without allocating or re-serializing payloads; each connection runs inside a single `tokio::select!` task owning `ConnectionState` directly on stack and forwards original wire bytes verbatim.
- **Non-blocking telemetry**: Proxy workers strictly use bounded `try_send`. If the TUI or disk recorder falls behind, telemetry events are counted as `dropped_events` rather than adding tail latency to client traffic.
- **Bounded memory**: Hot-key, key-pattern, error-kind, and per-client tables all enforce strict capacity bounds (Metwally **Space-Saving** + bounded eviction), guaranteeing flat memory even under millions of random keys.

---

## Quickstart (Zero Docker Required)

### Download prebuilt binary or container

- **Prebuilt archives** (Linux x86_64, macOS Apple Silicon & Intel, Windows x86_64 + `SHA256SUMS.txt`): [GitHub Releases](https://github.com/liukun2634/resp-tap/releases/latest)
- **Container image (Distroless non-root)**:
  ```bash
  docker run --rm -p 6380:6380 -p 9121:9121 ghcr.io/liukun2634/resp-tap:latest \
    proxy --listen 0.0.0.0:6380 --upstream host.docker.internal:6379 --metrics-listen 0.0.0.0:9121
  ```
- **`cargo-binstall`** or **build from source**:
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

# Headless proxy with redacted JSONL recording, Prometheus /metrics, and shutdown reports
resp-tap proxy \
  --listen 127.0.0.1:6380 \
  --upstream 127.0.0.1:6379 \
  --metrics-listen 127.0.0.1:9121 \
  --record traffic.jsonl \
  --redact \
  --report-json report.json \
  --report-md report.md

# Connect to TLS-enabled managed Redis (ElastiCache / Azure Managed Redis / Upstash)
resp-tap proxy \
  --listen 127.0.0.1:6380 \
  --upstream my-cluster.redis.cache.windows.net:6380 \
  --upstream-tls \
  --tui

# Terminate client TLS with custom cert/key and connect over TLS with custom CA
resp-tap proxy \
  --listen 0.0.0.0:6380 \
  --listen-tls-cert server.pem \
  --listen-tls-key server.key \
  --upstream 10.0.0.5:6379 \
  --upstream-tls \
  --upstream-ca ca.pem \
  --connect-timeout-ms 3000 \
  --idle-timeout-secs 300 \
  --max-connections 2048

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
| `Tab` / `Shift+Tab` / `1`–`7` | Switch tabs (`1:Overview`, `2:Hot Keys`, `3:Patterns`, `4:Big Values`, `5:Slow`, `6:Live`, `7:Clients`) |
| `s` | Cycle sort order (`count` / `latency` / `bytes` / `errors`) |
| `Space` | Pause / resume live updates |
| `/` | Filter current tab by command or key (`Enter`/`Esc` to apply) |
| `r` | Reset all counters, histograms, and leaderboards |
| `q` / `Esc` | Quit cleanly (and flush `--report-json` / `--report-md` if configured) |

### Embedded Standalone Dev Server (`standalone`)

Supports Strings, TTL/`EXPIRE`/`PSETEX`, Hashes, Lists, Sets, Sorted Sets (`ZADD`/`ZRANGE`/`ZSCORE`/`ZRANK`), Streams (`XADD`/`XLEN`/`XRANGE`), Pub/Sub (RESP2 & RESP3 `>` Push), `MULTI/EXEC/DISCARD`, `CLIENT REPLY ON|OFF|SKIP`, `HELLO 2|3`, `PING`, `INFO`, `SELECT`, `KEYS`, and `SCAN`:

```bash
resp-tap standalone --listen 127.0.0.1:6379 --tui
```

### Traffic Replay (`replay`)

Replay recorded `.jsonl` or `.jsonl.gz` traffic against staging, Valkey, Dragonfly, or Garnet and compare P50/P95/P99 latency and error counts:

```bash
# Replay at original timing while preserving per-client session ordering & DB state
resp-tap replay traffic.jsonl.gz --target 127.0.0.1:6379 --speed 1.0 --preserve-clients

# Safe read-only stress replay across 8 concurrent connections (skips SET/DEL/HSET/EVAL/etc.)
resp-tap replay traffic.jsonl.gz --target 127.0.0.1:6379 --speed 0 --concurrency 8 --read-only
```

### Offline & Piped Analyzer (`analyze`)

Modern, fast Rust successor to `redis-faina` supporting `resp-tap` `.jsonl` / `.jsonl.gz` recordings, `redis-cli MONITOR` logs, and live `stdin` piping (`-`):

```bash
# Analyze a compressed resp-tap JSONL recording
resp-tap analyze traffic.jsonl.gz --format markdown --top 20

# Analyze a redis-cli MONITOR dump or pipe directly from stdin
redis-cli MONITOR | head -n 50000 | resp-tap analyze - --from-monitor --format table --top 20
```

### Cloud-Native Sidecar & Grafana

Ready-to-use deployment manifests are included in [`deploy/`](deploy/):
- **Kubernetes Sidecar**: [`deploy/k8s-sidecar.yaml`](deploy/k8s-sidecar.yaml) (with `/healthz` probes, Prometheus annotations, and non-root read-only filesystem security context).
- **Grafana Dashboard**: import [`deploy/grafana-dashboard.json`](deploy/grafana-dashboard.json) to visualize QPS, P50/P95/P99 latency, Cache Hit Rate %, RX/TX bandwidth, top commands, and Redis error prefixes (`WRONGTYPE`, `MOVED`, `ASK`, `OOM`).

### CI Regression Diff Gate (`diff`)

Compare two `report.json` snapshots (e.g. Redis 7 vs Valkey 8 / Garnet migration, or PR before/after) and fail CI on P99 latency or error regressions:

```bash
resp-tap diff before.json after.json \
  --format markdown \
  --fail-on-p99-pct 20 \
  --fail-on-error-increase
```

---

## Benchmarks

Measured using the built-in reproducible benchmark (`cargo build --release`, `resp-tap bench --standalone`, v0.2.0 single-task zero-lock proxy) on Windows 11, AMD EPYC 7763 64-Core Processor, 16 concurrent clients, 80% `GET` / 20% `SET`, 64-byte values, loopback TCP:

| Workload | Target | Throughput | P50 | P95 | P99 | Max |
|---|---|---:|---:|---:|---:|---:|
| 50,000 ops, `pipeline=1` | Direct (standalone) | 30,135 rps | 462 us | 1.00 ms | 1.51 ms | 4.38 ms |
| 50,000 ops, `pipeline=1` | **`resp-tap proxy`** | **14,947 rps** | **993 us** | **1.66 ms** | **2.41 ms** | **4.98 ms** |
| 100,000 ops, `pipeline=16` | Direct (standalone) | 401,030 rps | 548 us | 1.11 ms | 2.02 ms | 3.39 ms |
| 100,000 ops, `pipeline=16` | **`resp-tap proxy`** | **203,033 rps** | **1.16 ms** | **1.96 ms** | **2.50 ms** | **3.90 ms** |

> Both Direct and `resp-tap proxy` phases run with full zero-copy RESP2/RESP3 scanning, key-pattern normalization, Space-Saving Top-K hot-key tracking, cache hit/miss classification, big-value detection, per-client accounting, and `HdrHistogram` percentile recording enabled on the proxy. Proxy P50 overhead is ~0.53–0.61 ms (dominated by the additional OS loopback TCP round-trip), and `pipeline=16` P99 overhead is `+470 us`.

---

## Workspace Structure

- **`crates/resp-codec`** — Pure Sans-IO library (`bytes` + `thiserror`, zero `tokio`): incremental RESP2/RESP3 boundary scanner & parser, command/key extractor, key-pattern normalizer, and per-connection protocol state machine with `proptest` chunk-boundary fuzzing.
- **`crates/resp-analytics`** — Pure analytics library (zero `tokio`): bounded-memory Space-Saving Top-K tracker, key-pattern aggregator, big-payload leaderboard, per-command `HdrHistogram` percentiles, slow-command ring buffer, 60s rolling sparklines, and `redis-cli MONITOR` log parser.
- **`crates/resp-tap`** — Single-binary CLI combining the Tokio zero-re-encode proxy, embedded standalone server, JSONL recorder/replayer, offline analyzer, benchmark runner, and Ratatui TUI.

---

## License

MIT — see [LICENSE](LICENSE).
