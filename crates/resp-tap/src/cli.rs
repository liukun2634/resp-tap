use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(
    name = "resp-tap",
    version,
    about = "Zero-copy RESP2/RESP3 transparent diagnostic proxy & real-time TUI for Redis, Valkey, Dragonfly, and Garnet"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Start a transparent zero-copy RESP2/RESP3 diagnostic proxy
    Proxy(Box<ProxyArgs>),
    /// Run an embedded lightweight RESP2/RESP3 dev server (zero Docker / zero Redis required)
    Standalone(StandaloneArgs),
    /// Replay recorded JSONL traffic against a target RESP server and compare latency/errors
    Replay(ReplayArgs),
    /// Offline analyzer for JSONL traffic recordings or redis-cli MONITOR logs (use '-' for stdin)
    Analyze(AnalyzeArgs),
    /// Compare two JSON diagnostic reports to detect latency, QPS, or error regressions in CI
    Diff(DiffArgs),
    /// Built-in reproducible throughput & P50/P99 latency benchmark (Direct vs resp-tap proxy)
    Bench(BenchArgs),
}

#[derive(Debug, Clone, Parser)]
pub struct ProxyArgs {
    /// Local address to listen on for client connections
    #[arg(long, default_value = "127.0.0.1:6380")]
    pub listen: String,

    /// Upstream Redis/Valkey/Dragonfly/Garnet address (ignored when --standalone is set)
    #[arg(long, default_value = "127.0.0.1:6379")]
    pub upstream: String,

    /// Spin up an embedded in-memory RESP2/RESP3 server as the upstream (zero Docker required)
    #[arg(long, default_value_t = false)]
    pub standalone: bool,

    /// Launch interactive Ratatui dashboard
    #[arg(long, default_value_t = false)]
    pub tui: bool,

    /// Slow command threshold in milliseconds
    #[arg(long, default_value_t = 10.0)]
    pub slow_ms: f64,

    /// Record structured JSONL traffic to a file
    #[arg(long)]
    pub record: Option<PathBuf>,

    /// Redact AUTH credentials and write command values in recorded JSONL traffic
    #[arg(long, default_value_t = false)]
    pub redact: bool,

    /// Expose Prometheus /metrics and /healthz HTTP endpoint (e.g. 127.0.0.1:9121)
    #[arg(long)]
    pub metrics_listen: Option<String>,

    /// Connect to upstream using TLS (rustls)
    #[arg(long, default_value_t = false)]
    pub upstream_tls: bool,

    /// Custom TLS SNI hostname for upstream connection (defaults to upstream host)
    #[arg(long)]
    pub upstream_sni: Option<String>,

    /// Custom PEM CA certificate file for verifying upstream TLS
    #[arg(long)]
    pub upstream_ca: Option<PathBuf>,

    /// Skip upstream TLS certificate verification (development/testing only)
    #[arg(long, default_value_t = false)]
    pub upstream_insecure: bool,

    /// Enable TLS on the proxy listener using this PEM certificate chain
    #[arg(long)]
    pub listen_tls_cert: Option<PathBuf>,

    /// PEM private key matching --listen-tls-cert
    #[arg(long)]
    pub listen_tls_key: Option<PathBuf>,

    /// Upstream TCP/TLS connect timeout in milliseconds
    #[arg(long, default_value_t = 5000)]
    pub connect_timeout_ms: u64,

    /// Close idle client connections after N seconds (0 disables idle timeout)
    #[arg(long, default_value_t = 0)]
    pub idle_timeout_secs: u64,

    /// Maximum concurrent proxied client connections
    #[arg(long, default_value_t = 4096)]
    pub max_connections: usize,

    /// Write a JSON diagnostic report on shutdown
    #[arg(long)]
    pub report_json: Option<PathBuf>,

    /// Write a Markdown diagnostic report on shutdown
    #[arg(long)]
    pub report_md: Option<PathBuf>,

    /// Number of top entries to show in tables and reports
    #[arg(long, default_value_t = 20)]
    pub top: usize,

    /// Periodic headless summary interval in seconds (0 disables periodic summaries)
    #[arg(long, default_value_t = 5)]
    pub summary_interval: u64,

    /// Fault injection: base added latency in milliseconds
    #[arg(long, default_value_t = 0)]
    pub inject_latency_ms: u64,

    /// Fault injection: random additional jitter in milliseconds (0..=jitter)
    #[arg(long, default_value_t = 0)]
    pub inject_jitter_ms: u64,

    /// Fault injection: error injection probability in [0.0, 1.0]
    #[arg(long, default_value_t = 0.0)]
    pub inject_error_rate: f64,

    /// Fault injection: only apply faults to commands whose primary key starts with this prefix
    #[arg(long)]
    pub inject_key_prefix: Option<String>,
}

#[derive(Debug, Clone, Parser)]
pub struct StandaloneArgs {
    /// Local address to listen on
    #[arg(long, default_value = "127.0.0.1:6379")]
    pub listen: String,

    /// Launch interactive Ratatui dashboard for live server traffic
    #[arg(long, default_value_t = false)]
    pub tui: bool,

    /// Slow command threshold in milliseconds
    #[arg(long, default_value_t = 10.0)]
    pub slow_ms: f64,
}

#[derive(Debug, Clone, Parser)]
pub struct ReplayArgs {
    /// Path to recorded JSONL traffic file
    pub file: PathBuf,

    /// Target RESP server address
    #[arg(long, default_value = "127.0.0.1:6379")]
    pub target: String,

    /// Replay speed multiplier (1.0 = original timing, 2.0 = 2x faster, 0 = max speed)
    #[arg(long, default_value_t = 1.0)]
    pub speed: f64,

    /// Number of concurrent client connections for replay
    #[arg(long, default_value_t = 1)]
    pub concurrency: usize,

    /// Skip mutating commands (SET/DEL/HSET/EVAL/etc.) for safe read-only replay
    #[arg(long, default_value_t = false)]
    pub read_only: bool,

    /// Preserve per-client command ordering by grouping recorded commands by client_id
    #[arg(long, default_value_t = false)]
    pub preserve_clients: bool,
}

#[derive(Debug, Clone, Parser)]
pub struct DiffArgs {
    /// Baseline JSON report produced by --report-json or `analyze --format json`
    pub before: PathBuf,

    /// Candidate JSON report to compare against baseline
    pub after: PathBuf,

    /// Output format
    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    pub format: OutputFormat,

    /// Exit with non-zero status if P99 latency increased by more than this percentage
    #[arg(long)]
    pub fail_on_p99_pct: Option<f64>,

    /// Exit with non-zero status if total errors increased
    #[arg(long, default_value_t = false)]
    pub fail_on_error_increase: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    Table,
    Json,
    Markdown,
}

#[derive(Debug, Clone, Parser)]
pub struct AnalyzeArgs {
    /// Path to a .jsonl recording or redis-cli MONITOR log file
    pub file: PathBuf,

    /// Parse input as `redis-cli MONITOR` output instead of JSONL
    #[arg(long, default_value_t = false)]
    pub from_monitor: bool,

    /// Output format
    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    pub format: OutputFormat,

    /// Number of top entries per leaderboard
    #[arg(long, default_value_t = 20)]
    pub top: usize,

    /// Slow command threshold in milliseconds
    #[arg(long, default_value_t = 10.0)]
    pub slow_ms: f64,
}

#[derive(Debug, Clone, Parser)]
pub struct BenchArgs {
    /// Direct upstream RESP server address (auto-started when --standalone is set)
    #[arg(long, default_value = "127.0.0.1:6379")]
    pub target: String,

    /// Optional resp-tap proxy address to compare against Direct
    #[arg(long)]
    pub proxy: Option<String>,

    /// Number of concurrent benchmark clients
    #[arg(long, default_value_t = 16)]
    pub clients: usize,

    /// Total number of requests per phase (Direct / Proxy)
    #[arg(long, default_value_t = 50_000)]
    pub requests: usize,

    /// Pipeline depth (commands sent per batch before awaiting replies)
    #[arg(long, default_value_t = 1)]
    pub pipeline: usize,

    /// Payload size in bytes for SET/GET benchmark values
    #[arg(long, default_value_t = 64)]
    pub value_size: usize,

    /// Auto-start embedded standalone server AND resp-tap proxy for self-contained benchmarking
    #[arg(long, default_value_t = false)]
    pub standalone: bool,
}
