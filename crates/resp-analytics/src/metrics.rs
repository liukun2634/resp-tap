use std::collections::{HashMap, VecDeque};

use hdrhistogram::Histogram;
use resp_codec::CommandTelemetry;
use serde::{Deserialize, Serialize};

use crate::space_saving::SpaceSaving;

const MAX_DISTINCT_COMMANDS: usize = 256;
const MAX_DISTINCT_ERROR_KINDS: usize = 128;
const MAX_TRACKED_CLIENTS: usize = 512;
const MAX_HIST_VALUE_US: u64 = 60_000_000; // 60 seconds

/// Single command telemetry observation ingested by [`AnalyticsEngine`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryEvent {
    pub timestamp_us: u64,
    pub client_id: u64,
    pub db: u32,
    pub cmd: String,
    pub key: Option<String>,
    pub pattern: Option<String>,
    pub req_bytes: usize,
    pub resp_bytes: usize,
    pub latency_us: u64,
    pub is_error: bool,
    #[serde(default)]
    pub error_kind: Option<String>,
    #[serde(default)]
    pub cache_hit: Option<bool>,
}

impl From<&CommandTelemetry> for TelemetryEvent {
    fn from(t: &CommandTelemetry) -> Self {
        Self {
            timestamp_us: t.timestamp_us,
            client_id: t.client_id,
            db: t.db,
            cmd: t.cmd.clone(),
            key: t.key.clone(),
            pattern: t.pattern.clone(),
            req_bytes: t.req_bytes,
            resp_bytes: t.resp_bytes,
            latency_us: t.latency_us,
            is_error: t.is_error,
            error_kind: t.error_kind.clone(),
            cache_hit: t.cache_hit,
        }
    }
}

/// Configuration knobs for bounded-memory analytics.
#[derive(Debug, Clone)]
pub struct AnalyticsConfig {
    pub hot_keys_capacity: usize,
    pub patterns_capacity: usize,
    pub big_values_limit: usize,
    pub slow_log_limit: usize,
    pub slow_threshold_us: u64,
    pub live_stream_limit: usize,
    pub history_seconds: usize,
}

impl Default for AnalyticsConfig {
    fn default() -> Self {
        Self {
            hot_keys_capacity: 1024,
            patterns_capacity: 512,
            big_values_limit: 64,
            slow_log_limit: 256,
            slow_threshold_us: 10_000, // 10 ms
            live_stream_limit: 256,
            history_seconds: 60,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandSummary {
    pub cmd: String,
    pub count: u64,
    pub share_pct: f64,
    pub errors: u64,
    pub req_bytes: u64,
    pub resp_bytes: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotKeySummary {
    pub key: String,
    pub count: u64,
    pub est_error: u64,
    pub share_pct: f64,
    pub total_bytes: u64,
    pub avg_latency_us: u64,
    pub errors: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatternSummary {
    pub pattern: String,
    pub count: u64,
    pub share_pct: f64,
    pub qps: f64,
    pub total_bytes: u64,
    pub avg_latency_us: u64,
    pub errors: u64,
    #[serde(default)]
    pub cache_hits: u64,
    #[serde(default)]
    pub cache_misses: u64,
    #[serde(default)]
    pub cache_hit_rate_pct: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorKindSummary {
    pub kind: String,
    pub count: u64,
    pub share_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientSummary {
    pub client_id: u64,
    pub count: u64,
    pub errors: u64,
    pub total_bytes: u64,
    pub avg_latency_us: u64,
    pub last_db: u32,
    pub last_cmd: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BigValueEntry {
    pub timestamp_us: u64,
    pub cmd: String,
    pub key: String,
    pub pattern: String,
    pub req_bytes: usize,
    pub resp_bytes: usize,
    pub total_bytes: usize,
    pub latency_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlowCommandEntry {
    pub timestamp_us: u64,
    pub client_id: u64,
    pub db: u32,
    pub cmd: String,
    pub key: Option<String>,
    pub pattern: Option<String>,
    pub req_bytes: usize,
    pub resp_bytes: usize,
    pub latency_us: u64,
    pub is_error: bool,
}

/// Complete serializable analytics snapshot for TUI rendering and JSON/Markdown reporting.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnalyticsSnapshot {
    pub uptime_secs: f64,
    pub total_commands: u64,
    pub total_errors: u64,
    pub total_req_bytes: u64,
    pub total_resp_bytes: u64,
    #[serde(default)]
    pub cache_hits: u64,
    #[serde(default)]
    pub cache_misses: u64,
    #[serde(default)]
    pub cache_hit_rate_pct: Option<f64>,
    pub active_clients: usize,
    pub dropped_events: u64,
    pub push_messages: u64,
    pub current_qps: u64,
    pub avg_qps: f64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
    pub slow_threshold_us: u64,
    pub qps_history: Vec<u64>,
    pub p99_history_us: Vec<u64>,
    pub commands: Vec<CommandSummary>,
    pub hot_keys: Vec<HotKeySummary>,
    pub key_patterns: Vec<PatternSummary>,
    pub big_values: Vec<BigValueEntry>,
    pub slow_commands: Vec<SlowCommandEntry>,
    pub live_stream: Vec<SlowCommandEntry>,
    #[serde(default)]
    pub error_kinds: Vec<ErrorKindSummary>,
    #[serde(default)]
    pub clients: Vec<ClientSummary>,
}

struct ClientStats {
    count: u64,
    errors: u64,
    total_bytes: u64,
    total_latency_us: u64,
    last_db: u32,
    last_cmd: String,
    last_ts_us: u64,
}

struct CommandStats {
    count: u64,
    errors: u64,
    req_bytes: u64,
    resp_bytes: u64,
    hist: Histogram<u64>,
}

impl CommandStats {
    fn new() -> Self {
        Self {
            count: 0,
            errors: 0,
            req_bytes: 0,
            resp_bytes: 0,
            hist: new_histogram(2),
        }
    }
}

struct SecondBucket {
    second: u64,
    count: u64,
    hist: Histogram<u64>,
}

impl SecondBucket {
    fn new(second: u64) -> Self {
        Self {
            second,
            count: 0,
            hist: new_histogram(2),
        }
    }
}

fn new_histogram(sigfig: u8) -> Histogram<u64> {
    Histogram::<u64>::new_with_bounds(1, MAX_HIST_VALUE_US, sigfig).expect("valid histogram bounds")
}

#[inline]
fn record_hist(hist: &mut Histogram<u64>, latency_us: u64) {
    let clamped = latency_us.clamp(1, MAX_HIST_VALUE_US);
    let _ = hist.record(clamped);
}

/// Real-time bounded-memory RESP analytics engine.
pub struct AnalyticsEngine {
    config: AnalyticsConfig,
    first_ts_us: Option<u64>,
    last_ts_us: Option<u64>,
    total_commands: u64,
    total_errors: u64,
    total_req_bytes: u64,
    total_resp_bytes: u64,
    cache_hits: u64,
    cache_misses: u64,
    push_messages: u64,
    global_hist: Histogram<u64>,
    commands: HashMap<String, CommandStats>,
    error_kinds: HashMap<String, u64>,
    clients: HashMap<u64, ClientStats>,
    hot_keys: SpaceSaving<String>,
    patterns: SpaceSaving<String>,
    big_values: Vec<BigValueEntry>,
    slow_commands: VecDeque<SlowCommandEntry>,
    live_stream: VecDeque<SlowCommandEntry>,
    current_bucket: Option<SecondBucket>,
    qps_history: VecDeque<u64>,
    p99_history_us: VecDeque<u64>,
}

impl AnalyticsEngine {
    pub fn new(config: AnalyticsConfig) -> Self {
        let hist_len = config.history_seconds.max(1);
        let mut qps_history = VecDeque::with_capacity(hist_len);
        let mut p99_history_us = VecDeque::with_capacity(hist_len);
        for _ in 0..hist_len {
            qps_history.push_back(0);
            p99_history_us.push_back(0);
        }

        Self {
            hot_keys: SpaceSaving::new(config.hot_keys_capacity),
            patterns: SpaceSaving::new(config.patterns_capacity),
            big_values: Vec::with_capacity(config.big_values_limit + 1),
            slow_commands: VecDeque::with_capacity(config.slow_log_limit),
            live_stream: VecDeque::with_capacity(config.live_stream_limit),
            config,
            first_ts_us: None,
            last_ts_us: None,
            total_commands: 0,
            total_errors: 0,
            total_req_bytes: 0,
            total_resp_bytes: 0,
            cache_hits: 0,
            cache_misses: 0,
            push_messages: 0,
            global_hist: new_histogram(3),
            commands: HashMap::with_capacity(64),
            error_kinds: HashMap::with_capacity(16),
            clients: HashMap::with_capacity(64),
            current_bucket: None,
            qps_history,
            p99_history_us,
        }
    }

    pub fn hot_keys_len(&self) -> usize {
        self.hot_keys.len()
    }

    pub fn patterns_len(&self) -> usize {
        self.patterns.len()
    }

    pub fn reset(&mut self) {
        self.first_ts_us = None;
        self.last_ts_us = None;
        self.total_commands = 0;
        self.total_errors = 0;
        self.total_req_bytes = 0;
        self.total_resp_bytes = 0;
        self.cache_hits = 0;
        self.cache_misses = 0;
        self.push_messages = 0;
        self.global_hist.reset();
        self.commands.clear();
        self.error_kinds.clear();
        self.clients.clear();
        self.hot_keys.clear();
        self.patterns.clear();
        self.big_values.clear();
        self.slow_commands.clear();
        self.live_stream.clear();
        self.current_bucket = None;
        for v in &mut self.qps_history {
            *v = 0;
        }
        for v in &mut self.p99_history_us {
            *v = 0;
        }
    }

    pub fn record_push(&mut self, resp_bytes: usize) {
        self.push_messages = self.push_messages.saturating_add(1);
        self.total_resp_bytes = self.total_resp_bytes.saturating_add(resp_bytes as u64);
    }

    /// Advance rolling 1-second buckets to `now_sec` even when traffic is idle.
    pub fn tick(&mut self, now_sec: u64) {
        self.advance_buckets(now_sec);
    }

    /// Ingest a single command telemetry event.
    pub fn record(&mut self, ev: TelemetryEvent) {
        if self.first_ts_us.is_none() {
            self.first_ts_us = Some(ev.timestamp_us);
        }
        self.last_ts_us = Some(
            self.last_ts_us
                .map_or(ev.timestamp_us, |prev| prev.max(ev.timestamp_us)),
        );

        let sec = ev.timestamp_us / 1_000_000;
        self.advance_buckets(sec);
        if let Some(bucket) = self.current_bucket.as_mut() {
            bucket.count = bucket.count.saturating_add(1);
            if ev.latency_us > 0 {
                record_hist(&mut bucket.hist, ev.latency_us);
            }
        }

        self.total_commands = self.total_commands.saturating_add(1);
        if ev.is_error {
            self.total_errors = self.total_errors.saturating_add(1);
            let kind = ev.error_kind.clone().unwrap_or_else(|| "ERR".to_owned());
            let k = if self.error_kinds.contains_key(&kind)
                || self.error_kinds.len() < MAX_DISTINCT_ERROR_KINDS
            {
                kind
            } else {
                "OTHER".to_owned()
            };
            *self.error_kinds.entry(k).or_insert(0) += 1;
        }
        match ev.cache_hit {
            Some(true) => self.cache_hits = self.cache_hits.saturating_add(1),
            Some(false) => self.cache_misses = self.cache_misses.saturating_add(1),
            None => {}
        }
        self.total_req_bytes = self.total_req_bytes.saturating_add(ev.req_bytes as u64);
        self.total_resp_bytes = self.total_resp_bytes.saturating_add(ev.resp_bytes as u64);
        if ev.latency_us > 0 {
            record_hist(&mut self.global_hist, ev.latency_us);
        }

        // Per-command stats (bounded to MAX_DISTINCT_COMMANDS)
        let cmd_key =
            if self.commands.contains_key(&ev.cmd) || self.commands.len() < MAX_DISTINCT_COMMANDS {
                ev.cmd.clone()
            } else {
                "OTHER".to_owned()
            };
        let cs = self
            .commands
            .entry(cmd_key)
            .or_insert_with(CommandStats::new);
        cs.count = cs.count.saturating_add(1);
        if ev.is_error {
            cs.errors = cs.errors.saturating_add(1);
        }
        cs.req_bytes = cs.req_bytes.saturating_add(ev.req_bytes as u64);
        cs.resp_bytes = cs.resp_bytes.saturating_add(ev.resp_bytes as u64);
        if ev.latency_us > 0 {
            record_hist(&mut cs.hist, ev.latency_us);
        }

        let total_bytes = ev.req_bytes.saturating_add(ev.resp_bytes);

        // Per-client stats (bounded to MAX_TRACKED_CLIENTS; evict oldest on overflow)
        if ev.client_id != 0 {
            if !self.clients.contains_key(&ev.client_id)
                && self.clients.len() >= MAX_TRACKED_CLIENTS
                && let Some(&oldest_id) = self
                    .clients
                    .iter()
                    .min_by_key(|(_, c)| c.last_ts_us)
                    .map(|(id, _)| id)
            {
                self.clients.remove(&oldest_id);
            }
            let cl = self
                .clients
                .entry(ev.client_id)
                .or_insert_with(|| ClientStats {
                    count: 0,
                    errors: 0,
                    total_bytes: 0,
                    total_latency_us: 0,
                    last_db: ev.db,
                    last_cmd: ev.cmd.clone(),
                    last_ts_us: ev.timestamp_us,
                });
            cl.count = cl.count.saturating_add(1);
            if ev.is_error {
                cl.errors = cl.errors.saturating_add(1);
            }
            cl.total_bytes = cl.total_bytes.saturating_add(total_bytes as u64);
            cl.total_latency_us = cl.total_latency_us.saturating_add(ev.latency_us);
            cl.last_db = ev.db;
            cl.last_cmd = ev.cmd.clone();
            cl.last_ts_us = ev.timestamp_us;
        }

        if let Some(ref key) = ev.key {
            self.hot_keys.observe_with_cache(
                key.clone(),
                total_bytes as u64,
                ev.latency_us,
                ev.is_error,
                ev.cache_hit,
            );

            let pat = ev
                .pattern
                .clone()
                .unwrap_or_else(|| resp_codec::normalize_key_pattern(key));
            self.patterns.observe_with_cache(
                pat.clone(),
                total_bytes as u64,
                ev.latency_us,
                ev.is_error,
                ev.cache_hit,
            );

            self.observe_big_value(BigValueEntry {
                timestamp_us: ev.timestamp_us,
                cmd: ev.cmd.clone(),
                key: key.clone(),
                pattern: pat,
                req_bytes: ev.req_bytes,
                resp_bytes: ev.resp_bytes,
                total_bytes,
                latency_us: ev.latency_us,
            });
        }

        let entry = SlowCommandEntry {
            timestamp_us: ev.timestamp_us,
            client_id: ev.client_id,
            db: ev.db,
            cmd: ev.cmd,
            key: ev.key,
            pattern: ev.pattern,
            req_bytes: ev.req_bytes,
            resp_bytes: ev.resp_bytes,
            latency_us: ev.latency_us,
            is_error: ev.is_error,
        };

        if entry.latency_us >= self.config.slow_threshold_us {
            if self.slow_commands.len() >= self.config.slow_log_limit {
                self.slow_commands.pop_front();
            }
            self.slow_commands.push_back(entry.clone());
        }

        if self.live_stream.len() >= self.config.live_stream_limit {
            self.live_stream.pop_front();
        }
        self.live_stream.push_back(entry);
    }

    fn observe_big_value(&mut self, candidate: BigValueEntry) {
        if self.config.big_values_limit == 0 {
            return;
        }
        if let Some(existing) = self
            .big_values
            .iter_mut()
            .find(|e| e.key == candidate.key && e.cmd == candidate.cmd)
        {
            if candidate.total_bytes > existing.total_bytes {
                *existing = candidate;
                self.big_values
                    .sort_by_key(|a| std::cmp::Reverse(a.total_bytes));
            }
            return;
        }

        if self.big_values.len() < self.config.big_values_limit
            || self
                .big_values
                .last()
                .is_some_and(|tail| candidate.total_bytes > tail.total_bytes)
        {
            self.big_values.push(candidate);
            self.big_values
                .sort_by_key(|a| std::cmp::Reverse(a.total_bytes));
            self.big_values.truncate(self.config.big_values_limit);
        }
    }

    fn advance_buckets(&mut self, target_sec: u64) {
        let Some(cur) = self.current_bucket.as_ref() else {
            self.current_bucket = Some(SecondBucket::new(target_sec));
            return;
        };
        if target_sec <= cur.second {
            return;
        }

        let elapsed = target_sec - cur.second;
        let finished = self
            .current_bucket
            .replace(SecondBucket::new(target_sec))
            .expect("bucket exists");

        let p99 = if finished.hist.is_empty() {
            0
        } else {
            finished.hist.value_at_quantile(0.99)
        };
        self.push_history(finished.count, p99);

        let gap = elapsed
            .saturating_sub(1)
            .min(self.config.history_seconds as u64);
        for _ in 0..gap {
            self.push_history(0, 0);
        }
    }

    fn push_history(&mut self, qps: u64, p99_us: u64) {
        if self.qps_history.len() >= self.config.history_seconds {
            self.qps_history.pop_front();
            self.p99_history_us.pop_front();
        }
        self.qps_history.push_back(qps);
        self.p99_history_us.push_back(p99_us);
    }

    /// Build a point-in-time snapshot of all metrics and leaderboards.
    pub fn snapshot(
        &self,
        active_clients: usize,
        dropped_events: u64,
        top_n: usize,
    ) -> AnalyticsSnapshot {
        let uptime_secs = match (self.first_ts_us, self.last_ts_us) {
            (Some(a), Some(b)) if b > a => (b - a) as f64 / 1_000_000.0,
            _ => 0.0,
        };
        let effective_secs = uptime_secs.max(0.001);
        let avg_qps = if self.total_commands == 0 {
            0.0
        } else {
            self.total_commands as f64 / effective_secs
        };

        let mut qps_history: Vec<u64> = self.qps_history.iter().copied().collect();
        let mut p99_history_us: Vec<u64> = self.p99_history_us.iter().copied().collect();
        let current_qps = if let Some(ref b) = self.current_bucket {
            if !qps_history.is_empty() {
                qps_history.remove(0);
                qps_history.push(b.count);
                p99_history_us.remove(0);
                let cur_p99 = if b.hist.is_empty() {
                    0
                } else {
                    b.hist.value_at_quantile(0.99)
                };
                p99_history_us.push(cur_p99);
            }
            b.count
        } else {
            0
        };

        let total_f = self.total_commands.max(1) as f64;

        let mut commands: Vec<CommandSummary> = self
            .commands
            .iter()
            .map(|(cmd, s)| CommandSummary {
                cmd: cmd.clone(),
                count: s.count,
                share_pct: (s.count as f64 / total_f) * 100.0,
                errors: s.errors,
                req_bytes: s.req_bytes,
                resp_bytes: s.resp_bytes,
                p50_us: hist_q(&s.hist, 0.50),
                p95_us: hist_q(&s.hist, 0.95),
                p99_us: hist_q(&s.hist, 0.99),
                max_us: if s.hist.is_empty() { 0 } else { s.hist.max() },
            })
            .collect();
        commands.sort_by_key(|a| std::cmp::Reverse(a.count));
        commands.truncate(top_n);

        let hot_keys: Vec<HotKeySummary> = self
            .hot_keys
            .top_k(top_n)
            .into_iter()
            .map(|e| {
                let observed = e.count.saturating_sub(e.error).max(1);
                HotKeySummary {
                    key: e.key,
                    count: e.count,
                    est_error: e.error,
                    share_pct: (e.count as f64 / total_f) * 100.0,
                    total_bytes: e.total_bytes,
                    avg_latency_us: e.total_latency_us / observed,
                    errors: e.errors,
                }
            })
            .collect();

        let key_patterns: Vec<PatternSummary> = self
            .patterns
            .top_k(top_n)
            .into_iter()
            .map(|e| {
                let observed = e.count.saturating_sub(e.error).max(1);
                let lookups = e.cache_hits.saturating_add(e.cache_misses);
                let cache_hit_rate_pct = if lookups > 0 {
                    Some((e.cache_hits as f64 / lookups as f64) * 100.0)
                } else {
                    None
                };
                PatternSummary {
                    pattern: e.key,
                    count: e.count,
                    share_pct: (e.count as f64 / total_f) * 100.0,
                    qps: e.count as f64 / effective_secs,
                    total_bytes: e.total_bytes,
                    avg_latency_us: e.total_latency_us / observed,
                    errors: e.errors,
                    cache_hits: e.cache_hits,
                    cache_misses: e.cache_misses,
                    cache_hit_rate_pct,
                }
            })
            .collect();

        let err_total_f = self.total_errors.max(1) as f64;
        let mut error_kinds: Vec<ErrorKindSummary> = self
            .error_kinds
            .iter()
            .map(|(kind, &count)| ErrorKindSummary {
                kind: kind.clone(),
                count,
                share_pct: (count as f64 / err_total_f) * 100.0,
            })
            .collect();
        error_kinds.sort_by_key(|e| std::cmp::Reverse(e.count));
        error_kinds.truncate(top_n);

        let mut clients: Vec<ClientSummary> = self
            .clients
            .iter()
            .map(|(&client_id, c)| ClientSummary {
                client_id,
                count: c.count,
                errors: c.errors,
                total_bytes: c.total_bytes,
                avg_latency_us: c.total_latency_us / c.count.max(1),
                last_db: c.last_db,
                last_cmd: c.last_cmd.clone(),
            })
            .collect();
        clients.sort_by_key(|c| std::cmp::Reverse(c.count));
        clients.truncate(top_n);

        let total_lookups = self.cache_hits.saturating_add(self.cache_misses);
        let cache_hit_rate_pct = if total_lookups > 0 {
            Some((self.cache_hits as f64 / total_lookups as f64) * 100.0)
        } else {
            None
        };

        let mut slow_commands: Vec<SlowCommandEntry> =
            self.slow_commands.iter().rev().cloned().collect();
        slow_commands.truncate(top_n);

        let mut live_stream: Vec<SlowCommandEntry> =
            self.live_stream.iter().rev().cloned().collect();
        live_stream.truncate(top_n);

        let mut big_values = self.big_values.clone();
        big_values.truncate(top_n);

        AnalyticsSnapshot {
            uptime_secs,
            total_commands: self.total_commands,
            total_errors: self.total_errors,
            total_req_bytes: self.total_req_bytes,
            total_resp_bytes: self.total_resp_bytes,
            cache_hits: self.cache_hits,
            cache_misses: self.cache_misses,
            cache_hit_rate_pct,
            active_clients,
            dropped_events,
            push_messages: self.push_messages,
            current_qps,
            avg_qps,
            p50_us: hist_q(&self.global_hist, 0.50),
            p95_us: hist_q(&self.global_hist, 0.95),
            p99_us: hist_q(&self.global_hist, 0.99),
            max_us: if self.global_hist.is_empty() {
                0
            } else {
                self.global_hist.max()
            },
            slow_threshold_us: self.config.slow_threshold_us,
            qps_history,
            p99_history_us,
            commands,
            hot_keys,
            key_patterns,
            big_values,
            slow_commands,
            live_stream,
            error_kinds,
            clients,
        }
    }
}

#[inline]
fn hist_q(hist: &Histogram<u64>, q: f64) -> u64 {
    if hist.is_empty() {
        0
    } else {
        hist.value_at_quantile(q)
    }
}
