#![forbid(unsafe_code)]

pub mod diff;
pub mod metrics;
pub mod monitor;
pub mod space_saving;

pub use diff::{CommandDelta, PatternDelta, SnapshotDiff, diff_snapshots};
pub use metrics::{
    AnalyticsConfig, AnalyticsEngine, AnalyticsSnapshot, BigValueEntry, ClientSummary,
    CommandSummary, ErrorKindSummary, HotKeySummary, PatternSummary, SlowCommandEntry,
    TelemetryEvent,
};
pub use monitor::parse_monitor_line;
pub use space_saving::{SpaceSaving, SpaceSavingEntry};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_memory_under_100k_unique_keys_and_top_k_accuracy() {
        let cfg = AnalyticsConfig {
            hot_keys_capacity: 256,
            patterns_capacity: 128,
            big_values_limit: 16,
            slow_log_limit: 32,
            slow_threshold_us: 5_000,
            live_stream_limit: 32,
            history_seconds: 60,
        };
        let mut engine = AnalyticsEngine::new(cfg);

        // Inject 100,000 unique noise keys plus 3 genuine hot keys.
        let mut ts = 1_700_000_000_000_000u64;
        for i in 0..100_000u64 {
            ts += 10;
            engine.record(TelemetryEvent {
                timestamp_us: ts,
                client_id: 1,
                db: 0,
                cmd: "GET".into(),
                key: Some(format!("noise:key:{i}")),
                pattern: Some("noise:key:{id}".into()),
                req_bytes: 32,
                resp_bytes: 64,
                latency_us: 200,
                is_error: false,
                error_kind: None,
                cache_hit: Some(true),
            });
            if i % 20 == 0 {
                engine.record(TelemetryEvent {
                    timestamp_us: ts,
                    client_id: 1,
                    db: 0,
                    cmd: "GET".into(),
                    key: Some("hot:alpha".into()),
                    pattern: Some("hot:alpha".into()),
                    req_bytes: 28,
                    resp_bytes: 128,
                    latency_us: 150,
                    is_error: false,
                    error_kind: None,
                    cache_hit: Some(true),
                });
            }
            if i % 40 == 0 {
                engine.record(TelemetryEvent {
                    timestamp_us: ts,
                    client_id: 2,
                    db: 0,
                    cmd: "HGETALL".into(),
                    key: Some("hot:beta".into()),
                    pattern: Some("hot:beta".into()),
                    req_bytes: 30,
                    resp_bytes: 4096,
                    latency_us: 8_000,
                    is_error: false,
                    error_kind: None,
                    cache_hit: None,
                });
            }
        }

        // Strict bounded memory guarantee
        assert!(engine.hot_keys_len() <= 256);
        assert!(engine.patterns_len() <= 128);

        let snap = engine.snapshot(2, 0, 10);
        assert_eq!(snap.total_commands, 100_000 + 5_000 + 2_500);
        assert_eq!(snap.hot_keys[0].key, "hot:alpha");
        assert!(snap.hot_keys[0].count >= 5_000);
        assert_eq!(snap.hot_keys[1].key, "hot:beta");
        assert!(snap.hot_keys[1].count >= 2_500);
        assert_eq!(snap.big_values[0].key, "hot:beta");
        assert_eq!(snap.big_values[0].resp_bytes, 4096);
        assert_eq!(snap.slow_commands.len(), 10); // truncated to top_n=10
    }

    #[test]
    fn percentile_accuracy_and_rolling_history() {
        let mut engine = AnalyticsEngine::new(AnalyticsConfig::default());
        let base_ts = 1_700_000_000_000_000u64;

        // Record 1..=1000 us uniformly across 3 seconds
        for i in 1..=1000u64 {
            let sec_offset = (i / 334) * 1_000_000;
            engine.record(TelemetryEvent {
                timestamp_us: base_ts + sec_offset + i,
                client_id: 1,
                db: 0,
                cmd: "SET".into(),
                key: Some(format!("user:{i}:profile")),
                pattern: Some("user:{id}:profile".into()),
                req_bytes: 40,
                resp_bytes: 5,
                latency_us: i,
                is_error: i % 100 == 0,
                error_kind: if i % 100 == 0 {
                    Some("WRONGTYPE".into())
                } else {
                    None
                },
                cache_hit: None,
            });
        }

        let snap = engine.snapshot(1, 0, 10);
        assert_eq!(snap.total_commands, 1000);
        assert_eq!(snap.total_errors, 10);
        assert!((490..=510).contains(&snap.p50_us), "p50={}", snap.p50_us);
        assert!((940..=960).contains(&snap.p95_us), "p95={}", snap.p95_us);
        assert!((980..=1000).contains(&snap.p99_us), "p99={}", snap.p99_us);
        assert_eq!(snap.max_us, 1000);
        assert_eq!(snap.qps_history.len(), 60);
        assert_eq!(snap.key_patterns[0].pattern, "user:{id}:profile");
    }

    #[test]
    fn parse_redis_cli_monitor_lines() {
        let line1 = r#"1700000000.123456 [0 127.0.0.1:54321] "GET" "user:10293:cart""#;
        let ev1 = parse_monitor_line(line1).expect("valid monitor line");
        assert_eq!(ev1.timestamp_us, 1_700_000_000_123_456);
        assert_eq!(ev1.db, 0);
        assert_eq!(ev1.cmd, "GET");
        assert_eq!(ev1.key.as_deref(), Some("user:10293:cart"));
        assert_eq!(ev1.pattern.as_deref(), Some("user:{id}:cart"));

        let line2 = r#"1700000001.5 [3 [::1]:60000] "HSET" "session:550e8400-e29b-41d4-a716-446655440000" "f" "hello \"world\"""#;
        let ev2 = parse_monitor_line(line2).expect("valid ipv6 monitor line");
        assert_eq!(ev2.timestamp_us, 1_700_000_001_500_000);
        assert_eq!(ev2.db, 3);
        assert_eq!(ev2.cmd, "HSET");
        assert_eq!(ev2.pattern.as_deref(), Some("session:{uuid}"));

        assert!(parse_monitor_line("OK").is_none());
        assert!(parse_monitor_line("").is_none());
    }

    #[test]
    fn cache_hit_rate_error_kinds_clients_and_snapshot_diff() {
        let mut before_eng = AnalyticsEngine::new(AnalyticsConfig::default());
        let mut after_eng = AnalyticsEngine::new(AnalyticsConfig::default());
        let base = 1_700_000_000_000_000u64;

        for i in 0..10u64 {
            before_eng.record(TelemetryEvent {
                timestamp_us: base + i * 1000,
                client_id: 1,
                db: 0,
                cmd: "GET".into(),
                key: Some(format!("user:{i}")),
                pattern: Some("user:{id}".into()),
                req_bytes: 20,
                resp_bytes: 30,
                latency_us: 200,
                is_error: false,
                error_kind: None,
                cache_hit: Some(i < 8), // 80% hit rate
            });
            after_eng.record(TelemetryEvent {
                timestamp_us: base + i * 1000,
                client_id: if i % 2 == 0 { 1 } else { 2 },
                db: 1,
                cmd: "GET".into(),
                key: Some(format!("user:{i}")),
                pattern: Some("user:{id}".into()),
                req_bytes: 20,
                resp_bytes: 30,
                latency_us: 400, // 2x slower
                is_error: i == 9,
                error_kind: if i == 9 { Some("MOVED".into()) } else { None },
                cache_hit: if i == 9 { None } else { Some(i < 5) },
            });
        }

        let b_snap = before_eng.snapshot(1, 0, 10);
        let a_snap = after_eng.snapshot(2, 0, 10);

        assert_eq!(b_snap.cache_hits, 8);
        assert_eq!(b_snap.cache_misses, 2);
        assert!((b_snap.cache_hit_rate_pct.unwrap() - 80.0).abs() < 0.01);
        assert_eq!(a_snap.error_kinds[0].kind, "MOVED");
        assert_eq!(a_snap.error_kinds[0].count, 1);
        assert_eq!(a_snap.clients.len(), 2);

        let diff = diff_snapshots(&b_snap, &a_snap);
        assert!(diff.p99_delta_pct > 90.0);
        assert_eq!(diff.before_errors, 0);
        assert_eq!(diff.after_errors, 1);
        assert_eq!(diff.command_deltas[0].cmd, "GET");
        assert_eq!(diff.pattern_deltas[0].pattern, "user:{id}");
    }
}
