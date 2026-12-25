use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use anyhow::Result;
use resp_analytics::AnalyticsSnapshot;

/// Format byte sizes in human-readable form.
pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    const GB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GiB", b / GB)
    } else if b >= MB {
        format!("{:.2} MiB", b / MB)
    } else if b >= KB {
        format!("{:.2} KiB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

/// Format microsecond durations cleanly.
pub fn format_us(us: u64) -> String {
    if us >= 1_000_000 {
        format!("{:.2} s", us as f64 / 1_000_000.0)
    } else if us >= 1_000 {
        format!("{:.2} ms", us as f64 / 1_000.0)
    } else {
        format!("{us} us")
    }
}

pub fn render_table_report(snap: &AnalyticsSnapshot) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "=== resp-tap Diagnostic Report ===");
    let _ = writeln!(
        out,
        "Commands: {} | Errors: {} | Avg QPS: {:.1} | Active Clients: {} | Dropped Telemetry: {}",
        snap.total_commands,
        snap.total_errors,
        snap.avg_qps,
        snap.active_clients,
        snap.dropped_events
    );
    let _ = writeln!(
        out,
        "Traffic : RX {} / TX {} | Latency: P50={} P95={} P99={} Max={}",
        format_bytes(snap.total_req_bytes),
        format_bytes(snap.total_resp_bytes),
        format_us(snap.p50_us),
        format_us(snap.p95_us),
        format_us(snap.p99_us),
        format_us(snap.max_us)
    );
    if let Some(hr) = snap.cache_hit_rate_pct {
        let _ = writeln!(
            out,
            "Cache   : Hit Rate {:.1}% ({} hits / {} misses)",
            hr, snap.cache_hits, snap.cache_misses
        );
    }
    if !snap.error_kinds.is_empty() {
        let kinds = snap
            .error_kinds
            .iter()
            .take(8)
            .map(|e| format!("{}={}", e.kind, e.count))
            .collect::<Vec<_>>()
            .join(", ");
        let _ = writeln!(out, "Errors  : {kinds}");
    }

    if !snap.commands.is_empty() {
        let _ = writeln!(out, "\n-- Top Commands --");
        let _ = writeln!(
            out,
            "{:<14} {:>10} {:>7} {:>7} {:>10} {:>10} {:>10}",
            "CMD", "COUNT", "SHARE", "ERR", "P50", "P99", "TX BYTES"
        );
        for c in &snap.commands {
            let _ = writeln!(
                out,
                "{:<14} {:>10} {:>6.1}% {:>7} {:>10} {:>10} {:>10}",
                c.cmd,
                c.count,
                c.share_pct,
                c.errors,
                format_us(c.p50_us),
                format_us(c.p99_us),
                format_bytes(c.resp_bytes)
            );
        }
    }

    if !snap.key_patterns.is_empty() {
        let _ = writeln!(out, "\n-- Top Key Patterns --");
        let _ = writeln!(
            out,
            "{:<36} {:>10} {:>7} {:>9} {:>10} {:>10}",
            "PATTERN", "COUNT", "SHARE", "QPS", "AVG LAT", "BYTES"
        );
        for p in &snap.key_patterns {
            let _ = writeln!(
                out,
                "{:<36} {:>10} {:>6.1}% {:>9.1} {:>10} {:>10}",
                truncate(&p.pattern, 36),
                p.count,
                p.share_pct,
                p.qps,
                format_us(p.avg_latency_us),
                format_bytes(p.total_bytes)
            );
        }
    }

    if !snap.hot_keys.is_empty() {
        let _ = writeln!(out, "\n-- Top Hot Keys (Space-Saving Top-K) --");
        let _ = writeln!(
            out,
            "{:<36} {:>10} {:>7} {:>10} {:>10}",
            "KEY", "COUNT", "SHARE", "AVG LAT", "BYTES"
        );
        for k in &snap.hot_keys {
            let _ = writeln!(
                out,
                "{:<36} {:>10} {:>6.1}% {:>10} {:>10}",
                truncate(&k.key, 36),
                k.count,
                k.share_pct,
                format_us(k.avg_latency_us),
                format_bytes(k.total_bytes)
            );
        }
    }

    if !snap.big_values.is_empty() {
        let _ = writeln!(out, "\n-- Big Payloads --");
        let _ = writeln!(
            out,
            "{:<10} {:<32} {:>10} {:>10} {:>10}",
            "CMD", "KEY", "REQ", "RESP", "LATENCY"
        );
        for b in &snap.big_values {
            let _ = writeln!(
                out,
                "{:<10} {:<32} {:>10} {:>10} {:>10}",
                b.cmd,
                truncate(&b.key, 32),
                format_bytes(b.req_bytes as u64),
                format_bytes(b.resp_bytes as u64),
                format_us(b.latency_us)
            );
        }
    }

    if !snap.slow_commands.is_empty() {
        let _ = writeln!(
            out,
            "\n-- Slow Commands (>= {}) --",
            format_us(snap.slow_threshold_us)
        );
        let _ = writeln!(
            out,
            "{:<10} {:<32} {:>10} {:>10}",
            "CMD", "KEY", "LATENCY", "BYTES"
        );
        for s in &snap.slow_commands {
            let _ = writeln!(
                out,
                "{:<10} {:<32} {:>10} {:>10}",
                s.cmd,
                truncate(s.key.as_deref().unwrap_or("-"), 32),
                format_us(s.latency_us),
                format_bytes((s.req_bytes + s.resp_bytes) as u64)
            );
        }
    }

    out
}

pub fn render_markdown_report(snap: &AnalyticsSnapshot) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# resp-tap Diagnostic Report\n");
    let _ = writeln!(out, "## Summary\n");
    let _ = writeln!(out, "| Metric | Value |");
    let _ = writeln!(out, "|---|---|");
    let _ = writeln!(out, "| Total Commands | {} |", snap.total_commands);
    let _ = writeln!(out, "| Total Errors | {} |", snap.total_errors);
    let _ = writeln!(out, "| Average QPS | {:.1} |", snap.avg_qps);
    let _ = writeln!(
        out,
        "| Request Bytes | {} |",
        format_bytes(snap.total_req_bytes)
    );
    let _ = writeln!(
        out,
        "| Response Bytes | {} |",
        format_bytes(snap.total_resp_bytes)
    );
    let _ = writeln!(
        out,
        "| Latency (P50 / P95 / P99 / Max) | {} / {} / {} / {} |",
        format_us(snap.p50_us),
        format_us(snap.p95_us),
        format_us(snap.p99_us),
        format_us(snap.max_us)
    );
    let _ = writeln!(
        out,
        "| Dropped Telemetry Events | {} |",
        snap.dropped_events
    );
    if let Some(hr) = snap.cache_hit_rate_pct {
        let _ = writeln!(
            out,
            "| Cache Hit Rate | {:.1}% ({} hits / {} misses) |",
            hr, snap.cache_hits, snap.cache_misses
        );
    }

    if !snap.error_kinds.is_empty() {
        let _ = writeln!(out, "\n## Error Breakdown\n");
        let _ = writeln!(out, "| Error Kind | Count | Share |");
        let _ = writeln!(out, "|---|---:|---:|");
        for e in &snap.error_kinds {
            let _ = writeln!(out, "| `{}` | {} | {:.1}% |", e.kind, e.count, e.share_pct);
        }
    }

    if !snap.commands.is_empty() {
        let _ = writeln!(out, "\n## Command Breakdown\n");
        let _ = writeln!(
            out,
            "| Command | Count | Share | Errors | P50 | P99 | Resp Bytes |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
        for c in &snap.commands {
            let _ = writeln!(
                out,
                "| `{}` | {} | {:.1}% | {} | {} | {} | {} |",
                c.cmd,
                c.count,
                c.share_pct,
                c.errors,
                format_us(c.p50_us),
                format_us(c.p99_us),
                format_bytes(c.resp_bytes)
            );
        }
    }

    if !snap.key_patterns.is_empty() {
        let _ = writeln!(out, "\n## Key Patterns\n");
        let _ = writeln!(
            out,
            "| Pattern | Count | Share | QPS | Avg Latency | Total Bytes |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|");
        for p in &snap.key_patterns {
            let _ = writeln!(
                out,
                "| `{}` | {} | {:.1}% | {:.1} | {} | {} |",
                p.pattern,
                p.count,
                p.share_pct,
                p.qps,
                format_us(p.avg_latency_us),
                format_bytes(p.total_bytes)
            );
        }
    }

    if !snap.hot_keys.is_empty() {
        let _ = writeln!(out, "\n## Hot Keys (Space-Saving Top-K)\n");
        let _ = writeln!(out, "| Key | Count | Share | Avg Latency | Total Bytes |");
        let _ = writeln!(out, "|---|---:|---:|---:|---:|");
        for k in &snap.hot_keys {
            let _ = writeln!(
                out,
                "| `{}` | {} | {:.1}% | {} | {} |",
                k.key,
                k.count,
                k.share_pct,
                format_us(k.avg_latency_us),
                format_bytes(k.total_bytes)
            );
        }
    }

    if !snap.big_values.is_empty() {
        let _ = writeln!(out, "\n## Big Payloads\n");
        let _ = writeln!(out, "| Command | Key | Req Bytes | Resp Bytes | Latency |");
        let _ = writeln!(out, "|---|---|---:|---:|---:|");
        for b in &snap.big_values {
            let _ = writeln!(
                out,
                "| `{}` | `{}` | {} | {} | {} |",
                b.cmd,
                b.key,
                format_bytes(b.req_bytes as u64),
                format_bytes(b.resp_bytes as u64),
                format_us(b.latency_us)
            );
        }
    }

    out
}

pub fn write_reports(
    snap: &AnalyticsSnapshot,
    json_path: Option<&Path>,
    md_path: Option<&Path>,
) -> Result<()> {
    if let Some(path) = json_path {
        let json = serde_json::to_string_pretty(snap)?;
        fs::write(path, json)?;
    }
    if let Some(path) = md_path {
        let md = render_markdown_report(snap);
        fs::write(path, md)?;
    }
    Ok(())
}

fn truncate(s: &str, max_len: usize) -> String {
    if s.chars().count() <= max_len {
        s.to_owned()
    } else {
        let mut out: String = s.chars().take(max_len.saturating_sub(3)).collect();
        out.push_str("...");
        out
    }
}
