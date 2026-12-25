use std::fmt::Write as _;
use std::fs;

use anyhow::{Context, Result};
use resp_analytics::{AnalyticsSnapshot, SnapshotDiff, diff_snapshots};

use crate::cli::{DiffArgs, OutputFormat};
use crate::report::format_us;

pub struct DiffOutcome {
    pub diff: SnapshotDiff,
    pub rendered: String,
    pub regression_reasons: Vec<String>,
}

pub fn run_diff(args: &DiffArgs) -> Result<DiffOutcome> {
    let before_str = fs::read_to_string(&args.before)
        .with_context(|| format!("failed to read baseline report {}", args.before.display()))?;
    let after_str = fs::read_to_string(&args.after)
        .with_context(|| format!("failed to read candidate report {}", args.after.display()))?;

    let before: AnalyticsSnapshot = serde_json::from_str(&before_str)
        .with_context(|| format!("invalid JSON snapshot in {}", args.before.display()))?;
    let after: AnalyticsSnapshot = serde_json::from_str(&after_str)
        .with_context(|| format!("invalid JSON snapshot in {}", args.after.display()))?;

    let diff = diff_snapshots(&before, &after);
    let rendered = match args.format {
        OutputFormat::Table => render_diff_table(&diff),
        OutputFormat::Json => serde_json::to_string_pretty(&diff)?,
        OutputFormat::Markdown => render_diff_markdown(&diff),
    };

    let mut regression_reasons = Vec::new();
    if let Some(max_pct) = args.fail_on_p99_pct
        && diff.p99_delta_pct > max_pct
    {
        regression_reasons.push(format!(
            "P99 latency regressed by {:+.1}% (limit: +{max_pct:.1}%)",
            diff.p99_delta_pct
        ));
    }
    if args.fail_on_error_increase && diff.after_errors > diff.before_errors {
        regression_reasons.push(format!(
            "Total errors increased from {} to {}",
            diff.before_errors, diff.after_errors
        ));
    }

    Ok(DiffOutcome {
        diff,
        rendered,
        regression_reasons,
    })
}

fn render_diff_table(d: &SnapshotDiff) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "=== resp-tap Report Diff ===");
    let _ = writeln!(
        out,
        "{:<16} {:>14} {:>14} {:>12}",
        "METRIC", "BEFORE", "AFTER", "DELTA"
    );
    let _ = writeln!(
        out,
        "{:<16} {:>14} {:>14} {:>+12}",
        "Commands",
        d.before_commands,
        d.after_commands,
        d.after_commands as i64 - d.before_commands as i64
    );
    let _ = writeln!(
        out,
        "{:<16} {:>14.1} {:>14.1} {:>+11.1}%",
        "Avg QPS", d.before_avg_qps, d.after_avg_qps, d.qps_delta_pct
    );
    let _ = writeln!(
        out,
        "{:<16} {:>14} {:>14} {:>+11.1}%",
        "P50 Latency",
        format_us(d.before_p50_us),
        format_us(d.after_p50_us),
        d.p50_delta_pct
    );
    let _ = writeln!(
        out,
        "{:<16} {:>14} {:>14} {:>+11.1}%",
        "P95 Latency",
        format_us(d.before_p95_us),
        format_us(d.after_p95_us),
        d.p95_delta_pct
    );
    let _ = writeln!(
        out,
        "{:<16} {:>14} {:>14} {:>+11.1}%",
        "P99 Latency",
        format_us(d.before_p99_us),
        format_us(d.after_p99_us),
        d.p99_delta_pct
    );
    let _ = writeln!(
        out,
        "{:<16} {:>14} {:>14} {:>+12}",
        "Errors",
        d.before_errors,
        d.after_errors,
        d.after_errors as i64 - d.before_errors as i64
    );
    if d.before_hit_rate_pct.is_some() || d.after_hit_rate_pct.is_some() {
        let b = d
            .before_hit_rate_pct
            .map_or_else(|| "-".to_owned(), |v| format!("{v:.1}%"));
        let a = d
            .after_hit_rate_pct
            .map_or_else(|| "-".to_owned(), |v| format!("{v:.1}%"));
        let delta = match (d.before_hit_rate_pct, d.after_hit_rate_pct) {
            (Some(bv), Some(av)) => format!("{:+.1} pp", av - bv),
            _ => "-".to_owned(),
        };
        let _ = writeln!(
            out,
            "{:<16} {:>14} {:>14} {:>12}",
            "Cache Hit Rate", b, a, delta
        );
    }

    if !d.command_deltas.is_empty() {
        let _ = writeln!(out, "\n-- Top Command P99 Shifts --");
        let _ = writeln!(
            out,
            "{:<14} {:>12} {:>12} {:>12}",
            "CMD", "BEFORE P99", "AFTER P99", "DELTA"
        );
        for c in d.command_deltas.iter().take(10) {
            let sign = if c.p99_delta_us >= 0 { "+" } else { "-" };
            let _ = writeln!(
                out,
                "{:<14} {:>12} {:>12} {:>12}",
                c.cmd,
                format_us(c.before_p99_us),
                format_us(c.after_p99_us),
                format!("{sign}{}", format_us(c.p99_delta_us.unsigned_abs()))
            );
        }
    }

    out
}

fn render_diff_markdown(d: &SnapshotDiff) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# resp-tap Report Diff\n");
    let _ = writeln!(out, "| Metric | Before | After | Delta |");
    let _ = writeln!(out, "|---|---:|---:|---:|");
    let _ = writeln!(
        out,
        "| Commands | {} | {} | {:+} |",
        d.before_commands,
        d.after_commands,
        d.after_commands as i64 - d.before_commands as i64
    );
    let _ = writeln!(
        out,
        "| Avg QPS | {:.1} | {:.1} | {:+.1}% |",
        d.before_avg_qps, d.after_avg_qps, d.qps_delta_pct
    );
    let _ = writeln!(
        out,
        "| P50 Latency | {} | {} | {:+.1}% |",
        format_us(d.before_p50_us),
        format_us(d.after_p50_us),
        d.p50_delta_pct
    );
    let _ = writeln!(
        out,
        "| P95 Latency | {} | {} | {:+.1}% |",
        format_us(d.before_p95_us),
        format_us(d.after_p95_us),
        d.p95_delta_pct
    );
    let _ = writeln!(
        out,
        "| P99 Latency | {} | {} | {:+.1}% |",
        format_us(d.before_p99_us),
        format_us(d.after_p99_us),
        d.p99_delta_pct
    );
    let _ = writeln!(
        out,
        "| Errors | {} ({:.2}%) | {} ({:.2}%) | {:+} |",
        d.before_errors,
        d.before_error_rate_pct,
        d.after_errors,
        d.after_error_rate_pct,
        d.after_errors as i64 - d.before_errors as i64
    );
    out
}
