use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::metrics::AnalyticsSnapshot;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatternDelta {
    pub pattern: String,
    pub before_count: u64,
    pub after_count: u64,
    pub before_avg_us: u64,
    pub after_avg_us: u64,
    pub latency_delta_us: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandDelta {
    pub cmd: String,
    pub before_count: u64,
    pub after_count: u64,
    pub before_p99_us: u64,
    pub after_p99_us: u64,
    pub p99_delta_us: i64,
    pub before_errors: u64,
    pub after_errors: u64,
}

/// Regression comparison between two [`AnalyticsSnapshot`] reports.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotDiff {
    pub before_commands: u64,
    pub after_commands: u64,
    pub before_avg_qps: f64,
    pub after_avg_qps: f64,
    pub qps_delta_pct: f64,
    pub before_errors: u64,
    pub after_errors: u64,
    pub before_error_rate_pct: f64,
    pub after_error_rate_pct: f64,
    pub before_p50_us: u64,
    pub after_p50_us: u64,
    pub p50_delta_pct: f64,
    pub before_p95_us: u64,
    pub after_p95_us: u64,
    pub p95_delta_pct: f64,
    pub before_p99_us: u64,
    pub after_p99_us: u64,
    pub p99_delta_pct: f64,
    pub before_hit_rate_pct: Option<f64>,
    pub after_hit_rate_pct: Option<f64>,
    pub command_deltas: Vec<CommandDelta>,
    pub pattern_deltas: Vec<PatternDelta>,
}

fn pct_change(before: f64, after: f64) -> f64 {
    if before <= 0.0 {
        if after > 0.0 { 100.0 } else { 0.0 }
    } else {
        ((after - before) / before) * 100.0
    }
}

/// Compute a structured comparison between a baseline (`before`) and candidate (`after`) snapshot.
pub fn diff_snapshots(before: &AnalyticsSnapshot, after: &AnalyticsSnapshot) -> SnapshotDiff {
    let before_err_rate = if before.total_commands == 0 {
        0.0
    } else {
        (before.total_errors as f64 / before.total_commands as f64) * 100.0
    };
    let after_err_rate = if after.total_commands == 0 {
        0.0
    } else {
        (after.total_errors as f64 / after.total_commands as f64) * 100.0
    };

    let b_cmds: HashMap<&str, _> = before
        .commands
        .iter()
        .map(|c| (c.cmd.as_str(), c))
        .collect();
    let a_cmds: HashMap<&str, _> = after.commands.iter().map(|c| (c.cmd.as_str(), c)).collect();
    let mut cmd_names: Vec<&str> = b_cmds.keys().chain(a_cmds.keys()).copied().collect();
    cmd_names.sort_unstable();
    cmd_names.dedup();

    let mut command_deltas: Vec<CommandDelta> = cmd_names
        .into_iter()
        .map(|name| {
            let bc = b_cmds.get(name);
            let ac = a_cmds.get(name);
            let bp99 = bc.map_or(0, |c| c.p99_us);
            let ap99 = ac.map_or(0, |c| c.p99_us);
            CommandDelta {
                cmd: name.to_owned(),
                before_count: bc.map_or(0, |c| c.count),
                after_count: ac.map_or(0, |c| c.count),
                before_p99_us: bp99,
                after_p99_us: ap99,
                p99_delta_us: ap99 as i64 - bp99 as i64,
                before_errors: bc.map_or(0, |c| c.errors),
                after_errors: ac.map_or(0, |c| c.errors),
            }
        })
        .collect();
    command_deltas.sort_by_key(|d| std::cmp::Reverse(d.p99_delta_us.unsigned_abs()));

    let b_pats: HashMap<&str, _> = before
        .key_patterns
        .iter()
        .map(|p| (p.pattern.as_str(), p))
        .collect();
    let a_pats: HashMap<&str, _> = after
        .key_patterns
        .iter()
        .map(|p| (p.pattern.as_str(), p))
        .collect();
    let mut pat_names: Vec<&str> = b_pats.keys().chain(a_pats.keys()).copied().collect();
    pat_names.sort_unstable();
    pat_names.dedup();

    let mut pattern_deltas: Vec<PatternDelta> = pat_names
        .into_iter()
        .map(|name| {
            let bp = b_pats.get(name);
            let ap = a_pats.get(name);
            let b_avg = bp.map_or(0, |p| p.avg_latency_us);
            let a_avg = ap.map_or(0, |p| p.avg_latency_us);
            PatternDelta {
                pattern: name.to_owned(),
                before_count: bp.map_or(0, |p| p.count),
                after_count: ap.map_or(0, |p| p.count),
                before_avg_us: b_avg,
                after_avg_us: a_avg,
                latency_delta_us: a_avg as i64 - b_avg as i64,
            }
        })
        .collect();
    pattern_deltas.sort_by_key(|d| std::cmp::Reverse(d.latency_delta_us.unsigned_abs()));

    SnapshotDiff {
        before_commands: before.total_commands,
        after_commands: after.total_commands,
        before_avg_qps: before.avg_qps,
        after_avg_qps: after.avg_qps,
        qps_delta_pct: pct_change(before.avg_qps, after.avg_qps),
        before_errors: before.total_errors,
        after_errors: after.total_errors,
        before_error_rate_pct: before_err_rate,
        after_error_rate_pct: after_err_rate,
        before_p50_us: before.p50_us,
        after_p50_us: after.p50_us,
        p50_delta_pct: pct_change(before.p50_us as f64, after.p50_us as f64),
        before_p95_us: before.p95_us,
        after_p95_us: after.p95_us,
        p95_delta_pct: pct_change(before.p95_us as f64, after.p95_us as f64),
        before_p99_us: before.p99_us,
        after_p99_us: after.p99_us,
        p99_delta_pct: pct_change(before.p99_us as f64, after.p99_us as f64),
        before_hit_rate_pct: before.cache_hit_rate_pct,
        after_hit_rate_pct: after.cache_hit_rate_pct,
        command_deltas,
        pattern_deltas,
    }
}
