use std::fs::File;
use std::io::{self, BufRead, BufReader};

use anyhow::{Context, Result};
use flate2::read::GzDecoder;
use resp_analytics::{
    AnalyticsConfig, AnalyticsEngine, AnalyticsSnapshot, TelemetryEvent, parse_monitor_line,
};

use crate::cli::{AnalyzeArgs, OutputFormat};
use crate::recorder::TrafficRecord;
use crate::report::{render_markdown_report, render_table_report};

/// Stream a JSONL (`.jsonl` / `.jsonl.gz`) recording or `redis-cli MONITOR` log through [`AnalyticsEngine`].
/// Pass `-` as the file path to read directly from stdin (e.g. `redis-cli MONITOR | resp-tap analyze - --from-monitor`).
pub fn run_analyze(args: &AnalyzeArgs) -> Result<AnalyticsSnapshot> {
    let reader: Box<dyn BufRead> = if args.file.as_os_str() == "-" {
        Box::new(BufReader::with_capacity(64 * 1024, io::stdin()))
    } else {
        let file = File::open(&args.file)
            .with_context(|| format!("failed to open input file {}", args.file.display()))?;
        let is_gzip = args
            .file
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("gz"));
        if is_gzip {
            Box::new(BufReader::with_capacity(64 * 1024, GzDecoder::new(file)))
        } else {
            Box::new(BufReader::with_capacity(64 * 1024, file))
        }
    };

    let cfg = AnalyticsConfig {
        slow_threshold_us: (args.slow_ms.max(0.0) * 1000.0) as u64,
        ..AnalyticsConfig::default()
    };
    let mut engine = AnalyticsEngine::new(cfg);

    for line in reader.lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if args.from_monitor || !trimmed.starts_with('{') {
            if let Some(ev) = parse_monitor_line(trimmed) {
                engine.record(ev);
            }
        } else if let Ok(rec) = serde_json::from_str::<TrafficRecord>(trimmed) {
            engine.record(TelemetryEvent::from(&rec));
        }
    }

    Ok(engine.snapshot(0, 0, args.top))
}

pub fn format_analysis(snap: &AnalyticsSnapshot, format: OutputFormat) -> Result<String> {
    match format {
        OutputFormat::Table => Ok(render_table_report(snap)),
        OutputFormat::Json => Ok(serde_json::to_string_pretty(snap)?),
        OutputFormat::Markdown => Ok(render_markdown_report(snap)),
    }
}
