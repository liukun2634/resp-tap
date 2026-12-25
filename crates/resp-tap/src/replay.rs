use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::BytesMut;
use flate2::read::GzDecoder;
use hdrhistogram::Histogram;
use resp_codec::{ScanConfig, ScanStatus, scan_frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::cli::ReplayArgs;
use crate::recorder::TrafficRecord;
use crate::report::format_us;

/// Summary returned by [`run_replay`] comparing original vs replayed execution.
#[derive(Debug, Clone)]
pub struct ReplaySummary {
    pub total_replayed: u64,
    pub skipped_writes: u64,
    pub elapsed_secs: f64,
    pub replayed_qps: f64,
    pub orig_errors: u64,
    pub replay_errors: u64,
    pub orig_p50_us: u64,
    pub orig_p95_us: u64,
    pub orig_p99_us: u64,
    pub replay_p50_us: u64,
    pub replay_p95_us: u64,
    pub replay_p99_us: u64,
    pub replay_max_us: u64,
}

pub async fn run_replay(args: &ReplayArgs) -> Result<ReplaySummary> {
    let file = File::open(&args.file)
        .with_context(|| format!("failed to open recording file {}", args.file.display()))?;
    let is_gzip = args
        .file
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("gz"));
    let reader: Box<dyn BufRead> = if is_gzip {
        Box::new(BufReader::with_capacity(64 * 1024, GzDecoder::new(file)))
    } else {
        Box::new(BufReader::with_capacity(64 * 1024, file))
    };

    let mut records = Vec::new();
    let mut skipped_writes = 0u64;
    let mut orig_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
    let mut orig_errors = 0u64;

    for line in reader.lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec: TrafficRecord = serde_json::from_str(trimmed)
            .with_context(|| format!("invalid JSONL line in {}", args.file.display()))?;
        if args.read_only && resp_codec::is_mutating_command(&rec.cmd) {
            skipped_writes += 1;
            continue;
        }
        if rec.is_error {
            orig_errors += 1;
        }
        let _ = orig_hist.record(rec.latency_us.clamp(1, 60_000_000));
        records.push(rec);
    }

    if records.is_empty() {
        bail!("recording file contains zero replayable records (skipped_writes={skipped_writes})");
    }

    let first_ts = records[0].timestamp_us;
    let speed = args.speed;
    let target = Arc::new(args.target.clone());
    let replay_errors = Arc::new(AtomicU64::new(0));
    let total = records.len() as u64;
    let started = Instant::now();

    let mut handles = Vec::new();

    if args.preserve_clients {
        let mut by_client: BTreeMap<u64, Vec<TrafficRecord>> = BTreeMap::new();
        for rec in records {
            by_client.entry(rec.client_id).or_default().push(rec);
        }
        let sessions: Arc<Vec<Vec<TrafficRecord>>> = Arc::new(by_client.into_values().collect());
        let next_session = Arc::new(AtomicUsize::new(0));
        let concurrency = args.concurrency.max(1).min(sessions.len());

        for _ in 0..concurrency {
            let sess = Arc::clone(&sessions);
            let sidx = Arc::clone(&next_session);
            let errs = Arc::clone(&replay_errors);
            let tgt = Arc::clone(&target);

            handles.push(tokio::spawn(async move {
                let mut local_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
                let scan_cfg = ScanConfig::default();

                loop {
                    let i = sidx.fetch_add(1, Ordering::Relaxed);
                    if i >= sess.len() {
                        break;
                    }
                    let mut stream = TcpStream::connect(tgt.as_str()).await?;
                    let _ = stream.set_nodelay(true);
                    let mut read_buf = BytesMut::with_capacity(16 * 1024);
                    let mut current_db = 0u32;

                    for rec in &sess[i] {
                        replay_one_record(
                            rec,
                            first_ts,
                            speed,
                            started,
                            &mut stream,
                            &mut read_buf,
                            &scan_cfg,
                            &mut current_db,
                            &mut local_hist,
                            &errs,
                        )
                        .await?;
                    }
                }
                Ok::<Histogram<u64>, anyhow::Error>(local_hist)
            }));
        }
    } else {
        let concurrency = args.concurrency.max(1).min(records.len());
        let records = Arc::new(records);
        let next_idx = Arc::new(AtomicUsize::new(0));

        for _ in 0..concurrency {
            let recs = Arc::clone(&records);
            let idx = Arc::clone(&next_idx);
            let errs = Arc::clone(&replay_errors);
            let tgt = Arc::clone(&target);

            handles.push(tokio::spawn(async move {
                let mut stream = TcpStream::connect(tgt.as_str()).await?;
                let _ = stream.set_nodelay(true);
                let mut read_buf = BytesMut::with_capacity(16 * 1024);
                let scan_cfg = ScanConfig::default();
                let mut local_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
                let mut current_db = 0u32;

                loop {
                    let i = idx.fetch_add(1, Ordering::Relaxed);
                    if i >= recs.len() {
                        break;
                    }
                    replay_one_record(
                        &recs[i],
                        first_ts,
                        speed,
                        started,
                        &mut stream,
                        &mut read_buf,
                        &scan_cfg,
                        &mut current_db,
                        &mut local_hist,
                        &errs,
                    )
                    .await?;
                }

                Ok::<Histogram<u64>, anyhow::Error>(local_hist)
            }));
        }
    }

    let mut replay_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
    for h in handles {
        let local = h.await??;
        replay_hist.add(&local)?;
    }

    let elapsed_secs = started.elapsed().as_secs_f64().max(0.000_001);
    let summary = ReplaySummary {
        total_replayed: total,
        skipped_writes,
        elapsed_secs,
        replayed_qps: total as f64 / elapsed_secs,
        orig_errors,
        replay_errors: replay_errors.load(Ordering::Relaxed),
        orig_p50_us: orig_hist.value_at_quantile(0.50),
        orig_p95_us: orig_hist.value_at_quantile(0.95),
        orig_p99_us: orig_hist.value_at_quantile(0.99),
        replay_p50_us: replay_hist.value_at_quantile(0.50),
        replay_p95_us: replay_hist.value_at_quantile(0.95),
        replay_p99_us: replay_hist.value_at_quantile(0.99),
        replay_max_us: replay_hist.max(),
    };

    Ok(summary)
}

pub fn print_replay_summary(summary: &ReplaySummary, target: &str) {
    println!("=== resp-tap Replay Summary ===");
    println!(
        "Target: {target} | Replayed: {} commands (skipped writes: {}) in {:.2}s ({:.0} ops/sec)",
        summary.total_replayed, summary.skipped_writes, summary.elapsed_secs, summary.replayed_qps
    );
    println!(
        "{:<12} {:>12} {:>12} {:>12}",
        "METRIC", "ORIGINAL", "REPLAYED", "DELTA"
    );
    print_delta_row("P50", summary.orig_p50_us, summary.replay_p50_us);
    print_delta_row("P95", summary.orig_p95_us, summary.replay_p95_us);
    print_delta_row("P99", summary.orig_p99_us, summary.replay_p99_us);
    println!(
        "{:<12} {:>12} {:>12} {:>12}",
        "Max",
        "-",
        format_us(summary.replay_max_us),
        "-"
    );
    println!(
        "{:<12} {:>12} {:>12} {:>+12}",
        "Errors",
        summary.orig_errors,
        summary.replay_errors,
        summary.replay_errors as i64 - summary.orig_errors as i64
    );
}

fn print_delta_row(label: &str, orig_us: u64, rep_us: u64) {
    let diff = rep_us as i64 - orig_us as i64;
    let delta_str = if diff >= 0 {
        format!("+{}", format_us(diff as u64))
    } else {
        format!("-{}", format_us(diff.unsigned_abs()))
    };
    println!(
        "{:<12} {:>12} {:>12} {:>12}",
        label,
        format_us(orig_us),
        format_us(rep_us),
        delta_str
    );
}

#[allow(clippy::too_many_arguments)]
async fn replay_one_record(
    rec: &TrafficRecord,
    first_ts: u64,
    speed: f64,
    started: Instant,
    stream: &mut TcpStream,
    read_buf: &mut BytesMut,
    scan_cfg: &ScanConfig,
    current_db: &mut u32,
    local_hist: &mut Histogram<u64>,
    errs: &AtomicU64,
) -> Result<()> {
    if speed > 0.0 && rec.timestamp_us > first_ts {
        let target_offset_us = ((rec.timestamp_us - first_ts) as f64 / speed) as u64;
        let target_dur = Duration::from_micros(target_offset_us);
        let elapsed = started.elapsed();
        if target_dur > elapsed {
            tokio::time::sleep(target_dur - elapsed).await;
        }
    }

    if rec.db != *current_db && rec.cmd != "SELECT" {
        let sel = format!(
            "*2\r\n$6\r\nSELECT\r\n${}\r\n{}\r\n",
            rec.db.to_string().len(),
            rec.db
        );
        stream.write_all(sel.as_bytes()).await?;
        let _ = read_one_reply(stream, read_buf, scan_cfg).await?;
        *current_db = rec.db;
    }

    let Some(raw) = rec.decode_raw_cmd() else {
        return Ok(());
    };
    let t0 = Instant::now();
    stream.write_all(&raw).await?;
    let is_err = read_one_reply(stream, read_buf, scan_cfg).await?;
    let lat_us = (t0.elapsed().as_micros() as u64).clamp(1, 60_000_000);
    let _ = local_hist.record(lat_us);
    if is_err {
        errs.fetch_add(1, Ordering::Relaxed);
    }
    if rec.cmd == "SELECT" && !is_err {
        *current_db = rec.db;
    }
    Ok(())
}

async fn read_one_reply(
    stream: &mut TcpStream,
    buf: &mut BytesMut,
    cfg: &ScanConfig,
) -> Result<bool> {
    loop {
        match scan_frame(buf, false, cfg)? {
            ScanStatus::Complete(span) => {
                let _ = buf.split_to(span.len);
                if span.is_push {
                    continue;
                }
                return Ok(span.is_error);
            }
            ScanStatus::NeedMore => {
                let n = stream.read_buf(buf).await?;
                if n == 0 {
                    bail!("unexpected EOF from replay target");
                }
            }
        }
    }
}
