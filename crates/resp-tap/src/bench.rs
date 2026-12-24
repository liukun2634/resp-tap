use std::sync::Arc;
use std::time::Instant;

use anyhow::{Result, bail};
use bytes::BytesMut;
use hdrhistogram::Histogram;
use resp_analytics::AnalyticsConfig;
use resp_codec::{ScanConfig, ScanStatus, scan_frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::cli::BenchArgs;
use crate::proxy::{FaultConfig, ProxyConfig, spawn_proxy};
use crate::report::format_us;
use crate::standalone::spawn_standalone;

#[derive(Debug, Clone)]
pub struct PhaseResult {
    pub label: String,
    pub total_requests: usize,
    pub elapsed_secs: f64,
    pub ops_per_sec: f64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

#[derive(Debug, Clone)]
pub struct BenchReport {
    pub direct: PhaseResult,
    pub proxy: Option<PhaseResult>,
    pub clients: usize,
    pub pipeline: usize,
    pub value_size: usize,
}

pub async fn run_bench(args: &BenchArgs) -> Result<BenchReport> {
    let clients = args.clients.max(1);
    let requests = args.requests.max(clients);
    let pipeline = args.pipeline.max(1);
    let value_size = args.value_size.max(1);

    let mut standalone_guard = None;
    let mut proxy_guard = None;

    let (direct_addr, proxy_addr) = if args.standalone {
        let srv = spawn_standalone("127.0.0.1:0", None).await?;
        let srv_addr = srv.addr.to_string();
        let prx = spawn_proxy(
            ProxyConfig {
                listen_addr: "127.0.0.1:0".to_owned(),
                upstream_addr: srv_addr.clone(),
                analytics: AnalyticsConfig::default(),
                fault: FaultConfig::default(),
                capture_raw: false,
            },
            None,
        )
        .await?;
        let prx_addr = prx.addr().to_string();
        standalone_guard = Some(srv);
        proxy_guard = Some(prx);
        (srv_addr, Some(prx_addr))
    } else {
        (args.target.clone(), args.proxy.clone())
    };

    // Warmup seed keys so GETs return real values of `value_size` bytes.
    seed_keys(&direct_addr, 256, value_size).await?;

    let direct = run_phase(
        "Direct",
        &direct_addr,
        clients,
        requests,
        pipeline,
        value_size,
    )
    .await?;
    let proxy = if let Some(ref paddr) = proxy_addr {
        Some(
            run_phase(
                "resp-tap proxy",
                paddr,
                clients,
                requests,
                pipeline,
                value_size,
            )
            .await?,
        )
    } else {
        None
    };

    if let Some(p) = proxy_guard {
        p.shutdown().await;
    }
    if let Some(s) = standalone_guard {
        s.shutdown().await;
    }

    Ok(BenchReport {
        direct,
        proxy,
        clients,
        pipeline,
        value_size,
    })
}

async fn seed_keys(addr: &str, count: usize, value_size: usize) -> Result<()> {
    let mut stream = TcpStream::connect(addr).await?;
    let _ = stream.set_nodelay(true);
    let val = "x".repeat(value_size);
    let mut payload = BytesMut::new();
    for i in 0..count {
        let key = format!("bench:key:{i}");
        let cmd = format!(
            "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
            key.len(),
            key,
            val.len(),
            val
        );
        payload.extend_from_slice(cmd.as_bytes());
    }
    stream.write_all(&payload).await?;
    let mut rbuf = BytesMut::with_capacity(8192);
    let cfg = ScanConfig::default();
    let mut got = 0usize;
    while got < count {
        match scan_frame(&rbuf, false, &cfg)? {
            ScanStatus::Complete(span) => {
                let _ = rbuf.split_to(span.len);
                got += 1;
            }
            ScanStatus::NeedMore => {
                let n = stream.read_buf(&mut rbuf).await?;
                if n == 0 {
                    bail!("EOF while seeding benchmark keys");
                }
            }
        }
    }
    Ok(())
}

async fn run_phase(
    label: &str,
    addr: &str,
    clients: usize,
    total_requests: usize,
    pipeline: usize,
    value_size: usize,
) -> Result<PhaseResult> {
    let addr = Arc::new(addr.to_owned());
    let val = Arc::new("v".repeat(value_size));
    let per_client = total_requests / clients;
    let remainder = total_requests % clients;

    // Pre-connect all clients before starting the clock
    let mut streams = Vec::with_capacity(clients);
    for _ in 0..clients {
        let s = TcpStream::connect(addr.as_str()).await?;
        let _ = s.set_nodelay(true);
        streams.push(s);
    }

    let started = Instant::now();
    let mut handles = Vec::with_capacity(clients);

    for (cid, mut stream) in streams.into_iter().enumerate() {
        let count = per_client + usize::from(cid < remainder);
        let val_ref = Arc::clone(&val);

        handles.push(tokio::spawn(async move {
            let mut rbuf = BytesMut::with_capacity(64 * 1024);
            let mut wbuf = BytesMut::with_capacity(64 * 1024);
            let cfg = ScanConfig::default();
            let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;

            let mut done = 0usize;
            while done < count {
                let batch = pipeline.min(count - done);
                wbuf.clear();
                for j in 0..batch {
                    let seq = done + j;
                    let key_idx = (cid * 31 + seq) % 256;
                    let key = format!("bench:key:{key_idx}");
                    if seq.is_multiple_of(5) {
                        let cmd = format!(
                            "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                            key.len(),
                            key,
                            val_ref.len(),
                            val_ref
                        );
                        wbuf.extend_from_slice(cmd.as_bytes());
                    } else {
                        let cmd = format!("*2\r\n$3\r\nGET\r\n${}\r\n{}\r\n", key.len(), key);
                        wbuf.extend_from_slice(cmd.as_bytes());
                    }
                }

                let t0 = Instant::now();
                stream.write_all(&wbuf).await?;

                let mut replies = 0usize;
                while replies < batch {
                    match scan_frame(&rbuf, false, &cfg)? {
                        ScanStatus::Complete(span) => {
                            let _ = rbuf.split_to(span.len);
                            replies += 1;
                        }
                        ScanStatus::NeedMore => {
                            let n = stream.read_buf(&mut rbuf).await?;
                            if n == 0 {
                                bail!("unexpected EOF during benchmark");
                            }
                        }
                    }
                }
                let batch_us = (t0.elapsed().as_micros() as u64).clamp(1, 60_000_000);
                let _ = hist.record(batch_us);
                done += batch;
            }
            Ok::<Histogram<u64>, anyhow::Error>(hist)
        }));
    }

    let mut merged = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
    for h in handles {
        let local = h.await??;
        merged.add(&local)?;
    }

    let elapsed_secs = started.elapsed().as_secs_f64().max(0.000_001);
    Ok(PhaseResult {
        label: label.to_owned(),
        total_requests,
        elapsed_secs,
        ops_per_sec: total_requests as f64 / elapsed_secs,
        p50_us: merged.value_at_quantile(0.50),
        p95_us: merged.value_at_quantile(0.95),
        p99_us: merged.value_at_quantile(0.99),
        max_us: merged.max(),
    })
}

pub fn print_bench_report(report: &BenchReport) {
    println!("=== resp-tap Benchmark ===");
    println!(
        "Workload: {} requests (80% GET / 20% SET, {}B values) | Clients: {} | Pipeline: {}",
        report.direct.total_requests, report.value_size, report.clients, report.pipeline
    );
    println!(
        "{:<16} {:>14} {:>10} {:>10} {:>10} {:>10}",
        "TARGET", "THROUGHPUT", "P50", "P95", "P99", "MAX"
    );
    print_phase(&report.direct);
    if let Some(ref p) = report.proxy {
        print_phase(p);
        let p50_overhead = p.p50_us as i64 - report.direct.p50_us as i64;
        let p99_overhead = p.p99_us as i64 - report.direct.p99_us as i64;
        let ratio = (p.ops_per_sec / report.direct.ops_per_sec.max(1.0)) * 100.0;
        println!(
            "Proxy overhead : P50 {:+} us | P99 {:+} us | Throughput retention: {:.1}%",
            p50_overhead, p99_overhead, ratio
        );
    }
}

fn print_phase(p: &PhaseResult) {
    println!(
        "{:<16} {:>10.0} rps {:>10} {:>10} {:>10} {:>10}",
        p.label,
        p.ops_per_sec,
        format_us(p.p50_us),
        format_us(p.p95_us),
        format_us(p.p99_us),
        format_us(p.max_us)
    );
}
