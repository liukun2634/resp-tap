use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use resp_analytics::{AnalyticsConfig, AnalyticsEngine};
use resp_tap::analyze::{format_analysis, run_analyze};
use resp_tap::bench::{print_bench_report, run_bench};
use resp_tap::cli::{Cli, Commands, ProxyArgs, StandaloneArgs};
use resp_tap::proxy::{FaultConfig, ProxyConfig, spawn_proxy};
use resp_tap::recorder::RecorderHandle;
use resp_tap::replay::{print_replay_summary, run_replay};
use resp_tap::report::{render_table_report, write_reports};
use resp_tap::standalone::{now_unix_us, spawn_standalone};
use resp_tap::tui::run_tui;
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_target(false)
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Proxy(args) => run_proxy_cmd(args).await,
        Commands::Standalone(args) => run_standalone_cmd(args).await,
        Commands::Replay(args) => {
            let summary = run_replay(&args).await?;
            print_replay_summary(&summary, &args.target);
            Ok(())
        }
        Commands::Analyze(args) => {
            let snap = run_analyze(&args)?;
            let rendered = format_analysis(&snap, args.format)?;
            print!("{rendered}");
            Ok(())
        }
        Commands::Bench(args) => {
            let report = run_bench(&args).await?;
            print_bench_report(&report);
            Ok(())
        }
    }
}

async fn run_proxy_cmd(args: ProxyArgs) -> Result<()> {
    let mut standalone_guard = None;
    let upstream_addr = if args.standalone {
        let srv = spawn_standalone("127.0.0.1:0", None).await?;
        let addr = srv.addr.to_string();
        standalone_guard = Some(srv);
        addr
    } else {
        args.upstream.clone()
    };

    let recorder = if let Some(ref rec_path) = args.record {
        Some(RecorderHandle::spawn(rec_path.clone())?)
    } else {
        None
    };

    let analytics_cfg = AnalyticsConfig {
        slow_threshold_us: (args.slow_ms.max(0.0) * 1000.0) as u64,
        ..AnalyticsConfig::default()
    };
    let fault_cfg = FaultConfig {
        latency_ms: args.inject_latency_ms,
        jitter_ms: args.inject_jitter_ms,
        error_rate: args.inject_error_rate.clamp(0.0, 1.0),
        key_prefix: args.inject_key_prefix.clone(),
    };

    let proxy = spawn_proxy(
        ProxyConfig {
            listen_addr: args.listen.clone(),
            upstream_addr: upstream_addr.clone(),
            analytics: analytics_cfg,
            fault: fault_cfg,
            capture_raw: args.record.is_some(),
        },
        recorder.as_ref().map(RecorderHandle::sender),
    )
    .await?;

    let runtime = Arc::clone(&proxy.runtime);
    let label = if args.standalone {
        format!(
            "{} -> embedded standalone ({})",
            proxy.addr(),
            upstream_addr
        )
    } else {
        format!("{} -> {}", proxy.addr(), upstream_addr)
    };

    if args.tui {
        let rt_snap = Arc::clone(&runtime);
        let rt_reset = Arc::clone(&runtime);
        let top = args.top;
        tokio::task::spawn_blocking(move || {
            run_tui(
                label,
                move || rt_snap.snapshot(top),
                move || rt_reset.reset_analytics(),
            )
        })
        .await??;
    } else {
        println!("resp-tap proxy listening on {label} (Ctrl-C to stop)");
        if args.summary_interval > 0 {
            let mut ticker = tokio::time::interval(Duration::from_secs(args.summary_interval));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => break,
                    _ = ticker.tick() => {
                        let snap = runtime.snapshot(args.top);
                        println!(
                            "[resp-tap] qps={} total={} errors={} clients={} p50={}us p99={}us dropped={}",
                            snap.current_qps,
                            snap.total_commands,
                            snap.total_errors,
                            snap.active_clients,
                            snap.p50_us,
                            snap.p99_us,
                            snap.dropped_events
                        );
                    }
                }
            }
        } else {
            tokio::signal::ctrl_c().await?;
        }
    }

    let final_snap = runtime.snapshot(args.top);
    proxy.shutdown().await;
    if let Some(rec) = recorder {
        rec.finish().await?;
    }
    if let Some(srv) = standalone_guard {
        srv.shutdown().await;
    }

    write_reports(
        &final_snap,
        args.report_json.as_deref(),
        args.report_md.as_deref(),
    )?;

    if !args.tui {
        println!("\n{}", render_table_report(&final_snap));
    }

    Ok(())
}

async fn run_standalone_cmd(args: StandaloneArgs) -> Result<()> {
    let (tx, mut rx) = mpsc::channel(16_384);
    let srv = spawn_standalone(&args.listen, Some(tx)).await?;

    let analytics_cfg = AnalyticsConfig {
        slow_threshold_us: (args.slow_ms.max(0.0) * 1000.0) as u64,
        ..AnalyticsConfig::default()
    };
    let analytics = Arc::new(Mutex::new(AnalyticsEngine::new(analytics_cfg)));
    let agg_analytics = Arc::clone(&analytics);
    let agg_join = tokio::spawn(async move {
        while let Some(ev) = rx.recv().await {
            agg_analytics.lock().expect("analytics lock").record(ev);
        }
    });

    let label = format!("standalone RESP2/RESP3 server on {}", srv.addr);
    if args.tui {
        let a_snap = Arc::clone(&analytics);
        let a_reset = Arc::clone(&analytics);
        let state_ref = Arc::clone(&srv.state);
        tokio::task::spawn_blocking(move || {
            run_tui(
                label,
                move || {
                    let mut eng = a_snap.lock().expect("analytics lock");
                    eng.tick(now_unix_us() / 1_000_000);
                    eng.snapshot(state_ref.active_clients(), state_ref.dropped_events(), 20)
                },
                move || a_reset.lock().expect("analytics lock").reset(),
            )
        })
        .await??;
    } else {
        println!("resp-tap {label} (Ctrl-C to stop)");
        tokio::signal::ctrl_c().await?;
    }

    srv.shutdown().await;
    agg_join.abort();
    Ok(())
}
