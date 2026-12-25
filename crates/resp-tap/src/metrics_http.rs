use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use resp_analytics::AnalyticsSnapshot;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::proxy::ProxyRuntime;

/// Handle to a running Prometheus `/metrics` HTTP server.
pub struct RunningMetricsServer {
    pub addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl RunningMetricsServer {
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.join.await;
    }
}

/// Spawn a lightweight zero-dependency HTTP/1.1 Prometheus `/metrics` exporter.
pub async fn spawn_metrics_server(
    listen_addr: &str,
    runtime: Arc<ProxyRuntime>,
    top_n: usize,
) -> Result<RunningMetricsServer> {
    let listener = TcpListener::bind(listen_addr).await?;
    let addr = listener.local_addr()?;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let join = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    let Ok((mut stream, _)) = accept_res else {
                        break;
                    };
                    let rt = Arc::clone(&runtime);
                    tokio::spawn(async move {
                        let mut req_buf = [0u8; 2048];
                        let n = match stream.read(&mut req_buf).await {
                            Ok(n) if n > 0 => n,
                            _ => return,
                        };
                        let req_line = std::str::from_utf8(&req_buf[..n])
                            .unwrap_or("")
                            .lines()
                            .next()
                            .unwrap_or("");
                        let path = req_line.split_whitespace().nth(1).unwrap_or("/");

                        let (status, content_type, body) = match path {
                            "/metrics" => {
                                let snap = rt.snapshot(top_n);
                                (
                                    "200 OK",
                                    "text/plain; version=0.0.4; charset=utf-8",
                                    render_prometheus(&snap),
                                )
                            }
                            "/healthz" => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_owned()),
                            _ => (
                                "404 Not Found",
                                "text/plain; charset=utf-8",
                                "not found (try /metrics or /healthz)\n".to_owned(),
                            ),
                        };

                        let resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    });
                }
            }
        }
    });

    Ok(RunningMetricsServer {
        addr,
        shutdown_tx,
        join,
    })
}

/// Format an [`AnalyticsSnapshot`] into Prometheus text exposition format (v0.0.4).
pub fn render_prometheus(snap: &AnalyticsSnapshot) -> String {
    let mut out = String::with_capacity(2048);

    let _ = writeln!(
        out,
        "# HELP resp_tap_commands_total Total RESP commands observed by resp-tap."
    );
    let _ = writeln!(out, "# TYPE resp_tap_commands_total counter");
    let _ = writeln!(out, "resp_tap_commands_total {}", snap.total_commands);

    let _ = writeln!(
        out,
        "# HELP resp_tap_errors_total Total RESP error responses observed."
    );
    let _ = writeln!(out, "# TYPE resp_tap_errors_total counter");
    let _ = writeln!(out, "resp_tap_errors_total {}", snap.total_errors);

    let _ = writeln!(
        out,
        "# HELP resp_tap_bytes_total Total request and response bytes forwarded."
    );
    let _ = writeln!(out, "# TYPE resp_tap_bytes_total counter");
    let _ = writeln!(
        out,
        "resp_tap_bytes_total{{direction=\"rx\"}} {}",
        snap.total_req_bytes
    );
    let _ = writeln!(
        out,
        "resp_tap_bytes_total{{direction=\"tx\"}} {}",
        snap.total_resp_bytes
    );

    let _ = writeln!(
        out,
        "# HELP resp_tap_active_clients Current active proxied client connections."
    );
    let _ = writeln!(out, "# TYPE resp_tap_active_clients gauge");
    let _ = writeln!(out, "resp_tap_active_clients {}", snap.active_clients);

    let _ = writeln!(
        out,
        "# HELP resp_tap_current_qps Current 1-second commands per second."
    );
    let _ = writeln!(out, "# TYPE resp_tap_current_qps gauge");
    let _ = writeln!(out, "resp_tap_current_qps {}", snap.current_qps);

    let _ = writeln!(
        out,
        "# HELP resp_tap_dropped_telemetry_events_total Telemetry events dropped to protect proxy latency."
    );
    let _ = writeln!(
        out,
        "# TYPE resp_tap_dropped_telemetry_events_total counter"
    );
    let _ = writeln!(
        out,
        "resp_tap_dropped_telemetry_events_total {}",
        snap.dropped_events
    );

    let _ = writeln!(
        out,
        "# HELP resp_tap_cache_lookups_total Cache lookup outcomes (hit vs miss)."
    );
    let _ = writeln!(out, "# TYPE resp_tap_cache_lookups_total counter");
    let _ = writeln!(
        out,
        "resp_tap_cache_lookups_total{{result=\"hit\"}} {}",
        snap.cache_hits
    );
    let _ = writeln!(
        out,
        "resp_tap_cache_lookups_total{{result=\"miss\"}} {}",
        snap.cache_misses
    );

    let _ = writeln!(
        out,
        "# HELP resp_tap_latency_microseconds Observed command latency quantiles in microseconds."
    );
    let _ = writeln!(out, "# TYPE resp_tap_latency_microseconds summary");
    let _ = writeln!(
        out,
        "resp_tap_latency_microseconds{{quantile=\"0.5\"}} {}",
        snap.p50_us
    );
    let _ = writeln!(
        out,
        "resp_tap_latency_microseconds{{quantile=\"0.95\"}} {}",
        snap.p95_us
    );
    let _ = writeln!(
        out,
        "resp_tap_latency_microseconds{{quantile=\"0.99\"}} {}",
        snap.p99_us
    );
    let _ = writeln!(out, "resp_tap_latency_microseconds_max {}", snap.max_us);

    if !snap.commands.is_empty() {
        let _ = writeln!(
            out,
            "# HELP resp_tap_command_total Per-command observed count."
        );
        let _ = writeln!(out, "# TYPE resp_tap_command_total counter");
        for c in &snap.commands {
            let _ = writeln!(
                out,
                "resp_tap_command_total{{cmd=\"{}\"}} {}",
                escape_label(&c.cmd),
                c.count
            );
        }
    }

    if !snap.error_kinds.is_empty() {
        let _ = writeln!(
            out,
            "# HELP resp_tap_error_kind_total Error count grouped by Redis error prefix."
        );
        let _ = writeln!(out, "# TYPE resp_tap_error_kind_total counter");
        for e in &snap.error_kinds {
            let _ = writeln!(
                out,
                "resp_tap_error_kind_total{{kind=\"{}\"}} {}",
                escape_label(&e.kind),
                e.count
            );
        }
    }

    out
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
