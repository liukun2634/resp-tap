use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use rand::Rng;
use resp_analytics::{AnalyticsConfig, AnalyticsEngine, AnalyticsSnapshot, TelemetryEvent};
use resp_codec::{
    CommandTelemetry, ConnectionState, ScanConfig, ScanStatus, ServerEvent, redact_raw_command,
    scan_frame,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, Semaphore, mpsc, watch};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::recorder::TrafficRecord;
use crate::tls::{
    ListenerTlsConfig, UpstreamTlsConfig, build_tls_acceptor, build_tls_connector,
    resolve_server_name,
};

const INJECTED_ERROR_FRAME: &[u8] = b"-ERR resp-tap injected fault\r\n";

trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> AsyncStream for T {}
type BoxedStream = Box<dyn AsyncStream>;

/// Optional fault injection configuration. Zero overhead when `is_enabled()` is false.
#[derive(Debug, Clone, Default)]
pub struct FaultConfig {
    pub latency_ms: u64,
    pub jitter_ms: u64,
    pub error_rate: f64,
    pub key_prefix: Option<String>,
}

impl FaultConfig {
    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.latency_ms > 0 || self.jitter_ms > 0 || self.error_rate > 0.0
    }

    fn matches_key(&self, key: Option<&str>) -> bool {
        match &self.key_prefix {
            None => true,
            Some(prefix) => key.is_some_and(|k| k.starts_with(prefix.as_str())),
        }
    }

    fn compute_delay(&self) -> Option<Duration> {
        if self.latency_ms == 0 && self.jitter_ms == 0 {
            return None;
        }
        let jitter = if self.jitter_ms > 0 {
            rand::rng().random_range(0..=self.jitter_ms)
        } else {
            0
        };
        let total = self.latency_ms.saturating_add(jitter);
        if total > 0 {
            Some(Duration::from_millis(total))
        } else {
            None
        }
    }

    fn should_inject_error(&self) -> bool {
        if self.error_rate <= 0.0 {
            return false;
        }
        if self.error_rate >= 1.0 {
            return true;
        }
        rand::rng().random_bool(self.error_rate)
    }
}

/// Telemetry message sent over the non-blocking bounded channel from proxy workers to analytics.
pub enum ProxyTelemetryMsg {
    Batch(Vec<CommandTelemetry>),
    Push { resp_bytes: usize },
}

/// Shared runtime counters & analytics state for a running proxy instance.
pub struct ProxyRuntime {
    pub listen_addr: SocketAddr,
    pub upstream_addr: String,
    pub active_clients: AtomicUsize,
    pub dropped_events: AtomicU64,
    next_client_id: AtomicU64,
    analytics: Mutex<AnalyticsEngine>,
}

impl ProxyRuntime {
    pub fn snapshot(&self, top_n: usize) -> AnalyticsSnapshot {
        let active = self.active_clients.load(Ordering::Relaxed);
        let dropped = self.dropped_events.load(Ordering::Relaxed);
        let mut engine = self.analytics.lock().expect("analytics lock");
        engine.tick(now_unix_us() / 1_000_000);
        engine.snapshot(active, dropped, top_n)
    }

    pub fn reset_analytics(&self) {
        self.analytics.lock().expect("analytics lock").reset();
    }
}

/// Handle to a running transparent RESP proxy.
pub struct RunningProxy {
    pub runtime: Arc<ProxyRuntime>,
    shutdown_tx: watch::Sender<bool>,
    accept_join: tokio::task::JoinHandle<()>,
    aggregator_join: tokio::task::JoinHandle<()>,
    drain_notify: Arc<Notify>,
}

impl RunningProxy {
    pub fn addr(&self) -> SocketAddr {
        self.runtime.listen_addr
    }

    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.accept_join.await;
        // Wait briefly for active client connections to drain in-flight replies.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while self.runtime.active_clients.load(Ordering::Relaxed) > 0 {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let _ = tokio::time::timeout(deadline - now, self.drain_notify.notified()).await;
        }
        let _ = self.aggregator_join.await;
    }
}

#[derive(Debug, Clone)]
pub struct ProxyConfig {
    pub listen_addr: String,
    pub upstream_addr: String,
    pub analytics: AnalyticsConfig,
    pub fault: FaultConfig,
    pub capture_raw: bool,
    pub redact: bool,
    pub upstream_tls: UpstreamTlsConfig,
    pub listener_tls: ListenerTlsConfig,
    pub connect_timeout: Duration,
    pub idle_timeout: Option<Duration>,
    pub max_connections: usize,
}

impl ProxyConfig {
    pub fn simple(listen_addr: String, upstream_addr: String) -> Self {
        Self {
            listen_addr,
            upstream_addr,
            analytics: AnalyticsConfig::default(),
            fault: FaultConfig::default(),
            capture_raw: false,
            redact: false,
            upstream_tls: UpstreamTlsConfig::default(),
            listener_tls: ListenerTlsConfig::default(),
            connect_timeout: Duration::from_secs(5),
            idle_timeout: None,
            max_connections: 4096,
        }
    }
}

struct ConnOptions {
    upstream_addr: String,
    upstream_tls: Option<(TlsConnector, UpstreamTlsConfig)>,
    listener_tls: Option<TlsAcceptor>,
    fault: FaultConfig,
    capture_raw: bool,
    redact: bool,
    connect_timeout: Duration,
    idle_timeout: Option<Duration>,
}

/// Spawn the zero-re-encode transparent proxy + non-blocking telemetry aggregator.
pub async fn spawn_proxy(
    config: ProxyConfig,
    recorder_tx: Option<mpsc::Sender<TrafficRecord>>,
) -> Result<RunningProxy> {
    let listener_tls = build_tls_acceptor(&config.listener_tls)?;
    let upstream_tls = if config.upstream_tls.enabled {
        let connector = build_tls_connector(&config.upstream_tls)?;
        // Validate SNI eagerly at startup so misconfigurations fail fast.
        let _ = resolve_server_name(&config.upstream_addr, config.upstream_tls.sni.as_deref())?;
        Some((connector, config.upstream_tls.clone()))
    } else {
        None
    };

    let listener = TcpListener::bind(&config.listen_addr).await?;
    let listen_addr = listener.local_addr()?;

    let runtime = Arc::new(ProxyRuntime {
        listen_addr,
        upstream_addr: config.upstream_addr.clone(),
        active_clients: AtomicUsize::new(0),
        dropped_events: AtomicU64::new(0),
        next_client_id: AtomicU64::new(1),
        analytics: Mutex::new(AnalyticsEngine::new(config.analytics)),
    });

    // Bounded telemetry channel: proxy workers strictly use `try_send` so forwarding
    // never stalls even when TUI or disk recording is congested.
    let (telemetry_tx, mut telemetry_rx) = mpsc::channel::<ProxyTelemetryMsg>(16_384);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let drain_notify = Arc::new(Notify::new());
    let conn_limiter = Arc::new(Semaphore::new(config.max_connections.max(1)));

    let agg_runtime = Arc::clone(&runtime);
    let aggregator_join = tokio::spawn(async move {
        while let Some(msg) = telemetry_rx.recv().await {
            match msg {
                ProxyTelemetryMsg::Batch(events) => {
                    let mut engine = agg_runtime.analytics.lock().expect("analytics lock");
                    for ev in events {
                        if let Some(ref rec_tx) = recorder_tx {
                            let _ = rec_tx.try_send(TrafficRecord::from(&ev));
                        }
                        engine.record(TelemetryEvent::from(&ev));
                    }
                }
                ProxyTelemetryMsg::Push { resp_bytes } => {
                    let mut engine = agg_runtime.analytics.lock().expect("analytics lock");
                    engine.record_push(resp_bytes);
                }
            }
        }
    });

    let accept_runtime = Arc::clone(&runtime);
    let accept_drain = Arc::clone(&drain_notify);
    let conn_opts = Arc::new(ConnOptions {
        upstream_addr: config.upstream_addr,
        upstream_tls,
        listener_tls,
        fault: config.fault,
        capture_raw: config.capture_raw,
        redact: config.redact,
        connect_timeout: config.connect_timeout,
        idle_timeout: config.idle_timeout,
    });

    let accept_join = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((mut client_stream, _peer)) => {
                            let _ = client_stream.set_nodelay(true);
                            let Ok(permit) = Arc::clone(&conn_limiter).try_acquire_owned() else {
                                let _ = client_stream
                                    .write_all(b"-ERR resp-tap max connections reached\r\n")
                                    .await;
                                continue;
                            };
                            let rt = Arc::clone(&accept_runtime);
                            let opts = Arc::clone(&conn_opts);
                            let tx = telemetry_tx.clone();
                            let drain = Arc::clone(&accept_drain);
                            let mut conn_shutdown = shutdown_rx.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                let _ = handle_proxy_connection(
                                    client_stream,
                                    opts,
                                    rt,
                                    tx,
                                    &mut conn_shutdown,
                                    drain,
                                )
                                .await;
                            });
                        }
                        Err(_) => break,
                    }
                }
            }
        }
    });

    Ok(RunningProxy {
        runtime,
        shutdown_tx,
        accept_join,
        aggregator_join,
        drain_notify,
    })
}

async fn handle_proxy_connection(
    client_tcp: TcpStream,
    opts: Arc<ConnOptions>,
    runtime: Arc<ProxyRuntime>,
    telemetry_tx: mpsc::Sender<ProxyTelemetryMsg>,
    shutdown_rx: &mut watch::Receiver<bool>,
    drain_notify: Arc<Notify>,
) -> Result<()> {
    let mut client_stream: BoxedStream = if let Some(ref acceptor) = opts.listener_tls {
        let tls = tokio::time::timeout(opts.connect_timeout, acceptor.accept(client_tcp)).await??;
        Box::new(tls)
    } else {
        Box::new(client_tcp)
    };

    let upstream_tcp = match tokio::time::timeout(
        opts.connect_timeout,
        TcpStream::connect(&opts.upstream_addr),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            let err_msg = format!("-ERR resp-tap upstream connect failed: {e}\r\n");
            let _ = client_stream.write_all(err_msg.as_bytes()).await;
            return Err(e.into());
        }
        Err(_) => {
            let _ = client_stream
                .write_all(b"-ERR resp-tap upstream connect timed out\r\n")
                .await;
            anyhow::bail!("upstream connect timed out");
        }
    };
    let _ = upstream_tcp.set_nodelay(true);

    let upstream_stream: BoxedStream = if let Some((ref connector, ref tls_cfg)) = opts.upstream_tls
    {
        let server_name = resolve_server_name(&opts.upstream_addr, tls_cfg.sni.as_deref())?;
        match tokio::time::timeout(
            opts.connect_timeout,
            connector.connect(server_name, upstream_tcp),
        )
        .await
        {
            Ok(Ok(tls)) => Box::new(tls),
            Ok(Err(e)) => {
                let err_msg = format!("-ERR resp-tap upstream TLS handshake failed: {e}\r\n");
                let _ = client_stream.write_all(err_msg.as_bytes()).await;
                return Err(e.into());
            }
            Err(_) => {
                let _ = client_stream
                    .write_all(b"-ERR resp-tap upstream TLS handshake timed out\r\n")
                    .await;
                anyhow::bail!("upstream TLS handshake timed out");
            }
        }
    } else {
        Box::new(upstream_tcp)
    };

    let client_id = runtime.next_client_id.fetch_add(1, Ordering::Relaxed);
    runtime.active_clients.fetch_add(1, Ordering::Relaxed);

    let res = if opts.fault.is_enabled() {
        run_fault_aware_connection(
            client_stream,
            upstream_stream,
            client_id,
            Arc::clone(&runtime),
            Arc::new(opts.fault.clone()),
            opts.capture_raw,
            opts.redact,
            telemetry_tx,
            shutdown_rx,
        )
        .await
    } else {
        run_fast_connection(
            client_stream,
            upstream_stream,
            client_id,
            Arc::clone(&runtime),
            opts.capture_raw,
            opts.redact,
            opts.idle_timeout,
            telemetry_tx,
            shutdown_rx,
        )
        .await
    };

    runtime.active_clients.fetch_sub(1, Ordering::Relaxed);
    drain_notify.notify_waiters();
    res
}

/// Zero-lock single-task fast path when fault injection is disabled:
/// Owns `ConnectionState` directly on stack (no cross-task Mutex contention),
/// performs zero-re-encode raw slice forwarding, supports idle timeouts and graceful drain.
#[allow(clippy::too_many_arguments)]
async fn run_fast_connection(
    mut client_stream: BoxedStream,
    mut upstream_stream: BoxedStream,
    client_id: u64,
    runtime: Arc<ProxyRuntime>,
    capture_raw: bool,
    redact: bool,
    idle_timeout: Option<Duration>,
    telemetry_tx: mpsc::Sender<ProxyTelemetryMsg>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mut state = ConnectionState::new(client_id);
    let scan_cfg = ScanConfig::default();

    let mut c2u_buf = BytesMut::with_capacity(64 * 1024);
    let mut u2c_buf = BytesMut::with_capacity(64 * 1024);
    let mut client_eof = false;
    let mut draining = false;

    loop {
        if draining && state.in_flight_len() == 0 {
            break;
        }

        let idle_sleep = async {
            match idle_timeout {
                Some(dur) => tokio::time::sleep(dur).await,
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            _ = shutdown_rx.changed(), if !draining => {
                if *shutdown_rx.borrow() {
                    draining = true;
                    if state.in_flight_len() == 0 {
                        break;
                    }
                }
            }
            _ = idle_sleep => {
                break;
            }
            c_res = client_stream.read_buf(&mut c2u_buf), if !client_eof && !draining => {
                let n = c_res?;
                if n == 0 {
                    client_eof = true;
                    let _ = upstream_stream.shutdown().await;
                    if state.in_flight_len() == 0 {
                        break;
                    }
                    continue;
                }

                let mut scan_pos = 0usize;
                let now_us = now_unix_us();
                let mut protocol_fallback = false;

                while scan_pos < c2u_buf.len() {
                    match scan_frame(&c2u_buf[scan_pos..], true, &scan_cfg) {
                        Ok(ScanStatus::Complete(span)) => {
                            state.on_client_frame_with_options(
                                &c2u_buf[scan_pos..scan_pos + span.len],
                                span,
                                now_us,
                                capture_raw,
                                redact,
                            );
                            scan_pos += span.len;
                        }
                        Ok(ScanStatus::NeedMore) => break,
                        Err(_) => {
                            protocol_fallback = true;
                            break;
                        }
                    }
                }

                if scan_pos > 0 {
                    let batch = c2u_buf.split_to(scan_pos);
                    upstream_stream.write_all(&batch).await?;
                }
                if protocol_fallback && !c2u_buf.is_empty() {
                    let raw = c2u_buf.split();
                    upstream_stream.write_all(&raw).await?;
                }
            }
            u_res = upstream_stream.read_buf(&mut u2c_buf) => {
                let n = u_res?;
                if n == 0 {
                    let _ = client_stream.shutdown().await;
                    break;
                }

                let mut scan_pos = 0usize;
                let now_us = now_unix_us();
                let mut protocol_fallback = false;
                let mut completed_batch = Vec::new();

                while scan_pos < u2c_buf.len() {
                    match scan_frame(&u2c_buf[scan_pos..], false, &scan_cfg) {
                        Ok(ScanStatus::Complete(span)) => {
                            match state.on_server_frame(
                                &u2c_buf[scan_pos..scan_pos + span.len],
                                span,
                                now_us,
                            ) {
                                ServerEvent::CommandCompleted(ev) => completed_batch.push(ev),
                                ServerEvent::PushMessage { resp_bytes, .. } => {
                                    if telemetry_tx
                                        .try_send(ProxyTelemetryMsg::Push { resp_bytes })
                                        .is_err()
                                    {
                                        runtime.dropped_events.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                ServerEvent::Ignored => {}
                            }
                            scan_pos += span.len;
                        }
                        Ok(ScanStatus::NeedMore) => break,
                        Err(_) => {
                            protocol_fallback = true;
                            break;
                        }
                    }
                }

                if scan_pos > 0 {
                    // Forward original upstream bytes untouched BEFORE dispatching telemetry.
                    let batch = u2c_buf.split_to(scan_pos);
                    client_stream.write_all(&batch).await?;

                    if !completed_batch.is_empty() {
                        let count = completed_batch.len() as u64;
                        if telemetry_tx
                            .try_send(ProxyTelemetryMsg::Batch(completed_batch))
                            .is_err()
                        {
                            runtime.dropped_events.fetch_add(count, Ordering::Relaxed);
                        }
                    }
                }
                if protocol_fallback && !u2c_buf.is_empty() {
                    let raw = u2c_buf.split();
                    client_stream.write_all(&raw).await?;
                }
            }
        }
    }

    Ok(())
}

/// Fault-injection path preserving strict FIFO response ordering across pipelines.
#[allow(clippy::too_many_arguments)]
async fn run_fault_aware_connection(
    client_stream: BoxedStream,
    upstream_stream: BoxedStream,
    client_id: u64,
    runtime: Arc<ProxyRuntime>,
    fault: Arc<FaultConfig>,
    capture_raw: bool,
    redact: bool,
    telemetry_tx: mpsc::Sender<ProxyTelemetryMsg>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut client_read, client_write) = tokio::io::split(client_stream);
    let (mut upstream_read, mut upstream_write) = tokio::io::split(upstream_stream);

    let client_write = Arc::new(tokio::sync::Mutex::new(client_write));
    let state = Arc::new(Mutex::new(ConnectionState::new(client_id)));
    let drained_notify = Arc::new(Notify::new());
    let scan_cfg = ScanConfig::default();

    let state_c2u = Arc::clone(&state);
    let cw_c2u = Arc::clone(&client_write);
    let notify_c2u = Arc::clone(&drained_notify);
    let tx_c2u = telemetry_tx.clone();
    let rt_c2u = Arc::clone(&runtime);

    let c2u = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(64 * 1024);
        loop {
            let n = client_read.read_buf(&mut buf).await?;
            if n == 0 {
                let _ = upstream_write.shutdown().await;
                break;
            }

            loop {
                match scan_frame(&buf, true, &scan_cfg) {
                    Ok(ScanStatus::NeedMore) => break,
                    Ok(ScanStatus::Complete(span)) => {
                        let frame = buf.split_to(span.len);
                        let meta = resp_codec::extract_command_meta(&frame);
                        let key_ref = meta.as_ref().and_then(|m| m.primary_key.as_deref());
                        let applies = fault.matches_key(key_ref);

                        if applies && let Some(delay) = fault.compute_delay() {
                            tokio::time::sleep(delay).await;
                        }

                        if applies && fault.should_inject_error() {
                            // Wait for prior in-flight upstream replies to maintain FIFO ordering.
                            loop {
                                let notified = notify_c2u.notified();
                                {
                                    let st = state_c2u.lock().expect("state lock");
                                    if st.in_flight_len() == 0 {
                                        break;
                                    }
                                }
                                notified.await;
                            }
                            let now_us = now_unix_us();
                            {
                                let mut cw = cw_c2u.lock().await;
                                cw.write_all(INJECTED_ERROR_FRAME).await?;
                            }
                            if let Some(m) = meta {
                                let db = state_c2u.lock().expect("state lock").db();
                                let ev = CommandTelemetry {
                                    timestamp_us: now_us,
                                    client_id,
                                    db,
                                    cmd: m.name,
                                    key: m.primary_key,
                                    pattern: m.pattern,
                                    req_bytes: frame.len(),
                                    resp_bytes: INJECTED_ERROR_FRAME.len(),
                                    latency_us: fault.latency_ms * 1000,
                                    is_error: true,
                                    error_kind: Some("INJECTED".into()),
                                    cache_hit: None,
                                    raw_cmd: if capture_raw {
                                        if redact {
                                            Some(redact_raw_command(&frame, true))
                                        } else {
                                            Some(Bytes::copy_from_slice(&frame))
                                        }
                                    } else {
                                        None
                                    },
                                };
                                if tx_c2u.try_send(ProxyTelemetryMsg::Batch(vec![ev])).is_err() {
                                    rt_c2u.dropped_events.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        } else {
                            let now_us = now_unix_us();
                            {
                                let mut st = state_c2u.lock().expect("state lock");
                                st.on_client_frame_with_options(
                                    &frame,
                                    span,
                                    now_us,
                                    capture_raw,
                                    redact,
                                );
                            }
                            upstream_write.write_all(&frame).await?;
                        }
                    }
                    Err(_) => {
                        let raw = buf.split();
                        upstream_write.write_all(&raw).await?;
                        break;
                    }
                }
            }
        }
        Ok::<(), std::io::Error>(())
    });

    let state_u2c = Arc::clone(&state);
    let cw_u2c = Arc::clone(&client_write);
    let notify_u2c = Arc::clone(&drained_notify);
    let rt_u2c = Arc::clone(&runtime);

    let u2c = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(64 * 1024);
        loop {
            let n = upstream_read.read_buf(&mut buf).await?;
            if n == 0 {
                let mut cw = cw_u2c.lock().await;
                let _ = cw.shutdown().await;
                break;
            }

            let mut scan_pos = 0usize;
            let now_us = now_unix_us();
            let mut spans = Vec::new();
            while scan_pos < buf.len() {
                match scan_frame(&buf[scan_pos..], false, &scan_cfg) {
                    Ok(ScanStatus::Complete(span)) => {
                        spans.push((scan_pos, span));
                        scan_pos += span.len;
                    }
                    Ok(ScanStatus::NeedMore) => break,
                    Err(_) => break,
                }
            }

            if !spans.is_empty() {
                let mut completed_batch = Vec::with_capacity(spans.len());
                let is_empty_after;
                {
                    let mut st = state_u2c.lock().expect("state lock");
                    for &(start, span) in &spans {
                        match st.on_server_frame(&buf[start..start + span.len], span, now_us) {
                            ServerEvent::CommandCompleted(ev) => completed_batch.push(ev),
                            ServerEvent::PushMessage { resp_bytes, .. } => {
                                let _ =
                                    telemetry_tx.try_send(ProxyTelemetryMsg::Push { resp_bytes });
                            }
                            ServerEvent::Ignored => {}
                        }
                    }
                    is_empty_after = st.in_flight_len() == 0;
                }

                let batch = buf.split_to(scan_pos);
                {
                    let mut cw = cw_u2c.lock().await;
                    cw.write_all(&batch).await?;
                }
                if is_empty_after {
                    notify_u2c.notify_waiters();
                }

                if !completed_batch.is_empty() {
                    let count = completed_batch.len() as u64;
                    if telemetry_tx
                        .try_send(ProxyTelemetryMsg::Batch(completed_batch))
                        .is_err()
                    {
                        rt_u2c.dropped_events.fetch_add(count, Ordering::Relaxed);
                    }
                }
            }
        }
        Ok::<(), std::io::Error>(())
    });

    tokio::select! {
        _ = shutdown_rx.changed() => {}
        _ = async {
            let _ = tokio::join!(c2u, u2c);
        } => {}
    }

    Ok(())
}

fn now_unix_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}
