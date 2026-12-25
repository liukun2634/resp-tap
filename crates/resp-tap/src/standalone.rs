use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use resp_analytics::TelemetryEvent;
use resp_codec::{
    RespFrame, ScanConfig, ScanStatus, extract_command_meta, extract_command_slices, parse_frame,
    scan_frame,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, watch};

/// Pub/Sub broadcast message dispatched inside the standalone dev server.
#[derive(Debug, Clone)]
struct PubSubEvent {
    channel: Bytes,
    payload: Bytes,
}

type StreamEntry = (Bytes, Vec<(Bytes, Bytes)>);

#[derive(Debug, Clone)]
enum Value {
    Str(Bytes),
    Hash(HashMap<Bytes, Bytes>),
    List(VecDeque<Bytes>),
    Set(HashSet<Bytes>),
    ZSet(HashMap<Bytes, f64>),
    Stream(Vec<StreamEntry>),
}

#[derive(Debug, Clone)]
struct Entry {
    value: Value,
    expires_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self) -> bool {
        self.expires_at.is_some_and(|t| Instant::now() >= t)
    }
}

#[derive(Default)]
struct Database {
    data: HashMap<Bytes, Entry>,
}

impl Database {
    fn get_live(&mut self, key: &[u8]) -> Option<&mut Entry> {
        let expired = self.data.get(key).is_some_and(Entry::is_expired);
        if expired {
            self.data.remove(key);
            return None;
        }
        self.data.get_mut(key)
    }

    fn purge_expired(&mut self) {
        let now = Instant::now();
        self.data
            .retain(|_, e| e.expires_at.is_none_or(|t| t > now));
    }
}

type PubSubRegistry = HashMap<u64, (HashSet<Bytes>, HashSet<Bytes>)>;

/// Shared state for the embedded lightweight RESP2/RESP3 dev server.
pub struct StandaloneState {
    dbs: Vec<RwLock<Database>>,
    pubsub_tx: broadcast::Sender<PubSubEvent>,
    /// Per-client active (channels, patterns) for exact Redis-compliant PUBLISH counts.
    pubsub_registry: RwLock<PubSubRegistry>,
    started_at: Instant,
    next_client_id: AtomicU64,
    active_clients: AtomicUsize,
    total_commands: AtomicU64,
    telemetry_tx: Option<mpsc::Sender<TelemetryEvent>>,
    dropped_events: AtomicU64,
}

impl StandaloneState {
    pub fn new(telemetry_tx: Option<mpsc::Sender<TelemetryEvent>>) -> Arc<Self> {
        let mut dbs = Vec::with_capacity(16);
        for _ in 0..16 {
            dbs.push(RwLock::new(Database::default()));
        }
        let (pubsub_tx, _) = broadcast::channel(4096);
        Arc::new(Self {
            dbs,
            pubsub_tx,
            pubsub_registry: RwLock::new(HashMap::new()),
            started_at: Instant::now(),
            next_client_id: AtomicU64::new(1),
            active_clients: AtomicUsize::new(0),
            total_commands: AtomicU64::new(0),
            telemetry_tx,
            dropped_events: AtomicU64::new(0),
        })
    }

    fn sync_client_subs(
        &self,
        client_id: u64,
        channels: &HashSet<Bytes>,
        patterns: &HashSet<Bytes>,
    ) {
        if let Ok(mut reg) = self.pubsub_registry.write() {
            if channels.is_empty() && patterns.is_empty() {
                reg.remove(&client_id);
            } else {
                reg.insert(client_id, (channels.clone(), patterns.clone()));
            }
        }
    }

    fn count_matching_subscribers(&self, channel: &[u8]) -> usize {
        let Ok(reg) = self.pubsub_registry.read() else {
            return 0;
        };
        let mut total = 0usize;
        for (chs, pats) in reg.values() {
            if chs.contains(channel) {
                total += 1;
            }
            for pat in pats {
                if glob_match(pat, channel) {
                    total += 1;
                }
            }
        }
        total
    }

    pub fn active_clients(&self) -> usize {
        self.active_clients.load(Ordering::Relaxed)
    }

    pub fn dropped_events(&self) -> u64 {
        self.dropped_events.load(Ordering::Relaxed)
    }
}

/// Handle to a running embedded standalone RESP server.
pub struct RunningStandalone {
    pub addr: SocketAddr,
    pub state: Arc<StandaloneState>,
    shutdown_tx: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl RunningStandalone {
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.join.await;
    }
}

/// Spawn an embedded standalone RESP2/RESP3 server on `listen_addr` (supports `127.0.0.1:0`).
pub async fn spawn_standalone(
    listen_addr: &str,
    telemetry_tx: Option<mpsc::Sender<TelemetryEvent>>,
) -> Result<RunningStandalone> {
    let listener = TcpListener::bind(listen_addr).await?;
    let addr = listener.local_addr()?;
    let state = StandaloneState::new(telemetry_tx);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let state_clone = Arc::clone(&state);
    let join = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, _peer)) => {
                            let _ = stream.set_nodelay(true);
                            let st = Arc::clone(&state_clone);
                            let mut conn_shutdown = shutdown_rx.clone();
                            tokio::spawn(async move {
                                let _ = handle_client(stream, st, &mut conn_shutdown).await;
                            });
                        }
                        Err(_) => break,
                    }
                }
            }
        }
    });

    Ok(RunningStandalone {
        addr,
        state,
        shutdown_tx,
        join,
    })
}

struct ClientCtx {
    id: u64,
    db_index: usize,
    resp3: bool,
    name: Option<String>,
    reply_mode: resp_codec::ClientReplyMode,
    in_multi: bool,
    multi_queue: Vec<Vec<Bytes>>,
    channels: HashSet<Bytes>,
    patterns: HashSet<Bytes>,
}

impl ClientCtx {
    fn is_pubsub(&self) -> bool {
        !self.channels.is_empty() || !self.patterns.is_empty()
    }
}

async fn handle_client(
    mut stream: TcpStream,
    state: Arc<StandaloneState>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let client_id = state.next_client_id.fetch_add(1, Ordering::Relaxed);
    state.active_clients.fetch_add(1, Ordering::Relaxed);

    let mut ctx = ClientCtx {
        id: client_id,
        db_index: 0,
        resp3: false,
        name: None,
        reply_mode: resp_codec::ClientReplyMode::On,
        in_multi: false,
        multi_queue: Vec::new(),
        channels: HashSet::new(),
        patterns: HashSet::new(),
    };

    let mut pubsub_rx = state.pubsub_tx.subscribe();
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    let mut write_buf = BytesMut::with_capacity(64 * 1024);
    let scan_cfg = ScanConfig::default();

    let res: Result<()> = async {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                pub_msg = pubsub_rx.recv(), if ctx.is_pubsub() => {
                    if let Ok(ev) = pub_msg {
                        if ctx.channels.contains(&ev.channel) {
                            let items = vec![
                                RespFrame::BulkString(Bytes::from_static(b"message")),
                                RespFrame::BulkString(ev.channel.clone()),
                                RespFrame::BulkString(ev.payload.clone()),
                            ];
                            let frame = if ctx.resp3 {
                                RespFrame::Push(items)
                            } else {
                                RespFrame::Array(items)
                            };
                            frame.encode_with_version(&mut write_buf, ctx.resp3);
                        }
                        for pat in &ctx.patterns {
                            if glob_match(pat, &ev.channel) {
                                let items = vec![
                                    RespFrame::BulkString(Bytes::from_static(b"pmessage")),
                                    RespFrame::BulkString(pat.clone()),
                                    RespFrame::BulkString(ev.channel.clone()),
                                    RespFrame::BulkString(ev.payload.clone()),
                                ];
                                let frame = if ctx.resp3 {
                                    RespFrame::Push(items)
                                } else {
                                    RespFrame::Array(items)
                                };
                                frame.encode_with_version(&mut write_buf, ctx.resp3);
                            }
                        }
                        if !write_buf.is_empty() {
                            stream.write_all(&write_buf).await?;
                            write_buf.clear();
                        }
                    }
                }
                read_res = stream.read_buf(&mut read_buf) => {
                    let n = read_res?;
                    if n == 0 {
                        break;
                    }
                    let mut should_close = false;
                    loop {
                        match scan_frame(&read_buf, true, &scan_cfg) {
                            Ok(ScanStatus::NeedMore) => break,
                            Ok(ScanStatus::Complete(span)) => {
                                let raw = read_buf.split_to(span.len);
                                let started = Instant::now();
                                let args = decode_args(&raw, &scan_cfg);
                                if args.is_empty() {
                                    continue;
                                }
                                let before_write = write_buf.len();
                                let prev_reply_mode = ctx.reply_mode;
                                let (replies, close) = execute_command(&args, &mut ctx, &state);
                                let is_error = replies.iter().any(|r| {
                                    matches!(r, RespFrame::SimpleError(_) | RespFrame::BlobError(_))
                                });
                                let suppress = match prev_reply_mode {
                                    resp_codec::ClientReplyMode::Off => {
                                        ctx.reply_mode != resp_codec::ClientReplyMode::On
                                    }
                                    resp_codec::ClientReplyMode::Skip => {
                                        ctx.reply_mode = resp_codec::ClientReplyMode::On;
                                        true
                                    }
                                    resp_codec::ClientReplyMode::On => false,
                                };
                                if !suppress {
                                    for reply in replies {
                                        reply.encode_with_version(&mut write_buf, ctx.resp3);
                                    }
                                }
                                let resp_bytes = write_buf.len() - before_write;
                                let latency_us = started.elapsed().as_micros() as u64;
                                state.total_commands.fetch_add(1, Ordering::Relaxed);

                                if let Some(ref tx) = state.telemetry_tx
                                    && let Some(meta) = extract_command_meta(&raw)
                                {
                                    let ev = TelemetryEvent {
                                        timestamp_us: now_unix_us(),
                                        client_id: ctx.id,
                                        db: ctx.db_index as u32,
                                        cmd: meta.name,
                                        key: meta.primary_key,
                                        pattern: meta.pattern,
                                        req_bytes: raw.len(),
                                        resp_bytes,
                                        latency_us,
                                        is_error,
                                        error_kind: if is_error { Some("ERR".into()) } else { None },
                                        cache_hit: None,
                                    };
                                    if tx.try_send(ev).is_err() {
                                        state.dropped_events.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                if close {
                                    should_close = true;
                                    break;
                                }
                            }
                            Err(e) => {
                                let err = RespFrame::SimpleError(Bytes::from(format!("ERR {e}")));
                                err.encode(&mut write_buf);
                                should_close = true;
                                break;
                            }
                        }
                    }

                    if !write_buf.is_empty() {
                        stream.write_all(&write_buf).await?;
                        write_buf.clear();
                    }
                    if should_close {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
    .await;

    if let Ok(mut reg) = state.pubsub_registry.write() {
        reg.remove(&client_id);
    }
    state.active_clients.fetch_sub(1, Ordering::Relaxed);
    res
}

fn decode_args(raw: &[u8], cfg: &ScanConfig) -> Vec<Bytes> {
    if let Ok(Some((frame, _))) = parse_frame(raw, true, cfg) {
        match frame {
            RespFrame::Array(items) => {
                return items
                    .into_iter()
                    .filter_map(|item| match item {
                        RespFrame::BulkString(b) | RespFrame::SimpleString(b) => Some(b),
                        RespFrame::Integer(n) => Some(Bytes::from(n.to_string())),
                        _ => None,
                    })
                    .collect();
            }
            RespFrame::Inline(args) => return args,
            _ => {}
        }
    }
    extract_command_slices(raw, 64)
        .into_iter()
        .map(Bytes::copy_from_slice)
        .collect()
}

fn execute_command(
    args: &[Bytes],
    ctx: &mut ClientCtx,
    state: &StandaloneState,
) -> (Vec<RespFrame>, bool) {
    let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();

    // Handle MULTI queueing
    if ctx.in_multi
        && !matches!(
            cmd.as_str(),
            "EXEC" | "DISCARD" | "MULTI" | "QUIT" | "RESET"
        )
    {
        ctx.multi_queue.push(args.to_vec());
        return (
            vec![RespFrame::SimpleString(Bytes::from_static(b"QUEUED"))],
            false,
        );
    }

    match cmd.as_str() {
        "PING" => {
            if ctx.is_pubsub() && !ctx.resp3 {
                let msg = args
                    .get(1)
                    .cloned()
                    .unwrap_or_else(|| Bytes::from_static(b""));
                (
                    vec![RespFrame::Array(vec![
                        RespFrame::BulkString(Bytes::from_static(b"pong")),
                        RespFrame::BulkString(msg),
                    ])],
                    false,
                )
            } else if let Some(msg) = args.get(1) {
                (vec![RespFrame::BulkString(msg.clone())], false)
            } else {
                (
                    vec![RespFrame::SimpleString(Bytes::from_static(b"PONG"))],
                    false,
                )
            }
        }
        "ECHO" => {
            if let Some(msg) = args.get(1) {
                (vec![RespFrame::BulkString(msg.clone())], false)
            } else {
                (vec![wrong_arity("echo")], false)
            }
        }
        "QUIT" => (
            vec![RespFrame::SimpleString(Bytes::from_static(b"OK"))],
            true,
        ),
        "AUTH" => (
            vec![RespFrame::SimpleString(Bytes::from_static(b"OK"))],
            false,
        ),
        "RESET" => {
            ctx.db_index = 0;
            ctx.resp3 = false;
            ctx.in_multi = false;
            ctx.multi_queue.clear();
            ctx.channels.clear();
            ctx.patterns.clear();
            state.sync_client_subs(ctx.id, &ctx.channels, &ctx.patterns);
            (
                vec![RespFrame::SimpleString(Bytes::from_static(b"RESET"))],
                false,
            )
        }
        "HELLO" => {
            let ver = args
                .get(1)
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(|s| s.parse::<u8>().ok())
                .unwrap_or(2);
            if ver != 2 && ver != 3 {
                return (
                    vec![RespFrame::SimpleError(Bytes::from_static(
                        b"NOPROTO unsupported protocol version",
                    ))],
                    false,
                );
            }
            ctx.resp3 = ver == 3;
            let pairs = vec![
                (
                    RespFrame::BulkString(Bytes::from_static(b"server")),
                    RespFrame::BulkString(Bytes::from_static(b"resp-tap-standalone")),
                ),
                (
                    RespFrame::BulkString(Bytes::from_static(b"version")),
                    RespFrame::BulkString(Bytes::from_static(env!("CARGO_PKG_VERSION").as_bytes())),
                ),
                (
                    RespFrame::BulkString(Bytes::from_static(b"proto")),
                    RespFrame::Integer(i64::from(ver)),
                ),
                (
                    RespFrame::BulkString(Bytes::from_static(b"id")),
                    RespFrame::Integer(ctx.id as i64),
                ),
                (
                    RespFrame::BulkString(Bytes::from_static(b"mode")),
                    RespFrame::BulkString(Bytes::from_static(b"standalone")),
                ),
            ];
            let frame = if ctx.resp3 {
                RespFrame::Map(pairs)
            } else {
                let mut flat = Vec::with_capacity(pairs.len() * 2);
                for (k, v) in pairs {
                    flat.push(k);
                    flat.push(v);
                }
                RespFrame::Array(flat)
            };
            (vec![frame], false)
        }
        "SELECT" => {
            let Some(idx) = args
                .get(1)
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(|s| s.parse::<usize>().ok())
            else {
                return (
                    vec![RespFrame::SimpleError(Bytes::from_static(
                        b"ERR invalid DB index",
                    ))],
                    false,
                );
            };
            if idx >= state.dbs.len() {
                return (
                    vec![RespFrame::SimpleError(Bytes::from_static(
                        b"ERR DB index is out of range",
                    ))],
                    false,
                );
            }
            ctx.db_index = idx;
            (
                vec![RespFrame::SimpleString(Bytes::from_static(b"OK"))],
                false,
            )
        }
        "CLIENT" => {
            let sub = args
                .get(1)
                .map(|b| String::from_utf8_lossy(b).to_ascii_uppercase())
                .unwrap_or_default();
            match sub.as_str() {
                "SETNAME" => {
                    ctx.name = args.get(2).map(|b| String::from_utf8_lossy(b).into_owned());
                    (
                        vec![RespFrame::SimpleString(Bytes::from_static(b"OK"))],
                        false,
                    )
                }
                "GETNAME" => match &ctx.name {
                    Some(n) => (vec![RespFrame::BulkString(Bytes::from(n.clone()))], false),
                    None => (vec![RespFrame::Null], false),
                },
                "ID" => (vec![RespFrame::Integer(ctx.id as i64)], false),
                "REPLY" => {
                    let mode = args
                        .get(2)
                        .map(|b| String::from_utf8_lossy(b).to_ascii_uppercase())
                        .unwrap_or_default();
                    match mode.as_str() {
                        "ON" => {
                            ctx.reply_mode = resp_codec::ClientReplyMode::On;
                            (
                                vec![RespFrame::SimpleString(Bytes::from_static(b"OK"))],
                                false,
                            )
                        }
                        "OFF" => {
                            ctx.reply_mode = resp_codec::ClientReplyMode::Off;
                            (Vec::new(), false)
                        }
                        "SKIP" => {
                            if ctx.reply_mode == resp_codec::ClientReplyMode::On {
                                ctx.reply_mode = resp_codec::ClientReplyMode::Skip;
                            }
                            (Vec::new(), false)
                        }
                        _ => (
                            vec![RespFrame::SimpleError(Bytes::from_static(
                                b"ERR syntax error",
                            ))],
                            false,
                        ),
                    }
                }
                _ => (
                    vec![RespFrame::SimpleString(Bytes::from_static(b"OK"))],
                    false,
                ),
            }
        }
        "INFO" => {
            let keys_count = state.dbs[ctx.db_index]
                .read()
                .map(|d| d.data.len())
                .unwrap_or(0);
            let info = format!(
                "# Server\r\nredis_version:7.2.0-resp-tap\r\nuptime_in_seconds:{}\r\n\
                 # Clients\r\nconnected_clients:{}\r\n\
                 # Stats\r\ntotal_commands_processed:{}\r\n\
                 # Keyspace\r\ndb{}:keys={}\r\n",
                state.started_at.elapsed().as_secs(),
                state.active_clients.load(Ordering::Relaxed),
                state.total_commands.load(Ordering::Relaxed),
                ctx.db_index,
                keys_count
            );
            (vec![RespFrame::BulkString(Bytes::from(info))], false)
        }
        "TIME" => {
            let us = now_unix_us();
            (
                vec![RespFrame::Array(vec![
                    RespFrame::BulkString(Bytes::from((us / 1_000_000).to_string())),
                    RespFrame::BulkString(Bytes::from((us % 1_000_000).to_string())),
                ])],
                false,
            )
        }
        "COMMAND" => (vec![RespFrame::Array(Vec::new())], false),
        "CONFIG" => (vec![RespFrame::Array(Vec::new())], false),
        "MULTI" => {
            if ctx.in_multi {
                return (
                    vec![RespFrame::SimpleError(Bytes::from_static(
                        b"ERR MULTI calls can not be nested",
                    ))],
                    false,
                );
            }
            ctx.in_multi = true;
            ctx.multi_queue.clear();
            (
                vec![RespFrame::SimpleString(Bytes::from_static(b"OK"))],
                false,
            )
        }
        "DISCARD" => {
            if !ctx.in_multi {
                return (
                    vec![RespFrame::SimpleError(Bytes::from_static(
                        b"ERR DISCARD without MULTI",
                    ))],
                    false,
                );
            }
            ctx.in_multi = false;
            ctx.multi_queue.clear();
            (
                vec![RespFrame::SimpleString(Bytes::from_static(b"OK"))],
                false,
            )
        }
        "EXEC" => {
            if !ctx.in_multi {
                return (
                    vec![RespFrame::SimpleError(Bytes::from_static(
                        b"ERR EXEC without MULTI",
                    ))],
                    false,
                );
            }
            ctx.in_multi = false;
            let queued = std::mem::take(&mut ctx.multi_queue);
            let mut results = Vec::with_capacity(queued.len());
            for qargs in queued {
                let (mut r, _) = execute_command(&qargs, ctx, state);
                if let Some(first) = r.pop() {
                    results.push(first);
                }
            }
            (vec![RespFrame::Array(results)], false)
        }

        // Pub/Sub
        "SUBSCRIBE" => {
            let mut replies = Vec::new();
            for ch in args.iter().skip(1) {
                ctx.channels.insert(ch.clone());
                let total = (ctx.channels.len() + ctx.patterns.len()) as i64;
                let items = vec![
                    RespFrame::BulkString(Bytes::from_static(b"subscribe")),
                    RespFrame::BulkString(ch.clone()),
                    RespFrame::Integer(total),
                ];
                replies.push(if ctx.resp3 {
                    RespFrame::Push(items)
                } else {
                    RespFrame::Array(items)
                });
            }
            state.sync_client_subs(ctx.id, &ctx.channels, &ctx.patterns);
            (replies, false)
        }
        "PSUBSCRIBE" => {
            let mut replies = Vec::new();
            for pat in args.iter().skip(1) {
                ctx.patterns.insert(pat.clone());
                let total = (ctx.channels.len() + ctx.patterns.len()) as i64;
                let items = vec![
                    RespFrame::BulkString(Bytes::from_static(b"psubscribe")),
                    RespFrame::BulkString(pat.clone()),
                    RespFrame::Integer(total),
                ];
                replies.push(if ctx.resp3 {
                    RespFrame::Push(items)
                } else {
                    RespFrame::Array(items)
                });
            }
            state.sync_client_subs(ctx.id, &ctx.channels, &ctx.patterns);
            (replies, false)
        }
        "UNSUBSCRIBE" => {
            let targets: Vec<Bytes> = if args.len() > 1 {
                args[1..].to_vec()
            } else if ctx.channels.is_empty() {
                let items = vec![
                    RespFrame::BulkString(Bytes::from_static(b"unsubscribe")),
                    RespFrame::Null,
                    RespFrame::Integer(ctx.patterns.len() as i64),
                ];
                let frame = if ctx.resp3 {
                    RespFrame::Push(items)
                } else {
                    RespFrame::Array(items)
                };
                return (vec![frame], false);
            } else {
                ctx.channels.iter().cloned().collect()
            };
            let mut replies = Vec::new();
            for ch in targets {
                ctx.channels.remove(&ch);
                let total = (ctx.channels.len() + ctx.patterns.len()) as i64;
                let items = vec![
                    RespFrame::BulkString(Bytes::from_static(b"unsubscribe")),
                    RespFrame::BulkString(ch),
                    RespFrame::Integer(total),
                ];
                replies.push(if ctx.resp3 {
                    RespFrame::Push(items)
                } else {
                    RespFrame::Array(items)
                });
            }
            state.sync_client_subs(ctx.id, &ctx.channels, &ctx.patterns);
            (replies, false)
        }
        "PUNSUBSCRIBE" => {
            let targets: Vec<Bytes> = if args.len() > 1 {
                args[1..].to_vec()
            } else {
                ctx.patterns.iter().cloned().collect()
            };
            let mut replies = Vec::new();
            for pat in targets {
                ctx.patterns.remove(&pat);
                let total = (ctx.channels.len() + ctx.patterns.len()) as i64;
                let items = vec![
                    RespFrame::BulkString(Bytes::from_static(b"punsubscribe")),
                    RespFrame::BulkString(pat),
                    RespFrame::Integer(total),
                ];
                replies.push(if ctx.resp3 {
                    RespFrame::Push(items)
                } else {
                    RespFrame::Array(items)
                });
            }
            state.sync_client_subs(ctx.id, &ctx.channels, &ctx.patterns);
            (replies, false)
        }
        "PUBLISH" => {
            if args.len() < 3 {
                return (vec![wrong_arity("publish")], false);
            }
            let receivers = state.count_matching_subscribers(&args[1]);
            let _ = state.pubsub_tx.send(PubSubEvent {
                channel: args[1].clone(),
                payload: args[2].clone(),
            });
            (vec![RespFrame::Integer(receivers as i64)], false)
        }

        // Data commands
        _ => (vec![execute_data_command(&cmd, args, ctx, state)], false),
    }
}

fn execute_data_command(
    cmd: &str,
    args: &[Bytes],
    ctx: &ClientCtx,
    state: &StandaloneState,
) -> RespFrame {
    let mut db = state.dbs[ctx.db_index].write().expect("db lock");

    match cmd {
        "GET" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("get");
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::Str(v) => RespFrame::BulkString(v.clone()),
                    _ => wrong_type(),
                },
                None => RespFrame::Null,
            }
        }
        "SET" => {
            if args.len() < 3 {
                return wrong_arity("set");
            }
            let key = args[1].clone();
            let val = args[2].clone();
            let mut expires_at = None;
            let mut nx = false;
            let mut xx = false;
            let mut i = 3;
            while i < args.len() {
                let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
                match opt.as_str() {
                    "EX" if i + 1 < args.len() => {
                        if let Ok(secs) = std::str::from_utf8(&args[i + 1])
                            .unwrap_or("")
                            .parse::<u64>()
                        {
                            expires_at = Some(Instant::now() + Duration::from_secs(secs));
                        }
                        i += 2;
                    }
                    "PX" if i + 1 < args.len() => {
                        if let Ok(ms) = std::str::from_utf8(&args[i + 1])
                            .unwrap_or("")
                            .parse::<u64>()
                        {
                            expires_at = Some(Instant::now() + Duration::from_millis(ms));
                        }
                        i += 2;
                    }
                    "NX" => {
                        nx = true;
                        i += 1;
                    }
                    "XX" => {
                        xx = true;
                        i += 1;
                    }
                    _ => i += 1,
                }
            }
            let exists = db.get_live(&key).is_some();
            if (nx && exists) || (xx && !exists) {
                return RespFrame::Null;
            }
            db.data.insert(
                key,
                Entry {
                    value: Value::Str(val),
                    expires_at,
                },
            );
            RespFrame::SimpleString(Bytes::from_static(b"OK"))
        }
        "SETEX" | "PSETEX" => {
            if args.len() < 4 {
                return wrong_arity(cmd);
            }
            let Ok(ttl) = std::str::from_utf8(&args[2]).unwrap_or("").parse::<u64>() else {
                return RespFrame::SimpleError(Bytes::from_static(
                    b"ERR value is not an integer or out of range",
                ));
            };
            let dur = if cmd == "SETEX" {
                Duration::from_secs(ttl)
            } else {
                Duration::from_millis(ttl)
            };
            db.data.insert(
                args[1].clone(),
                Entry {
                    value: Value::Str(args[3].clone()),
                    expires_at: Some(Instant::now() + dur),
                },
            );
            RespFrame::SimpleString(Bytes::from_static(b"OK"))
        }
        "SETNX" => {
            if args.len() < 3 {
                return wrong_arity("setnx");
            }
            if db.get_live(&args[1]).is_some() {
                return RespFrame::Integer(0);
            }
            db.data.insert(
                args[1].clone(),
                Entry {
                    value: Value::Str(args[2].clone()),
                    expires_at: None,
                },
            );
            RespFrame::Integer(1)
        }
        "MGET" => {
            let mut out = Vec::with_capacity(args.len().saturating_sub(1));
            for k in args.iter().skip(1) {
                match db.get_live(k) {
                    Some(e) => match &e.value {
                        Value::Str(v) => out.push(RespFrame::BulkString(v.clone())),
                        _ => out.push(RespFrame::Null),
                    },
                    None => out.push(RespFrame::Null),
                }
            }
            RespFrame::Array(out)
        }
        "MSET" => {
            if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
                return wrong_arity("mset");
            }
            let mut i = 1;
            while i + 1 < args.len() {
                db.data.insert(
                    args[i].clone(),
                    Entry {
                        value: Value::Str(args[i + 1].clone()),
                        expires_at: None,
                    },
                );
                i += 2;
            }
            RespFrame::SimpleString(Bytes::from_static(b"OK"))
        }
        "INCR" | "DECR" | "INCRBY" | "DECRBY" => {
            let Some(k) = args.get(1) else {
                return wrong_arity(cmd);
            };
            let delta: i64 = match cmd {
                "INCR" => 1,
                "DECR" => -1,
                "INCRBY" | "DECRBY" => {
                    let Some(d) = args
                        .get(2)
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .and_then(|s| s.parse::<i64>().ok())
                    else {
                        return RespFrame::SimpleError(Bytes::from_static(
                            b"ERR value is not an integer or out of range",
                        ));
                    };
                    if cmd == "DECRBY" { -d } else { d }
                }
                _ => 0,
            };
            let cur = match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::Str(v) => match std::str::from_utf8(v)
                        .ok()
                        .and_then(|s| s.parse::<i64>().ok())
                    {
                        Some(n) => n,
                        None => {
                            return RespFrame::SimpleError(Bytes::from_static(
                                b"ERR value is not an integer or out of range",
                            ));
                        }
                    },
                    _ => return wrong_type(),
                },
                None => 0,
            };
            let next = cur.saturating_add(delta);
            let expires_at = db.data.get(k).and_then(|e| e.expires_at);
            db.data.insert(
                k.clone(),
                Entry {
                    value: Value::Str(Bytes::from(next.to_string())),
                    expires_at,
                },
            );
            RespFrame::Integer(next)
        }
        "APPEND" => {
            if args.len() < 3 {
                return wrong_arity("append");
            }
            let cur = match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::Str(v) => v.clone(),
                    _ => return wrong_type(),
                },
                None => Bytes::new(),
            };
            let mut next = BytesMut::with_capacity(cur.len() + args[2].len());
            next.extend_from_slice(&cur);
            next.extend_from_slice(&args[2]);
            let len = next.len() as i64;
            let expires_at = db.data.get(&args[1]).and_then(|e| e.expires_at);
            db.data.insert(
                args[1].clone(),
                Entry {
                    value: Value::Str(next.freeze()),
                    expires_at,
                },
            );
            RespFrame::Integer(len)
        }
        "STRLEN" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("strlen");
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::Str(v) => RespFrame::Integer(v.len() as i64),
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }
        "DEL" | "UNLINK" => {
            let mut removed = 0i64;
            for k in args.iter().skip(1) {
                if db.data.remove(k).is_some() {
                    removed += 1;
                }
            }
            RespFrame::Integer(removed)
        }
        "EXISTS" => {
            let mut count = 0i64;
            for k in args.iter().skip(1) {
                if db.get_live(k).is_some() {
                    count += 1;
                }
            }
            RespFrame::Integer(count)
        }
        "EXPIRE" | "PEXPIRE" => {
            if args.len() < 3 {
                return wrong_arity(cmd);
            }
            let Ok(ttl) = std::str::from_utf8(&args[2]).unwrap_or("").parse::<i64>() else {
                return RespFrame::SimpleError(Bytes::from_static(
                    b"ERR value is not an integer or out of range",
                ));
            };
            if ttl <= 0 {
                let existed = db.data.remove(&args[1]).is_some();
                return RespFrame::Integer(i64::from(existed));
            }
            let dur = if cmd == "EXPIRE" {
                Duration::from_secs(ttl as u64)
            } else {
                Duration::from_millis(ttl as u64)
            };
            if let Some(e) = db.get_live(&args[1]) {
                e.expires_at = Some(Instant::now() + dur);
                RespFrame::Integer(1)
            } else {
                RespFrame::Integer(0)
            }
        }
        "TTL" | "PTTL" => {
            let Some(k) = args.get(1) else {
                return wrong_arity(cmd);
            };
            match db.get_live(k) {
                None => RespFrame::Integer(-2),
                Some(e) => match e.expires_at {
                    None => RespFrame::Integer(-1),
                    Some(exp) => {
                        let rem = exp.saturating_duration_since(Instant::now());
                        let v = if cmd == "TTL" {
                            rem.as_secs() as i64
                        } else {
                            rem.as_millis() as i64
                        };
                        RespFrame::Integer(v)
                    }
                },
            }
        }
        "PERSIST" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("persist");
            };
            if let Some(e) = db.get_live(k)
                && e.expires_at.take().is_some()
            {
                return RespFrame::Integer(1);
            }
            RespFrame::Integer(0)
        }
        "TYPE" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("type");
            };
            let t: &'static [u8] = match db.get_live(k) {
                None => b"none",
                Some(e) => match e.value {
                    Value::Str(_) => b"string",
                    Value::Hash(_) => b"hash",
                    Value::List(_) => b"list",
                    Value::Set(_) => b"set",
                    Value::ZSet(_) => b"zset",
                    Value::Stream(_) => b"stream",
                },
            };
            RespFrame::SimpleString(Bytes::from_static(t))
        }
        "DBSIZE" => {
            db.purge_expired();
            RespFrame::Integer(db.data.len() as i64)
        }
        "FLUSHDB" => {
            db.data.clear();
            RespFrame::SimpleString(Bytes::from_static(b"OK"))
        }
        "FLUSHALL" => {
            db.data.clear();
            drop(db);
            for other in &state.dbs {
                if let Ok(mut d) = other.write() {
                    d.data.clear();
                }
            }
            RespFrame::SimpleString(Bytes::from_static(b"OK"))
        }
        "KEYS" => {
            db.purge_expired();
            let pat = args.get(1).map(Bytes::as_ref).unwrap_or(b"*");
            let matched = db
                .data
                .keys()
                .filter(|k| glob_match(pat, k))
                .cloned()
                .map(RespFrame::BulkString)
                .collect();
            RespFrame::Array(matched)
        }
        "SCAN" => {
            db.purge_expired();
            let cursor = args
                .get(1)
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0);
            let mut pat: &[u8] = b"*";
            let mut count = 10usize;
            let mut i = 2;
            while i + 1 < args.len() {
                let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
                if opt == "MATCH" {
                    pat = &args[i + 1];
                } else if opt == "COUNT"
                    && let Ok(c) = std::str::from_utf8(&args[i + 1])
                        .unwrap_or("")
                        .parse::<usize>()
                {
                    count = c.max(1);
                }
                i += 2;
            }
            let mut keys: Vec<Bytes> = db
                .data
                .keys()
                .filter(|k| glob_match(pat, k))
                .cloned()
                .collect();
            keys.sort();
            let start = cursor.min(keys.len());
            let end = (start + count).min(keys.len());
            let next_cursor = if end >= keys.len() { 0 } else { end };
            let batch = keys[start..end]
                .iter()
                .cloned()
                .map(RespFrame::BulkString)
                .collect();
            RespFrame::Array(vec![
                RespFrame::BulkString(Bytes::from(next_cursor.to_string())),
                RespFrame::Array(batch),
            ])
        }

        // Hashes
        "HSET" | "HMSET" => {
            if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                return wrong_arity(cmd);
            }
            let entry = db.get_live(&args[1]);
            let map = match entry {
                Some(e) => match &mut e.value {
                    Value::Hash(m) => m,
                    _ => return wrong_type(),
                },
                None => {
                    db.data.insert(
                        args[1].clone(),
                        Entry {
                            value: Value::Hash(HashMap::new()),
                            expires_at: None,
                        },
                    );
                    match &mut db.data.get_mut(&args[1]).unwrap().value {
                        Value::Hash(m) => m,
                        _ => unreachable!(),
                    }
                }
            };
            let mut added = 0i64;
            let mut i = 2;
            while i + 1 < args.len() {
                if map.insert(args[i].clone(), args[i + 1].clone()).is_none() {
                    added += 1;
                }
                i += 2;
            }
            if cmd == "HMSET" {
                RespFrame::SimpleString(Bytes::from_static(b"OK"))
            } else {
                RespFrame::Integer(added)
            }
        }
        "HGET" => {
            if args.len() < 3 {
                return wrong_arity("hget");
            }
            match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::Hash(m) => match m.get(&args[2]) {
                        Some(v) => RespFrame::BulkString(v.clone()),
                        None => RespFrame::Null,
                    },
                    _ => wrong_type(),
                },
                None => RespFrame::Null,
            }
        }
        "HMGET" => {
            if args.len() < 3 {
                return wrong_arity("hmget");
            }
            let mut out = Vec::with_capacity(args.len() - 2);
            match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::Hash(m) => {
                        for f in &args[2..] {
                            match m.get(f) {
                                Some(v) => out.push(RespFrame::BulkString(v.clone())),
                                None => out.push(RespFrame::Null),
                            }
                        }
                    }
                    _ => return wrong_type(),
                },
                None => {
                    for _ in &args[2..] {
                        out.push(RespFrame::Null);
                    }
                }
            }
            RespFrame::Array(out)
        }
        "HGETALL" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("hgetall");
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::Hash(m) => {
                        if ctx.resp3 {
                            let pairs = m
                                .iter()
                                .map(|(fk, fv)| {
                                    (
                                        RespFrame::BulkString(fk.clone()),
                                        RespFrame::BulkString(fv.clone()),
                                    )
                                })
                                .collect();
                            RespFrame::Map(pairs)
                        } else {
                            let mut items = Vec::with_capacity(m.len() * 2);
                            for (fk, fv) in m {
                                items.push(RespFrame::BulkString(fk.clone()));
                                items.push(RespFrame::BulkString(fv.clone()));
                            }
                            RespFrame::Array(items)
                        }
                    }
                    _ => wrong_type(),
                },
                None => {
                    if ctx.resp3 {
                        RespFrame::Map(Vec::new())
                    } else {
                        RespFrame::Array(Vec::new())
                    }
                }
            }
        }
        "HDEL" => {
            if args.len() < 3 {
                return wrong_arity("hdel");
            }
            match db.get_live(&args[1]) {
                Some(e) => match &mut e.value {
                    Value::Hash(m) => {
                        let mut count = 0i64;
                        for f in &args[2..] {
                            if m.remove(f).is_some() {
                                count += 1;
                            }
                        }
                        RespFrame::Integer(count)
                    }
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }
        "HEXISTS" => {
            if args.len() < 3 {
                return wrong_arity("hexists");
            }
            match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::Hash(m) => RespFrame::Integer(i64::from(m.contains_key(&args[2]))),
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }
        "HLEN" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("hlen");
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::Hash(m) => RespFrame::Integer(m.len() as i64),
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }
        "HKEYS" | "HVALS" => {
            let Some(k) = args.get(1) else {
                return wrong_arity(cmd);
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::Hash(m) => {
                        let items = if cmd == "HKEYS" {
                            m.keys().cloned().map(RespFrame::BulkString).collect()
                        } else {
                            m.values().cloned().map(RespFrame::BulkString).collect()
                        };
                        RespFrame::Array(items)
                    }
                    _ => wrong_type(),
                },
                None => RespFrame::Array(Vec::new()),
            }
        }

        // Lists
        "LPUSH" | "RPUSH" => {
            if args.len() < 3 {
                return wrong_arity(cmd);
            }
            let list = match db.get_live(&args[1]) {
                Some(e) => match &mut e.value {
                    Value::List(l) => l,
                    _ => return wrong_type(),
                },
                None => {
                    db.data.insert(
                        args[1].clone(),
                        Entry {
                            value: Value::List(VecDeque::new()),
                            expires_at: None,
                        },
                    );
                    match &mut db.data.get_mut(&args[1]).unwrap().value {
                        Value::List(l) => l,
                        _ => unreachable!(),
                    }
                }
            };
            for item in &args[2..] {
                if cmd == "LPUSH" {
                    list.push_front(item.clone());
                } else {
                    list.push_back(item.clone());
                }
            }
            RespFrame::Integer(list.len() as i64)
        }
        "LPOP" | "RPOP" => {
            let Some(k) = args.get(1) else {
                return wrong_arity(cmd);
            };
            match db.get_live(k) {
                Some(e) => match &mut e.value {
                    Value::List(l) => {
                        let val = if cmd == "LPOP" {
                            l.pop_front()
                        } else {
                            l.pop_back()
                        };
                        match val {
                            Some(v) => RespFrame::BulkString(v),
                            None => RespFrame::Null,
                        }
                    }
                    _ => wrong_type(),
                },
                None => RespFrame::Null,
            }
        }
        "LRANGE" => {
            if args.len() < 4 {
                return wrong_arity("lrange");
            }
            let Ok(start) = std::str::from_utf8(&args[2]).unwrap_or("").parse::<i64>() else {
                return RespFrame::SimpleError(Bytes::from_static(
                    b"ERR value is not an integer or out of range",
                ));
            };
            let Ok(stop) = std::str::from_utf8(&args[3]).unwrap_or("").parse::<i64>() else {
                return RespFrame::SimpleError(Bytes::from_static(
                    b"ERR value is not an integer or out of range",
                ));
            };
            match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::List(l) => {
                        let len = l.len() as i64;
                        let s = if start < 0 {
                            (len + start).max(0)
                        } else {
                            start
                        };
                        let e_idx = if stop < 0 {
                            len + stop
                        } else {
                            stop.min(len - 1)
                        };
                        if s > e_idx || s >= len {
                            return RespFrame::Array(Vec::new());
                        }
                        let items = (s as usize..=e_idx as usize)
                            .filter_map(|i| l.get(i).cloned())
                            .map(RespFrame::BulkString)
                            .collect();
                        RespFrame::Array(items)
                    }
                    _ => wrong_type(),
                },
                None => RespFrame::Array(Vec::new()),
            }
        }
        "LLEN" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("llen");
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::List(l) => RespFrame::Integer(l.len() as i64),
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }

        // Sets
        "SADD" => {
            if args.len() < 3 {
                return wrong_arity("sadd");
            }
            let set = match db.get_live(&args[1]) {
                Some(e) => match &mut e.value {
                    Value::Set(s) => s,
                    _ => return wrong_type(),
                },
                None => {
                    db.data.insert(
                        args[1].clone(),
                        Entry {
                            value: Value::Set(HashSet::new()),
                            expires_at: None,
                        },
                    );
                    match &mut db.data.get_mut(&args[1]).unwrap().value {
                        Value::Set(s) => s,
                        _ => unreachable!(),
                    }
                }
            };
            let mut added = 0i64;
            for m in &args[2..] {
                if set.insert(m.clone()) {
                    added += 1;
                }
            }
            RespFrame::Integer(added)
        }
        "SREM" => {
            if args.len() < 3 {
                return wrong_arity("srem");
            }
            match db.get_live(&args[1]) {
                Some(e) => match &mut e.value {
                    Value::Set(s) => {
                        let mut removed = 0i64;
                        for m in &args[2..] {
                            if s.remove(m) {
                                removed += 1;
                            }
                        }
                        RespFrame::Integer(removed)
                    }
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }
        "SMEMBERS" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("smembers");
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::Set(s) => {
                        let items = s.iter().cloned().map(RespFrame::BulkString).collect();
                        if ctx.resp3 {
                            RespFrame::Set(items)
                        } else {
                            RespFrame::Array(items)
                        }
                    }
                    _ => wrong_type(),
                },
                None => {
                    if ctx.resp3 {
                        RespFrame::Set(Vec::new())
                    } else {
                        RespFrame::Array(Vec::new())
                    }
                }
            }
        }
        "SISMEMBER" => {
            if args.len() < 3 {
                return wrong_arity("sismember");
            }
            match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::Set(s) => RespFrame::Integer(i64::from(s.contains(&args[2]))),
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }
        "SCARD" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("scard");
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::Set(s) => RespFrame::Integer(s.len() as i64),
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }

        // Sorted Sets
        "ZADD" => {
            if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                return wrong_arity("zadd");
            }
            let zset = match db.get_live(&args[1]) {
                Some(e) => match &mut e.value {
                    Value::ZSet(z) => z,
                    _ => return wrong_type(),
                },
                None => {
                    db.data.insert(
                        args[1].clone(),
                        Entry {
                            value: Value::ZSet(HashMap::new()),
                            expires_at: None,
                        },
                    );
                    match &mut db.data.get_mut(&args[1]).unwrap().value {
                        Value::ZSet(z) => z,
                        _ => unreachable!(),
                    }
                }
            };
            let mut added = 0i64;
            let mut i = 2;
            while i + 1 < args.len() {
                let Ok(score) = std::str::from_utf8(&args[i]).unwrap_or("").parse::<f64>() else {
                    return RespFrame::SimpleError(Bytes::from_static(
                        b"ERR value is not a valid float",
                    ));
                };
                if zset.insert(args[i + 1].clone(), score).is_none() {
                    added += 1;
                }
                i += 2;
            }
            RespFrame::Integer(added)
        }
        "ZREM" => {
            if args.len() < 3 {
                return wrong_arity("zrem");
            }
            match db.get_live(&args[1]) {
                Some(e) => match &mut e.value {
                    Value::ZSet(z) => {
                        let mut removed = 0i64;
                        for m in &args[2..] {
                            if z.remove(m).is_some() {
                                removed += 1;
                            }
                        }
                        RespFrame::Integer(removed)
                    }
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }
        "ZSCORE" => {
            if args.len() < 3 {
                return wrong_arity("zscore");
            }
            match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::ZSet(z) => match z.get(&args[2]) {
                        Some(&s) => {
                            if ctx.resp3 {
                                RespFrame::Double(s)
                            } else {
                                RespFrame::BulkString(Bytes::from(s.to_string()))
                            }
                        }
                        None => RespFrame::Null,
                    },
                    _ => wrong_type(),
                },
                None => RespFrame::Null,
            }
        }
        "ZCARD" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("zcard");
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::ZSet(z) => RespFrame::Integer(z.len() as i64),
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }
        "ZRANGE" | "ZREVRANGE" => {
            if args.len() < 4 {
                return wrong_arity(cmd);
            }
            let Ok(start) = std::str::from_utf8(&args[2]).unwrap_or("").parse::<i64>() else {
                return RespFrame::SimpleError(Bytes::from_static(
                    b"ERR value is not an integer or out of range",
                ));
            };
            let Ok(stop) = std::str::from_utf8(&args[3]).unwrap_or("").parse::<i64>() else {
                return RespFrame::SimpleError(Bytes::from_static(
                    b"ERR value is not an integer or out of range",
                ));
            };
            let withscores = args
                .get(4)
                .is_some_and(|a| a.eq_ignore_ascii_case(b"WITHSCORES"));
            match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::ZSet(z) => {
                        let mut sorted: Vec<(&Bytes, f64)> =
                            z.iter().map(|(m, &sc)| (m, sc)).collect();
                        sorted.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)));
                        if cmd == "ZREVRANGE" {
                            sorted.reverse();
                        }
                        let len = sorted.len() as i64;
                        let s = if start < 0 {
                            (len + start).max(0)
                        } else {
                            start
                        };
                        let e_idx = if stop < 0 {
                            len + stop
                        } else {
                            stop.min(len - 1)
                        };
                        if s > e_idx || s >= len {
                            return RespFrame::Array(Vec::new());
                        }
                        let mut out = Vec::new();
                        for &(m, sc) in &sorted[s as usize..=e_idx as usize] {
                            out.push(RespFrame::BulkString(m.clone()));
                            if withscores {
                                out.push(RespFrame::BulkString(Bytes::from(sc.to_string())));
                            }
                        }
                        RespFrame::Array(out)
                    }
                    _ => wrong_type(),
                },
                None => RespFrame::Array(Vec::new()),
            }
        }
        "ZRANK" => {
            if args.len() < 3 {
                return wrong_arity("zrank");
            }
            match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::ZSet(z) => {
                        let mut sorted: Vec<(&Bytes, f64)> =
                            z.iter().map(|(m, &sc)| (m, sc)).collect();
                        sorted.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)));
                        match sorted.iter().position(|(m, _)| *m == &args[2]) {
                            Some(idx) => RespFrame::Integer(idx as i64),
                            None => RespFrame::Null,
                        }
                    }
                    _ => wrong_type(),
                },
                None => RespFrame::Null,
            }
        }

        // Streams
        "XADD" => {
            if args.len() < 5 || !(args.len() - 3).is_multiple_of(2) {
                return wrong_arity("xadd");
            }
            let stream = match db.get_live(&args[1]) {
                Some(e) => match &mut e.value {
                    Value::Stream(s) => s,
                    _ => return wrong_type(),
                },
                None => {
                    db.data.insert(
                        args[1].clone(),
                        Entry {
                            value: Value::Stream(Vec::new()),
                            expires_at: None,
                        },
                    );
                    match &mut db.data.get_mut(&args[1]).unwrap().value {
                        Value::Stream(s) => s,
                        _ => unreachable!(),
                    }
                }
            };
            let id = if args[2].as_ref() == b"*" {
                Bytes::from(format!("{}-{}", now_unix_us() / 1000, stream.len()))
            } else {
                args[2].clone()
            };
            let mut fields = Vec::new();
            let mut i = 3;
            while i + 1 < args.len() {
                fields.push((args[i].clone(), args[i + 1].clone()));
                i += 2;
            }
            stream.push((id.clone(), fields));
            RespFrame::BulkString(id)
        }
        "XLEN" => {
            let Some(k) = args.get(1) else {
                return wrong_arity("xlen");
            };
            match db.get_live(k) {
                Some(e) => match &e.value {
                    Value::Stream(s) => RespFrame::Integer(s.len() as i64),
                    _ => wrong_type(),
                },
                None => RespFrame::Integer(0),
            }
        }
        "XRANGE" | "XREVRANGE" => {
            if args.len() < 4 {
                return wrong_arity(cmd);
            }
            match db.get_live(&args[1]) {
                Some(e) => match &e.value {
                    Value::Stream(s) => {
                        let mut entries: Vec<RespFrame> = s
                            .iter()
                            .map(|(id, fields)| {
                                let mut flat = Vec::with_capacity(fields.len() * 2);
                                for (fk, fv) in fields {
                                    flat.push(RespFrame::BulkString(fk.clone()));
                                    flat.push(RespFrame::BulkString(fv.clone()));
                                }
                                RespFrame::Array(vec![
                                    RespFrame::BulkString(id.clone()),
                                    RespFrame::Array(flat),
                                ])
                            })
                            .collect();
                        if cmd == "XREVRANGE" {
                            entries.reverse();
                        }
                        RespFrame::Array(entries)
                    }
                    _ => wrong_type(),
                },
                None => RespFrame::Array(Vec::new()),
            }
        }

        _ => RespFrame::SimpleError(Bytes::from(format!("ERR unknown command '{cmd}'"))),
    }
}

fn wrong_arity(cmd: &str) -> RespFrame {
    RespFrame::SimpleError(Bytes::from(format!(
        "ERR wrong number of arguments for '{cmd}' command"
    )))
}

fn wrong_type() -> RespFrame {
    RespFrame::SimpleError(Bytes::from_static(
        b"WRONGTYPE Operation against a key holding the wrong kind of value",
    ))
}

fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None, 0usize);
    while t < text.len() {
        if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star_p = Some(p);
            star_t = t;
            p += 1;
        } else if let Some(sp) = star_p {
            p = sp + 1;
            star_t += 1;
            t = star_t;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}

pub fn now_unix_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}
