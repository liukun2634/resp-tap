use std::collections::VecDeque;

use bytes::Bytes;

use crate::command::{ClientReplyMode, CommandMeta, extract_command_meta, redact_raw_command};
use crate::frame::{FrameKind, FrameSpan, extract_error_kind, inspect_array_header};

/// Current protocol mode of a RESP connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionMode {
    Normal,
    InMulti,
    PubSub { active_subscriptions: usize },
    Monitor,
}

/// An in-flight client command waiting for its upstream response(s).
#[derive(Debug, Clone)]
pub struct InFlightRequest {
    pub sent_at_us: u64,
    pub meta: CommandMeta,
    pub req_bytes: usize,
    pub raw_cmd: Option<Bytes>,
    /// Number of reply frames expected for this command (usually 1; >1 for multi-channel SUBSCRIBE).
    pub remaining_replies: usize,
    /// Accumulated response bytes across multi-reply commands (e.g., SUBSCRIBE a b).
    pub accum_resp_bytes: usize,
}

/// Telemetry emitted when a command completes its request-response cycle.
#[derive(Debug, Clone)]
pub struct CommandTelemetry {
    pub timestamp_us: u64,
    pub client_id: u64,
    pub db: u32,
    pub cmd: String,
    pub key: Option<String>,
    pub pattern: Option<String>,
    pub req_bytes: usize,
    pub resp_bytes: usize,
    pub latency_us: u64,
    pub is_error: bool,
    pub error_kind: Option<String>,
    /// `Some(true)` = cache hit, `Some(false)` = cache miss (Null reply on read lookup), `None` = N/A.
    pub cache_hit: Option<bool>,
    pub raw_cmd: Option<Bytes>,
}

/// Result produced by [`ConnectionState::on_server_frame`].
#[derive(Debug, Clone)]
pub enum ServerEvent {
    /// A client command completed its full request-response cycle.
    CommandCompleted(CommandTelemetry),
    /// An unsolicited Pub/Sub message or RESP3 Push frame was forwarded.
    PushMessage {
        timestamp_us: u64,
        client_id: u64,
        kind: String,
        resp_bytes: usize,
    },
    /// Out-of-band metadata (RESP3 attribute, MONITOR passthrough, or intermediate multi-reply ack).
    Ignored,
}

/// Per-connection pure Sans-IO protocol state machine.
///
/// Tracks pipelined FIFO in-flight timestamps, `SELECT` DB index, `HELLO` RESP version,
/// `MULTI`/`EXEC`/`DISCARD`, RESP2/RESP3 Pub/Sub subscriptions, `MONITOR` passthrough,
/// and out-of-band RESP3 `|` Attributes & `>` Push frames without breaking 1:1 pairing.
#[derive(Debug)]
pub struct ConnectionState {
    client_id: u64,
    db: u32,
    resp_version: u8,
    mode: ConnectionMode,
    reply_mode: ClientReplyMode,
    in_flight: VecDeque<InFlightRequest>,
    max_in_flight: usize,
}

impl ConnectionState {
    pub fn new(client_id: u64) -> Self {
        Self {
            client_id,
            db: 0,
            resp_version: 2,
            mode: ConnectionMode::Normal,
            reply_mode: ClientReplyMode::On,
            in_flight: VecDeque::with_capacity(16),
            max_in_flight: 16_384,
        }
    }

    pub fn client_id(&self) -> u64 {
        self.client_id
    }

    pub fn db(&self) -> u32 {
        self.db
    }

    pub fn resp_version(&self) -> u8 {
        self.resp_version
    }

    pub fn mode(&self) -> ConnectionMode {
        self.mode
    }

    pub fn reply_mode(&self) -> ClientReplyMode {
        self.reply_mode
    }

    pub fn in_flight_len(&self) -> usize {
        self.in_flight.len()
    }

    /// Record a complete client request frame before forwarding its raw bytes upstream.
    /// Returns the extracted [`CommandMeta`] if the frame is a valid command (useful for fault injection).
    pub fn on_client_frame(
        &mut self,
        raw: &[u8],
        span: FrameSpan,
        now_us: u64,
        capture_raw: bool,
    ) -> Option<CommandMeta> {
        self.on_client_frame_with_options(raw, span, now_us, capture_raw, false)
    }

    /// Record a complete client request frame with optional credential/value redaction.
    pub fn on_client_frame_with_options(
        &mut self,
        raw: &[u8],
        _span: FrameSpan,
        now_us: u64,
        capture_raw: bool,
        redact: bool,
    ) -> Option<CommandMeta> {
        let meta = extract_command_meta(raw)?;

        // In MONITOR mode, the server streams arbitrary lines; stop queuing pairings.
        if self.mode == ConnectionMode::Monitor {
            return Some(meta);
        }

        // Handle `CLIENT REPLY ON|OFF|SKIP` so suppressed replies never drift FIFO pairing.
        if let Some(new_mode) = meta.client_reply_mode {
            match new_mode {
                ClientReplyMode::Off => {
                    self.reply_mode = ClientReplyMode::Off;
                    return Some(meta);
                }
                ClientReplyMode::Skip => {
                    if self.reply_mode == ClientReplyMode::On {
                        self.reply_mode = ClientReplyMode::Skip;
                    }
                    return Some(meta);
                }
                ClientReplyMode::On => {
                    self.reply_mode = ClientReplyMode::On;
                }
            }
        } else {
            match self.reply_mode {
                ClientReplyMode::Off => {
                    self.apply_post_response_state(&meta, false);
                    return Some(meta);
                }
                ClientReplyMode::Skip => {
                    self.reply_mode = ClientReplyMode::On;
                    self.apply_post_response_state(&meta, false);
                    return Some(meta);
                }
                ClientReplyMode::On => {}
            }
        }

        let remaining_replies = match meta.name.as_str() {
            "SUBSCRIBE" | "PSUBSCRIBE" | "SSUBSCRIBE" => meta.pubsub_channel_count.max(1),
            "UNSUBSCRIBE" | "PUNSUBSCRIBE" | "SUNSUBSCRIBE" => {
                if meta.pubsub_channel_count > 0 {
                    meta.pubsub_channel_count
                } else {
                    match self.mode {
                        ConnectionMode::PubSub {
                            active_subscriptions,
                        } => active_subscriptions.max(1),
                        _ => 1,
                    }
                }
            }
            _ => 1,
        };

        if self.in_flight.len() >= self.max_in_flight {
            self.in_flight.pop_front();
        }

        let raw_cmd = if capture_raw {
            if redact {
                Some(redact_raw_command(raw, true))
            } else {
                Some(Bytes::copy_from_slice(raw))
            }
        } else {
            None
        };

        self.in_flight.push_back(InFlightRequest {
            sent_at_us: now_us,
            meta: meta.clone(),
            req_bytes: raw.len(),
            raw_cmd,
            remaining_replies,
            accum_resp_bytes: 0,
        });

        Some(meta)
    }

    /// Record a complete server response frame before forwarding its raw bytes to the client.
    pub fn on_server_frame(&mut self, raw: &[u8], span: FrameSpan, now_us: u64) -> ServerEvent {
        // RESP3 Attribute (`|`) frames always precede the actual reply frame and never
        // consume an in-flight command.
        if span.kind == FrameKind::Attribute {
            return ServerEvent::Ignored;
        }

        if self.mode == ConnectionMode::Monitor {
            return ServerEvent::Ignored;
        }

        // Check RESP3 Push frames (`>`) and RESP2 Pub/Sub array frames (`*`).
        if let Some((tag, maybe_count)) = inspect_array_header(raw) {
            if span.is_push {
                return self.handle_push_or_pubsub_frame(raw, span, tag, maybe_count, now_us, true);
            }
            if matches!(self.mode, ConnectionMode::PubSub { .. }) || is_pubsub_subscription_ack(tag)
            {
                if is_unsolicited_pubsub_message(tag) {
                    return ServerEvent::PushMessage {
                        timestamp_us: now_us,
                        client_id: self.client_id,
                        kind: String::from_utf8_lossy(tag).into_owned(),
                        resp_bytes: raw.len(),
                    };
                }
                if is_pubsub_subscription_ack(tag) {
                    return self.handle_push_or_pubsub_frame(
                        raw,
                        span,
                        tag,
                        maybe_count,
                        now_us,
                        false,
                    );
                }
            }
        }

        let Some(mut req) = self.in_flight.pop_front() else {
            return ServerEvent::Ignored;
        };

        req.accum_resp_bytes += raw.len();
        req.remaining_replies = req.remaining_replies.saturating_sub(1);
        if req.remaining_replies > 0 {
            self.in_flight.push_front(req);
            return ServerEvent::Ignored;
        }

        self.apply_post_response_state(&req.meta, span.is_error);
        let latency_us = now_us.saturating_sub(req.sent_at_us);
        let error_kind = if span.is_error {
            extract_error_kind(raw)
        } else {
            None
        };
        let cache_hit = if req.meta.is_read_lookup && !span.is_error {
            Some(!span.is_null)
        } else {
            None
        };

        ServerEvent::CommandCompleted(CommandTelemetry {
            timestamp_us: now_us,
            client_id: self.client_id,
            db: self.db,
            cmd: req.meta.name,
            key: req.meta.primary_key,
            pattern: req.meta.pattern,
            req_bytes: req.req_bytes,
            resp_bytes: req.accum_resp_bytes,
            latency_us,
            is_error: span.is_error,
            error_kind,
            cache_hit,
            raw_cmd: req.raw_cmd,
        })
    }

    fn handle_push_or_pubsub_frame(
        &mut self,
        raw: &[u8],
        span: FrameSpan,
        tag: &[u8],
        maybe_count: Option<i64>,
        now_us: u64,
        is_resp3_push: bool,
    ) -> ServerEvent {
        if is_pubsub_subscription_ack(tag) {
            if let Some(count) = maybe_count {
                let count = count.max(0) as usize;
                if count > 0 {
                    self.mode = ConnectionMode::PubSub {
                        active_subscriptions: count,
                    };
                } else {
                    self.mode = ConnectionMode::Normal;
                }
            }

            // Pair against in-flight SUBSCRIBE/UNSUBSCRIBE command if present at front.
            let front_is_sub_cmd = self.in_flight.front().is_some_and(|req| {
                matches!(
                    req.meta.name.as_str(),
                    "SUBSCRIBE"
                        | "PSUBSCRIBE"
                        | "SSUBSCRIBE"
                        | "UNSUBSCRIBE"
                        | "PUNSUBSCRIBE"
                        | "SUNSUBSCRIBE"
                )
            });

            if front_is_sub_cmd {
                let mut req = self.in_flight.pop_front().expect("checked front");
                req.accum_resp_bytes += raw.len();
                req.remaining_replies = req.remaining_replies.saturating_sub(1);
                if req.remaining_replies > 0 {
                    self.in_flight.push_front(req);
                    return ServerEvent::Ignored;
                }
                let latency_us = now_us.saturating_sub(req.sent_at_us);
                let error_kind = if span.is_error {
                    extract_error_kind(raw)
                } else {
                    None
                };
                return ServerEvent::CommandCompleted(CommandTelemetry {
                    timestamp_us: now_us,
                    client_id: self.client_id,
                    db: self.db,
                    cmd: req.meta.name,
                    key: req.meta.primary_key,
                    pattern: req.meta.pattern,
                    req_bytes: req.req_bytes,
                    resp_bytes: req.accum_resp_bytes,
                    latency_us,
                    is_error: span.is_error,
                    error_kind,
                    cache_hit: None,
                    raw_cmd: req.raw_cmd,
                });
            }
        }

        if is_resp3_push || is_unsolicited_pubsub_message(tag) {
            return ServerEvent::PushMessage {
                timestamp_us: now_us,
                client_id: self.client_id,
                kind: String::from_utf8_lossy(tag).into_owned(),
                resp_bytes: raw.len(),
            };
        }

        ServerEvent::Ignored
    }

    fn apply_post_response_state(&mut self, meta: &CommandMeta, is_error: bool) {
        if is_error {
            return;
        }
        match meta.name.as_str() {
            "SELECT" => {
                if let Some(db) = meta.db_select {
                    self.db = db;
                }
            }
            "HELLO" => {
                if let Some(ver) = meta.hello_proto {
                    self.resp_version = ver;
                }
            }
            "MULTI" => {
                self.mode = ConnectionMode::InMulti;
            }
            "EXEC" | "DISCARD" => {
                if self.mode == ConnectionMode::InMulti {
                    self.mode = ConnectionMode::Normal;
                }
            }
            "MONITOR" => {
                self.mode = ConnectionMode::Monitor;
                self.in_flight.clear();
            }
            "RESET" => {
                self.db = 0;
                self.resp_version = 2;
                self.mode = ConnectionMode::Normal;
                self.reply_mode = ClientReplyMode::On;
            }
            _ => {}
        }
    }
}

fn is_unsolicited_pubsub_message(tag: &[u8]) -> bool {
    tag.eq_ignore_ascii_case(b"message")
        || tag.eq_ignore_ascii_case(b"pmessage")
        || tag.eq_ignore_ascii_case(b"smessage")
}

fn is_pubsub_subscription_ack(tag: &[u8]) -> bool {
    tag.eq_ignore_ascii_case(b"subscribe")
        || tag.eq_ignore_ascii_case(b"psubscribe")
        || tag.eq_ignore_ascii_case(b"ssubscribe")
        || tag.eq_ignore_ascii_case(b"unsubscribe")
        || tag.eq_ignore_ascii_case(b"punsubscribe")
        || tag.eq_ignore_ascii_case(b"sunsubscribe")
}
