use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use flate2::Compression;
use flate2::write::GzEncoder;
use resp_analytics::TelemetryEvent;
use resp_codec::CommandTelemetry;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

/// Structured JSONL traffic record persisted by `--record` and consumed by `replay` / `analyze`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrafficRecord {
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
    #[serde(default)]
    pub error_kind: Option<String>,
    #[serde(default)]
    pub cache_hit: Option<bool>,
    pub raw_cmd_b64: Option<String>,
}

impl From<&CommandTelemetry> for TrafficRecord {
    fn from(t: &CommandTelemetry) -> Self {
        Self {
            timestamp_us: t.timestamp_us,
            client_id: t.client_id,
            db: t.db,
            cmd: t.cmd.clone(),
            key: t.key.clone(),
            pattern: t.pattern.clone(),
            req_bytes: t.req_bytes,
            resp_bytes: t.resp_bytes,
            latency_us: t.latency_us,
            is_error: t.is_error,
            error_kind: t.error_kind.clone(),
            cache_hit: t.cache_hit,
            raw_cmd_b64: t.raw_cmd.as_ref().map(|b| BASE64.encode(b)),
        }
    }
}

impl From<&TrafficRecord> for TelemetryEvent {
    fn from(r: &TrafficRecord) -> Self {
        Self {
            timestamp_us: r.timestamp_us,
            client_id: r.client_id,
            db: r.db,
            cmd: r.cmd.clone(),
            key: r.key.clone(),
            pattern: r.pattern.clone(),
            req_bytes: r.req_bytes,
            resp_bytes: r.resp_bytes,
            latency_us: r.latency_us,
            is_error: r.is_error,
            error_kind: r.error_kind.clone(),
            cache_hit: r.cache_hit,
        }
    }
}

impl TrafficRecord {
    /// Decode the original raw RESP request bytes if recorded, or synthesize a fallback RESP array.
    pub fn decode_raw_cmd(&self) -> Option<Vec<u8>> {
        if let Some(ref b64) = self.raw_cmd_b64
            && let Ok(bytes) = BASE64.decode(b64)
            && !bytes.is_empty()
        {
            return Some(bytes);
        }
        // Fallback synthesis for JSONL files without raw_cmd_b64
        let mut out = Vec::new();
        if let Some(ref key) = self.key {
            out.extend_from_slice(
                format!(
                    "*2\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                    self.cmd.len(),
                    self.cmd,
                    key.len(),
                    key
                )
                .as_bytes(),
            );
        } else {
            out.extend_from_slice(
                format!("*1\r\n${}\r\n{}\r\n", self.cmd.len(), self.cmd).as_bytes(),
            );
        }
        Some(out)
    }
}

/// Handle to a background non-blocking JSONL traffic recorder task.
pub struct RecorderHandle {
    tx: mpsc::Sender<TrafficRecord>,
    join: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl RecorderHandle {
    pub fn spawn(path: PathBuf) -> std::io::Result<Self> {
        let is_gzip = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("gz"));
        let file = File::create(&path)?;
        let (tx, mut rx) = mpsc::channel::<TrafficRecord>(32_768);
        let join = tokio::task::spawn_blocking(move || {
            let mut writer: Box<dyn Write> = if is_gzip {
                Box::new(BufWriter::with_capacity(
                    64 * 1024,
                    GzEncoder::new(file, Compression::fast()),
                ))
            } else {
                Box::new(BufWriter::with_capacity(64 * 1024, file))
            };
            let mut count = 0usize;
            while let Some(rec) = rx.blocking_recv() {
                if let Ok(line) = serde_json::to_string(&rec) {
                    let _ = writer.write_all(line.as_bytes());
                    let _ = writer.write_all(b"\n");
                    count += 1;
                    if count.is_multiple_of(256) {
                        let _ = writer.flush();
                    }
                }
            }
            writer.flush()
        });
        Ok(Self { tx, join })
    }

    pub fn sender(&self) -> mpsc::Sender<TrafficRecord> {
        self.tx.clone()
    }

    pub async fn finish(self) -> std::io::Result<()> {
        drop(self.tx);
        match self.join.await {
            Ok(res) => res,
            Err(e) => Err(std::io::Error::other(e.to_string())),
        }
    }
}
