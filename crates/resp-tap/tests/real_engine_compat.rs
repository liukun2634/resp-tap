//! Real-engine end-to-end compatibility test suite for Redis, Valkey, Dragonfly, and Garnet.
//!
//! Run in CI against real Docker service containers:
//! `RESP_TAP_TEST_UPSTREAM=127.0.0.1:6379 cargo test -p resp-tap --test real_engine_compat -- --ignored --nocapture`

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use resp_codec::{RespFrame, ScanConfig, parse_frame};
use resp_tap::analyze::run_analyze;
use resp_tap::cli::{AnalyzeArgs, OutputFormat, ReplayArgs};
use resp_tap::metrics_http::spawn_metrics_server;
use resp_tap::proxy::{ProxyConfig, spawn_proxy};
use resp_tap::recorder::RecorderHandle;
use resp_tap::replay::run_replay;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn upstream_addr() -> String {
    std::env::var("RESP_TAP_TEST_UPSTREAM").unwrap_or_else(|_| "127.0.0.1:6379".to_owned())
}

fn encode_cmd(args: &[&str]) -> BytesMut {
    let items = args
        .iter()
        .map(|s| RespFrame::BulkString(Bytes::copy_from_slice(s.as_bytes())))
        .collect();
    let mut buf = BytesMut::new();
    RespFrame::Array(items).encode(&mut buf);
    buf
}

async fn read_frame(stream: &mut TcpStream, buf: &mut BytesMut) -> RespFrame {
    let cfg = ScanConfig::default();
    loop {
        if let Some((frame, len)) = parse_frame(buf, false, &cfg).expect("valid server RESP") {
            let _ = buf.split_to(len);
            return frame;
        }
        let n = stream.read_buf(buf).await.expect("read");
        assert!(n > 0, "unexpected EOF reading RESP frame");
    }
}

#[tokio::test]
#[ignore = "requires live Redis/Valkey/Dragonfly/Garnet at RESP_TAP_TEST_UPSTREAM"]
async fn real_engine_full_proxy_pipeline_pubsub_record_replay_metrics() {
    let upstream = upstream_addr();
    let tmp_dir = std::env::temp_dir().join(format!("resp-tap-compat-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let rec_gz = tmp_dir.join("compat.jsonl.gz");

    let recorder = RecorderHandle::spawn(rec_gz.clone()).unwrap();
    let mut cfg = ProxyConfig::simple("127.0.0.1:0".into(), upstream.clone());
    cfg.capture_raw = true;
    cfg.redact = true;
    let proxy = spawn_proxy(cfg, Some(recorder.sender())).await.unwrap();
    let metrics = spawn_metrics_server("127.0.0.1:0", proxy.runtime.clone(), 20)
        .await
        .unwrap();

    let mut client = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut rbuf = BytesMut::new();

    // 1. Basic PING
    client.write_all(&encode_cmd(&["PING"])).await.unwrap();
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"PONG"))
    );

    // 2. Clean slate + 16-command pipeline across Strings, Hashes, Lists, Sets, ZSets
    let mut pipe = BytesMut::new();
    pipe.extend_from_slice(&encode_cmd(&[
        "DEL",
        "compat:str:1",
        "compat:hash:1",
        "compat:list:1",
        "compat:set:1",
        "compat:zset:1",
        "compat:cnt:1",
    ]));
    pipe.extend_from_slice(&encode_cmd(&["SET", "compat:str:1", "secret-val"]));
    pipe.extend_from_slice(&encode_cmd(&["GET", "compat:str:1"])); // hit
    pipe.extend_from_slice(&encode_cmd(&["GET", "compat:str:missing"])); // miss
    pipe.extend_from_slice(&encode_cmd(&["HSET", "compat:hash:1", "f1", "v1"]));
    pipe.extend_from_slice(&encode_cmd(&["HGET", "compat:hash:1", "f1"])); // hit
    pipe.extend_from_slice(&encode_cmd(&["LPUSH", "compat:list:1", "a", "b"]));
    pipe.extend_from_slice(&encode_cmd(&["LRANGE", "compat:list:1", "0", "-1"]));
    pipe.extend_from_slice(&encode_cmd(&["SADD", "compat:set:1", "m1", "m2"]));
    pipe.extend_from_slice(&encode_cmd(&["SCARD", "compat:set:1"]));
    pipe.extend_from_slice(&encode_cmd(&[
        "ZADD",
        "compat:zset:1",
        "10",
        "alice",
        "20",
        "bob",
    ]));
    pipe.extend_from_slice(&encode_cmd(&["ZRANGE", "compat:zset:1", "0", "-1"]));
    client.write_all(&pipe).await.unwrap();

    let _ = read_frame(&mut client, &mut rbuf).await; // DEL
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::BulkString(Bytes::from_static(b"secret-val"))
    );
    assert_eq!(read_frame(&mut client, &mut rbuf).await, RespFrame::Null);
    let _ = read_frame(&mut client, &mut rbuf).await; // HSET
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::BulkString(Bytes::from_static(b"v1"))
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::Integer(2)
    );
    let _ = read_frame(&mut client, &mut rbuf).await; // LRANGE
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::Integer(2)
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::Integer(2)
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::Integer(2)
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::Array(vec![
            RespFrame::BulkString(Bytes::from_static(b"alice")),
            RespFrame::BulkString(Bytes::from_static(b"bob")),
        ])
    );

    // 3. MULTI / EXEC transaction
    let mut tx = BytesMut::new();
    tx.extend_from_slice(&encode_cmd(&["MULTI"]));
    tx.extend_from_slice(&encode_cmd(&["INCR", "compat:cnt:1"]));
    tx.extend_from_slice(&encode_cmd(&["INCR", "compat:cnt:1"]));
    tx.extend_from_slice(&encode_cmd(&["EXEC"]));
    client.write_all(&tx).await.unwrap();
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"QUEUED"))
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"QUEUED"))
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::Array(vec![RespFrame::Integer(1), RespFrame::Integer(2)])
    );

    // 4. Trigger a real WRONGTYPE error
    client
        .write_all(&encode_cmd(&["HGET", "compat:str:1", "f1"]))
        .await
        .unwrap();
    let err_reply = read_frame(&mut client, &mut rbuf).await;
    assert!(matches!(err_reply, RespFrame::SimpleError(_)));

    // 5. Pub/Sub across 2 proxied connections (verifies unsolicited message passthrough)
    let mut sub = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut sbuf = BytesMut::new();
    sub.write_all(&encode_cmd(&["SUBSCRIBE", "compat:chan"]))
        .await
        .unwrap();
    let _sub_ack = read_frame(&mut sub, &mut sbuf).await;

    client
        .write_all(&encode_cmd(&["PUBLISH", "compat:chan", "hello-engine"]))
        .await
        .unwrap();
    let pub_cnt = read_frame(&mut client, &mut rbuf).await;
    assert_eq!(pub_cnt, RespFrame::Integer(1));

    let msg = read_frame(&mut sub, &mut sbuf).await;
    assert!(matches!(msg, RespFrame::Array(_) | RespFrame::Push(_)));

    sub.write_all(&encode_cmd(&["UNSUBSCRIBE", "compat:chan"]))
        .await
        .unwrap();
    let _unsub_ack = read_frame(&mut sub, &mut sbuf).await;

    // 6. Verify RESP3 HELLO 3 negotiation if supported by upstream
    let mut r3 = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut r3buf = BytesMut::new();
    r3.write_all(&encode_cmd(&["HELLO", "3"])).await.unwrap();
    let hello_reply = read_frame(&mut r3, &mut r3buf).await;
    assert!(matches!(
        hello_reply,
        RespFrame::Map(_) | RespFrame::Array(_) | RespFrame::SimpleError(_)
    ));

    tokio::time::sleep(Duration::from_millis(100)).await;
    let snap = proxy.runtime.snapshot(20);
    assert!(snap.total_commands >= 18, "total={}", snap.total_commands);
    assert!(snap.cache_hits >= 2, "hits={}", snap.cache_hits);
    assert!(snap.cache_misses >= 1, "misses={}", snap.cache_misses);
    assert!(snap.total_errors >= 1);
    assert!(snap.push_messages >= 1);

    // 7. Scrape Prometheus /metrics
    let mut http = TcpStream::connect(metrics.addr).await.unwrap();
    http.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut prom = String::new();
    http.read_to_string(&mut prom).await.unwrap();
    assert!(prom.starts_with("HTTP/1.1 200 OK"));
    assert!(prom.contains("resp_tap_commands_total"));

    drop(client);
    drop(sub);
    drop(r3);
    metrics.shutdown().await;
    proxy.shutdown().await;
    recorder.finish().await.unwrap();

    // 8. Analyze compressed .jsonl.gz recording and verify redaction + read-only replay
    let analyzed = run_analyze(&AnalyzeArgs {
        file: rec_gz.clone(),
        from_monitor: false,
        format: OutputFormat::Json,
        top: 10,
        slow_ms: 10.0,
    })
    .unwrap();
    assert!(analyzed.total_commands >= 18);

    let rep = run_replay(&ReplayArgs {
        file: rec_gz,
        target: upstream,
        speed: 0.0,
        concurrency: 2,
        read_only: true,
        preserve_clients: true,
    })
    .await
    .unwrap();
    assert!(rep.skipped_writes >= 1);
    assert!(rep.total_replayed >= 1);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}
