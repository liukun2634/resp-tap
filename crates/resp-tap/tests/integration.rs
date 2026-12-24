use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use resp_analytics::AnalyticsConfig;
use resp_codec::{RespFrame, ScanConfig, parse_frame};
use resp_tap::analyze::{format_analysis, run_analyze};
use resp_tap::bench::run_bench;
use resp_tap::cli::{AnalyzeArgs, BenchArgs, OutputFormat, ReplayArgs};
use resp_tap::proxy::{FaultConfig, ProxyConfig, spawn_proxy};
use resp_tap::recorder::RecorderHandle;
use resp_tap::replay::run_replay;
use resp_tap::report::write_reports;
use resp_tap::standalone::spawn_standalone;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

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
async fn proxy_pipelining_transactions_and_analytics() {
    let srv = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let proxy = spawn_proxy(
        ProxyConfig {
            listen_addr: "127.0.0.1:0".into(),
            upstream_addr: srv.addr.to_string(),
            analytics: AnalyticsConfig::default(),
            fault: FaultConfig::default(),
            capture_raw: false,
        },
        None,
    )
    .await
    .unwrap();

    let mut client = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut rbuf = BytesMut::new();

    // Send a 6-command pipeline in a single TCP write
    let big_val = "A".repeat(4096);
    let mut pipe = BytesMut::new();
    pipe.extend_from_slice(&encode_cmd(&["SELECT", "1"]));
    pipe.extend_from_slice(&encode_cmd(&["SET", "user:1001:profile", &big_val]));
    pipe.extend_from_slice(&encode_cmd(&["GET", "user:1001:profile"]));
    pipe.extend_from_slice(&encode_cmd(&["HSET", "user:1002:cart", "sku1", "3"]));
    pipe.extend_from_slice(&encode_cmd(&["LPUSH", "queue:jobs", "job1", "job2"]));
    pipe.extend_from_slice(&encode_cmd(&["SADD", "tags:99", "rust", "redis"]));
    client.write_all(&pipe).await.unwrap();

    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::BulkString(Bytes::from(big_val.clone()))
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::Integer(1)
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::Integer(2)
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::Integer(2)
    );

    // MULTI / EXEC transaction
    let mut tx = BytesMut::new();
    tx.extend_from_slice(&encode_cmd(&["MULTI"]));
    tx.extend_from_slice(&encode_cmd(&["INCR", "counter:1"]));
    tx.extend_from_slice(&encode_cmd(&["INCR", "counter:1"]));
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

    // Allow telemetry aggregator to drain
    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = proxy.runtime.snapshot(10);
    assert_eq!(snap.total_commands, 10);
    assert_eq!(snap.total_errors, 0);
    assert_eq!(snap.dropped_events, 0);
    assert!(
        snap.key_patterns
            .iter()
            .any(|p| p.pattern == "user:{id}:profile")
    );
    assert_eq!(snap.big_values[0].key, "user:1001:profile");
    assert!(snap.big_values[0].total_bytes >= 4096);

    drop(client);
    proxy.shutdown().await;
    srv.shutdown().await;
}

#[tokio::test]
async fn proxy_pubsub_and_resp3_push_preserve_pairing() {
    let srv = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let proxy = spawn_proxy(
        ProxyConfig {
            listen_addr: "127.0.0.1:0".into(),
            upstream_addr: srv.addr.to_string(),
            analytics: AnalyticsConfig::default(),
            fault: FaultConfig::default(),
            capture_raw: false,
        },
        None,
    )
    .await
    .unwrap();

    // RESP3 subscriber
    let mut sub = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut sub_buf = BytesMut::new();
    sub.write_all(&encode_cmd(&["HELLO", "3"])).await.unwrap();
    let hello_reply = read_frame(&mut sub, &mut sub_buf).await;
    assert!(matches!(hello_reply, RespFrame::Map(_)));

    sub.write_all(&encode_cmd(&["SUBSCRIBE", "news:tech"]))
        .await
        .unwrap();
    let sub_ack = read_frame(&mut sub, &mut sub_buf).await;
    assert!(matches!(sub_ack, RespFrame::Push(_)));

    // Publisher sends message through proxy
    let mut pub_client = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut pub_buf = BytesMut::new();
    pub_client
        .write_all(&encode_cmd(&["PUBLISH", "news:tech", "rust-2024"]))
        .await
        .unwrap();
    let pub_reply = read_frame(&mut pub_client, &mut pub_buf).await;
    assert_eq!(pub_reply, RespFrame::Integer(1));

    // Subscriber receives unsolicited RESP3 Push message
    let pushed = read_frame(&mut sub, &mut sub_buf).await;
    assert_eq!(
        pushed,
        RespFrame::Push(vec![
            RespFrame::BulkString(Bytes::from_static(b"message")),
            RespFrame::BulkString(Bytes::from_static(b"news:tech")),
            RespFrame::BulkString(Bytes::from_static(b"rust-2024")),
        ])
    );

    // Unsubscribe and send normal GET to verify pairing remained intact!
    sub.write_all(&encode_cmd(&["UNSUBSCRIBE", "news:tech"]))
        .await
        .unwrap();
    let unsub_ack = read_frame(&mut sub, &mut sub_buf).await;
    assert!(matches!(unsub_ack, RespFrame::Push(_)));

    sub.write_all(&encode_cmd(&["PING"])).await.unwrap();
    assert_eq!(
        read_frame(&mut sub, &mut sub_buf).await,
        RespFrame::SimpleString(Bytes::from_static(b"PONG"))
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = proxy.runtime.snapshot(10);
    assert!(snap.push_messages >= 1, "expected push message tracked");
    assert!(snap.total_commands >= 5);

    drop(sub);
    drop(pub_client);
    proxy.shutdown().await;
    srv.shutdown().await;
}

#[tokio::test]
async fn proxy_fault_injection_latency_and_prefix_errors() {
    let srv = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let proxy = spawn_proxy(
        ProxyConfig {
            listen_addr: "127.0.0.1:0".into(),
            upstream_addr: srv.addr.to_string(),
            analytics: AnalyticsConfig::default(),
            fault: FaultConfig {
                latency_ms: 25,
                jitter_ms: 5,
                error_rate: 1.0,
                key_prefix: Some("chaos:".into()),
            },
            capture_raw: false,
        },
        None,
    )
    .await
    .unwrap();

    let mut client = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut rbuf = BytesMut::new();

    // Non-matching key succeeds immediately without error
    client
        .write_all(&encode_cmd(&["SET", "normal:1", "ok"]))
        .await
        .unwrap();
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"OK"))
    );

    // Matching key incurs injected latency + injected error
    let t0 = Instant::now();
    client
        .write_all(&encode_cmd(&["GET", "chaos:payment"]))
        .await
        .unwrap();
    let reply = read_frame(&mut client, &mut rbuf).await;
    assert!(t0.elapsed() >= Duration::from_millis(20));
    assert!(matches!(reply, RespFrame::SimpleError(_)));

    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = proxy.runtime.snapshot(10);
    assert_eq!(snap.total_commands, 2);
    assert_eq!(snap.total_errors, 1);

    drop(client);
    proxy.shutdown().await;
    srv.shutdown().await;
}

#[tokio::test]
async fn standalone_ttl_expire_scan_and_info() {
    let srv = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let mut client = TcpStream::connect(srv.addr).await.unwrap();
    let mut rbuf = BytesMut::new();

    client
        .write_all(&encode_cmd(&["PSETEX", "ephemeral:1", "60", "temp"]))
        .await
        .unwrap();
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"OK"))
    );

    client
        .write_all(&encode_cmd(&["GET", "ephemeral:1"]))
        .await
        .unwrap();
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::BulkString(Bytes::from_static(b"temp"))
    );

    tokio::time::sleep(Duration::from_millis(90)).await;
    client
        .write_all(&encode_cmd(&["GET", "ephemeral:1"]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut client, &mut rbuf).await, RespFrame::Null);

    client
        .write_all(&encode_cmd(&["SET", "scan:a", "1"]))
        .await
        .unwrap();
    let _ = read_frame(&mut client, &mut rbuf).await;
    client
        .write_all(&encode_cmd(&[
            "SCAN", "0", "MATCH", "scan:*", "COUNT", "10",
        ]))
        .await
        .unwrap();
    let scan_reply = read_frame(&mut client, &mut rbuf).await;
    assert_eq!(
        scan_reply,
        RespFrame::Array(vec![
            RespFrame::BulkString(Bytes::from_static(b"0")),
            RespFrame::Array(vec![RespFrame::BulkString(Bytes::from_static(b"scan:a"))]),
        ])
    );

    drop(client);
    srv.shutdown().await;
}

#[tokio::test]
async fn record_replay_analyze_and_reports_end_to_end() {
    let tmp_dir = std::env::temp_dir().join(format!("resp-tap-test-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let jsonl_path = tmp_dir.join("traffic.jsonl");
    let monitor_path = tmp_dir.join("monitor.log");
    let report_json = tmp_dir.join("report.json");
    let report_md = tmp_dir.join("report.md");

    // 1. Record traffic through proxy
    let srv1 = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let recorder = RecorderHandle::spawn(jsonl_path.clone()).unwrap();
    let proxy = spawn_proxy(
        ProxyConfig {
            listen_addr: "127.0.0.1:0".into(),
            upstream_addr: srv1.addr.to_string(),
            analytics: AnalyticsConfig::default(),
            fault: FaultConfig::default(),
            capture_raw: true,
        },
        Some(recorder.sender()),
    )
    .await
    .unwrap();

    let mut client = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut rbuf = BytesMut::new();
    for i in 0..10 {
        let key = format!("order:2026-12-24:{i}");
        client
            .write_all(&encode_cmd(&["SET", &key, "paid"]))
            .await
            .unwrap();
        let _ = read_frame(&mut client, &mut rbuf).await;
        client.write_all(&encode_cmd(&["GET", &key])).await.unwrap();
        let _ = read_frame(&mut client, &mut rbuf).await;
    }

    tokio::time::sleep(Duration::from_millis(80)).await;
    let snap = proxy.runtime.snapshot(10);
    write_reports(&snap, Some(&report_json), Some(&report_md)).unwrap();
    assert!(report_json.exists());
    assert!(report_md.exists());

    drop(client);
    proxy.shutdown().await;
    recorder.finish().await.unwrap();
    srv1.shutdown().await;

    // 2. Analyze recorded JSONL
    let analyzed = run_analyze(&AnalyzeArgs {
        file: jsonl_path.clone(),
        from_monitor: false,
        format: OutputFormat::Markdown,
        top: 10,
        slow_ms: 10.0,
    })
    .unwrap();
    assert_eq!(analyzed.total_commands, 20);
    assert_eq!(analyzed.key_patterns[0].pattern, "order:{date}:{id}");
    let md = format_analysis(&analyzed, OutputFormat::Markdown).unwrap();
    assert!(md.contains("order:{date}:{id}"));

    // 3. Replay recorded JSONL against a brand-new standalone server
    let srv2 = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let replay_summary = run_replay(&ReplayArgs {
        file: jsonl_path.clone(),
        target: srv2.addr.to_string(),
        speed: 0.0,
        concurrency: 2,
    })
    .await
    .unwrap();
    assert_eq!(replay_summary.total_replayed, 20);
    assert_eq!(replay_summary.replay_errors, 0);

    // Verify replayed SET actually populated srv2
    let mut verify_client = TcpStream::connect(srv2.addr).await.unwrap();
    let mut vbuf = BytesMut::new();
    verify_client
        .write_all(&encode_cmd(&["GET", "order:2026-12-24:0"]))
        .await
        .unwrap();
    assert_eq!(
        read_frame(&mut verify_client, &mut vbuf).await,
        RespFrame::BulkString(Bytes::from_static(b"paid"))
    );
    drop(verify_client);
    srv2.shutdown().await;

    // 4. Analyze redis-cli MONITOR log
    std::fs::write(
        &monitor_path,
        concat!(
            "OK\n",
            "1700000000.100000 [0 127.0.0.1:50000] \"GET\" \"user:100:cart\"\n",
            "1700000000.200000 [0 127.0.0.1:50000] \"GET\" \"user:200:cart\"\n",
            "1700000000.300000 [0 127.0.0.1:50000] \"HSET\" \"session:550e8400-e29b-41d4-a716-446655440000\" \"a\" \"b\"\n",
        ),
    )
    .unwrap();
    let mon_snap = run_analyze(&AnalyzeArgs {
        file: monitor_path.clone(),
        from_monitor: true,
        format: OutputFormat::Json,
        top: 10,
        slow_ms: 10.0,
    })
    .unwrap();
    assert_eq!(mon_snap.total_commands, 3);
    assert_eq!(mon_snap.key_patterns[0].pattern, "user:{id}:cart");

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn built_in_bench_standalone_runs_cleanly() {
    let report = run_bench(&BenchArgs {
        target: "127.0.0.1:6379".into(),
        proxy: None,
        clients: 4,
        requests: 400,
        pipeline: 4,
        value_size: 64,
        standalone: true,
    })
    .await
    .unwrap();

    assert_eq!(report.direct.total_requests, 400);
    assert!(report.direct.ops_per_sec > 0.0);
    let proxy = report.proxy.expect("standalone bench includes proxy phase");
    assert_eq!(proxy.total_requests, 400);
    assert!(proxy.ops_per_sec > 0.0);
}
