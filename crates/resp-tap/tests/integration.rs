use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use resp_codec::{RespFrame, ScanConfig, parse_frame};
use resp_tap::analyze::{format_analysis, run_analyze};
use resp_tap::bench::run_bench;
use resp_tap::cli::{AnalyzeArgs, BenchArgs, DiffArgs, OutputFormat, ReplayArgs};
use resp_tap::diff_cmd::run_diff;
use resp_tap::metrics_http::spawn_metrics_server;
use resp_tap::proxy::{FaultConfig, ProxyConfig, spawn_proxy};
use resp_tap::recorder::RecorderHandle;
use resp_tap::replay::run_replay;
use resp_tap::report::write_reports;
use resp_tap::standalone::spawn_standalone;
use resp_tap::tls::{ListenerTlsConfig, UpstreamTlsConfig};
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
        ProxyConfig::simple("127.0.0.1:0".into(), srv.addr.to_string()),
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
        ProxyConfig::simple("127.0.0.1:0".into(), srv.addr.to_string()),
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
    let mut cfg = ProxyConfig::simple("127.0.0.1:0".into(), srv.addr.to_string());
    cfg.fault = FaultConfig {
        latency_ms: 25,
        jitter_ms: 5,
        error_rate: 1.0,
        key_prefix: Some("chaos:".into()),
    };
    let proxy = spawn_proxy(cfg, None).await.unwrap();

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
    let mut cfg = ProxyConfig::simple("127.0.0.1:0".into(), srv1.addr.to_string());
    cfg.capture_raw = true;
    let proxy = spawn_proxy(cfg, Some(recorder.sender())).await.unwrap();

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
        read_only: false,
        preserve_clients: false,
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

#[tokio::test]
async fn tls_listener_and_upstream_tls_chain_end_to_end() {
    let tmp_dir = std::env::temp_dir().join(format!("resp-tap-tls-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // Generate a self-signed cert valid for localhost + 127.0.0.1
    let cert_pair =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
            .unwrap();
    let cert_path = tmp_dir.join("server.pem");
    let key_path = tmp_dir.join("server.key");
    std::fs::write(&cert_path, cert_pair.cert.pem()).unwrap();
    std::fs::write(&key_path, cert_pair.key_pair.serialize_pem()).unwrap();

    let srv = spawn_standalone("127.0.0.1:0", None).await.unwrap();

    // Inner proxy terminates TLS (acts as a TLS-enabled upstream Redis)
    let mut tls_upstream_cfg = ProxyConfig::simple("127.0.0.1:0".into(), srv.addr.to_string());
    tls_upstream_cfg.listener_tls = ListenerTlsConfig {
        cert_path: Some(cert_path.clone()),
        key_path: Some(key_path.clone()),
    };
    let tls_upstream = spawn_proxy(tls_upstream_cfg, None).await.unwrap();

    // Outer proxy connects to tls_upstream over rustls using custom CA cert verification
    let mut outer_cfg = ProxyConfig::simple("127.0.0.1:0".into(), tls_upstream.addr().to_string());
    outer_cfg.upstream_tls = UpstreamTlsConfig {
        enabled: true,
        sni: Some("localhost".to_owned()),
        ca_cert: Some(cert_path.clone()),
        insecure_skip_verify: false,
    };
    let outer_proxy = spawn_proxy(outer_cfg, None).await.unwrap();

    let mut client = TcpStream::connect(outer_proxy.addr()).await.unwrap();
    let mut rbuf = BytesMut::new();
    client
        .write_all(&encode_cmd(&["SET", "tls:key", "encrypted-ok"]))
        .await
        .unwrap();
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"OK"))
    );
    client
        .write_all(&encode_cmd(&["GET", "tls:key"]))
        .await
        .unwrap();
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::BulkString(Bytes::from_static(b"encrypted-ok"))
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = outer_proxy.runtime.snapshot(10);
    assert_eq!(snap.total_commands, 2);
    assert_eq!(snap.cache_hits, 1);

    drop(client);
    outer_proxy.shutdown().await;
    tls_upstream.shutdown().await;
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn client_reply_off_hit_miss_error_kinds_and_prometheus_metrics() {
    let srv = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let proxy = spawn_proxy(
        ProxyConfig::simple("127.0.0.1:0".into(), srv.addr.to_string()),
        None,
    )
    .await
    .unwrap();
    let metrics_srv = spawn_metrics_server("127.0.0.1:0", proxy.runtime.clone(), 10)
        .await
        .unwrap();

    let mut client = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut rbuf = BytesMut::new();

    // Suppress replies with CLIENT REPLY OFF, write key, re-enable with CLIENT REPLY ON
    let mut batch = BytesMut::new();
    batch.extend_from_slice(&encode_cmd(&["CLIENT", "REPLY", "OFF"]));
    batch.extend_from_slice(&encode_cmd(&["SET", "item:1", "hello"]));
    batch.extend_from_slice(&encode_cmd(&["CLIENT", "REPLY", "ON"]));
    batch.extend_from_slice(&encode_cmd(&["GET", "item:1"])); // hit
    batch.extend_from_slice(&encode_cmd(&["GET", "item:999"])); // miss
    batch.extend_from_slice(&encode_cmd(&["HGET", "item:1", "f"])); // WRONGTYPE
    client.write_all(&batch).await.unwrap();

    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::BulkString(Bytes::from_static(b"hello"))
    );
    assert_eq!(read_frame(&mut client, &mut rbuf).await, RespFrame::Null);
    assert!(matches!(
        read_frame(&mut client, &mut rbuf).await,
        RespFrame::SimpleError(_)
    ));

    tokio::time::sleep(Duration::from_millis(60)).await;
    let snap = proxy.runtime.snapshot(10);
    assert_eq!(snap.cache_hits, 1);
    assert_eq!(snap.cache_misses, 1);
    assert!((snap.cache_hit_rate_pct.unwrap() - 50.0).abs() < 0.01);
    assert_eq!(snap.error_kinds[0].kind, "WRONGTYPE");
    assert_eq!(snap.clients.len(), 1);

    // Scrape Prometheus /metrics endpoint
    let mut http = TcpStream::connect(metrics_srv.addr).await.unwrap();
    http.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut resp_text = String::new();
    http.read_to_string(&mut resp_text).await.unwrap();
    assert!(resp_text.starts_with("HTTP/1.1 200 OK"));
    assert!(resp_text.contains("resp_tap_cache_lookups_total{result=\"hit\"} 1"));
    assert!(resp_text.contains("resp_tap_cache_lookups_total{result=\"miss\"} 1"));
    assert!(resp_text.contains("resp_tap_error_kind_total{kind=\"WRONGTYPE\"} 1"));

    drop(client);
    metrics_srv.shutdown().await;
    proxy.shutdown().await;
    srv.shutdown().await;
}

#[tokio::test]
async fn redacted_recording_readonly_replay_and_diff_regression_gate() {
    let tmp_dir = std::env::temp_dir().join(format!("resp-tap-v02-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let rec_path = tmp_dir.join("redacted.jsonl");
    let before_json = tmp_dir.join("before.json");
    let after_json = tmp_dir.join("after.json");

    let srv1 = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let recorder = RecorderHandle::spawn(rec_path.clone()).unwrap();
    let mut cfg = ProxyConfig::simple("127.0.0.1:0".into(), srv1.addr.to_string());
    cfg.capture_raw = true;
    cfg.redact = true;
    let proxy = spawn_proxy(cfg, Some(recorder.sender())).await.unwrap();

    let mut client = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut rbuf = BytesMut::new();
    client
        .write_all(&encode_cmd(&["AUTH", "super-secret-pass"]))
        .await
        .unwrap();
    let _ = read_frame(&mut client, &mut rbuf).await;
    client
        .write_all(&encode_cmd(&["SET", "user:7:secret", "my-private-ssn"]))
        .await
        .unwrap();
    let _ = read_frame(&mut client, &mut rbuf).await;
    client
        .write_all(&encode_cmd(&["GET", "user:7:secret"]))
        .await
        .unwrap();
    let _ = read_frame(&mut client, &mut rbuf).await;

    tokio::time::sleep(Duration::from_millis(60)).await;
    let snap1 = proxy.runtime.snapshot(10);
    write_reports(&snap1, Some(&before_json), None).unwrap();

    // Synthesize a regressed candidate report (10x P99 + extra error)
    let mut snap2 = snap1.clone();
    snap2.p99_us = snap1.p99_us.max(100) * 10;
    snap2.total_errors += 2;
    write_reports(&snap2, Some(&after_json), None).unwrap();

    drop(client);
    proxy.shutdown().await;
    recorder.finish().await.unwrap();
    srv1.shutdown().await;

    // Verify secrets & values never hit disk in raw_cmd_b64
    let raw_jsonl = std::fs::read_to_string(&rec_path).unwrap();
    assert!(!raw_jsonl.contains("super-secret-pass"));
    assert!(!raw_jsonl.contains("my-private-ssn"));
    for line in raw_jsonl.lines() {
        let rec: resp_tap::recorder::TrafficRecord = serde_json::from_str(line).unwrap();
        let decoded = String::from_utf8_lossy(&rec.decode_raw_cmd().unwrap()).into_owned();
        assert!(!decoded.contains("super-secret-pass"));
        assert!(!decoded.contains("my-private-ssn"));
    }

    // Verify replay --read-only skips SET and only replays AUTH + GET
    let srv2 = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let rep = run_replay(&ReplayArgs {
        file: rec_path.clone(),
        target: srv2.addr.to_string(),
        speed: 0.0,
        concurrency: 1,
        read_only: true,
        preserve_clients: false,
    })
    .await
    .unwrap();
    assert_eq!(rep.skipped_writes, 1);
    assert_eq!(rep.total_replayed, 2);

    // Verify srv2 did NOT receive the SET write
    let mut c2 = TcpStream::connect(srv2.addr).await.unwrap();
    let mut b2 = BytesMut::new();
    c2.write_all(&encode_cmd(&["GET", "user:7:secret"]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut c2, &mut b2).await, RespFrame::Null);
    drop(c2);
    srv2.shutdown().await;

    // Verify diff regression gate triggers on both P99 and error increase
    let diff_out = run_diff(&DiffArgs {
        before: before_json,
        after: after_json,
        format: OutputFormat::Markdown,
        fail_on_p99_pct: Some(50.0),
        fail_on_error_increase: true,
    })
    .unwrap();
    assert_eq!(diff_out.regression_reasons.len(), 2);
    assert!(diff_out.rendered.contains("# resp-tap Report Diff"));

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn standalone_zset_stream_gzip_recording_and_preserve_clients_replay() {
    let tmp_dir = std::env::temp_dir().join(format!("resp-tap-v100-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let gz_path = tmp_dir.join("session.jsonl.gz");

    let srv1 = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let recorder = RecorderHandle::spawn(gz_path.clone()).unwrap();
    let mut cfg = ProxyConfig::simple("127.0.0.1:0".into(), srv1.addr.to_string());
    cfg.capture_raw = true;
    let proxy = spawn_proxy(cfg, Some(recorder.sender())).await.unwrap();

    // Client 1 writes ZSet & Stream
    let mut c1 = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut b1 = BytesMut::new();
    c1.write_all(&encode_cmd(&[
        "ZADD", "scores:1", "10.5", "alice", "25.0", "bob",
    ]))
    .await
    .unwrap();
    assert_eq!(read_frame(&mut c1, &mut b1).await, RespFrame::Integer(2));

    c1.write_all(&encode_cmd(&["ZRANGE", "scores:1", "0", "-1"]))
        .await
        .unwrap();
    assert_eq!(
        read_frame(&mut c1, &mut b1).await,
        RespFrame::Array(vec![
            RespFrame::BulkString(Bytes::from_static(b"alice")),
            RespFrame::BulkString(Bytes::from_static(b"bob")),
        ])
    );

    c1.write_all(&encode_cmd(&["ZSCORE", "scores:1", "bob"]))
        .await
        .unwrap();
    assert_eq!(
        read_frame(&mut c1, &mut b1).await,
        RespFrame::BulkString(Bytes::from_static(b"25"))
    );

    c1.write_all(&encode_cmd(&["XADD", "events:1", "*", "k", "v"]))
        .await
        .unwrap();
    assert!(matches!(
        read_frame(&mut c1, &mut b1).await,
        RespFrame::BulkString(_)
    ));

    c1.write_all(&encode_cmd(&["XLEN", "events:1"]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut c1, &mut b1).await, RespFrame::Integer(1));

    // Client 2 uses DB 2 sequentially
    let mut c2 = TcpStream::connect(proxy.addr()).await.unwrap();
    let mut b2 = BytesMut::new();
    c2.write_all(&encode_cmd(&["SELECT", "2"])).await.unwrap();
    let _ = read_frame(&mut c2, &mut b2).await;
    c2.write_all(&encode_cmd(&["SET", "db2:k", "v2"]))
        .await
        .unwrap();
    let _ = read_frame(&mut c2, &mut b2).await;

    tokio::time::sleep(Duration::from_millis(80)).await;
    drop(c1);
    drop(c2);
    proxy.shutdown().await;
    recorder.finish().await.unwrap();
    srv1.shutdown().await;

    // Verify compressed .jsonl.gz analyzes cleanly
    let snap = run_analyze(&AnalyzeArgs {
        file: gz_path.clone(),
        from_monitor: false,
        format: OutputFormat::Table,
        top: 10,
        slow_ms: 10.0,
    })
    .unwrap();
    assert_eq!(snap.total_commands, 7);
    assert_eq!(snap.clients.len(), 2);

    // Replay with --preserve-clients into a fresh server and verify both DB0 ZSet and DB2 key exist
    let srv2 = spawn_standalone("127.0.0.1:0", None).await.unwrap();
    let rep = run_replay(&ReplayArgs {
        file: gz_path,
        target: srv2.addr.to_string(),
        speed: 0.0,
        concurrency: 2,
        read_only: false,
        preserve_clients: true,
    })
    .await
    .unwrap();
    assert_eq!(rep.total_replayed, 7);
    assert_eq!(rep.replay_errors, 0);

    let mut vc = TcpStream::connect(srv2.addr).await.unwrap();
    let mut vb = BytesMut::new();
    vc.write_all(&encode_cmd(&["ZCARD", "scores:1"]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut vc, &mut vb).await, RespFrame::Integer(2));
    vc.write_all(&encode_cmd(&["SELECT", "2"])).await.unwrap();
    let _ = read_frame(&mut vc, &mut vb).await;
    vc.write_all(&encode_cmd(&["GET", "db2:k"])).await.unwrap();
    assert_eq!(
        read_frame(&mut vc, &mut vb).await,
        RespFrame::BulkString(Bytes::from_static(b"v2"))
    );

    drop(vc);
    srv2.shutdown().await;
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
