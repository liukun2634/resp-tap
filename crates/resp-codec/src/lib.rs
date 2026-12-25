#![forbid(unsafe_code)]

pub mod command;
pub mod error;
pub mod frame;
pub mod state;

pub use command::{
    ClientReplyMode, CommandCategory, CommandMeta, extract_command_meta, is_mutating_command,
    normalize_key_pattern, redact_raw_command,
};
pub use error::CodecError;
pub use frame::{
    FrameKind, FrameSpan, RespFrame, ScanConfig, ScanStatus, extract_command_slices,
    extract_error_kind, parse_frame, scan_frame,
};
pub use state::{CommandTelemetry, ConnectionMode, ConnectionState, ServerEvent};

#[cfg(test)]
mod tests {
    use bytes::{Bytes, BytesMut};
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn scan_and_parse_all_resp2_types() {
        let cfg = ScanConfig::default();
        let cases: &[(&[u8], FrameKind, bool)] = &[
            (b"+OK\r\n", FrameKind::SimpleString, false),
            (b"-ERR unknown command\r\n", FrameKind::SimpleError, true),
            (b":42\r\n", FrameKind::Integer, false),
            (b":-99\r\n", FrameKind::Integer, false),
            (b"$5\r\nhello\r\n", FrameKind::BulkString, false),
            (b"$0\r\n\r\n", FrameKind::BulkString, false),
            (b"$-1\r\n", FrameKind::Null, false),
            (b"*-1\r\n", FrameKind::Null, false),
            (b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n", FrameKind::Array, false),
            (b"PING\r\n", FrameKind::Inline, false),
            (b"SET key \"hello world\"\r\n", FrameKind::Inline, false),
        ];

        for &(raw, expected_kind, expected_err) in cases {
            let status = scan_frame(raw, true, &cfg).expect("valid frame");
            let ScanStatus::Complete(span) = status else {
                panic!("expected complete for {:?}", String::from_utf8_lossy(raw));
            };
            assert_eq!(span.len, raw.len());
            assert_eq!(span.kind, expected_kind);
            assert_eq!(span.is_error, expected_err);

            // Every prefix must return NeedMore.
            for cut in 0..raw.len() {
                let partial = scan_frame(&raw[..cut], true, &cfg).expect("partial ok");
                assert_eq!(
                    partial,
                    ScanStatus::NeedMore,
                    "cut={cut} raw={:?}",
                    String::from_utf8_lossy(raw)
                );
            }

            let (parsed, consumed) = parse_frame(raw, true, &cfg)
                .expect("parse ok")
                .expect("complete");
            assert_eq!(consumed, raw.len());
            let _ = parsed;
        }
    }

    #[test]
    fn scan_and_parse_all_resp3_types() {
        let cfg = ScanConfig::default();
        let cases: &[(&[u8], FrameKind, bool, bool)] = &[
            (b"_\r\n", FrameKind::Null, false, false),
            (b"#t\r\n", FrameKind::Boolean, false, false),
            (b"#f\r\n", FrameKind::Boolean, false, false),
            (b",3.14159\r\n", FrameKind::Double, false, false),
            (b",inf\r\n", FrameKind::Double, false, false),
            (b",-inf\r\n", FrameKind::Double, false, false),
            (b",nan\r\n", FrameKind::Double, false, false),
            (
                b"(3492890328409238509324850943850943825024385\r\n",
                FrameKind::BigNumber,
                false,
                false,
            ),
            (
                b"!21\r\nSYNTAX invalid syntax\r\n",
                FrameKind::BlobError,
                true,
                false,
            ),
            (
                b"=15\r\ntxt:Some string\r\n",
                FrameKind::VerbatimString,
                false,
                false,
            ),
            (
                b"%2\r\n+first\r\n:1\r\n+second\r\n:2\r\n",
                FrameKind::Map,
                false,
                false,
            ),
            (b"~2\r\n+a\r\n+b\r\n", FrameKind::Set, false, false),
            (
                b"|1\r\n+key-popularity\r\n%1\r\n$1\r\na\r\n,0.1923\r\n",
                FrameKind::Attribute,
                false,
                false,
            ),
            (
                b">3\r\n+message\r\n+chan\r\n+hello\r\n",
                FrameKind::Push,
                false,
                true,
            ),
        ];

        for &(raw, expected_kind, expected_err, expected_push) in cases {
            let ScanStatus::Complete(span) = scan_frame(raw, false, &cfg).expect("valid") else {
                panic!("expected complete");
            };
            assert_eq!(span.len, raw.len());
            assert_eq!(span.kind, expected_kind);
            assert_eq!(span.is_error, expected_err);
            assert_eq!(span.is_push, expected_push);

            let (frame, consumed) = parse_frame(raw, false, &cfg)
                .expect("parse ok")
                .expect("complete");
            assert_eq!(consumed, raw.len());

            // Round-trip encode -> scan
            let mut reencoded = BytesMut::new();
            frame.encode_with_version(&mut reencoded, true);
            let ScanStatus::Complete(span2) =
                scan_frame(&reencoded, false, &cfg).expect("re-scan ok")
            else {
                panic!("reencoded frame incomplete");
            };
            assert_eq!(span2.len, reencoded.len());
            assert_eq!(span2.kind, expected_kind);
        }
    }

    #[test]
    fn enforces_max_depth_and_max_frame_size() {
        let tiny_depth = ScanConfig {
            max_depth: 2,
            max_frame_size: 1024,
        };
        let nested = b"*1\r\n*1\r\n*1\r\n+ok\r\n";
        assert_eq!(
            scan_frame(nested, false, &tiny_depth),
            Err(CodecError::MaxDepthExceeded(2))
        );

        let tiny_size = ScanConfig {
            max_depth: 16,
            max_frame_size: 32,
        };
        // Fails fast on declared bulk size without waiting for 1MB of bytes.
        let huge_decl = b"$1048576\r\nhello";
        assert!(matches!(
            scan_frame(huge_decl, false, &tiny_size),
            Err(CodecError::MaxFrameSizeExceeded { limit: 32, .. })
        ));
    }

    #[test]
    fn key_pattern_normalizer_handles_common_patterns() {
        assert_eq!(normalize_key_pattern("user:10293:cart"), "user:{id}:cart");
        assert_eq!(
            normalize_key_pattern("session:550e8400-e29b-41d4-a716-446655440000:meta"),
            "session:{uuid}:meta"
        );
        assert_eq!(
            normalize_key_pattern("token:a1b2c3d4e5f67890"),
            "token:{hex}"
        );
        assert_eq!(
            normalize_key_pattern("order:2026-12-24:9981"),
            "order:{date}:{id}"
        );
        assert_eq!(normalize_key_pattern("rate:192.168.1.42"), "rate:{ip}");
        assert_eq!(
            normalize_key_pattern("cache:v2:products"),
            "cache:v2:products"
        );
        assert_eq!(
            normalize_key_pattern("{shard:123}:item:456"),
            "{shard:{id}}:item:{id}"
        );
        assert_eq!(
            normalize_key_pattern("app/tenant/42/profile"),
            "app/tenant/{id}/profile"
        );
    }

    #[test]
    fn command_meta_extraction_covers_multi_key_and_streams() {
        let mset = b"*5\r\n$4\r\nMSET\r\n$6\r\nuser:1\r\n$1\r\na\r\n$6\r\nuser:2\r\n$1\r\nb\r\n";
        let meta = extract_command_meta(mset).unwrap();
        assert_eq!(meta.name, "MSET");
        assert_eq!(meta.keys, vec!["user:1", "user:2"]);
        assert_eq!(meta.pattern.as_deref(), Some("user:{id}"));

        let xread = b"*6\r\n$5\r\nXREAD\r\n$7\r\nSTREAMS\r\n$8\r\nevents:1\r\n$8\r\nevents:2\r\n$1\r\n0\r\n$1\r\n0\r\n";
        let meta = extract_command_meta(xread).unwrap();
        assert_eq!(meta.name, "XREAD");
        assert_eq!(meta.category, CommandCategory::Stream);
        assert_eq!(meta.keys, vec!["events:1", "events:2"]);

        let eval = b"*6\r\n$4\r\nEVAL\r\n$8\r\nreturn 1\r\n$1\r\n2\r\n$4\r\nk:10\r\n$4\r\nk:20\r\n$3\r\narg\r\n";
        let meta = extract_command_meta(eval).unwrap();
        assert_eq!(meta.name, "EVAL");
        assert_eq!(meta.category, CommandCategory::Scripting);
        assert_eq!(meta.keys, vec!["k:10", "k:20"]);
    }

    #[test]
    fn state_machine_handles_pipelining_multi_pubsub_and_resp3_push() {
        let cfg = ScanConfig::default();
        let mut st = ConnectionState::new(7);

        // Pipelined SELECT 2 + GET user:42
        let sel = b"*2\r\n$6\r\nSELECT\r\n$1\r\n2\r\n";
        let get = b"*2\r\n$3\r\nGET\r\n$7\r\nuser:42\r\n";
        let ScanStatus::Complete(s1) = scan_frame(sel, true, &cfg).unwrap() else {
            unreachable!()
        };
        let ScanStatus::Complete(s2) = scan_frame(get, true, &cfg).unwrap() else {
            unreachable!()
        };
        st.on_client_frame(sel, s1, 100, false);
        st.on_client_frame(get, s2, 110, false);
        assert_eq!(st.in_flight_len(), 2);

        // RESP3 attribute before reply must NOT consume in-flight request
        let attr = b"|1\r\n+ttl\r\n:10\r\n";
        let ScanStatus::Complete(sa) = scan_frame(attr, false, &cfg).unwrap() else {
            unreachable!()
        };
        assert!(matches!(
            st.on_server_frame(attr, sa, 115),
            ServerEvent::Ignored
        ));
        assert_eq!(st.in_flight_len(), 2);

        // Unsolicited RESP3 Push frame must NOT consume in-flight request
        let push = b">2\r\n+invalidate\r\n*1\r\n$7\r\nuser:42\r\n";
        let ScanStatus::Complete(sp) = scan_frame(push, false, &cfg).unwrap() else {
            unreachable!()
        };
        assert!(matches!(
            st.on_server_frame(push, sp, 120),
            ServerEvent::PushMessage { .. }
        ));
        assert_eq!(st.in_flight_len(), 2);

        // Replies arrive in FIFO order
        let ok = b"+OK\r\n";
        let ScanStatus::Complete(sok) = scan_frame(ok, false, &cfg).unwrap() else {
            unreachable!()
        };
        let ServerEvent::CommandCompleted(ev1) = st.on_server_frame(ok, sok, 150) else {
            panic!("expected SELECT completion");
        };
        assert_eq!(ev1.cmd, "SELECT");
        assert_eq!(ev1.latency_us, 50);
        assert_eq!(st.db(), 2);

        let val = b"$5\r\nhello\r\n";
        let ScanStatus::Complete(sval) = scan_frame(val, false, &cfg).unwrap() else {
            unreachable!()
        };
        let ServerEvent::CommandCompleted(ev2) = st.on_server_frame(val, sval, 210) else {
            panic!("expected GET completion");
        };
        assert_eq!(ev2.cmd, "GET");
        assert_eq!(ev2.db, 2);
        assert_eq!(ev2.key.as_deref(), Some("user:42"));
        assert_eq!(ev2.pattern.as_deref(), Some("user:{id}"));
        assert_eq!(ev2.latency_us, 100);
        assert_eq!(st.in_flight_len(), 0);

        // MULTI / EXEC
        let multi = b"*1\r\n$5\r\nMULTI\r\n";
        let ScanStatus::Complete(sm) = scan_frame(multi, true, &cfg).unwrap() else {
            unreachable!()
        };
        st.on_client_frame(multi, sm, 300, false);
        st.on_server_frame(ok, sok, 310);
        assert_eq!(st.mode(), ConnectionMode::InMulti);

        let exec = b"*1\r\n$4\r\nEXEC\r\n";
        let ScanStatus::Complete(se) = scan_frame(exec, true, &cfg).unwrap() else {
            unreachable!()
        };
        st.on_client_frame(exec, se, 320, false);
        let empty_arr = b"*0\r\n";
        let ScanStatus::Complete(sea) = scan_frame(empty_arr, false, &cfg).unwrap() else {
            unreachable!()
        };
        st.on_server_frame(empty_arr, sea, 330);
        assert_eq!(st.mode(), ConnectionMode::Normal);

        // Multi-channel SUBSCRIBE + unsolicited message + UNSUBSCRIBE
        let sub = b"*3\r\n$9\r\nSUBSCRIBE\r\n$2\r\nc1\r\n$2\r\nc2\r\n";
        let ScanStatus::Complete(ssub) = scan_frame(sub, true, &cfg).unwrap() else {
            unreachable!()
        };
        st.on_client_frame(sub, ssub, 400, false);
        let ack1 = b"*3\r\n$9\r\nsubscribe\r\n$2\r\nc1\r\n:1\r\n";
        let ack2 = b"*3\r\n$9\r\nsubscribe\r\n$2\r\nc2\r\n:2\r\n";
        let ScanStatus::Complete(sa1) = scan_frame(ack1, false, &cfg).unwrap() else {
            unreachable!()
        };
        let ScanStatus::Complete(sa2) = scan_frame(ack2, false, &cfg).unwrap() else {
            unreachable!()
        };
        assert!(matches!(
            st.on_server_frame(ack1, sa1, 410),
            ServerEvent::Ignored
        ));
        let ServerEvent::CommandCompleted(sub_ev) = st.on_server_frame(ack2, sa2, 420) else {
            panic!("expected SUBSCRIBE completion after 2nd ack");
        };
        assert_eq!(sub_ev.latency_us, 20);
        assert_eq!(
            st.mode(),
            ConnectionMode::PubSub {
                active_subscriptions: 2
            }
        );

        let msg = b"*3\r\n$7\r\nmessage\r\n$2\r\nc1\r\n$2\r\nhi\r\n";
        let ScanStatus::Complete(smsg) = scan_frame(msg, false, &cfg).unwrap() else {
            unreachable!()
        };
        assert!(matches!(
            st.on_server_frame(msg, smsg, 450),
            ServerEvent::PushMessage { .. }
        ));
    }

    #[test]
    fn resp3_streamed_strings_and_aggregates_scan_and_parse() {
        let cfg = ScanConfig::default();

        let streamed_str = b"$?\r\n;4\r\nHell\r\n;7\r\no world\r\n;0\r\n";
        for cut in 0..streamed_str.len() {
            assert_eq!(
                scan_frame(&streamed_str[..cut], false, &cfg).unwrap(),
                ScanStatus::NeedMore
            );
        }
        let (frame, len) = parse_frame(streamed_str, false, &cfg).unwrap().unwrap();
        assert_eq!(len, streamed_str.len());
        assert_eq!(
            frame,
            RespFrame::BulkString(Bytes::from_static(b"Hello world"))
        );

        let streamed_arr = b"*?\r\n:1\r\n+two\r\n.\r\n";
        let (arr, alen) = parse_frame(streamed_arr, false, &cfg).unwrap().unwrap();
        assert_eq!(alen, streamed_arr.len());
        assert_eq!(
            arr,
            RespFrame::Array(vec![
                RespFrame::Integer(1),
                RespFrame::SimpleString(Bytes::from_static(b"two")),
            ])
        );

        let streamed_map = b"%?\r\n+a\r\n:1\r\n+b\r\n:2\r\n.\r\n";
        let (map, mlen) = parse_frame(streamed_map, false, &cfg).unwrap().unwrap();
        assert_eq!(mlen, streamed_map.len());
        assert!(matches!(map, RespFrame::Map(pairs) if pairs.len() == 2));
    }

    #[test]
    fn client_reply_off_and_skip_preserve_pairing_and_hit_miss_error_kind() {
        let cfg = ScanConfig::default();
        let mut st = ConnectionState::new(9);

        let reply_off = b"*3\r\n$6\r\nCLIENT\r\n$5\r\nREPLY\r\n$3\r\nOFF\r\n";
        let set_suppressed = b"*3\r\n$3\r\nSET\r\n$3\r\nk:1\r\n$1\r\nv\r\n";
        let reply_on = b"*3\r\n$6\r\nCLIENT\r\n$5\r\nREPLY\r\n$2\r\nON\r\n";
        let reply_skip = b"*3\r\n$6\r\nCLIENT\r\n$5\r\nREPLY\r\n$4\r\nSKIP\r\n";
        let get_hit = b"*2\r\n$3\r\nGET\r\n$3\r\nk:1\r\n";
        let get_miss = b"*2\r\n$3\r\nGET\r\n$3\r\nk:2\r\n";
        let moved_cmd = b"*2\r\n$3\r\nGET\r\n$3\r\nk:3\r\n";

        for raw in [reply_off.as_slice(), set_suppressed.as_slice()] {
            let ScanStatus::Complete(sp) = scan_frame(raw, true, &cfg).unwrap() else {
                unreachable!()
            };
            st.on_client_frame(raw, sp, 10, false);
        }
        assert_eq!(st.in_flight_len(), 0);
        assert_eq!(st.reply_mode(), ClientReplyMode::Off);

        // CLIENT REPLY ON does expect +OK
        let ScanStatus::Complete(sp_on) = scan_frame(reply_on, true, &cfg).unwrap() else {
            unreachable!()
        };
        st.on_client_frame(reply_on, sp_on, 20, false);
        assert_eq!(st.in_flight_len(), 1);

        // CLIENT REPLY SKIP + 1 suppressed command
        for raw in [reply_skip.as_slice(), set_suppressed.as_slice()] {
            let ScanStatus::Complete(sp) = scan_frame(raw, true, &cfg).unwrap() else {
                unreachable!()
            };
            st.on_client_frame(raw, sp, 25, false);
        }
        assert_eq!(st.in_flight_len(), 1);
        assert_eq!(st.reply_mode(), ClientReplyMode::On);

        // Now enqueue hit, miss, and MOVED error
        for raw in [get_hit, get_miss, moved_cmd] {
            let ScanStatus::Complete(sp) = scan_frame(raw, true, &cfg).unwrap() else {
                unreachable!()
            };
            st.on_client_frame(raw, sp, 30, false);
        }
        assert_eq!(st.in_flight_len(), 4);

        let ok = b"+OK\r\n";
        let ScanStatus::Complete(sok) = scan_frame(ok, false, &cfg).unwrap() else {
            unreachable!()
        };
        let ServerEvent::CommandCompleted(e0) = st.on_server_frame(ok, sok, 40) else {
            panic!("expected CLIENT REPLY ON completion");
        };
        assert_eq!(e0.cmd, "CLIENT");

        let val = b"$1\r\nv\r\n";
        let ScanStatus::Complete(sv) = scan_frame(val, false, &cfg).unwrap() else {
            unreachable!()
        };
        let ServerEvent::CommandCompleted(e1) = st.on_server_frame(val, sv, 50) else {
            panic!("expected GET hit");
        };
        assert_eq!(e1.cache_hit, Some(true));

        let nil = b"$-1\r\n";
        let ScanStatus::Complete(sn) = scan_frame(nil, false, &cfg).unwrap() else {
            unreachable!()
        };
        let ServerEvent::CommandCompleted(e2) = st.on_server_frame(nil, sn, 60) else {
            panic!("expected GET miss");
        };
        assert_eq!(e2.cache_hit, Some(false));

        let moved = b"-MOVED 3999 127.0.0.1:6381\r\n";
        let ScanStatus::Complete(sm) = scan_frame(moved, false, &cfg).unwrap() else {
            unreachable!()
        };
        let ServerEvent::CommandCompleted(e3) = st.on_server_frame(moved, sm, 70) else {
            panic!("expected MOVED error");
        };
        assert!(e3.is_error);
        assert_eq!(e3.error_kind.as_deref(), Some("MOVED"));
        assert_eq!(e3.cache_hit, None);
    }

    #[test]
    fn redact_scrubs_auth_credentials_and_write_values() {
        let auth = b"*3\r\n$4\r\nAUTH\r\n$5\r\nadmin\r\n$11\r\nsupersecret\r\n";
        let red_auth = redact_raw_command(auth, false);
        let text = String::from_utf8_lossy(&red_auth);
        assert!(!text.contains("supersecret"));
        assert!(!text.contains("admin"));
        assert!(text.contains("<REDACTED>"));

        let set_cmd = b"*3\r\n$3\r\nSET\r\n$10\r\nuser:42:cc\r\n$16\r\n4111111111111111\r\n";
        let red_set = redact_raw_command(set_cmd, true);
        let set_text = String::from_utf8_lossy(&red_set);
        assert!(set_text.contains("user:42:cc"));
        assert!(!set_text.contains("4111111111111111"));
        assert!(set_text.contains("<REDACTED>"));

        assert!(!is_mutating_command("GET"));
        assert!(!is_mutating_command("HGETALL"));
        assert!(is_mutating_command("SET"));
        assert!(is_mutating_command("DEL"));
        assert!(is_mutating_command("EVAL"));
    }

    fn arb_simple_bytes() -> impl Strategy<Value = Bytes> {
        prop::collection::vec(
            prop_oneof![Just(b'a'), Just(b'b'), Just(b'0'), Just(b':'), Just(b' ')],
            0..24,
        )
        .prop_map(Bytes::from)
    }

    fn arb_resp_frame() -> impl Strategy<Value = RespFrame> {
        let leaf = prop_oneof![
            arb_simple_bytes().prop_map(RespFrame::SimpleString),
            arb_simple_bytes().prop_map(RespFrame::SimpleError),
            any::<i64>().prop_map(RespFrame::Integer),
            prop::collection::vec(any::<u8>(), 0..32)
                .prop_map(|v| RespFrame::BulkString(Bytes::from(v))),
            Just(RespFrame::Null),
            any::<bool>().prop_map(RespFrame::Boolean),
            (-1000.0f64..1000.0f64).prop_map(RespFrame::Double),
            prop::collection::vec(b'0'..=b'9', 1..25)
                .prop_map(|v| RespFrame::BigNumber(Bytes::from(v))),
            prop::collection::vec(any::<u8>(), 0..24)
                .prop_map(|v| RespFrame::BlobError(Bytes::from(v))),
            prop::collection::vec(any::<u8>(), 0..24).prop_map(|v| RespFrame::VerbatimString {
                encoding: *b"txt",
                data: Bytes::from(v),
            }),
        ];

        leaf.prop_recursive(3, 24, 4, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..4).prop_map(RespFrame::Array),
                prop::collection::vec(inner.clone(), 0..4).prop_map(RespFrame::Set),
                prop::collection::vec(inner.clone(), 0..4).prop_map(RespFrame::Push),
                prop::collection::vec((inner.clone(), inner.clone()), 0..3)
                    .prop_map(RespFrame::Map),
                prop::collection::vec((inner.clone(), inner), 0..3).prop_map(RespFrame::Attribute),
            ]
        })
    }

    proptest! {
        #[test]
        fn prop_chunk_boundary_scanning_matches_full_frame(
            frames in prop::collection::vec(arb_resp_frame(), 1..5),
            chunk_sizes in prop::collection::vec(1usize..17, 1..32),
        ) {
            let cfg = ScanConfig::default();
            let mut wire = BytesMut::new();
            let mut expected_lens = Vec::with_capacity(frames.len());
            for f in &frames {
                let before = wire.len();
                f.encode_with_version(&mut wire, true);
                expected_lens.push(wire.len() - before);
            }

            // Feed arbitrary TCP chunk sizes into an incremental buffer.
            let mut acc = BytesMut::new();
            let mut decoded_lens = Vec::new();
            let mut offset = 0usize;
            let mut step = 0usize;
            while offset < wire.len() {
                let sz = chunk_sizes[step % chunk_sizes.len()];
                step += 1;
                let end = (offset + sz).min(wire.len());
                acc.extend_from_slice(&wire[offset..end]);
                offset = end;

                loop {
                    match scan_frame(&acc, false, &cfg).expect("valid wire bytes") {
                        ScanStatus::NeedMore => break,
                        ScanStatus::Complete(span) => {
                            let (_parsed, consumed) = parse_frame(&acc, false, &cfg)
                                .expect("parse ok")
                                .expect("complete");
                            prop_assert_eq!(consumed, span.len);
                            decoded_lens.push(span.len);
                            let _ = acc.split_to(span.len);
                        }
                    }
                }
            }

            prop_assert!(acc.is_empty());
            prop_assert_eq!(decoded_lens, expected_lens);
        }

        #[test]
        fn prop_arbitrary_malformed_bytes_never_panic(
            raw in prop::collection::vec(any::<u8>(), 0..256),
            allow_inline in any::<bool>(),
        ) {
            let cfg = ScanConfig {
                max_depth: 16,
                max_frame_size: 4096,
            };
            // Must never panic or OOM on arbitrary adversarial network bytes.
            let _ = scan_frame(&raw, allow_inline, &cfg);
            let _ = parse_frame(&raw, allow_inline, &cfg);
            let _ = extract_command_meta(&raw);
            let _ = extract_error_kind(&raw);
            let _ = redact_raw_command(&raw, true);
        }
    }
}
