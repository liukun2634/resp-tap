use bytes::{Bytes, BytesMut};

use crate::frame::{RespFrame, ScanConfig, extract_command_slices, parse_frame};

/// High-level Redis/Valkey command family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CommandCategory {
    String,
    Hash,
    List,
    Set,
    SortedSet,
    Stream,
    PubSub,
    Transaction,
    Scripting,
    Connection,
    Server,
    Generic,
    Other,
}

/// Reply suppression mode set via `CLIENT REPLY ON|OFF|SKIP`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientReplyMode {
    On,
    Off,
    Skip,
}

/// Extracted command metadata from a client RESP request frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandMeta {
    /// Uppercase canonical command name (e.g., `"GET"`, `"HSET"`, `"XREAD"`).
    pub name: String,
    /// Primary key (or channel for Pub/Sub), if applicable.
    pub primary_key: Option<String>,
    /// Extracted keys (capped to bound per-request memory).
    pub keys: Vec<String>,
    /// Normalized key pattern for `primary_key` (e.g. `user:{id}:cart`).
    pub pattern: Option<String>,
    /// Command category.
    pub category: CommandCategory,
    /// Target DB index if the command is `SELECT <db>`.
    pub db_select: Option<u32>,
    /// Requested RESP version if the command is `HELLO <2|3>`.
    pub hello_proto: Option<u8>,
    /// Number of channel arguments for Pub/Sub subscribe/unsubscribe commands.
    pub pubsub_channel_count: usize,
    /// True for single-key cache read lookups whose Null reply indicates a cache miss.
    pub is_read_lookup: bool,
    /// Reply mode directive if command is `CLIENT REPLY ON|OFF|SKIP`.
    pub client_reply_mode: Option<ClientReplyMode>,
}

const MAX_EXTRACTED_ARGS: usize = 32;
const MAX_EXTRACTED_KEYS: usize = 16;

/// Extract command metadata and normalized key pattern directly from a raw RESP frame.
pub fn extract_command_meta(raw: &[u8]) -> Option<CommandMeta> {
    let args = extract_command_slices(raw, MAX_EXTRACTED_ARGS);
    extract_command_meta_from_slices(&args)
}

/// Extract command metadata from already-split argument byte slices.
pub fn extract_command_meta_from_slices(args: &[&[u8]]) -> Option<CommandMeta> {
    let first = args.first()?;
    if first.is_empty() {
        return None;
    }

    let cmd = String::from_utf8_lossy(first).to_ascii_uppercase();
    let mut keys = Vec::new();
    let mut db_select = None;
    let mut hello_proto = None;
    let mut pubsub_channel_count = 0usize;
    let mut client_reply_mode = None;

    let arg_str = |idx: usize| -> Option<String> {
        args.get(idx)
            .map(|b| String::from_utf8_lossy(b).into_owned())
    };

    let push_key = |keys: &mut Vec<String>, idx: usize| {
        if keys.len() < MAX_EXTRACTED_KEYS
            && let Some(k) = arg_str(idx)
        {
            keys.push(k);
        }
    };

    let category = match cmd.as_str() {
        // Strings
        "GET" | "SET" | "SETEX" | "PSETEX" | "SETNX" | "GETSET" | "GETDEL" | "GETEX" | "APPEND"
        | "STRLEN" | "INCR" | "DECR" | "INCRBY" | "DECRBY" | "INCRBYFLOAT" | "GETRANGE"
        | "SETRANGE" | "SUBSTR" | "SETBIT" | "GETBIT" | "BITCOUNT" | "BITPOS" | "BITFIELD"
        | "BITFIELD_RO" => {
            push_key(&mut keys, 1);
            CommandCategory::String
        }
        "MGET" => {
            for i in 1..args.len() {
                push_key(&mut keys, i);
            }
            CommandCategory::String
        }
        "MSET" | "MSETNX" => {
            let mut i = 1;
            while i < args.len() {
                push_key(&mut keys, i);
                i += 2;
            }
            CommandCategory::String
        }
        "BITOP" => {
            for i in 2..args.len() {
                push_key(&mut keys, i);
            }
            CommandCategory::String
        }

        // Generic key operations
        "TTL" | "PTTL" | "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" | "EXPIRETIME"
        | "PEXPIRETIME" | "PERSIST" | "TYPE" | "DUMP" | "RESTORE" | "SORT" | "SORT_RO" => {
            push_key(&mut keys, 1);
            CommandCategory::Generic
        }
        "DEL" | "UNLINK" | "EXISTS" | "TOUCH" | "WATCH" => {
            for i in 1..args.len() {
                push_key(&mut keys, i);
            }
            CommandCategory::Generic
        }
        "RENAME" | "RENAMENX" | "COPY" => {
            push_key(&mut keys, 1);
            push_key(&mut keys, 2);
            CommandCategory::Generic
        }
        "OBJECT" => {
            push_key(&mut keys, 2);
            CommandCategory::Generic
        }
        "MEMORY" => {
            if args
                .get(1)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"USAGE"))
            {
                push_key(&mut keys, 2);
            }
            CommandCategory::Server
        }

        // Hashes
        "HGET" | "HSET" | "HMSET" | "HMGET" | "HGETALL" | "HDEL" | "HEXISTS" | "HLEN" | "HKEYS"
        | "HVALS" | "HINCRBY" | "HINCRBYFLOAT" | "HSCAN" | "HSETNX" | "HRANDFIELD" | "HSTRLEN"
        | "HEXPIRE" | "HPEXPIRE" | "HTTL" | "HPTTL" | "HPERSIST" | "HGETDEL" | "HGETEX" => {
            push_key(&mut keys, 1);
            CommandCategory::Hash
        }

        // Lists
        "LPUSH" | "RPUSH" | "LPUSHX" | "RPUSHX" | "LPOP" | "RPOP" | "LRANGE" | "LLEN"
        | "LINDEX" | "LSET" | "LREM" | "LTRIM" | "LINSERT" | "LPOS" => {
            push_key(&mut keys, 1);
            CommandCategory::List
        }
        "LMOVE" | "BLMOVE" | "RPOPLPUSH" | "BRPOPLPUSH" => {
            push_key(&mut keys, 1);
            push_key(&mut keys, 2);
            CommandCategory::List
        }
        "BLPOP" | "BRPOP" => {
            if args.len() > 2 {
                for i in 1..args.len() - 1 {
                    push_key(&mut keys, i);
                }
            }
            CommandCategory::List
        }
        "LMPOP" | "BLMPOP" => {
            let numkeys_idx = if cmd == "BLMPOP" { 2 } else { 1 };
            extract_numkeys(args, numkeys_idx, &mut keys);
            CommandCategory::List
        }

        // Sets
        "SADD" | "SREM" | "SMEMBERS" | "SISMEMBER" | "SMISMEMBER" | "SCARD" | "SPOP"
        | "SRANDMEMBER" | "SSCAN" => {
            push_key(&mut keys, 1);
            CommandCategory::Set
        }
        "SMOVE" => {
            push_key(&mut keys, 1);
            push_key(&mut keys, 2);
            CommandCategory::Set
        }
        "SUNION" | "SINTER" | "SDIFF" | "SUNIONSTORE" | "SINTERSTORE" | "SDIFFSTORE" => {
            for i in 1..args.len() {
                push_key(&mut keys, i);
            }
            CommandCategory::Set
        }
        "SINTERCARD" => {
            extract_numkeys(args, 1, &mut keys);
            CommandCategory::Set
        }

        // Sorted Sets
        "ZADD" | "ZREM" | "ZSCORE" | "ZMSCORE" | "ZRANK" | "ZREVRANK" | "ZCARD" | "ZCOUNT"
        | "ZLEXCOUNT" | "ZRANGE" | "ZREVRANGE" | "ZRANGEBYSCORE" | "ZREVRANGEBYSCORE"
        | "ZRANGEBYLEX" | "ZREVRANGEBYLEX" | "ZREMRANGEBYRANK" | "ZREMRANGEBYSCORE"
        | "ZREMRANGEBYLEX" | "ZINCRBY" | "ZSCAN" | "ZPOPMIN" | "ZPOPMAX" | "ZRANDMEMBER" => {
            push_key(&mut keys, 1);
            CommandCategory::SortedSet
        }
        "ZRANGESTORE" => {
            push_key(&mut keys, 1);
            push_key(&mut keys, 2);
            CommandCategory::SortedSet
        }
        "BZPOPMIN" | "BZPOPMAX" => {
            if args.len() > 2 {
                for i in 1..args.len() - 1 {
                    push_key(&mut keys, i);
                }
            }
            CommandCategory::SortedSet
        }
        "ZUNIONSTORE" | "ZINTERSTORE" | "ZDIFFSTORE" => {
            push_key(&mut keys, 1);
            extract_numkeys(args, 2, &mut keys);
            CommandCategory::SortedSet
        }
        "ZUNION" | "ZINTER" | "ZDIFF" | "ZINTERCARD" | "ZMPOP" => {
            extract_numkeys(args, 1, &mut keys);
            CommandCategory::SortedSet
        }
        "BZMPOP" => {
            extract_numkeys(args, 2, &mut keys);
            CommandCategory::SortedSet
        }

        // Streams
        "XADD" | "XLEN" | "XRANGE" | "XREVRANGE" | "XDEL" | "XTRIM" | "XACK" | "XCLAIM"
        | "XAUTOCLAIM" | "XPENDING" => {
            push_key(&mut keys, 1);
            CommandCategory::Stream
        }
        "XGROUP" | "XINFO" => {
            push_key(&mut keys, 2);
            CommandCategory::Stream
        }
        "XREAD" | "XREADGROUP" => {
            if let Some(streams_idx) = args.iter().position(|a| a.eq_ignore_ascii_case(b"STREAMS"))
            {
                let remaining = args.len().saturating_sub(streams_idx + 1);
                let num_keys = remaining / 2;
                for i in 0..num_keys {
                    push_key(&mut keys, streams_idx + 1 + i);
                }
            }
            CommandCategory::Stream
        }

        // HyperLogLog & Geo
        "PFADD" | "GEOADD" | "GEODIST" | "GEOHASH" | "GEOPOS" | "GEORADIUS" | "GEORADIUS_RO"
        | "GEOSEARCH" => {
            push_key(&mut keys, 1);
            CommandCategory::Other
        }
        "PFCOUNT" | "PFMERGE" => {
            for i in 1..args.len() {
                push_key(&mut keys, i);
            }
            CommandCategory::Other
        }
        "GEOSEARCHSTORE" => {
            push_key(&mut keys, 1);
            push_key(&mut keys, 2);
            CommandCategory::Other
        }

        // Pub/Sub
        "PUBLISH" | "SPUBLISH" => {
            push_key(&mut keys, 1);
            CommandCategory::PubSub
        }
        "SUBSCRIBE" | "PSUBSCRIBE" | "SSUBSCRIBE" | "UNSUBSCRIBE" | "PUNSUBSCRIBE"
        | "SUNSUBSCRIBE" => {
            pubsub_channel_count = args.len().saturating_sub(1);
            for i in 1..args.len() {
                push_key(&mut keys, i);
            }
            CommandCategory::PubSub
        }
        "PUBSUB" => CommandCategory::PubSub,

        // Transactions
        "MULTI" | "EXEC" | "DISCARD" | "UNWATCH" => CommandCategory::Transaction,

        // Scripting
        "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" | "FCALL" | "FCALL_RO" => {
            extract_numkeys(args, 2, &mut keys);
            CommandCategory::Scripting
        }
        "SCRIPT" | "FUNCTION" => CommandCategory::Scripting,

        // Connection / Auth / Protocol
        "SELECT" => {
            if let Some(db_bytes) = args.get(1)
                && let Ok(s) = std::str::from_utf8(db_bytes)
            {
                db_select = s.parse::<u32>().ok();
            }
            CommandCategory::Connection
        }
        "HELLO" => {
            if let Some(ver_bytes) = args.get(1)
                && let Ok(s) = std::str::from_utf8(ver_bytes)
                && let Ok(v) = s.parse::<u8>()
                && (v == 2 || v == 3)
            {
                hello_proto = Some(v);
            }
            CommandCategory::Connection
        }
        "CLIENT" => {
            if args
                .get(1)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"REPLY"))
                && let Some(mode_arg) = args.get(2)
            {
                if mode_arg.eq_ignore_ascii_case(b"ON") {
                    client_reply_mode = Some(ClientReplyMode::On);
                } else if mode_arg.eq_ignore_ascii_case(b"OFF") {
                    client_reply_mode = Some(ClientReplyMode::Off);
                } else if mode_arg.eq_ignore_ascii_case(b"SKIP") {
                    client_reply_mode = Some(ClientReplyMode::Skip);
                }
            }
            CommandCategory::Connection
        }
        "PING" | "ECHO" | "AUTH" | "QUIT" | "RESET" => CommandCategory::Connection,

        // Server
        "INFO" | "CONFIG" | "MONITOR" | "DBSIZE" | "FLUSHDB" | "FLUSHALL" | "SCAN" | "KEYS"
        | "TIME" | "COMMAND" | "CLUSTER" | "ACL" | "SLOWLOG" | "LATENCY" | "BGSAVE"
        | "BGREWRITEAOF" | "LASTSAVE" | "ROLE" | "REPLICAOF" | "SLAVEOF" | "WAIT" | "MODULE" => {
            CommandCategory::Server
        }

        _ => CommandCategory::Other,
    };

    let is_read_lookup = matches!(
        cmd.as_str(),
        "GET" | "HGET" | "GETDEL" | "GETEX" | "GETSET" | "LINDEX" | "ZSCORE"
    );
    let primary_key = keys.first().cloned();
    let pattern = primary_key.as_deref().map(normalize_key_pattern);

    Some(CommandMeta {
        name: cmd,
        primary_key,
        keys,
        pattern,
        category,
        db_select,
        hello_proto,
        pubsub_channel_count,
        is_read_lookup,
        client_reply_mode,
    })
}

/// Returns `true` if `cmd` (case-insensitive) mutates server state or executes arbitrary scripts.
/// Used by `replay --read-only` to safely filter out writes.
pub fn is_mutating_command(cmd: &str) -> bool {
    let upper = cmd.to_ascii_uppercase();
    !matches!(
        upper.as_str(),
        "GET"
            | "MGET"
            | "STRLEN"
            | "GETRANGE"
            | "SUBSTR"
            | "GETBIT"
            | "BITCOUNT"
            | "BITPOS"
            | "BITFIELD_RO"
            | "EXISTS"
            | "TYPE"
            | "TTL"
            | "PTTL"
            | "EXPIRETIME"
            | "PEXPIRETIME"
            | "DUMP"
            | "SORT_RO"
            | "OBJECT"
            | "HGET"
            | "HMGET"
            | "HGETALL"
            | "HEXISTS"
            | "HLEN"
            | "HKEYS"
            | "HVALS"
            | "HSCAN"
            | "HRANDFIELD"
            | "HSTRLEN"
            | "HTTL"
            | "HPTTL"
            | "LRANGE"
            | "LLEN"
            | "LINDEX"
            | "LPOS"
            | "SMEMBERS"
            | "SISMEMBER"
            | "SMISMEMBER"
            | "SCARD"
            | "SRANDMEMBER"
            | "SSCAN"
            | "SUNION"
            | "SINTER"
            | "SDIFF"
            | "SINTERCARD"
            | "ZSCORE"
            | "ZMSCORE"
            | "ZRANK"
            | "ZREVRANK"
            | "ZCARD"
            | "ZCOUNT"
            | "ZLEXCOUNT"
            | "ZRANGE"
            | "ZREVRANGE"
            | "ZRANGEBYSCORE"
            | "ZREVRANGEBYSCORE"
            | "ZRANGEBYLEX"
            | "ZREVRANGEBYLEX"
            | "ZSCAN"
            | "ZRANDMEMBER"
            | "ZUNION"
            | "ZINTER"
            | "ZDIFF"
            | "ZINTERCARD"
            | "XLEN"
            | "XRANGE"
            | "XREVRANGE"
            | "XREAD"
            | "XPENDING"
            | "XINFO"
            | "PFCOUNT"
            | "GEODIST"
            | "GEOHASH"
            | "GEOPOS"
            | "GEORADIUS_RO"
            | "GEOSEARCH"
            | "PING"
            | "ECHO"
            | "SELECT"
            | "HELLO"
            | "AUTH"
            | "INFO"
            | "DBSIZE"
            | "SCAN"
            | "KEYS"
            | "TIME"
            | "COMMAND"
            | "ROLE"
            | "PUBSUB"
            | "SLOWLOG"
            | "LATENCY"
            | "EVAL_RO"
            | "EVALSHA_RO"
            | "FCALL_RO"
    )
}

const REDACTED_BYTES: &[u8] = b"<REDACTED>";

/// Redact credentials and (optionally) data values from a raw RESP command frame.
///
/// Always redacts secrets in `AUTH`, `HELLO ... AUTH`, `ACL SETUSER`, and sensitive `CONFIG SET`
/// parameters. When `redact_values` is true, also replaces payload values in write commands while
/// preserving the command name and keys so recordings remain diagnosable without leaking PII.
pub fn redact_raw_command(raw: &[u8], redact_values: bool) -> Bytes {
    let cfg = ScanConfig::default();
    let mut args: Vec<Bytes> = match parse_frame(raw, true, &cfg) {
        Ok(Some((RespFrame::Array(items), _))) => items
            .into_iter()
            .map(|it| match it {
                RespFrame::BulkString(b) | RespFrame::SimpleString(b) => b,
                RespFrame::Integer(n) => Bytes::from(n.to_string()),
                _ => Bytes::from_static(REDACTED_BYTES),
            })
            .collect(),
        Ok(Some((RespFrame::Inline(parts), _))) => parts,
        _ => extract_command_slices(raw, 64)
            .into_iter()
            .map(Bytes::copy_from_slice)
            .collect(),
    };

    if args.is_empty() {
        return Bytes::copy_from_slice(raw);
    }

    let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let redacted = Bytes::from_static(REDACTED_BYTES);

    // Always redact authentication & secret management commands.
    match cmd.as_str() {
        "AUTH" => {
            for a in args.iter_mut().skip(1) {
                *a = redacted.clone();
            }
        }
        "HELLO" => {
            let mut i = 1;
            while i < args.len() {
                if args[i].eq_ignore_ascii_case(b"AUTH") {
                    if i + 1 < args.len() {
                        args[i + 1] = redacted.clone();
                    }
                    if i + 2 < args.len() {
                        args[i + 2] = redacted.clone();
                    }
                    i += 3;
                } else {
                    i += 1;
                }
            }
        }
        "ACL"
            if args
                .get(1)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"SETUSER")) =>
        {
            for a in args.iter_mut().skip(3) {
                *a = redacted.clone();
            }
        }
        "CONFIG" if args.get(1).is_some_and(|s| s.eq_ignore_ascii_case(b"SET")) => {
            let mut i = 2;
            while i + 1 < args.len() {
                let param = String::from_utf8_lossy(&args[i]).to_ascii_lowercase();
                if param.contains("pass") || param.contains("auth") || param.contains("key") {
                    args[i + 1] = redacted.clone();
                }
                i += 2;
            }
        }
        _ => {}
    }

    if redact_values {
        match cmd.as_str() {
            "SET" | "SETNX" | "GETSET" | "APPEND" | "PUBLISH" | "SPUBLISH" => {
                if args.len() > 2 {
                    args[2] = redacted.clone();
                }
            }
            "SETEX" | "PSETEX" | "SETRANGE" | "LSET" => {
                if args.len() > 3 {
                    args[3] = redacted.clone();
                }
            }
            "MSET" | "MSETNX" => {
                let mut i = 2;
                while i < args.len() {
                    args[i] = redacted.clone();
                    i += 2;
                }
            }
            "HSET" | "HMSET" | "HSETNX" => {
                let mut i = 3;
                while i < args.len() {
                    args[i] = redacted.clone();
                    i += 2;
                }
            }
            "LPUSH" | "RPUSH" | "LPUSHX" | "RPUSHX" | "SADD" => {
                for a in args.iter_mut().skip(2) {
                    *a = redacted.clone();
                }
            }
            "XADD" => {
                // XADD key [NOMKSTREAM] [MAXLEN ...] id field value [field value ...]
                if args.len() > 3 {
                    let mut i = args.len();
                    // Walk from end in (field, value) pairs while >= 4
                    while i >= 5 {
                        args[i - 1] = redacted.clone();
                        i -= 2;
                    }
                }
            }
            _ => {}
        }
    }

    let frame = RespFrame::Array(args.into_iter().map(RespFrame::BulkString).collect());
    let mut out = BytesMut::with_capacity(raw.len());
    frame.encode(&mut out);
    out.freeze()
}

fn extract_numkeys(args: &[&[u8]], numkeys_idx: usize, keys: &mut Vec<String>) {
    let Some(raw_n) = args.get(numkeys_idx) else {
        return;
    };
    let Ok(s) = std::str::from_utf8(raw_n) else {
        return;
    };
    let Ok(n) = s.parse::<usize>() else {
        return;
    };
    let start = numkeys_idx + 1;
    let end = (start + n).min(args.len());
    for arg in &args[start..end] {
        if keys.len() >= MAX_EXTRACTED_KEYS {
            break;
        }
        keys.push(String::from_utf8_lossy(arg).into_owned());
    }
}

/// Normalize a high-cardinality Redis key into a stable key pattern.
///
/// Examples:
/// - `user:10293:cart` -> `user:{id}:cart`
/// - `session:550e8400-e29b-41d4-a716-446655440000:meta` -> `session:{uuid}:meta`
/// - `token:a1b2c3d4e5f67890` -> `token:{hex}`
/// - `order:2026-12-24:9981` -> `order:{date}:{id}`
/// - `rate:192.168.1.42` -> `rate:{ip}`
pub fn normalize_key_pattern(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    let mut seg_start = 0usize;

    for (idx, ch) in key.char_indices() {
        if matches!(ch, ':' | '/' | '{' | '}' | '|' | ' ') {
            if seg_start < idx {
                out.push_str(normalize_segment(&key[seg_start..idx]));
            }
            out.push(ch);
            seg_start = idx + ch.len_utf8();
        }
    }

    if seg_start < key.len() {
        out.push_str(normalize_segment(&key[seg_start..]));
    }

    out
}

fn normalize_segment(seg: &str) -> &str {
    if seg.is_empty() {
        return seg;
    }
    if is_uuid(seg) {
        return "{uuid}";
    }
    if is_date(seg) {
        return "{date}";
    }
    if is_ipv4(seg) {
        return "{ip}";
    }
    if is_integer(seg) {
        return "{id}";
    }
    if is_hex_token(seg) {
        return "{hex}";
    }
    if is_high_entropy_token(seg) {
        return "{token}";
    }
    seg
}

fn is_integer(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

fn is_uuid(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 36 {
        return false;
    }
    for (i, &c) in b.iter().enumerate() {
        if matches!(i, 8 | 13 | 18 | 23) {
            if c != b'-' {
                return false;
            }
        } else if !c.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

fn is_date(s: &str) -> bool {
    let b = s.as_bytes();
    // YYYY-MM-DD
    if b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit)
    {
        return true;
    }
    // YYYYMMDD (reasonable year range 1970..=2099)
    if b.len() == 8 && b.iter().all(u8::is_ascii_digit) {
        let year: u32 = s[0..4].parse().unwrap_or(0);
        let month: u32 = s[4..6].parse().unwrap_or(0);
        let day: u32 = s[6..8].parse().unwrap_or(0);
        return (1970..=2099).contains(&year)
            && (1..=12).contains(&month)
            && (1..=31).contains(&day);
    }
    false
}

fn is_ipv4(s: &str) -> bool {
    let mut parts = s.split('.');
    let mut count = 0;
    for part in &mut parts {
        if part.is_empty() || part.len() > 3 || part.parse::<u8>().is_err() {
            return false;
        }
        count += 1;
    }
    count == 4
}

fn is_hex_token(s: &str) -> bool {
    if s.len() < 8 {
        return false;
    }
    if !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    // Require at least one digit and one alpha hex char for shorter tokens (8..16)
    // so normal English words like "deadbeef" (len 8, alpha only) aren't false-positived.
    let has_digit = s.bytes().any(|b| b.is_ascii_digit());
    let has_alpha = s.bytes().any(|b| b.is_ascii_alphabetic());
    (has_digit && has_alpha) || (s.len() >= 16 && has_digit)
}

fn is_high_entropy_token(s: &str) -> bool {
    if s.len() < 20 {
        return false;
    }
    if !s
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'='))
    {
        return false;
    }
    let digits = s.bytes().filter(u8::is_ascii_digit).count();
    let alphas = s.bytes().filter(u8::is_ascii_alphabetic).count();
    digits >= 3 && alphas >= 3
}
