use resp_codec::command::extract_command_meta_from_slices;

use crate::metrics::TelemetryEvent;

/// Parse a single `redis-cli MONITOR` log line into a [`TelemetryEvent`].
///
/// Expected format:
/// `1700000000.123456 [0 127.0.0.1:54321] "GET" "user:10293:cart"`
pub fn parse_monitor_line(line: &str) -> Option<TelemetryEvent> {
    let line = line.trim();
    if line.is_empty() || line == "OK" {
        return None;
    }

    let first_space = line.find(' ')?;
    let ts_str = &line[..first_space];
    let timestamp_us = parse_monitor_timestamp_us(ts_str)?;

    let rest = line[first_space + 1..].trim_start();
    if !rest.starts_with('[') {
        return None;
    }

    // Handle optional IPv6 brackets inside `[0 [::1]:54321]`
    let bracket_end = find_header_bracket_end(rest)?;
    let header = &rest[1..bracket_end];
    let db: u32 = header
        .split_whitespace()
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    let args_part = rest[bracket_end + 1..].trim_start();
    let parsed_args = parse_quoted_args(args_part);
    if parsed_args.is_empty() {
        return None;
    }

    let req_bytes: usize = parsed_args.iter().map(Vec::len).sum();
    let slices: Vec<&[u8]> = parsed_args.iter().map(Vec::as_slice).collect();
    let meta = extract_command_meta_from_slices(&slices)?;

    Some(TelemetryEvent {
        timestamp_us,
        client_id: 0,
        db,
        cmd: meta.name,
        key: meta.primary_key,
        pattern: meta.pattern,
        req_bytes,
        resp_bytes: 0,
        latency_us: 0,
        is_error: false,
        error_kind: None,
        cache_hit: None,
    })
}

fn parse_monitor_timestamp_us(s: &str) -> Option<u64> {
    if let Some((secs, frac)) = s.split_once('.') {
        let secs: u64 = secs.parse().ok()?;
        let mut frac_us: u64 = 0;
        let mut mult = 100_000u64;
        for b in frac.bytes().take(6) {
            if !b.is_ascii_digit() {
                return None;
            }
            frac_us += u64::from(b - b'0') * mult;
            mult /= 10;
        }
        Some(secs.saturating_mul(1_000_000).saturating_add(frac_us))
    } else {
        let secs: u64 = s.parse().ok()?;
        Some(secs.saturating_mul(1_000_000))
    }
}

fn find_header_bracket_end(s: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (i, ch) in s.char_indices() {
        match ch {
            '[' => depth += 1,
            ']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

fn parse_quoted_args(s: &str) -> Vec<Vec<u8>> {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;

    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        if bytes[i] == b'"' {
            i += 1;
            let mut arg = Vec::new();
            while i < bytes.len() && bytes[i] != b'"' {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    i += 1;
                    match bytes[i] {
                        b'n' => arg.push(b'\n'),
                        b'r' => arg.push(b'\r'),
                        b't' => arg.push(b'\t'),
                        b'\\' => arg.push(b'\\'),
                        b'"' => arg.push(b'"'),
                        b'x' if i + 2 < bytes.len() => {
                            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3])
                                && let Ok(val) = u8::from_str_radix(hex_str, 16)
                            {
                                arg.push(val);
                                i += 2;
                            }
                        }
                        other => arg.push(other),
                    }
                } else {
                    arg.push(bytes[i]);
                }
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'"' {
                i += 1;
            }
            out.push(arg);
        } else {
            let start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            out.push(bytes[start..i].to_vec());
        }
    }

    out
}
