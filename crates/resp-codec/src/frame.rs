use bytes::{BufMut, Bytes, BytesMut};

use crate::error::CodecError;

/// Safety limits for frame scanning and parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanConfig {
    /// Maximum aggregate nesting depth (arrays, maps, sets, pushes, attributes).
    pub max_depth: usize,
    /// Maximum total bytes allowed in a single RESP frame.
    pub max_frame_size: usize,
}

impl Default for ScanConfig {
    fn default() -> Self {
        Self {
            max_depth: 64,
            max_frame_size: 64 * 1024 * 1024, // 64 MiB
        }
    }
}

/// Discriminant of a RESP2/RESP3 frame without allocating or decoding its payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    SimpleString,
    SimpleError,
    Integer,
    BulkString,
    Null,
    Array,
    Boolean,
    Double,
    BigNumber,
    BlobError,
    VerbatimString,
    Map,
    Set,
    Attribute,
    Push,
    Inline,
}

/// Zero-copy boundary metadata returned by [`scan_frame`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSpan {
    /// Exact byte length of the frame from offset 0 in the scanned buffer.
    pub len: usize,
    /// Top-level RESP frame kind.
    pub kind: FrameKind,
    /// True for RESP2 `-` simple errors and RESP3 `!` blob errors.
    pub is_error: bool,
    /// True for RESP3 `>` push frames.
    pub is_push: bool,
    /// True for RESP2 `$-1` / `*-1` and RESP3 `_` null frames.
    pub is_null: bool,
}

/// Outcome of an incremental [`scan_frame`] attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanStatus {
    /// A complete frame was found in `buf[..span.len]`.
    Complete(FrameSpan),
    /// More bytes are needed from the TCP stream before the frame is complete.
    NeedMore,
}

/// Owned RESP2/RESP3 value representation for full parsing and encoding.
#[derive(Debug, Clone, PartialEq)]
pub enum RespFrame {
    SimpleString(Bytes),
    SimpleError(Bytes),
    Integer(i64),
    BulkString(Bytes),
    Null,
    Array(Vec<RespFrame>),
    Boolean(bool),
    Double(f64),
    BigNumber(Bytes),
    BlobError(Bytes),
    VerbatimString { encoding: [u8; 3], data: Bytes },
    Map(Vec<(RespFrame, RespFrame)>),
    Set(Vec<RespFrame>),
    Attribute(Vec<(RespFrame, RespFrame)>),
    Push(Vec<RespFrame>),
    Inline(Vec<Bytes>),
}

impl RespFrame {
    /// Encode a RESP frame into `dst`.
    pub fn encode(&self, dst: &mut BytesMut) {
        match self {
            RespFrame::SimpleString(s) => {
                dst.put_u8(b'+');
                dst.extend_from_slice(s);
                dst.extend_from_slice(b"\r\n");
            }
            RespFrame::SimpleError(e) => {
                dst.put_u8(b'-');
                dst.extend_from_slice(e);
                dst.extend_from_slice(b"\r\n");
            }
            RespFrame::Integer(n) => {
                dst.put_u8(b':');
                dst.extend_from_slice(n.to_string().as_bytes());
                dst.extend_from_slice(b"\r\n");
            }
            RespFrame::BulkString(b) => {
                dst.put_u8(b'$');
                dst.extend_from_slice(b.len().to_string().as_bytes());
                dst.extend_from_slice(b"\r\n");
                dst.extend_from_slice(b);
                dst.extend_from_slice(b"\r\n");
            }
            RespFrame::Null => {
                dst.extend_from_slice(b"$-1\r\n");
            }
            RespFrame::Array(items) => {
                dst.put_u8(b'*');
                dst.extend_from_slice(items.len().to_string().as_bytes());
                dst.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(dst);
                }
            }
            RespFrame::Boolean(b) => {
                dst.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" });
            }
            RespFrame::Double(v) => {
                dst.put_u8(b',');
                if v.is_nan() {
                    dst.extend_from_slice(b"nan");
                } else if *v == f64::INFINITY {
                    dst.extend_from_slice(b"inf");
                } else if *v == f64::NEG_INFINITY {
                    dst.extend_from_slice(b"-inf");
                } else {
                    dst.extend_from_slice(v.to_string().as_bytes());
                }
                dst.extend_from_slice(b"\r\n");
            }
            RespFrame::BigNumber(n) => {
                dst.put_u8(b'(');
                dst.extend_from_slice(n);
                dst.extend_from_slice(b"\r\n");
            }
            RespFrame::BlobError(e) => {
                dst.put_u8(b'!');
                dst.extend_from_slice(e.len().to_string().as_bytes());
                dst.extend_from_slice(b"\r\n");
                dst.extend_from_slice(e);
                dst.extend_from_slice(b"\r\n");
            }
            RespFrame::VerbatimString { encoding, data } => {
                dst.put_u8(b'=');
                dst.extend_from_slice((data.len() + 4).to_string().as_bytes());
                dst.extend_from_slice(b"\r\n");
                dst.extend_from_slice(encoding);
                dst.put_u8(b':');
                dst.extend_from_slice(data);
                dst.extend_from_slice(b"\r\n");
            }
            RespFrame::Map(pairs) => {
                dst.put_u8(b'%');
                dst.extend_from_slice(pairs.len().to_string().as_bytes());
                dst.extend_from_slice(b"\r\n");
                for (k, v) in pairs {
                    k.encode(dst);
                    v.encode(dst);
                }
            }
            RespFrame::Set(items) => {
                dst.put_u8(b'~');
                dst.extend_from_slice(items.len().to_string().as_bytes());
                dst.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(dst);
                }
            }
            RespFrame::Attribute(pairs) => {
                dst.put_u8(b'|');
                dst.extend_from_slice(pairs.len().to_string().as_bytes());
                dst.extend_from_slice(b"\r\n");
                for (k, v) in pairs {
                    k.encode(dst);
                    v.encode(dst);
                }
            }
            RespFrame::Push(items) => {
                dst.put_u8(b'>');
                dst.extend_from_slice(items.len().to_string().as_bytes());
                dst.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(dst);
                }
            }
            RespFrame::Inline(args) => {
                for (i, arg) in args.iter().enumerate() {
                    if i > 0 {
                        dst.put_u8(b' ');
                    }
                    dst.extend_from_slice(arg);
                }
                dst.extend_from_slice(b"\r\n");
            }
        }
    }

    /// Encode this frame using RESP3 null (`_\r\n`) when `resp3` is true.
    pub fn encode_with_version(&self, dst: &mut BytesMut, resp3: bool) {
        if resp3 && matches!(self, RespFrame::Null) {
            dst.extend_from_slice(b"_\r\n");
        } else {
            self.encode(dst);
        }
    }
}

/// Zero-allocation incremental RESP2/RESP3 frame boundary scanner.
///
/// Returns `Ok(ScanStatus::Complete(span))` when `buf[..span.len]` holds one complete
/// frame, `Ok(ScanStatus::NeedMore)` if more bytes are needed, or `Err(CodecError)` on
/// malformed protocol input or exceeded safety limits.
pub fn scan_frame(
    buf: &[u8],
    allow_inline: bool,
    config: &ScanConfig,
) -> Result<ScanStatus, CodecError> {
    if buf.is_empty() {
        return Ok(ScanStatus::NeedMore);
    }

    let mut pos = 0usize;
    match scan_at(buf, &mut pos, 0, allow_inline, config)? {
        Some(kind) => Ok(ScanStatus::Complete(FrameSpan {
            len: pos,
            kind,
            is_error: matches!(kind, FrameKind::SimpleError | FrameKind::BlobError),
            is_push: matches!(kind, FrameKind::Push),
            is_null: matches!(kind, FrameKind::Null),
        })),
        None => Ok(ScanStatus::NeedMore),
    }
}

/// Find `\r\n` starting at `start`, returning the index of `\r`.
#[inline]
fn find_crlf(buf: &[u8], start: usize, max_end: usize) -> Result<Option<usize>, CodecError> {
    let limit = buf.len().min(max_end);
    let mut i = start;
    while i + 1 < limit {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            return Ok(Some(i));
        }
        i += 1;
    }
    if buf.len() > max_end {
        return Err(CodecError::MaxFrameSizeExceeded {
            limit: max_end,
            actual: buf.len(),
        });
    }
    Ok(None)
}

#[inline]
fn parse_i64(bytes: &[u8]) -> Result<i64, CodecError> {
    let s = std::str::from_utf8(bytes).map_err(|_| CodecError::InvalidUtf8)?;
    s.parse::<i64>()
        .map_err(|_| CodecError::InvalidInteger(s.to_owned()))
}

#[inline]
fn is_resp_prefix(b: u8) -> bool {
    matches!(
        b,
        b'+' | b'-'
            | b':'
            | b'$'
            | b'*'
            | b'_'
            | b'#'
            | b','
            | b'('
            | b'!'
            | b'='
            | b'%'
            | b'~'
            | b'|'
            | b'>'
    )
}

fn scan_at(
    buf: &[u8],
    pos: &mut usize,
    depth: usize,
    allow_inline: bool,
    config: &ScanConfig,
) -> Result<Option<FrameKind>, CodecError> {
    if depth > config.max_depth {
        return Err(CodecError::MaxDepthExceeded(config.max_depth));
    }
    if *pos >= buf.len() {
        return Ok(None);
    }
    if *pos > config.max_frame_size {
        return Err(CodecError::MaxFrameSizeExceeded {
            limit: config.max_frame_size,
            actual: *pos,
        });
    }

    let prefix = buf[*pos];
    if !is_resp_prefix(prefix) {
        if allow_inline && depth == 0 {
            let Some(end) = find_crlf(buf, *pos, config.max_frame_size)? else {
                return Ok(None);
            };
            // Validate balanced quotes on inline command line.
            validate_inline_line(&buf[*pos..end])?;
            *pos = end + 2;
            return Ok(Some(FrameKind::Inline));
        }
        return Err(CodecError::InvalidPrefix(prefix));
    }

    let line_start = *pos + 1;
    let Some(line_end) = find_crlf(buf, line_start, config.max_frame_size)? else {
        return Ok(None);
    };
    let line = &buf[line_start..line_end];
    let after_line = line_end + 2;

    match prefix {
        b'+' => {
            *pos = after_line;
            Ok(Some(FrameKind::SimpleString))
        }
        b'-' => {
            *pos = after_line;
            Ok(Some(FrameKind::SimpleError))
        }
        b':' => {
            let _ = parse_i64(line)?;
            *pos = after_line;
            Ok(Some(FrameKind::Integer))
        }
        b'_' => {
            if !line.is_empty() {
                return Err(CodecError::Protocol(
                    "RESP3 null must be empty before CRLF".into(),
                ));
            }
            *pos = after_line;
            Ok(Some(FrameKind::Null))
        }
        b'#' => {
            if line != b"t" && line != b"f" {
                let s = String::from_utf8_lossy(line).into_owned();
                return Err(CodecError::InvalidBoolean(s));
            }
            *pos = after_line;
            Ok(Some(FrameKind::Boolean))
        }
        b',' => {
            parse_resp3_double(line)?;
            *pos = after_line;
            Ok(Some(FrameKind::Double))
        }
        b'(' => {
            validate_big_number(line)?;
            *pos = after_line;
            Ok(Some(FrameKind::BigNumber))
        }
        b'$' | b'!' | b'=' => {
            // RESP3 streamed string: `$?\r\n;len\r\n<bytes>\r\n...;0\r\n`
            if prefix == b'$' && line == b"?" {
                let mut cur = after_line;
                loop {
                    if cur >= buf.len() {
                        return Ok(None);
                    }
                    if buf[cur] != b';' {
                        return Err(CodecError::Protocol(
                            "expected ';' chunk prefix in RESP3 streamed string".into(),
                        ));
                    }
                    let Some(chunk_le) = find_crlf(buf, cur + 1, config.max_frame_size)? else {
                        return Ok(None);
                    };
                    let chunk_len = parse_i64(&buf[cur + 1..chunk_le])?;
                    if chunk_len < 0 {
                        return Err(CodecError::InvalidLength(chunk_len));
                    }
                    let chunk_len = usize::try_from(chunk_len)
                        .map_err(|_| CodecError::InvalidLength(chunk_len))?;
                    let after_hdr = chunk_le + 2;
                    if chunk_len == 0 {
                        *pos = after_hdr;
                        return Ok(Some(FrameKind::BulkString));
                    }
                    let chunk_end = after_hdr
                        .checked_add(chunk_len)
                        .and_then(|v| v.checked_add(2))
                        .ok_or(CodecError::MaxFrameSizeExceeded {
                            limit: config.max_frame_size,
                            actual: usize::MAX,
                        })?;
                    if chunk_end > config.max_frame_size {
                        return Err(CodecError::MaxFrameSizeExceeded {
                            limit: config.max_frame_size,
                            actual: chunk_end,
                        });
                    }
                    if buf.len() < chunk_end {
                        return Ok(None);
                    }
                    if &buf[after_hdr + chunk_len..chunk_end] != b"\r\n" {
                        return Err(CodecError::MissingCrlf);
                    }
                    cur = chunk_end;
                }
            }

            let len = parse_i64(line)?;
            if len == -1 && prefix == b'$' {
                *pos = after_line;
                return Ok(Some(FrameKind::Null));
            }
            if len < 0 {
                return Err(CodecError::InvalidLength(len));
            }
            let len = usize::try_from(len).map_err(|_| CodecError::InvalidLength(len))?;
            if prefix == b'=' && len < 4 {
                return Err(CodecError::InvalidVerbatim);
            }
            let frame_end = after_line
                .checked_add(len)
                .and_then(|v| v.checked_add(2))
                .ok_or(CodecError::MaxFrameSizeExceeded {
                    limit: config.max_frame_size,
                    actual: usize::MAX,
                })?;
            if frame_end > config.max_frame_size {
                return Err(CodecError::MaxFrameSizeExceeded {
                    limit: config.max_frame_size,
                    actual: frame_end,
                });
            }
            if buf.len() < frame_end {
                return Ok(None);
            }
            if &buf[after_line + len..frame_end] != b"\r\n" {
                return Err(CodecError::MissingCrlf);
            }
            if prefix == b'=' && buf[after_line + 3] != b':' {
                return Err(CodecError::InvalidVerbatim);
            }
            *pos = frame_end;
            let kind = match prefix {
                b'$' => FrameKind::BulkString,
                b'!' => FrameKind::BlobError,
                _ => FrameKind::VerbatimString,
            };
            Ok(Some(kind))
        }
        b'*' | b'~' | b'>' | b'%' | b'|' => {
            let is_pair_aggregate = matches!(prefix, b'%' | b'|');
            let kind = match prefix {
                b'*' => FrameKind::Array,
                b'~' => FrameKind::Set,
                b'>' => FrameKind::Push,
                b'%' => FrameKind::Map,
                _ => FrameKind::Attribute,
            };

            // RESP3 streamed aggregates: `*?\r\n ... .\r\n`, `%?\r\n ... .\r\n`, `~?\r\n ... .\r\n`
            if line == b"?" {
                let mut cur = after_line;
                loop {
                    if cur >= buf.len() {
                        return Ok(None);
                    }
                    if buf[cur] == b'.' {
                        if cur + 2 >= buf.len() {
                            return Ok(None);
                        }
                        if &buf[cur..cur + 3] != b".\r\n" {
                            return Err(CodecError::Protocol(
                                "invalid RESP3 stream terminator".into(),
                            ));
                        }
                        *pos = cur + 3;
                        return Ok(Some(kind));
                    }
                    match scan_at(buf, &mut cur, depth + 1, false, config)? {
                        Some(_) => {}
                        None => return Ok(None),
                    }
                    if is_pair_aggregate {
                        match scan_at(buf, &mut cur, depth + 1, false, config)? {
                            Some(_) => {}
                            None => return Ok(None),
                        }
                    }
                }
            }

            let count = parse_i64(line)?;
            if count == -1 && prefix == b'*' {
                *pos = after_line;
                return Ok(Some(FrameKind::Null));
            }
            if count < 0 {
                return Err(CodecError::InvalidLength(count));
            }
            let count = usize::try_from(count).map_err(|_| CodecError::InvalidLength(count))?;
            let total_elements = if is_pair_aggregate {
                count
                    .checked_mul(2)
                    .ok_or(CodecError::MaxFrameSizeExceeded {
                        limit: config.max_frame_size,
                        actual: usize::MAX,
                    })?
            } else {
                count
            };
            // Each nested element takes at least 3 bytes (e.g. `_\r\n`).
            let min_required = after_line.saturating_add(total_elements.saturating_mul(3));
            if min_required > config.max_frame_size {
                return Err(CodecError::MaxFrameSizeExceeded {
                    limit: config.max_frame_size,
                    actual: min_required,
                });
            }

            let mut cur = after_line;
            for _ in 0..total_elements {
                match scan_at(buf, &mut cur, depth + 1, false, config)? {
                    Some(_) => {}
                    None => return Ok(None),
                }
            }
            *pos = cur;
            Ok(Some(kind))
        }
        _ => unreachable!(),
    }
}

fn parse_resp3_double(line: &[u8]) -> Result<f64, CodecError> {
    let s = std::str::from_utf8(line).map_err(|_| CodecError::InvalidUtf8)?;
    match s {
        "inf" | "+inf" => Ok(f64::INFINITY),
        "-inf" => Ok(f64::NEG_INFINITY),
        "nan" | "-nan" | "+nan" => Ok(f64::NAN),
        _ => s
            .parse::<f64>()
            .map_err(|_| CodecError::InvalidDouble(s.to_owned())),
    }
}

fn validate_big_number(line: &[u8]) -> Result<(), CodecError> {
    if line.is_empty() {
        return Err(CodecError::InvalidInteger(String::new()));
    }
    let digits = if line[0] == b'+' || line[0] == b'-' {
        &line[1..]
    } else {
        line
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        let s = String::from_utf8_lossy(line).into_owned();
        return Err(CodecError::InvalidInteger(s));
    }
    Ok(())
}

fn validate_inline_line(line: &[u8]) -> Result<(), CodecError> {
    let mut quote: Option<u8> = None;
    let mut escaped = false;
    for &b in line {
        if escaped {
            escaped = false;
            continue;
        }
        match quote {
            Some(q) => {
                if b == b'\\' && q == b'"' {
                    escaped = true;
                } else if b == q {
                    quote = None;
                }
            }
            None => {
                if b == b'"' || b == b'\'' {
                    quote = Some(b);
                }
            }
        }
    }
    if quote.is_some() || escaped {
        return Err(CodecError::InvalidInline("unbalanced quotes".into()));
    }
    Ok(())
}

/// Parse one complete RESP2/RESP3 frame from `buf`, returning `(frame, bytes_consumed)`.
pub fn parse_frame(
    buf: &[u8],
    allow_inline: bool,
    config: &ScanConfig,
) -> Result<Option<(RespFrame, usize)>, CodecError> {
    match scan_frame(buf, allow_inline, config)? {
        ScanStatus::NeedMore => Ok(None),
        ScanStatus::Complete(span) => {
            let mut pos = 0usize;
            let frame = decode_at(&buf[..span.len], &mut pos, allow_inline)?;
            Ok(Some((frame, span.len)))
        }
    }
}

fn decode_at(buf: &[u8], pos: &mut usize, allow_inline: bool) -> Result<RespFrame, CodecError> {
    let prefix = buf[*pos];
    if !is_resp_prefix(prefix) {
        if allow_inline {
            let end = find_crlf_unchecked(buf, *pos);
            let args = parse_inline_args(&buf[*pos..end])?;
            *pos = end + 2;
            return Ok(RespFrame::Inline(args));
        }
        return Err(CodecError::InvalidPrefix(prefix));
    }

    let line_start = *pos + 1;
    let line_end = find_crlf_unchecked(buf, line_start);
    let line = &buf[line_start..line_end];
    let after_line = line_end + 2;

    match prefix {
        b'+' => {
            *pos = after_line;
            Ok(RespFrame::SimpleString(Bytes::copy_from_slice(line)))
        }
        b'-' => {
            *pos = after_line;
            Ok(RespFrame::SimpleError(Bytes::copy_from_slice(line)))
        }
        b':' => {
            let n = parse_i64(line)?;
            *pos = after_line;
            Ok(RespFrame::Integer(n))
        }
        b'_' => {
            *pos = after_line;
            Ok(RespFrame::Null)
        }
        b'#' => {
            *pos = after_line;
            Ok(RespFrame::Boolean(line == b"t"))
        }
        b',' => {
            let v = parse_resp3_double(line)?;
            *pos = after_line;
            Ok(RespFrame::Double(v))
        }
        b'(' => {
            *pos = after_line;
            Ok(RespFrame::BigNumber(Bytes::copy_from_slice(line)))
        }
        b'$' => {
            if line == b"?" {
                let mut cur = after_line;
                let mut joined = BytesMut::new();
                loop {
                    let chunk_le = find_crlf_unchecked(buf, cur + 1);
                    let chunk_len = parse_i64(&buf[cur + 1..chunk_le])? as usize;
                    let after_hdr = chunk_le + 2;
                    if chunk_len == 0 {
                        *pos = after_hdr;
                        return Ok(RespFrame::BulkString(joined.freeze()));
                    }
                    joined.extend_from_slice(&buf[after_hdr..after_hdr + chunk_len]);
                    cur = after_hdr + chunk_len + 2;
                }
            }
            let len = parse_i64(line)?;
            if len == -1 {
                *pos = after_line;
                return Ok(RespFrame::Null);
            }
            let len = len as usize;
            let data = Bytes::copy_from_slice(&buf[after_line..after_line + len]);
            *pos = after_line + len + 2;
            Ok(RespFrame::BulkString(data))
        }
        b'!' => {
            let len = parse_i64(line)? as usize;
            let data = Bytes::copy_from_slice(&buf[after_line..after_line + len]);
            *pos = after_line + len + 2;
            Ok(RespFrame::BlobError(data))
        }
        b'=' => {
            let len = parse_i64(line)? as usize;
            let slice = &buf[after_line..after_line + len];
            let encoding = [slice[0], slice[1], slice[2]];
            let data = Bytes::copy_from_slice(&slice[4..]);
            *pos = after_line + len + 2;
            Ok(RespFrame::VerbatimString { encoding, data })
        }
        b'*' => {
            if line == b"?" {
                *pos = after_line;
                let mut items = Vec::new();
                while *pos < buf.len() && buf[*pos] != b'.' {
                    items.push(decode_at(buf, pos, false)?);
                }
                *pos += 3; // .\r\n
                return Ok(RespFrame::Array(items));
            }
            let count = parse_i64(line)?;
            if count == -1 {
                *pos = after_line;
                return Ok(RespFrame::Null);
            }
            let count = count as usize;
            *pos = after_line;
            let mut items = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                items.push(decode_at(buf, pos, false)?);
            }
            Ok(RespFrame::Array(items))
        }
        b'~' | b'>' => {
            let mut items = Vec::new();
            if line == b"?" {
                *pos = after_line;
                while *pos < buf.len() && buf[*pos] != b'.' {
                    items.push(decode_at(buf, pos, false)?);
                }
                *pos += 3;
            } else {
                let count = parse_i64(line)? as usize;
                *pos = after_line;
                items.reserve(count.min(1024));
                for _ in 0..count {
                    items.push(decode_at(buf, pos, false)?);
                }
            }
            if prefix == b'~' {
                Ok(RespFrame::Set(items))
            } else {
                Ok(RespFrame::Push(items))
            }
        }
        b'%' | b'|' => {
            let mut pairs = Vec::new();
            if line == b"?" {
                *pos = after_line;
                while *pos < buf.len() && buf[*pos] != b'.' {
                    let k = decode_at(buf, pos, false)?;
                    let v = decode_at(buf, pos, false)?;
                    pairs.push((k, v));
                }
                *pos += 3;
            } else {
                let count = parse_i64(line)? as usize;
                *pos = after_line;
                pairs.reserve(count.min(1024));
                for _ in 0..count {
                    let k = decode_at(buf, pos, false)?;
                    let v = decode_at(buf, pos, false)?;
                    pairs.push((k, v));
                }
            }
            if prefix == b'%' {
                Ok(RespFrame::Map(pairs))
            } else {
                Ok(RespFrame::Attribute(pairs))
            }
        }
        _ => unreachable!(),
    }
}

#[inline]
fn find_crlf_unchecked(buf: &[u8], start: usize) -> usize {
    let mut i = start;
    while i + 1 < buf.len() {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            return i;
        }
        i += 1;
    }
    buf.len()
}

/// Split an inline command line into owned argument byte chunks.
pub fn parse_inline_args(line: &[u8]) -> Result<Vec<Bytes>, CodecError> {
    let mut args = Vec::new();
    let mut i = 0;
    while i < line.len() {
        while i < line.len() && (line[i] == b' ' || line[i] == b'\t') {
            i += 1;
        }
        if i >= line.len() {
            break;
        }
        let mut cur = Vec::new();
        if line[i] == b'"' || line[i] == b'\'' {
            let q = line[i];
            i += 1;
            while i < line.len() && line[i] != q {
                if q == b'"' && line[i] == b'\\' && i + 1 < line.len() {
                    i += 1;
                    let ch = match line[i] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        other => other,
                    };
                    cur.push(ch);
                } else {
                    cur.push(line[i]);
                }
                i += 1;
            }
            if i >= line.len() {
                return Err(CodecError::InvalidInline("unterminated quote".into()));
            }
            i += 1; // closing quote
        } else {
            while i < line.len() && line[i] != b' ' && line[i] != b'\t' {
                cur.push(line[i]);
                i += 1;
            }
        }
        args.push(Bytes::from(cur));
    }
    Ok(args)
}

/// Zero-copy extraction of command arguments from a scanned RESP command frame.
///
/// Works for standard RESP `*N\r\n$len\r\n...` command arrays as well as unquoted
/// inline commands (`PING\r\n`, `SET a b\r\n`). Limits extracted arguments to `max_args`
/// so huge `MSET`/`RPUSH` commands stay O(1) in proxy telemetry extraction.
pub fn extract_command_slices(raw: &[u8], max_args: usize) -> Vec<&[u8]> {
    let mut out = Vec::with_capacity(max_args.min(8));
    if raw.is_empty() {
        return out;
    }

    if raw[0] == b'*' {
        let end = find_crlf_unchecked(raw, 1);
        let Ok(count) = parse_i64(&raw[1..end]) else {
            return out;
        };
        if count <= 0 {
            return out;
        }
        let take = (count as usize).min(max_args);
        let mut pos = end + 2;
        for _ in 0..take {
            if pos >= raw.len() {
                break;
            }
            match raw[pos] {
                b'$' => {
                    let le = find_crlf_unchecked(raw, pos + 1);
                    let Ok(len) = parse_i64(&raw[pos + 1..le]) else {
                        break;
                    };
                    if len < 0 {
                        pos = le + 2;
                        out.push(&[]);
                        continue;
                    }
                    let len = len as usize;
                    let data_start = le + 2;
                    let data_end = data_start + len;
                    if data_end + 2 > raw.len() {
                        break;
                    }
                    out.push(&raw[data_start..data_end]);
                    pos = data_end + 2;
                }
                b'+' | b':' => {
                    let le = find_crlf_unchecked(raw, pos + 1);
                    out.push(&raw[pos + 1..le]);
                    pos = le + 2;
                }
                _ => break,
            }
        }
        return out;
    }

    // Inline command zero-copy split for unquoted tokens (strips trailing CRLF).
    let line = raw.strip_suffix(b"\r\n").unwrap_or(raw);
    let mut i = 0;
    while i < line.len() && out.len() < max_args {
        while i < line.len() && (line[i] == b' ' || line[i] == b'\t') {
            i += 1;
        }
        if i >= line.len() {
            break;
        }
        if line[i] == b'"' || line[i] == b'\'' {
            let q = line[i];
            i += 1;
            let start = i;
            while i < line.len() && line[i] != q {
                if q == b'"' && line[i] == b'\\' && i + 1 < line.len() {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            out.push(&line[start..i]);
            if i < line.len() {
                i += 1;
            }
        } else {
            let start = i;
            while i < line.len() && line[i] != b' ' && line[i] != b'\t' {
                i += 1;
            }
            out.push(&line[start..i]);
        }
    }
    out
}

/// Extract the leading Redis error code token (e.g. `"ERR"`, `"WRONGTYPE"`, `"MOVED"`, `"ASK"`,
/// `"OOM"`, `"NOSCRIPT"`, `"NOPERM"`) from a RESP2 `-` simple error or RESP3 `!` blob error frame.
pub fn extract_error_kind(raw: &[u8]) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    let body = match raw[0] {
        b'-' => {
            let end = find_crlf_unchecked(raw, 1);
            &raw[1..end]
        }
        b'!' => {
            let le = find_crlf_unchecked(raw, 1);
            let len = parse_i64(&raw[1..le]).ok()?;
            if len <= 0 {
                return Some("ERR".to_owned());
            }
            let start = le + 2;
            let end = (start + len as usize).min(raw.len());
            &raw[start..end]
        }
        _ => return None,
    };
    let s = std::str::from_utf8(body).ok()?.trim();
    let token = s
        .split(|c: char| c.is_ascii_whitespace() || c == ':')
        .next()
        .unwrap_or("ERR");
    if token.is_empty() {
        Some("ERR".to_owned())
    } else {
        Some(
            token
                .chars()
                .take(32)
                .collect::<String>()
                .to_ascii_uppercase(),
        )
    }
}

/// Inspect the leading string element and optional 3rd integer element of a RESP array or push frame
/// without allocating (used by the Pub/Sub and RESP3 Push state machine).
pub fn inspect_array_header(raw: &[u8]) -> Option<(&[u8], Option<i64>)> {
    if raw.is_empty() || (raw[0] != b'*' && raw[0] != b'>') {
        return None;
    }
    let end = find_crlf_unchecked(raw, 1);
    let count = parse_i64(&raw[1..end]).ok()?;
    if count <= 0 {
        return None;
    }
    let mut pos = end + 2;
    let first = read_string_slice(raw, &mut pos)?;
    if count < 3 {
        return Some((first, None));
    }
    // Skip 2nd element (channel/pattern)
    skip_simple_or_bulk(raw, &mut pos)?;
    // Read 3rd element if integer
    let third = if pos < raw.len() && raw[pos] == b':' {
        let le = find_crlf_unchecked(raw, pos + 1);
        parse_i64(&raw[pos + 1..le]).ok()
    } else {
        None
    };
    Some((first, third))
}

fn read_string_slice<'a>(raw: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    if *pos >= raw.len() {
        return None;
    }
    match raw[*pos] {
        b'$' => {
            let le = find_crlf_unchecked(raw, *pos + 1);
            let len = parse_i64(&raw[*pos + 1..le]).ok()?;
            if len < 0 {
                *pos = le + 2;
                return None;
            }
            let start = le + 2;
            let end = start + len as usize;
            if end + 2 > raw.len() {
                return None;
            }
            *pos = end + 2;
            Some(&raw[start..end])
        }
        b'+' => {
            let le = find_crlf_unchecked(raw, *pos + 1);
            let s = &raw[*pos + 1..le];
            *pos = le + 2;
            Some(s)
        }
        _ => None,
    }
}

fn skip_simple_or_bulk(raw: &[u8], pos: &mut usize) -> Option<()> {
    if *pos >= raw.len() {
        return None;
    }
    match raw[*pos] {
        b'$' => {
            let le = find_crlf_unchecked(raw, *pos + 1);
            let len = parse_i64(&raw[*pos + 1..le]).ok()?;
            if len < 0 {
                *pos = le + 2;
            } else {
                let end = le + 2 + len as usize + 2;
                if end > raw.len() {
                    return None;
                }
                *pos = end;
            }
            Some(())
        }
        b'+' | b'-' | b':' | b'_' | b'#' | b',' | b'(' => {
            let le = find_crlf_unchecked(raw, *pos + 1);
            *pos = le + 2;
            Some(())
        }
        _ => None,
    }
}
