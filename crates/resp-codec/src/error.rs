use thiserror::Error;

/// Errors returned by the Sans-IO RESP2/RESP3 scanner and parser.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CodecError {
    #[error("invalid RESP type prefix byte: 0x{0:02x}")]
    InvalidPrefix(u8),

    #[error("invalid integer value: {0}")]
    InvalidInteger(String),

    #[error("invalid negative length: {0}")]
    InvalidLength(i64),

    #[error("invalid RESP3 boolean value: {0}")]
    InvalidBoolean(String),

    #[error("invalid RESP3 double value: {0}")]
    InvalidDouble(String),

    #[error("invalid RESP3 verbatim string format")]
    InvalidVerbatim,

    #[error("invalid inline command: {0}")]
    InvalidInline(String),

    #[error("missing CRLF terminator")]
    MissingCrlf,

    #[error("maximum nesting depth {0} exceeded")]
    MaxDepthExceeded(usize),

    #[error("maximum frame size {limit} bytes exceeded (required at least {actual} bytes)")]
    MaxFrameSizeExceeded { limit: usize, actual: usize },

    #[error("UTF-8 decoding error")]
    InvalidUtf8,

    #[error("protocol error: {0}")]
    Protocol(String),
}
