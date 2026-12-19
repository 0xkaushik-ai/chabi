//! Command implementations for the Redis server.

pub mod bitmap;
pub mod connection;
pub mod docs;
pub mod hash;
pub mod hyperloglog;
pub mod key;
pub mod list;
pub mod pubsub;
pub mod server;
pub mod set;
pub mod sorted_set;
pub mod spec;
pub mod string;

use crate::resp::RespValue;
use crate::Result;
use async_trait::async_trait;

#[async_trait]
pub trait CommandHandler: Send + Sync {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue>;
}

pub const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// Raw bytes of a bulk-string argument.
pub fn arg_bytes(val: &RespValue) -> Option<Vec<u8>> {
    match val {
        RespValue::BulkString(Some(bytes)) => Some(bytes.clone()),
        _ => None,
    }
}

/// Argument as text, for option names and numbers. Not for keys or values.
pub fn arg_str(val: &RespValue) -> Option<String> {
    match val {
        RespValue::BulkString(Some(bytes)) => Some(String::from_utf8_lossy(bytes).into_owned()),
        _ => None,
    }
}

pub fn parse_i64(bytes: &[u8]) -> Option<i64> {
    std::str::from_utf8(bytes).ok()?.parse::<i64>().ok()
}

pub fn parse_f64(bytes: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(bytes).ok()?;
    let v = match s.to_ascii_lowercase().as_str() {
        "inf" | "+inf" => f64::INFINITY,
        "-inf" => f64::NEG_INFINITY,
        _ => s.parse::<f64>().ok()?,
    };
    if v.is_nan() {
        None
    } else {
        Some(v)
    }
}

pub fn bulk(bytes: Vec<u8>) -> RespValue {
    RespValue::BulkString(Some(bytes))
}

/// Redis-style glob matching (`*`, `?`, `[...]`, `[^...]`, `\x`) on raw bytes.
pub fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0, 0);
    let mut backtrack: Option<(usize, usize)> = None;
    while t < text.len() {
        if p < pattern.len() {
            if pattern[p] == b'*' {
                backtrack = Some((p, t));
                p += 1;
                continue;
            }
            if let Some(next) = glob_step(pattern, p, text[t]) {
                p = next;
                t += 1;
                continue;
            }
        }
        match backtrack {
            Some((sp, st)) => {
                p = sp + 1;
                t = st + 1;
                backtrack = Some((sp, st + 1));
            }
            None => return false,
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}

fn glob_step(pattern: &[u8], p: usize, c: u8) -> Option<usize> {
    match pattern[p] {
        b'?' => Some(p + 1),
        b'\\' if p + 1 < pattern.len() => (pattern[p + 1] == c).then_some(p + 2),
        b'[' => {
            let mut i = p + 1;
            let negate = i < pattern.len() && pattern[i] == b'^';
            if negate {
                i += 1;
            }
            let mut matched = false;
            while i < pattern.len() && pattern[i] != b']' {
                if pattern[i] == b'\\' && i + 1 < pattern.len() {
                    matched |= pattern[i + 1] == c;
                    i += 2;
                } else if i + 2 < pattern.len() && pattern[i + 1] == b'-' && pattern[i + 2] != b']'
                {
                    let (lo, hi) = if pattern[i] <= pattern[i + 2] {
                        (pattern[i], pattern[i + 2])
                    } else {
                        (pattern[i + 2], pattern[i])
                    };
                    matched |= c >= lo && c <= hi;
                    i += 3;
                } else {
                    matched |= pattern[i] == c;
                    i += 1;
                }
            }
            let next = if i < pattern.len() { i + 1 } else { i };
            (matched != negate).then_some(next)
        }
        other => (other == c).then_some(p + 1),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_glob_match() {
        assert!(glob_match(b"*", b""));
        assert!(glob_match(b"*", b"anything"));
        assert!(glob_match(b"h?llo", b"hello"));
        assert!(!glob_match(b"h?llo", b"hllo"));
        assert!(glob_match(b"h*llo", b"heeeello"));
        assert!(glob_match(b"h[ae]llo", b"hallo"));
        assert!(!glob_match(b"h[ae]llo", b"hillo"));
        assert!(glob_match(b"h[^e]llo", b"hallo"));
        assert!(!glob_match(b"h[^e]llo", b"hello"));
        assert!(glob_match(b"h[a-c]llo", b"hbllo"));
        assert!(glob_match(b"h\\*llo", b"h*llo"));
        assert!(!glob_match(b"h\\*llo", b"hello"));
        assert!(glob_match(b"user:*:name", b"user:42:name"));
        assert!(!glob_match(b"user:*:name", b"user:42:age"));
        assert!(glob_match(b"\xff*", b"\xff\x00\x01"));
    }

    #[test]
    fn test_glob_match_no_blowup() {
        let text = vec![b'a'; 200];
        assert!(!glob_match(b"*a*a*a*a*a*a*a*a*a*a*b", &text));
    }

    #[test]
    fn test_parse_numbers() {
        assert_eq!(parse_i64(b"-12"), Some(-12));
        assert_eq!(parse_i64(b"1x"), None);
        assert_eq!(parse_i64(b"\xff"), None);
        assert_eq!(parse_f64(b"1.5"), Some(1.5));
        assert_eq!(parse_f64(b"-inf"), Some(f64::NEG_INFINITY));
        assert_eq!(parse_f64(b"nan"), None);
    }
}
