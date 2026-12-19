//! RESP (Redis Serialization Protocol) implementation

use bytes::{Buf, BufMut, BytesMut};
use std::fmt::{self, Display, Formatter};
use thiserror::Error;
use tokio_util::codec::{Decoder, Encoder};

#[derive(Error, Debug)]
pub enum RespError {
    #[error("Invalid RESP data format")]
    InvalidFormat,
    #[error("Incomplete RESP data")]
    Incomplete,
    #[error("Integer parse error")]
    IntegerParseError,
    #[error("UTF-8 encoding error")]
    Utf8Error(#[from] std::string::FromUtf8Error),
    #[error("I/O error")]
    IoError(#[from] std::io::Error),
}

#[derive(Debug, Clone, PartialEq)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<Vec<u8>>),
    Array(Option<Vec<RespValue>>),
}

impl RespValue {
    pub fn parse(input: &[u8]) -> Result<RespValue, RespError> {
        let mut buf = BytesMut::from(input);
        let mut parser = RespParser::new();
        match parser.decode(&mut buf)? {
            Some(value) => Ok(value),
            None => Err(RespError::Incomplete),
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut buf = BytesMut::new();
        let _ = RespParser::new().encode(self.clone(), &mut buf);
        buf.to_vec()
    }
}

impl Display for RespValue {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            RespValue::SimpleString(s) => write!(f, "+{}\r\n", s),
            RespValue::Error(msg) => write!(f, "-{}\r\n", msg),
            RespValue::Integer(n) => write!(f, ":{}\r\n", n),
            RespValue::BulkString(data) => match data {
                Some(bytes) => {
                    let s = String::from_utf8_lossy(bytes);
                    write!(f, "${}\r\n{}\r\n", bytes.len(), s)
                }
                None => write!(f, "$-1\r\n"),
            },
            RespValue::Array(items) => match items {
                Some(array) => {
                    write!(f, "*{}\r\n", array.len())?;
                    for item in array {
                        write!(f, "{}", item)?;
                    }
                    Ok(())
                }
                None => write!(f, "*-1\r\n"),
            },
        }
    }
}

pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024;
pub const MAX_ARRAY_LEN: usize = i32::MAX as usize;
pub const MAX_LINE_LEN: usize = 64 * 1024;
const MAX_DEPTH: usize = 32;
const PREALLOC_LIMIT: usize = 1024;

#[derive(Default)]
pub struct RespParser;

impl RespParser {
    pub fn new() -> Self {
        RespParser
    }
}

fn find_line(buf: &[u8], pos: usize) -> Result<Option<usize>, RespError> {
    match buf[pos..].iter().position(|b| *b == b'\r') {
        Some(off) => {
            let cr = pos + off;
            if cr + 1 >= buf.len() {
                Ok(None)
            } else if buf[cr + 1] != b'\n' {
                Err(RespError::InvalidFormat)
            } else {
                Ok(Some(cr))
            }
        }
        None if buf.len() - pos > MAX_LINE_LEN => Err(RespError::InvalidFormat),
        None => Ok(None),
    }
}

fn parse_len(line: &[u8]) -> Result<i64, RespError> {
    std::str::from_utf8(line)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(RespError::InvalidFormat)
}

/// Returns the end offset of the frame starting at `pos`, or None if more data is needed.
fn scan_frame(buf: &[u8], pos: usize, depth: usize) -> Result<Option<usize>, RespError> {
    if pos >= buf.len() {
        return Ok(None);
    }
    if depth > MAX_DEPTH {
        return Err(RespError::InvalidFormat);
    }
    let cr = match find_line(buf, pos + 1)? {
        Some(cr) => cr,
        None => return Ok(None),
    };
    let after_line = cr + 2;
    match buf[pos] {
        b'+' | b'-' => Ok(Some(after_line)),
        b':' => {
            std::str::from_utf8(&buf[pos + 1..cr])
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or(RespError::IntegerParseError)?;
            Ok(Some(after_line))
        }
        b'$' => match parse_len(&buf[pos + 1..cr])? {
            -1 => Ok(Some(after_line)),
            n if n >= 0 && (n as usize) <= MAX_BULK_LEN => {
                let end = after_line + n as usize + 2;
                if buf.len() < end {
                    Ok(None)
                } else if &buf[end - 2..end] != b"\r\n" {
                    Err(RespError::InvalidFormat)
                } else {
                    Ok(Some(end))
                }
            }
            _ => Err(RespError::InvalidFormat),
        },
        b'*' => match parse_len(&buf[pos + 1..cr])? {
            -1 => Ok(Some(after_line)),
            n if n >= 0 && (n as usize) <= MAX_ARRAY_LEN => {
                let mut cursor = after_line;
                for _ in 0..n {
                    match scan_frame(buf, cursor, depth + 1)? {
                        Some(next) => cursor = next,
                        None => return Ok(None),
                    }
                }
                Ok(Some(cursor))
            }
            _ => Err(RespError::InvalidFormat),
        },
        _ => Err(RespError::InvalidFormat),
    }
}

/// Parses a frame already validated by `scan_frame`.
fn read_frame(buf: &[u8], pos: usize) -> (RespValue, usize) {
    let cr = pos + 1 + buf[pos + 1..].iter().position(|b| *b == b'\r').unwrap();
    let line = &buf[pos + 1..cr];
    let after_line = cr + 2;
    match buf[pos] {
        b'+' => (
            RespValue::SimpleString(String::from_utf8_lossy(line).into_owned()),
            after_line,
        ),
        b'-' => (
            RespValue::Error(String::from_utf8_lossy(line).into_owned()),
            after_line,
        ),
        b':' => (
            RespValue::Integer(parse_len(line).unwrap_or_default()),
            after_line,
        ),
        b'$' => match parse_len(line).unwrap_or(-1) {
            -1 => (RespValue::BulkString(None), after_line),
            n => {
                let end = after_line + n as usize;
                (
                    RespValue::BulkString(Some(buf[after_line..end].to_vec())),
                    end + 2,
                )
            }
        },
        _ => match parse_len(line).unwrap_or(-1) {
            -1 => (RespValue::Array(None), after_line),
            n => {
                let n = n as usize;
                let mut items = Vec::with_capacity(n.min(PREALLOC_LIMIT));
                let mut cursor = after_line;
                for _ in 0..n {
                    let (item, next) = read_frame(buf, cursor);
                    items.push(item);
                    cursor = next;
                }
                (RespValue::Array(Some(items)), cursor)
            }
        },
    }
}

impl Decoder for RespParser {
    type Item = RespValue;
    type Error = RespError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if buf.is_empty() {
            return Ok(None);
        }
        let end = match scan_frame(buf, 0, 0)? {
            Some(end) => end,
            None => return Ok(None),
        };
        let (value, consumed) = read_frame(buf, 0);
        debug_assert_eq!(consumed, end);
        buf.advance(end);
        Ok(Some(value))
    }
}

impl Encoder<RespValue> for RespParser {
    type Error = RespError;

    fn encode(&mut self, item: RespValue, dst: &mut BytesMut) -> Result<(), Self::Error> {
        match item {
            RespValue::SimpleString(s) => {
                dst.put_u8(b'+');
                dst.put_slice(s.as_bytes());
                dst.put_slice(b"\r\n");
            }
            RespValue::Error(msg) => {
                dst.put_u8(b'-');
                dst.put_slice(msg.as_bytes());
                dst.put_slice(b"\r\n");
            }
            RespValue::Integer(n) => {
                dst.put_u8(b':');
                dst.put_slice(n.to_string().as_bytes());
                dst.put_slice(b"\r\n");
            }
            RespValue::BulkString(data) => {
                dst.put_u8(b'$');
                match data {
                    Some(bytes) => {
                        dst.put_slice(bytes.len().to_string().as_bytes());
                        dst.put_slice(b"\r\n");
                        dst.put_slice(&bytes);
                        dst.put_slice(b"\r\n");
                    }
                    None => {
                        dst.put_slice(b"-1\r\n");
                    }
                }
            }
            RespValue::Array(items) => {
                dst.put_u8(b'*');
                match items {
                    Some(array) => {
                        dst.put_slice(array.len().to_string().as_bytes());
                        dst.put_slice(b"\r\n");
                        for item in array {
                            self.encode(item, dst)?;
                        }
                    }
                    None => {
                        dst.put_slice(b"-1\r\n");
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;

    #[test]
    fn test_parse_simple_string() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("+OK\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::SimpleString("OK".to_string())));
    }

    #[test]
    fn test_parse_error() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("-Error message\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::Error("Error message".to_string())));
    }

    #[test]
    fn test_parse_integer() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from(":1000\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::Integer(1000)));
    }

    #[test]
    fn test_parse_bulk_string() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("$5\r\nhello\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::BulkString(Some(b"hello".to_vec()))));
    }

    #[test]
    fn test_parse_null_bulk_string() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("$-1\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::BulkString(None)));
    }

    #[test]
    fn test_parse_array() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("*2\r\n$5\r\nhello\r\n$5\r\nworld\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(
            result,
            Some(RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"hello".to_vec())),
                RespValue::BulkString(Some(b"world".to_vec())),
            ])))
        );
    }

    #[test]
    fn test_parse_null_array() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("*-1\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::Array(None)));
    }

    #[test]
    fn test_encode_simple_string() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::new();
        parser
            .encode(RespValue::SimpleString("OK".to_string()), &mut buf)
            .unwrap();
        assert_eq!(&buf[..], b"+OK\r\n");
    }

    #[test]
    fn test_encode_error() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::new();
        parser
            .encode(RespValue::Error("ERR something".to_string()), &mut buf)
            .unwrap();
        assert_eq!(&buf[..], b"-ERR something\r\n");
    }

    #[test]
    fn test_encode_integer() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::new();
        parser.encode(RespValue::Integer(42), &mut buf).unwrap();
        assert_eq!(&buf[..], b":42\r\n");
    }

    #[test]
    fn test_encode_bulk_string() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::new();
        parser
            .encode(RespValue::BulkString(Some(b"hello".to_vec())), &mut buf)
            .unwrap();
        assert_eq!(&buf[..], b"$5\r\nhello\r\n");
    }

    #[test]
    fn test_encode_null_bulk_string() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::new();
        parser
            .encode(RespValue::BulkString(None), &mut buf)
            .unwrap();
        assert_eq!(&buf[..], b"$-1\r\n");
    }

    #[test]
    fn test_encode_array() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::new();
        parser
            .encode(
                RespValue::Array(Some(vec![RespValue::Integer(1), RespValue::Integer(2)])),
                &mut buf,
            )
            .unwrap();
        assert_eq!(&buf[..], b"*2\r\n:1\r\n:2\r\n");
    }

    #[test]
    fn test_encode_null_array() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::new();
        parser.encode(RespValue::Array(None), &mut buf).unwrap();
        assert_eq!(&buf[..], b"*-1\r\n");
    }

    #[test]
    fn test_serialize_display() {
        let val = RespValue::SimpleString("OK".to_string());
        assert_eq!(val.serialize(), b"+OK\r\n");
        let val = RespValue::Integer(100);
        assert_eq!(val.serialize(), b":100\r\n");
    }

    #[test]
    fn test_parse_static_method() {
        let val = RespValue::parse(b"+OK\r\n").unwrap();
        assert_eq!(val, RespValue::SimpleString("OK".to_string()));
    }

    #[test]
    fn test_parse_incomplete() {
        let result = RespValue::parse(b"+OK");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_empty() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::new();
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_invalid_format() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("!invalid\r\n".as_bytes());
        let result = parser.decode(&mut buf);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_negative_integer() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from(":-100\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::Integer(-100)));
    }

    #[test]
    fn test_encode_nested_array() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::new();
        parser
            .encode(
                RespValue::Array(Some(vec![
                    RespValue::Array(Some(vec![RespValue::Integer(1)])),
                    RespValue::BulkString(Some(b"hi".to_vec())),
                ])),
                &mut buf,
            )
            .unwrap();
        assert_eq!(&buf[..], b"*2\r\n*1\r\n:1\r\n$2\r\nhi\r\n");
    }

    #[test]
    fn test_parse_invalid_bulk_string_length() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("$-2\r\n".as_bytes());
        let result = parser.decode(&mut buf);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_invalid_integer() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from(":abc\r\n".as_bytes());
        let result = parser.decode(&mut buf);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_invalid_array_length() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("*-2\r\n".as_bytes());
        let result = parser.decode(&mut buf);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_incomplete_bulk_data() {
        let mut parser = RespParser::new();
        // Bulk string says length 10 but only has 3 bytes of data
        let mut buf = BytesMut::from("$10\r\nabc\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_incomplete_array() {
        let mut parser = RespParser::new();
        // Array says 3 elements but only has 1
        let mut buf = BytesMut::from("*3\r\n:1\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_incomplete_simple_string() {
        let mut parser = RespParser::new();
        // No \r\n terminator
        let mut buf = BytesMut::from("+OK".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_incomplete_error() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("-ERR".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_incomplete_integer() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from(":100".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_incomplete_bulk_length() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("$5".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_serialize_bulk_string() {
        let val = RespValue::BulkString(Some(b"hello".to_vec()));
        assert_eq!(val.serialize(), b"$5\r\nhello\r\n");
    }

    #[test]
    fn test_serialize_null_bulk_string() {
        let val = RespValue::BulkString(None);
        assert_eq!(val.serialize(), b"$-1\r\n");
    }

    #[test]
    fn test_serialize_array() {
        let val = RespValue::Array(Some(vec![RespValue::Integer(1), RespValue::Integer(2)]));
        assert_eq!(val.serialize(), b"*2\r\n:1\r\n:2\r\n");
    }

    #[test]
    fn test_serialize_null_array() {
        let val = RespValue::Array(None);
        assert_eq!(val.serialize(), b"*-1\r\n");
    }

    #[test]
    fn test_serialize_error() {
        let val = RespValue::Error("ERR test".to_string());
        assert_eq!(val.serialize(), b"-ERR test\r\n");
    }

    #[test]
    fn test_parse_zero_length_bulk_string() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("$0\r\n\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::BulkString(Some(vec![]))));
    }

    #[test]
    fn test_parse_empty_array() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("*0\r\n".as_bytes());
        let result = parser.decode(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::Array(Some(vec![]))));
    }

    #[test]
    fn test_huge_array_header_does_not_allocate() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("*2147483647\r\n".as_bytes());
        assert_eq!(parser.decode(&mut buf).unwrap(), None);
        assert_eq!(buf.len(), 13);
    }

    #[test]
    fn test_array_length_over_limit() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("*4294967295\r\n".as_bytes());
        assert!(parser.decode(&mut buf).is_err());
    }

    #[test]
    fn test_bulk_length_over_limit() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("$536870913\r\n".as_bytes());
        assert!(parser.decode(&mut buf).is_err());
    }

    #[test]
    fn test_line_without_crlf_over_limit() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from(&b"+"[..]);
        buf.extend_from_slice(&vec![b'a'; MAX_LINE_LEN + 1]);
        assert!(parser.decode(&mut buf).is_err());
    }

    #[test]
    fn test_nesting_too_deep() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("*1\r\n".repeat(100).as_bytes());
        assert!(parser.decode(&mut buf).is_err());
    }

    #[test]
    fn test_bulk_missing_trailing_crlf() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("$3\r\nabcXY".as_bytes());
        assert!(parser.decode(&mut buf).is_err());
    }

    #[test]
    fn test_frame_split_across_reads() {
        let mut parser = RespParser::new();
        let frame = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
        let mut buf = BytesMut::new();
        for (i, b) in frame.iter().enumerate() {
            buf.extend_from_slice(&[*b]);
            let res = parser.decode(&mut buf).unwrap();
            if i + 1 < frame.len() {
                assert_eq!(res, None);
            } else {
                assert_eq!(
                    res,
                    Some(RespValue::Array(Some(vec![
                        RespValue::BulkString(Some(b"GET".to_vec())),
                        RespValue::BulkString(Some(b"key".to_vec())),
                    ])))
                );
            }
        }
        assert!(buf.is_empty());
    }

    #[test]
    fn test_pipelined_frames() {
        let mut parser = RespParser::new();
        let mut buf = BytesMut::from("+OK\r\n:5\r\n$1\r\nx\r\n".as_bytes());
        assert_eq!(
            parser.decode(&mut buf).unwrap(),
            Some(RespValue::SimpleString("OK".into()))
        );
        assert_eq!(
            parser.decode(&mut buf).unwrap(),
            Some(RespValue::Integer(5))
        );
        assert_eq!(
            parser.decode(&mut buf).unwrap(),
            Some(RespValue::BulkString(Some(b"x".to_vec())))
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn test_serialize_binary_bulk_string() {
        let v = RespValue::BulkString(Some(vec![0xff, 0xfe]));
        assert_eq!(v.serialize(), b"$2\r\n\xff\xfe\r\n".to_vec());
    }
}
