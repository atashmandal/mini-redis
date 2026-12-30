//! The Redis wire protocol: parsing requests and encoding replies.

use std::{error::Error, fmt, ops::Range};

use bytes::{Bytes, BytesMut};

/// The longest header or inline command accepted, in bytes. Same limit as Redis.
const MAX_LINE: usize = 64 * 1024;
/// The most arguments accepted in one request. Same limit as Redis.
const MAX_ARGS: usize = 1024 * 1024;
/// The largest single argument accepted, in bytes. Same limit as Redis.
const MAX_BULK: usize = 512 * 1024 * 1024;

/// A request that breaks the protocol. The connection cannot recover from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolError {
    /// A header or inline command is longer than the limit.
    LineTooLong,
    /// The argument count is not a number or is too large.
    InvalidArgCount,
    /// An argument did not start with `$`.
    ExpectedBulk,
    /// An argument length is not a number, is negative or is too large.
    InvalidBulkLength,
    /// An argument was not followed by `\r\n`.
    MissingTerminator,
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::LineTooLong => "too big inline request",
            Self::InvalidArgCount => "invalid multibulk length",
            Self::ExpectedBulk => "expected '$'",
            Self::InvalidBulkLength => "invalid bulk length",
            Self::MissingTerminator => "expected CRLF after argument",
        })
    }
}

impl Error for ProtocolError {}

/// Takes one complete request off the front of `buf`.
///
/// Returns `Ok(None)`, leaving `buf` untouched, when more bytes are needed.
/// An empty list means a blank request, which the caller should ignore.
///
/// # Errors
///
/// Returns a [`ProtocolError`] if the bytes can never become a valid request.
pub fn parse_request(buf: &mut BytesMut) -> Result<Option<Vec<Bytes>>, ProtocolError> {
    let mut cursor = Cursor { buf, pos: 0 };
    let Some(ranges) = (match cursor.buf.first() {
        None => return Ok(None),
        Some(b'*') => cursor.array()?,
        Some(_) => cursor.inline()?,
    }) else {
        return Ok(None);
    };

    // The request is complete, so take its bytes and share them without copying.
    let len = cursor.pos;
    let request = buf.split_to(len).freeze();
    Ok(Some(ranges.into_iter().map(|r| request.slice(r)).collect()))
}

/// Reads through a buffer without consuming it.
///
/// Methods return `Ok(None)` when they run out of bytes.
struct Cursor<'buf> {
    buf: &'buf [u8],
    pos: usize,
}

impl Cursor<'_> {
    /// Parses `*<count>\r\n` followed by that many arguments.
    fn array(&mut self) -> Result<Option<Vec<Range<usize>>>, ProtocolError> {
        let Some(header) = self.line()? else {
            return Ok(None);
        };
        let count = self.number(header).ok_or(ProtocolError::InvalidArgCount)?;
        // Redis treats zero and negative counts as a blank request.
        let count = usize::try_from(count).unwrap_or(0);
        if count > MAX_ARGS {
            return Err(ProtocolError::InvalidArgCount);
        }

        // Grows as arguments arrive: the client's count is not trusted for allocation.
        let mut args = Vec::new();
        for _ in 0..count {
            let Some(arg) = self.bulk()? else {
                return Ok(None);
            };
            args.push(arg);
        }
        Ok(Some(args))
    }

    /// Parses `$<length>\r\n<data>\r\n`.
    fn bulk(&mut self) -> Result<Option<Range<usize>>, ProtocolError> {
        match self.buf.get(self.pos) {
            None => return Ok(None),
            Some(b'$') => {}
            Some(_) => return Err(ProtocolError::ExpectedBulk),
        }
        let Some(header) = self.line()? else {
            return Ok(None);
        };
        let len = self
            .number(header)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n <= MAX_BULK)
            .ok_or(ProtocolError::InvalidBulkLength)?;

        let data = self.pos..self.pos + len;
        let Some(terminator) = self.buf.get(data.end..data.end + 2) else {
            return Ok(None);
        };
        if terminator != b"\r\n" {
            return Err(ProtocolError::MissingTerminator);
        }
        self.pos = data.end + 2;
        Ok(Some(data))
    }

    /// Parses a plain line such as `PING hello`, split on whitespace.
    fn inline(&mut self) -> Result<Option<Vec<Range<usize>>>, ProtocolError> {
        let Some(line) = self.line()? else {
            return Ok(None);
        };
        let mut args = Vec::new();
        let mut start = line.start;
        for word in self.buf[line].split(u8::is_ascii_whitespace) {
            if !word.is_empty() {
                args.push(start..start + word.len());
            }
            start += word.len() + 1;
        }
        Ok(Some(args))
    }

    /// Reads up to the next `\n` and returns the line without its `\r\n` or `\n`.
    fn line(&mut self) -> Result<Option<Range<usize>>, ProtocolError> {
        let rest = &self.buf[self.pos..];
        let Some(len) = rest.iter().take(MAX_LINE).position(|&b| b == b'\n') else {
            return if rest.len() >= MAX_LINE {
                Err(ProtocolError::LineTooLong)
            } else {
                Ok(None)
            };
        };
        let start = self.pos;
        self.pos += len + 1;
        let end = start + len - usize::from(rest[..len].ends_with(b"\r"));
        Ok(Some(start..end))
    }

    /// Reads the number in a header, skipping its leading type byte.
    fn number(&self, header: Range<usize>) -> Option<i64> {
        let digits = &self.buf[header.start + 1..header.end];
        std::str::from_utf8(digits).ok()?.parse().ok()
    }
}

/// A reply to send to the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// A short status such as `PONG`.
    Simple(&'static str),
    /// Binary-safe data.
    Bulk(Bytes),
    /// A missing value.
    Null,
    /// A missing list, used when a wait times out.
    NullArray,
    /// A whole number.
    Integer(i64),
    /// A list of replies.
    Array(Vec<Reply>),
    /// An error message, starting with a code such as `ERR`.
    Error(String),
}

impl Reply {
    /// Appends the encoded reply to `out`.
    pub fn encode(&self, out: &mut BytesMut) {
        match self {
            Self::Simple(text) => put_line(out, b'+', text),
            Self::Bulk(data) => {
                put_line(out, b'$', &data.len().to_string());
                out.extend_from_slice(data);
                out.extend_from_slice(b"\r\n");
            }
            Self::Null => out.extend_from_slice(b"$-1\r\n"),
            Self::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Self::Integer(n) => put_line(out, b':', &n.to_string()),
            Self::Array(items) => {
                put_line(out, b'*', &items.len().to_string());
                for item in items {
                    item.encode(out);
                }
            }
            // A line break inside the text would let a client forge extra replies.
            Self::Error(text) => put_line(out, b'-', &text.replace(['\r', '\n'], " ")),
        }
    }
}

/// Encodes a request, in the form that [`parse_request`] reads.
#[must_use]
pub fn encode_request(args: &[&[u8]]) -> BytesMut {
    let mut out = BytesMut::new();
    put_line(&mut out, b'*', &args.len().to_string());
    for arg in args {
        put_line(&mut out, b'$', &arg.len().to_string());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn put_line(out: &mut BytesMut, kind: u8, text: &str) {
    out.extend_from_slice(&[kind]);
    out.extend_from_slice(text.as_bytes());
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(input: &[u8]) -> Result<Option<Vec<Bytes>>, ProtocolError> {
        parse_request(&mut BytesMut::from(input))
    }

    fn args(list: &[&'static str]) -> Option<Vec<Bytes>> {
        Some(
            list.iter()
                .map(|s| Bytes::from_static(s.as_bytes()))
                .collect(),
        )
    }

    fn encoded(reply: &Reply) -> BytesMut {
        let mut out = BytesMut::new();
        reply.encode(&mut out);
        out
    }

    #[test]
    fn parses_an_array_request() {
        assert_eq!(
            parse(b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n"),
            Ok(args(&["ECHO", "hi"]))
        );
    }

    #[test]
    fn every_partial_request_waits_and_keeps_its_bytes() {
        let full = b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n";
        for end in 0..full.len() {
            let mut buf = BytesMut::from(&full[..end]);
            assert_eq!(parse_request(&mut buf), Ok(None), "cut at byte {end}");
            assert_eq!(&buf[..], &full[..end], "cut at byte {end}");
        }
    }

    #[test]
    fn takes_pipelined_requests_one_at_a_time() {
        let mut buf = BytesMut::from(&b"*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$1\r\nx\r\n"[..]);
        assert_eq!(parse_request(&mut buf), Ok(args(&["PING"])));
        assert_eq!(parse_request(&mut buf), Ok(args(&["ECHO", "x"])));
        assert_eq!(parse_request(&mut buf), Ok(None));
        assert!(buf.is_empty());
    }

    #[test]
    fn argument_may_contain_line_breaks_and_be_empty() {
        assert_eq!(
            parse(b"*3\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n$0\r\n\r\n"),
            Ok(args(&["ECHO", "a\r\nb", ""]))
        );
    }

    #[test]
    fn parses_an_inline_request() {
        assert_eq!(parse(b"ECHO  hi\r\n"), Ok(args(&["ECHO", "hi"])));
        assert_eq!(parse(b"PING\n"), Ok(args(&["PING"])));
    }

    #[test]
    fn blank_requests_are_empty() {
        for input in [&b"\r\n"[..], b"*0\r\n", b"*-1\r\n"] {
            assert_eq!(parse(input), Ok(Some(vec![])), "input {input:?}");
        }
    }

    #[test]
    fn rejects_malformed_requests() {
        let cases: [(&[u8], ProtocolError); 7] = [
            (b"*x\r\n", ProtocolError::InvalidArgCount),
            (b"*1048577\r\n", ProtocolError::InvalidArgCount),
            (b"*1\r\n:4\r\n", ProtocolError::ExpectedBulk),
            (b"*1\r\n$-1\r\n", ProtocolError::InvalidBulkLength),
            (b"*1\r\n$536870913\r\n", ProtocolError::InvalidBulkLength),
            (
                b"*1\r\n$99999999999999999999\r\n",
                ProtocolError::InvalidBulkLength,
            ),
            (b"*1\r\n$4\r\nPINGxx", ProtocolError::MissingTerminator),
        ];
        for (input, want) in cases {
            assert_eq!(parse(input), Err(want), "input {input:?}");
        }
    }

    #[test]
    fn rejects_an_endless_line() {
        assert_eq!(
            parse(&[b'a'; 64 * 1024 + 1]),
            Err(ProtocolError::LineTooLong)
        );
    }

    #[test]
    fn encodes_replies() {
        assert_eq!(&encoded(&Reply::Simple("PONG"))[..], b"+PONG\r\n");
        assert_eq!(
            &encoded(&Reply::Bulk(Bytes::from_static(b"a\r\nb")))[..],
            b"$4\r\na\r\nb\r\n"
        );
        assert_eq!(
            &encoded(&Reply::Error("ERR no".to_owned()))[..],
            b"-ERR no\r\n"
        );
    }

    #[test]
    fn error_text_cannot_inject_a_second_reply() {
        let reply = Reply::Error("ERR bad\r\n+OK".to_owned());
        assert_eq!(&encoded(&reply)[..], b"-ERR bad  +OK\r\n");
    }
}
