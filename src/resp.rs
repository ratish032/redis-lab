//! RESP2: the text protocol that Redis clients and servers speak.
//!
//! Every message starts with one marker byte that says what kind it is,
//! and every line ends with "\r\n":
//!
//!   +OK\r\n                   simple string
//!   -ERR oops\r\n             error
//!   :42\r\n                   integer
//!   $5\r\nhello\r\n           bulk string (length first, then the bytes)
//!   $-1\r\n                   null bulk string ("no value")
//!   *2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n   array of 2 items
//!
//! Clients send commands as an array of bulk strings. Tools like telnet can
//! also send an "inline" command: a plain line such as `PING hello\r\n`.

/// One RESP value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Simple(String),
    Error(String),
    Integer(i64),
    /// `None` is the null bulk string.
    Bulk(Option<Vec<u8>>),
    /// `None` is the null array.
    Array(Option<Vec<Value>>),
}

impl Value {
    /// Shortcut for a bulk string holding some bytes.
    pub fn bulk(bytes: impl Into<Vec<u8>>) -> Value {
        Value::Bulk(Some(bytes.into()))
    }

    /// Shortcut for an error reply.
    pub fn error(msg: impl Into<String>) -> Value {
        Value::Error(msg.into())
    }
}

/// The input is broken: the connection should be closed.
#[derive(Debug, PartialEq, Eq)]
pub struct ProtocolError(pub String);

// Limits that stop a bad client from making us allocate huge amounts of memory.
const MAX_BULK_LEN: i64 = 512 * 1024 * 1024; // 512 MB, same limit as Redis
const MAX_ARRAY_LEN: i64 = 1024 * 1024;
const MAX_INLINE_LEN: usize = 64 * 1024;

/// Try to read one complete value from the start of `buf`.
///
/// - `Ok(Some((value, used)))`: a value was read; it took `used` bytes.
/// - `Ok(None)`: the buffer holds only part of a value; read more from the socket.
/// - `Err(_)`: the bytes are not valid RESP.
pub fn parse(buf: &[u8]) -> Result<Option<(Value, usize)>, ProtocolError> {
    if buf.is_empty() {
        return Ok(None);
    }
    match buf[0] {
        b'+' | b'-' | b':' | b'$' | b'*' => parse_value(buf, 0),
        _ => parse_inline(buf),
    }
}

/// Read one value that starts at `pos`. On success, returns the value and
/// the position just after it.
fn parse_value(buf: &[u8], pos: usize) -> Result<Option<(Value, usize)>, ProtocolError> {
    let Some((line, next)) = read_line(buf, pos + 1)? else {
        return Ok(None);
    };
    match buf[pos] {
        b'+' => Ok(Some((Value::Simple(to_text(line)?), next))),
        b'-' => Ok(Some((Value::Error(to_text(line)?), next))),
        b':' => Ok(Some((Value::Integer(to_int(line)?), next))),
        b'$' => {
            let len = to_int(line)?;
            if len == -1 {
                return Ok(Some((Value::Bulk(None), next)));
            }
            if !(0..=MAX_BULK_LEN).contains(&len) {
                return Err(ProtocolError(format!("invalid bulk length {len}")));
            }
            let len = len as usize;
            // The bytes, then "\r\n".
            if buf.len() < next + len + 2 {
                return Ok(None);
            }
            if &buf[next + len..next + len + 2] != b"\r\n" {
                return Err(ProtocolError("bulk string not followed by CRLF".into()));
            }
            let data = buf[next..next + len].to_vec();
            Ok(Some((Value::Bulk(Some(data)), next + len + 2)))
        }
        b'*' => {
            let count = to_int(line)?;
            if count == -1 {
                return Ok(Some((Value::Array(None), next)));
            }
            if !(0..=MAX_ARRAY_LEN).contains(&count) {
                return Err(ProtocolError(format!("invalid array length {count}")));
            }
            let mut items = Vec::with_capacity(count as usize);
            let mut at = next;
            for _ in 0..count {
                if at >= buf.len() {
                    return Ok(None);
                }
                match parse_value(buf, at)? {
                    Some((item, after)) => {
                        items.push(item);
                        at = after;
                    }
                    None => return Ok(None),
                }
            }
            Ok(Some((Value::Array(Some(items)), at)))
        }
        other => Err(ProtocolError(format!("unexpected type byte {:?}", other as char))),
    }
}

/// An inline command: one line of words separated by spaces.
/// It becomes an array of bulk strings, just like a normal command.
fn parse_inline(buf: &[u8]) -> Result<Option<(Value, usize)>, ProtocolError> {
    let Some(end) = buf.iter().position(|&b| b == b'\n') else {
        if buf.len() > MAX_INLINE_LEN {
            return Err(ProtocolError("inline command too long".into()));
        }
        return Ok(None);
    };
    let mut line = &buf[..end];
    if line.last() == Some(&b'\r') {
        line = &line[..line.len() - 1];
    }
    let words = line
        .split(|b| b.is_ascii_whitespace())
        .filter(|w| !w.is_empty())
        .map(|w| Value::bulk(w))
        .collect();
    Ok(Some((Value::Array(Some(words)), end + 1)))
}

/// Find the "\r\n" that ends the line starting at `start`.
/// Returns the line (without "\r\n") and the position after it.
fn read_line(buf: &[u8], start: usize) -> Result<Option<(&[u8], usize)>, ProtocolError> {
    let rest = buf.get(start..).unwrap_or(&[]);
    match rest.windows(2).position(|w| w == b"\r\n") {
        Some(i) => Ok(Some((&rest[..i], start + i + 2))),
        None if rest.len() > MAX_INLINE_LEN => Err(ProtocolError("line too long".into())),
        None => Ok(None),
    }
}

fn to_text(line: &[u8]) -> Result<String, ProtocolError> {
    String::from_utf8(line.to_vec()).map_err(|_| ProtocolError("line is not UTF-8".into()))
}

fn to_int(line: &[u8]) -> Result<i64, ProtocolError> {
    std::str::from_utf8(line)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| ProtocolError(format!("invalid number {:?}", String::from_utf8_lossy(line))))
}

/// Write `value` in RESP form onto the end of `out`.
pub fn encode(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Simple(s) => {
            out.push(b'+');
            out.extend_from_slice(s.as_bytes());
        }
        Value::Error(s) => {
            out.push(b'-');
            out.extend_from_slice(s.as_bytes());
        }
        Value::Integer(n) => {
            out.push(b':');
            out.extend_from_slice(n.to_string().as_bytes());
        }
        Value::Bulk(None) => out.extend_from_slice(b"$-1"),
        Value::Bulk(Some(data)) => {
            out.push(b'$');
            out.extend_from_slice(data.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            out.extend_from_slice(data);
        }
        Value::Array(None) => out.extend_from_slice(b"*-1"),
        Value::Array(Some(items)) => {
            out.push(b'*');
            out.extend_from_slice(items.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            for item in items {
                encode(item, out);
            }
            return; // each item already ended with "\r\n"
        }
    }
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(v: &Value) -> Vec<u8> {
        let mut out = Vec::new();
        encode(v, &mut out);
        out
    }

    fn whole(input: &[u8]) -> Value {
        let (v, used) = parse(input).unwrap().expect("complete value");
        assert_eq!(used, input.len(), "should use every byte");
        v
    }

    #[test]
    fn parses_each_type() {
        assert_eq!(whole(b"+OK\r\n"), Value::Simple("OK".into()));
        assert_eq!(whole(b"-ERR bad\r\n"), Value::Error("ERR bad".into()));
        assert_eq!(whole(b":-12\r\n"), Value::Integer(-12));
        assert_eq!(whole(b"$5\r\nhello\r\n"), Value::bulk("hello"));
        assert_eq!(whole(b"$0\r\n\r\n"), Value::bulk(""));
        assert_eq!(whole(b"$-1\r\n"), Value::Bulk(None));
        assert_eq!(whole(b"*-1\r\n"), Value::Array(None));
        assert_eq!(whole(b"*0\r\n"), Value::Array(Some(vec![])));
    }

    #[test]
    fn parses_command_array() {
        let v = whole(b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n");
        assert_eq!(v, Value::Array(Some(vec![Value::bulk("ECHO"), Value::bulk("hi")])));
    }

    #[test]
    fn bulk_may_hold_crlf_and_binary() {
        assert_eq!(whole(b"$4\r\na\r\n\0\r\n"), Value::bulk(&b"a\r\n\0"[..]));
    }

    #[test]
    fn nested_arrays() {
        let v = whole(b"*2\r\n*1\r\n:1\r\n+x\r\n");
        assert_eq!(
            v,
            Value::Array(Some(vec![
                Value::Array(Some(vec![Value::Integer(1)])),
                Value::Simple("x".into()),
            ]))
        );
    }

    #[test]
    fn partial_input_asks_for_more() {
        let full = b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n";
        // Every prefix shorter than the full message is incomplete, not an error.
        for cut in 0..full.len() {
            assert_eq!(parse(&full[..cut]), Ok(None), "prefix of {cut} bytes");
        }
    }

    #[test]
    fn two_values_in_one_buffer() {
        let buf = b"+a\r\n+b\r\n";
        let (v, used) = parse(buf).unwrap().unwrap();
        assert_eq!((v, used), (Value::Simple("a".into()), 4));
        assert_eq!(whole(&buf[used..]), Value::Simple("b".into()));
    }

    #[test]
    fn inline_commands() {
        assert_eq!(
            whole(b"PING  hello\r\n"),
            Value::Array(Some(vec![Value::bulk("PING"), Value::bulk("hello")]))
        );
        assert_eq!(whole(b"PING\n"), Value::Array(Some(vec![Value::bulk("PING")])));
        assert_eq!(parse(b"PIN"), Ok(None));
    }

    #[test]
    fn rejects_bad_input() {
        assert!(parse(b":abc\r\n").is_err());
        assert!(parse(b"$-5\r\n").is_err());
        assert!(parse(b"$3\r\nabcXY").is_err());
        assert!(parse(b"*-2\r\n").is_err());
        assert!(parse(b"*1\r\n?\r\n").is_err());
    }

    #[test]
    fn encodes_each_type() {
        assert_eq!(enc(&Value::Simple("PONG".into())), b"+PONG\r\n");
        assert_eq!(enc(&Value::error("ERR x")), b"-ERR x\r\n");
        assert_eq!(enc(&Value::Integer(7)), b":7\r\n");
        assert_eq!(enc(&Value::bulk("hi")), b"$2\r\nhi\r\n");
        assert_eq!(enc(&Value::Bulk(None)), b"$-1\r\n");
        assert_eq!(enc(&Value::Array(None)), b"*-1\r\n");
        assert_eq!(
            enc(&Value::Array(Some(vec![Value::Integer(1), Value::bulk("a")]))),
            b"*2\r\n:1\r\n$1\r\na\r\n"
        );
    }

    #[test]
    fn encode_then_parse_gives_same_value() {
        let v = Value::Array(Some(vec![
            Value::Simple("s".into()),
            Value::error("E"),
            Value::Integer(i64::MIN),
            Value::bulk(&b"\r\n\xff"[..]),
            Value::Bulk(None),
            Value::Array(Some(vec![Value::Array(None)])),
        ]));
        assert_eq!(whole(&enc(&v)), v);
    }
}
