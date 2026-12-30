/// Maximum number of elements allowed in a single RESP array command.
pub const MAX_ARRAY_LEN: usize = 16_384;
/// Maximum byte length allowed for a single RESP bulk string (16 MiB).
pub const MAX_BULK_LEN: usize = 16 * 1024 * 1024;
/// Maximum byte length allowed for an inline command line (64 KiB).
pub const MAX_INLINE_LEN: usize = 64 * 1024;
/// Maximum byte length allowed for a RESP length header line (`*<n>\r\n` or `$<n>\r\n`).
pub const MAX_HEADER_LEN: usize = 64;

#[derive(Debug, PartialEq, Clone)]
pub enum Value {
    SimpleString(String),
    Error(String),
    BulkString(String),
    Array(Vec<Value>),
    Integer(i64),
    Null,
}

impl Value {
    pub fn serialize(&self) -> Vec<u8> {
        match self {
            Value::SimpleString(s) => format!("+{}\r\n", s).into_bytes(),
            Value::Error(msg) => format!("-ERR {}\r\n", msg).into_bytes(),
            Value::BulkString(s) => format!("${}\r\n{}\r\n", s.len(), s).into_bytes(),
            Value::Integer(n) => format!(":{}\r\n", n).into_bytes(),
            Value::Array(items) => {
                let mut out = format!("*{}\r\n", items.len()).into_bytes();
                for item in items {
                    out.extend(item.serialize());
                }
                out
            }
            Value::Null => b"$-1\r\n".to_vec(),
        }
    }
}

#[allow(dead_code)]
pub fn parse_command(buffer: &[u8]) -> Result<Vec<String>, String> {
    let input = String::from_utf8_lossy(buffer);
    let trimmed = input.trim();

    if trimmed.is_empty() {
        return Err("Empty command".to_string());
    }

    if trimmed.starts_with('*') {
        match try_parse_resp_array(buffer)? {
            Some((args, _)) => Ok(args),
            None => Err("Incomplete RESP command".to_string()),
        }
    } else {
        let args = parse_inline_args(trimmed);
        if args.is_empty() {
            Err("Empty command".to_string())
        } else {
            Ok(args)
        }
    }
}

pub fn try_parse_command(buffer: &[u8]) -> Result<Option<(Vec<String>, usize)>, String> {
    if buffer.is_empty() {
        return Ok(None);
    }

    if buffer[0] == b'*' {
        try_parse_resp_array(buffer)
    } else {
        let Some(nl_pos) = buffer.iter().position(|&b| b == b'\n') else {
            if buffer.len() > MAX_INLINE_LEN {
                return Err("Protocol error: too big inline request".to_string());
            }
            return Ok(None);
        };
        if nl_pos > MAX_INLINE_LEN {
            return Err("Protocol error: too big inline request".to_string());
        }
        let line = String::from_utf8_lossy(&buffer[..nl_pos]);
        let args = parse_inline_args(line.trim_end_matches('\r'));
        Ok(Some((args, nl_pos + 1)))
    }
}

fn find_crlf(buf: &[u8], start: usize) -> Option<usize> {
    buf[start..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|rel| start + rel)
}

fn parse_resp_len(bytes: &[u8], kind: &str) -> Result<usize, String> {
    if bytes.is_empty() || !bytes.iter().all(|b| b.is_ascii_digit()) {
        return Err(format!("Protocol error: invalid {}", kind));
    }
    let s = std::str::from_utf8(bytes)
        .map_err(|_| format!("Protocol error: invalid UTF-8 in {}", kind))?;
    s.parse::<usize>()
        .map_err(|_| format!("Protocol error: {} out of range", kind))
}

fn try_parse_resp_array(buffer: &[u8]) -> Result<Option<(Vec<String>, usize)>, String> {
    let Some(header_end) = find_crlf(buffer, 0) else {
        if buffer.len() > MAX_HEADER_LEN {
            return Err("Protocol error: too big multibulk count header".to_string());
        }
        return Ok(None);
    };
    if header_end > MAX_HEADER_LEN {
        return Err("Protocol error: too big multibulk count header".to_string());
    }

    let expected_count = parse_resp_len(&buffer[1..header_end], "multibulk length")?;
    if expected_count > MAX_ARRAY_LEN {
        return Err(format!(
            "Protocol error: invalid multibulk length: {}",
            expected_count
        ));
    }

    let mut pos = header_end + 2;
    let mut parts = Vec::with_capacity(expected_count.min(1024));

    for _ in 0..expected_count {
        if pos >= buffer.len() {
            return Ok(None);
        }
        if buffer[pos] != b'$' {
            return Err("Protocol error: expected '$' for bulk string".to_string());
        }

        let Some(len_end) = find_crlf(buffer, pos) else {
            if buffer.len() - pos > MAX_HEADER_LEN {
                return Err("Protocol error: too big bulk length header".to_string());
            }
            return Ok(None);
        };
        if len_end - pos > MAX_HEADER_LEN {
            return Err("Protocol error: too big bulk length header".to_string());
        }

        let byte_len = parse_resp_len(&buffer[pos + 1..len_end], "bulk length")?;
        if byte_len > MAX_BULK_LEN {
            return Err(format!(
                "Protocol error: invalid bulk length: {}",
                byte_len
            ));
        }

        let data_start = len_end + 2;
        let frame_end = data_start
            .checked_add(byte_len)
            .and_then(|n| n.checked_add(2))
            .ok_or_else(|| "Protocol error: bulk length overflow".to_string())?;

        if buffer.len() < frame_end {
            return Ok(None);
        }

        if &buffer[data_start + byte_len..frame_end] != b"\r\n" {
            return Err("Protocol error: missing CRLF after bulk string".to_string());
        }

        let payload = String::from_utf8_lossy(&buffer[data_start..data_start + byte_len]).to_string();
        parts.push(payload);
        pos = frame_end;
    }

    Ok(Some((parts, pos)))
}

pub fn parse_inline_args(line: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut quote_char = '"';
    let mut escaped = false;
    let mut token_started = false;

    for ch in line.trim().chars() {
        if escaped {
            let unescaped = match ch {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                other => other,
            };
            current.push(unescaped);
            escaped = false;
            token_started = true;
            continue;
        }

        if in_quotes {
            if ch == '\\' {
                escaped = true;
            } else if ch == quote_char {
                in_quotes = false;
            } else {
                current.push(ch);
            }
        } else if ch == '"' || ch == '\'' {
            in_quotes = true;
            quote_char = ch;
            token_started = true;
        } else if ch.is_whitespace() {
            if token_started {
                args.push(std::mem::take(&mut current));
                token_started = false;
            }
        } else {
            current.push(ch);
            token_started = true;
        }
    }

    if token_started {
        args.push(current);
    }

    args
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serializes_resp_frames_with_valid_crlf() {
        assert_eq!(Value::SimpleString("OK".into()).serialize(), b"+OK\r\n");
        assert_eq!(
            Value::Error("unknown command 'FOO'".into()).serialize(),
            b"-ERR unknown command 'FOO'\r\n"
        );
        assert_eq!(
            Value::BulkString("yudha".into()).serialize(),
            b"$5\r\nyudha\r\n"
        );
        assert_eq!(Value::Integer(42).serialize(), b":42\r\n");
        assert_eq!(Value::Null.serialize(), b"$-1\r\n");
        assert_eq!(
            Value::Array(vec![Value::BulkString("a".into()), Value::Null]).serialize(),
            b"*2\r\n$1\r\na\r\n$-1\r\n"
        );
    }

    #[test]
    fn parses_resp_array_including_dollar_prefixed_values() {
        let raw = b"*3\r\n$3\r\nSET\r\n$5\r\nprice\r\n$4\r\n$100\r\n";
        let (args, consumed) = try_parse_command(raw).unwrap().unwrap();
        assert_eq!(args, vec!["SET", "price", "$100"]);
        assert_eq!(consumed, raw.len());
    }

    #[test]
    fn handles_partial_and_pipelined_resp_frames() {
        let partial = b"*2\r\n$3\r\nGET\r\n$3\r\nke";
        assert!(try_parse_command(partial).unwrap().is_none());

        let pipelined = b"*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
        let (first, used) = try_parse_command(pipelined).unwrap().unwrap();
        assert_eq!(first, vec!["PING"]);
        let (second, used2) = try_parse_command(&pipelined[used..]).unwrap().unwrap();
        assert_eq!(second, vec!["GET", "key"]);
        assert_eq!(used + used2, pipelined.len());
    }

    #[test]
    fn parses_inline_quoted_arguments() {
        let raw = b"SET greeting \"hello world\"\r\n";
        let (args, _) = try_parse_command(raw).unwrap().unwrap();
        assert_eq!(args, vec!["SET", "greeting", "hello world"]);
    }

    #[test]
    fn streams_byte_by_byte_without_corrupting_pipelined_frames() {
        let stream = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nva\r\nl\r\n*2\r\n$3\r\nGET\r\n$3\r\nkey\r\nPING\r\n";
        let mut buf = Vec::new();
        let mut parsed = Vec::new();

        for &byte in stream {
            buf.push(byte);
            while let Some((args, consumed)) = try_parse_command(&buf).unwrap() {
                buf.drain(..consumed);
                parsed.push(args);
            }
        }

        assert!(buf.is_empty());
        assert_eq!(
            parsed,
            vec![
                vec!["SET", "key", "va\r\nl"],
                vec!["GET", "key"],
                vec!["PING"],
            ]
        );
    }

    #[test]
    fn rejects_oversized_bulk_string_early_without_buffering_payload() {
        let oversized = format!("*1\r\n${}\r\n", MAX_BULK_LEN + 1);
        let err = try_parse_command(oversized.as_bytes()).unwrap_err();
        assert!(err.contains("invalid bulk length"));

        // Ensure usize::MAX also bails out without arithmetic overflow.
        let overflow = format!("*1\r\n${}\r\n", usize::MAX);
        assert!(try_parse_command(overflow.as_bytes()).is_err());
    }

    #[test]
    fn rejects_oversized_array_count_early() {
        let oversized = format!("*{}\r\n", MAX_ARRAY_LEN + 1);
        let err = try_parse_command(oversized.as_bytes()).unwrap_err();
        assert!(err.contains("invalid multibulk length"));

        let huge = b"*999999999999999999\r\n";
        assert!(try_parse_command(huge).is_err());
    }

    #[test]
    fn rejects_unterminated_oversized_headers_and_inline_requests() {
        let mut long_array_hdr = vec![b'*'];
        long_array_hdr.extend(std::iter::repeat_n(b'1', MAX_HEADER_LEN + 5));
        assert!(try_parse_command(&long_array_hdr).is_err());

        let mut long_bulk_hdr = b"*1\r\n$".to_vec();
        long_bulk_hdr.extend(std::iter::repeat_n(b'1', MAX_HEADER_LEN + 5));
        assert!(try_parse_command(&long_bulk_hdr).is_err());

        let long_inline = vec![b'A'; MAX_INLINE_LEN + 1];
        assert!(try_parse_command(&long_inline).is_err());
    }

    #[test]
    fn rejects_malformed_bulk_lengths_and_missing_crlf() {
        assert!(try_parse_command(b"*1\r\n$-1\r\n").is_err());
        assert!(try_parse_command(b"*1\r\n$+3\r\nfoo\r\n").is_err());
        assert!(try_parse_command(b"*1\r\n$abc\r\n").is_err());
        assert!(try_parse_command(b"*1\r\n+PING\r\n").is_err());
        assert!(try_parse_command(b"*1\r\n$3\r\nfooXX").is_err());
    }
}
