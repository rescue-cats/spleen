//! Zero-allocation streaming RESP2 subset parser and encoder for `CL.THROTTLE` (`redis-cell`
//! compatibility, ADR-0005).

use core::fmt;

/// Maximum argument count accepted in a single RESP command array.
const MAX_RESP_ARGS: usize = 8;

/// Maximum bulk-string byte length accepted by the minimal RESP subset.
const MAX_BULK_LEN: usize = 4096;

/// RESP decoding error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RespError {
    MalformedFrame,
    TooManyArguments,
    BulkTooLarge,
    UnknownCommand,
    InvalidArity,
    InvalidInteger,
}

impl fmt::Display for RespError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MalformedFrame => write!(f, "ERR malformed RESP frame"),
            Self::TooManyArguments => write!(f, "ERR too many command arguments"),
            Self::BulkTooLarge => write!(f, "ERR bulk string exceeds maximum size"),
            Self::UnknownCommand => write!(
                f,
                "ERR unknown command (supported: CL.THROTTLE, PING, QUIT)"
            ),
            Self::InvalidArity => write!(f, "ERR wrong number of arguments for command"),
            Self::InvalidInteger => write!(f, "ERR value is not a valid non-negative integer"),
        }
    }
}

impl std::error::Error for RespError {}

/// Decoded RESP command borrowing key/message slices directly from the connection read buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RespCommand<'a> {
    /// `CL.THROTTLE <key> <max_burst> <count_per_period> <period_sec> [quantity]`
    ClThrottle {
        key: &'a [u8],
        max_burst: u32,
        count_per_period: u32,
        period_sec: u32,
        quantity: u32,
    },
    /// `PING [message]`
    Ping(&'a [u8]),
    /// `QUIT`
    Quit,
}

/// Attempts to decode one RESP2 command from `buf` with zero heap allocations.
///
/// Supports both standard RESP2 arrays (`*N\r\n$len\r\n...\r\n`) and simple inline commands
/// (`PING\r\n`). Returns `Ok(None)` when more bytes are needed.
pub fn decode_command(buf: &[u8]) -> Result<Option<(RespCommand<'_>, usize)>, RespError> {
    if buf.is_empty() {
        return Ok(None);
    }

    let mut args: [&[u8]; MAX_RESP_ARGS] = [&[]; MAX_RESP_ARGS];
    let (count, consumed) = if buf[0] == b'*' {
        match parse_resp_array(buf, &mut args)? {
            Some(parsed) => parsed,
            None => return Ok(None),
        }
    } else {
        match parse_inline_command(buf, &mut args)? {
            Some(parsed) => parsed,
            None => return Ok(None),
        }
    };

    if count == 0 {
        return Err(RespError::MalformedFrame);
    }

    let cmd = args[0];
    if cmd.eq_ignore_ascii_case(b"CL.THROTTLE") {
        if count != 5 && count != 6 {
            return Err(RespError::InvalidArity);
        }
        let key = args[1];
        let max_burst = parse_u32_ascii(args[2])?;
        let count_per_period = parse_u32_ascii(args[3])?;
        let period_sec = parse_u32_ascii(args[4])?;
        let quantity = if count == 6 {
            parse_u32_ascii(args[5])?
        } else {
            1
        };
        Ok(Some((
            RespCommand::ClThrottle {
                key,
                max_burst,
                count_per_period,
                period_sec,
                quantity,
            },
            consumed,
        )))
    } else if cmd.eq_ignore_ascii_case(b"PING") {
        if count > 2 {
            return Err(RespError::InvalidArity);
        }
        let msg = if count == 2 { args[1] } else { b"" };
        Ok(Some((RespCommand::Ping(msg), consumed)))
    } else if cmd.eq_ignore_ascii_case(b"QUIT") {
        Ok(Some((RespCommand::Quit, consumed)))
    } else {
        Err(RespError::UnknownCommand)
    }
}

fn find_crlf(buf: &[u8], start: usize) -> Option<usize> {
    let slice = &buf[start..];
    for i in 0..slice.len().saturating_sub(1) {
        if slice[i] == b'\r' && slice[i + 1] == b'\n' {
            return Some(start + i);
        }
    }
    None
}

fn parse_resp_array<'a>(
    buf: &'a [u8],
    args: &mut [&'a [u8]; MAX_RESP_ARGS],
) -> Result<Option<(usize, usize)>, RespError> {
    let Some(header_end) = find_crlf(buf, 1) else {
        return Ok(None);
    };
    let count = parse_usize_ascii(&buf[1..header_end])?;
    if count == 0 || count > MAX_RESP_ARGS {
        return Err(if count == 0 {
            RespError::MalformedFrame
        } else {
            RespError::TooManyArguments
        });
    }

    let mut pos = header_end + 2;
    for slot in args.iter_mut().take(count) {
        if pos >= buf.len() {
            return Ok(None);
        }
        if buf[pos] != b'$' {
            return Err(RespError::MalformedFrame);
        }
        let Some(len_end) = find_crlf(buf, pos + 1) else {
            return Ok(None);
        };
        let bulk_len = parse_usize_ascii(&buf[pos + 1..len_end])?;
        if bulk_len > MAX_BULK_LEN {
            return Err(RespError::BulkTooLarge);
        }
        let data_start = len_end + 2;
        let data_end = data_start + bulk_len;
        if buf.len() < data_end + 2 {
            return Ok(None);
        }
        if buf[data_end] != b'\r' || buf[data_end + 1] != b'\n' {
            return Err(RespError::MalformedFrame);
        }
        *slot = &buf[data_start..data_end];
        pos = data_end + 2;
    }

    Ok(Some((count, pos)))
}

fn parse_inline_command<'a>(
    buf: &'a [u8],
    args: &mut [&'a [u8]; MAX_RESP_ARGS],
) -> Result<Option<(usize, usize)>, RespError> {
    let Some(line_end) = find_crlf(buf, 0) else {
        return Ok(None);
    };
    let line = &buf[..line_end];
    let mut count = 0usize;
    let mut idx = 0usize;
    while idx < line.len() {
        while idx < line.len() && line[idx].is_ascii_whitespace() {
            idx += 1;
        }
        if idx >= line.len() {
            break;
        }
        let start = idx;
        while idx < line.len() && !line[idx].is_ascii_whitespace() {
            idx += 1;
        }
        if count >= MAX_RESP_ARGS {
            return Err(RespError::TooManyArguments);
        }
        args[count] = &line[start..idx];
        count += 1;
    }
    Ok(Some((count, line_end + 2)))
}

fn parse_usize_ascii(bytes: &[u8]) -> Result<usize, RespError> {
    if bytes.is_empty() {
        return Err(RespError::MalformedFrame);
    }
    let mut acc = 0usize;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return Err(RespError::MalformedFrame);
        }
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(usize::from(b - b'0')))
            .ok_or(RespError::MalformedFrame)?;
    }
    Ok(acc)
}

fn parse_u32_ascii(bytes: &[u8]) -> Result<u32, RespError> {
    if bytes.is_empty() {
        return Err(RespError::InvalidInteger);
    }
    let mut acc = 0u32;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return Err(RespError::InvalidInteger);
        }
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(u32::from(b - b'0')))
            .ok_or(RespError::InvalidInteger)?;
    }
    Ok(acc)
}

/// Appends an ASCII-formatted `i64` to `out` with zero heap allocations.
#[inline]
fn write_i64_ascii(val: i64, out: &mut Vec<u8>) {
    let mut scratch = [0u8; 24];
    let neg = val < 0;
    let mut mag = val.unsigned_abs();
    let mut i = scratch.len();
    loop {
        i -= 1;
        scratch[i] = b'0' + (mag % 10) as u8;
        mag /= 10;
        if mag == 0 {
            break;
        }
    }
    if neg {
        i -= 1;
        scratch[i] = b'-';
    }
    out.extend_from_slice(&scratch[i..]);
}

#[inline]
fn write_resp_int(val: i64, out: &mut Vec<u8>) {
    out.push(b':');
    write_i64_ascii(val, out);
    out.extend_from_slice(b"\r\n");
}

/// Encodes a `redis-cell`-compatible 5-element integer array reply into `out`:
/// `[blocked (0|1), total_limit, remaining, retry_after_sec (-1 if allowed), reset_after_sec]`.
#[inline]
pub fn encode_cl_throttle_reply(
    allowed: bool,
    total_limit: u32,
    remaining: u32,
    retry_after_sec: i64,
    reset_after_sec: i64,
    out: &mut Vec<u8>,
) {
    out.extend_from_slice(b"*5\r\n");
    write_resp_int(i64::from(!allowed), out);
    write_resp_int(i64::from(total_limit), out);
    write_resp_int(i64::from(remaining), out);
    write_resp_int(retry_after_sec, out);
    write_resp_int(reset_after_sec, out);
}

/// Encodes a RESP `PONG` (or echoed bulk string) reply into `out`.
#[inline]
pub fn encode_pong(msg: &[u8], out: &mut Vec<u8>) {
    if msg.is_empty() {
        out.extend_from_slice(b"+PONG\r\n");
    } else {
        out.push(b'$');
        write_i64_ascii(msg.len() as i64, out);
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(msg);
        out.extend_from_slice(b"\r\n");
    }
}

/// Encodes a RESP `+OK\r\n` reply into `out`.
#[inline]
pub fn encode_ok(out: &mut Vec<u8>) {
    out.extend_from_slice(b"+OK\r\n");
}

/// Encodes a RESP `-ERR ...\r\n` reply into `out`.
#[inline]
pub fn encode_error(msg: &str, out: &mut Vec<u8>) {
    out.push(b'-');
    out.extend_from_slice(msg.as_bytes());
    out.extend_from_slice(b"\r\n");
}
