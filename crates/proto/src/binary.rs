//! Zero-copy compact little-endian binary wire protocol (ADR-0005, ADR-0006, ADR-0007).
//!
//! Frame layouts:
//! - Header (8 bytes): `[magic: u8, version: u8, op: u8, flags: u8, req_id: u32]`
//! - `OP_CHECK` (`op = 1`, 24-byte payload, 32-byte total frame):
//!   `[key_hash: u64, limit: u32, period_ms: u32, burst: u32, cost: u32]`
//! - `OP_CHECK_RAW` (`op = 2`, 20-byte prefix + `ns_len` + `key_len` bytes):
//!   `[limit: u32, period_ms: u32, burst: u32, cost: u32, ns_len: u16, key_len: u16, ns..., key...]`
//! - `OP_RESERVE` (`op = 3`, 28-byte payload, 36-byte total frame):
//!   `[key_hash: u64, limit: u32, period_ms: u32, burst: u32, estimated_cost: u32, ttl_ms: u32]`
//!   -> replies with 28-byte `LeaseResponse` (`[BinaryResponse (20B), lease_id: u64]`)
//! - `OP_SETTLE` (`op = 4`, 20-byte payload, 28-byte total frame):
//!   `[key_hash: u64, lease_id: u64, actual_cost: u32]` -> 20-byte `BinaryResponse`
//! - `OP_ACQUIRE` (`op = 5`, 16-byte payload, 24-byte total frame):
//!   `[key_hash: u64, max_concurrency: u32, lease_ttl_ms: u32]` -> 28-byte `LeaseResponse`
//! - `OP_RELEASE` (`op = 6`, 16-byte payload, 24-byte total frame):
//!   `[key_hash: u64, lease_id: u64]` -> 20-byte `BinaryResponse`
//! - `OP_MULTI_CHECK` (`op = 7`, 4-byte prefix `[rule_count: u8, _pad: 3]` + `rule_count * 28B`):
//!   each entry `[key_hash: u64, limit: u32, period_ms: u32, burst: u32, cost: u32, rule_flags: u8, _pad: 3]`
//!   -> 20-byte `BinaryResponse`
//! - `OP_PING` (`op = 0xFF`, 0-byte payload, 8-byte total frame)
//! - Response (20 bytes):
//!   `[req_id: u32, allowed: u8, flags: u8, _pad: u16, remaining: u32, retry_after_ms: u32, reset_ms: u32]`

use core::fmt;

/// Protocol magic byte (`'S'` for Spleen).
pub const MAGIC: u8 = 0x53;

/// Wire protocol version 1.
pub const VERSION: u8 = 1;

/// Fixed binary header size in bytes.
pub const HEADER_LEN: usize = 8;

/// Fixed payload size of `OP_CHECK` in bytes.
pub const CHECK_PAYLOAD_LEN: usize = 24;

/// Total frame size of `OP_CHECK` in bytes (`8 + 24 = 32`).
pub const CHECK_FRAME_LEN: usize = HEADER_LEN + CHECK_PAYLOAD_LEN;

/// Fixed prefix size of `OP_CHECK_RAW` after the 8-byte header (`16 + 2 + 2 = 20`).
pub const CHECK_RAW_PREFIX_LEN: usize = 20;

/// Fixed response frame size in bytes.
pub const RESPONSE_LEN: usize = 20;

/// Fixed lease-returning response frame size in bytes (`RESPONSE_LEN + 8` for `lease_id: u64`).
pub const LEASE_RESPONSE_LEN: usize = RESPONSE_LEN + 8;

/// Fixed payload size of `OP_RESERVE` (`8 + 4*5 = 28` bytes, 36-byte total frame).
pub const RESERVE_FRAME_LEN: usize = HEADER_LEN + 28;

/// Fixed payload size of `OP_SETTLE` (`8 + 8 + 4 = 20` bytes, 28-byte total frame).
pub const SETTLE_FRAME_LEN: usize = HEADER_LEN + 20;

/// Fixed payload size of `OP_ACQUIRE` (`8 + 4 + 4 = 16` bytes, 24-byte total frame).
pub const ACQUIRE_FRAME_LEN: usize = HEADER_LEN + 16;

/// Fixed payload size of `OP_RELEASE` (`8 + 8 = 16` bytes, 24-byte total frame).
pub const RELEASE_FRAME_LEN: usize = HEADER_LEN + 16;

/// Fixed payload size of `OP_LEASE_GRANT` (`8 + 4*5 = 28` bytes, 36-byte total frame).
pub const LEASE_GRANT_FRAME_LEN: usize = HEADER_LEN + 28;

/// Prefix bytes after header for `OP_MULTI_CHECK` (`[rule_count: u8, _pad: [u8; 3]]`).
pub const MULTI_CHECK_PREFIX_LEN: usize = 4;

/// Size in bytes of a single rule entry inside `OP_MULTI_CHECK`.
pub const MULTI_CHECK_ENTRY_LEN: usize = 28;

/// Maximum number of rules permitted in a single `OP_MULTI_CHECK` frame (ADR-0007).
pub const MAX_MULTI_CHECK_RULES: usize = 32;

/// Maximum combined `ns_len + key_len` permitted on `OP_CHECK_RAW` frames.
pub const MAX_RAW_KEY_BYTES: usize = 4096;

/// Operation code: pre-hashed 64-bit `XXH3` rate-limit check.
pub const OP_CHECK: u8 = 1;

/// Operation code: raw `(namespace, key)` rate-limit check.
pub const OP_CHECK_RAW: u8 = 2;

/// Operation code: Phase 3 two-phase quota reservation (`RESERVE`).
pub const OP_RESERVE: u8 = 3;

/// Operation code: Phase 3 two-phase quota settlement (`SETTLE`).
pub const OP_SETTLE: u8 = 4;

/// Operation code: Phase 3 in-flight concurrency semaphore acquire (`ACQUIRE`).
pub const OP_ACQUIRE: u8 = 5;

/// Operation code: Phase 3 in-flight concurrency semaphore release (`RELEASE`).
pub const OP_RELEASE: u8 = 6;

/// Operation code: Phase 3 atomic multi-rule bundle (`MULTI_CHECK`).
pub const OP_MULTI_CHECK: u8 = 7;

/// Operation code: Phase 4 inter-node hot-key token lease grant request (`LEASE_GRANT`, ADR-0010).
pub const OP_LEASE_GRANT: u8 = 8;

/// Operation code: liveness ping echoing `req_id`.
pub const OP_PING: u8 = 0xFF;

/// Request flag: use Sliding-Window Counter instead of GCRA (default `0` = GCRA).
pub const FLAG_SLIDING_WINDOW: u8 = 1 << 0;

/// Request flag: read-only peek without mutating slot state.
pub const FLAG_PEEK: u8 = 1 << 1;

/// Request flag: request was already forwarded 1 hop by a cluster peer (enforces 1-hop budget, ADR-0009).
pub const FLAG_FORWARDED: u8 = 1 << 2;

/// Request flag: unconditionally consume tokens regardless of limit (Envoy `QuotaMode::CONSUME`, ADR-0011).
pub const FLAG_CONSUME: u8 = 1 << 3;

/// Request flag: lock-free compensating refund or negative-hits credit (ADR-0011).
pub const FLAG_REFUND: u8 = 1 << 4;

/// Response flag bit indicating an error condition rather than a normal rate-limit denial.
pub const RESP_FLAG_ERROR: u8 = 1 << 0;

/// Response flag bit on `SETTLE`/`RELEASE` indicating the lease was already settled/released.
pub const RESP_FLAG_ALREADY_FINALIZED: u8 = 1 << 1;

/// Response flag bit on `SETTLE`/`RELEASE` indicating the lease expired prior to finalization.
pub const RESP_FLAG_EXPIRED: u8 = 1 << 2;

/// Response flag bit on `SETTLE`/`RELEASE` indicating the lease ID was not found / mismatched.
pub const RESP_FLAG_NOT_FOUND: u8 = 1 << 3;

/// Response error code: invalid rate-limit parameters (`limit == 0` or `period_ms == 0`).
pub const ERR_CODE_INVALID_PARAMS: u8 = 1;

/// Response error code: slot currently holds an unexpired key for a different algorithm.
pub const ERR_CODE_ALGO_MISMATCH: u8 = 2;

/// Response error code: lease primitives invoked while dedicated lease slab is disabled.
pub const ERR_CODE_LEASES_DISABLED: u8 = 3;

/// Response error code: dedicated lease slab reached 100% unexpired capacity.
pub const ERR_CODE_LEASE_TABLE_FULL: u8 = 4;

/// Response error code: multi-rule bundle size invalid (`0` or `> 32`).
pub const ERR_CODE_BUNDLE_TOO_LARGE: u8 = 5;

/// Packs an error code into response `flags` with `RESP_FLAG_ERROR` set.
#[inline]
pub const fn pack_error_flags(err_code: u8) -> u8 {
    RESP_FLAG_ERROR | (err_code << 1)
}

/// Binary wire decoding error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtoError {
    InvalidMagic(u8),
    UnsupportedVersion(u8),
    UnknownOp(u8),
    RawKeyTooLarge(usize),
    InvalidBundleSize(usize),
}

impl fmt::Display for ProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMagic(m) => write!(f, "invalid protocol magic byte: 0x{m:02x}"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported protocol version: {v}"),
            Self::UnknownOp(op) => write!(f, "unknown operation code: 0x{op:02x}"),
            Self::RawKeyTooLarge(len) => {
                write!(f, "raw key exceeds max size ({len} > {MAX_RAW_KEY_BYTES})")
            }
            Self::InvalidBundleSize(len) => {
                write!(
                    f,
                    "invalid multi-check bundle size ({len}; expected 1..={MAX_MULTI_CHECK_RULES})"
                )
            }
        }
    }
}

impl std::error::Error for ProtoError {}

/// Pre-hashed `OP_CHECK` request payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckRequest {
    pub key_hash: u64,
    pub limit: u32,
    pub period_ms: u32,
    pub burst: u32,
    pub cost: u32,
}

/// Zero-copy raw-key `OP_CHECK_RAW` request payload borrowing slices directly from the read buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckRawRequest<'a> {
    pub namespace: &'a [u8],
    pub key: &'a [u8],
    pub limit: u32,
    pub period_ms: u32,
    pub burst: u32,
    pub cost: u32,
}

/// Phase 3 `OP_RESERVE` request payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReserveRequest {
    pub key_hash: u64,
    pub limit: u32,
    pub period_ms: u32,
    pub burst: u32,
    pub estimated_cost: u32,
    pub ttl_ms: u32,
}

/// Phase 3 `OP_SETTLE` request payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettleRequest {
    pub key_hash: u64,
    pub lease_id: u64,
    pub actual_cost: u32,
}

/// Phase 3 `OP_ACQUIRE` concurrency semaphore request payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcquireRequest {
    pub key_hash: u64,
    pub max_concurrency: u32,
    pub lease_ttl_ms: u32,
}

/// Phase 3 `OP_RELEASE` concurrency semaphore request payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReleaseRequest {
    pub key_hash: u64,
    pub lease_id: u64,
}

/// Single rule entry inside an `OP_MULTI_CHECK` bundle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultiCheckRule {
    pub key_hash: u64,
    pub limit: u32,
    pub period_ms: u32,
    pub burst: u32,
    pub cost: u32,
    pub flags: u8,
}

/// Zero-copy borrowed view over `rule_count` packed `MultiCheckRule` entries in a connection buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultiCheckSlice<'a> {
    raw: &'a [u8],
    count: usize,
}

impl MultiCheckSlice<'_> {
    /// Number of rules in this bundle (`1..=32`).
    #[inline]
    pub const fn len(&self) -> usize {
        self.count
    }

    /// Always `false` for valid decoded frames (`1..=32` rules).
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Reads rule `idx` directly from the underlying wire buffer with zero heap allocation.
    #[inline]
    pub fn get(&self, idx: usize) -> Option<MultiCheckRule> {
        if idx >= self.count {
            return None;
        }
        let base = idx * MULTI_CHECK_ENTRY_LEN;
        Some(MultiCheckRule {
            key_hash: read_u64_le(self.raw, base),
            limit: read_u32_le(self.raw, base + 8),
            period_ms: read_u32_le(self.raw, base + 12),
            burst: read_u32_le(self.raw, base + 16),
            cost: read_u32_le(self.raw, base + 20),
            flags: self.raw[base + 24],
        })
    }
}

/// Phase 4 `OP_LEASE_GRANT` inter-node hot-key token lease request payload (ADR-0010).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseGrantRequest {
    pub key_hash: u64,
    pub limit: u32,
    pub period_ms: u32,
    pub burst: u32,
    pub desired_tokens: u32,
    pub lease_ttl_ms: u32,
}

/// Decoded binary wire request borrowing zero-copy payload slices from the connection buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryRequest<'a> {
    Check {
        req_id: u32,
        flags: u8,
        body: CheckRequest,
    },
    CheckRaw {
        req_id: u32,
        flags: u8,
        body: CheckRawRequest<'a>,
    },
    Reserve {
        req_id: u32,
        flags: u8,
        body: ReserveRequest,
    },
    Settle {
        req_id: u32,
        body: SettleRequest,
    },
    Acquire {
        req_id: u32,
        body: AcquireRequest,
    },
    Release {
        req_id: u32,
        body: ReleaseRequest,
    },
    MultiCheck {
        req_id: u32,
        flags: u8,
        rules: MultiCheckSlice<'a>,
    },
    LeaseGrant {
        req_id: u32,
        flags: u8,
        body: LeaseGrantRequest,
    },
    Ping {
        req_id: u32,
    },
}

/// Fixed 20-byte binary wire response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinaryResponse {
    pub req_id: u32,
    pub allowed: bool,
    pub flags: u8,
    pub remaining: u32,
    pub retry_after_ms: u32,
    pub reset_ms: u32,
}

/// Fixed 28-byte lease-returning binary wire response (`OP_RESERVE`, `OP_ACQUIRE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseResponse {
    pub base: BinaryResponse,
    pub lease_id: u64,
}

#[inline]
fn read_u16_le(buf: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes([buf[offset], buf[offset + 1]])
}

#[inline]
fn read_u32_le(buf: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([
        buf[offset],
        buf[offset + 1],
        buf[offset + 2],
        buf[offset + 3],
    ])
}

#[inline]
fn read_u64_le(buf: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes([
        buf[offset],
        buf[offset + 1],
        buf[offset + 2],
        buf[offset + 3],
        buf[offset + 4],
        buf[offset + 5],
        buf[offset + 6],
        buf[offset + 7],
    ])
}

/// Attempts to decode a single binary request frame from the front of `buf`.
///
/// - Returns `Ok(None)` if `buf` does not yet contain a complete frame.
/// - Returns `Ok(Some((request, consumed_bytes)))` when a full frame is decoded with zero copies.
/// - Returns `Err(ProtoError)` on framing violations.
#[allow(clippy::too_many_lines)]
#[inline]
pub fn decode_request(buf: &[u8]) -> Result<Option<(BinaryRequest<'_>, usize)>, ProtoError> {
    if buf.len() < HEADER_LEN {
        return Ok(None);
    }

    let magic = buf[0];
    if magic != MAGIC {
        return Err(ProtoError::InvalidMagic(magic));
    }
    let version = buf[1];
    if version != VERSION {
        return Err(ProtoError::UnsupportedVersion(version));
    }
    let op = buf[2];
    let flags = buf[3];
    let req_id = read_u32_le(buf, 4);

    match op {
        OP_CHECK => {
            if buf.len() < CHECK_FRAME_LEN {
                return Ok(None);
            }
            let body = CheckRequest {
                key_hash: read_u64_le(buf, 8),
                limit: read_u32_le(buf, 16),
                period_ms: read_u32_le(buf, 20),
                burst: read_u32_le(buf, 24),
                cost: read_u32_le(buf, 28),
            };
            Ok(Some((
                BinaryRequest::Check {
                    req_id,
                    flags,
                    body,
                },
                CHECK_FRAME_LEN,
            )))
        }
        OP_CHECK_RAW => {
            let prefix_end = HEADER_LEN + CHECK_RAW_PREFIX_LEN;
            if buf.len() < prefix_end {
                return Ok(None);
            }
            let limit = read_u32_le(buf, 8);
            let period_ms = read_u32_le(buf, 12);
            let burst = read_u32_le(buf, 16);
            let cost = read_u32_le(buf, 20);
            let ns_len = usize::from(read_u16_le(buf, 24));
            let key_len = usize::from(read_u16_le(buf, 26));
            let var_len = ns_len + key_len;
            if var_len > MAX_RAW_KEY_BYTES {
                return Err(ProtoError::RawKeyTooLarge(var_len));
            }
            let total_len = prefix_end + var_len;
            if buf.len() < total_len {
                return Ok(None);
            }
            let ns_end = prefix_end + ns_len;
            let body = CheckRawRequest {
                namespace: &buf[prefix_end..ns_end],
                key: &buf[ns_end..total_len],
                limit,
                period_ms,
                burst,
                cost,
            };
            Ok(Some((
                BinaryRequest::CheckRaw {
                    req_id,
                    flags,
                    body,
                },
                total_len,
            )))
        }
        OP_RESERVE => {
            if buf.len() < RESERVE_FRAME_LEN {
                return Ok(None);
            }
            let body = ReserveRequest {
                key_hash: read_u64_le(buf, 8),
                limit: read_u32_le(buf, 16),
                period_ms: read_u32_le(buf, 20),
                burst: read_u32_le(buf, 24),
                estimated_cost: read_u32_le(buf, 28),
                ttl_ms: read_u32_le(buf, 32),
            };
            Ok(Some((
                BinaryRequest::Reserve {
                    req_id,
                    flags,
                    body,
                },
                RESERVE_FRAME_LEN,
            )))
        }
        OP_SETTLE => {
            if buf.len() < SETTLE_FRAME_LEN {
                return Ok(None);
            }
            let body = SettleRequest {
                key_hash: read_u64_le(buf, 8),
                lease_id: read_u64_le(buf, 16),
                actual_cost: read_u32_le(buf, 24),
            };
            Ok(Some((
                BinaryRequest::Settle { req_id, body },
                SETTLE_FRAME_LEN,
            )))
        }
        OP_ACQUIRE => {
            if buf.len() < ACQUIRE_FRAME_LEN {
                return Ok(None);
            }
            let body = AcquireRequest {
                key_hash: read_u64_le(buf, 8),
                max_concurrency: read_u32_le(buf, 16),
                lease_ttl_ms: read_u32_le(buf, 20),
            };
            Ok(Some((
                BinaryRequest::Acquire { req_id, body },
                ACQUIRE_FRAME_LEN,
            )))
        }
        OP_RELEASE => {
            if buf.len() < RELEASE_FRAME_LEN {
                return Ok(None);
            }
            let body = ReleaseRequest {
                key_hash: read_u64_le(buf, 8),
                lease_id: read_u64_le(buf, 16),
            };
            Ok(Some((
                BinaryRequest::Release { req_id, body },
                RELEASE_FRAME_LEN,
            )))
        }
        OP_MULTI_CHECK => {
            let prefix_end = HEADER_LEN + MULTI_CHECK_PREFIX_LEN;
            if buf.len() < prefix_end {
                return Ok(None);
            }
            let count = usize::from(buf[8]);
            if count == 0 || count > MAX_MULTI_CHECK_RULES {
                return Err(ProtoError::InvalidBundleSize(count));
            }
            let total_len = prefix_end + count * MULTI_CHECK_ENTRY_LEN;
            if buf.len() < total_len {
                return Ok(None);
            }
            Ok(Some((
                BinaryRequest::MultiCheck {
                    req_id,
                    flags,
                    rules: MultiCheckSlice {
                        raw: &buf[prefix_end..total_len],
                        count,
                    },
                },
                total_len,
            )))
        }
        OP_LEASE_GRANT => {
            if buf.len() < LEASE_GRANT_FRAME_LEN {
                return Ok(None);
            }
            let body = LeaseGrantRequest {
                key_hash: read_u64_le(buf, 8),
                limit: read_u32_le(buf, 16),
                period_ms: read_u32_le(buf, 20),
                burst: read_u32_le(buf, 24),
                desired_tokens: read_u32_le(buf, 28),
                lease_ttl_ms: read_u32_le(buf, 32),
            };
            Ok(Some((
                BinaryRequest::LeaseGrant {
                    req_id,
                    flags,
                    body,
                },
                LEASE_GRANT_FRAME_LEN,
            )))
        }
        OP_PING => Ok(Some((BinaryRequest::Ping { req_id }, HEADER_LEN))),
        other => Err(ProtoError::UnknownOp(other)),
    }
}

/// Encodes a 20-byte `BinaryResponse` into a fixed stack array.
#[inline]
pub fn encode_response(resp: BinaryResponse) -> [u8; RESPONSE_LEN] {
    let mut out = [0u8; RESPONSE_LEN];
    out[0..4].copy_from_slice(&resp.req_id.to_le_bytes());
    out[4] = u8::from(resp.allowed);
    out[5] = resp.flags;
    // out[6..8] is `_pad: u16` = 0
    out[8..12].copy_from_slice(&resp.remaining.to_le_bytes());
    out[12..16].copy_from_slice(&resp.retry_after_ms.to_le_bytes());
    out[16..20].copy_from_slice(&resp.reset_ms.to_le_bytes());
    out
}

/// Appends a 20-byte `BinaryResponse` directly into a reusable output buffer.
#[inline]
pub fn write_response(resp: BinaryResponse, out: &mut Vec<u8>) {
    out.extend_from_slice(&encode_response(resp));
}

/// Encodes a 28-byte `LeaseResponse` into a fixed stack array.
#[inline]
pub fn encode_lease_response(resp: LeaseResponse) -> [u8; LEASE_RESPONSE_LEN] {
    let mut out = [0u8; LEASE_RESPONSE_LEN];
    out[0..RESPONSE_LEN].copy_from_slice(&encode_response(resp.base));
    out[RESPONSE_LEN..LEASE_RESPONSE_LEN].copy_from_slice(&resp.lease_id.to_le_bytes());
    out
}

/// Appends a 28-byte `LeaseResponse` directly into a reusable output buffer.
#[inline]
pub fn write_lease_response(resp: LeaseResponse, out: &mut Vec<u8>) {
    out.extend_from_slice(&encode_lease_response(resp));
}

/// Decodes a 20-byte `BinaryResponse` from the front of `buf`.
#[inline]
pub fn decode_response(buf: &[u8]) -> Option<(BinaryResponse, usize)> {
    if buf.len() < RESPONSE_LEN {
        return None;
    }
    let resp = BinaryResponse {
        req_id: read_u32_le(buf, 0),
        allowed: buf[4] != 0,
        flags: buf[5],
        remaining: read_u32_le(buf, 8),
        retry_after_ms: read_u32_le(buf, 12),
        reset_ms: read_u32_le(buf, 16),
    };
    Some((resp, RESPONSE_LEN))
}

/// Decodes a 28-byte `LeaseResponse` from the front of `buf`.
#[inline]
pub fn decode_lease_response(buf: &[u8]) -> Option<(LeaseResponse, usize)> {
    if buf.len() < LEASE_RESPONSE_LEN {
        return None;
    }
    let (base, _) = decode_response(buf)?;
    let lease_id = read_u64_le(buf, RESPONSE_LEN);
    Some((LeaseResponse { base, lease_id }, LEASE_RESPONSE_LEN))
}

/// Encodes a 32-byte `OP_CHECK` request frame into a fixed stack array (client/bench helper).
#[inline]
pub fn encode_check(req_id: u32, flags: u8, body: CheckRequest) -> [u8; CHECK_FRAME_LEN] {
    let mut out = [0u8; CHECK_FRAME_LEN];
    out[0] = MAGIC;
    out[1] = VERSION;
    out[2] = OP_CHECK;
    out[3] = flags;
    out[4..8].copy_from_slice(&req_id.to_le_bytes());
    out[8..16].copy_from_slice(&body.key_hash.to_le_bytes());
    out[16..20].copy_from_slice(&body.limit.to_le_bytes());
    out[20..24].copy_from_slice(&body.period_ms.to_le_bytes());
    out[24..28].copy_from_slice(&body.burst.to_le_bytes());
    out[28..32].copy_from_slice(&body.cost.to_le_bytes());
    out
}

/// Appends an `OP_CHECK_RAW` request frame to `out` (client/test helper).
pub fn write_check_raw(
    req_id: u32,
    flags: u8,
    body: CheckRawRequest<'_>,
    out: &mut Vec<u8>,
) -> Result<(), ProtoError> {
    let var_len = body.namespace.len() + body.key.len();
    if var_len > MAX_RAW_KEY_BYTES {
        return Err(ProtoError::RawKeyTooLarge(var_len));
    }
    let ns_len =
        u16::try_from(body.namespace.len()).map_err(|_| ProtoError::RawKeyTooLarge(var_len))?;
    let key_len = u16::try_from(body.key.len()).map_err(|_| ProtoError::RawKeyTooLarge(var_len))?;
    out.extend_from_slice(&[MAGIC, VERSION, OP_CHECK_RAW, flags]);
    out.extend_from_slice(&req_id.to_le_bytes());
    out.extend_from_slice(&body.limit.to_le_bytes());
    out.extend_from_slice(&body.period_ms.to_le_bytes());
    out.extend_from_slice(&body.burst.to_le_bytes());
    out.extend_from_slice(&body.cost.to_le_bytes());
    out.extend_from_slice(&ns_len.to_le_bytes());
    out.extend_from_slice(&key_len.to_le_bytes());
    out.extend_from_slice(body.namespace);
    out.extend_from_slice(body.key);
    Ok(())
}

/// Encodes an 8-byte `OP_PING` request frame into a fixed stack array.
#[inline]
pub fn encode_ping(req_id: u32) -> [u8; HEADER_LEN] {
    let mut out = [0u8; HEADER_LEN];
    out[0] = MAGIC;
    out[1] = VERSION;
    out[2] = OP_PING;
    out[3] = 0;
    out[4..8].copy_from_slice(&req_id.to_le_bytes());
    out
}

/// Encodes a 36-byte `OP_RESERVE` request frame into a fixed stack array.
#[inline]
pub fn encode_reserve(req_id: u32, flags: u8, body: ReserveRequest) -> [u8; RESERVE_FRAME_LEN] {
    let mut out = [0u8; RESERVE_FRAME_LEN];
    out[0] = MAGIC;
    out[1] = VERSION;
    out[2] = OP_RESERVE;
    out[3] = flags;
    out[4..8].copy_from_slice(&req_id.to_le_bytes());
    out[8..16].copy_from_slice(&body.key_hash.to_le_bytes());
    out[16..20].copy_from_slice(&body.limit.to_le_bytes());
    out[20..24].copy_from_slice(&body.period_ms.to_le_bytes());
    out[24..28].copy_from_slice(&body.burst.to_le_bytes());
    out[28..32].copy_from_slice(&body.estimated_cost.to_le_bytes());
    out[32..36].copy_from_slice(&body.ttl_ms.to_le_bytes());
    out
}

/// Encodes a 28-byte `OP_SETTLE` request frame into a fixed stack array.
#[inline]
pub fn encode_settle(req_id: u32, body: SettleRequest) -> [u8; SETTLE_FRAME_LEN] {
    let mut out = [0u8; SETTLE_FRAME_LEN];
    out[0] = MAGIC;
    out[1] = VERSION;
    out[2] = OP_SETTLE;
    out[3] = 0;
    out[4..8].copy_from_slice(&req_id.to_le_bytes());
    out[8..16].copy_from_slice(&body.key_hash.to_le_bytes());
    out[16..24].copy_from_slice(&body.lease_id.to_le_bytes());
    out[24..28].copy_from_slice(&body.actual_cost.to_le_bytes());
    out
}

/// Encodes a 24-byte `OP_ACQUIRE` request frame into a fixed stack array.
#[inline]
pub fn encode_acquire(req_id: u32, body: AcquireRequest) -> [u8; ACQUIRE_FRAME_LEN] {
    let mut out = [0u8; ACQUIRE_FRAME_LEN];
    out[0] = MAGIC;
    out[1] = VERSION;
    out[2] = OP_ACQUIRE;
    out[3] = 0;
    out[4..8].copy_from_slice(&req_id.to_le_bytes());
    out[8..16].copy_from_slice(&body.key_hash.to_le_bytes());
    out[16..20].copy_from_slice(&body.max_concurrency.to_le_bytes());
    out[20..24].copy_from_slice(&body.lease_ttl_ms.to_le_bytes());
    out
}

/// Encodes a 24-byte `OP_RELEASE` request frame into a fixed stack array.
#[inline]
pub fn encode_release(req_id: u32, body: ReleaseRequest) -> [u8; RELEASE_FRAME_LEN] {
    let mut out = [0u8; RELEASE_FRAME_LEN];
    out[0] = MAGIC;
    out[1] = VERSION;
    out[2] = OP_RELEASE;
    out[3] = 0;
    out[4..8].copy_from_slice(&req_id.to_le_bytes());
    out[8..16].copy_from_slice(&body.key_hash.to_le_bytes());
    out[16..24].copy_from_slice(&body.lease_id.to_le_bytes());
    out
}

/// Encodes a 36-byte `OP_LEASE_GRANT` request frame into a fixed stack array (ADR-0010).
#[inline]
pub fn encode_lease_grant(
    req_id: u32,
    flags: u8,
    body: LeaseGrantRequest,
) -> [u8; LEASE_GRANT_FRAME_LEN] {
    let mut out = [0u8; LEASE_GRANT_FRAME_LEN];
    out[0] = MAGIC;
    out[1] = VERSION;
    out[2] = OP_LEASE_GRANT;
    out[3] = flags;
    out[4..8].copy_from_slice(&req_id.to_le_bytes());
    out[8..16].copy_from_slice(&body.key_hash.to_le_bytes());
    out[16..20].copy_from_slice(&body.limit.to_le_bytes());
    out[20..24].copy_from_slice(&body.period_ms.to_le_bytes());
    out[24..28].copy_from_slice(&body.burst.to_le_bytes());
    out[28..32].copy_from_slice(&body.desired_tokens.to_le_bytes());
    out[32..36].copy_from_slice(&body.lease_ttl_ms.to_le_bytes());
    out
}

/// Appends an `OP_MULTI_CHECK` request frame to `out`.
pub fn write_multi_check(
    req_id: u32,
    flags: u8,
    rules: &[MultiCheckRule],
    out: &mut Vec<u8>,
) -> Result<(), ProtoError> {
    if rules.is_empty() || rules.len() > MAX_MULTI_CHECK_RULES {
        return Err(ProtoError::InvalidBundleSize(rules.len()));
    }
    out.extend_from_slice(&[MAGIC, VERSION, OP_MULTI_CHECK, flags]);
    out.extend_from_slice(&req_id.to_le_bytes());
    out.extend_from_slice(&[rules.len() as u8, 0, 0, 0]);
    for rule in rules {
        out.extend_from_slice(&rule.key_hash.to_le_bytes());
        out.extend_from_slice(&rule.limit.to_le_bytes());
        out.extend_from_slice(&rule.period_ms.to_le_bytes());
        out.extend_from_slice(&rule.burst.to_le_bytes());
        out.extend_from_slice(&rule.cost.to_le_bytes());
        out.extend_from_slice(&[rule.flags, 0, 0, 0]);
    }
    Ok(())
}
