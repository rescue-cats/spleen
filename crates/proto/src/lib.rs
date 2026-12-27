#![forbid(unsafe_code)]
//! Wire and gateway protocol domain (Phase 2 & Phase 3, ADR-0001, ADR-0005).
//!
//! Domain boundary (ADR-0001): owns binary wire frames, optional RESP `CL.THROTTLE`
//! parsing, and (in Phase 3) Envoy RLS v3 gRPC mapping with zero dependency on
//! `spleen-engine` slab internals, sockets, or `spleen-cluster`.

pub mod binary;
pub mod envoy;
pub mod resp;
pub mod rules;

#[cfg(test)]
mod tests {
    use super::binary::*;
    use super::resp::*;

    #[test]
    fn binary_check_roundtrip_and_pipelining() {
        let req1 = CheckRequest {
            key_hash: 0xDEAD_BEEF_CAFE_BABE,
            limit: 100,
            period_ms: 1_000,
            burst: 20,
            cost: 1,
        };
        let req2 = CheckRequest {
            key_hash: 0x0123_4567_89AB_CDEF,
            limit: 50,
            period_ms: 60_000,
            burst: 50,
            cost: 3,
        };

        let mut buf = Vec::new();
        buf.extend_from_slice(&encode_check(1, 0, req1));
        buf.extend_from_slice(&encode_check(2, FLAG_SLIDING_WINDOW, req2));
        buf.extend_from_slice(&encode_ping(3));

        // Truncated slice must return Ok(None).
        assert_eq!(decode_request(&buf[..10]).unwrap(), None);

        let (d1, n1) = decode_request(&buf).unwrap().unwrap();
        assert_eq!(n1, CHECK_FRAME_LEN);
        assert_eq!(
            d1,
            BinaryRequest::Check {
                req_id: 1,
                flags: 0,
                body: req1
            }
        );

        let (d2, n2) = decode_request(&buf[n1..]).unwrap().unwrap();
        assert_eq!(n2, CHECK_FRAME_LEN);
        assert_eq!(
            d2,
            BinaryRequest::Check {
                req_id: 2,
                flags: FLAG_SLIDING_WINDOW,
                body: req2
            }
        );

        let (d3, n3) = decode_request(&buf[n1 + n2..]).unwrap().unwrap();
        assert_eq!(n3, HEADER_LEN);
        assert_eq!(d3, BinaryRequest::Ping { req_id: 3 });
    }

    #[test]
    fn binary_check_raw_roundtrip_and_limits() {
        let mut buf = Vec::new();
        let raw = CheckRawRequest {
            namespace: b"tenant-42",
            key: b"ip:10.0.0.1",
            limit: 200,
            period_ms: 1_000,
            burst: 10,
            cost: 2,
        };
        write_check_raw(77, FLAG_PEEK, raw, &mut buf).unwrap();

        // Partial raw frame returns Ok(None).
        assert_eq!(decode_request(&buf[..buf.len() - 1]).unwrap(), None);

        let (decoded, consumed) = decode_request(&buf).unwrap().unwrap();
        assert_eq!(consumed, buf.len());
        assert_eq!(
            decoded,
            BinaryRequest::CheckRaw {
                req_id: 77,
                flags: FLAG_PEEK,
                body: raw,
            }
        );
    }

    #[test]
    fn binary_response_roundtrip() {
        let resp = BinaryResponse {
            req_id: 99,
            allowed: false,
            flags: pack_error_flags(ERR_CODE_ALGO_MISMATCH),
            remaining: 0,
            retry_after_ms: 250,
            reset_ms: 1_000,
        };
        let mut out = Vec::new();
        write_response(resp, &mut out);
        assert_eq!(out.len(), RESPONSE_LEN);
        let (decoded, n) = decode_response(&out).unwrap();
        assert_eq!(n, RESPONSE_LEN);
        assert_eq!(decoded, resp);
    }

    #[test]
    fn binary_rejects_bad_magic_version_and_op() {
        let mut bad = encode_ping(1);
        bad[0] = 0x00;
        assert_eq!(decode_request(&bad), Err(ProtoError::InvalidMagic(0x00)));

        let mut bad_ver = encode_ping(1);
        bad_ver[1] = 99;
        assert_eq!(
            decode_request(&bad_ver),
            Err(ProtoError::UnsupportedVersion(99))
        );

        let mut bad_op = encode_ping(1);
        bad_op[2] = 0x77;
        assert_eq!(decode_request(&bad_op), Err(ProtoError::UnknownOp(0x77)));
    }

    #[test]
    fn resp_cl_throttle_parse_and_reply_encoding() {
        let frame = b"*6\r\n$11\r\nCL.THROTTLE\r\n$6\r\nuser:1\r\n$2\r\n15\r\n$2\r\n30\r\n$2\r\n60\r\n$1\r\n2\r\n";
        // Partial frame returns Ok(None).
        assert_eq!(decode_command(&frame[..20]).unwrap(), None);

        let (cmd, n) = decode_command(frame).unwrap().unwrap();
        assert_eq!(n, frame.len());
        assert_eq!(
            cmd,
            RespCommand::ClThrottle {
                key: b"user:1",
                max_burst: 15,
                count_per_period: 30,
                period_sec: 60,
                quantity: 2,
            }
        );

        let mut out = Vec::new();
        encode_cl_throttle_reply(true, 16, 14, -1, 4, &mut out);
        assert_eq!(out, b"*5\r\n:0\r\n:16\r\n:14\r\n:-1\r\n:4\r\n");

        out.clear();
        encode_cl_throttle_reply(false, 16, 0, 2, 32, &mut out);
        assert_eq!(out, b"*5\r\n:1\r\n:16\r\n:0\r\n:2\r\n:32\r\n");
    }

    #[test]
    fn resp_inline_ping_and_pipelined_commands() {
        let buf = b"PING\r\n*2\r\n$4\r\nPING\r\n$5\r\nhello\r\nQUIT\r\n";
        let (c1, n1) = decode_command(buf).unwrap().unwrap();
        assert_eq!(c1, RespCommand::Ping(b""));
        let (c2, n2) = decode_command(&buf[n1..]).unwrap().unwrap();
        assert_eq!(c2, RespCommand::Ping(b"hello"));
        let (c3, n3) = decode_command(&buf[n1 + n2..]).unwrap().unwrap();
        assert_eq!(c3, RespCommand::Quit);
        assert_eq!(n1 + n2 + n3, buf.len());
    }

    #[allow(clippy::too_many_lines)]
    #[test]
    fn binary_phase3_lease_and_multi_check_roundtrip() {
        let mut buf = Vec::new();
        let res = ReserveRequest {
            key_hash: 111,
            limit: 100,
            period_ms: 10_000,
            burst: 50,
            estimated_cost: 20,
            ttl_ms: 500,
        };
        let set = SettleRequest {
            key_hash: 111,
            lease_id: 0x0101_0000_0000_0007,
            actual_cost: 12,
        };
        let acq = AcquireRequest {
            key_hash: 222,
            max_concurrency: 4,
            lease_ttl_ms: 1_000,
        };
        let rel = ReleaseRequest {
            key_hash: 222,
            lease_id: 0x0102_0000_0000_0009,
        };
        let rules = [
            MultiCheckRule {
                key_hash: 1,
                limit: 10,
                period_ms: 1_000,
                burst: 10,
                cost: 1,
                flags: 0,
            },
            MultiCheckRule {
                key_hash: 2,
                limit: 5,
                period_ms: 60_000,
                burst: 5,
                cost: 2,
                flags: FLAG_SLIDING_WINDOW,
            },
        ];

        buf.extend_from_slice(&encode_reserve(10, 0, res));
        buf.extend_from_slice(&encode_settle(11, set));
        buf.extend_from_slice(&encode_acquire(12, acq));
        buf.extend_from_slice(&encode_release(13, rel));
        write_multi_check(14, 0, &rules, &mut buf).unwrap();

        let (r1, n1) = decode_request(&buf).unwrap().unwrap();
        assert_eq!(
            r1,
            BinaryRequest::Reserve {
                req_id: 10,
                flags: 0,
                body: res
            }
        );
        let (r2, n2) = decode_request(&buf[n1..]).unwrap().unwrap();
        assert_eq!(
            r2,
            BinaryRequest::Settle {
                req_id: 11,
                body: set
            }
        );
        let (r3, n3) = decode_request(&buf[n1 + n2..]).unwrap().unwrap();
        assert_eq!(
            r3,
            BinaryRequest::Acquire {
                req_id: 12,
                body: acq
            }
        );
        let (r4, n4) = decode_request(&buf[n1 + n2 + n3..]).unwrap().unwrap();
        assert_eq!(
            r4,
            BinaryRequest::Release {
                req_id: 13,
                body: rel
            }
        );
        let (r5, n5) = decode_request(&buf[n1 + n2 + n3 + n4..]).unwrap().unwrap();
        match r5 {
            BinaryRequest::MultiCheck {
                req_id: 14,
                flags: 0,
                rules: slice,
            } => {
                assert_eq!(slice.len(), 2);
                assert_eq!(slice.get(0), Some(rules[0]));
                assert_eq!(slice.get(1), Some(rules[1]));
                assert_eq!(slice.get(2), None);
            }
            other => panic!("unexpected decoded request: {other:?}"),
        }
        assert_eq!(n1 + n2 + n3 + n4 + n5, buf.len());

        let lresp = LeaseResponse {
            base: BinaryResponse {
                req_id: 10,
                allowed: true,
                flags: 0,
                remaining: 30,
                retry_after_ms: 0,
                reset_ms: 2_000,
            },
            lease_id: 0x0101_0000_0000_0007,
        };
        let mut lout = Vec::new();
        write_lease_response(lresp, &mut lout);
        assert_eq!(lout.len(), LEASE_RESPONSE_LEN);
        assert_eq!(
            decode_lease_response(&lout),
            Some((lresp, LEASE_RESPONSE_LEN))
        );
    }

    #[test]
    fn yaml_rules_parse_and_descriptor_matching() {
        use super::envoy::{RateLimitDescriptor, rate_limit_descriptor::Entry};
        use super::rules::{
            RuleAlgorithm, RuleSet, RuleUnit, format_canonical_key, visit_canonical_key_parts,
        };

        let yaml = r"
domain: api
descriptors:
  - key: api_key
    rate_limit:
      unit: second
      requests_per_unit: 5
      burst: 10
      algorithm: gcra
  - key: path
    value: /v1/chat
    descriptors:
      - key: user_id
        rate_limit:
          unit: minute
          requests_per_unit: 60
          algorithm: sliding_window
";
        let rules = RuleSet::from_yaml_str(yaml).unwrap();
        assert_eq!(rules.domain_count(), 1);

        let desc1 = RateLimitDescriptor {
            entries: vec![Entry {
                key: "api_key".into(),
                value: "sk-123".into(),
            }],
            limit: None,
            hits_addend: None,
            is_negative_hits: false,
        };
        let m1 = rules.match_descriptor("api", &desc1).unwrap();
        assert_eq!(m1.limit.requests_per_unit, 5);
        assert_eq!(m1.limit.burst, 10);
        assert_eq!(m1.limit.unit, RuleUnit::Second);
        assert_eq!(m1.limit.algorithm, RuleAlgorithm::Gcra);
        assert_eq!(format_canonical_key("api", &desc1), "api|api_key=sk-123");

        let desc2 = RateLimitDescriptor {
            entries: vec![
                Entry {
                    key: "path".into(),
                    value: "/v1/chat".into(),
                },
                Entry {
                    key: "user_id".into(),
                    value: "u-9".into(),
                },
            ],
            limit: None,
            hits_addend: None,
            is_negative_hits: false,
        };
        let m2 = rules.match_descriptor("api", &desc2).unwrap();
        assert_eq!(m2.limit.requests_per_unit, 60);
        assert_eq!(m2.limit.unit, RuleUnit::Minute);
        assert_eq!(m2.limit.algorithm, RuleAlgorithm::SlidingWindow);
        let mut streamed = Vec::new();
        visit_canonical_key_parts("api", &desc2, |c| streamed.extend_from_slice(c));
        assert_eq!(streamed, b"api|path=/v1/chat|user_id=u-9");
        assert_eq!(
            format_canonical_key("api", &desc2),
            "api|path=/v1/chat|user_id=u-9"
        );

        // Unmatched descriptor returns None.
        let desc3 = RateLimitDescriptor {
            entries: vec![Entry {
                key: "path".into(),
                value: "/other".into(),
            }],
            limit: None,
            hits_addend: None,
            is_negative_hits: false,
        };
        assert!(rules.match_descriptor("api", &desc3).is_none());
    }
}
