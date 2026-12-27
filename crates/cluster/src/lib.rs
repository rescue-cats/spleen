#![forbid(unsafe_code)]
//! `spleen-cluster`: Redis-free SWIM gossip membership, Maglev O(1) consistent hashing,
//! multiplexed persistent TCP 1-hop forwarding, Adaptive Hot-Key Token Leasing, and opt-in
//! Delta-CRDT PN-Counter UDP broadcasts (Phase 4, ADR-0001, ADR-0009, ADR-0010).
//!
//! Domain boundary (ADR-0001): depends only on `spleen-proto` framing and narrow domain
//! DTOs without accessing raw `Slot` or `Bucket` layouts in `spleen-engine`.

pub mod config;
pub mod coordinator;
pub mod crdt;
pub mod fault;
pub mod hotkey;
pub mod maglev;
pub mod peer_mesh;
pub mod swim;

pub use config::{ClusterConfig, DegradationMode, HotKeyConfig, HotKeyMode, NodeId, PeerInfo};
pub use coordinator::{ClusterNode, ClusterStats, FastRouteOutcome, PendingRoute, RouteOutcome};
pub use crdt::{CrdtDecision, DeltaCrdtStore};
pub use fault::FaultInjector;
pub use hotkey::{HeavyHitterSketch, LeaseConsumeOutcome, TokenLeaseCache};
pub use maglev::{MAGLEV_TABLE_SIZE, MaglevRing};
pub use peer_mesh::{PeerError, PeerMesh};
pub use swim::{MemberState, SwimMembership, resolve_dns_srv_or_host};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn make_peer(name: &str, port: u16) -> PeerInfo {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
        PeerInfo {
            id: name.to_string(),
            gossip_addr: addr,
            peer_addr: addr,
            crdt_addr: addr,
        }
    }

    #[test]
    fn maglev_uniformity_determinism_and_minimal_churn_on_middle_node_removal() {
        let peers5 = vec![
            make_peer("node-1", 7001),
            make_peer("node-2", 7002),
            make_peer("node-3", 7003),
            make_peer("node-4", 7004),
            make_peer("node-5", 7005),
        ];
        // Reversed input order must yield identical ring assignments.
        let mut rev = peers5.clone();
        rev.reverse();
        let ring_a = MaglevRing::build(peers5.clone(), 1);
        let ring_b = MaglevRing::build(rev, 1);

        let mut counts: HashMap<String, usize> = HashMap::new();
        let total_keys = 100_000u64;
        for k in 1..=total_keys {
            let kh = k.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let oa = ring_a.owner(kh).unwrap();
            let ob = ring_b.owner(kh).unwrap();
            assert_eq!(oa.id, ob.id, "Maglev must be order-independent");
            *counts.entry(oa.id.clone()).or_default() += 1;
        }

        // Each of 5 nodes should own ~20,000 keys (within ±3% uniformity).
        for (id, cnt) in &counts {
            assert!(
                *cnt > 19_400 && *cnt < 20_600,
                "node {id} skewed outside uniformity bound: {cnt}"
            );
        }

        // Remove middle node `node-3` (unlike Jump Consistent Hash which remaps ~50% of keys,
        // Maglev must remap only ~20% (~1/5) of keys!).
        let peers4: Vec<PeerInfo> = peers5.into_iter().filter(|p| p.id != "node-3").collect();
        let ring4 = MaglevRing::build(peers4, 2);

        let mut moved = 0u64;
        for k in 1..=total_keys {
            let kh = k.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            if ring_a.owner(kh).unwrap().id != ring4.owner(kh).unwrap().id {
                moved += 1;
            }
        }
        // ~20% moved (allow generous 18%..24% margin; Jump Hash would be ~40–50%).
        assert!(
            moved > 18_000 && moved < 24_000,
            "expected ~1/5 (~20k) churn on middle node removal, observed {moved}"
        );
    }

    #[test]
    fn heavy_hitter_sketch_and_token_lease_cache_hot_path() {
        let sketch = HeavyHitterSketch::new(10, 1_000);
        let hot_key = 0xDEAD_BEEF_1234_5678;
        let mut became_hot = false;
        for _ in 0..10 {
            let (_, is_hot) = sketch.record(hot_key, 1, 100);
            became_hot = is_hot;
        }
        assert!(became_hot);

        // After decay window elapses, counts halve smoothly.
        let (est_after_decay, _) = sketch.record(hot_key, 1, 1_200);
        assert!(
            est_after_decay <= 7,
            "expected halved count, got {est_after_decay}"
        );

        // Token lease cache: install 8 tokens, serve locally, trigger prefetch at <= 25% (2 tokens).
        let cache = TokenLeaseCache::new();
        cache.install_grant(hot_key, 8, 500, 1_000, 100);
        let mut saw_prefetch = false;
        for i in 0..8 {
            match cache.try_consume(hot_key, 1, 150) {
                LeaseConsumeOutcome::Hit {
                    remaining,
                    needs_prefetch,
                    ..
                } => {
                    assert_eq!(remaining, 7 - i);
                    if needs_prefetch {
                        saw_prefetch = true;
                    }
                }
                LeaseConsumeOutcome::Miss => panic!("expected lease hit at i={i}"),
            }
        }
        assert!(saw_prefetch, "prefetch must trigger at low-watermark");
        assert_eq!(
            cache.try_consume(hot_key, 1, 150),
            LeaseConsumeOutcome::Miss
        );

        // Expired relative TTL returns Miss cleanly.
        cache.install_grant(hot_key, 10, 500, 1_000, 100);
        assert_eq!(
            cache.try_consume(hot_key, 1, 501),
            LeaseConsumeOutcome::Miss
        );
    }

    #[test]
    fn dns_srv_wire_query_and_response_parser() {
        let q = swim::build_dns_srv_query("_spleen._udp.svc.cluster.local");
        assert!(q.len() > 16);

        // Build a minimal RFC 1035 response containing 1 SRV record pointing to `n1.local:7946`.
        let mut resp = Vec::new();
        resp.extend_from_slice(&[0x53, 0x50, 0x81, 0x80]); // ID + flags
        resp.extend_from_slice(&[0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00]); // QD=0, AN=1
        // Answer RR: root name (0), TYPE=SRV(33), CLASS=IN(1), TTL=60, RDLENGTH
        resp.push(0);
        resp.extend_from_slice(&33u16.to_be_bytes());
        resp.extend_from_slice(&1u16.to_be_bytes());
        resp.extend_from_slice(&60u32.to_be_bytes());
        let mut rdata = Vec::new();
        rdata.extend_from_slice(&10u16.to_be_bytes()); // priority
        rdata.extend_from_slice(&100u16.to_be_bytes()); // weight
        rdata.extend_from_slice(&7946u16.to_be_bytes()); // port
        rdata.extend_from_slice(&[2, b'n', b'1', 5, b'l', b'o', b'c', b'a', b'l', 0]);
        resp.extend_from_slice(&(rdata.len() as u16).to_be_bytes());
        resp.extend_from_slice(&rdata);

        let parsed = swim::parse_dns_srv_response(&resp);
        assert_eq!(parsed, vec![("n1.local".to_string(), 7946)]);
    }

    #[test]
    fn crdt_packet_roundtrip() {
        let entries = vec![(0x1111, 42, 7), (0x2222, 43, 19)];
        let encoded = crdt::encode_crdt_packet("node-a", &entries);
        let (sender, decoded) = crdt::decode_crdt_packet(&encoded).unwrap();
        assert_eq!(sender, "node-a");
        assert_eq!(decoded, entries);
    }
}
