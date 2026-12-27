//! Cluster configuration, peer identity, degradation policies, and hot-key mode settings
//! (ADR-0009, ADR-0010).

use std::net::SocketAddr;

/// Unique cluster member identifier.
pub type NodeId = String;

/// Network endpoints advertised by each cluster member over SWIM gossip.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PeerInfo {
    pub id: NodeId,
    /// UDP address for SWIM gossip probes and membership dissemination.
    pub gossip_addr: SocketAddr,
    /// TCP address for persistent multiplexed 1-hop forwarding & token lease grants.
    pub peer_addr: SocketAddr,
    /// UDP address for opt-in Delta-CRDT PN-Counter broadcasts (`0.0.0.0:0` when disabled).
    pub crdt_addr: SocketAddr,
}

/// Partition / unreachable-owner degradation policy (ADR-0009).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DegradationMode {
    /// Default: evaluate locally against `limit / max(1, live_peers)` while owner is unreachable.
    #[default]
    LocalFallback,
    /// Allow requests when the owning peer is unreachable.
    FailOpen,
    /// Deny requests when the owning peer is unreachable.
    FailClosed,
}

impl DegradationMode {
    /// Parses CLI flag values (`local-fallback`, `fail-open`, `fail-closed`).
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "local-fallback" | "local_fallback" | "local" => Ok(Self::LocalFallback),
            "fail-open" | "fail_open" | "open" => Ok(Self::FailOpen),
            "fail-closed" | "fail_closed" | "closed" => Ok(Self::FailClosed),
            other => Err(format!(
                "invalid degradation mode '{other}' (expected local-fallback, fail-open, or fail-closed)"
            )),
        }
    }
}

/// Hot-key scaling mode (ADR-0010).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HotKeyMode {
    /// Default: Adaptive Token Leasing (bounded overshoot, p99 < 1ms locally).
    #[default]
    AdaptiveLease,
    /// Opt-in: Eventual Delta-CRDT PN-Counter UDP broadcasts every 10–25ms.
    EventualCrdt,
    /// Disable hot-key acceleration; always strict 1-hop consistent-hash route.
    Disabled,
}

impl HotKeyMode {
    /// Parses CLI flag values (`adaptive-lease`, `eventual-crdt`, `disabled`).
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "adaptive-lease" | "adaptive_lease" | "lease" => Ok(Self::AdaptiveLease),
            "eventual-crdt" | "eventual_crdt" | "crdt" => Ok(Self::EventualCrdt),
            "disabled" | "strict" | "off" => Ok(Self::Disabled),
            other => Err(format!(
                "invalid hot-key mode '{other}' (expected adaptive-lease, eventual-crdt, or disabled)"
            )),
        }
    }
}

/// Configuration for adaptive hot-key detection, token leasing, and Delta-CRDT broadcasts.
#[derive(Debug, Clone)]
pub struct HotKeyConfig {
    pub mode: HotKeyMode,
    /// Local request count per `sketch_window_ms` above which a key is promoted as hot.
    pub threshold_count: u32,
    /// Heavy-hitter Count-Min Sketch decay window in milliseconds (default: `1000`).
    pub sketch_window_ms: u64,
    /// Relative TTL in milliseconds for granted token leases (default: `100`).
    pub lease_ttl_ms: u32,
    /// Upper bound on tokens requested per single lease grant (bounds cluster overshoot).
    pub max_lease_tokens: u32,
    /// Delta-CRDT UDP broadcast flush interval in milliseconds (default: `15`, spec: 10–25ms).
    pub crdt_flush_ms: u64,
}

impl Default for HotKeyConfig {
    fn default() -> Self {
        Self {
            mode: HotKeyMode::AdaptiveLease,
            threshold_count: 20,
            sketch_window_ms: 1_000,
            lease_ttl_ms: 100,
            max_lease_tokens: 16,
            crdt_flush_ms: 15,
        }
    }
}

/// Full clustering configuration for a `spleen` node (ADR-0009, ADR-0010).
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub node_id: NodeId,
    /// Local UDP bind address for SWIM gossip.
    pub gossip_addr: SocketAddr,
    /// Advertised TCP address where other peers forward binary requests (normally `listen_addr`).
    pub peer_addr: SocketAddr,
    /// Optional UDP bind address for Delta-CRDT broadcasts (bound automatically if `EventualCrdt`).
    pub crdt_addr: Option<SocketAddr>,
    /// Static seed gossip addresses (`host:port`).
    pub seeds: Vec<SocketAddr>,
    /// Optional DNS SRV / headless service name for dynamic peer discovery (e.g. `_spleen._udp.svc.local`).
    pub dns_srv: Option<String>,
    /// SWIM direct probe interval in milliseconds (default: `200`).
    pub probe_interval_ms: u64,
    /// SWIM probe ACK timeout in milliseconds (default: `150`).
    pub probe_timeout_ms: u64,
    /// SWIM suspicion-to-dead promotion timeout in milliseconds (default: `1000`).
    pub suspect_timeout_ms: u64,
    /// Number of indirect `PING_REQ` helpers per failed direct probe (default: `2`).
    pub indirect_checks: usize,
    /// Outbound TCP peer micro-batching flush window in microseconds (default: `150`, spec: 100–250µs).
    pub batch_flush_us: u64,
    /// Maximum frames per outbound peer micro-batch before immediate flush (default: `64`).
    pub max_batch_size: usize,
    /// Peer RPC timeout in milliseconds before triggering degradation (default: `250`).
    pub peer_rpc_timeout_ms: u64,
    /// Degradation policy when an owning peer is unreachable or times out.
    pub degradation_mode: DegradationMode,
    /// Adaptive hot-key leasing & Delta-CRDT configuration.
    pub hot_key: HotKeyConfig,
}

impl ClusterConfig {
    /// Creates a `ClusterConfig` with production defaults for `node_id`, `gossip_addr`, and `peer_addr`.
    pub fn new(node_id: impl Into<String>, gossip_addr: SocketAddr, peer_addr: SocketAddr) -> Self {
        Self {
            node_id: node_id.into(),
            gossip_addr,
            peer_addr,
            crdt_addr: None,
            seeds: Vec::new(),
            dns_srv: None,
            probe_interval_ms: 200,
            probe_timeout_ms: 150,
            suspect_timeout_ms: 1_000,
            indirect_checks: 2,
            batch_flush_us: 150,
            max_batch_size: 256,
            peer_rpc_timeout_ms: 250,
            degradation_mode: DegradationMode::LocalFallback,
            hot_key: HotKeyConfig::default(),
        }
    }
}
