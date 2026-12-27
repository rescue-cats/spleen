//! Pluggable fault-injection harness for deterministic cluster chaos testing
//! (packet loss, artificial RTT, and simulated split-brain partitions).
//!
//! When inactive (production default), every check is a single relaxed `AtomicBool` load.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Shared fault-injection controller for SWIM UDP, peer TCP forwarding, and Delta-CRDT UDP.
#[derive(Debug)]
pub struct FaultInjector {
    enabled: AtomicBool,
    packet_loss_pct: AtomicU64,
    rtt_ms: AtomicU64,
    rng_state: AtomicU64,
    blocked_peers: RwLock<HashSet<SocketAddr>>,
}

impl Default for FaultInjector {
    fn default() -> Self {
        Self::new()
    }
}

impl FaultInjector {
    /// Creates a disabled (zero-overhead) `FaultInjector`.
    pub fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            packet_loss_pct: AtomicU64::new(0),
            rtt_ms: AtomicU64::new(0),
            rng_state: AtomicU64::new(0x9E37_79B9_7F4A_7C15),
            blocked_peers: RwLock::new(HashSet::new()),
        }
    }

    /// Configures simulated UDP packet loss percentage (`0..=100`).
    pub fn set_packet_loss_pct(&self, pct: u8) {
        let clamped = u64::from(pct.min(100));
        self.packet_loss_pct.store(clamped, Ordering::Relaxed);
        self.recompute_enabled();
    }

    /// Configures artificial symmetric network RTT delay in milliseconds (`0` = none).
    pub fn set_rtt_ms(&self, rtt_ms: u64) {
        self.rtt_ms.store(rtt_ms, Ordering::Relaxed);
        self.recompute_enabled();
    }

    /// Simulates a network partition blocking all traffic to/from `addr`.
    pub fn block_peer(&self, addr: SocketAddr) {
        if let Ok(mut guard) = self.blocked_peers.write() {
            guard.insert(addr);
        }
        self.enabled.store(true, Ordering::Release);
    }

    /// Heals a simulated partition for `addr`.
    pub fn unblock_peer(&self, addr: SocketAddr) {
        if let Ok(mut guard) = self.blocked_peers.write() {
            guard.remove(&addr);
        }
        self.recompute_enabled();
    }

    /// Clears all blocked peers, packet loss, and artificial RTT.
    pub fn clear_all(&self) {
        self.packet_loss_pct.store(0, Ordering::Relaxed);
        self.rtt_ms.store(0, Ordering::Relaxed);
        if let Ok(mut guard) = self.blocked_peers.write() {
            guard.clear();
        }
        self.enabled.store(false, Ordering::Release);
    }

    /// Returns `true` if `addr` is currently partitioned away from this node.
    #[inline]
    pub fn is_partitioned(&self, addr: SocketAddr) -> bool {
        if !self.enabled.load(Ordering::Relaxed) {
            return false;
        }
        self.blocked_peers
            .read()
            .is_ok_and(|set| set.contains(&addr))
    }

    /// Returns `true` if a UDP packet to/from `addr` should be dropped (partition or loss %).
    #[inline]
    pub fn should_drop_udp(&self, addr: SocketAddr) -> bool {
        if !self.enabled.load(Ordering::Relaxed) {
            return false;
        }
        if self.is_partitioned(addr) {
            return true;
        }
        let loss = self.packet_loss_pct.load(Ordering::Relaxed);
        if loss == 0 {
            return false;
        }
        if loss >= 100 {
            return true;
        }
        (self.next_rand() % 100) < loss
    }

    /// Returns one-way delay (`rtt_ms / 2`) or full RTT when injecting latency on remote RPCs.
    #[inline]
    pub fn one_way_delay(&self) -> Option<Duration> {
        if !self.enabled.load(Ordering::Relaxed) {
            return None;
        }
        let rtt = self.rtt_ms.load(Ordering::Relaxed);
        if rtt == 0 {
            None
        } else {
            Some(Duration::from_millis((rtt / 2).max(1)))
        }
    }

    /// Returns full configured artificial RTT delay for TCP RPC round-trips.
    #[inline]
    pub fn full_rtt_delay(&self) -> Option<Duration> {
        if !self.enabled.load(Ordering::Relaxed) {
            return None;
        }
        let rtt = self.rtt_ms.load(Ordering::Relaxed);
        if rtt == 0 {
            None
        } else {
            Some(Duration::from_millis(rtt))
        }
    }

    fn recompute_enabled(&self) {
        let has_loss = self.packet_loss_pct.load(Ordering::Relaxed) > 0;
        let has_rtt = self.rtt_ms.load(Ordering::Relaxed) > 0;
        let has_blocked = self.blocked_peers.read().is_ok_and(|s| !s.is_empty());
        self.enabled
            .store(has_loss || has_rtt || has_blocked, Ordering::Release);
    }

    #[inline]
    fn next_rand(&self) -> u64 {
        let mut cur = self.rng_state.load(Ordering::Relaxed);
        loop {
            let next = cur
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            match self.rng_state.compare_exchange_weak(
                cur,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return next >> 16,
                Err(actual) => cur = actual,
            }
        }
    }
}
