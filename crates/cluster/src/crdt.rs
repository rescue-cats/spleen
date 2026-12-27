//! Opt-In Eventual Delta-CRDT PN-Counter UDP Broadcast Store (ADR-0010).
//!
//! - Hot path: strictly lock-free fixed-size 4-way slot table (`8192` active CRDT keys,
//!   zero hot-path heap allocations).
//! - Background flusher: every `10–25ms` (`crdt_flush_ms`), packs dirty `(key_hash, window_id,
//!   local_count)` tuples into compact UDP packets and broadcasts them to live SWIM peers.
//! - Merge semantics: idempotent, commutative, associative G/PN-Counter `max` per `(key_hash,
//!   window_id, node_id)`, updating `slot.remote_sum` atomically for O(1) hot-path reads.

use crate::config::NodeId;
use crate::fault::FaultInjector;
use crate::maglev::MaglevRing;
use arc_swap::ArcSwap;
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;

const CRDT_MAGIC: [u8; 2] = [0x43, 0x52]; // "CR"
const CRDT_VERSION: u8 = 1;
const CRDT_BUCKETS: usize = 2048;
const CRDT_WAYS: usize = 4; // 8192 pre-allocated CRDT slots
const MAX_ENTRIES_PER_PACKET: usize = 48; // 48 * 24B = 1152B < 1500B MTU

/// Decision returned by a local Delta-CRDT counter check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrdtDecision {
    pub allowed: bool,
    pub remaining: u32,
    pub retry_after_ms: u32,
    pub reset_ms: u32,
}

struct CrdtSlot {
    key_hash: AtomicU64,
    window_id: AtomicU64,
    local_count: AtomicU64,
    remote_sum: AtomicU64,
    dirty: AtomicBool,
}

impl CrdtSlot {
    const fn empty() -> Self {
        Self {
            key_hash: AtomicU64::new(0),
            window_id: AtomicU64::new(0),
            local_count: AtomicU64::new(0),
            remote_sum: AtomicU64::new(0),
            dirty: AtomicBool::new(false),
        }
    }
}

type RemoteCounters = HashMap<(u64, u64), HashMap<NodeId, u64>>;

struct CrdtShared {
    self_id: NodeId,
    slots: Box<[[CrdtSlot; CRDT_WAYS]; CRDT_BUCKETS]>,
    /// Background-only per-peer PN-Counter state for idempotent `max` merges.
    remote_state: Mutex<RemoteCounters>,
    socket: UdpSocket,
    ring: Arc<ArcSwap<MaglevRing>>,
    faults: Arc<FaultInjector>,
    flush_interval: Duration,
    packets_sent: AtomicU64,
    packets_received: AtomicU64,
}

/// Running opt-in Delta-CRDT PN-Counter UDP replicator.
pub struct DeltaCrdtStore {
    local_addr: SocketAddr,
    shared: Arc<CrdtShared>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl std::fmt::Debug for DeltaCrdtStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaCrdtStore")
            .field("local_addr", &self.local_addr)
            .field("packets_sent", &self.packets_sent())
            .field("packets_received", &self.packets_received())
            .finish_non_exhaustive()
    }
}

impl DeltaCrdtStore {
    /// Binds the Delta-CRDT UDP socket and spawns background receiver & 10–25ms flush broadcaster.
    pub async fn start(
        self_id: NodeId,
        bind_addr: SocketAddr,
        flush_ms: u64,
        ring: Arc<ArcSwap<MaglevRing>>,
        faults: Arc<FaultInjector>,
    ) -> io::Result<Self> {
        let socket = UdpSocket::bind(bind_addr).await?;
        let local_addr = socket.local_addr()?;

        let mut vec = Vec::with_capacity(CRDT_BUCKETS);
        for _ in 0..CRDT_BUCKETS {
            vec.push([
                CrdtSlot::empty(),
                CrdtSlot::empty(),
                CrdtSlot::empty(),
                CrdtSlot::empty(),
            ]);
        }
        let slots: Box<[[CrdtSlot; CRDT_WAYS]; CRDT_BUCKETS]> = vec
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!());

        let shared = Arc::new(CrdtShared {
            self_id,
            slots,
            remote_state: Mutex::new(HashMap::new()),
            socket,
            ring,
            faults,
            flush_interval: Duration::from_millis(flush_ms.clamp(5, 250)),
            packets_sent: AtomicU64::new(0),
            packets_received: AtomicU64::new(0),
        });

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let tasks = vec![
            spawn_crdt_recv_loop(Arc::clone(&shared), shutdown_rx.clone()),
            spawn_crdt_flush_loop(Arc::clone(&shared), shutdown_rx),
        ];

        Ok(Self {
            local_addr,
            shared,
            shutdown_tx,
            tasks: Mutex::new(tasks),
        })
    }

    #[inline]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    #[inline]
    pub fn packets_sent(&self) -> u64 {
        self.shared.packets_sent.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn packets_received(&self) -> u64 {
        self.shared.packets_received.load(Ordering::Relaxed)
    }

    /// Lock-free hot-path evaluation against the local + merged remote PN-Counter sum.
    #[inline]
    pub fn check_and_increment(
        &self,
        key_hash: u64,
        limit: u32,
        period_ms: u32,
        cost: u32,
        now_ms: u64,
    ) -> CrdtDecision {
        if limit == 0 || period_ms == 0 || cost > limit {
            return CrdtDecision {
                allowed: false,
                remaining: 0,
                retry_after_ms: u32::MAX,
                reset_ms: 0,
            };
        }
        let period = u64::from(period_ms);
        let window_id = now_ms / period;
        let reset_ms = (period - (now_ms % period)) as u32;

        let slot = locate_or_claim_slot(&self.shared.slots, key_hash, window_id);
        let remote = slot.remote_sum.load(Ordering::Acquire);
        let limit_u64 = u64::from(limit);
        let cost_u64 = u64::from(cost);

        let mut cur_local = slot.local_count.load(Ordering::Acquire);
        loop {
            let total_after = cur_local.saturating_add(remote).saturating_add(cost_u64);
            if total_after > limit_u64 {
                let used = cur_local.saturating_add(remote);
                let remaining = limit.saturating_sub(u32::try_from(used).unwrap_or(u32::MAX));
                return CrdtDecision {
                    allowed: false,
                    remaining,
                    retry_after_ms: reset_ms.max(1),
                    reset_ms,
                };
            }
            if cost == 0 {
                let used = cur_local.saturating_add(remote);
                let remaining = limit.saturating_sub(u32::try_from(used).unwrap_or(u32::MAX));
                return CrdtDecision {
                    allowed: true,
                    remaining,
                    retry_after_ms: 0,
                    reset_ms,
                };
            }
            let next_local = cur_local + cost_u64;
            match slot.local_count.compare_exchange_weak(
                cur_local,
                next_local,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    slot.dirty.store(true, Ordering::Release);
                    let remaining =
                        limit.saturating_sub(u32::try_from(total_after).unwrap_or(u32::MAX));
                    return CrdtDecision {
                        allowed: true,
                        remaining,
                        retry_after_ms: 0,
                        reset_ms,
                    };
                }
                Err(actual) => cur_local = actual,
            }
        }
    }

    /// Returns the currently observed cluster-wide count (`local + merged remote`) for `(key_hash, window_id)`.
    pub fn observed_count(&self, key_hash: u64, window_id: u64) -> u64 {
        let bucket = &self.shared.slots[crdt_bucket_idx(key_hash)];
        for slot in bucket {
            if slot.key_hash.load(Ordering::Acquire) == key_hash
                && slot.window_id.load(Ordering::Acquire) == window_id
            {
                return slot
                    .local_count
                    .load(Ordering::Acquire)
                    .saturating_add(slot.remote_sum.load(Ordering::Acquire));
            }
        }
        0
    }

    /// Stops background Delta-CRDT UDP tasks cleanly.
    pub async fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        let handles: Vec<_> = self.tasks.lock().await.drain(..).collect();
        for t in handles {
            t.abort();
            let _ = t.await;
        }
    }
}

#[inline]
fn crdt_bucket_idx(key_hash: u64) -> usize {
    ((key_hash ^ (key_hash >> 33)) as usize) & (CRDT_BUCKETS - 1)
}

#[inline]
fn locate_or_claim_slot(
    slots: &[[CrdtSlot; CRDT_WAYS]; CRDT_BUCKETS],
    key_hash: u64,
    window_id: u64,
) -> &CrdtSlot {
    let bucket = &slots[crdt_bucket_idx(key_hash)];
    // Fast-path hit check.
    for slot in bucket {
        if slot.key_hash.load(Ordering::Acquire) == key_hash {
            let cur_win = slot.window_id.load(Ordering::Acquire);
            if cur_win == window_id {
                return slot;
            }
            if window_id > cur_win
                && slot
                    .window_id
                    .compare_exchange(cur_win, window_id, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                slot.local_count.store(0, Ordering::Release);
                slot.remote_sum.store(0, Ordering::Release);
                slot.dirty.store(false, Ordering::Release);
            }
            return slot;
        }
    }

    // Claim empty or oldest-window slot.
    let mut victim = &bucket[0];
    let mut oldest_win = u64::MAX;
    for slot in bucket {
        let kh = slot.key_hash.load(Ordering::Acquire);
        if kh == 0 {
            victim = slot;
            break;
        }
        let w = slot.window_id.load(Ordering::Acquire);
        if w < oldest_win {
            oldest_win = w;
            victim = slot;
        }
    }
    victim.key_hash.store(key_hash, Ordering::Release);
    victim.window_id.store(window_id, Ordering::Release);
    victim.local_count.store(0, Ordering::Release);
    victim.remote_sum.store(0, Ordering::Release);
    victim.dirty.store(false, Ordering::Release);
    victim
}

fn spawn_crdt_flush_loop(shared: Arc<CrdtShared>, mut rx: watch::Receiver<bool>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(shared.flush_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut dirty_batch: Vec<(u64, u64, u64)> = Vec::with_capacity(MAX_ENTRIES_PER_PACKET);

        loop {
            tokio::select! {
                _ = rx.changed() => break,
                _ = interval.tick() => {}
            }

            dirty_batch.clear();
            for bucket in &*shared.slots {
                for slot in bucket {
                    if slot.dirty.swap(false, Ordering::AcqRel) {
                        let kh = slot.key_hash.load(Ordering::Acquire);
                        let win = slot.window_id.load(Ordering::Acquire);
                        let cnt = slot.local_count.load(Ordering::Acquire);
                        if kh != 0 && cnt > 0 {
                            dirty_batch.push((kh, win, cnt));
                        }
                    }
                }
            }

            if dirty_batch.is_empty() {
                continue;
            }

            let ring = shared.ring.load();
            let peers: Vec<SocketAddr> = ring
                .members()
                .iter()
                .filter(|p| p.id != shared.self_id && p.crdt_addr.port() != 0)
                .map(|p| p.crdt_addr)
                .collect();
            if peers.is_empty() {
                continue;
            }

            for chunk in dirty_batch.chunks(MAX_ENTRIES_PER_PACKET) {
                let pkt = encode_crdt_packet(&shared.self_id, chunk);
                for &dst in &peers {
                    if shared.faults.should_drop_udp(dst) {
                        continue;
                    }
                    if let Some(delay) = shared.faults.one_way_delay() {
                        tokio::time::sleep(delay).await;
                    }
                    if shared.socket.send_to(&pkt, dst).await.is_ok() {
                        shared.packets_sent.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
    })
}

fn spawn_crdt_recv_loop(shared: Arc<CrdtShared>, mut rx: watch::Receiver<bool>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut buf = vec![0u8; 4096];
        loop {
            let recv = tokio::select! {
                _ = rx.changed() => break,
                res = shared.socket.recv_from(&mut buf) => res,
            };
            let Ok((len, src_addr)) = recv else {
                continue;
            };
            if shared.faults.should_drop_udp(src_addr) {
                continue;
            }
            let Some((sender_id, entries)) = decode_crdt_packet(&buf[..len]) else {
                continue;
            };
            if sender_id == shared.self_id {
                continue;
            }
            shared.packets_received.fetch_add(1, Ordering::Relaxed);

            let mut guard = shared.remote_state.lock().await;
            for (key_hash, window_id, remote_cnt) in entries {
                let peer_map = guard.entry((key_hash, window_id)).or_default();
                let cur = peer_map.entry(sender_id.clone()).or_insert(0);
                // Idempotent CRDT G/PN-Counter merge: monotonic max per peer!
                if remote_cnt > *cur {
                    *cur = remote_cnt;
                }
                let remote_sum: u64 = peer_map.values().copied().sum();
                let slot = locate_or_claim_slot(&shared.slots, key_hash, window_id);
                if slot.window_id.load(Ordering::Acquire) == window_id {
                    slot.remote_sum.store(remote_sum, Ordering::Release);
                }
            }
            // Bound remote_state memory by evicting stale windows if map grows large.
            if guard.len() > CRDT_BUCKETS * CRDT_WAYS {
                guard.clear();
            }
        }
    })
}

pub(crate) fn encode_crdt_packet(sender_id: &str, entries: &[(u64, u64, u64)]) -> Vec<u8> {
    let id_bytes = sender_id.as_bytes();
    let id_len = id_bytes.len().min(u8::MAX as usize);
    let count = entries.len().min(u16::MAX as usize);
    let mut out = Vec::with_capacity(6 + id_len + count * 24);
    out.extend_from_slice(&CRDT_MAGIC);
    out.push(CRDT_VERSION);
    out.push(id_len as u8);
    out.extend_from_slice(&id_bytes[..id_len]);
    out.extend_from_slice(&(count as u16).to_le_bytes());
    for &(kh, win, cnt) in entries.iter().take(count) {
        out.extend_from_slice(&kh.to_le_bytes());
        out.extend_from_slice(&win.to_le_bytes());
        out.extend_from_slice(&cnt.to_le_bytes());
    }
    out
}

pub(crate) type CrdtDeltaEntry = (u64, u64, u64);

pub(crate) fn decode_crdt_packet(buf: &[u8]) -> Option<(String, Vec<CrdtDeltaEntry>)> {
    if buf.len() < 6 || buf[0..2] != CRDT_MAGIC || buf[2] != CRDT_VERSION {
        return None;
    }
    let id_len = usize::from(buf[3]);
    let mut pos = 4;
    if pos + id_len + 2 > buf.len() {
        return None;
    }
    let sender_id = core::str::from_utf8(&buf[pos..pos + id_len])
        .ok()?
        .to_string();
    pos += id_len;
    let count = usize::from(u16::from_le_bytes([buf[pos], buf[pos + 1]]));
    pos += 2;
    if pos + count * 24 > buf.len() {
        return None;
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let kh = u64::from_le_bytes(buf[pos..pos + 8].try_into().ok()?);
        let win = u64::from_le_bytes(buf[pos + 8..pos + 16].try_into().ok()?);
        let cnt = u64::from_le_bytes(buf[pos + 16..pos + 24].try_into().ok()?);
        pos += 24;
        entries.push((kh, win, cnt));
    }
    Some((sender_id, entries))
}
