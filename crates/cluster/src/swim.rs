//! Decentralized SWIM (Scalable Weakly-consistent Infection-style Process Group Membership)
//! over Tokio UDP with incarnation refutation, indirect `PING_REQ`, suspicion timeouts,
//! static seed joining, and DNS SRV / headless service discovery (ADR-0009).

use crate::config::{ClusterConfig, NodeId, PeerInfo};
use crate::fault::FaultInjector;
use crate::maglev::MaglevRing;
use arc_swap::ArcSwap;
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, oneshot, watch};
use tokio::task::JoinHandle;

const SWIM_MAGIC: [u8; 2] = [0x53, 0x57]; // "SW"
const SWIM_VERSION: u8 = 1;

const MSG_PING: u8 = 1;
const MSG_ACK: u8 = 2;
const MSG_PING_REQ: u8 = 3;
const MSG_LEAVE: u8 = 4;
const MSG_SYNC: u8 = 5;

const MAX_PIGGYBACK_ENTRIES: usize = 16;

/// Member lifecycle state in SWIM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MemberState {
    Alive = 0,
    Suspect = 1,
    Dead = 2,
}

impl MemberState {
    const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Alive),
            1 => Some(Self::Suspect),
            2 => Some(Self::Dead),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
struct MemberEntry {
    info: PeerInfo,
    incarnation: u64,
    state: MemberState,
    state_changed_at: Instant,
    gossip_count: u8,
}

#[derive(Debug, Clone)]
struct WireMember {
    info: PeerInfo,
    incarnation: u64,
    state: MemberState,
}

#[derive(Debug)]
struct SwimPacket {
    msg_type: u8,
    seq: u32,
    sender: PeerInfo,
    sender_incarnation: u64,
    target_addr: Option<SocketAddr>,
    members: Vec<WireMember>,
}

struct SwimShared {
    self_info: PeerInfo,
    socket: UdpSocket,
    ring: Arc<ArcSwap<MaglevRing>>,
    faults: Arc<FaultInjector>,
    members: Mutex<HashMap<NodeId, MemberEntry>>,
    pending_acks: Mutex<HashMap<u32, oneshot::Sender<()>>>,
    seq: AtomicU64,
    incarnation: AtomicU64,
    ring_epoch: AtomicU64,
    probe_interval: Duration,
    probe_timeout: Duration,
    suspect_timeout: Duration,
    indirect_checks: usize,
    seeds: Vec<SocketAddr>,
    dns_srv: Option<String>,
}

/// Handle to a running SWIM gossip membership engine.
#[derive(Debug)]
pub struct SwimMembership {
    local_gossip_addr: SocketAddr,
    shared: Arc<SwimShared>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl SwimMembership {
    /// Binds the SWIM UDP socket, initializes the local single-node Maglev ring, and spawns
    /// background receiver, probe/suspicion, and seed/DNS discovery tasks.
    pub async fn start(
        config: &ClusterConfig,
        ring: Arc<ArcSwap<MaglevRing>>,
        faults: Arc<FaultInjector>,
    ) -> io::Result<Self> {
        let socket = UdpSocket::bind(config.gossip_addr).await?;
        let local_gossip_addr = socket.local_addr()?;
        let self_info = PeerInfo {
            id: config.node_id.clone(),
            gossip_addr: local_gossip_addr,
            peer_addr: config.peer_addr,
            crdt_addr: config
                .crdt_addr
                .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)),
        };

        let mut initial_members = HashMap::new();
        initial_members.insert(
            self_info.id.clone(),
            MemberEntry {
                info: self_info.clone(),
                incarnation: 1,
                state: MemberState::Alive,
                state_changed_at: Instant::now(),
                gossip_count: 0,
            },
        );
        ring.store(Arc::new(MaglevRing::build(vec![self_info.clone()], 1)));

        let shared = Arc::new(SwimShared {
            self_info,
            socket,
            ring,
            faults,
            members: Mutex::new(initial_members),
            pending_acks: Mutex::new(HashMap::new()),
            seq: AtomicU64::new(1),
            incarnation: AtomicU64::new(1),
            ring_epoch: AtomicU64::new(1),
            probe_interval: Duration::from_millis(config.probe_interval_ms.max(20)),
            probe_timeout: Duration::from_millis(config.probe_timeout_ms.max(15)),
            suspect_timeout: Duration::from_millis(config.suspect_timeout_ms.max(50)),
            indirect_checks: config.indirect_checks.max(1),
            seeds: config.seeds.clone(),
            dns_srv: config.dns_srv.clone(),
        });

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let tasks = vec![
            spawn_recv_loop(Arc::clone(&shared), shutdown_rx.clone()),
            spawn_probe_loop(Arc::clone(&shared), shutdown_rx.clone()),
            spawn_discovery_loop(Arc::clone(&shared), shutdown_rx),
        ];

        Ok(Self {
            local_gossip_addr,
            shared,
            shutdown_tx,
            tasks: Mutex::new(tasks),
        })
    }

    /// Returns the actual bound UDP gossip socket address.
    #[inline]
    pub const fn local_gossip_addr(&self) -> SocketAddr {
        self.local_gossip_addr
    }

    /// Dynamically updates the advertised `crdt_addr` (when bound to an ephemeral port).
    pub async fn update_crdt_addr(&self, crdt_addr: SocketAddr) {
        let mut guard = self.shared.members.lock().await;
        if let Some(me) = guard.get_mut(&self.shared.self_info.id) {
            me.info.crdt_addr = crdt_addr;
            me.incarnation = self.shared.incarnation.fetch_add(1, Ordering::Relaxed) + 1;
            me.gossip_count = 0;
        }
        rebuild_ring_locked(&self.shared, &guard);
    }

    /// Returns the current live cluster members sorted by `NodeId`.
    pub fn live_members(&self) -> Vec<PeerInfo> {
        self.shared.ring.load().members().to_vec()
    }

    /// Gracefully broadcasts `MSG_LEAVE` to all known peers and stops background SWIM tasks.
    pub async fn leave_and_shutdown(&self) {
        let targets: Vec<SocketAddr> = {
            let mut guard = self.shared.members.lock().await;
            let inc = self.shared.incarnation.fetch_add(1, Ordering::Relaxed) + 1;
            if let Some(me) = guard.get_mut(&self.shared.self_info.id) {
                me.state = MemberState::Dead;
                me.incarnation = inc;
            }
            guard
                .values()
                .filter(|m| m.info.id != self.shared.self_info.id && m.state != MemberState::Dead)
                .map(|m| m.info.gossip_addr)
                .collect()
        };

        let inc = self.shared.incarnation.load(Ordering::Relaxed);
        let leave_pkt = SwimPacket {
            msg_type: MSG_LEAVE,
            seq: self.shared.next_seq(),
            sender: self.shared.self_info.clone(),
            sender_incarnation: inc,
            target_addr: None,
            members: vec![WireMember {
                info: self.shared.self_info.clone(),
                incarnation: inc,
                state: MemberState::Dead,
            }],
        };
        let encoded = encode_packet(&leave_pkt);
        for dst in targets {
            send_udp(&self.shared, dst, &encoded).await;
        }

        let _ = self.shutdown_tx.send(true);
        let handles: Vec<_> = self.tasks.lock().await.drain(..).collect();
        for t in handles {
            let _ = t.await;
        }
    }

    /// Abruptly terminates all SWIM tasks WITHOUT broadcasting `MSG_LEAVE` (simulates hard node crash).
    pub async fn crash_shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        let handles: Vec<_> = self.tasks.lock().await.drain(..).collect();
        for t in handles {
            t.abort();
            let _ = t.await;
        }
    }
}

impl std::fmt::Debug for SwimShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SwimShared")
            .field("self_info", &self.self_info)
            .finish_non_exhaustive()
    }
}

impl SwimShared {
    #[inline]
    fn next_seq(&self) -> u32 {
        self.seq.fetch_add(1, Ordering::Relaxed) as u32
    }
}

fn spawn_recv_loop(shared: Arc<SwimShared>, mut rx: watch::Receiver<bool>) -> JoinHandle<()> {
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
            let Some(pkt) = decode_packet(&buf[..len]) else {
                continue;
            };
            handle_packet(&shared, src_addr, pkt).await;
        }
    })
}

async fn handle_packet(shared: &Arc<SwimShared>, src_addr: SocketAddr, pkt: SwimPacket) {
    // Merge sender info + piggybacked member digests into local membership view.
    let sender_state = if pkt.msg_type == MSG_LEAVE {
        MemberState::Dead
    } else {
        MemberState::Alive
    };
    let mut incoming = pkt.members;
    incoming.push(WireMember {
        info: pkt.sender.clone(),
        incarnation: pkt.sender_incarnation,
        state: sender_state,
    });
    merge_members(shared, &incoming).await;

    match pkt.msg_type {
        MSG_PING => {
            let piggyback = collect_piggyback(shared, MAX_PIGGYBACK_ENTRIES).await;
            let ack = SwimPacket {
                msg_type: MSG_ACK,
                seq: pkt.seq,
                sender: current_self_info(shared).await,
                sender_incarnation: shared.incarnation.load(Ordering::Relaxed),
                target_addr: None,
                members: piggyback,
            };
            send_udp(shared, src_addr, &encode_packet(&ack)).await;
        }
        MSG_ACK => {
            let tx = shared.pending_acks.lock().await.remove(&pkt.seq);
            if let Some(tx) = tx {
                let _ = tx.send(());
            }
        }
        MSG_PING_REQ => {
            if let Some(target_addr) = pkt.target_addr {
                let s = Arc::clone(shared);
                let orig_seq = pkt.seq;
                tokio::spawn(async move {
                    if probe_direct(&s, target_addr).await {
                        let piggyback = collect_piggyback(&s, MAX_PIGGYBACK_ENTRIES).await;
                        let ack = SwimPacket {
                            msg_type: MSG_ACK,
                            seq: orig_seq,
                            sender: current_self_info(&s).await,
                            sender_incarnation: s.incarnation.load(Ordering::Relaxed),
                            target_addr: None,
                            members: piggyback,
                        };
                        send_udp(&s, src_addr, &encode_packet(&ack)).await;
                    }
                });
            }
        }
        MSG_SYNC => {
            let all = collect_all_members(shared).await;
            let reply = SwimPacket {
                msg_type: MSG_ACK,
                seq: pkt.seq,
                sender: current_self_info(shared).await,
                sender_incarnation: shared.incarnation.load(Ordering::Relaxed),
                target_addr: None,
                members: all,
            };
            send_udp(shared, src_addr, &encode_packet(&reply)).await;
        }
        _ => {}
    }
}

fn spawn_probe_loop(shared: Arc<SwimShared>, mut rx: watch::Receiver<bool>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(shared.probe_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut rr_index = 0usize;
        let mut tick_count = 0u64;

        loop {
            tokio::select! {
                _ = rx.changed() => break,
                _ = interval.tick() => {}
            }
            tick_count = tick_count.wrapping_add(1);

            // 1. Promote expired Suspect members -> Dead (and rebuild ring immediately).
            promote_expired_suspects(&shared).await;

            // 2. Pick next non-self Alive/Suspect member in round-robin order.
            let (target, helpers) = pick_probe_target_and_helpers(&shared, &mut rr_index).await;
            let Some(target) = target else {
                continue;
            };

            // 3. Direct PING; if timed out, try k indirect PING_REQs before marking Suspect.
            if !probe_direct(&shared, target.info.gossip_addr).await {
                let indirect_ok = probe_indirect(&shared, target.info.gossip_addr, &helpers).await;
                if !indirect_ok {
                    mark_suspect(&shared, &target.info.id, target.incarnation).await;
                }
            }

            // 4. Periodic full anti-entropy SYNC every 5 ticks to heal after packet loss or partition.
            if tick_count.is_multiple_of(5) {
                let all = collect_all_members(&shared).await;
                let sync_pkt = SwimPacket {
                    msg_type: MSG_SYNC,
                    seq: shared.next_seq(),
                    sender: current_self_info(&shared).await,
                    sender_incarnation: shared.incarnation.load(Ordering::Relaxed),
                    target_addr: None,
                    members: all,
                };
                send_udp(&shared, target.info.gossip_addr, &encode_packet(&sync_pkt)).await;
            }
        }
    })
}

fn spawn_discovery_loop(shared: Arc<SwimShared>, mut rx: watch::Receiver<bool>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(500));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            let mut targets = shared.seeds.clone();
            if let Some(ref srv_name) = shared.dns_srv {
                let discovered = resolve_dns_srv_or_host(srv_name).await;
                targets.extend(discovered);
            }

            let all = collect_all_members(&shared).await;
            let self_info = current_self_info(&shared).await;
            let inc = shared.incarnation.load(Ordering::Relaxed);
            for seed in targets {
                if seed == shared.self_info.gossip_addr {
                    continue;
                }
                let pkt = SwimPacket {
                    msg_type: MSG_SYNC,
                    seq: shared.next_seq(),
                    sender: self_info.clone(),
                    sender_incarnation: inc,
                    target_addr: None,
                    members: all.clone(),
                };
                send_udp(&shared, seed, &encode_packet(&pkt)).await;
            }

            tokio::select! {
                _ = rx.changed() => break,
                _ = interval.tick() => {}
            }
        }
    })
}

async fn probe_direct(shared: &Arc<SwimShared>, target_addr: SocketAddr) -> bool {
    let seq = shared.next_seq();
    let (tx, rx) = oneshot::channel();
    shared.pending_acks.lock().await.insert(seq, tx);

    let piggyback = collect_piggyback(shared, MAX_PIGGYBACK_ENTRIES).await;
    let ping = SwimPacket {
        msg_type: MSG_PING,
        seq,
        sender: current_self_info(shared).await,
        sender_incarnation: shared.incarnation.load(Ordering::Relaxed),
        target_addr: None,
        members: piggyback,
    };
    send_udp(shared, target_addr, &encode_packet(&ping)).await;

    let ok = tokio::time::timeout(shared.probe_timeout, rx)
        .await
        .is_ok_and(|res| res.is_ok());
    shared.pending_acks.lock().await.remove(&seq);
    ok
}

async fn probe_indirect(
    shared: &Arc<SwimShared>,
    target_addr: SocketAddr,
    helpers: &[SocketAddr],
) -> bool {
    if helpers.is_empty() {
        return false;
    }
    let seq = shared.next_seq();
    let (tx, rx) = oneshot::channel();
    shared.pending_acks.lock().await.insert(seq, tx);

    let piggyback = collect_piggyback(shared, MAX_PIGGYBACK_ENTRIES).await;
    let req = SwimPacket {
        msg_type: MSG_PING_REQ,
        seq,
        sender: current_self_info(shared).await,
        sender_incarnation: shared.incarnation.load(Ordering::Relaxed),
        target_addr: Some(target_addr),
        members: piggyback,
    };
    let encoded = encode_packet(&req);
    for &helper in helpers {
        send_udp(shared, helper, &encoded).await;
    }

    let ok = tokio::time::timeout(shared.probe_timeout * 2, rx)
        .await
        .is_ok_and(|res| res.is_ok());
    shared.pending_acks.lock().await.remove(&seq);
    ok
}

async fn send_udp(shared: &Arc<SwimShared>, dst: SocketAddr, data: &[u8]) {
    if shared.faults.should_drop_udp(dst) {
        return;
    }
    if let Some(delay) = shared.faults.one_way_delay() {
        tokio::time::sleep(delay).await;
    }
    let _ = shared.socket.send_to(data, dst).await;
}

async fn current_self_info(shared: &SwimShared) -> PeerInfo {
    let guard = shared.members.lock().await;
    guard
        .get(&shared.self_info.id)
        .map_or_else(|| shared.self_info.clone(), |m| m.info.clone())
}

async fn collect_piggyback(shared: &SwimShared, max: usize) -> Vec<WireMember> {
    let mut guard = shared.members.lock().await;
    let mut keys: Vec<NodeId> = guard.keys().cloned().collect();
    keys.sort_by_key(|k| guard.get(k).map_or(u8::MAX, |e| e.gossip_count));
    let mut out = Vec::with_capacity(max.min(keys.len()));
    for k in keys.into_iter().take(max) {
        if let Some(entry) = guard.get_mut(&k) {
            entry.gossip_count = entry.gossip_count.saturating_add(1);
            out.push(WireMember {
                info: entry.info.clone(),
                incarnation: entry.incarnation,
                state: entry.state,
            });
        }
    }
    out
}

async fn collect_all_members(shared: &SwimShared) -> Vec<WireMember> {
    let guard = shared.members.lock().await;
    guard
        .values()
        .map(|entry| WireMember {
            info: entry.info.clone(),
            incarnation: entry.incarnation,
            state: entry.state,
        })
        .collect()
}

async fn pick_probe_target_and_helpers(
    shared: &SwimShared,
    rr_index: &mut usize,
) -> (Option<MemberEntry>, Vec<SocketAddr>) {
    let guard = shared.members.lock().await;
    let mut candidates: Vec<MemberEntry> = guard
        .values()
        .filter(|m| m.info.id != shared.self_info.id && m.state != MemberState::Dead)
        .cloned()
        .collect();
    if candidates.is_empty() {
        return (None, Vec::new());
    }
    candidates.sort_by(|a, b| a.info.id.cmp(&b.info.id));
    let idx = *rr_index % candidates.len();
    *rr_index = rr_index.wrapping_add(1);
    let target = candidates[idx].clone();

    let helpers: Vec<SocketAddr> = candidates
        .iter()
        .filter(|m| m.info.id != target.info.id && m.state == MemberState::Alive)
        .take(shared.indirect_checks)
        .map(|m| m.info.gossip_addr)
        .collect();
    (Some(target), helpers)
}

async fn mark_suspect(shared: &SwimShared, node_id: &str, observed_inc: u64) {
    let mut guard = shared.members.lock().await;
    let Some(entry) = guard.get_mut(node_id) else {
        return;
    };
    if entry.state == MemberState::Alive && entry.incarnation <= observed_inc {
        entry.state = MemberState::Suspect;
        entry.state_changed_at = Instant::now();
        entry.gossip_count = 0;
    }
}

async fn promote_expired_suspects(shared: &SwimShared) {
    let mut guard = shared.members.lock().await;
    let now = Instant::now();
    let mut changed = false;
    for entry in guard.values_mut() {
        if entry.info.id != shared.self_info.id
            && entry.state == MemberState::Suspect
            && now.duration_since(entry.state_changed_at) >= shared.suspect_timeout
        {
            entry.state = MemberState::Dead;
            entry.state_changed_at = now;
            entry.gossip_count = 0;
            changed = true;
        }
    }
    if changed {
        rebuild_ring_locked(shared, &guard);
    }
}

async fn merge_members(shared: &SwimShared, incoming: &[WireMember]) {
    let mut guard = shared.members.lock().await;
    let mut topology_changed = false;
    let now = Instant::now();

    for wm in incoming {
        // Incarnation refutation if another node suspects or declares us dead.
        if wm.info.id == shared.self_info.id {
            if wm.state != MemberState::Alive {
                let cur_inc = shared.incarnation.load(Ordering::Relaxed);
                let new_inc = cur_inc.max(wm.incarnation).wrapping_add(1);
                shared.incarnation.store(new_inc, Ordering::Relaxed);
                if let Some(me) = guard.get_mut(&shared.self_info.id) {
                    me.incarnation = new_inc;
                    me.state = MemberState::Alive;
                    me.state_changed_at = now;
                    me.gossip_count = 0;
                }
            }
            continue;
        }

        match guard.get_mut(&wm.info.id) {
            None => {
                let is_live = wm.state != MemberState::Dead;
                guard.insert(
                    wm.info.id.clone(),
                    MemberEntry {
                        info: wm.info.clone(),
                        incarnation: wm.incarnation,
                        state: wm.state,
                        state_changed_at: now,
                        gossip_count: 0,
                    },
                );
                if is_live {
                    topology_changed = true;
                }
            }
            Some(existing) => {
                let was_live = existing.state != MemberState::Dead;
                let info_changed = existing.info != wm.info;
                let should_update = match wm.incarnation.cmp(&existing.incarnation) {
                    std::cmp::Ordering::Greater => true,
                    std::cmp::Ordering::Equal => {
                        // Within the same incarnation: Alive < Suspect < Dead.
                        (wm.state as u8) > (existing.state as u8)
                    }
                    std::cmp::Ordering::Less => false,
                };

                if should_update {
                    existing.info = wm.info.clone();
                    existing.incarnation = wm.incarnation;
                    existing.state = wm.state;
                    existing.state_changed_at = now;
                    existing.gossip_count = 0;
                    let now_live = existing.state != MemberState::Dead;
                    if was_live != now_live || info_changed {
                        topology_changed = true;
                    }
                }
            }
        }
    }

    if topology_changed {
        rebuild_ring_locked(shared, &guard);
    }
}

fn rebuild_ring_locked(shared: &SwimShared, guard: &HashMap<NodeId, MemberEntry>) {
    let live: Vec<PeerInfo> = guard
        .values()
        .filter(|m| m.state != MemberState::Dead)
        .map(|m| m.info.clone())
        .collect();
    let epoch = shared.ring_epoch.fetch_add(1, Ordering::Relaxed) + 1;
    shared.ring.store(Arc::new(MaglevRing::build(live, epoch)));
}

// =============================================================================
// Compact SWIM UDP Binary Wire Codec (fits within a single Ethernet MTU)
// =============================================================================

fn encode_packet(pkt: &SwimPacket) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(&SWIM_MAGIC);
    out.push(SWIM_VERSION);
    out.push(pkt.msg_type);
    out.extend_from_slice(&pkt.seq.to_le_bytes());
    out.extend_from_slice(&pkt.sender_incarnation.to_le_bytes());
    encode_peer_info(&pkt.sender, &mut out);
    match pkt.target_addr {
        Some(addr) => {
            out.push(1);
            encode_sockaddr(addr, &mut out);
        }
        None => out.push(0),
    }
    let count = pkt.members.len().min(u8::MAX as usize);
    out.push(count as u8);
    for m in pkt.members.iter().take(count) {
        encode_peer_info(&m.info, &mut out);
        out.extend_from_slice(&m.incarnation.to_le_bytes());
        out.push(m.state as u8);
    }
    out
}

fn decode_packet(buf: &[u8]) -> Option<SwimPacket> {
    if buf.len() < 16 || buf[0..2] != SWIM_MAGIC || buf[2] != SWIM_VERSION {
        return None;
    }
    let msg_type = buf[3];
    let seq = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
    let sender_incarnation = u64::from_le_bytes([
        buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
    ]);
    let mut pos = 16;
    let sender = decode_peer_info(buf, &mut pos)?;
    let has_target = *buf.get(pos)?;
    pos += 1;
    let target_addr = if has_target != 0 {
        Some(decode_sockaddr(buf, &mut pos)?)
    } else {
        None
    };
    let count = usize::from(*buf.get(pos)?);
    pos += 1;
    let mut members = Vec::with_capacity(count);
    for _ in 0..count {
        let info = decode_peer_info(buf, &mut pos)?;
        if pos + 9 > buf.len() {
            return None;
        }
        let incarnation = u64::from_le_bytes([
            buf[pos],
            buf[pos + 1],
            buf[pos + 2],
            buf[pos + 3],
            buf[pos + 4],
            buf[pos + 5],
            buf[pos + 6],
            buf[pos + 7],
        ]);
        pos += 8;
        let state = MemberState::from_u8(buf[pos])?;
        pos += 1;
        members.push(WireMember {
            info,
            incarnation,
            state,
        });
    }
    Some(SwimPacket {
        msg_type,
        seq,
        sender,
        sender_incarnation,
        target_addr,
        members,
    })
}

fn encode_peer_info(info: &PeerInfo, out: &mut Vec<u8>) {
    let id_bytes = info.id.as_bytes();
    let len = id_bytes.len().min(u8::MAX as usize);
    out.push(len as u8);
    out.extend_from_slice(&id_bytes[..len]);
    encode_sockaddr(info.gossip_addr, out);
    encode_sockaddr(info.peer_addr, out);
    encode_sockaddr(info.crdt_addr, out);
}

fn decode_peer_info(buf: &[u8], pos: &mut usize) -> Option<PeerInfo> {
    let id_len = usize::from(*buf.get(*pos)?);
    *pos += 1;
    if *pos + id_len > buf.len() {
        return None;
    }
    let id = core::str::from_utf8(&buf[*pos..*pos + id_len])
        .ok()?
        .to_string();
    *pos += id_len;
    let gossip_addr = decode_sockaddr(buf, pos)?;
    let peer_addr = decode_sockaddr(buf, pos)?;
    let crdt_addr = decode_sockaddr(buf, pos)?;
    Some(PeerInfo {
        id,
        gossip_addr,
        peer_addr,
        crdt_addr,
    })
}

fn encode_sockaddr(addr: SocketAddr, out: &mut Vec<u8>) {
    match addr {
        SocketAddr::V4(v4) => {
            out.push(4);
            out.extend_from_slice(&v4.ip().octets());
            out.extend_from_slice(&v4.port().to_le_bytes());
        }
        SocketAddr::V6(v6) => {
            out.push(6);
            out.extend_from_slice(&v6.ip().octets());
            out.extend_from_slice(&v6.port().to_le_bytes());
        }
    }
}

fn decode_sockaddr(buf: &[u8], pos: &mut usize) -> Option<SocketAddr> {
    let family = *buf.get(*pos)?;
    *pos += 1;
    match family {
        4 => {
            if *pos + 6 > buf.len() {
                return None;
            }
            let ip = Ipv4Addr::new(buf[*pos], buf[*pos + 1], buf[*pos + 2], buf[*pos + 3]);
            let port = u16::from_le_bytes([buf[*pos + 4], buf[*pos + 5]]);
            *pos += 6;
            Some(SocketAddr::new(IpAddr::V4(ip), port))
        }
        6 => {
            if *pos + 18 > buf.len() {
                return None;
            }
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&buf[*pos..*pos + 16]);
            let port = u16::from_le_bytes([buf[*pos + 16], buf[*pos + 17]]);
            *pos += 18;
            Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(octets)), port))
        }
        _ => None,
    }
}

// =============================================================================
// Minimal RFC 1035 DNS SRV + Hostname Discovery (Kubernetes / Docker Headless)
// =============================================================================

/// Resolves either a DNS SRV record (e.g., `_spleen._udp.svc.cluster.local`) via RFC 1035 UDP
/// query to the system resolver, or falls back to `host:port` headless DNS `A`/`AAAA` resolution.
pub async fn resolve_dns_srv_or_host(target: &str) -> Vec<SocketAddr> {
    // 1. If target includes `:port`, resolve directly via `tokio::net::lookup_host`.
    if target.contains(':')
        && let Ok(addrs) = tokio::net::lookup_host(target).await
    {
        return addrs.collect();
    }

    // 2. Otherwise query DNS SRV (QTYPE = 33) against system nameserver from `/etc/resolv.conf`.
    let Some(ns) = read_system_nameserver() else {
        return Vec::new();
    };
    let Ok(srv_targets) = query_dns_srv(ns, target).await else {
        return Vec::new();
    };

    let mut resolved = Vec::new();
    for (host, port) in srv_targets {
        if let Ok(addrs) = tokio::net::lookup_host((host.as_str(), port)).await {
            resolved.extend(addrs);
        }
    }
    resolved
}

fn read_system_nameserver() -> Option<SocketAddr> {
    let contents = std::fs::read_to_string("/etc/resolv.conf").ok()?;
    for line in contents.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("nameserver")
            && let Ok(ip) = rest.trim().parse::<IpAddr>()
        {
            return Some(SocketAddr::new(ip, 53));
        }
    }
    None
}

async fn query_dns_srv(nameserver: SocketAddr, qname: &str) -> io::Result<Vec<(String, u16)>> {
    let bind_addr = match nameserver {
        SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
        SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
    };
    let sock = UdpSocket::bind(bind_addr).await?;
    let query = build_dns_srv_query(qname);
    sock.send_to(&query, nameserver).await?;

    let mut resp = [0u8; 1024];
    let (len, _) = tokio::time::timeout(Duration::from_millis(500), sock.recv_from(&mut resp))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "DNS SRV query timed out"))??;
    Ok(parse_dns_srv_response(&resp[..len]))
}

/// Builds a standard RFC 1035 DNS query for QTYPE=SRV (33), QCLASS=IN (1).
pub(crate) fn build_dns_srv_query(qname: &str) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(64);
    pkt.extend_from_slice(&[0x53, 0x50]); // Transaction ID
    pkt.extend_from_slice(&[0x01, 0x00]); // Standard query, recursion desired
    pkt.extend_from_slice(&[0x00, 0x01]); // QDCOUNT = 1
    pkt.extend_from_slice(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00]); // AN/NS/AR = 0
    for label in qname.trim_end_matches('.').split('.') {
        let bytes = label.as_bytes();
        let l = bytes.len().min(63);
        pkt.push(l as u8);
        pkt.extend_from_slice(&bytes[..l]);
    }
    pkt.push(0); // root label
    pkt.extend_from_slice(&33u16.to_be_bytes()); // QTYPE = SRV
    pkt.extend_from_slice(&1u16.to_be_bytes()); // QCLASS = IN
    pkt
}

/// Parses SRV `(target_host, port)` records from a raw RFC 1035 DNS response.
pub(crate) fn parse_dns_srv_response(buf: &[u8]) -> Vec<(String, u16)> {
    let mut out = Vec::new();
    if buf.len() < 12 {
        return out;
    }
    let qdcount = u16::from_be_bytes([buf[4], buf[5]]);
    let ancount = u16::from_be_bytes([buf[6], buf[7]]);
    let mut pos = 12usize;

    for _ in 0..qdcount {
        if skip_dns_name(buf, &mut pos).is_none() || pos + 4 > buf.len() {
            return out;
        }
        pos += 4;
    }

    for _ in 0..ancount {
        if skip_dns_name(buf, &mut pos).is_none() || pos + 10 > buf.len() {
            return out;
        }
        let rtype = u16::from_be_bytes([buf[pos], buf[pos + 1]]);
        let rdlength = usize::from(u16::from_be_bytes([buf[pos + 8], buf[pos + 9]]));
        pos += 10;
        if pos + rdlength > buf.len() {
            return out;
        }
        if rtype == 33 && rdlength >= 7 {
            let port = u16::from_be_bytes([buf[pos + 4], buf[pos + 5]]);
            let mut target_pos = pos + 6;
            if let Some(target) = read_dns_name(buf, &mut target_pos, 0)
                && !target.is_empty()
            {
                out.push((target, port));
            }
        }
        pos += rdlength;
    }
    out
}

fn skip_dns_name(buf: &[u8], pos: &mut usize) -> Option<()> {
    loop {
        let len = *buf.get(*pos)?;
        if len == 0 {
            *pos += 1;
            return Some(());
        }
        if (len & 0xC0) == 0xC0 {
            if *pos + 2 > buf.len() {
                return None;
            }
            *pos += 2;
            return Some(());
        }
        *pos += 1 + usize::from(len);
        if *pos > buf.len() {
            return None;
        }
    }
}

fn read_dns_name(buf: &[u8], pos: &mut usize, depth: u8) -> Option<String> {
    if depth > 8 {
        return None;
    }
    let mut labels = Vec::new();
    loop {
        let len = *buf.get(*pos)?;
        if len == 0 {
            *pos += 1;
            break;
        }
        if (len & 0xC0) == 0xC0 {
            let b2 = *buf.get(*pos + 1)?;
            let ptr = usize::from(u16::from_be_bytes([len & 0x3F, b2]));
            *pos += 2;
            let mut sub_pos = ptr;
            let suffix = read_dns_name(buf, &mut sub_pos, depth + 1)?;
            if !suffix.is_empty() {
                labels.push(suffix);
            }
            break;
        }
        *pos += 1;
        let end = *pos + usize::from(len);
        if end > buf.len() {
            return None;
        }
        labels.push(core::str::from_utf8(&buf[*pos..end]).ok()?.to_string());
        *pos = end;
    }
    Some(labels.join("."))
}
