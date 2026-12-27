//! Persistent multiplexed TCP peer mesh with lock-free connection lookup, concurrent
//! pipeline submission, and adaptive sub-millisecond micro-batching reusing `crates/proto`
//! zero-copy binary frames (ADR-0009).

use crate::fault::FaultInjector;
use arc_swap::ArcSwap;
use spleen_proto::binary::{
    self, BinaryResponse, CHECK_FRAME_LEN, CheckRequest, FLAG_FORWARDED, LEASE_GRANT_FRAME_LEN,
    LeaseGrantRequest, RESPONSE_LEN,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};

/// Error returned when a remote peer RPC cannot be completed within the 1-hop budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerError {
    Partitioned,
    Unreachable,
    Timeout,
}

enum OutboundFrame {
    Check([u8; CHECK_FRAME_LEN]),
    LeaseGrant([u8; LEASE_GRANT_FRAME_LEN]),
}

impl OutboundFrame {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Check(b) => b,
            Self::LeaseGrant(b) => b,
        }
    }
}

struct PendingCall {
    req_id: u32,
    frame: OutboundFrame,
    reply_tx: oneshot::Sender<Result<BinaryResponse, PeerError>>,
}

/// Handle to an in-flight peer RPC that was already enqueued onto the persistent peer TCP
/// connection without blocking the caller's decode loop.
#[derive(Debug)]
pub struct PendingPeerRpc {
    peer_addr: SocketAddr,
    rx: Result<oneshot::Receiver<Result<BinaryResponse, PeerError>>, PeerError>,
    rpc_timeout: Duration,
    faults: Arc<FaultInjector>,
}

impl PendingPeerRpc {
    /// Awaits the peer's response within the configured 1-hop RPC timeout budget.
    pub async fn wait(self) -> Result<BinaryResponse, PeerError> {
        let rx = self.rx?;
        if let Some(rtt) = self.faults.full_rtt_delay() {
            tokio::time::sleep(rtt).await;
            if self.faults.is_partitioned(self.peer_addr) {
                return Err(PeerError::Partitioned);
            }
        }
        match tokio::time::timeout(self.rpc_timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(PeerError::Unreachable),
            Err(_) => Err(PeerError::Timeout),
        }
    }
}

type ConnMap = HashMap<SocketAddr, mpsc::Sender<PendingCall>>;

/// Persistent multiplexed TCP peer connection pool with lock-free hot-path lookup and
/// adaptive micro-batched outbound writes.
#[derive(Debug)]
pub struct PeerMesh {
    /// Lock-free snapshot for hot-path `SocketAddr -> mpsc::Sender` lookups.
    conns_fast: ArcSwap<ConnMap>,
    /// Serializes infrequent peer connection creation / eviction updates to `conns_fast`.
    conns_write: AsyncMutex<()>,
    next_req_id: AtomicU32,
    batch_flush: Duration,
    max_batch_size: usize,
    rpc_timeout: Duration,
    faults: Arc<FaultInjector>,
}

impl PeerMesh {
    /// Creates a new peer mesh with micro-batch flush window `batch_flush_us` and `rpc_timeout_ms`.
    pub fn new(
        batch_flush_us: u64,
        max_batch_size: usize,
        rpc_timeout_ms: u64,
        faults: Arc<FaultInjector>,
    ) -> Self {
        Self {
            conns_fast: ArcSwap::from_pointee(HashMap::new()),
            conns_write: AsyncMutex::new(()),
            next_req_id: AtomicU32::new(1),
            batch_flush: Duration::from_micros(batch_flush_us),
            max_batch_size: max_batch_size.max(1),
            rpc_timeout: Duration::from_millis(rpc_timeout_ms.max(10)),
            faults,
        }
    }

    /// Enqueues an `OP_CHECK` to `peer_addr` with `FLAG_FORWARDED` set without waiting for the
    /// remote response, enabling pipelined callers to fan out an entire batch concurrently.
    pub async fn start_forward_check(
        &self,
        peer_addr: SocketAddr,
        flags: u8,
        body: CheckRequest,
    ) -> PendingPeerRpc {
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let frame = binary::encode_check(req_id, flags | FLAG_FORWARDED, body);
        self.enqueue_rpc(peer_addr, req_id, OutboundFrame::Check(frame))
            .await
    }

    /// Enqueues an `OP_LEASE_GRANT` to `peer_addr` without waiting for the remote response.
    pub async fn start_lease_grant(
        &self,
        peer_addr: SocketAddr,
        flags: u8,
        body: LeaseGrantRequest,
    ) -> PendingPeerRpc {
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let frame = binary::encode_lease_grant(req_id, flags | FLAG_FORWARDED, body);
        self.enqueue_rpc(peer_addr, req_id, OutboundFrame::LeaseGrant(frame))
            .await
    }

    /// Forwards a single `OP_CHECK` to `peer_addr` with `FLAG_FORWARDED` set (strict 1-hop budget).
    pub async fn forward_check(
        &self,
        peer_addr: SocketAddr,
        flags: u8,
        body: CheckRequest,
    ) -> Result<BinaryResponse, PeerError> {
        self.start_forward_check(peer_addr, flags, body)
            .await
            .wait()
            .await
    }

    /// Requests an adaptive hot-key token lease (`OP_LEASE_GRANT`) from `peer_addr`.
    pub async fn request_lease_grant(
        &self,
        peer_addr: SocketAddr,
        flags: u8,
        body: LeaseGrantRequest,
    ) -> Result<BinaryResponse, PeerError> {
        self.start_lease_grant(peer_addr, flags, body)
            .await
            .wait()
            .await
    }

    async fn enqueue_rpc(
        &self,
        peer_addr: SocketAddr,
        req_id: u32,
        frame: OutboundFrame,
    ) -> PendingPeerRpc {
        if self.faults.is_partitioned(peer_addr) {
            return PendingPeerRpc {
                peer_addr,
                rx: Err(PeerError::Partitioned),
                rpc_timeout: self.rpc_timeout,
                faults: Arc::clone(&self.faults),
            };
        }

        let tx = self.get_or_spawn_peer_sender(peer_addr).await;
        let (reply_tx, reply_rx) = oneshot::channel();
        let call = PendingCall {
            req_id,
            frame,
            reply_tx,
        };

        let rx = if tx.try_send(call).is_ok() {
            Ok(reply_rx)
        } else {
            // Channel full or worker exited; drop cached sender so next call reconnects cleanly.
            self.remove_peer_sender(peer_addr).await;
            Err(PeerError::Unreachable)
        };

        PendingPeerRpc {
            peer_addr,
            rx,
            rpc_timeout: self.rpc_timeout,
            faults: Arc::clone(&self.faults),
        }
    }

    #[inline]
    async fn get_or_spawn_peer_sender(&self, peer_addr: SocketAddr) -> mpsc::Sender<PendingCall> {
        // Hot path: lock-free ArcSwap lookup.
        {
            let snap = self.conns_fast.load();
            if let Some(existing) = snap.get(&peer_addr)
                && !existing.is_closed()
            {
                return existing.clone();
            }
        }

        // Cold path: spawn new persistent peer worker and publish updated snapshot.
        let _guard = self.conns_write.lock().await;
        let snap = self.conns_fast.load();
        if let Some(existing) = snap.get(&peer_addr)
            && !existing.is_closed()
        {
            return existing.clone();
        }
        let (tx, rx) = mpsc::channel(16_384);
        let mut next_map = (**snap).clone();
        next_map.insert(peer_addr, tx.clone());
        self.conns_fast.store(Arc::new(next_map));

        let batch_flush = self.batch_flush;
        let max_batch_size = self.max_batch_size;
        let faults = Arc::clone(&self.faults);
        tokio::spawn(run_peer_connection(
            peer_addr,
            rx,
            batch_flush,
            max_batch_size,
            faults,
        ));
        tx
    }

    async fn remove_peer_sender(&self, peer_addr: SocketAddr) {
        let _guard = self.conns_write.lock().await;
        let snap = self.conns_fast.load();
        if snap.contains_key(&peer_addr) {
            let mut next_map = (**snap).clone();
            next_map.remove(&peer_addr);
            self.conns_fast.store(Arc::new(next_map));
        }
    }
}

type InflightMap = HashMap<u32, oneshot::Sender<Result<BinaryResponse, PeerError>>>;

#[allow(clippy::too_many_lines)]
async fn run_peer_connection(
    peer_addr: SocketAddr,
    mut rx: mpsc::Receiver<PendingCall>,
    batch_flush: Duration,
    max_batch_size: usize,
    faults: Arc<FaultInjector>,
) {
    let mut first_pending: Option<PendingCall> = None;

    loop {
        let first = match first_pending.take() {
            Some(c) => c,
            None => match rx.recv().await {
                Some(c) => c,
                None => return,
            },
        };

        if faults.is_partitioned(peer_addr) {
            let _ = first.reply_tx.send(Err(PeerError::Partitioned));
            drain_pending(&mut rx, PeerError::Partitioned);
            continue;
        }

        let Ok(Ok(stream)) =
            tokio::time::timeout(Duration::from_millis(150), TcpStream::connect(peer_addr)).await
        else {
            let _ = first.reply_tx.send(Err(PeerError::Unreachable));
            drain_pending(&mut rx, PeerError::Unreachable);
            continue;
        };
        let _ = stream.set_nodelay(true);
        let (mut read_half, mut write_half) = stream.into_split();

        let inflight: Arc<StdMutex<InflightMap>> =
            Arc::new(StdMutex::new(HashMap::with_capacity(max_batch_size * 4)));
        let reader_inflight = Arc::clone(&inflight);

        let reader = tokio::spawn(async move {
            let mut buf = vec![0u8; 64 * 1024];
            let mut filled = 0usize;
            let mut decoded: Vec<BinaryResponse> = Vec::with_capacity(max_batch_size);
            loop {
                let n = match read_half.read(&mut buf[filled..]).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                filled += n;
                let mut cursor = 0usize;
                decoded.clear();
                while filled - cursor >= RESPONSE_LEN {
                    if let Some((resp, consumed)) = binary::decode_response(&buf[cursor..filled]) {
                        cursor += consumed;
                        decoded.push(resp);
                    } else {
                        break;
                    }
                }
                if cursor > 0 {
                    if cursor < filled {
                        buf.copy_within(cursor..filled, 0);
                    }
                    filled -= cursor;
                }
                if !decoded.is_empty() {
                    let mut map = reader_inflight
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    for resp in decoded.drain(..) {
                        if let Some(tx) = map.remove(&resp.req_id) {
                            let _ = tx.send(Ok(resp));
                        }
                    }
                }
            }
            let mut map = reader_inflight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(PeerError::Unreachable));
            }
        });

        let mut write_buf = Vec::with_capacity(max_batch_size * LEASE_GRANT_FRAME_LEN);
        let mut batch = Vec::with_capacity(max_batch_size);
        batch.push(first);

        'connected: loop {
            // Drain everything already queued on this peer channel immediately.
            while batch.len() < max_batch_size {
                match rx.try_recv() {
                    Ok(next) => batch.push(next),
                    Err(_) => break,
                }
            }

            // Adaptive sub-millisecond micro-batching:
            // Tokio's timer wheel has 1 ms resolution, so calling `tokio::time::timeout(150us)`
            // stalls single requests for >= 1 ms. Instead, for sub-ms flush windows we yield to
            // let concurrent tasks finish pushing their pipelined frames and keep coalescing as
            // long as new frames arrive within `batch_flush`, flushing immediately once quiet.
            if batch.len() < max_batch_size && !batch_flush.is_zero() {
                if batch_flush < Duration::from_millis(1) {
                    let deadline = std::time::Instant::now() + batch_flush;
                    while batch.len() < max_batch_size && std::time::Instant::now() < deadline {
                        let before = batch.len();
                        tokio::task::yield_now().await;
                        while batch.len() < max_batch_size {
                            match rx.try_recv() {
                                Ok(next) => batch.push(next),
                                Err(_) => break,
                            }
                        }
                        if batch.len() == before {
                            break;
                        }
                    }
                } else {
                    let deadline = tokio::time::Instant::now() + batch_flush;
                    while batch.len() < max_batch_size {
                        match rx.try_recv() {
                            Ok(next) => batch.push(next),
                            Err(mpsc::error::TryRecvError::Empty) => {
                                let remaining =
                                    deadline.saturating_duration_since(tokio::time::Instant::now());
                                if remaining.is_zero() {
                                    break;
                                }
                                match tokio::time::timeout(remaining, rx.recv()).await {
                                    Ok(Some(next)) => batch.push(next),
                                    Ok(None) => {
                                        fail_batch(&mut batch, PeerError::Unreachable);
                                        reader.abort();
                                        return;
                                    }
                                    Err(_) => break,
                                }
                            }
                            Err(mpsc::error::TryRecvError::Disconnected) => {
                                fail_batch(&mut batch, PeerError::Unreachable);
                                reader.abort();
                                return;
                            }
                        }
                    }
                }
            }

            if faults.is_partitioned(peer_addr) {
                fail_batch(&mut batch, PeerError::Partitioned);
                break 'connected;
            }

            write_buf.clear();
            {
                let mut map = inflight
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for call in batch.drain(..) {
                    write_buf.extend_from_slice(call.frame.as_slice());
                    map.insert(call.req_id, call.reply_tx);
                }
            }

            if write_half.write_all(&write_buf).await.is_err() {
                break 'connected;
            }

            // Wait for the next request on this persistent connection.
            if let Some(next) = rx.recv().await {
                batch.push(next);
            } else {
                reader.abort();
                return;
            }
        }

        reader.abort();
        let mut map = inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (_, tx) in map.drain() {
            let _ = tx.send(Err(PeerError::Unreachable));
        }
    }
}

fn fail_batch(batch: &mut Vec<PendingCall>, err: PeerError) {
    for call in batch.drain(..) {
        let _ = call.reply_tx.send(Err(err));
    }
}

fn drain_pending(rx: &mut mpsc::Receiver<PendingCall>, err: PeerError) {
    while let Ok(call) = rx.try_recv() {
        let _ = call.reply_tx.send(Err(err));
    }
}
