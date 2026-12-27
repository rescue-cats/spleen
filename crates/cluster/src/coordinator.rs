//! High-level `ClusterNode` coordinator combining SWIM membership, Maglev O(1) ring,
//! multiplexed 1-hop TCP forwarding, Adaptive Hot-Key Token Leasing, opt-in Delta-CRDTs,
//! and graceful partition degradation (ADR-0009, ADR-0010).

use crate::config::{ClusterConfig, DegradationMode, HotKeyMode, NodeId, PeerInfo};
use crate::crdt::DeltaCrdtStore;
use crate::fault::FaultInjector;
use crate::hotkey::{HeavyHitterSketch, LeaseConsumeOutcome, TokenLeaseCache};
use crate::maglev::MaglevRing;
use crate::peer_mesh::{PeerMesh, PendingPeerRpc};
use crate::swim::SwimMembership;
use arc_swap::ArcSwap;
use spleen_proto::binary::{
    BinaryResponse, CheckRequest, FLAG_CONSUME, FLAG_FORWARDED, FLAG_PEEK, FLAG_REFUND,
    LeaseGrantRequest,
};
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Snapshot of cluster routing, leasing, CRDT, and degradation counters for Prometheus `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClusterStats {
    pub live_members: usize,
    pub ring_epoch: u64,
    pub forwarded_requests: u64,
    pub local_lease_hits: u64,
    pub lease_grants_fetched: u64,
    pub crdt_requests: u64,
    pub degraded_fallbacks: u64,
    pub degraded_fail_open: u64,
    pub degraded_fail_closed: u64,
}

#[derive(Debug, Default)]
struct ClusterCounters {
    forwarded_requests: AtomicU64,
    local_lease_hits: AtomicU64,
    lease_grants_fetched: AtomicU64,
    crdt_requests: AtomicU64,
    degraded_fallbacks: AtomicU64,
    degraded_fail_open: AtomicU64,
    degraded_fail_closed: AtomicU64,
}

/// Action returned by `ClusterNode::route_check` instructing `spleen-server` how to complete
/// the request without coupling `spleen-cluster` to `spleen-engine`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteOutcome {
    /// Execute locally on `Engine` (either this node owns `key_hash`, the request already hopped
    /// once via `FLAG_FORWARDED`, or `DegradationMode::LocalFallback` applied scaled limits).
    ExecuteLocal { limit: u32, burst: u32 },
    /// Already resolved via local hot-key token lease, Delta-CRDT counter, remote 1-hop owner,
    /// or fail-open/fail-closed degradation.
    Resolved(BinaryResponse),
}

/// Immediate outcome of `ClusterNode::start_route_check` enabling pipelined callers to enqueue
/// all remote peer RPCs in a batch concurrently before awaiting their responses.
#[derive(Debug)]
pub enum FastRouteOutcome {
    /// Execute locally on `Engine` immediately.
    ExecuteLocal { limit: u32, burst: u32 },
    /// Already resolved locally (hot-key token lease hit or Delta-CRDT counter).
    Resolved(BinaryResponse),
    /// Remote 1-hop peer RPC has been enqueued onto `PeerMesh`; await via `PendingRoute::finish`.
    Pending(PendingRoute),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingRouteKind {
    ForwardCheck,
    LeaseGrant,
}

/// In-flight remote cluster route enqueued onto `PeerMesh`.
#[derive(Debug)]
pub struct PendingRoute {
    req_id: u32,
    body: CheckRequest,
    live_peers: usize,
    kind: PendingRouteKind,
    rpc: PendingPeerRpc,
}

impl PendingRoute {
    /// Returns the original client `req_id` associated with this pending route.
    #[inline]
    pub const fn req_id(&self) -> u32 {
        self.req_id
    }

    /// Awaits the enqueued remote peer RPC and applies lease installation or degradation fallback.
    pub async fn finish(self, cluster: &ClusterNode) -> RouteOutcome {
        match self.kind {
            PendingRouteKind::ForwardCheck => match self.rpc.wait().await {
                Ok(mut resp) => {
                    resp.req_id = self.req_id;
                    RouteOutcome::Resolved(resp)
                }
                Err(_) => cluster.apply_degradation(self.req_id, self.body, self.live_peers),
            },
            PendingRouteKind::LeaseGrant => match self.rpc.wait().await {
                Ok(resp) => {
                    let granted = resp.remaining;
                    if resp.allowed && granted >= self.body.cost {
                        let leftover = granted - self.body.cost;
                        if leftover > 0 {
                            let arrived_ms = cluster.monotonic_ms();
                            let exp_ms = arrived_ms
                                .saturating_add(u64::from(cluster.config.hot_key.lease_ttl_ms));
                            cluster.leases.install_grant(
                                self.body.key_hash,
                                leftover,
                                exp_ms,
                                resp.reset_ms,
                                arrived_ms,
                            );
                        }
                        return RouteOutcome::Resolved(BinaryResponse {
                            req_id: self.req_id,
                            allowed: true,
                            flags: 0,
                            remaining: leftover,
                            retry_after_ms: 0,
                            reset_ms: resp.reset_ms,
                        });
                    }
                    RouteOutcome::Resolved(BinaryResponse {
                        req_id: self.req_id,
                        allowed: false,
                        flags: resp.flags,
                        remaining: 0,
                        retry_after_ms: resp.retry_after_ms.max(1),
                        reset_ms: resp.reset_ms,
                    })
                }
                Err(_) => cluster.apply_degradation(self.req_id, self.body, self.live_peers),
            },
        }
    }
}

/// Running Redis-free cluster coordinator (`Send + Sync`).
#[derive(Debug)]
pub struct ClusterNode {
    config: ClusterConfig,
    started_at: Instant,
    ring: Arc<ArcSwap<MaglevRing>>,
    swim: SwimMembership,
    mesh: Arc<PeerMesh>,
    sketch: Arc<HeavyHitterSketch>,
    leases: Arc<TokenLeaseCache>,
    crdt: Option<Arc<DeltaCrdtStore>>,
    faults: Arc<FaultInjector>,
    counters: Arc<ClusterCounters>,
}

impl ClusterNode {
    /// Starts SWIM gossip, optional Delta-CRDT UDP replicator, and peer TCP forwarding mesh.
    pub async fn start(config: ClusterConfig) -> io::Result<Self> {
        Self::start_with_faults(config, Arc::new(FaultInjector::new())).await
    }

    /// Starts the cluster node with an explicit shared `FaultInjector` (for fault-injection tests).
    pub async fn start_with_faults(
        config: ClusterConfig,
        faults: Arc<FaultInjector>,
    ) -> io::Result<Self> {
        let ring = Arc::new(ArcSwap::from_pointee(MaglevRing::empty()));
        let swim = SwimMembership::start(&config, Arc::clone(&ring), Arc::clone(&faults)).await?;

        let crdt = if config.hot_key.mode == HotKeyMode::EventualCrdt || config.crdt_addr.is_some()
        {
            let bind_addr = config
                .crdt_addr
                .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
            let store = DeltaCrdtStore::start(
                config.node_id.clone(),
                bind_addr,
                config.hot_key.crdt_flush_ms,
                Arc::clone(&ring),
                Arc::clone(&faults),
            )
            .await?;
            swim.update_crdt_addr(store.local_addr()).await;
            Some(Arc::new(store))
        } else {
            None
        };

        let mesh = Arc::new(PeerMesh::new(
            config.batch_flush_us,
            config.max_batch_size,
            config.peer_rpc_timeout_ms,
            Arc::clone(&faults),
        ));
        let sketch = Arc::new(HeavyHitterSketch::new(
            config.hot_key.threshold_count,
            config.hot_key.sketch_window_ms,
        ));
        let leases = Arc::new(TokenLeaseCache::new());

        Ok(Self {
            config,
            started_at: Instant::now(),
            ring,
            swim,
            mesh,
            sketch,
            leases,
            crdt,
            faults,
            counters: Arc::new(ClusterCounters::default()),
        })
    }

    #[inline]
    fn monotonic_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis() as u64
    }

    /// Local node ID.
    #[inline]
    pub fn node_id(&self) -> &NodeId {
        &self.config.node_id
    }

    /// Bound UDP SWIM gossip address.
    #[inline]
    pub const fn gossip_addr(&self) -> SocketAddr {
        self.swim.local_gossip_addr()
    }

    /// Bound UDP Delta-CRDT address, if enabled.
    #[inline]
    pub fn crdt_addr(&self) -> Option<SocketAddr> {
        self.crdt.as_ref().map(|c| c.local_addr())
    }

    /// Access to the node's `FaultInjector` handle for deterministic chaos tests.
    #[inline]
    pub fn faults(&self) -> &Arc<FaultInjector> {
        &self.faults
    }

    /// Lock-free O(1) lookup of the current Maglev owner for `key_hash`.
    #[inline]
    pub fn owner_of(&self, key_hash: u64) -> Option<PeerInfo> {
        self.ring.load().owner(key_hash).cloned()
    }

    /// Returns `true` when this node owns `key_hash` in the active Maglev ring (or ring is empty).
    #[inline]
    pub fn is_local_owner(&self, key_hash: u64) -> bool {
        let ring = self.ring.load();
        ring.owner(key_hash)
            .is_none_or(|owner| owner.id == self.config.node_id)
    }

    /// Returns `true` when Eventual Delta-CRDT mode is active on this cluster node.
    #[inline]
    pub fn is_eventual_crdt(&self) -> bool {
        self.config.hot_key.mode == HotKeyMode::EventualCrdt && self.crdt.is_some()
    }

    /// Current live SWIM members sorted by `NodeId`.
    pub fn live_members(&self) -> Vec<PeerInfo> {
        self.swim.live_members()
    }

    /// Current cluster observability snapshot for Prometheus `/metrics`.
    pub fn stats(&self) -> ClusterStats {
        let ring = self.ring.load();
        ClusterStats {
            live_members: ring.len(),
            ring_epoch: ring.epoch(),
            forwarded_requests: self.counters.forwarded_requests.load(Ordering::Relaxed),
            local_lease_hits: self.counters.local_lease_hits.load(Ordering::Relaxed),
            lease_grants_fetched: self.counters.lease_grants_fetched.load(Ordering::Relaxed),
            crdt_requests: self.counters.crdt_requests.load(Ordering::Relaxed),
            degraded_fallbacks: self.counters.degraded_fallbacks.load(Ordering::Relaxed),
            degraded_fail_open: self.counters.degraded_fail_open.load(Ordering::Relaxed),
            degraded_fail_closed: self.counters.degraded_fail_closed.load(Ordering::Relaxed),
        }
    }

    /// Routes an incoming `OP_CHECK` across local execution, Adaptive Hot-Key Token Leasing,
    /// opt-in Delta-CRDTs, strict 1-hop Maglev forwarding, and graceful degradation.
    pub async fn route_check(
        &self,
        req_id: u32,
        flags: u8,
        body: CheckRequest,
        now_ms: u64,
    ) -> RouteOutcome {
        match self.start_route_check(req_id, flags, body, now_ms).await {
            FastRouteOutcome::ExecuteLocal { limit, burst } => {
                RouteOutcome::ExecuteLocal { limit, burst }
            }
            FastRouteOutcome::Resolved(resp) => RouteOutcome::Resolved(resp),
            FastRouteOutcome::Pending(pending) => pending.finish(self).await,
        }
    }

    /// Starts routing an incoming `OP_CHECK`, resolving local/CRDT/lease-hit paths immediately
    /// and enqueuing remote 1-hop peer RPCs onto `PeerMesh` without waiting for their responses.
    ///
    /// Pipelined callers can invoke `start_route_check` for every frame in a `read()` buffer
    /// before awaiting each `PendingRoute::finish`, coalescing the entire pipeline into a single
    /// multiplexed peer TCP micro-batch.
    #[allow(clippy::too_many_lines)]
    pub async fn start_route_check(
        &self,
        req_id: u32,
        flags: u8,
        body: CheckRequest,
        now_ms: u64,
    ) -> FastRouteOutcome {
        // 1. Strict 1-hop budget: already-forwarded requests ALWAYS execute locally.
        if (flags & FLAG_FORWARDED) != 0 {
            return FastRouteOutcome::ExecuteLocal {
                limit: body.limit,
                burst: body.burst,
            };
        }

        // 2. Opt-in Eventual Delta-CRDT mode (local nanosecond check + 10-25ms UDP broadcast).
        if self.config.hot_key.mode == HotKeyMode::EventualCrdt
            && let Some(ref crdt) = self.crdt
        {
            self.counters.crdt_requests.fetch_add(1, Ordering::Relaxed);
            let cost = if (flags & (FLAG_PEEK | FLAG_REFUND)) != 0 {
                0
            } else {
                body.cost
            };
            let dec =
                crdt.check_and_increment(body.key_hash, body.limit, body.period_ms, cost, now_ms);
            return FastRouteOutcome::Resolved(BinaryResponse {
                req_id,
                allowed: dec.allowed,
                flags: 0,
                remaining: dec.remaining,
                retry_after_ms: dec.retry_after_ms,
                reset_ms: dec.reset_ms,
            });
        }

        // 3. O(1) lock-free Maglev owner lookup via ArcSwap.
        let ring = self.ring.load();
        let live_peers = ring.len().max(1);
        let Some(owner) = ring.owner(body.key_hash).cloned() else {
            return FastRouteOutcome::ExecuteLocal {
                limit: body.limit,
                burst: body.burst,
            };
        };

        if owner.id == self.config.node_id {
            return FastRouteOutcome::ExecuteLocal {
                limit: body.limit,
                burst: body.burst,
            };
        }

        // 4. Adaptive Hot-Key Token Leasing (default hot-key mode, ADR-0010).
        // Peeks, unconditional consumes, and refunds bypass local lease cache and route to owner.
        let bypass_lease = (flags & (FLAG_PEEK | FLAG_CONSUME | FLAG_REFUND)) != 0;
        let lease_now_ms = self.monotonic_ms();
        if self.config.hot_key.mode == HotKeyMode::AdaptiveLease && !bypass_lease && body.cost > 0 {
            if let LeaseConsumeOutcome::Hit {
                remaining,
                reset_ms,
                needs_prefetch,
            } = self
                .leases
                .try_consume(body.key_hash, body.cost, lease_now_ms)
            {
                self.counters
                    .local_lease_hits
                    .fetch_add(1, Ordering::Relaxed);
                let (est, _) = self.sketch.record(body.key_hash, body.cost, lease_now_ms);
                if needs_prefetch {
                    self.spawn_prefetch_lease(owner.peer_addr, flags, body, est, live_peers);
                }
                return FastRouteOutcome::Resolved(BinaryResponse {
                    req_id,
                    allowed: true,
                    flags: 0,
                    remaining,
                    retry_after_ms: 0,
                    reset_ms,
                });
            }

            let (est, is_hot) = self.sketch.record(body.key_hash, body.cost, lease_now_ms);
            if is_hot {
                let desired = TokenLeaseCache::adaptive_lease_size(
                    est,
                    body.limit,
                    live_peers,
                    self.config.hot_key.lease_ttl_ms,
                    self.config.hot_key.sketch_window_ms,
                    self.config.hot_key.max_lease_tokens,
                )
                .max(body.cost);

                let lease_req = LeaseGrantRequest {
                    key_hash: body.key_hash,
                    limit: body.limit,
                    period_ms: body.period_ms,
                    burst: body.burst,
                    desired_tokens: desired,
                    lease_ttl_ms: self.config.hot_key.lease_ttl_ms,
                };
                self.counters
                    .lease_grants_fetched
                    .fetch_add(1, Ordering::Relaxed);
                let rpc = self
                    .mesh
                    .start_lease_grant(owner.peer_addr, flags, lease_req)
                    .await;
                return FastRouteOutcome::Pending(PendingRoute {
                    req_id,
                    body,
                    live_peers,
                    kind: PendingRouteKind::LeaseGrant,
                    rpc,
                });
            }
        }

        // 5. Strict 1-hop forwarding to the Maglev owner peer.
        self.counters
            .forwarded_requests
            .fetch_add(1, Ordering::Relaxed);
        let rpc = self
            .mesh
            .start_forward_check(owner.peer_addr, flags, body)
            .await;
        FastRouteOutcome::Pending(PendingRoute {
            req_id,
            body,
            live_peers,
            kind: PendingRouteKind::ForwardCheck,
            rpc,
        })
    }

    fn spawn_prefetch_lease(
        &self,
        owner_peer_addr: SocketAddr,
        flags: u8,
        body: CheckRequest,
        est_count: u32,
        live_peers: usize,
    ) {
        let desired = TokenLeaseCache::adaptive_lease_size(
            est_count,
            body.limit,
            live_peers,
            self.config.hot_key.lease_ttl_ms,
            self.config.hot_key.sketch_window_ms,
            self.config.hot_key.max_lease_tokens,
        );
        let lease_req = LeaseGrantRequest {
            key_hash: body.key_hash,
            limit: body.limit,
            period_ms: body.period_ms,
            burst: body.burst,
            desired_tokens: desired,
            lease_ttl_ms: self.config.hot_key.lease_ttl_ms,
        };
        let mesh = Arc::clone(&self.mesh);
        let leases = Arc::clone(&self.leases);
        let counters = Arc::clone(&self.counters);
        let lease_ttl_ms = self.config.hot_key.lease_ttl_ms;
        let started_at = self.started_at;

        tokio::spawn(async move {
            counters
                .lease_grants_fetched
                .fetch_add(1, Ordering::Relaxed);
            if let Ok(resp) = mesh
                .request_lease_grant(owner_peer_addr, flags, lease_req)
                .await
                && resp.allowed
                && resp.remaining > 0
            {
                let arrived_ms = started_at.elapsed().as_millis() as u64;
                let exp_ms = arrived_ms.saturating_add(u64::from(lease_ttl_ms));
                leases.install_grant(
                    body.key_hash,
                    resp.remaining,
                    exp_ms,
                    resp.reset_ms,
                    arrived_ms,
                );
                return;
            }
            leases.clear_prefetch(body.key_hash);
        });
    }

    fn apply_degradation(
        &self,
        req_id: u32,
        body: CheckRequest,
        live_peers: usize,
    ) -> RouteOutcome {
        match self.config.degradation_mode {
            DegradationMode::LocalFallback => {
                self.counters
                    .degraded_fallbacks
                    .fetch_add(1, Ordering::Relaxed);
                let divisor = u32::try_from(live_peers.max(1)).unwrap_or(u32::MAX);
                let scaled_limit = (body.limit / divisor).max(1);
                let scaled_burst = if body.burst == 0 {
                    0
                } else {
                    (body.burst / divisor).max(1)
                };
                RouteOutcome::ExecuteLocal {
                    limit: scaled_limit,
                    burst: scaled_burst,
                }
            }
            DegradationMode::FailOpen => {
                self.counters
                    .degraded_fail_open
                    .fetch_add(1, Ordering::Relaxed);
                RouteOutcome::Resolved(BinaryResponse {
                    req_id,
                    allowed: true,
                    flags: 0,
                    remaining: body.limit,
                    retry_after_ms: 0,
                    reset_ms: 0,
                })
            }
            DegradationMode::FailClosed => {
                self.counters
                    .degraded_fail_closed
                    .fetch_add(1, Ordering::Relaxed);
                RouteOutcome::Resolved(BinaryResponse {
                    req_id,
                    allowed: false,
                    flags: 0,
                    remaining: 0,
                    retry_after_ms: 100,
                    reset_ms: 0,
                })
            }
        }
    }

    /// Gracefully announces `LEAVE` via SWIM and stops all cluster background tasks.
    pub async fn leave_and_shutdown(&self) {
        self.swim.leave_and_shutdown().await;
        if let Some(ref crdt) = self.crdt {
            crdt.shutdown().await;
        }
    }

    /// Simulates an abrupt node crash (no SWIM `LEAVE` sent; peers must detect via SWIM timeout).
    pub async fn crash_shutdown(&self) {
        self.swim.crash_shutdown().await;
        if let Some(ref crdt) = self.crdt {
            crdt.shutdown().await;
        }
    }
}
