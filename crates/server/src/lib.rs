#![forbid(unsafe_code)]
//! `spleen-server`: Thin composition root wiring `spleen-engine`, `spleen-proto`, Tokio
//! networking (`SO_REUSEPORT`, `TCP_NODELAY`, Unix sockets), and Prometheus `/metrics`
//! (ADR-0001, ADR-0005).

pub mod config;
pub mod grpc;
pub mod metrics;
pub mod net;

use crate::config::ServerConfig;
use crate::grpc::{EnvoyRlsService, spawn_rules_reloader};
use crate::metrics::Metrics;
use crate::net::{
    bind_tcp_reuseport, handle_admin_connection, handle_binary_connection, handle_resp_connection,
};
use arc_swap::ArcSwap;
use spleen_cluster::{ClusterConfig, ClusterNode, FaultInjector};
use spleen_engine::{Engine, EngineConfig, MonotonicClock};
use spleen_proto::envoy::RateLimitServiceServer;
use spleen_proto::rules::RuleSet;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tonic::transport::server::TcpIncoming;

/// Handle to a running `spleen` daemon instance (useful for graceful shutdown and E2E tests).
#[derive(Debug)]
pub struct RunningServer {
    pub binary_addr: SocketAddr,
    pub unix_socket: Option<PathBuf>,
    pub resp_addr: Option<SocketAddr>,
    pub grpc_addr: Option<SocketAddr>,
    pub metrics_addr: Option<SocketAddr>,
    pub engine: Arc<Engine<MonotonicClock>>,
    pub rules: Arc<ArcSwap<RuleSet>>,
    pub cluster: Option<Arc<ClusterNode>>,
    pub metrics: Arc<Metrics>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl RunningServer {
    /// Signals all accept loops to stop, announces graceful SWIM `LEAVE` if clustered,
    /// and cleans up any Unix socket file.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks {
            let _ = task.await;
        }
        if let Some(ref cluster) = self.cluster {
            cluster.leave_and_shutdown().await;
        }
        if let Some(path) = self.unix_socket {
            let _ = std::fs::remove_file(path);
        }
    }

    /// Abruptly terminates listeners and SWIM tasks without broadcasting `LEAVE`
    /// (simulates a hard process crash for cluster failure-detection tests).
    pub async fn crash_shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks {
            task.abort();
            let _ = task.await;
        }
        if let Some(ref cluster) = self.cluster {
            cluster.crash_shutdown().await;
        }
        if let Some(path) = self.unix_socket {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Starts a single-node `spleen` daemon synchronously (Phases 2 & 3 entrypoint).
pub fn start_server(config: &ServerConfig) -> io::Result<RunningServer> {
    start_server_with_cluster(config, None)
}

/// Starts a single-node or Redis-free clustered `spleen` daemon asynchronously (Phase 4 entrypoint).
pub async fn start_server_async(config: &ServerConfig) -> io::Result<RunningServer> {
    start_server_async_with_faults(config, Arc::new(FaultInjector::new())).await
}

/// Starts a `spleen` daemon asynchronously with an explicit `FaultInjector` (for chaos tests).
pub async fn start_server_async_with_faults(
    config: &ServerConfig,
    faults: Arc<FaultInjector>,
) -> io::Result<RunningServer> {
    if let Some(mut cluster_cfg) = config.cluster.clone() {
        // Pre-bind the primary binary TCP listener so ephemeral port `0` resolves before SWIM advertises `peer_addr`.
        let primary_binary = bind_tcp_reuseport(config.listen_addr)?;
        let bound_binary_addr = primary_binary.local_addr()?;
        if cluster_cfg.peer_addr.port() == 0 {
            cluster_cfg.peer_addr = bound_binary_addr;
        }
        let cluster = Arc::new(ClusterNode::start_with_faults(cluster_cfg, faults).await?);
        return start_server_with_prebound(config, Some(primary_binary), Some(cluster));
    }
    start_server_with_cluster(config, None)
}

/// Convenience helper for multi-node cluster tests injecting an explicit `ClusterConfig` and `FaultInjector`.
pub async fn start_clustered_server(
    config: &ServerConfig,
    mut cluster_cfg: ClusterConfig,
    faults: Arc<FaultInjector>,
) -> io::Result<RunningServer> {
    let primary_binary = bind_tcp_reuseport(config.listen_addr)?;
    let bound_binary_addr = primary_binary.local_addr()?;
    if cluster_cfg.peer_addr.port() == 0 {
        cluster_cfg.peer_addr = bound_binary_addr;
    }
    let cluster = Arc::new(ClusterNode::start_with_faults(cluster_cfg, faults).await?);
    start_server_with_prebound(config, Some(primary_binary), Some(cluster))
}

fn start_server_with_cluster(
    config: &ServerConfig,
    cluster: Option<Arc<ClusterNode>>,
) -> io::Result<RunningServer> {
    start_server_with_prebound(config, None, cluster)
}

/// Allocates the fixed-size slab engine, binds all configured listeners, and spawns accept loops.
#[allow(clippy::too_many_lines)]
fn start_server_with_prebound(
    config: &ServerConfig,
    prebound_binary: Option<TcpListener>,
    cluster: Option<Arc<ClusterNode>>,
) -> io::Result<RunningServer> {
    let engine_cfg = EngineConfig {
        memory_bytes: config.memory_mb.saturating_mul(1024 * 1024),
        num_shards: config.shards,
        lease_memory_bytes: config.lease_memory_mb.saturating_mul(1024 * 1024),
    };
    let engine = Arc::new(
        Engine::new(engine_cfg, MonotonicClock::new())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?,
    );
    let initial_rules = match &config.rules_config {
        Some(path) => RuleSet::from_yaml_file(path)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?,
        None => RuleSet::default(),
    };
    let rules = Arc::new(ArcSwap::from_pointee(initial_rules));
    let metrics = Arc::new(Metrics::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks = Vec::new();

    // 1. Binary wire TCP listener(s) with SO_REUSEPORT + TCP_NODELAY.
    let primary_binary = match prebound_binary {
        Some(l) => l,
        None => bind_tcp_reuseport(config.listen_addr)?,
    };
    let binary_addr = primary_binary.local_addr()?;
    spawn_binary_tcp_accept_loop(
        primary_binary,
        Arc::clone(&engine),
        cluster.clone(),
        Arc::clone(&metrics),
        shutdown_rx.clone(),
        &mut tasks,
    );
    for _ in 1..config.reuseport_listeners {
        let extra = bind_tcp_reuseport(binary_addr)?;
        spawn_binary_tcp_accept_loop(
            extra,
            Arc::clone(&engine),
            cluster.clone(),
            Arc::clone(&metrics),
            shutdown_rx.clone(),
            &mut tasks,
        );
    }

    // 2. Optional Unix domain socket for local binary wire traffic.
    let unix_socket = config.unix_socket.clone();
    #[cfg(unix)]
    if let Some(ref path) = unix_socket {
        spawn_unix_accept_loop(
            path,
            Arc::clone(&engine),
            cluster.clone(),
            Arc::clone(&metrics),
            shutdown_rx.clone(),
            &mut tasks,
        )?;
    }

    // 3. Optional secondary RESP CL.THROTTLE TCP listener(s).
    let resp_addr = if let Some(addr) = config.resp_addr {
        Some(spawn_resp_listeners(
            addr,
            config.reuseport_listeners,
            &engine,
            &metrics,
            &shutdown_rx,
            &mut tasks,
        )?)
    } else {
        None
    };

    // 4. Optional Envoy RLS v3 gRPC listener + hot-reloadable YAML watcher (ADR-0008, ADR-0011).
    let grpc_addr = if let Some(addr) = config.grpc_addr {
        Some(spawn_grpc_listener(
            addr,
            Arc::clone(&engine),
            Arc::clone(&rules),
            cluster.clone(),
            Arc::clone(&metrics),
            shutdown_rx.clone(),
            &mut tasks,
        )?)
    } else {
        None
    };

    if let Some(ref rules_path) = config.rules_config {
        tasks.push(spawn_rules_reloader(
            rules_path.clone(),
            config.rules_reload_ms,
            Arc::clone(&rules),
            Arc::clone(&metrics),
            shutdown_rx.clone(),
        ));
    }

    // 5. Optional separate admin HTTP /metrics listener.
    let metrics_addr = if let Some(addr) = config.metrics_addr {
        Some(spawn_admin_listener(
            addr,
            Arc::clone(&engine),
            cluster.clone(),
            Arc::clone(&metrics),
            shutdown_rx,
            &mut tasks,
        )?)
    } else {
        None
    };

    Ok(RunningServer {
        binary_addr,
        unix_socket,
        resp_addr,
        grpc_addr,
        metrics_addr,
        engine,
        rules,
        cluster,
        metrics,
        shutdown_tx,
        tasks,
    })
}

fn spawn_grpc_listener(
    addr: SocketAddr,
    engine: Arc<Engine<MonotonicClock>>,
    rules: Arc<ArcSwap<RuleSet>>,
    cluster: Option<Arc<ClusterNode>>,
    metrics: Arc<Metrics>,
    mut shutdown_rx: watch::Receiver<bool>,
    tasks: &mut Vec<JoinHandle<()>>,
) -> io::Result<SocketAddr> {
    let listener = bind_tcp_reuseport(addr)?;
    let bound = listener.local_addr()?;
    let incoming = TcpIncoming::from_listener(listener, true, None)
        .map_err(|e| io::Error::other(e.to_string()))?;
    let svc = EnvoyRlsService::with_cluster(engine, rules, cluster, metrics);

    tasks.push(tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(RateLimitServiceServer::new(svc))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.changed().await;
            })
            .await;
    }));
    Ok(bound)
}

#[cfg(unix)]
fn spawn_unix_accept_loop(
    path: &std::path::Path,
    engine: Arc<Engine<MonotonicClock>>,
    cluster: Option<Arc<ClusterNode>>,
    metrics: Arc<Metrics>,
    mut rx: watch::Receiver<bool>,
    tasks: &mut Vec<JoinHandle<()>>,
) -> io::Result<()> {
    if path.exists() {
        let _ = std::fs::remove_file(path);
    }
    let listener = UnixListener::bind(path)?;
    tasks.push(tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = rx.changed() => break,
                accepted = listener.accept() => {
                    if let Ok((stream, _)) = accepted {
                        tokio::spawn(handle_binary_connection(
                            stream,
                            Arc::clone(&engine),
                            cluster.clone(),
                            Arc::clone(&metrics),
                        ));
                    }
                }
            }
        }
    }));
    Ok(())
}

fn spawn_resp_listeners(
    addr: SocketAddr,
    reuseport_listeners: usize,
    engine: &Arc<Engine<MonotonicClock>>,
    metrics: &Arc<Metrics>,
    shutdown_rx: &watch::Receiver<bool>,
    tasks: &mut Vec<JoinHandle<()>>,
) -> io::Result<SocketAddr> {
    let primary_resp = bind_tcp_reuseport(addr)?;
    let bound = primary_resp.local_addr()?;
    spawn_resp_tcp_accept_loop(
        primary_resp,
        Arc::clone(engine),
        Arc::clone(metrics),
        shutdown_rx.clone(),
        tasks,
    );
    for _ in 1..reuseport_listeners {
        let extra = bind_tcp_reuseport(bound)?;
        spawn_resp_tcp_accept_loop(
            extra,
            Arc::clone(engine),
            Arc::clone(metrics),
            shutdown_rx.clone(),
            tasks,
        );
    }
    Ok(bound)
}

fn spawn_admin_listener(
    addr: SocketAddr,
    engine: Arc<Engine<MonotonicClock>>,
    cluster: Option<Arc<ClusterNode>>,
    metrics: Arc<Metrics>,
    mut rx: watch::Receiver<bool>,
    tasks: &mut Vec<JoinHandle<()>>,
) -> io::Result<SocketAddr> {
    let listener = bind_tcp_reuseport(addr)?;
    let bound = listener.local_addr()?;
    tasks.push(tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = rx.changed() => break,
                accepted = listener.accept() => {
                    if let Ok((stream, _)) = accepted {
                        let _ = stream.set_nodelay(true);
                        tokio::spawn(handle_admin_connection(
                            stream,
                            Arc::clone(&engine),
                            cluster.clone(),
                            Arc::clone(&metrics),
                        ));
                    }
                }
            }
        }
    }));
    Ok(bound)
}

fn spawn_binary_tcp_accept_loop(
    listener: TcpListener,
    engine: Arc<Engine<MonotonicClock>>,
    cluster: Option<Arc<ClusterNode>>,
    metrics: Arc<Metrics>,
    mut rx: watch::Receiver<bool>,
    tasks: &mut Vec<JoinHandle<()>>,
) {
    tasks.push(tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = rx.changed() => break,
                accepted = listener.accept() => {
                    if let Ok((stream, _)) = accepted {
                        let _ = stream.set_nodelay(true);
                        tokio::spawn(handle_binary_connection(
                            stream,
                            Arc::clone(&engine),
                            cluster.clone(),
                            Arc::clone(&metrics),
                        ));
                    }
                }
            }
        }
    }));
}

fn spawn_resp_tcp_accept_loop(
    listener: TcpListener,
    engine: Arc<Engine<MonotonicClock>>,
    metrics: Arc<Metrics>,
    mut rx: watch::Receiver<bool>,
    tasks: &mut Vec<JoinHandle<()>>,
) {
    tasks.push(tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = rx.changed() => break,
                accepted = listener.accept() => {
                    if let Ok((stream, _)) = accepted {
                        let _ = stream.set_nodelay(true);
                        tokio::spawn(handle_resp_connection(
                            stream,
                            Arc::clone(&engine),
                            Arc::clone(&metrics),
                        ));
                    }
                }
            }
        }
    }));
}
