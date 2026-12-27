//! CLI and daemon configuration for `spleen` (ADR-0005, ADR-0008, ADR-0009, ADR-0010).

use spleen_cluster::{ClusterConfig, DegradationMode, HotKeyConfig, HotKeyMode};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;

/// Runtime configuration for the `spleen` daemon (single-node or Redis-free cluster mode).
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Fixed primary key slab budget in MiB (pre-allocated upfront).
    pub memory_mb: usize,
    /// Optional dedicated Lease Slab budget in MiB (`0` = disabled, ADR-0006).
    pub lease_memory_mb: usize,
    /// Optional explicit power-of-two shard count (`None` = auto `>= CPU cores`).
    pub shards: Option<usize>,
    /// Binary wire protocol TCP listen address.
    pub listen_addr: SocketAddr,
    /// Optional Unix domain socket path for local zero-overhead binary wire traffic.
    pub unix_socket: Option<PathBuf>,
    /// Optional secondary TCP address for `redis-cell` RESP `CL.THROTTLE` compatibility.
    pub resp_addr: Option<SocketAddr>,
    /// Optional Envoy RLS v3 gRPC listen address (ADR-0008).
    pub grpc_addr: Option<SocketAddr>,
    /// Optional hot-reloadable YAML descriptor rules config for Envoy RLS v3.
    pub rules_config: Option<PathBuf>,
    /// File-watch polling interval in milliseconds for YAML rules hot-reload (default: `1000`).
    pub rules_reload_ms: u64,
    /// Optional admin HTTP address serving `/metrics` and `/healthz`.
    pub metrics_addr: Option<SocketAddr>,
    /// Number of `SO_REUSEPORT` accept loops bound to the TCP ports (default: `1`).
    pub reuseport_listeners: usize,
    /// Optional Phase 4 cluster configuration (enabled when `--gossip-addr` is set).
    pub cluster: Option<ClusterConfig>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            memory_mb: 64,
            lease_memory_mb: 0,
            shards: None,
            listen_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7379),
            unix_socket: None,
            resp_addr: None,
            grpc_addr: None,
            rules_config: None,
            rules_reload_ms: 1_000,
            metrics_addr: Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 9090)),
            reuseport_listeners: 1,
            cluster: None,
        }
    }
}

/// Outcome of CLI argument parsing.
#[derive(Debug)]
pub enum CliAction {
    Run(Box<ServerConfig>),
    PrintHelp,
    PrintVersion,
}

impl ServerConfig {
    /// Parses CLI arguments without external parser crates to keep the static binary minimal.
    #[allow(clippy::too_many_lines)]
    pub fn parse_args<I, S>(args: I) -> Result<CliAction, String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut cfg = Self::default();
        let mut node_id: Option<String> = None;
        let mut gossip_addr: Option<SocketAddr> = None;
        let mut peer_addr: Option<SocketAddr> = None;
        let mut crdt_addr: Option<SocketAddr> = None;
        let mut seeds: Vec<SocketAddr> = Vec::new();
        let mut dns_srv: Option<String> = None;
        let mut degradation_mode = DegradationMode::LocalFallback;
        let mut hot_key = HotKeyConfig::default();
        let mut batch_flush_us: u64 = 150;

        let mut iter = args.into_iter();
        // Skip binary name.
        let _ = iter.next();

        while let Some(arg) = iter.next() {
            match arg.as_ref() {
                "-h" | "--help" => return Ok(CliAction::PrintHelp),
                "-V" | "--version" => return Ok(CliAction::PrintVersion),
                "--memory-mb" => {
                    let v = next_val(&mut iter, "--memory-mb")?;
                    cfg.memory_mb = v
                        .parse::<usize>()
                        .map_err(|_| format!("invalid --memory-mb value: {v}"))?;
                }
                "--lease-memory-mb" => {
                    let v = next_val(&mut iter, "--lease-memory-mb")?;
                    cfg.lease_memory_mb = v
                        .parse::<usize>()
                        .map_err(|_| format!("invalid --lease-memory-mb value: {v}"))?;
                }
                "--shards" => {
                    let v = next_val(&mut iter, "--shards")?;
                    let parsed = v
                        .parse::<usize>()
                        .map_err(|_| format!("invalid --shards value: {v}"))?;
                    cfg.shards = Some(parsed);
                }
                "--listen-addr" => {
                    let v = next_val(&mut iter, "--listen-addr")?;
                    cfg.listen_addr = v
                        .parse::<SocketAddr>()
                        .map_err(|_| format!("invalid --listen-addr value: {v}"))?;
                }
                "--unix-socket" => {
                    let v = next_val(&mut iter, "--unix-socket")?;
                    cfg.unix_socket = Some(PathBuf::from(v));
                }
                "--resp-addr" => {
                    let v = next_val(&mut iter, "--resp-addr")?;
                    let addr = v
                        .parse::<SocketAddr>()
                        .map_err(|_| format!("invalid --resp-addr value: {v}"))?;
                    cfg.resp_addr = Some(addr);
                }
                "--grpc-addr" => {
                    let v = next_val(&mut iter, "--grpc-addr")?;
                    let addr = v
                        .parse::<SocketAddr>()
                        .map_err(|_| format!("invalid --grpc-addr value: {v}"))?;
                    cfg.grpc_addr = Some(addr);
                }
                "--rules-config" => {
                    let v = next_val(&mut iter, "--rules-config")?;
                    cfg.rules_config = Some(PathBuf::from(v));
                }
                "--rules-reload-ms" => {
                    let v = next_val(&mut iter, "--rules-reload-ms")?;
                    let ms = v
                        .parse::<u64>()
                        .map_err(|_| format!("invalid --rules-reload-ms value: {v}"))?;
                    if ms == 0 {
                        return Err("--rules-reload-ms must be >= 1".to_string());
                    }
                    cfg.rules_reload_ms = ms;
                }
                "--metrics-addr" => {
                    let v = next_val(&mut iter, "--metrics-addr")?;
                    let addr = v
                        .parse::<SocketAddr>()
                        .map_err(|_| format!("invalid --metrics-addr value: {v}"))?;
                    cfg.metrics_addr = Some(addr);
                }
                "--no-metrics" => {
                    cfg.metrics_addr = None;
                }
                "--listeners" => {
                    let v = next_val(&mut iter, "--listeners")?;
                    let count = v
                        .parse::<usize>()
                        .map_err(|_| format!("invalid --listeners value: {v}"))?;
                    if count == 0 {
                        return Err("--listeners must be >= 1".to_string());
                    }
                    cfg.reuseport_listeners = count;
                }
                "--node-id" => {
                    node_id = Some(next_val(&mut iter, "--node-id")?);
                }
                "--gossip-addr" => {
                    let v = next_val(&mut iter, "--gossip-addr")?;
                    gossip_addr = Some(
                        v.parse::<SocketAddr>()
                            .map_err(|_| format!("invalid --gossip-addr value: {v}"))?,
                    );
                }
                "--peer-addr" => {
                    let v = next_val(&mut iter, "--peer-addr")?;
                    peer_addr = Some(
                        v.parse::<SocketAddr>()
                            .map_err(|_| format!("invalid --peer-addr value: {v}"))?,
                    );
                }
                "--crdt-addr" => {
                    let v = next_val(&mut iter, "--crdt-addr")?;
                    crdt_addr = Some(
                        v.parse::<SocketAddr>()
                            .map_err(|_| format!("invalid --crdt-addr value: {v}"))?,
                    );
                }
                "--seeds" => {
                    let v = next_val(&mut iter, "--seeds")?;
                    for part in v.split(',').filter(|s| !s.trim().is_empty()) {
                        let addr = part
                            .trim()
                            .parse::<SocketAddr>()
                            .map_err(|_| format!("invalid seed address: {part}"))?;
                        seeds.push(addr);
                    }
                }
                "--dns-srv" => {
                    dns_srv = Some(next_val(&mut iter, "--dns-srv")?);
                }
                "--degradation-mode" => {
                    let v = next_val(&mut iter, "--degradation-mode")?;
                    degradation_mode = DegradationMode::parse(&v)?;
                }
                "--hot-key-mode" => {
                    let v = next_val(&mut iter, "--hot-key-mode")?;
                    hot_key.mode = HotKeyMode::parse(&v)?;
                }
                "--hot-key-threshold" => {
                    let v = next_val(&mut iter, "--hot-key-threshold")?;
                    hot_key.threshold_count = v
                        .parse::<u32>()
                        .map_err(|_| format!("invalid --hot-key-threshold value: {v}"))?;
                }
                "--lease-ttl-ms" => {
                    let v = next_val(&mut iter, "--lease-ttl-ms")?;
                    hot_key.lease_ttl_ms = v
                        .parse::<u32>()
                        .map_err(|_| format!("invalid --lease-ttl-ms value: {v}"))?;
                }
                "--max-lease-tokens" => {
                    let v = next_val(&mut iter, "--max-lease-tokens")?;
                    hot_key.max_lease_tokens = v
                        .parse::<u32>()
                        .map_err(|_| format!("invalid --max-lease-tokens value: {v}"))?;
                }
                "--batch-flush-us" => {
                    let v = next_val(&mut iter, "--batch-flush-us")?;
                    batch_flush_us = v
                        .parse::<u64>()
                        .map_err(|_| format!("invalid --batch-flush-us value: {v}"))?;
                }
                "--crdt-flush-ms" => {
                    let v = next_val(&mut iter, "--crdt-flush-ms")?;
                    hot_key.crdt_flush_ms = v
                        .parse::<u64>()
                        .map_err(|_| format!("invalid --crdt-flush-ms value: {v}"))?;
                }
                unknown => return Err(format!("unknown argument: {unknown}")),
            }
        }

        if let Some(g_addr) = gossip_addr {
            let id = node_id.unwrap_or_else(|| format!("spleen-{g_addr}"));
            let mut c = ClusterConfig::new(id, g_addr, peer_addr.unwrap_or(cfg.listen_addr));
            c.crdt_addr = crdt_addr;
            c.seeds = seeds;
            c.dns_srv = dns_srv;
            c.degradation_mode = degradation_mode;
            c.hot_key = hot_key;
            c.batch_flush_us = batch_flush_us;
            cfg.cluster = Some(c);
        }

        Ok(CliAction::Run(Box::new(cfg)))
    }

    /// Usage string for `--help`.
    pub const fn help_text() -> &'static str {
        "spleen — lock-free rate limiter & sliding-window state store\n\
         \n\
         OPTIONS:\n\
           --memory-mb <N>          Fixed primary slab memory budget in MiB (default: 64)\n\
           --lease-memory-mb <N>    Dedicated lease slab memory budget in MiB (default: 0)\n\
           --shards <N>             Explicit power-of-two shard count (default: auto >= cores)\n\
           --listen-addr <ADDR>     Binary TCP listen address (default: 0.0.0.0:7379)\n\
           --unix-socket <PATH>     Optional Unix domain socket path for binary protocol\n\
           --resp-addr <ADDR>       Optional secondary RESP CL.THROTTLE listen address\n\
           --grpc-addr <ADDR>       Optional Envoy RLS v3 gRPC listen address\n\
           --rules-config <PATH>    Optional hot-reloadable YAML descriptor rules config\n\
           --rules-reload-ms <N>    YAML rules mtime poll interval in ms (default: 1000)\n\
           --metrics-addr <ADDR>    Admin Prometheus /metrics HTTP address (default: 0.0.0.0:9090)\n\
           --no-metrics             Disable the admin metrics listener\n\
           --listeners <N>          Number of SO_REUSEPORT accept loops per TCP port (default: 1)\n\
           --node-id <ID>           Unique cluster node ID (default: spleen-<gossip-addr>)\n\
           --gossip-addr <ADDR>     Enable Phase 4 SWIM gossip clustering on UDP ADDR\n\
           --peer-addr <ADDR>       Advertised peer forwarding TCP address (default: --listen-addr)\n\
           --crdt-addr <ADDR>       Optional UDP bind address for Delta-CRDT broadcasts\n\
           --seeds <A,B,...>        Comma-separated static SWIM seed gossip addresses\n\
           --dns-srv <NAME>         Optional DNS SRV or headless service name for peer discovery\n\
           --degradation-mode <M>   local-fallback (default) | fail-open | fail-closed\n\
           --hot-key-mode <M>       adaptive-lease (default) | eventual-crdt | disabled\n\
           --hot-key-threshold <N>  Heavy-hitter sketch promotion threshold (default: 20)\n\
           --lease-ttl-ms <N>       Adaptive token lease relative TTL in ms (default: 100)\n\
           --max-lease-tokens <N>   Max tokens per adaptive lease grant (default: 16)\n\
           --batch-flush-us <N>     Peer TCP micro-batch flush window in us (default: 150)\n\
           --crdt-flush-ms <N>      Delta-CRDT UDP broadcast interval in ms (default: 15)\n\
           -h, --help               Show this help message\n\
           -V, --version            Show version"
    }
}

fn next_val<I, S>(iter: &mut I, flag: &str) -> Result<String, String>
where
    I: Iterator<Item = S>,
    S: AsRef<str>,
{
    iter.next()
        .map(|s| s.as_ref().to_string())
        .ok_or_else(|| format!("missing value for {flag}"))
}
