#![forbid(unsafe_code)]
//! Binary entrypoint for `spleen` (ADR-0001, ADR-0005).

use spleen_server::config::{CliAction, ServerConfig};
use spleen_server::start_server_async;
use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let config = match ServerConfig::parse_args(std::env::args()) {
        Ok(CliAction::Run(cfg)) => cfg,
        Ok(CliAction::PrintHelp) => {
            println!("{}", ServerConfig::help_text());
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::PrintVersion) => {
            println!("spleen {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Err(msg) => {
            eprintln!("error: {msg}\n\n{}", ServerConfig::help_text());
            return ExitCode::FAILURE;
        }
    };

    let server = match start_server_async(&config).await {
        Ok(srv) => srv,
        Err(err) => {
            eprintln!("failed to start spleen: {err}");
            return ExitCode::FAILURE;
        }
    };

    let stats = server.engine.stats();
    let gossip = server.cluster.as_ref().map(|c| c.gossip_addr());
    eprintln!(
        "spleen {} listening on binary={} resp={:?} grpc={:?} gossip={:?} unix={:?} metrics={:?} (slab={} MiB, lease={} MiB, slots={}, shards={})",
        env!("CARGO_PKG_VERSION"),
        server.binary_addr,
        server.resp_addr,
        server.grpc_addr,
        gossip,
        server.unix_socket,
        server.metrics_addr,
        stats.slab_bytes / (1024 * 1024),
        stats.lease_bytes / (1024 * 1024),
        stats.total_slots,
        stats.num_shards,
    );

    wait_for_shutdown_signal().await;
    server.shutdown().await;
    ExitCode::SUCCESS
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM signal handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
