//! rfed APNs Push Bridge — Rust binary
//!
//! Connects the rfed notify system to Apple APNs.
//!
//! It takes two forms side by side: today's (`apns.relay`, `apns.register`,
//! `rfed.apns`, `apns.unregister`) and the new form of RFed.md sections 6.3
//! and 6.4 at one address, `rfed.push`.
//!
//! Usage:
//!   apns_bridge [--config apns_bridge.conf] [--debug]
//!
//! The config file uses Reticulum's native config layout:
//!   [reticulum]  Reticulum core settings
//!   [interfaces] Native `[[Interface]]` entries (TCPClientInterface, etc.)
//!   [bridge]     identity_path, db_path, write_pushes_to (for checks only)
//!   [apns]       key_file, key_id, team_id, bundle_id, sandbox, push_type, ...
//!
//! Legacy bridge-only transport keys (`rns_config`, `rns_tcp_host`,
//! `rns_tcp_port`, `rns_tcp_endpoints`) are still accepted for compatibility,
//! but new configs should define interfaces under `[interfaces]` like rfed/rnsd.
//!
//! Compile for Linux x86_64 (shared hosting):
//!   cargo build --release -p apns-bridge --target x86_64-unknown-linux-musl

mod apns;
mod bridge;
mod config;
mod db;
mod jwt;
mod push;

use std::path::Path;
use std::process;

use log::{error, info, warn};

/// Commits of this repo and every sibling this binary was built from
/// (see build-stamp/src/lib.rs). Logged at startup and printed by `--build`.
pub const BUILD_STAMP: &str = env!("BUILD_STAMP");

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut config_path = default_config_path();
    let mut debug = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--config" | "-c" => {
                i += 1;
                if i < args.len() {
                    config_path = args[i].clone();
                } else {
                    eprintln!("ERROR: --config requires a path argument");
                    process::exit(1);
                }
            }
            "--debug" | "-d" => debug = true,
            // Print what this binary was built from and exit — no config, no
            // network. `docker run --rm <image> --build` on a node answers
            // "is the fix live?" without a log to grep.
            "--build" => {
                println!("apns_bridge v{}", env!("CARGO_PKG_VERSION"));
                println!("{}", BUILD_STAMP);
                process::exit(0);
            }
            "--help" | "-h" => {
                println!("rfed APNs Push Bridge\n");
                println!("Usage: apns_bridge [--config <file>] [--debug]");
                println!("       apns_bridge --help\n");
                println!("  --config <file>  Path to config file (default: ./apns_bridge.conf)");
                println!("  --debug          Enable debug-level logging");
                println!("  --build          Print the build provenance stamp and exit");
                process::exit(0);
            }
            other => {
                eprintln!("ERROR: unknown argument: {other}");
                process::exit(1);
            }
        }
        i += 1;
    }

    // ── Logging ───────────────────────────────────────────────────────────────
    let log_level = if debug { "debug" } else { "info" };
    env_logger::Builder::new()
        .filter_level(log_level.parse().unwrap())
        .format_timestamp_secs()
        .init();
    info!("apns_bridge v{} build: {}", env!("CARGO_PKG_VERSION"), BUILD_STAMP);

    // ── Config ────────────────────────────────────────────────────────────────
    let config_file = Path::new(&config_path);
    if !config_file.exists() {
        error!(
            "Config file not found: {}\nCreate apns_bridge.conf with [reticulum], [interfaces], [bridge], and [apns] sections.",
            config_path
        );
        process::exit(1);
    }

    let cfg = match config::Config::load(config_file) {
        Ok(c) => c,
        Err(e) => {
            error!("Failed to load config: {e}");
            process::exit(1);
        }
    };

    // ── Token database ────────────────────────────────────────────────────────
    let db = match db::TokenDB::open(Path::new(&cfg.bridge.db_path)) {
        Ok(d) => d,
        Err(e) => {
            error!("Failed to open token database at {}: {e}", cfg.bridge.db_path);
            process::exit(1);
        }
    };

    // ── APNs sender ───────────────────────────────────────────────────────────
    let key_file = Path::new(&cfg.apns.key_file);
    if !key_file.exists() {
        error!("APNs key file not found: {}", cfg.apns.key_file);
        process::exit(1);
    }
    let write_pushes_to = cfg.bridge.write_pushes_to.as_deref().map(Path::new);
    let apns = match apns::ApnsSender::new(&cfg.apns, key_file, write_pushes_to) {
        Ok(a) => a,
        Err(e) => {
            error!("Failed to initialise APNs sender: {e}");
            process::exit(1);
        }
    };

    info!("Starting rfed APNs Push Bridge");
    info!("Config:   {config_path}");
    info!("Database: {}", cfg.bridge.db_path);
    info!("APNs:     bundle={} sandbox={}", cfg.apns.bundle_id, cfg.apns.sandbox);
    if let Some(file) = &cfg.bridge.write_pushes_to {
        warn!("write_pushes_to is set: every push is written to {file} and NOT sent to Apple (for checks only)");
    }

    // ── Run ───────────────────────────────────────────────────────────────────
    if let Err(e) = bridge::run(&cfg.bridge, db, apns) {
        error!("Bridge error: {e}");
        process::exit(1);
    }
}

fn default_config_path() -> String {
    // Look for apns_bridge.conf next to the binary, then current directory
    let exe = std::env::current_exe().unwrap_or_default();
    let sibling = exe.with_file_name("apns_bridge.conf");
    if sibling.exists() {
        return sibling.to_string_lossy().to_string();
    }
    "apns_bridge.conf".to_string()
}
