//! Reticulum bridge: wires up the three canonical `apns.*` destinations used
//! by the APNs push relay:
//!   * `apns.relay`      — wake-packet endpoint (rfed → bridge → APNs)
//!   * `apns.register`   — APNs token registration (client → bridge)
//!   * `apns.unregister` — APNs token removal       (client → bridge)
//!
//! For one transition release the bridge also keeps the legacy `rfed.apns`
//! registration destination alive as an alias for `apns.register`, so older
//! clients can still refresh their token while iOS moves to the canonical
//! `apns.*` naming. The old `rfed.notify` wake destination remains retired.
//!
//! Beside those the bridge takes the new form of RFed.md sections 6.3 and
//! 6.4 at one more destination, `rfed.push` (see push.rs): a token is
//! registered with a request on a link identified with the device's alias,
//! and a wake is one packet that the bridge cannot read.

use std::io::Cursor;
use std::sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}};
use std::thread;
use std::time::Duration;

use log::{debug, error, info, warn};
use rmpv::decode::read_value;
use rmpv::Value;

use reticulum_rust::destination::{Destination, DestinationType, ALLOW_ALL, PROVE_ALL};
use reticulum_rust::identity::Identity;
use reticulum_rust::link::LinkHandle;
use reticulum_rust::network_stamps::{set_stamping, Stamping};
use reticulum_rust::packet::Packet;
use reticulum_rust::reticulum::Reticulum;
use reticulum_rust::transport::Transport;

use crate::apns::{ApnsSender, SendResult, Wake};
use crate::config::BridgeConfig;
use crate::db::{ApnsEnv, Filed, TokenDB};
use crate::push;

// Canonical apns-bridge aspects (dot-notation wire names).
const RELAY_APP:        &str = "apns";
const RELAY_ASPECT:     &str = "relay";
const REGISTER_APP:     &str = "apns";
const REGISTER_ASPECT:  &str = "register";
const LEGACY_REGISTER_APP: &str = "rfed";
const LEGACY_REGISTER_ASPECT: &str = "apns";
const UNREGISTER_APP:   &str = "apns";
const UNREGISTER_ASPECT: &str = "unregister";

// How often rfed.push is announced. A Reticulum 1.6 node forgets a path that
// nobody has used for 105 minutes, and counts an announce less than an hour
// after the last one against the address.
const PUSH_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(65 * 60);

// The same for the older addresses. Only programs without network stamps use
// them, and those reach nothing through a Reticulum 1.6 node.
const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

// ── Shared state ──────────────────────────────────────────────────────────────

struct BridgeState {
    db:           Arc<Mutex<TokenDB>>,
    apns:         Arc<ApnsSender>,
    notify_count: AtomicU64,
    /// Wake packets of the new form taken at `rfed.push`.
    wake_count:   AtomicU64,
    push_count:   AtomicU64,
    push_fail:    AtomicU64,
}

// ── Bridge entry point ─────────────────────────────────────────────────────────

pub fn run(cfg: &BridgeConfig, db: TokenDB, apns: ApnsSender) -> Result<(), String> {
    // ── Init Reticulum ────────────────────────────────────────────────────────
    // A Reticulum 1.6 node passes on only an announce or a path request with a
    // network stamp, and opens only a link that has one.
    set_stamping(Stamping::All);
    let _rns_dir = init_reticulum(cfg)?;

    // ── Load / create identity ────────────────────────────────────────────────
    let identity = load_or_create_identity(&cfg.identity_path)?;
    if let Some(h) = &identity.hash {
        info!("Bridge identity: {}", hex::encode(h));
    }

    // ── Shared state ──────────────────────────────────────────────────────────
    let state = Arc::new(BridgeState {
        db:           Arc::new(Mutex::new(db)),
        apns:         Arc::new(apns),
        notify_count: AtomicU64::new(0),
        wake_count:   AtomicU64::new(0),
        push_count:   AtomicU64::new(0),
        push_fail:    AtomicU64::new(0),
    });

    // ── apns.relay destination ────────────────────────────────────────────────
    // Wake-packet endpoint: rfed posts a small msgpack map here and the
    // bridge fans out an APNs push. Plain-packet and link-established
    // callbacks both feed `dispatch_wake`.
    let mut relay_dest = Destination::new_inbound(
        Some(identity.clone()),
        DestinationType::Single,
        RELAY_APP.to_string(),
        vec![RELAY_ASPECT.to_string()],
    )
    .map_err(|e| format!("cannot create apns.relay destination: {e}"))?;
    info!("apns.relay      hash: {}", hex_dest(&relay_dest));

    {
        let state2 = Arc::clone(&state);
        relay_dest.set_packet_callback(Some(Arc::new(move |data: &[u8], _pkt| {
            debug!("[apns.relay] inbound packet from transport, size={}", data.len());
            let raw = data.to_vec();
            let s = Arc::clone(&state2);
            thread::spawn(move || dispatch_wake(raw, &s));
        })));
    }

    {
        let state2 = Arc::clone(&state);
        relay_dest.set_link_established_callback(Some(Arc::new(move |link: LinkHandle| {
            debug!("[apns.relay] link established");
            let s = Arc::clone(&state2);
            link.set_packet_callback(Some(Arc::new(move |data: &[u8], _pkt| {
                debug!("[apns.relay] inbound packet from link, size={}", data.len());
                let raw = data.to_vec();
                let s2 = Arc::clone(&s);
                thread::spawn(move || dispatch_wake(raw, &s2));
            })));
        })));
    }

    Transport::register_destination(relay_dest.clone());

    // ── apns.register destination ─────────────────────────────────────────────
    // Token registration / refresh. Payload is a msgpack map with
    // `subscriber_hash` (bin16) and `apns_token` (64-char hex str), plus
    // optional `env` ("sandbox" | "production").
    let mut register_dest = Destination::new_inbound(
        Some(identity.clone()),
        DestinationType::Single,
        REGISTER_APP.to_string(),
        vec![REGISTER_ASPECT.to_string()],
    )
    .map_err(|e| format!("cannot create apns.register destination: {e}"))?;
    info!("apns.register   hash: {}", hex_dest(&register_dest));

    {
        let state2 = Arc::clone(&state);
        register_dest.set_packet_callback(Some(Arc::new(move |data: &[u8], _pkt| {
            handle_register(data, &state2);
        })));
    }

    {
        let state2 = Arc::clone(&state);
        register_dest.set_link_established_callback(Some(Arc::new(move |link: LinkHandle| {
            debug!("[apns.register] link established");
            let s = Arc::clone(&state2);
            link.set_packet_callback(Some(Arc::new(move |data: &[u8], _pkt| {
                debug!("[apns.register] inbound packet from link, size={}", data.len());
                handle_register(data, &s);
            })));
        })));
    }

    Transport::register_destination(register_dest.clone());

    // ── rfed.apns legacy registration alias ─────────────────────────────────
    // One-release compatibility alias while clients migrate to apns.register.
    let mut legacy_register_dest = Destination::new_inbound(
        Some(identity.clone()),
        DestinationType::Single,
        LEGACY_REGISTER_APP.to_string(),
        vec![LEGACY_REGISTER_ASPECT.to_string()],
    )
    .map_err(|e| format!("cannot create legacy rfed.apns destination: {e}"))?;
    info!("rfed.apns (legacy) hash: {}", hex_dest(&legacy_register_dest));

    {
        let state2 = Arc::clone(&state);
        legacy_register_dest.set_packet_callback(Some(Arc::new(move |data: &[u8], _pkt| {
            handle_register(data, &state2);
        })));
    }

    {
        let state2 = Arc::clone(&state);
        legacy_register_dest.set_link_established_callback(Some(Arc::new(move |link: LinkHandle| {
            debug!("[rfed.apns] link established (legacy alias)");
            let s = Arc::clone(&state2);
            link.set_packet_callback(Some(Arc::new(move |data: &[u8], _pkt| {
                debug!("[rfed.apns] inbound packet from link, size={}", data.len());
                handle_register(data, &s);
            })));
        })));
    }

    Transport::register_destination(legacy_register_dest.clone());

    // ── apns.unregister destination ───────────────────────────────────────────
    // Explicit token removal. Payload is a msgpack map with just
    // `subscriber_hash` (bin16); any `apns_token` field is ignored.
    let mut unregister_dest = Destination::new_inbound(
        Some(identity.clone()),
        DestinationType::Single,
        UNREGISTER_APP.to_string(),
        vec![UNREGISTER_ASPECT.to_string()],
    )
    .map_err(|e| format!("cannot create apns.unregister destination: {e}"))?;
    info!("apns.unregister hash: {}", hex_dest(&unregister_dest));
    // Every packet that reaches apns.unregister is proved (RFed.md sections
    // 6.4 and 11): an app that changes to the new form removes its token here
    // first, asks Reticulum's proof, and registers at rfed.push once the
    // removal is proved. The proof says that the packet arrived here, and
    // nothing more: a removal for an address that holds no token, or a packet
    // of another form, is proved like any other. The removal is handled and
    // logged as before, and answered with nothing.
    unregister_dest
        .set_proof_strategy(PROVE_ALL)
        .map_err(|e| format!("cannot set apns.unregister to prove every packet: {e}"))?;

    {
        let state2 = Arc::clone(&state);
        unregister_dest.set_packet_callback(Some(Arc::new(move |data: &[u8], _pkt| {
            handle_unregister(data, &state2);
        })));
    }

    {
        let state2 = Arc::clone(&state);
        unregister_dest.set_link_established_callback(Some(Arc::new(move |link: LinkHandle| {
            debug!("[apns.unregister] link established");
            let s = Arc::clone(&state2);
            link.set_packet_callback(Some(Arc::new(move |data: &[u8], _pkt| {
                debug!("[apns.unregister] inbound packet from link, size={}", data.len());
                handle_unregister(data, &s);
            })));
        })));
    }

    Transport::register_destination(unregister_dest.clone());

    // ── rfed.push destination ─────────────────────────────────────────────────
    // The new form (RFed.md sections 6.3 and 6.4, push.rs). A device
    // registers and removes its token with a request on a link, and the
    // token is filed under the wake address of the link's identity. A node
    // sends a wake as one packet. Nothing here reads or changes what the
    // destinations above hold.
    let mut push_dest = Destination::new_inbound(
        Some(identity.clone()),
        DestinationType::Single,
        push::APP.to_string(),
        vec![push::ASPECT.to_string()],
    )
    .map_err(|e| format!("cannot create rfed.push destination: {e}"))?;
    info!("rfed.push       hash: {}", hex_dest(&push_dest));
    // Every packet that reaches rfed.push is proved (RFed.md section 6.4): a
    // node asks Reticulum's proof of each wake packet, and sends the wake
    // again where none comes. The proof says that the packet arrived here,
    // and nothing more. Of the destinations above, apns.unregister proves
    // all in the same way; the others prove nothing, as before.
    push_dest
        .set_proof_strategy(PROVE_ALL)
        .map_err(|e| format!("cannot set rfed.push to prove every packet: {e}"))?;

    {
        let state2 = Arc::clone(&state);
        push_dest.set_packet_callback(Some(Arc::new(move |data: &[u8], packet: &Packet| {
            if push::on_a_link(packet.destination_type) {
                warn!("PUSH dropped   a packet that came on a link ({} bytes): a wake is one packet to the address", data.len());
                return;
            }
            let (data, packet_size) = (data.to_vec(), packet.raw.len());
            let s = Arc::clone(&state2);
            thread::spawn(move || dispatch_push(data, packet_size, &s));
        })));
    }

    {
        let state2 = Arc::clone(&state);
        push_dest
            .register_request_handler(
                push::REGISTER_PATH.to_string(),
                Some(Arc::new(
                    move |_path: &str, data: &[u8], _request_id: &[u8], caller: Option<&Identity>, _link: Option<&LinkHandle>, _requested_at: f64| -> Vec<u8> {
                        let caller = caller.and_then(|identity| identity.hash.as_deref());
                        push::register(&state2.db.lock().unwrap(), data, caller)
                    },
                )),
                ALLOW_ALL,
                None,
                false,
            )
            .map_err(|e| format!("cannot take {} at rfed.push: {e}", push::REGISTER_PATH))?;
    }

    {
        let state2 = Arc::clone(&state);
        push_dest
            .register_request_handler(
                push::UNREGISTER_PATH.to_string(),
                Some(Arc::new(
                    move |_path: &str, data: &[u8], _request_id: &[u8], caller: Option<&Identity>, _link: Option<&LinkHandle>, _requested_at: f64| -> Vec<u8> {
                        let caller = caller.and_then(|identity| identity.hash.as_deref());
                        push::unregister(&state2.db.lock().unwrap(), data, caller)
                    },
                )),
                ALLOW_ALL,
                None,
                false,
            )
            .map_err(|e| format!("cannot take {} at rfed.push: {e}", push::UNREGISTER_PATH))?;
    }

    Transport::register_destination(push_dest.clone());

    let reg_count = state.db.lock().unwrap().count().unwrap_or(0);
    let push_reg_count = state.db.lock().unwrap().push_count().unwrap_or(0);
    info!("rfed.push: {} tokens registered in the new form", push_reg_count);
    info!("Bridge running — {} tokens registered", reg_count);

    // ── Announces ─────────────────────────────────────────────────────────────
    // Hand the destinations to Transport's announce daemon: it announces them
    // on every interface up-edge (the LAN link to the gateway coming back
    // after a gateway restart — on 2026-09-23 a manual 6-hour loop left the
    // bridges unannounced for the rest of the period) and at their interval
    // after that, paced per interface.
    Transport::publish_destination(relay_dest.hash.clone(), Some(ANNOUNCE_INTERVAL), None);
    Transport::publish_destination(register_dest.hash.clone(), Some(ANNOUNCE_INTERVAL), None);
    Transport::publish_destination(legacy_register_dest.hash.clone(), Some(ANNOUNCE_INTERVAL), None);
    Transport::publish_destination(unregister_dest.hash.clone(), Some(ANNOUNCE_INTERVAL), None);
    Transport::publish_destination(push_dest.hash.clone(), Some(PUSH_ANNOUNCE_INTERVAL), None);
    loop {
        thread::park();
    }
}

// ── Reticulum initialisation ──────────────────────────────────────────────────

fn init_reticulum(cfg: &BridgeConfig) -> Result<std::path::PathBuf, String> {
    if let Some(rns_config) = &cfg.rns_config {
        let dir = std::path::PathBuf::from(rns_config);
        info!("Using external Reticulum config dir {}", dir.display());
        Reticulum::init(Some(dir.clone()), None, None, None, false, None)
            .map_err(|e| format!("Reticulum init failed: {e}"))?;
        return Ok(dir);
    }

    let endpoints = cfg.legacy_tcp_endpoints();
    if cfg.has_legacy_tcp_config() {
        if endpoints.is_empty() {
            return Err(
                "legacy bridge transport config is incomplete; use bridge.rns_config or native [reticulum]/[interfaces] sections instead".to_string(),
            );
        }

        warn!(
            "bridge.rns_tcp_host / rns_tcp_port / rns_tcp_endpoints is deprecated; use native [interfaces] entries in the main config file"
        );

        // Compatibility path: synthesize a minimal Reticulum config next to the
        // identity file for older bridge configs that still use bridge.rns_tcp_*.
        let identity_path = std::path::Path::new(&cfg.identity_path);
        let config_dir = identity_path
            .parent()
            .unwrap_or(std::path::Path::new("."))
            .join("reticulum");
        std::fs::create_dir_all(&config_dir)
            .map_err(|e| format!("cannot create reticulum dir: {e}"))?;

        let mut config_text = String::new();
        config_text.push_str("[reticulum]\n  enable_transport = false\n  share_instance = false\n\n");
        config_text.push_str("[interfaces]\n");
        for (idx, (host, port)) in endpoints.iter().enumerate() {
            config_text.push_str(&format!(
                "\n  [[ApnsBridgeTCP{n}]]\n    type = TCPClientInterface\n    target_host = {host}\n    target_port = {port}\n    enabled = yes\n",
                n = idx + 1,
            ));
        }

        let config_file = config_dir.join("config");
        std::fs::write(&config_file, &config_text)
            .map_err(|e| format!("cannot write reticulum config: {e}"))?;

        let summary = endpoints
            .iter()
            .map(|(h, p)| format!("{h}:{p}"))
            .collect::<Vec<_>>()
            .join(", ");
        info!(
            "Using {} legacy TCP interface(s) → {} (configdir: {})",
            endpoints.len(),
            summary,
            config_dir.display(),
        );

        Reticulum::init(Some(config_dir.clone()), None, None, None, false, None)
            .map_err(|e| format!("Reticulum init failed: {e}"))?;
        return Ok(config_dir);
    }

    if !cfg.has_native_reticulum_config() {
        return Err(
            "config must include native [reticulum] and [interfaces] sections, or use the legacy bridge.rns_config / bridge.rns_tcp_* keys"
                .to_string(),
        );
    }

    // Preferred path: use the same config file format as rfed/rnsd. Copy the
    // whole bridge config into a private `_rns/config` so Reticulum reads the
    // native `[reticulum]` / `[interfaces]` sections directly and ignores the
    // bridge-specific `[bridge]` / `[apns]` sections.
    let config_dir = cfg
        .config_file
        .parent()
        .unwrap_or(std::path::Path::new("."))
        .join("_rns");
    std::fs::create_dir_all(&config_dir)
        .map_err(|e| format!("cannot create reticulum dir: {e}"))?;
    let config_file = config_dir.join("config");
    if cfg.config_file != config_file {
        std::fs::copy(&cfg.config_file, &config_file)
            .map_err(|e| format!("cannot prepare reticulum config: {e}"))?;
    }
    info!(
        "Using native Reticulum config from {} (configdir: {})",
        cfg.config_file.display(),
        config_dir.display(),
    );

    Reticulum::init(Some(config_dir.clone()), None, None, None, false, None)
        .map_err(|e| format!("Reticulum init failed: {e}"))?;
    Ok(config_dir)
}

// ── Identity ──────────────────────────────────────────────────────────────────

fn load_or_create_identity(path_str: &str) -> Result<Identity, String> {
    let path = std::path::Path::new(path_str);
    if path.exists() {
        let id = Identity::from_file(path)
            .map_err(|e| format!("failed to load identity from {}: {e}", path.display()))?;
        info!("Loaded identity from {}", path.display());
        Ok(id)
    } else {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("cannot create identity dir: {e}"))?;
        }
        let id = Identity::new(true);
        id.to_file(path)
            .map_err(|e| format!("failed to save identity to {}: {e}", path.display()))?;
        info!("Created new identity at {}", path.display());
        Ok(id)
    }
}

// ── Wake packet dispatch ──────────────────────────────────────────────────────

fn dispatch_wake(raw: Vec<u8>, state: &BridgeState) {
    debug!("[dispatch_wake] inbound packet received, size={} bytes", raw.len());
    
    let map = match parse_msgpack_map(&raw) {
        Some(m) => m,
        None => {
            warn!("[dispatch_wake] cannot parse msgpack map (raw_size={})", raw.len());
            return;
        }
    };

    let wake = match wake_from_map(&map) {
        Some(wake) => wake,
        None => {
            warn!("[dispatch_wake] missing valid 'receiver' key");
            return;
        }
    };
    let receiver_hex = wake.receiver.clone();

    let n = state.notify_count.fetch_add(1, Ordering::Relaxed) + 1;
    info!("NOTIFY #{n} received  receiver={receiver_hex} sender={} channel={} message={}",
          wake.sender.as_deref().unwrap_or("-"),
          wake.channel.as_deref().unwrap_or("-"),
          wake.message.as_deref().unwrap_or("-"));

    let (apns_token, env) = match state.db.lock().unwrap().get_token(&receiver_hex) {
        Ok(Some(t)) => t,
        Ok(None) => {
            info!("NOTIFY #{n} skipped   receiver={receiver_hex} (no APNs token registered)");
            return;
        }
        Err(e) => {
            error!("NOTIFY #{n} db error: {e}");
            return;
        }
    };

    // When the registered env is Sandbox, also push to Production. macOS
    // Catalyst Debug builds carry aps-environment=development but their
    // device token is sometimes bound to the production gateway, so the
    // sandbox push returns 200 OK from Apple while apsd never sees it.
    // Fanning out covers both binding cases without retrying.
    let envs: &[ApnsEnv] = match env {
        ApnsEnv::Sandbox    => &[ApnsEnv::Sandbox, ApnsEnv::Production],
        ApnsEnv::Production => &[ApnsEnv::Production],
    };

    let mut primary_result: Option<SendResult> = None;
    for &send_env in envs {
        let result = state.apns.send(&apns_token, send_env, &wake);

        if result.success {
            let pushed = state.push_count.fetch_add(1, Ordering::Relaxed) + 1;
            info!("NOTIFY #{n} pushed    receiver={receiver_hex} env={} → APNs OK  (total pushed: {pushed})",
                  send_env.as_db_str());
        } else if ApnsSender::should_invalidate(result.http_code, result.reason.as_deref()) {
            let failed = state.push_fail.fetch_add(1, Ordering::Relaxed) + 1;
            // Only purge the stored token if the *registered* env reported the
            // token as invalid; a BadDeviceToken from the fanout gateway just
            // means the token doesn't belong to that environment and is
            // expected for one of the two sends.
            if send_env == env {
                state.db.lock().unwrap().invalidate_token(&apns_token, env).ok();
                warn!("NOTIFY #{n} purged    receiver={receiver_hex} env={} — stale token (reason={:?}), total failed: {failed}",
                      send_env.as_db_str(), result.reason);
            } else {
                info!("NOTIFY #{n} fanout    receiver={receiver_hex} env={} rejected token (reason={:?}) — expected, not purging",
                      send_env.as_db_str(), result.reason);
            }
        } else {
            let failed = state.push_fail.fetch_add(1, Ordering::Relaxed) + 1;
            error!("NOTIFY #{n} FAILED    receiver={receiver_hex} env={} — HTTP {} reason={:?}  (total failed: {failed})",
                   send_env.as_db_str(), result.http_code, result.reason);
        }

        if send_env == env {
            primary_result = Some(result);
        }
    }
    let _ = primary_result;
}

// ── The new form: a wake packet at rfed.push ──────────────────────────────────

/// One packet at `rfed.push` (RFed.md section 6.3): a wake packet gives one
/// push, once, to the token filed under its wake address. With no token
/// there the wake is dropped, and so is a packet of another form.
/// `packet_size` is the size of the packet as it travelled.
fn dispatch_push(data: Vec<u8>, packet_size: usize, state: &BridgeState) {
    let Some(packet) = push::wake_packet(&data) else {
        warn!("PUSH dropped   a packet that is no wake packet ({} bytes)", data.len());
        return;
    };
    let address = hex::encode(&packet.wake_address);

    let n = state.wake_count.fetch_add(1, Ordering::Relaxed) + 1;
    info!("PUSH #{n} received  wake_address={address} id={} ({} bytes in a packet of {packet_size})",
          hex::encode(&packet.id), data.len());
    debug!("PUSH #{n} packet    {}", hex::encode(&data));

    let filed = state.db.lock().unwrap().push_token(&address);
    let (token, env) = match filed {
        Ok(Filed::Token(token, env)) => (token, env),
        Ok(Filed::None) => {
            info!("PUSH #{n} skipped   wake_address={address} (no token registered)");
            return;
        }
        Ok(Filed::Ended) => {
            info!("PUSH #{n} skipped   wake_address={address} (its token ended, a year after it was registered)");
            return;
        }
        Err(e) => {
            error!("PUSH #{n} db error: {e}");
            return;
        }
    };

    // Sent the way `dispatch_wake` sends today's push to a token of that
    // environment: a sandbox token's push goes to both of Apple's hosts.
    let envs: &[ApnsEnv] = match env {
        ApnsEnv::Sandbox    => &[ApnsEnv::Sandbox, ApnsEnv::Production],
        ApnsEnv::Production => &[ApnsEnv::Production],
    };
    for &send_env in envs {
        let result = state.apns.send_wake(&token, send_env, &packet.id, &packet.wake);
        push_sent(n, &address, &token, env, send_env, &result, state);
    }
}

/// What follows from Apple's answer to a push of the new form, as
/// `dispatch_wake` has it for today's push: a token that the host of its own
/// environment reports dead is removed, from the new form's table.
fn push_sent(
    n:        u64,
    address:  &str,
    token:    &str,
    env:      ApnsEnv,
    send_env: ApnsEnv,
    result:   &SendResult,
    state:    &BridgeState,
) {
    if result.success {
        let pushed = state.push_count.fetch_add(1, Ordering::Relaxed) + 1;
        info!("PUSH #{n} pushed    wake_address={address} env={} → APNs OK  (total pushed: {pushed})",
              send_env.as_db_str());
    } else if ApnsSender::should_invalidate(result.http_code, result.reason.as_deref()) {
        let failed = state.push_fail.fetch_add(1, Ordering::Relaxed) + 1;
        if send_env == env {
            state.db.lock().unwrap().push_invalidate(token, env).ok();
            warn!("PUSH #{n} purged    wake_address={address} env={} — stale token (reason={:?}), total failed: {failed}",
                  send_env.as_db_str(), result.reason);
        } else {
            info!("PUSH #{n} fanout    wake_address={address} env={} rejected token (reason={:?}) — expected, not purging",
                  send_env.as_db_str(), result.reason);
        }
    } else {
        let failed = state.push_fail.fetch_add(1, Ordering::Relaxed) + 1;
        error!("PUSH #{n} FAILED    wake_address={address} env={} — HTTP {} reason={:?}  (total failed: {failed})",
               send_env.as_db_str(), result.http_code, result.reason);
    }
}

/// The wake in a decoded wake map (RFed-spec Notify.md "Wake packet"), or
/// `None` without a 16-byte `receiver`. A hash of the wrong length is left
/// out, and the wake goes on without it.
fn wake_from_map(map: &[(Value, Value)]) -> Option<Wake> {
    let field = |key: &str, len: usize| map_get_bin(map, key).filter(|b| b.len() == len).map(hex::encode);
    Some(Wake {
        receiver: field("receiver", 16)?,
        sender:   field("sender", 16),
        channel:  field("channel", 16),
        message:  field("message", 32),
    })
}

// ── Registration packet handler ───────────────────────────────────────────────

fn handle_register(data: &[u8], state: &BridgeState) {
    let result = try_handle_register(data, state);
    if let Err(e) = result {
        warn!("apns.register: rejected — {e}");
    }
}

/// Dedicated handler for the `apns.unregister` destination. Ignores any
/// `apns_token` field and unconditionally removes the subscriber.
fn handle_unregister(data: &[u8], state: &BridgeState) {
    if let Err(e) = try_handle_unregister(data, state) {
        warn!("apns.unregister: rejected — {e}");
    }
}

fn try_handle_unregister(data: &[u8], state: &BridgeState) -> Result<(), String> {
    let map = parse_msgpack_map(data).ok_or("cannot parse msgpack map")?;
    let sub_bytes = map_get_bin(&map, "subscriber_hash")
        .ok_or("subscriber_hash must be 16 bytes")?;
    if sub_bytes.len() != 16 {
        return Err("subscriber_hash must be 16 bytes".to_string());
    }
    let sub_hex = hex::encode(&sub_bytes);
    let removed = state.db.lock().unwrap()
        .unregister(&sub_hex)
        .map_err(|e| format!("db unregister error: {e}"))?;
    info!("apns.unregister: {} for {sub_hex}",
          if removed { "removed" } else { "not found" });
    Ok(())
}

fn try_handle_register(data: &[u8], state: &BridgeState) -> Result<(), String> {
    let map = parse_msgpack_map(data).ok_or("cannot parse msgpack map")?;

    let sub_bytes = map_get_bin(&map, "subscriber_hash")
        .ok_or("subscriber_hash must be 16 bytes")?;
    if sub_bytes.len() != 16 {
        return Err("subscriber_hash must be 16 bytes".to_string());
    }
    let sub_hex = hex::encode(&sub_bytes);

    match map_get_str(&map, "apns_token") {
        Some(token) => {
            // Register / refresh
            if token.len() != 64 || !token.chars().all(|c| c.is_ascii_hexdigit()) {
                return Err("apns_token must be 64-char lowercase hex".to_string());
            }
            let token_lower = token.to_lowercase();

            // Optional `env` field (v2 protocol).  Falls back to the
            // bridge's configured default for v1 clients that don't send it.
            let env = match map_get_str(&map, "env") {
                Some(s) => ApnsEnv::parse(&s)
                    .ok_or_else(|| format!("env must be 'sandbox' or 'production', got {s:?}"))?,
                None => state.apns.default_env(),
            };

            state.db.lock().unwrap()
                .register(&sub_hex, &token_lower, env)
                .map_err(|e| format!("db register error: {e}"))?;
            info!("apns.register: token stored for {sub_hex} env={}", env.as_db_str());
        }
        None => {
            // Backwards-compatible unregister via apns.register with no token.
            let removed = state.db.lock().unwrap()
                .unregister(&sub_hex)
                .map_err(|e| format!("db unregister error: {e}"))?;
            info!("apns.register: {} for {sub_hex} (unregister via missing token)",
                  if removed { "removed" } else { "not found" });
        }
    }
    Ok(())
}

// ── msgpack helpers ───────────────────────────────────────────────────────────

fn parse_msgpack_map(data: &[u8]) -> Option<Vec<(Value, Value)>> {
    let mut cursor = Cursor::new(data);
    match read_value(&mut cursor) {
        Ok(Value::Map(m)) => Some(m),
        _ => None,
    }
}

fn map_get_bin(map: &[(Value, Value)], key: &str) -> Option<Vec<u8>> {
    map.iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .and_then(|(_, v)| match v {
            Value::Binary(b) => Some(b.clone()),
            _ => None,
        })
}

fn map_get_str(map: &[(Value, Value)], key: &str) -> Option<String> {
    map.iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .and_then(|(_, v)| v.as_str().map(|s| s.to_string()))
}

fn hex_dest(dest: &Destination) -> String {
    hex::encode(&dest.hash)
}

#[cfg(test)]
mod tests {
    use rmpv::encode::write_value;
    use rmpv::Value;

    use reticulum_rust::destination::Destination;

    use std::path::{Path, PathBuf};
    use std::sync::atomic::AtomicU64;
    use std::sync::{Arc, Mutex};

    use serde_json::json;

    use super::{
        dispatch_push, dispatch_wake, map_get_bin, parse_msgpack_map, push_sent, wake_from_map, BridgeState,
        LEGACY_REGISTER_APP, LEGACY_REGISTER_ASPECT,
        RELAY_APP, RELAY_ASPECT,
        REGISTER_APP, REGISTER_ASPECT,
        UNREGISTER_APP, UNREGISTER_ASPECT,
    };
    use crate::apns::{ApnsSender, SendResult};
    use crate::db::{ApnsEnv, Filed, TokenDB, PUSH_TOKEN_LIFE_SECS};
    use crate::push;

    /// Identity hash used by the canonical aspect pin tests across the
    /// workspace (matches `rfed::destinations::tests::TEST_IDENTITY_HASH`).
    /// Keeping the same constant here lets a single audit script compare
    /// rfed and apns-bridge aspect hashes head-to-head.
    const TEST_IDENTITY_HASH: [u8; 16] = [
        0xc2, 0x87, 0xb8, 0x44, 0xb2, 0xb6, 0xf8, 0xd6,
        0x01, 0x3b, 0x0a, 0x96, 0x2e, 0xb2, 0x10, 0x7b,
    ];

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{:02x}", b)).collect()
    }

    fn dest_hash(app: &str, aspect: &str) -> Vec<u8> {
        Destination::hash(Some(&TEST_IDENTITY_HASH), app, &[aspect])
    }

    fn encode_map(entries: Vec<(Value, Value)>) -> Vec<u8> {
        let mut payload = Vec::new();
        write_value(&mut payload, &Value::Map(entries)).expect("encode msgpack map");
        payload
    }

    #[test]
    fn wake_parser_accepts_binary_receiver_field() {
        let receiver = vec![0x55u8; 16];
        let payload = encode_map(vec![
            (
                Value::String("receiver".into()),
                Value::Binary(receiver.clone()),
            ),
        ]);

        let map = parse_msgpack_map(&payload).expect("parse wake map");
        assert_eq!(map_get_bin(&map, "receiver"), Some(receiver));
    }

    #[test]
    fn a_wake_carries_its_message_id_as_hex() {
        let message = vec![0x22u8; 32];
        let payload = encode_map(vec![
            (Value::String("receiver".into()), Value::Binary(vec![0x55; 16])),
            (Value::String("message".into()), Value::Binary(message.clone())),
        ]);

        let wake = wake_from_map(&parse_msgpack_map(&payload).unwrap()).expect("a wake");
        assert_eq!(wake.receiver, hex(&[0x55; 16]));
        assert_eq!(wake.message, Some(hex(&message)));
        assert_eq!(wake.sender, None);
        assert_eq!(wake.channel, None);
    }

    #[test]
    fn a_message_id_that_is_not_32_bytes_is_left_out() {
        let payload = encode_map(vec![
            (Value::String("receiver".into()), Value::Binary(vec![0x55; 16])),
            (Value::String("message".into()), Value::Binary(vec![0x22; 16])),
        ]);

        let wake = wake_from_map(&parse_msgpack_map(&payload).unwrap()).expect("the wake goes on");
        assert_eq!(wake.message, None);
    }

    #[test]
    fn a_wake_without_a_receiver_is_none() {
        let payload = encode_map(vec![(Value::String("message".into()), Value::Binary(vec![0x22; 32]))]);
        assert_eq!(wake_from_map(&parse_msgpack_map(&payload).unwrap()), None);
    }

    #[test]
    fn wake_parser_rejects_string_receiver_field() {
        let payload = encode_map(vec![
            (
                Value::String("receiver".into()),
                Value::String("00112233445566778899aabbccddeeff".into()),
            ),
        ]);

        let map = parse_msgpack_map(&payload).expect("parse wake map");
        assert_eq!(map_get_bin(&map, "receiver"), None);
    }

    #[test]
    fn registration_parser_accepts_binary_subscriber_hash() {
        let subscriber = vec![0x66u8; 16];
        let payload = encode_map(vec![
            (
                Value::String("subscriber_hash".into()),
                Value::Binary(subscriber.clone()),
            ),
            (
                Value::String("apns_token".into()),
                Value::String(
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
                ),
            ),
        ]);

        let map = parse_msgpack_map(&payload).expect("parse registration map");
        assert_eq!(map_get_bin(&map, "subscriber_hash"), Some(subscriber));
    }

    // ── The new form at rfed.push ────────────────────────────────────────

    const PROD_HOST: &str = "https://api.push.apple.com";
    const SANDBOX_HOST: &str = "https://api.sandbox.push.apple.com";

    /// A bridge's state in a folder of this test's own, writing its pushes
    /// to the file `pushes` there.
    fn state(name: &str) -> (BridgeState, PathBuf) {
        let folder = crate::apns::tests::folder_with_a_key(name);
        let apns = ApnsSender::new(&crate::apns::tests::config(), &folder.join("key.p8"), Some(&folder.join("pushes"))).unwrap();
        let db = TokenDB::open(&folder.join("tokens.db")).unwrap();
        let state = BridgeState {
            db:           Arc::new(Mutex::new(db)),
            apns:         Arc::new(apns),
            notify_count: AtomicU64::new(0),
            wake_count:   AtomicU64::new(0),
            push_count:   AtomicU64::new(0),
            push_fail:    AtomicU64::new(0),
        };
        (state, folder)
    }

    fn pushes(folder: &Path) -> Vec<serde_json::Value> {
        let written = std::fs::read_to_string(folder.join("pushes")).unwrap();
        written.lines().map(|line| serde_json::from_str(line).unwrap()).collect()
    }

    fn body(push: &serde_json::Value) -> serde_json::Value {
        serde_json::from_str(push["body"].as_str().unwrap()).unwrap()
    }

    fn wake_packet(wake_address: &[u8], id: &[u8], wake: &[u8]) -> Vec<u8> {
        let mut packet = Vec::new();
        write_value(
            &mut packet,
            &Value::Array(vec![
                Value::Binary(wake_address.to_vec()),
                Value::Binary(id.to_vec()),
                Value::Binary(wake.to_vec()),
            ]),
        )
        .unwrap();
        packet
    }

    #[test]
    fn a_wake_packet_gives_one_push_to_the_token_filed_under_its_wake_address() {
        let (state, folder) = state("push-one");
        let (address, id) = ([0xa1u8; 16], [0x1du8; 16]);
        state.db.lock().unwrap().push_register(&hex(&address), "the token", ApnsEnv::Production).unwrap();

        dispatch_push(wake_packet(&address, &id, b"encrypted"), 260, &state);

        let pushes = pushes(&folder);
        assert_eq!(pushes.len(), 1, "one push, once");
        assert_eq!(pushes[0]["host"], json!(PROD_HOST));
        assert_eq!(pushes[0]["token"], json!("the token"));
        assert_eq!(pushes[0]["headers"]["apns-collapse-id"], json!(hex(&id)));
        assert_eq!(body(&pushes[0])["rfed"], json!({ "id": hex(&id), "wake": "ZW5jcnlwdGVk" }));
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn a_sandbox_tokens_push_goes_to_both_hosts_as_todays_does() {
        let (state, folder) = state("push-sandbox");
        let (address, id) = ([0xa2u8; 16], [0x2du8; 16]);
        state.db.lock().unwrap().push_register(&hex(&address), "the token", ApnsEnv::Sandbox).unwrap();

        dispatch_push(wake_packet(&address, &id, b"encrypted"), 260, &state);

        let pushes = pushes(&folder);
        let hosts: Vec<&str> = pushes.iter().map(|push| push["host"].as_str().unwrap()).collect();
        assert_eq!(hosts, [SANDBOX_HOST, PROD_HOST]);
        assert_eq!(pushes[0]["body"], pushes[1]["body"]);
        assert_eq!(pushes[0]["headers"], pushes[1]["headers"]);
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn a_wake_for_an_unknown_wake_address_and_a_packet_of_another_form_are_dropped() {
        let (state, folder) = state("push-dropped");
        let (address, other, id) = ([0xa3u8; 16], [0xb3u8; 16], [0x3du8; 16]);
        let db = |f: &dyn Fn(&TokenDB)| f(&state.db.lock().unwrap());
        db(&|db| db.push_register(&hex(&address), "the token", ApnsEnv::Production).unwrap());
        // A token of the old form under the same hash is no token of the new form.
        db(&|db| db.register(&hex(&other), &"ab".repeat(32), ApnsEnv::Production).unwrap());

        dispatch_push(wake_packet(&other, &id, b"encrypted"), 260, &state);
        dispatch_push(wake_packet(&address[..15], &id, b"encrypted"), 260, &state);
        dispatch_push(wake_packet(&address, &id[..15], b"encrypted"), 260, &state);
        dispatch_push(vec![0xc0], 100, &state);
        dispatch_push(Vec::new(), 100, &state);
        // An old wake is no wake packet of the new form, and the reverse.
        let mut old_wake = Vec::new();
        write_value(&mut old_wake, &Value::Map(vec![(Value::String("receiver".into()), Value::Binary(other.to_vec()))])).unwrap();
        dispatch_push(old_wake, 100, &state);
        dispatch_wake(wake_packet(&address, &id, b"encrypted"), &state);
        assert_eq!(pushes(&folder).len(), 0);

        // A token whose year is over gives no push, and is removed when the wake looks at it.
        let long_ago = 1_700_000_000 - PUSH_TOKEN_LIFE_SECS;
        db(&|db| db.push_register_at(&hex(&address), "the token", ApnsEnv::Production, long_ago).unwrap());
        dispatch_push(wake_packet(&address, &id, b"encrypted"), 260, &state);
        assert_eq!(pushes(&folder).len(), 0);
        db(&|db| assert_eq!(db.push_count().unwrap(), 0));
        db(&|db| assert_eq!(db.count().unwrap(), 1, "the old form's token stays"));
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn an_old_wake_and_a_new_wake_each_give_the_push_of_their_own_form() {
        let (state, folder) = state("push-both");
        let (address, id) = ([0xa4u8; 16], [0x4du8; 16]);
        let old_token = "cd".repeat(32);
        state.db.lock().unwrap().register(&hex(&address), &old_token, ApnsEnv::Production).unwrap();
        state.db.lock().unwrap().push_register(&hex(&address), "the new token", ApnsEnv::Production).unwrap();

        let mut old_wake = Vec::new();
        write_value(
            &mut old_wake,
            &Value::Map(vec![
                (Value::String("receiver".into()), Value::Binary(address.to_vec())),
                (Value::String("message".into()), Value::Binary(vec![0x22; 32])),
            ]),
        )
        .unwrap();
        dispatch_wake(old_wake, &state);
        dispatch_push(wake_packet(&address, &id, b"encrypted"), 260, &state);

        let pushes = pushes(&folder);
        assert_eq!(pushes.len(), 2);
        assert_eq!(pushes[0]["token"], json!(old_token));
        assert_eq!(body(&pushes[0])["rfed"], json!({ "receiver": hex(&address), "message": "22".repeat(32) }));
        assert_eq!(pushes[0]["headers"]["apns-collapse-id"], json!("22".repeat(32)));
        assert_eq!(pushes[1]["token"], json!("the new token"));
        assert_eq!(body(&pushes[1])["rfed"], json!({ "id": hex(&id), "wake": "ZW5jcnlwdGVk" }));
        assert_eq!(pushes[1]["headers"]["apns-collapse-id"], json!(hex(&id)));
        assert_eq!(body(&pushes[0])["aps"], body(&pushes[1])["aps"]);
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn a_token_that_apple_reports_dead_is_removed_as_todays_is() {
        let (state, folder) = state("push-dead");
        let address = hex(&[0xa5u8; 16]);
        let token = "ef".repeat(32);
        let filed = |state: &BridgeState| state.db.lock().unwrap().push_token(&address).unwrap();
        let answer = |http_code: u16, reason: Option<&str>| SendResult {
            success: false,
            http_code,
            reason: reason.map(str::to_string),
        };
        // The same token in the old form's table is not the new form's to remove.
        state.db.lock().unwrap().register(&address, &token, ApnsEnv::Sandbox).unwrap();
        state.db.lock().unwrap().push_register(&address, &token, ApnsEnv::Sandbox).unwrap();

        // Another failure removes nothing.
        push_sent(1, &address, &token, ApnsEnv::Sandbox, ApnsEnv::Sandbox, &answer(500, None), &state);
        push_sent(1, &address, &token, ApnsEnv::Sandbox, ApnsEnv::Sandbox, &answer(400, Some("PayloadTooLarge")), &state);
        push_sent(1, &address, &token, ApnsEnv::Sandbox, ApnsEnv::Sandbox, &answer(0, Some("no answer")), &state);
        assert_eq!(filed(&state), Filed::Token(token.clone(), ApnsEnv::Sandbox));

        // Nor does the other environment's host, which a sandbox token's push is sent to as well.
        push_sent(1, &address, &token, ApnsEnv::Sandbox, ApnsEnv::Production, &answer(400, Some("BadDeviceToken")), &state);
        push_sent(1, &address, &token, ApnsEnv::Sandbox, ApnsEnv::Production, &answer(410, Some("Unregistered")), &state);
        assert_eq!(filed(&state), Filed::Token(token.clone(), ApnsEnv::Sandbox));

        // The host of the token's own environment reports it dead: it is removed.
        push_sent(1, &address, &token, ApnsEnv::Sandbox, ApnsEnv::Sandbox, &answer(400, Some("BadDeviceToken")), &state);
        assert_eq!(filed(&state), Filed::None);
        state.db.lock().unwrap().push_register(&address, &token, ApnsEnv::Sandbox).unwrap();
        push_sent(1, &address, &token, ApnsEnv::Sandbox, ApnsEnv::Sandbox, &answer(410, Some("Unregistered")), &state);
        assert_eq!(filed(&state), Filed::None);

        assert_eq!(
            state.db.lock().unwrap().get_token(&address).unwrap(),
            Some((token, ApnsEnv::Sandbox)),
            "the old form's token stays",
        );
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn rfed_push_hash_is_pinned() {
        assert_eq!(
            hex(&dest_hash(push::APP, push::ASPECT)),
            "b75d805c23910a38e5a99f71fbee4b69",
        );
    }

    // ── Aspect / destination-hash pins ───────────────────────────────────
    //
    // The wire form is `<app>.<aspect>`. If any of these tests fail an
    // aspect constant was renamed and every client (iOS PushBridgeConfig
    // plist, Android reconnect list, diagnostic scripts) must be updated
    // in lock-step.

    #[test]
    fn aspect_strings_are_pinned() {
        assert_eq!(RELAY_APP,        "apns");
        assert_eq!(RELAY_ASPECT,     "relay");
        assert_eq!(REGISTER_APP,     "apns");
        assert_eq!(REGISTER_ASPECT,  "register");
        assert_eq!(LEGACY_REGISTER_APP, "rfed");
        assert_eq!(LEGACY_REGISTER_ASPECT, "apns");
        assert_eq!(UNREGISTER_APP,   "apns");
        assert_eq!(UNREGISTER_ASPECT, "unregister");
    }

    #[test]
    fn apns_relay_hash_is_pinned() {
        assert_eq!(
            hex(&dest_hash(RELAY_APP, RELAY_ASPECT)),
            "1a735b3321820869d4797a4063ec032c",
        );
    }

    #[test]
    fn apns_register_hash_is_pinned() {
        assert_eq!(
            hex(&dest_hash(REGISTER_APP, REGISTER_ASPECT)),
            "a78f50ddd57e773745b8f0a128618d59",
        );
    }

    #[test]
    fn legacy_rfed_apns_hash_is_pinned() {
        assert_eq!(
            hex(&dest_hash(LEGACY_REGISTER_APP, LEGACY_REGISTER_ASPECT)),
            "3f2634ca4ad67d8a88ff2a45e74bac9e",
        );
    }

    #[test]
    fn apns_unregister_hash_is_pinned() {
        assert_eq!(
            hex(&dest_hash(UNREGISTER_APP, UNREGISTER_ASPECT)),
            "74a46665426e139c466192ff1402828d",
        );
    }

    #[test]
    fn apns_aspect_hashes_are_pairwise_distinct() {
        let triples = [
            (RELAY_APP,      RELAY_ASPECT),
            (REGISTER_APP,   REGISTER_ASPECT),
            (LEGACY_REGISTER_APP, LEGACY_REGISTER_ASPECT),
            (UNREGISTER_APP, UNREGISTER_ASPECT),
            (push::APP,      push::ASPECT),
        ];
        for i in 0..triples.len() {
            for j in (i + 1)..triples.len() {
                assert_ne!(
                    dest_hash(triples[i].0, triples[i].1),
                    dest_hash(triples[j].0, triples[j].1),
                    "{}.{} and {}.{} must hash to distinct destinations",
                    triples[i].0, triples[i].1, triples[j].0, triples[j].1,
                );
            }
        }
    }
}
