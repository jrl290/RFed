//! Reticulum bridge: wires up the current Android notify relay path and the
//! canonical `fcm.*` token destinations used by the FCM push relay:
//!   * `rfed.notify`    — wake-packet endpoint (rfed → bridge → FCM)
//!   * `fcm.register`   — FCM token registration (client → bridge)
//!   * `fcm.unregister` — FCM token removal       (client → bridge)
//!
//! The current Android app derives its relay hash from `rfed.notify` and sends
//! token upserts to `fcm.register`, so the bridge keeps that mixed-aspect shape
//! for compatibility with the shipped client path.
//!
//! Beside those the bridge takes the new form of RFed.md sections 6.3 and
//! 6.4 at one more destination, `rfed.push` (see push.rs): a token is
//! registered with a request on a link identified with the device's alias,
//! and a wake is one packet that the bridge cannot read.

use std::io::Cursor;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use std::thread;
use std::time::Duration;

use app_links::AppLinks;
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

use crate::config::BridgeConfig;
use crate::db::{Filed, TokenDB};
use crate::fcm::{FcmSender, SendResult, Wake};
use crate::push;

const RELAY_APP: &str = "rfed";
const RELAY_ASPECT: &str = "notify";
const REGISTER_APP: &str = "fcm";
const REGISTER_ASPECT: &str = "register";
const UNREGISTER_APP: &str = "fcm";
const UNREGISTER_ASPECT: &str = "unregister";

// How often rfed.push is announced. A Reticulum 1.6 node forgets a path that
// nobody has used for 105 minutes, and counts an announce less than an hour
// after the last one against the address.
const PUSH_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(65 * 60);

// The same for the older addresses. Only programs without network stamps use
// them, and those reach nothing through a Reticulum 1.6 node.
const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

struct BridgeState {
    db: Arc<Mutex<TokenDB>>,
    fcm: Arc<FcmSender>,
    notify_count: AtomicU64,
    /// Wake packets of the new form taken at `rfed.push`.
    wake_count: AtomicU64,
    push_count: AtomicU64,
    push_fail: AtomicU64,
}

type BridgePacketHandler = Arc<dyn Fn(Vec<u8>, &BridgeState) + Send + Sync + 'static>;

// Use the shared AppLinks inbound wiring so direct destination DATA and
// peer-established EphemeralLink DATA take the exact same host path.
fn wire_bridge_destination(
    destination: &mut Destination,
    label: &'static str,
    state: Arc<BridgeState>,
    handler: BridgePacketHandler,
) {
    let packet_state = Arc::clone(&state);
    let packet_handler = Arc::clone(&handler);
    AppLinks::wire_inbound_destination(
        destination,
        Arc::new(move |data: Vec<u8>, source| {
            debug!("[{label}] inbound packet via {:?}, size={}", source, data.len());
            let state = Arc::clone(&packet_state);
            let handler = Arc::clone(&packet_handler);
            thread::spawn(move || handler(data, &state));
        }),
        Some(Arc::new(move || {
            debug!("[{label}] link established");
        })),
    );
}

pub fn run(cfg: &BridgeConfig, db: TokenDB, fcm: FcmSender) -> Result<(), String> {
    // A Reticulum 1.6 node passes on only an announce or a path request with a
    // network stamp, and opens only a link that has one.
    set_stamping(Stamping::All);
    let _rns_dir = init_reticulum(cfg)?;

    let identity = load_or_create_identity(&cfg.identity_path)?;
    if let Some(h) = &identity.hash {
        info!("Bridge identity: {}", hex::encode(h));
    }

    let state = Arc::new(BridgeState {
        db: Arc::new(Mutex::new(db)),
        fcm: Arc::new(fcm),
        notify_count: AtomicU64::new(0),
        wake_count: AtomicU64::new(0),
        push_count: AtomicU64::new(0),
        push_fail: AtomicU64::new(0),
    });

    let mut relay_dest = Destination::new_inbound(
        Some(identity.clone()),
        DestinationType::Single,
        RELAY_APP.to_string(),
        vec![RELAY_ASPECT.to_string()],
    )
    .map_err(|e| format!("cannot create rfed.notify destination: {e}"))?;
    info!("rfed.notify     hash: {}", hex_dest(&relay_dest));
    wire_bridge_destination(
        &mut relay_dest,
        "rfed.notify",
        Arc::clone(&state),
        Arc::new(dispatch_wake),
    );

    Transport::register_destination(relay_dest.clone());

    let mut register_dest = Destination::new_inbound(
        Some(identity.clone()),
        DestinationType::Single,
        REGISTER_APP.to_string(),
        vec![REGISTER_ASPECT.to_string()],
    )
    .map_err(|e| format!("cannot create fcm.register destination: {e}"))?;
    info!("fcm.register    hash: {}", hex_dest(&register_dest));
    wire_bridge_destination(
        &mut register_dest,
        "fcm.register",
        Arc::clone(&state),
        Arc::new(|data: Vec<u8>, state: &BridgeState| handle_register(&data, state)),
    );

    Transport::register_destination(register_dest.clone());

    let mut unregister_dest = Destination::new_inbound(
        Some(identity.clone()),
        DestinationType::Single,
        UNREGISTER_APP.to_string(),
        vec![UNREGISTER_ASPECT.to_string()],
    )
    .map_err(|e| format!("cannot create fcm.unregister destination: {e}"))?;
    info!("fcm.unregister  hash: {}", hex_dest(&unregister_dest));
    // Every packet that reaches fcm.unregister is proved (RFed.md sections
    // 6.4 and 11): an app that changes to the new form removes its token here
    // first, asks Reticulum's proof, and registers at rfed.push once the
    // removal is proved. The proof says that the packet arrived here, and
    // nothing more: a removal for an address that holds no token, or a packet
    // of another form, is proved like any other. The removal is handled and
    // logged as before, and answered with nothing.
    unregister_dest
        .set_proof_strategy(PROVE_ALL)
        .map_err(|e| format!("cannot set fcm.unregister to prove every packet: {e}"))?;
    wire_bridge_destination(
        &mut unregister_dest,
        "fcm.unregister",
        Arc::clone(&state),
        Arc::new(|data: Vec<u8>, state: &BridgeState| handle_unregister(&data, state)),
    );

    Transport::register_destination(unregister_dest.clone());

    // The new form (RFed.md sections 6.3 and 6.4, push.rs), at `rfed.push`.
    // A device registers and removes its token with a request on a link, and
    // the token is filed under the wake address of the link's identity. A
    // node sends a wake as one packet. Nothing here reads or changes what the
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
    // and nothing more. Of the destinations above, fcm.unregister proves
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
                        push::register(&state2.db.lock().unwrap_or_else(|e| e.into_inner()), data, caller)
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
                        push::unregister(&state2.db.lock().unwrap_or_else(|e| e.into_inner()), data, caller)
                    },
                )),
                ALLOW_ALL,
                None,
                false,
            )
            .map_err(|e| format!("cannot take {} at rfed.push: {e}", push::UNREGISTER_PATH))?;
    }

    Transport::register_destination(push_dest.clone());

    let reg_count = state.db.lock().unwrap_or_else(|e| e.into_inner()).count().unwrap_or(0);
    let push_reg_count = state.db.lock().unwrap_or_else(|e| e.into_inner()).push_count().unwrap_or(0);
    info!("rfed.push: {} tokens registered in the new form", push_reg_count);
    info!("Bridge running — {} tokens registered", reg_count);

    // Hand the destinations to Transport's announce daemon: it announces them
    // on every interface up-edge (the LAN link to the gateway coming back
    // after a gateway restart — on 2026-09-23 a manual 6-hour loop left the
    // bridges unannounced for the rest of the period) and at their interval
    // after that, paced per interface.
    Transport::publish_destination(relay_dest.hash.clone(), Some(ANNOUNCE_INTERVAL), None);
    Transport::publish_destination(register_dest.hash.clone(), Some(ANNOUNCE_INTERVAL), None);
    Transport::publish_destination(unregister_dest.hash.clone(), Some(ANNOUNCE_INTERVAL), None);
    Transport::publish_destination(push_dest.hash.clone(), Some(PUSH_ANNOUNCE_INTERVAL), None);
    loop {
        thread::park();
    }
}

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
                "legacy bridge transport config is incomplete; use bridge.rns_config or native [reticulum]/[interfaces] sections instead"
                    .to_string(),
            );
        }

        warn!(
            "bridge.rns_tcp_host / rns_tcp_port / rns_tcp_endpoints is deprecated; use native [interfaces] entries in the main config file"
        );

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
                "\n  [[FcmBridgeTCP{n}]]\n    type = TCPClientInterface\n    target_host = {host}\n    target_port = {port}\n    enabled = yes\n",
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

/// The wake in a decoded wake map (RFed-spec Notify.md "Wake packet"), or
/// `None` without a 16-byte `receiver`. A hash of the wrong length is left
/// out, and the wake goes on without it.
fn wake_from_map(map: &[(Value, Value)]) -> Option<Wake> {
    let field = |key: &str, len: usize| map_get_bin(map, key).filter(|b| b.len() == len).map(hex::encode);
    Some(Wake {
        receiver: field("receiver", 16)?,
        sender: field("sender", 16),
        channel: field("channel", 16),
        message: field("message", 32),
    })
}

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
    info!(
        "NOTIFY #{n} received  receiver={receiver_hex} sender={} channel={} message={}",
        wake.sender.as_deref().unwrap_or("-"),
        wake.channel.as_deref().unwrap_or("-"),
        wake.message.as_deref().unwrap_or("-")
    );

    let fcm_token = match state
        .db
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_token(&receiver_hex)
    {
        Ok(Some(token)) => token,
        Ok(None) => {
            info!("NOTIFY #{n} skipped   receiver={receiver_hex} (no FCM token registered)");
            return;
        }
        Err(e) => {
            error!("NOTIFY #{n} db error: {e}");
            return;
        }
    };

    let result = state.fcm.send(&fcm_token, &wake);

    if result.success {
        let pushed = state.push_count.fetch_add(1, Ordering::Relaxed) + 1;
        info!(
            "NOTIFY #{n} pushed    receiver={receiver_hex} → FCM OK  (total pushed: {pushed})"
        );
    } else if FcmSender::should_invalidate(result.http_code, result.reason.as_deref()) {
        let failed = state.push_fail.fetch_add(1, Ordering::Relaxed) + 1;
        state
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .invalidate_token(&fcm_token)
            .ok();
        warn!(
            "NOTIFY #{n} purged    receiver={receiver_hex} — stale token (reason={:?}), total failed: {failed}",
            result.reason,
        );
    } else {
        let failed = state.push_fail.fetch_add(1, Ordering::Relaxed) + 1;
        error!(
            "NOTIFY #{n} FAILED    receiver={receiver_hex} — HTTP {} reason={:?}  (total failed: {failed})",
            result.http_code,
            result.reason,
        );
    }
}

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
    info!(
        "PUSH #{n} received  wake_address={address} id={} ({} bytes in a packet of {packet_size})",
        hex::encode(&packet.id),
        data.len(),
    );
    debug!("PUSH #{n} packet    {}", hex::encode(&data));

    let filed = state.db.lock().unwrap_or_else(|e| e.into_inner()).push_token(&address);
    let token = match filed {
        Ok(Filed::Token(token)) => token,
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

    let result = state.fcm.send_wake(&token, &packet.id, &packet.wake);
    push_sent(n, &address, &token, &result, state);
}

/// What follows from Google's answer to a push of the new form, as
/// `dispatch_wake` has it for today's push: a token that Google reports dead
/// is removed, from the new form's table.
fn push_sent(n: u64, address: &str, token: &str, result: &SendResult, state: &BridgeState) {
    if result.success {
        let pushed = state.push_count.fetch_add(1, Ordering::Relaxed) + 1;
        info!("PUSH #{n} pushed    wake_address={address} → FCM OK  (total pushed: {pushed})");
    } else if FcmSender::should_invalidate(result.http_code, result.reason.as_deref()) {
        let failed = state.push_fail.fetch_add(1, Ordering::Relaxed) + 1;
        state
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_invalidate(token)
            .ok();
        warn!(
            "PUSH #{n} purged    wake_address={address} — stale token (reason={:?}), total failed: {failed}",
            result.reason,
        );
    } else {
        let failed = state.push_fail.fetch_add(1, Ordering::Relaxed) + 1;
        error!(
            "PUSH #{n} FAILED    wake_address={address} — HTTP {} reason={:?}  (total failed: {failed})",
            result.http_code,
            result.reason,
        );
    }
}

fn handle_register(data: &[u8], state: &BridgeState) {
    if let Err(e) = try_handle_register(data, state) {
        warn!("fcm.register: rejected — {e}");
    }
}

fn handle_unregister(data: &[u8], state: &BridgeState) {
    if let Err(e) = try_handle_unregister(data, state) {
        warn!("fcm.unregister: rejected — {e}");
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
    let removed = state
        .db
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .unregister(&sub_hex)
        .map_err(|e| format!("db unregister error: {e}"))?;
    info!(
        "fcm.unregister: {} for {sub_hex}",
        if removed { "removed" } else { "not found" }
    );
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

    match map_get_str(&map, "fcm_token") {
        Some(token) => {
            let token = token.trim();
            if token.is_empty() {
                return Err("fcm_token must not be empty".to_string());
            }

            state
                .db
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .register(&sub_hex, token)
                .map_err(|e| format!("db register error: {e}"))?;
            info!("fcm.register: token stored for {sub_hex}");
        }
        None => {
            let removed = state
                .db
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .unregister(&sub_hex)
                .map_err(|e| format!("db unregister error: {e}"))?;
            info!(
                "fcm.register: {} for {sub_hex} (unregister via missing token)",
                if removed { "removed" } else { "not found" }
            );
        }
    }
    Ok(())
}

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
        REGISTER_APP, REGISTER_ASPECT, RELAY_APP, RELAY_ASPECT, UNREGISTER_APP, UNREGISTER_ASPECT,
    };
    use crate::db::{Filed, TokenDB, PUSH_TOKEN_LIFE_SECS};
    use crate::fcm::{FcmSender, SendResult};
    use crate::push;

    const TEST_IDENTITY_HASH: [u8; 16] = [
        0xc2, 0x87, 0xb8, 0x44, 0xb2, 0xb6, 0xf8, 0xd6, 0x01, 0x3b, 0x0a, 0x96,
        0x2e, 0xb2, 0x10, 0x7b,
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
        let payload = encode_map(vec![(
            Value::String("receiver".into()),
            Value::Binary(receiver.clone()),
        )]);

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
    fn wake_parser_rejects_string_receiver_field() {
        let payload = encode_map(vec![(
            Value::String("receiver".into()),
            Value::String("00112233445566778899aabbccddeeff".into()),
        )]);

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
                Value::String("fcm_token".into()),
                Value::String("example-fcm-token".into()),
            ),
        ]);

        let map = parse_msgpack_map(&payload).expect("parse registration map");
        assert_eq!(map_get_bin(&map, "subscriber_hash"), Some(subscriber));
    }

    // The new form at rfed.push.

    /// A bridge's state in a folder of this test's own, writing its pushes
    /// to the file `pushes` there.
    fn state(name: &str) -> (BridgeState, PathBuf) {
        let folder = crate::fcm::tests::folder_with_an_account(name);
        let fcm = FcmSender::new(&crate::fcm::tests::config(), &folder.join("account.json"), Some(&folder.join("pushes"))).unwrap();
        let db = TokenDB::open(&folder.join("tokens.db")).unwrap();
        let state = BridgeState {
            db: Arc::new(Mutex::new(db)),
            fcm: Arc::new(fcm),
            notify_count: AtomicU64::new(0),
            wake_count: AtomicU64::new(0),
            push_count: AtomicU64::new(0),
            push_fail: AtomicU64::new(0),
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
        state.db.lock().unwrap().push_register(&hex(&address), "the token").unwrap();

        dispatch_push(wake_packet(&address, &id, b"encrypted"), 260, &state);

        let pushes = pushes(&folder);
        assert_eq!(pushes.len(), 1, "one push, once");
        assert_eq!(pushes[0]["token"], json!("the token"));
        let message = &body(&pushes[0])["message"];
        assert_eq!(message["token"], json!("the token"));
        assert_eq!(message["data"], json!({ "id": hex(&id), "wake": "ZW5jcnlwdGVk" }));
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn a_wake_for_an_unknown_wake_address_and_a_packet_of_another_form_are_dropped() {
        let (state, folder) = state("push-dropped");
        let (address, other, id) = ([0xa3u8; 16], [0xb3u8; 16], [0x3du8; 16]);
        let db = |f: &dyn Fn(&TokenDB)| f(&state.db.lock().unwrap());
        db(&|db| db.push_register(&hex(&address), "the token").unwrap());
        // A token of the old form under the same hash is no token of the new form.
        db(&|db| db.register(&hex(&other), "an old token").unwrap());

        dispatch_push(wake_packet(&other, &id, b"encrypted"), 260, &state);
        dispatch_push(wake_packet(&address[..15], &id, b"encrypted"), 260, &state);
        dispatch_push(wake_packet(&address, &id[..15], b"encrypted"), 260, &state);
        dispatch_push(vec![0xc0], 100, &state);
        dispatch_push(Vec::new(), 100, &state);
        // An old wake is no wake packet of the new form, and the reverse.
        dispatch_push(encode_map(vec![(Value::String("receiver".into()), Value::Binary(other.to_vec()))]), 100, &state);
        dispatch_wake(wake_packet(&address, &id, b"encrypted"), &state);
        assert_eq!(pushes(&folder).len(), 0);

        // A token whose year is over gives no push, and is removed when the wake looks at it.
        let long_ago = 1_700_000_000 - PUSH_TOKEN_LIFE_SECS;
        db(&|db| db.push_register_at(&hex(&address), "the token", long_ago).unwrap());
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
        state.db.lock().unwrap().register(&hex(&address), "the old token").unwrap();
        state.db.lock().unwrap().push_register(&hex(&address), "the new token").unwrap();

        dispatch_wake(
            encode_map(vec![
                (Value::String("receiver".into()), Value::Binary(address.to_vec())),
                (Value::String("message".into()), Value::Binary(vec![0x22; 32])),
            ]),
            &state,
        );
        dispatch_push(wake_packet(&address, &id, b"encrypted"), 260, &state);

        let pushes = pushes(&folder);
        assert_eq!(pushes.len(), 2);
        let (old, new) = (&body(&pushes[0])["message"], &body(&pushes[1])["message"]);
        assert_eq!(old["token"], json!("the old token"));
        assert_eq!(old["data"], json!({ "receiver": hex(&address), "message": "22".repeat(32) }));
        assert_eq!(new["token"], json!("the new token"));
        assert_eq!(new["data"], json!({ "id": hex(&id), "wake": "ZW5jcnlwdGVk" }));
        assert_eq!(old["android"], new["android"]);
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn a_token_that_google_reports_dead_is_removed_as_todays_is() {
        let (state, folder) = state("push-dead");
        let address = hex(&[0xa5u8; 16]);
        let filed = |state: &BridgeState| state.db.lock().unwrap().push_token(&address).unwrap();
        let answer = |http_code: u16, reason: Option<&str>| SendResult {
            success: false,
            http_code,
            reason: reason.map(str::to_string),
        };
        // The same token in the old form's table is not the new form's to remove.
        state.db.lock().unwrap().register(&address, "the token").unwrap();
        state.db.lock().unwrap().push_register(&address, "the token").unwrap();

        // Another failure removes nothing.
        push_sent(1, &address, "the token", &answer(500, None), &state);
        push_sent(1, &address, "the token", &answer(400, Some("INVALID_ARGUMENT")), &state);
        push_sent(1, &address, "the token", &answer(0, Some("no answer")), &state);
        assert_eq!(filed(&state), Filed::Token("the token".into()));

        // Google reports the token dead: it is removed.
        push_sent(1, &address, "the token", &answer(404, Some("UNREGISTERED")), &state);
        assert_eq!(filed(&state), Filed::None);

        assert_eq!(
            state.db.lock().unwrap().get_token(&address).unwrap(),
            Some("the token".to_string()),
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

    #[test]
    fn aspect_strings_are_pinned() {
        assert_eq!(RELAY_APP, "rfed");
        assert_eq!(RELAY_ASPECT, "notify");
        assert_eq!(REGISTER_APP, "fcm");
        assert_eq!(REGISTER_ASPECT, "register");
        assert_eq!(UNREGISTER_APP, "fcm");
        assert_eq!(UNREGISTER_ASPECT, "unregister");
    }

    #[test]
    fn rfed_notify_hash_is_pinned() {
        assert_eq!(
            hex(&dest_hash(RELAY_APP, RELAY_ASPECT)),
            "9233db1eefe3c75832ead85956111fbe",
        );
    }

    #[test]
    fn fcm_register_hash_is_pinned() {
        assert_eq!(
            hex(&dest_hash(REGISTER_APP, REGISTER_ASPECT)),
            "801545c957276b70c78a47658eb84430",
        );
    }

    #[test]
    fn fcm_unregister_hash_is_pinned() {
        assert_eq!(
            hex(&dest_hash(UNREGISTER_APP, UNREGISTER_ASPECT)),
            "bf09edc8239200bb7c0fa558cf543067",
        );
    }

    #[test]
    fn bridge_aspect_hashes_are_pairwise_distinct() {
        let triples = [
            (RELAY_APP, RELAY_ASPECT),
            (REGISTER_APP, REGISTER_ASPECT),
            (UNREGISTER_APP, UNREGISTER_ASPECT),
            (push::APP, push::ASPECT),
        ];
        for i in 0..triples.len() {
            for j in (i + 1)..triples.len() {
                assert_ne!(
                    dest_hash(triples[i].0, triples[i].1),
                    dest_hash(triples[j].0, triples[j].1),
                    "{}.{} and {}.{} must hash to distinct destinations",
                    triples[i].0,
                    triples[i].1,
                    triples[j].0,
                    triples[j].1,
                );
            }
        }
    }

    #[test]
    fn bridge_uses_shared_app_links_inbound_wiring() {
        let source = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/bridge.rs"))
            .expect("read bridge.rs");
        assert!(source.contains("wire_bridge_destination(\n        &mut relay_dest"));
        assert!(source.contains("wire_bridge_destination(\n        &mut register_dest"));
        assert!(source.contains("wire_bridge_destination(\n        &mut unregister_dest"));
        assert!(source.contains("AppLinks::wire_inbound_destination("));
    }
}