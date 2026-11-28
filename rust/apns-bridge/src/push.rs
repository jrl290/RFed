//! The new form of RFed.md sections 6.3 and 6.4, which this bridge takes
//! beside its old forms: one address, `rfed.push`.
//!
//!   * A device registers its push token with a request on a link to that
//!     address. The link is identified with the device's alias (Reticulum's
//!     link identify), and the token is filed under the wake address of that
//!     identity, its `rfed.notify` address:
//!         /register    [str token, str environment]    [true]
//!         /unregister  nil                             [true]
//!     With no identity on the link the answer is [false, "no_identity"],
//!     and to data of another form [false, "invalid"]. `environment` is
//!     "sandbox" or "production", and nothing else.
//!   * A node sends a wake as one packet,
//!         [bin(16) wake address, bin(16) id, bin encrypted wake]
//!     and the bridge sends one push for it, once, to the token filed under
//!     that wake address. With none it drops the wake.
//!     The packet is one to the address itself: the same bytes on a link
//!     to it are dropped.
//!   * The address is set to prove all (bridge.rs): Reticulum proves every
//!     packet that reaches it, and the node that sent a wake so learns that
//!     the packet arrived. A node sends a wake again when no proof came. The
//!     bridge does not look whether it has seen a wake before: a wake that
//!     reaches it twice gives two pushes, both with that wake's one id.
//!
//! Everything here crosses to another program, so it is read and written
//! with `rmpv` (CHECK_THESE_THINGS_FIRST.md section 11).

use std::io::Cursor;

use log::{error, info, warn};
use rmpv::decode::read_value;
use rmpv::encode::write_value;
use rmpv::Value;

use reticulum_rust::destination::{Destination, DestinationType};

use crate::db::{ApnsEnv, TokenDB};

pub const APP: &str = "rfed";
pub const ASPECT: &str = "push";
pub const REGISTER_PATH: &str = "/register";
pub const UNREGISTER_PATH: &str = "/unregister";

/// A wake packet (RFed.md section 6.3). The bridge can read none of the
/// encrypted wake: it is for the device's alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakePacket {
    pub wake_address: Vec<u8>,
    pub id: Vec<u8>,
    pub wake: Vec<u8>,
}

/// The one msgpack value that `data` is. `None` when it is none, or when
/// anything follows it.
fn one_value(data: &[u8]) -> Option<Value> {
    let mut cursor = Cursor::new(data);
    let value = read_value(&mut cursor).ok()?;
    (cursor.position() as usize == data.len()).then_some(value)
}

/// Read a wake packet: `[bin(16) wake address, bin(16) id, bin encrypted
/// wake]`. `None` for anything of another form.
pub fn wake_packet(data: &[u8]) -> Option<WakePacket> {
    let Value::Array(parts) = one_value(data)? else {
        return None;
    };
    match parts.as_slice() {
        [Value::Binary(wake_address), Value::Binary(id), Value::Binary(wake)]
            if wake_address.len() == 16 && id.len() == 16 =>
        {
            Some(WakePacket { wake_address: wake_address.clone(), id: id.clone(), wake: wake.clone() })
        }
        _ => None,
    }
}

/// Whether a packet with this destination type came on a link. A wake is
/// one packet to the address itself (RFed.md section 6.3); a link to
/// `rfed.push` is for a device's requests. The port of Reticulum under the
/// bridge hands a link's packets to the packet callback of the address the
/// link was made to, so the bridge tells the two apart here, by the
/// destination type in the packet's own header.
pub fn on_a_link(destination_type: Option<DestinationType>) -> bool {
    destination_type == Some(DestinationType::Link)
}

/// The wake address of an identity, as hex: its `rfed.notify` address
/// (RFed.md section 6.2). `identity_hash` is the identity's own hash.
pub fn wake_address(identity_hash: &[u8]) -> String {
    hex::encode(Destination::hash(Some(identity_hash), "rfed", &["notify"]))
}

fn packed(value: Value) -> Vec<u8> {
    let mut answer = Vec::new();
    write_value(&mut answer, &value).expect("msgpack is written to memory");
    answer
}

/// The answer `[true]`.
pub fn accepted() -> Vec<u8> {
    packed(Value::Array(vec![Value::Boolean(true)]))
}

/// The answer `[false, reason]`.
pub fn refused(reason: &str) -> Vec<u8> {
    packed(Value::Array(vec![Value::Boolean(false), Value::String(reason.into())]))
}

/// The data of `/register`: `[str token, str environment]`, the environment
/// "sandbox" or "production". `None` for anything else.
fn register_data(data: &[u8]) -> Option<(String, ApnsEnv)> {
    let Value::Array(parts) = one_value(data)? else {
        return None;
    };
    let [token, environment] = parts.as_slice() else {
        return None;
    };
    let env = match environment.as_str()? {
        "sandbox" => ApnsEnv::Sandbox,
        "production" => ApnsEnv::Production,
        _ => return None,
    };
    Some((token.as_str()?.to_string(), env))
}

/// `/register` at `rfed.push`. `data` is the request's data as the port
/// hands it to a handler, and `caller` the hash of the link's identity, if
/// the link has one. Returns the answer, packed.
pub fn register(db: &TokenDB, data: &[u8], caller: Option<&[u8]>) -> Vec<u8> {
    let Some(caller) = caller else {
        warn!("rfed.push {REGISTER_PATH}: refused, the link has no identity");
        return refused("no_identity");
    };
    let address = wake_address(caller);
    let Some((token, env)) = register_data(data) else {
        warn!("rfed.push {REGISTER_PATH}: refused for {address}, the data is of another form");
        return refused("invalid");
    };
    match db.push_register(&address, &token, env) {
        Ok(()) => {
            info!("rfed.push {REGISTER_PATH}: token stored for {address} env={}", env.as_db_str());
            accepted()
        }
        Err(e) => {
            error!("rfed.push {REGISTER_PATH}: db error for {address}: {e}");
            refused("failed")
        }
    }
}

/// `/unregister` at `rfed.push`: its data is `nil`, which the port hands to
/// a handler as no bytes at all. Returns the answer, packed.
pub fn unregister(db: &TokenDB, data: &[u8], caller: Option<&[u8]>) -> Vec<u8> {
    let Some(caller) = caller else {
        warn!("rfed.push {UNREGISTER_PATH}: refused, the link has no identity");
        return refused("no_identity");
    };
    let address = wake_address(caller);
    if !data.is_empty() {
        warn!("rfed.push {UNREGISTER_PATH}: refused for {address}, the data is of another form");
        return refused("invalid");
    }
    match db.push_unregister(&address) {
        Ok(removed) => {
            info!("rfed.push {UNREGISTER_PATH}: {} for {address}", if removed { "removed" } else { "not found" });
            accepted()
        }
        Err(e) => {
            error!("rfed.push {UNREGISTER_PATH}: db error for {address}: {e}");
            refused("failed")
        }
    }
}

#[cfg(test)]
mod tests {
    use rmpv::encode::write_value;
    use rmpv::Value;

    use reticulum_rust::destination::{Destination, DestinationType};

    use super::{
        accepted, on_a_link, refused, register, unregister, wake_address, wake_packet, WakePacket, APP, ASPECT, REGISTER_PATH,
        UNREGISTER_PATH,
    };
    use crate::db::tests::file;
    use crate::db::{ApnsEnv, Filed, TokenDB};

    /// The identity hash the bridges' pin tests share.
    const TEST_IDENTITY_HASH: [u8; 16] = [
        0xc2, 0x87, 0xb8, 0x44, 0xb2, 0xb6, 0xf8, 0xd6,
        0x01, 0x3b, 0x0a, 0x96, 0x2e, 0xb2, 0x10, 0x7b,
    ];

    fn pack(value: Value) -> Vec<u8> {
        let mut data = Vec::new();
        write_value(&mut data, &value).unwrap();
        data
    }

    fn bin(byte: u8, length: usize) -> Value {
        Value::Binary(vec![byte; length])
    }

    fn text(value: &str) -> Value {
        Value::String(value.into())
    }

    #[test]
    fn the_address_and_the_paths_are_pinned() {
        assert_eq!((APP, ASPECT), ("rfed", "push"));
        assert_eq!((REGISTER_PATH, UNREGISTER_PATH), ("/register", "/unregister"));
        // SHA-256(SHA-256("rfed.push")[..10] | identity hash)[..16], as Reticulum has it.
        assert_eq!(
            hex::encode(Destination::hash(Some(&TEST_IDENTITY_HASH), APP, &[ASPECT])),
            "b75d805c23910a38e5a99f71fbee4b69",
        );
    }

    #[test]
    fn the_wake_address_of_an_identity_is_its_rfed_notify_address() {
        assert_eq!(wake_address(&TEST_IDENTITY_HASH), "9233db1eefe3c75832ead85956111fbe");
    }

    #[test]
    fn the_answers_are_arrays_that_start_with_a_bool() {
        assert_eq!(accepted(), vec![0x91, 0xc3]);
        let mut no_identity = vec![0x92, 0xc2, 0xab];
        no_identity.extend_from_slice(b"no_identity");
        assert_eq!(refused("no_identity"), no_identity);
    }

    #[test]
    fn a_packet_on_a_link_is_told_from_one_to_the_address() {
        assert!(on_a_link(Some(DestinationType::Link)));
        assert!(!on_a_link(Some(DestinationType::Single)));
        assert!(!on_a_link(None));
    }

    #[test]
    fn a_wake_packet_is_three_bins() {
        let data = pack(Value::Array(vec![bin(0x11, 16), bin(0x22, 16), bin(0x33, 150)]));
        assert_eq!(
            wake_packet(&data),
            Some(WakePacket { wake_address: vec![0x11; 16], id: vec![0x22; 16], wake: vec![0x33; 150] }),
        );
        // An empty wake is still a bin.
        assert!(wake_packet(&pack(Value::Array(vec![bin(1, 16), bin(2, 16), bin(3, 0)]))).is_some());
    }

    #[test]
    fn anything_of_another_form_is_no_wake_packet() {
        let others = vec![
            Value::Array(vec![bin(1, 16), bin(2, 16)]),
            Value::Array(vec![bin(1, 16), bin(2, 16), bin(3, 4), bin(4, 4)]),
            Value::Array(vec![bin(1, 15), bin(2, 16), bin(3, 4)]),
            Value::Array(vec![bin(1, 16), bin(2, 17), bin(3, 4)]),
            Value::Array(vec![text("0123456789abcdef"), bin(2, 16), bin(3, 4)]),
            Value::Array(vec![bin(1, 16), bin(2, 16), text("wake")]),
            Value::Array(vec![bin(1, 16), bin(2, 16), Value::Nil]),
            // An old wake, the map the old addresses take.
            Value::Map(vec![(text("receiver"), bin(1, 16))]),
            bin(1, 40),
            Value::Nil,
        ];
        for other in others {
            assert_eq!(wake_packet(&pack(other.clone())), None, "{other}");
        }
        assert_eq!(wake_packet(&[]), None);
        assert_eq!(wake_packet(&[0xc1]), None, "no msgpack at all");
        let mut followed = pack(Value::Array(vec![bin(1, 16), bin(2, 16), bin(3, 4)]));
        followed.push(0xc0);
        assert_eq!(wake_packet(&followed), None, "one value, and nothing after it");
    }

    #[test]
    fn register_files_the_token_under_the_callers_wake_address() {
        let db = TokenDB::open(&file("push-register")).unwrap();
        let (alias, other) = ([0x0au8; 16], [0x0bu8; 16]);
        let data = |token: &str, environment: &str| pack(Value::Array(vec![text(token), text(environment)]));

        assert_eq!(register(&db, &data("first", "sandbox"), Some(&alias)), accepted());
        assert_eq!(db.push_token(&wake_address(&alias)).unwrap(), Filed::Token("first".into(), ApnsEnv::Sandbox));

        // A second /register puts its token in place of the first.
        assert_eq!(register(&db, &data("second", "production"), Some(&alias)), accepted());
        assert_eq!(db.push_token(&wake_address(&alias)).unwrap(), Filed::Token("second".into(), ApnsEnv::Production));

        // Another alias files under its own wake address, and can move or remove no other's token.
        assert_eq!(register(&db, &data("theirs", "production"), Some(&other)), accepted());
        assert_eq!(unregister(&db, &[], Some(&other)), accepted());
        assert_eq!(db.push_token(&wake_address(&other)).unwrap(), Filed::None);
        assert_eq!(db.push_token(&wake_address(&alias)).unwrap(), Filed::Token("second".into(), ApnsEnv::Production));
        assert_eq!(db.push_count().unwrap(), 1);

        // Removing where there is nothing is answered [true] as well.
        assert_eq!(unregister(&db, &[], Some(&other)), accepted());
        assert_eq!(unregister(&db, &[], Some(&alias)), accepted());
        assert_eq!(db.push_count().unwrap(), 0);
    }

    #[test]
    fn a_link_with_no_identity_is_refused_whatever_it_sends() {
        let db = TokenDB::open(&file("push-no-identity")).unwrap();
        let good = pack(Value::Array(vec![text("token"), text("production")]));
        assert_eq!(register(&db, &good, None), refused("no_identity"));
        assert_eq!(register(&db, &[0xc1], None), refused("no_identity"));
        assert_eq!(unregister(&db, &[], None), refused("no_identity"));
        assert_eq!(unregister(&db, &good, None), refused("no_identity"));
        assert_eq!(db.push_count().unwrap(), 0);
    }

    #[test]
    fn data_of_another_form_is_invalid() {
        let db = TokenDB::open(&file("push-invalid")).unwrap();
        let alias = [0x0au8; 16];
        let others = vec![
            Value::Nil,
            text("token"),
            Value::Array(vec![]),
            Value::Array(vec![text("token")]),
            Value::Array(vec![text("token"), text("production"), Value::Nil]),
            Value::Array(vec![bin(1, 8), text("production")]),
            Value::Array(vec![Value::from(5), text("production")]),
            Value::Array(vec![text("token"), bin(1, 8)]),
            Value::Array(vec![text("token"), Value::from(1)]),
            Value::Map(vec![(text("token"), text("token")), (text("environment"), text("production"))]),
            // Apple's bridge takes "sandbox" and "production", and nothing else.
            Value::Array(vec![text("token"), Value::Nil]),
            Value::Array(vec![text("token"), text("")]),
            Value::Array(vec![text("token"), text("Sandbox")]),
            Value::Array(vec![text("token"), text("dev")]),
            Value::Array(vec![text("token"), text("production ")]),
        ];
        for other in others {
            assert_eq!(register(&db, &pack(other.clone()), Some(&alias)), refused("invalid"), "{other}");
        }
        assert_eq!(register(&db, &[], Some(&alias)), refused("invalid"));
        let mut followed = pack(Value::Array(vec![text("token"), text("production")]));
        followed.push(0xc0);
        assert_eq!(register(&db, &followed, Some(&alias)), refused("invalid"));
        assert_eq!(db.push_count().unwrap(), 0);

        // /unregister takes nil alone.
        register(&db, &pack(Value::Array(vec![text("token"), text("production")])), Some(&alias));
        for other in [Value::Array(vec![]), text(""), Value::from(0), Value::Boolean(false), Value::Array(vec![Value::Nil])] {
            assert_eq!(unregister(&db, &pack(other.clone()), Some(&alias)), refused("invalid"), "{other}");
        }
        assert_eq!(db.push_count().unwrap(), 1);
    }
}
