> **See [DESIGN_PRINCIPLES.md](../DESIGN_PRINCIPLES.md) — must be considered on every reply.**

# RFed Channel Protocol

> **Scope**: The `rfed` channel application layer, hosted by the legacy `rfed.channel`, `rfed.channel.pull`, `rfed.channel.stream` and `rfed.delivery` Reticulum destinations, and by the same operations on `rfed.link` ([Link.md](Link.md)).  
> **Status**: Stable — implemented in RFed-rust, Retichat-ios, Retichat-android and Retichat-js. Retichat-js publishes with `/channel/publish` on `rfed.link` (df2e627, 2026-10-01); Retichat-ios and Retichat-android still use the legacy destinations and publish as a DATA packet to `rfed.channel`. The rules for a device that holds a distro ([Distro holders](#distro-holders-who-posts-who-subscribes)) were decided on 2026-10-03; where each client stands is in RFed-rust SPEC.md §17.12, "Implementation index".

---

## Overview

RFed (Reticulum Federation) is a **pub-sub relay** built on top of Reticulum. Clients subscribe to named channels; the server stores and forwards messages to all current subscribers.

Messages travel as **raw LXMF packages** — the exact bytes an LXMF propagation node would store — so channel messages are automatically compatible with the LXMF delivery infrastructure.

---

## Reticulum Destinations

| Name                  | App name | Aspect             | Purpose |
|-----------------------|----------|--------------------|---------|
| `rfed.channel`        | `rfed`   | `channel`          | The RFed node's subscribe/unsubscribe/send endpoint, one per node (derived from the node identity, like every `rfed.*` destination). The channel is named by the 16-byte channel hash in each request or packet, never by the destination. |
| `rfed.channel.pull`   | `rfed`   | `channel.pull`     | The RFed node's backlog pull endpoint, one per node. Clients issue one-shot addressed `/rfed/pull` requests here, one channel hash at a time. |
| `rfed.channel.stream` | `rfed`   | `channel.stream`   | Per-subscriber live stream endpoint. Clients keep one persistent link per RFed node here and send signed config packets that define the active channel filter set for that link. |
| `rfed.delivery`       | `rfed`   | `delivery`         | Per-subscriber receive endpoint. Server pushes inbound blobs to this address. Legacy `/rfed/pull` remains here for compatibility with older clients. |

The **channel hash** for a channel named `N` is the channel's **identity hash**:

```
seed             = sha256(N)                             # 32 bytes, UTF-8 name
channel_identity = RNS.Identity from private key seed || seed   # X25519 and Ed25519 from the same seed
channel_hash     = channel_identity.hash                 # = sha256(x25519_pub || ed25519_pub)[:16]
```

This one value is the channel's key everywhere RFed sees it: the first 16
bytes of every post on the wire, the key posts are stored and fanned out
under, and the `bin(16)` a client puts in subscribe, pull, stream-filter
and notify registrations (RFed-rust SPEC.md §1). RFed treats it as an
opaque routing label: it never derives it from a name.

It is **not** the channel's `lxmf.delivery` destination hash
(`RNS.Destination(channel_identity, OUT, SINGLE, "lxmf", "delivery").hash`).
That second hash is what the inner LXMF message is addressed to and signed
over. The sender drops it from the packed message and each receiver
re-derives it from the name to rebuild the signed bytes (see "Receive"
below). It never appears on the wire and is never a key at RFed.

Where each client computes the channel hash is listed under
[Channel name → hash derivation](#channel-name--hash-derivation-reference).

---

## Wire Format — Channel Message

### Send (client → rfed.channel DATA packet)

```
[ channel_id_hash(16) | EC_encrypted_tail(variable) | stamp(32, optional) ]
```

It is built from `LXMessage::pack(PROPAGATED)` of a message addressed to
the channel's `lxmf.delivery` destination:
- First 16 bytes = the channel hash (the channel **identity** hash, above), RFed's routing label. It is not the LXMF destination field.
- Remaining bytes = the EC-encrypted inner payload: `"RTID" | sender_public_key(64)` followed by the packed LXMF message with its 16-byte destination field removed (see "Inner LXMF message" below). The sender is the **posting identity**: the distro when the device holds one, otherwise the device ([Distro holders](#distro-holders-who-posts-who-subscribes)).
- Optional trailing 32-byte PoW stamp (see [Stamp Contract](#stamp-contract)).

The same bytes are the payload of a `/channel/publish` request on `rfed.link`, which answers whether the node took the post ([Link.md](Link.md#channelpublish--the-one-behavior-change)).

The rfed server validates and strips the stamp (if required), stores the blob under the first 16 bytes, and fans it out to every subscriber of that channel hash. It does not check the hash against anything, and the sender need not be subscribed. Anyone who knows the name can post, which is why the receiver's key binding and signature checks below are what authenticate a post.

### Receive (rfed.channel → client rfed.delivery DATA packet)

```
[ channel_hash(16) | inner_blob(variable) ]
```

The client reconstructs `lxmf_data = channel_hash || inner_blob` and decrypts via `channelLxmUnpack(lxmf_data)`. This EC-decrypts using the channel identity, checks the key binding (below), and validates the Ed25519 sender signature.

**Messages with `signatureValidated == false` MUST be rejected.**

### Inner LXMF message: key binding and display name

The decrypted plaintext is `"RTID"(4) | sender_public_key(64) | source_hash(16) | signature(64) | msgpack_payload` (RFed-rust SPEC.md, "Canonical wire format"). Two rules apply to it (LXMF-rust/DISPLAY_NAMES.md §2.3 and §5.2):

- **Key binding.** Before remembering any key, the receiver MUST check that `sender_public_key` produces `source_hash` as an `lxmf.delivery` destination hash. A post that fails is rejected and nothing is remembered. The channel key is derived from the channel name, so anyone who knows the name can post; without this check such a post could claim a contact's hash and overwrite that contact's stored key.
- **Display name.** The LXMF fields map may carry the Retichat field `0xD1` (`FIELD_RETICHAT`), a msgpack map; its key 0 is the poster's **Channel Display Name** as msgpack bin (receivers accept bin or str), or a zero-length value meaning "no name now": `{0xD1: {0: <name or empty>}}`. A `0xD1` that is not a map is ignored. Without key 0 the post carries no name. A receiver uses it only after the key binding and the signature pass, and stores it per `(channel, sender)`; it never becomes the sender's contact name. Each client decides per channel when to include it (DISPLAY_NAMES.md §4.2). RFed never sees it.

`lxmf_rust::channel::pack` / `unpack` implement both, shared by the iOS FFI and the Android JNI.

---

## Link Request Endpoints

All link requests target `rfed.channel` (subscribe/unsubscribe/send), `rfed.channel.pull` (addressed backlog pull), or `rfed.channel.stream` (live stream open). Legacy clients may still target `rfed.delivery /rfed/pull` during the compatibility window. On `rfed.link` the same requests are `/channel/subscribe`, `/channel/unsubscribe`, `/channel/pull` and `/channel/stream/open` ([Link.md](Link.md)).  
Clients MUST identify the link with their **device** identity before the request is processed, never with a distro identity ([Distro holders](#distro-holders-who-posts-who-subscribes)).

### `/rfed/subscribe`

**Direction**: client → server  
**Payload**: msgpack `[bin(16) channel_hash, bin(64) subscriber_pubkey, bin(64) sig]`: the channel hash, the subscribing **device's** public key, and that key's Ed25519 signature over the 16 bytes of `channel_hash`. The server derives the subscriber hash (the device's identity hash) from the key.  
**Response**: msgpack `[true, stamp_cost]`, or a bare msgpack `false`

```
[true, stamp_cost]   # subscribed; stamp_cost = required PoW rounds, or nil when no PoW
false                # refused: bad signature, malformed hash, policy denial, or a distro's hash
```

The node refuses a `channel_hash` that is the `lxmf.delivery` hash of a distro registered at that node: a distro's address is not a channel (RFed-rust SPEC.md §6, "Channel and distro hashes").

The client must cache `stamp_cost` and use it on every subsequent SEND.

### `/rfed/unsubscribe`

**Direction**: client → server  
**Payload**: the same signed `[channel_hash, subscriber_pubkey, sig]` as `/rfed/subscribe`, by the device.  
**Response**: msgpack `bool` (`true` = ok)

### `/rfed/pull`

**Direction**: client → server (targets `rfed.channel.pull`; legacy `rfed.delivery` remains compatible)  
**Payload**: msgpack `bin(16)` — channel hash to pull  
**Response**: msgpack array of `[bin(16 channel_hash), bin(blob)]` pairs, optionally followed by `more_pending: bool`

```
[[channel_hash_16, blob], ...]          # zero or more messages
```

If the last element is a bool, it indicates whether the server has more blobs buffered for the addressed channel. Client should display a "load more" control if `more_pending == true`.

Compatibility note: older clients may still issue `/rfed/pull` on `rfed.delivery`. That legacy path keeps the same response envelope but is subscriber-scoped rather than channel-scoped. New clients MUST prefer `rfed.channel.pull`.

### `/rfed/channel/stream/open`

**Direction**: client → server (targets `rfed.channel.stream`)  
**Payload**: msgpack array `[value, bin(64 pubkey), bin(64 signature)]`  
**Response**: msgpack array `[bool, str|nil]`

```
[true, nil]                   # stream config applied to this live link
[false, "not_subscribed"]    # subscriber is not currently subscribed to one or more requested channels
[false, "bad_signature"]     # signature or pubkey invalid
[false, "bad_channel_config"]# payload[0] is malformed
[false, "no_link"]           # request did not arrive over a live link
```

`value` is the signed channel-filter configuration. The canonical client format is a msgpack array of zero or more `bin(16)` channel hashes:

```
[]                                  # clear all live filters on this link
[bin(16 channel_hash), ...]         # replace the active filter set
```

For compatibility with older clients, the server also accepts a legacy raw `bin(16)` as `value`, interpreted as a one-channel filter set.

The signature is Ed25519 over the raw encoded `value` bytes using the subscriber identity's public key, which is the device's, as for `/rfed/subscribe`. The server derives the subscriber hash from `pubkey`, verifies the subscriber is already subscribed to every configured channel, and binds the resulting stream session to the exact link that carried the open request.

Repeated `/rfed/channel/stream/open` requests on the same live link are reconfiguration, not an error: each successful request replaces the prior filter set for that link. Duplicate channel hashes in the config are ignored. Empty arrays are valid and leave the link open with no live channel fanout until the next config update.

After a successful open, live fanout arrives as ordinary link DATA packets with the same payload format as `rfed.delivery` push delivery:

```
[ channel_hash(16) | inner_blob(variable) ]
```

Each packet is sent with a receipt and the client MUST prove it: the link proof is the delivery proof. A packet nobody proves before its receipt times out (which also covers a link that closed first) goes to the deferred queue, so it is collected by `/rfed/pull` like anything else missed (RFed SPEC §7).

`rfed.channel.stream` is live-only. Missed history still comes from `/rfed/pull`; opening the stream does not imply backlog replay.

---

## Stamp Contract

> **DO NOT BREAK** — breaking the stamp contract causes all sends to be silently dropped by the server.

The PoW stamp prevents spam. If a channel has `stamp_cost > 0`:

```
transient_id   = sha256(channel_id_hash || EC_encrypted_tail)   # 32 bytes
workblock      = sha256(transient_id) × 16  (STAMP_EXPAND_ROUNDS = 16)
stamp          = 32-byte nonce such that stamp_value(workblock, stamp) ≥ stamp_cost
```

Where `stamp_value` is the Reticulum stamp validation function (`reticulum::stamp::validate`).

### Client rules

1. On the **first SEND of each app session**, refresh `stamp_cost` from the server via `/rfed/subscribe` — do not trust the value persisted to disk.
2. If the server returns a stamp-rejection error, refresh `stamp_cost` and retry **once** before showing a send-failure indicator.
3. The `stamp_cost` returned by `/rfed/subscribe` is the **only** authoritative value. Announces do not carry it.

---

## Subscription lifecycle

```
Client                     RFed Server
  │──── DATA (announce) ──────►│   rfed.channel announces when linked
  │                             │
  │──── Link /rfed/subscribe ──►│   payload: [channel_hash, device pubkey, sig]
  │◄─── [true, stamp_cost] ─────│
  │                             │
  │  (send messages as DATA) ───►│
  │◄─── DATA (delivery) ─────────│   server fans out to all subscribers
  │                              │
  │──── Link /rfed/unsubscribe ──►│
  │◄─── true ─────────────────────│
```

---

## Distro holders: who posts, who subscribes

Decided by James, 2026-10-03. A device that holds a distro identity D
(RFed-rust SPEC.md §17) posts **as D** and subscribes **as itself**. A device
without a distro does both as itself.

| Act | Identity |
|---|---|
| A channel post: its `source_hash` (D's `lxmf.delivery` hash), the key in its RTID prelude (D's 64-byte public key) and its LXMF signature | D when the device holds one, otherwise the device |
| `/rfed/subscribe`, `/rfed/unsubscribe` (`/channel/subscribe`, `/channel/unsubscribe` on `rfed.link`) | the device |
| The signature on `/rfed/channel/stream/open` (`/channel/stream/open`), the link's LINKIDENTIFY, and so `/rfed/pull` (`/channel/pull`), which is authenticated by the link identity | the device |
| Channel notify registrations ([Notify.md](Notify.md)): stored under, and woken at, the signer's `lxmf.delivery` hash | the device |

**Why a post is D's.** Readers then see one sender for all of the user's
devices, at the address the user gives contacts: a reader's own name for D
labels the posts (LXMF-rust/DISPLAY_NAMES.md §5.3), a direct message to the
poster reaches every device through the distro, and each of the user's
devices can tell a sibling's post from a stranger's. RFed needs no change
for it, since it never sees who signed a post, and readers need none either:
the key binding accepts any identity whose key produces the claimed source.

**Why a subscription is the device's.** RFed keys everything about a
subscriber by its hash: one subscription row per channel, one bound
`rfed.link` (a newer bind replaces the older one,
[Link.md](Link.md#binding-the-link-for-push)), one deferred bucket that a pull
drains destructively, and one wake address (RFed-rust SPEC.md §6, §7, §9). If
the devices subscribed as D, RFed would see one subscriber: the device that
bound last would get every live push and the others none, the first device to
pull would take the posts the others had missed, and every wake would go to
D's address. The devices would steal each other's posts. A post needs no
subscription (above), so posting as D and subscribing as the device do not
conflict.

**Own posts.** A received post is the user's own when its `source_hash` is
this device's `lxmf.delivery` hash, or the `lxmf.delivery` hash of the distro
this device holds now. Whichever of the user's devices sent it, a client:

- stores and shows it as outgoing: the user's own bubble, never a sender label.
  Its state is the one an own post has once RFed holds it (SENT, a single
  check), since it came from RFed. It is never sending or failed, and never
  DELIVERED, since a channel post has no per-reader confirmation (as a sent
  copy, RFed-rust SPEC.md §17.11 rule 5);
- posts no notification for it, from the app or from background or extension
  code;
- does not count it as a sender seen in the channel (DISPLAY_NAMES.md §4.2
  rule 2), and makes no contact row for its source;
- takes its key 0 of `0xD1` into its own Channel Display Name state only
  when that is the value this device would send itself: its own name, or a
  clear while its name is unset (DISPLAY_NAMES.md §4.2). A device never
  records, and so never clears, a sibling's different name.

A device that gives up its distro no longer holds D, so D's later posts are
another poster's to it.

**Deduplication.** A post's identity is `(source_hash, timestamp_ms)`. A
client keeps it with every post it stores and drops a received post whose
identity it already holds, after a restart or a page reload too: a check
against memory alone does not meet this. Its own post takes the same identity
(the posting source and the timestamp it packed) once RFed has it, so rfed's
echo of it, live or pulled later, is dropped against the stored post. Two of
the user's devices posting in one channel in the same millisecond give two
posts one identity, and the second is taken for a duplicate. That is
accepted.

**Membership follows the user.** Joining or leaving a channel on one device
is applied on the others through the distro (RFed-rust SPEC.md §17.12, the
`rfed.distro.channel` message). Each sibling then subscribes or unsubscribes
with its own device key, so RFed sees only ordinary subscriptions.

**Mixed versions.** A device that predates this section still signs with its
device identity. On an updated sibling its posts are another poster's, as
every sibling's post was before. On it, an updated sibling's posts are posts
from D, a poster at the user's own distro address, not its own.

**A distro's address is not a channel.** A node refuses a subscription to the
hash of a distro registered at it (`/rfed/subscribe` above; RFed-rust SPEC.md
§6).

---

## Security requirements

| Requirement | Enforcement |
|-------------|-------------|
| Sender authentication | Prelude key must produce the claimed `lxmf.delivery` source hash (key binding), checked before the key is remembered; then the LXMF Ed25519 signature in inner_blob, `signatureValidated` must be `true` to display. |
| Anti-spam | PoW stamp validated server-side before fan-out. |
| Confidentiality | EC-encrypted tail (X25519 ECDH + AES-256-CBC) using the channel's deterministic identity keypair. |
| Deduplication | Client keeps `(sender_hash_hex, timestamp_ms)` as the message ID of every stored post, across restarts and reloads. Server-echo of own sent messages is deduplicated against the stored own post, and a post from one of the user's own posting identities is stored as the user's own, never as incoming ([Distro holders](#distro-holders-who-posts-who-subscribes)). |

---

## Channel name → hash derivation (reference)

The channel hash (the identity hash, the wire prefix and RFed key) is
computed independently by each client, and all produce the same bytes:

| Where | Function |
|---|---|
| Rust core (posts built by the apps' FFI/JNI) | `lxmf_rust::channel::channel_id_hash(name)` (LXMF-rust `src/channel.rs`) |
| RFed-rust | `ChannelKeypair::from_name(name).hash()` (`rfed/src/channel.rs`) |
| rfed-channel-cli | `channel_hash_16(name)` (`src/main.rs`) |
| Android (Kotlin, no JNI) | `RetichatBridge.channelHash16(name)` → `crypto/ChannelHash.compute(name)` |
| iOS (Swift, no FFI) | `RfedChannelClient.channelHash(name:)` |
| Web | `channelIdentity(name).hash` (`lib/rns/rfed_channel.js`) |

The channel's `lxmf.delivery` destination hash, used only to address and
sign the inner LXMF message, comes from
`lxmf_rust::channel::channel_destination(name).hash` in Rust and
`channelDeliveryHash(name)` in the web client. It is never used as the
channel hash.
