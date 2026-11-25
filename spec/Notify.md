> **See [DESIGN_PRINCIPLES.md](../DESIGN_PRINCIPLES.md) — must be considered on every reply.**

# RFed Notify Protocol

> **Scope**: Push-notification registration — the `rfed.notify` destination.  
> **Status**: Stable — implemented in Retichat-ios (`RfedNotifyRegistrar.swift`), Retichat-android (`RfedNotifyRegistrar.kt`), and RFed-rust.

---

## Overview

RFed Notify bridges Reticulum to platform push services (APNS on iOS, FCM on Android). The client registers its platform push relay address with the RFed server so that the server can wake the device when new channel messages or LXMF deliveries arrive — without requiring a persistent foreground connection.

```
Client device ──── /rfed/notify/register ──► rfed.notify dest
                                              │
rfed server receives channel message          │
      ├─── finds matching subscribers          │
      └─── calls platform push bridge          │
           ├── APNS (iOS)                      │
           └── FCM (Android)                  │
                    │                          │
           push wakes device ─────────────────►│
                    │
           device runs WakeWorker (Android)
           or BG fetch (iOS)
                    │
           device polls /rfed/pull
```

---

## Reticulum Destination

| Name          | App name | Aspect   | Purpose |
|---------------|----------|----------|---------|
| `rfed.notify` | `rfed`   | `notify` | Push-relay registration endpoint. One per RFed node. |

The `rfed.notify` hash is the `rfed.channel` hash for the RFed node identity but with the `notify` aspect — it is **not** derived from a channel name. Clients learn it from a platform config file:

- **iOS**: `PushBridgeConfig.plist` — key `apnsBridgeNotifyHex`
- **Android**: `UserPreferences.rfedFcmDestHashHex` (from `rfed-nas.config` style provisioning)

---

## Registration payload

Clients identify their link, then send:

```
fixarray-3 [
    bin(value),          # msgpack-encoded value (see below)
    bin(64 pubkey),      # client Ed25519 public key (raw 64 bytes)
    bin(64 sig)          # Ed25519 signature over value bytes
]
```

Where `value` is:

```
fixarray-3 [
    str(op),                     # "register" | "unregister" | "clear"
    str(relay_hex),              # 32-hex string: push bridge relay dest hash
    bin(16 channel_hash) | nil   # optional: per-channel wakeup; nil = LXMF delivery wakeup
]
```

The older `fixarray-2 [relay_hex, channel_hash | nil]` form, with the op taken
from the destination it arrives on, is still accepted.

rfed stores every registration, LXMF or channel, under the subscriber's
`lxmf.delivery` hash, derived from the identity that signed the payload. That
is the key the app registers its push token under with the bridge, and the
`receiver` of every wake. Until 2026-09-26 channel registrations were stored
under the identity hash, so no channel wake found a token; stored rows are
re-keyed once on load.

- `relay_hex` is the push bridge's `rfed.notify` destination hash. This tells the rfed server **which** push bridge to call when a message arrives.
- `channel_hash = nil` registers for any inbound LXMF delivery at the subscriber's `lxmf.delivery` destination.
- `channel_hash = bin(16)` registers for wakeups on a specific channel (useful for channel notifications).

The server derives the subscriber identity from `pubkey` and verifies the signature. This avoids a timing dependency: the server does not need the client's Reticulum announce to have arrived before the registration is processed.

---

## Link Request Endpoints

### `/rfed/notify/register`

**Direction**: client → server  
**Payload**: signed array (see above)  
**Response**: msgpack `bool` (`0xc3` = success, `0xc2` = failure)

Retry with exponential backoff:
- Initial delay: 5s
- Multiplier: 2×
- Cap: 120s
- Max attempts: 8

If the path to the rfed node is unknown, the client requests a path via `transportRequestPath` and waits before retrying.

### `/rfed/notify/unregister`

**Direction**: client → server  
**Payload**: same signed payload as register  
**Response**: msgpack `bool`

Best-effort, no retry. Call before changing the configured rfed node or push relay.

---

## Wake packet (rfed → bridge)

When the rfed server has a stored message for a registered subscriber, it sends a fire-and-forget plain `DATA` packet to the bridge's `rfed.notify` Single destination (the `relay_hex` from registration). No Link is established.

**Payload**: msgpack `map` with **string keys** and **binary values** (raw bytes, *not* hex):

```
{
    "receiver": bin(16),         # subscriber lxmf.delivery dest hash — REQUIRED (channel wakes too)
    "sender":   bin(16) | absent,# originating sender hash (LXMF source)
    "channel":  bin(16) | absent # channel hash, present for channel wakeups
}
```

Encoding rules:
- Keys are msgpack `str` (`"receiver"`, `"sender"`, `"channel"`).
- Values are msgpack `bin` of exactly 16 bytes — the raw destination/channel hash, **never** a hex string.
- Optional fields (`sender`, `channel`) are omitted from the map entirely when absent (no `nil` entry).
- Map order is not significant; bridges look up by key.

Bridge processing:
- Missing or non-16-byte `receiver` → log `Wake: missing valid 'receiver' key` and drop.
- Unparseable msgpack → log `Wake: cannot parse msgpack map` and drop.
- Valid wake → log `NOTIFY #N received  receiver=<hex> sender=<hex|-> channel=<hex|->` and look up the APNs/FCM token by `receiver` hex.

There is no response: wake delivery is best-effort. The bridge is responsible for the platform push call.

---

## Platform push relay design

### iOS (APNS bridge)

```
apns.relay ──► apns_bridge ──► APNS ──► iOS device
                     │
                 config.rs: apns_cert, apns_key, team_id, bundle_id
```

The iOS client learns the relay address from `PushBridgeConfig.plist` embedded at build time.  
Key: `APNSRelayDestinationHash` (32-hex string, the apns_bridge's `apns.relay` dest hash).

Token registration is sent to `apns.register`. During the cutover the bridge
also keeps the legacy `rfed.apns` registration destination alive for one
release, but iOS should target `apns.register`.

### Android (FCM bridge)

```
fcm.relay ──► fcm_bridge ──► FCM HTTP v1 ──► Android device
                     │
                 config.rs: service_account_key.json, app_package_name
```

The FCM bridge should mirror the APNS naming directly: `fcm.relay` for wake
packets, `fcm.register` for token registration, and `fcm.unregister` for
explicit token removal.

---

## Per-channel notify registration lifecycle

When a user joins a channel:
1. After `/rfed/subscribe` succeeds, call `/rfed/notify/register` with `channel_hash = bin(16)`.
2. When the user leaves a channel, call `/rfed/notify/unregister` with `channel_hash = bin(16)`.
3. On LXMF-only (DM) wakeup registration, pass `channel_hash = nil`.

---

## Security

| Requirement | Enforcement |
|-------------|-------------|
| Subscriber authenticity | Ed25519 signature over `value` bytes, verified by server using the included public key. |
| Relay integrity | `relay_hex` is signed — server cannot be tricked into routing pushes to an attacker's relay. |
| Token privacy | The FCM/APNS token is held by the push bridge, never by the rfed server. The rfed server sees only the `relay_hex` dest hash. |

---

## FCM / APNS token registration (push-bridge handshake)

Each device also registers its platform push token with the push bridge
(separate from `rfed.notify`). Android sends to `fcm.register`, iOS sends to
`apns.register`.

For one transition release, the APNS bridge also accepts the legacy
`rfed.apns` registration destination as an alias for `apns.register`.

**Register payload** (msgpack fixmap-3, Android sends only the first two fields):
```
{
    "subscriber_hash": bin(16),   # this device's lxmf.delivery dest hash
    "fcm_token":       str(N)     # current FCM token   (Android, fcm.register)
    "apns_token":      str(64)    # current APNs token, lowercase hex (iOS, apns.register)
    "env":             str        # iOS only: "sandbox" | "production"
}
```

**Unregister payload** (msgpack fixmap-1):
```
{ "subscriber_hash": bin(16) }
```

That payload is sent to `fcm.unregister` on Android and `apns.unregister` on
iOS.

### `env` field (iOS / APNs only)

Apple's APNs servers are split into two gateways and device tokens are
gateway-scoped.  Pushing a sandbox-issued token through the production
gateway returns `BadDeviceToken` (and vice-versa).

The bridge therefore stores the env per token and routes pushes to the
matching gateway:

| `env` value   | Source                                             | Bridge gateway              |
|---------------|----------------------------------------------------|-----------------------------|
| `"sandbox"`   | iOS `aps-environment = development` (Xcode dev)    | `api.sandbox.push.apple.com`|
| `"production"`| iOS `aps-environment = production` (TestFlight/AS) | `api.push.apple.com`        |

The iOS client reads its runtime `aps-environment` entitlement via
`SecTaskCopyValueForEntitlement` (the value Xcode rewrote into the signed
binary, not the source `.entitlements` file) and maps `development → sandbox`,
`production → production`.

Backward compatibility: the bridge accepts registrations without an `env`
field and falls back to its configured default (`apns.sandbox` in
`apns_bridge.conf`).  Existing v1-protocol clients keep working.

### Token / env refresh

Whenever the platform delivers a new token (`onNewToken` on Android,
`didRegisterForRemoteNotificationsWithDeviceToken` on iOS) or the
`aps-environment` changes (e.g. promoting a build from dev to TestFlight),
the registrar re-sends the registration packet, which upserts the row in
the bridge's `tokens` table.

This is handled by `FcmTokenRegistrar` (Android) and `ApnsTokenRegistrar`
(iOS).
