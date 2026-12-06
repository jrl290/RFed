# RFed Link Protocol: `rfed.link`

> **Scope**: The single bidirectional endpoint that carries every RFed operation, and the operations of the node's LXMF propagation node: the `rfed.link` Reticulum destination. A client holds one link to a node.
> **Status**: Server implemented in RFed-rust. Retichat-js has migrated its control requests and pushes (b589e4c, 2026-09-22) and publishes with the `/channel/publish` request (df2e627, 2026-10-01); Retichat-android and Retichat-ios moved to `rfed.link` on 2026-10-18. Every legacy destination below still runs unchanged. The 2026-11-13 revision is implemented in RFed-rust, Retichat-android and Retichat-ios on their `propagation-on-rfed-link` branches (2026-11-13), not yet merged. It is the LXMF propagation paths ([LXMF propagation on `rfed.link`](#lxmf-propagation-on-rfedlink): `/propagation/upload`, `/propagation/get`, `/propagation/offer`), the announce's `channel_stamp_cost` / `propagation_stamp_cost` / `propagation_transfer_limit_kb` and protocol version 2, the channel push renamed `/channel/delivery` (`/delivery` deprecated), and the deprecation of bare packets and Resources as channel posts. Retichat-js has not taken it up: it binds with three elements, so a version-2 node pushes it the deprecated `/delivery`.

---

## Overview

Before `rfed.link`, every RFed operation had its own Reticulum destination:
`rfed.channel.subscribe`, `rfed.channel.pull`, `rfed.notify.register`,
`rfed.distro.list`, and a dozen more. A client that wanted to subscribe, pull
backlog, register for push, and receive live messages had to resolve a path,
establish a Link, and identify on it **once per aspect**: four path races,
four handshakes, four keepalive budgets, four things to get wedged.

`rfed.link` collapses that to one destination and one Link. The operation that
used to be identified by *which destination you connected to* is now identified
by the **request path** on the single link.

The mapping is mechanical:

> **The rfed.link request path is the destination's aspect chain with `.`
> replaced by `/`, and the operation verb appended when the aspect chain does
> not already name it.**

`rfed.channel.pull` → `/channel/pull`. `rfed.notify.register` →
`/notify/register`. `rfed.distro.list` → `/distro/list`.

The link is **bidirectional**: the same established link that carries a
client's `/channel/subscribe` also carries the node's `/channel/delivery` push
back to that client. A node no longer needs a path to the subscriber, or an inbound
destination on the client, to deliver a message.

The link also carries the node's LXMF propagation operations: uploading
messages for propagation, the sync that downloads what waits for a client,
and the offer between propagation nodes. Until 2026-11-13 those needed a
second link, to the node's `lxmf.propagation` destination. Now a client holds
**one** link to a node ([LXMF propagation on `rfed.link`](#lxmf-propagation-on-rfedlink)).

---

## Reticulum Destination

| Name        | App name | Aspect | Purpose |
|-------------|----------|--------|---------|
| `rfed.link` | `rfed`   | `link` | Every RFed operation, both directions, over one Link. |

The hash is derived exactly like every other rfed destination:
`Destination::hash(node_identity_hash, "rfed", ["link"])`. It is announced on
the same 15-minute service refresh as the other service destinations, and its
announce carries the node app_data (`[node_name, channel_stamp_cost, version,
propagation_stamp_cost, propagation_transfer_limit_kb]`, RFed-rust SPEC §12;
`node_name` is the operator's configured node name, not a person's) so a
client that has learned **only** `rfed.link` still gets the stamp policy it
needs before its first publish, and the propagation stamp cost and
per-message limit it needs before its first upload. `channel_stamp_cost` was
named `stamp_cost`; the old name is deprecated, and its value and position
are unchanged. The two propagation fields are appended (2026-11-13) and absent
from older nodes, whose `lxmf.propagation` announce carries them instead.
`version` is **2** from a node that implements the 2026-11-13 revision (the
LXMF propagation paths, `/channel/delivery`, the appended fields) and 1 from
one that does not; a client uses the revision's paths only with a version-2
node.

---

## Link lifecycle

```
Client                                   RFed node
  │──── path request (rfed.link) ────────►│
  │◄─── path response ────────────────────│
  │──── LINKREQUEST ─────────────────────►│
  │◄─── LINKPROOF ────────────────────────│
  │──── LINKIDENTIFY ────────────────────►│   (required, see below)
  │                                        │
  │──── REQUEST /channel/subscribe ──────►│
  │◄─── RESPONSE [true, stamp_cost] ──────│
  │                                        │
  │──── REQUEST /channel/stream/open ────►│   binds this link for push
  │◄─── RESPONSE [true, nil] ─────────────│
  │                                        │
  │◄─── REQUEST /channel/delivery ────────│   node → client, same link
  │──── RESPONSE true ───────────────────►│
```

One link. One identify. Everything after that is a request in whichever
direction has something to say.

### Identify

Clients MUST send LINKIDENTIFY before any request that authenticates by link
identity (`/channel/pull`, `/distro/pull`). LINKIDENTIFY is fire-and-forget, so
a request can still overtake it; a node that cannot resolve the caller answers
`ERROR_NO_IDENTITY` (`0xF0`) rather than staying silent, and the client tears
the link down and re-identifies on a fresh one. This is the same contract as
the legacy destinations; see [LXMFProp.md](LXMFProp.md).

Requests that carry their own Ed25519 signature (`/channel/subscribe`,
`/notify/register`, `/channel/stream/open`, …) do not depend on identify.

### Both directions on one link

RNS request dispatch is symmetric: a REQUEST packet is matched against the
request handlers of the `Destination` object bound to the receiving side of the
link. The node registers handlers on its inbound `rfed.link` destination; a
client that wants node-initiated pushes registers handlers on its **outbound**
`rfed.link` destination object *before* it creates the link.

**This is the one implementation detail a client must get right.** Handlers
registered after the link exists are not visible to it: the link captured the
destination at creation. Register `/channel/delivery` (and the deprecated
`/delivery`, see [below](#channeldelivery-and-the-deprecated-delivery)),
`/lxmf/delivery`, and `/notify` handlers first, then link.

---

## Path map: client → node

Every payload and response below is **byte-identical** to the legacy endpoint
it replaces. Only the routing changed. The linked spec section remains the
normative description of each payload.

| rfed.link path | Replaces destination + path | Payload / response |
|----------------|-----------------------------|--------------------|
| `/node/offer` | `rfed.node` `/rfed/offer` | peer sync offer |
| `/node/get` | `rfed.node` `/rfed/get` | peer sync fetch |
| `/node/backup/push` | `rfed.node` `/rfed/backup/push` | backup handoff |
| `/node/capabilities` | `rfed.node` `/rfed/capabilities` | capability map |
| `/channel/subscribe` | `rfed.channel.subscribe` `/rfed/subscribe` | [Channel.md](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md#rfedsubscribe) |
| `/channel/unsubscribe` | `rfed.channel.unsubscribe` `/rfed/unsubscribe` | [Channel.md](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md#rfedunsubscribe) |
| `/channel/publish` | `rfed.channel.publish` DATA packet | [Channel.md](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md#wire-format-channel-message), plus a response, see below |
| `/channel/pull` | `rfed.channel.pull` `/rfed/pull` | [Channel.md](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md#rfedpull) |
| `/channel/stream/open` | `rfed.channel.stream` `/rfed/channel/stream/open` | [Channel.md](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md#rfedchannelstreamopen) |
| `/propagation/stream/open` | `rfed.propagation.stream` `/rfed/propagation/stream/open` | [LXMFProp.md](LXMFProp.md) |
| `/propagation/upload` | `lxmf.propagation` link DATA packet or Resource | [LXMFProp.md §5.2](LXMFProp.md#52-upload-client--pn), plus a response, see [below](#lxmf-propagation-on-rfedlink) |
| `/propagation/get` | `lxmf.propagation` `/get` | [LXMFProp.md §5.3](LXMFProp.md#53-download-get-message_get_path) |
| `/propagation/offer` | `lxmf.propagation` `/offer` | [LXMFProp.md §6.2](LXMFProp.md#62-offer-request) |
| `/notify/register` | `rfed.notify.register` `/rfed/notify/register` | [Notify.md](Notify.md#rfednotifyregister) |
| `/notify/unregister` | `rfed.notify.unregister` `/rfed/notify/unregister` | [Notify.md](Notify.md#rfednotifyunregister) |
| `/notify/clear` | `rfed.notify` `/rfed/notify/clear` | signed payload, msgpack `bool` |
| `/distro/register` | `rfed.distro.register` `/rfed/distro/register` | distro registration |
| `/distro/announce` | `rfed.distro.register` `/rfed/distro/announce` | pre-signed distro announce |
| `/distro/pull` | `rfed.distro.register` `/rfed/pull` | distro-scoped backlog pull |
| `/distro/unregister` | `rfed.distro.unregister` `/rfed/distro/unregister` | distro deregistration |
| `/distro/list` | `rfed.distro.list` `/rfed/distro/list` | device list |

### Deliberately not carried over

| Legacy | Why not |
|--------|---------|
| `rfed.channel` `/rfed/subscribe`, `/rfed/unsubscribe` | The coarse pre-split aspect. `rfed.link` exposes the split intents only. |
| `rfed.delivery` `/rfed/pull` | Subscriber-scoped legacy pull, kept alive only for pre-split clients. New clients use `/channel/pull`, which is channel-scoped and pages. |
| `rfed.notify` register/unregister | Same reason: the split paths are the ones carried. |

Those destinations keep running for the clients that still use them. They are
not reachable through `rfed.link`, and a client migrating to `rfed.link`
migrates to the split intents at the same time.

### `/channel/publish`: the one behavior change

Publishing over the legacy `rfed.channel.publish` destination is a
fire-and-forget DATA packet. A rejected stamp, a malformed envelope, and a
node that never received the packet are all indistinguishable to the sender:
the message never appears. That silence is the single most expensive
failure mode in this protocol.

As a request, publish gets an answer:

**Payload**: identical to the legacy SEND packet:
`channel_hash(16) | inner_blob(*) [| stamp(32)]`.

**Response**: msgpack array `[bool, str|nil]`

```
[true, nil]                  # accepted, stored, fanned out
[false, "too_short"]         # payload shorter than 17 bytes
[false, "stamp_too_short"]   # stamp required, payload cannot contain one
[false, "stamp_invalid"]     # PoW does not meet the required cost
[false, "stamp_legacy"]      # pre-parity stamp workblock; client needs updating
[false, "store_failed"]      # node could not store the blob
```

The stamp contract itself is unchanged; see
[Channel.md](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md#stamp-contract). `stamp_legacy` reports the case that
used to be a log line only.

**Size**: a publish larger than the link MDU (431 B) is still a request. RNS
carries a request that does not fit one packet as a Resource flagged as a
request (`RNS/Link.py` `request()`), the node reassembles it into the same
handler, and the client gets its `[ok, reason]` answer either way. This is the
RNS stack's job, not the client's: Python RNS does it, Reticulum-rust does it
from `7cb0517`, and a client on a stack that does not must treat that as a
defect in the stack.

**Everything on `rfed.link` is named by its path.** A channel post is the
`/channel/publish` request, and anything else a client sends (subscribe,
notify registration, distro, pull, an LXMF propagation upload) is a request
on its own path. There is no in-band opcode; the path is the only thing that
names the operation.

**Bare packets and Resources are deprecated** (2026-11-13). A link carries one
packet callback, and on `rfed.link` it is the channel ingest: a node still
takes a bare DATA packet, or a bare Resource (not flagged as a request,
`ACCEPT_APP`), as a channel publish, exactly as on `rfed.channel.publish` and
with no accept/reject answer, for clients that still send one. A client MUST
NOT send one. Since a bare packet or Resource can only be a channel post, an
LXMF propagation upload or a peer's bulk transfer sent bare would be taken
for one: it is the `/propagation/upload` request.

### LXMF propagation on `rfed.link`

A Retichat client used to hold two links to an RFed node: `rfed.link` for
RFed's own operations, and a link to the node's `lxmf.propagation` destination
to upload messages for propagation and to sync what waits for it
([LXMFProp.md §5](LXMFProp.md#5-client--propagation-node-link-protocol)).
Over LoRa every link costs a path request, a handshake and keepalives on a
shared channel, and two links opened at once to the same node failed more
often than one (iPad on an RNode and a phone on an RTNode, 2026-11-13). So
`rfed.link` also carries the propagation node's operations, and a client
holds **one** link to a node.

| Operation | On `lxmf.propagation` | On `rfed.link` |
|-----------|-----------------------|----------------|
| Upload messages for propagation | link DATA packet if it fits, else a Resource | request `/propagation/upload` |
| Sync: list, fetch and purge what waits for the client | request `/get` | request `/propagation/get` |
| Offer between propagation nodes | request `/offer` | request `/propagation/offer` |
| A peer's bulk transfer after an offer | Resource | request `/propagation/upload` |

**`/propagation/get` and `/propagation/offer`.** Payloads and responses are
byte-identical to `/get` and `/offer`
([LXMFProp.md §5.3](LXMFProp.md#53-download-get-message_get_path),
[§6.2](LXMFProp.md#62-offer-request)). `/propagation/get` authenticates by
link identity, as `/get` does: a caller the node cannot resolve gets
`ERROR_NO_IDENTITY` (`0xF0`), the code every `rfed.link` path already uses.

**`/propagation/upload`.** Payload: the `propagation_packed` an LXMF client
uploads as a packet or Resource,
`msgpack([timebase, [lxmf_data, ...]])`, to an RFed also with the distro sync
proof element of [LXMFProp.md §10.5](LXMFProp.md#105-distro-sync-proof-on-the-client-upload-rfed-alteration).
The node validates the stamps and stores the messages exactly as on
`lxmf.propagation` ([LXMFProp.md §4](LXMFProp.md#4-stamps-pn-propagation-stamps),
§7). An upload no larger than the link MDU (431 B, the size LXMF chooses a
packet or a Resource by) is a client's, as a link packet is there. A larger
one, which RNS carries as a request Resource (see `/channel/publish` above),
is held to what a Resource is held to there: its sender is the link identity,
a peer's batch is told from a client's by the peering key its
`/propagation/offer` validated on the same link, it carries one message
unless that key is valid, a node that syncs with its static peers only takes
it from those peers alone, and an identified sender's invalid stamp throttles
its offers. So a client uploads as many messages as fit one link packet, or
one message when the upload is larger. The node answers only after it has
validated and stored:

```
true      # every message validated and stored: what the proof meant on lxmf.propagation
[0xF5]    # ERROR_INVALID_STAMP: a message failed its stamp; the valid ones are stored, as on lxmf.propagation
[0xF4]    # ERROR_INVALID_DATA: the payload is not an upload, or one larger than the link MDU is over the per-sync limit; nothing stored
[0xF1]    # ERROR_NO_ACCESS: several messages in an upload larger than the link MDU without a validated peering key,
          #   or such an upload to a node that syncs with its static peers only from a sender that is not one; nothing stored
```

The answer is the delivery proof: `true` is the
deterministic event that the node holds every message. Unlike RFed's packet
upload on `lxmf.propagation`, which proves before the stamps are validated
([LXMFProp.md §10.5](LXMFProp.md#105-distro-sync-proof-on-the-client-upload-rfed-alteration)),
`true` comes after validation. `lxmf.propagation` refuses a Resource over
its per-sync limit at the advertisement. `rfed.link` takes a request of any
size on every path, and RNS hands a request to its handler only once it is
whole, so there the limit is applied when the upload has arrived, and
answered `[0xF4]`.

**An error never closes the link.** Where `lxmf.propagation` answers an upload
with an error packet and tears the link down, `rfed.link` answers the request
and keeps the link: tearing it down would end every binding and push the
client holds on it. For the same reason an offer never makes `rfed.link` a
sync link: `lxmf.propagation` closes the link a peer offered on once it has
carried nothing for a while, and `rfed.link` keeps it. What the offer
recorded for the link (its validated peering key) is forgotten when the link
closes.

**The parameters are in `rfed.link`'s announce.** `propagation_stamp_cost`
and `propagation_transfer_limit_kb` follow the channel cost in the node
app_data ([Reticulum Destination](#reticulum-destination), RFed-rust SPEC
§12): the same values as in the `lxmf.propagation` announce, so a client that
holds only `rfed.link` needs no other announce. A node that announces version
1 (any RFed before 2026-11-13) has neither these paths nor these fields: with
it the client keeps its link to `lxmf.propagation` and reads the parameters
from that destination's announce ([LXMFProp.md §2.2](LXMFProp.md#22-propagation-announce-lxmfpropagation)).
A request on a path a node does not have is never answered, so a client does
not try these paths on a version-1 node. The per-sync limit, which bounds a peer's
bulk transfer, stays in the `lxmf.propagation` announce only: a client's
upload is one message when it needs a Resource, so the per-message limit is
the one a client needs.

**Why `/propagation/...` and not `/get` and `/offer`.** The names follow this
spec's rule (the `lxmf.propagation` aspect chain), beside the existing
`/propagation/stream/open`. Bare `/get` and `/offer` would sit next to
`/node/get` and `/node/offer`, RFed's own node-to-node sync, which are
different operations under the same verbs.

**`lxmf.propagation` stays.** Reference LXMF clients and propagation nodes
(Sideband, lxmd) know nothing of `rfed.link` and keep using it unchanged. Its
owner-only control paths (`/pn/...`, on `lxmf.propagation.control`) are not
carried: they belong to a different destination and are not client
operations.

---

## Path map: node → client

The same rule, applied to the destination the traffic *used* to be addressed
to, with the channel push grouped under `/channel/` beside the client's own
channel requests: a push that would have gone to the client's `rfed.delivery`
destination is a request to `/channel/delivery` on the established link.

| rfed.link path | Replaces | Payload | Response |
|----------------|----------|---------|----------|
| `/channel/delivery` | packet to subscriber's `rfed.delivery`, and `rfed.channel.stream` link DATA; `/delivery` until 2026-11-13 ([deprecated](#channeldelivery-and-the-deprecated-delivery)) | `channel_hash(16) \| inner_blob(*)` | msgpack `bool` |
| `/lxmf/delivery` | `rfed.propagation.stream` link DATA | packed LXMF bytes; the leading 16 bytes are the message's LXMF destination hash: the device's own `lxmf.delivery` hash for a message addressed to the device, or the distro's for a distro fan-out (RFed SPEC §17.3). The link is bound to the device's own hash either way: `/propagation/stream/open` binds only the `lxmf.delivery` hash of the key that signed it, every client signs it with its device key, and a distro fan-out finds the device by its registration under the distro (RFed SPEC §17.6), not by a binding to the distro's hash | msgpack `bool` |
| `/notify` | packet to the bridge's `rfed.notify` | wake map, see [Notify.md](Notify.md#wake-packet-rfed--bridge) | msgpack `bool` |

`/channel/delivery` and `/lxmf/delivery` both begin with a 16-byte hash but mean
different things (channel hash vs. LXMF delivery hash). On separate stream
destinations the link itself disambiguated them. On one link, **the path is the
discriminator**; never infer the type from the payload.

### `/channel/delivery`, and the deprecated `/delivery`

Until 2026-11-13 the channel push was `/delivery`. It is now
`/channel/delivery`, under `/channel/` with the client's own channel requests.
A push is a request the node sends, and a client that has no handler for its
path never answers it, so the node uses the new name only on a link whose
client said it handles it:

- A node that implements this revision announces protocol version **2**
  (position 2 of the node app_data, RFed-rust SPEC §12). Version 2 also says
  the node takes the [LXMF propagation paths](#lxmf-propagation-on-rfedlink)
  and announces the appended stamp fields.
- A client that handles `/channel/delivery` registers handlers for **both**
  `/channel/delivery` and `/delivery` on its outbound `rfed.link` destination
  before it links, so either name reaches it.
- To a version-2 node, that client sends its `/channel/stream/open` payload
  with a fourth element: `[value, bin(64 pubkey), bin(64 signature), 2]`. The
  signature still covers `value` alone. The node then pushes
  `/channel/delivery` on that link.
- A bind with three elements (every client before this revision) gets
  `/delivery`, unchanged. That is the deprecated name, kept for those clients.
- A client never sends the fourth element to a node that announces version 1:
  RFed before this revision refuses a signed payload that is not exactly three
  elements, and that bind would fail.

`/delivery` behaves exactly like `/channel/delivery` in every other way:
payload, response, proof and deferral.

### The response is the delivery proof

A push response of msgpack `true` is the client's acknowledgement that it holds
the blob. This is a deterministic protocol event, not a timer: the node
does not guess whether a push landed.

- Response `true` → delivered. Nothing is deferred. The client answers `true`
  only when it holds the blob (stored, or already held); a push it dropped
  (unknown channel, bad signature, wrong destination) is answered `false`,
  which the node records as a refusal and does not defer.
- Request could not be dispatched (link gone) → the node falls through to the
  next delivery tier for that subscriber, exactly as a dead stream link does today.
- Request dispatched but failed (no response within the RNS request timeout,
  which is derived from measured RTT and is not an application timeout, or the
  link closed before a response) → a `/channel/delivery` or distro
  `/lxmf/delivery` blob is enqueued in the deferred queue and the client
  collects it with `/channel/pull` (channel) or `/distro/pull` (distro). This
  is **not** a retry: the blob moves to the pull path and stays there until
  the client asks for it. A directly-addressed `/lxmf/delivery` is not
  deferred: the message stays in the messagestore for propagation sync.

Clients dedupe by `(sender_hash_hex, timestamp_ms)` as they already do
([Channel.md](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md#security-requirements)), so a blob that was both
pushed and deferred is harmless.

**Size**: a push is a request, so a blob larger than the link MDU goes as a
request Resource and is answered like any other push (Reticulum-rust `7cb0517`
on the node side). The client's RNS stack must be able to RECEIVE a request
Resource; one that cannot never answers, and the blob moves to the deferred
queue and `/channel/pull` exactly as any unanswered push does. The legacy
stream destinations push one link DATA packet, which has no such promotion,
and keep their MDU limit.

---

## Binding the link for push

The node needs to know *which* subscriber a link belongs to before it can push
to it. The two existing signed stream-open requests do exactly that, and on
`rfed.link` they bind **the same link**:

| Request | Binds |
|---------|-------|
| `/channel/stream/open` | subscriber hash + channel filter set → this link receives `/channel/delivery` (`/delivery` for a bind without the fourth element, see [below](#channeldelivery-and-the-deprecated-delivery)) |
| `/propagation/stream/open` | `lxmf.delivery` hash → this link receives `/lxmf/delivery` |

A client that wants both sends both, on one link. Neither is a new payload:
both are the signed `[value, pubkey, signature]` envelopes already specified in
[Channel.md](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md#rfedchannelstreamopen) and [LXMFProp.md](LXMFProp.md).
The one addition is the fourth element a version-2 node takes on
`/channel/stream/open` ([`/channel/delivery`, and the deprecated `/delivery`](#channeldelivery-and-the-deprecated-delivery)).

Repeat `/channel/stream/open` requests on the same link replace the filter set;
an empty array clears it. The binding dies with the link: the node drops the
session in the link-closed callback, and a subsequent fanout falls through to
the deferred queue.

**The client re-binds on every link.** The binding dies with the link, so a
client that establishes a new `rfed.link` link (after a close, a timeout, a
reload) sends its stream-open requests again on that link. A binding memoised
per channel or per subscriber, rather than per link, silently loses every
push after the first link drop.

**One link per subscriber.** A client holds one `rfed.link` link, so a bind
request for a subscriber hash (or `lxmf.delivery` hash) arriving on a *new*
link replaces any earlier link bound for that hash: the earlier link no longer
receives pushes, though RNS keeps it open until its own stale timeout. A
browser page that is closed sends no LINKCLOSE; without this rule the node
kept every link a device had ever bound for ~12 minutes and pushed each blob
to all of them, waiting a request timeout on every dead one (2026-09-22).
The rule is also why each device binds, subscribes and pulls with its own
key even when it posts as its distro: bound under one shared hash, the
devices would replace each other's links ([Channel.md](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md#distro-holders-who-posts-who-subscribes)).

`rfed.link` sessions are consulted **before** legacy `rfed.channel.stream`
sessions on fanout, so a client that has migrated stops receiving duplicate
copies through the old path.

---

### Session removal without a LINKCLOSE

Besides the link-closed callback and the replacement rule above, the node
drops a session when a push to it cannot be dispatched (the link reports
itself dead, or the request cannot be sent); the delivery then falls through
to the next tier.

## Delivery tiers (node → subscriber)

```
1. rfed.link session bound to this subscriber   → REQUEST /channel/delivery  (proof: the response)
2. legacy rfed.channel.stream session           → link DATA packet + receipt (proof: the link proof)
3. path to subscriber's rfed.delivery           → transport DATA packet      (no proof)
4. deferred queue + notify wake                 → client pulls later
```

Each tier is tried only when the one above it reports no session/no path. A
tier that has a session but fails to dispatch falls through to the next. A
tier that dispatches ends the chain for that subscriber, and a push that
tier 1 or 2 dispatched but that is never confirmed (no response; no link
proof before the packet receipt times out, which also covers a link that
closes first) goes to the deferred queue once, not to tier 3. Unlike tier 4
it gets no notify wake today; the client finds it at its next pull. A client MUST prove every
DATA packet it receives on a legacy stream link. Distro fan-out uses the same
tiers with `/lxmf/delivery` and `rfed.propagation.stream`, and `/distro/pull`
(RFed SPEC §7, §17.3).

Until 2026-09-24 tier 2 counted a packet the link accepted as delivered, so a
push to a device that had died with its link still up was lost.

---

## Security

| Requirement | Enforcement |
|-------------|-------------|
| Caller authenticity | Unchanged per path: signed payload (subscribe, notify, stream open, distro) or link identity (`/channel/pull`, `/distro/pull`). Consolidating the transport does not consolidate trust. |
| Anti-spam | `/channel/publish` validates the same PoW stamp as `rfed.channel.publish`, before storage and before fan-out. `/propagation/upload` validates the same propagation stamps as `lxmf.propagation` ([LXMFProp.md §4](LXMFProp.md#4-stamps-pn-propagation-stamps)) before it stores or answers. |
| Push authenticity (client side) | A client MUST accept `/channel/delivery` (and the deprecated `/delivery`), `/lxmf/delivery`, and `/notify` requests only on a link **it** established to a node it configured, and MUST still verify the LXMF Ed25519 signature inside the blob (`signatureValidated == true`). Arriving over a trusted link is not authorship. |
| Confidentiality | Unchanged: the link is AES-256-CBC under the RNS link session key, and channel blobs stay EC-encrypted to the channel identity underneath it. |

---

## Migration

`rfed.link` is purely additive. Every destination it replaces is still
registered, still announced, and still answers. There is no cutover date and no
release in which an un-migrated client breaks.

A client migrates when it can, in this order:

1. Resolve `rfed.link`, establish one link, identify.
2. Move control-plane requests to the new paths (subscribe, pull, notify,
   distro); payloads unchanged, so this is a routing change only.
3. Register `/channel/delivery`, `/delivery` and `/lxmf/delivery` handlers on
   its outbound `rfed.link` destination **before** creating the link, then
   send `/channel/stream/open` (with the fourth element to a version-2 node)
   and/or `/propagation/stream/open` on it.
4. Stop establishing the per-aspect links.
5. With a version-2 node, upload with `/propagation/upload` and sync with
   `/propagation/get` on the same link, and stop establishing a link to
   `lxmf.propagation`; the stamp cost and per-message limit come from
   `rfed.link`'s announce. With a version-1 node, keep the link to
   `lxmf.propagation` and its announce.
6. Post with `/channel/publish`, never a bare packet or Resource on the link.

Steps 1–2 are useful on their own: a client that never does step 3 still keeps
its existing `rfed.delivery` inbox and loses nothing.

---

## Responses not shown above

- `/channel/subscribe` answers a bare msgpack `false` (not `[false, reason]`)
  for a bad signature, a malformed channel hash, or a policy denial.
- Both stream-open requests answer `[false, "internal_error"]` when the node
  cannot take its registry lock.
- `/propagation/stream/open` on the *legacy* `rfed.propagation.stream`
  destination refuses a second open on the same link with `already_open`;
  on `rfed.link` a repeat open is reconfiguration, as for
  `/channel/stream/open`.
- `/notify` in the node → client map is reserved: the node does not dispatch
  it yet; wakes still go as a packet to the bridge's `rfed.notify`
  destination ([Notify.md](Notify.md)).
- Client → node requests are subject to the client's own RTT-scaled request
  timeout; a failed rfed.link operation is parked until the node's next
  service announce and then retried.
