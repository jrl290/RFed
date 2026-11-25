> **See [DESIGN_PRINCIPLES.md](../DESIGN_PRINCIPLES.md) — must be considered on every reply.**

# LXMF Propagation Protocol

> **Scope**: The wire protocol spoken between an LXMF client and an LXMF
> Propagation Node, and between two cooperating Propagation Nodes.  
> **Source of truth**: [`LXMF-master/LXMF`](../LXMF-master/LXMF) — the
> Python canon implementation. Where this document and the canon disagree,
> the canon wins.  
> **Why this file exists**: RFed is *LXMF Propagation with a few alterations*.
> Everything in RFed except `rfed.notify` works because it conforms to this
> spec. Notify is an **RFed-only** addition (see §10) and is the current
> suspect for the ratchet failures.

---

## 1. Destinations

Both endpoints register two RNS **Single** destinations under
`APP_NAME = "lxmf"`:

| Aspect        | Owner                       | Direction (server side) | Purpose                                                          |
|---------------|-----------------------------|-------------------------|------------------------------------------------------------------|
| `delivery`    | every LXMF identity         | `IN` on owner / `OUT` everywhere else | Inbound message destination (DM, opportunistic, direct, paper).   |
| `propagation` | propagation node identity   | `IN` on PN              | Sync target between PNs *and* upload/download endpoint for clients. |

Hash construction (canon, `LXMRouter.__init__`):

```python
self.propagation_destination = RNS.Destination(
    self.identity, RNS.Destination.IN, RNS.Destination.SINGLE,
    APP_NAME, "propagation")
```

A delivery destination is constructed identically with aspect `"delivery"`.
The 16-byte destination hash is `RNS.Identity.TRUNCATED_HASHLENGTH/8`.

---

## 2. Announces

Both destinations announce. Their `app_data` payloads differ.

### 2.1 Delivery announce (`lxmf.delivery`)

`app_data` is the **stamp cost** the announcing identity wants on inbound
DM traffic, encoded by client convention (canon: see
`LXMF.stamp_cost_from_app_data`). For protocol purposes only the stamp cost
is consumed by `LXMFDeliveryAnnounceHandler.received_announce`, which calls
`lxmrouter.update_stamp_cost(destination_hash, stamp_cost)` and re-tries any
matching pending DIRECT/OPPORTUNISTIC outbounds.

### 2.2 Propagation announce (`lxmf.propagation`)

`app_data = msgpack([metadata_v0, timebase, propagation_enabled,
per_transfer_limit_kb, per_sync_limit_kb, [stamp_cost, stamp_cost_flex,
peering_cost], metadata])`. Indexes are 0-based:

| Index | Field                       | Type     | Notes                                                          |
|-------|-----------------------------|----------|----------------------------------------------------------------|
| 0     | announce metadata version   | int      | Currently `0`.                                                 |
| 1     | `timebase`                  | int/float| Node clock (seconds since epoch).                              |
| 2     | `propagation_enabled`       | bool     | If `False`, peers should `unpeer()` on receipt.                |
| 3     | `per_transfer_limit`        | int (kB) | Largest single message-list transfer the node will accept.     |
| 4     | `per_sync_limit`            | int (kB) | Largest peer-sync transfer the node will accept.               |
| 5     | `[cost, flex, peering_cost]`| list[int]| PN propagation stamp cost, accepted flexibility, peering cost. |
| 6     | `metadata`                  | any      | Optional node-defined map (display name, policy, etc.).        |

Validation: `LXMF.pn_announce_data_is_valid(data)`.

Receivers (canon `Handlers.LXMFPropagationAnnounceHandler`):
- If `destination_hash` is in `static_peers`, always (re)peer.
- Otherwise, if `autopeer` is enabled, `propagation_enabled == True`, and
  `RNS.Transport.hops_to(destination_hash) <= autopeer_maxdepth`, peer.
- If a previously peered node now announces `propagation_enabled = False`
  or moves out of range, `unpeer()` it.
- Path responses do NOT trigger autopeering (only first-hand announces do).

**The PN propagation stamp cost is read from index 5\[0\] of the announce.**
This is the only authoritative value of the cost a sending client must mint
for. Canon `LXMRouter.get_outbound_propagation_cost` uses
`RNS.Identity.recall_app_data(pn_hash)` and falls back to
`RNS.Transport.request_path(pn_hash)` if the cached app_data is unavailable.

---

## 3. LXMessage wire format

A packed LXMessage (canon `LXMessage.pack`) is:

```
[ destination_hash(16) | source_hash(16) | signature(64) | packed_payload ]
```

with

```
packed_payload = msgpack([ timestamp(double),
                           title(bin),
                           content(bin),
                           fields(map),
                           stamp(bin, optional, only when defer_stamp == False) ])
```

Constants (canon):

| Constant            | Value | Meaning                                                  |
|---------------------|-------|----------------------------------------------------------|
| `DESTINATION_LENGTH`| 16    | `RNS.Identity.TRUNCATED_HASHLENGTH/8`.                   |
| `SIGNATURE_LENGTH`  | 64    | Ed25519 signature length.                                |
| `LXMF_OVERHEAD`     | 112   | `2*16 + 64 + 8 (timestamp) + 8 (msgpack struct)`.        |
| `STAMP_SIZE`        | 32    | `RNS.Identity.HASHLENGTH/8`. Same length for delivery and PN stamps. |

Hashing (canon):

```python
hashed_part = destination_hash + source_hash + msgpack.packb(payload_without_stamp)
message_hash = RNS.Identity.full_hash(hashed_part)   # 32 bytes
message_id   = message_hash                          # used by stamp workblock
signed_part  = hashed_part + message_hash
signature    = source_identity.sign(signed_part)
```

Signature is verified on unpack against `signed_part`, where
`packed_payload` for verification has the optional stamp re-stripped to its
original 4-element form.

### 3.1 Delivery methods

```
OPPORTUNISTIC = 0x01    # plain RNS DATA packet to the destination
DIRECT        = 0x02    # over a Link to the destination, packet or Resource
PROPAGATED    = 0x03    # uploaded to a Propagation Node
PAPER         = 0x05    # base64 / QR
```

### 3.2 PROPAGATED encoding

For `desired_method == PROPAGATED`, canon (`LXMessage.pack` lines ~431–441):

```python
__pn_encrypted_data = destination.encrypt(packed[DESTINATION_LENGTH:])
ratchet_id          = destination.latest_ratchet_id

lxmf_data    = packed[:DESTINATION_LENGTH] + __pn_encrypted_data
transient_id = RNS.Identity.full_hash(lxmf_data)        # 32 bytes
if propagation_stamp != None:
    lxmf_data += propagation_stamp                      # append 32-byte stamp

propagation_packed = msgpack.packb([time.time(), [lxmf_data]])
```

Key invariants:

- `lxmf_data` is `dest_hash(16) || EC_encrypt(rest_of_packed)`. The
  signature, payload, etc. are inside the encrypted blob. Encryption uses
  the **destination identity's `encrypt()`** which selects
  `latest_ratchet_id` from the destination at the moment of encryption.
- `transient_id = full_hash(lxmf_data)` is computed **before** the stamp is
  appended. This is what the stamp workblock derives from.
- The `propagation_packed` form (a msgpack list `[timebase, [lxmf_data, ...]]`)
  is what the client sends to the PN — single packet over a link if it fits,
  otherwise a Resource. Multiple `lxmf_data` entries can ride in one
  upload.

---

## 4. Stamps (PN propagation stamps)

Canon `LXStamper`:

```
WORKBLOCK_EXPAND_ROUNDS_PN = 1000           # PN stamp workblock expansion
STAMP_SIZE                 = 32             # bytes (= RNS.Identity.HASHLENGTH/8)

def stamp_workblock(material, expand_rounds):
    wb = b""
    for n in range(expand_rounds):
        wb += RNS.Cryptography.hkdf(
            length=256,
            derive_from=material,
            salt=RNS.Identity.full_hash(material + msgpack.packb(n)),
            context=None,
        )
    return wb     # 256 KiB

def stamp_valid(stamp, target_cost, workblock):
    target = 1 << (256 - target_cost)
    return int.from_bytes(full_hash(workblock + stamp), "big") <= target

def stamp_value(workblock, stamp):
    # number of leading zero bits in full_hash(workblock || stamp)
```

Producing a PN stamp for a propagation message:

```
transient_id = full_hash(dest_hash(16) || EC_encrypted_tail)
workblock    = stamp_workblock(transient_id, expand_rounds=1000)
stamp        = nonce s.t. stamp_valid(stamp, target_cost, workblock)
```

Validation by the PN (`LXStamper.validate_pn_stamp`):

```python
lxm_data     = transient_data[:-STAMP_SIZE]   # the 16+EC bytes
stamp        = transient_data[-STAMP_SIZE:]
transient_id = RNS.Identity.full_hash(lxm_data)
workblock    = stamp_workblock(transient_id, WORKBLOCK_EXPAND_ROUNDS_PN)
ok           = stamp_valid(stamp, target_cost, workblock)
```

`target_cost` used by the PN is
`max(0, propagation_stamp_cost - propagation_stamp_cost_flexibility)`.
Both values are taken from the PN's own configuration and **also** advertised
to clients in the announce app_data (§2.2). A valid stamp returns
`(transient_id, lxm_data, value, stamp)`.

Storage on the PN keeps `lxmf_data` *with* the stamp appended on disk; the
stamp is stripped only when serving via `MESSAGE_GET` (§5.3).

---

## 5. Client ↔ Propagation Node link protocol

### 5.1 Link establishment

1. Client `RNS.Transport.request_path(pn_dest_hash)` if path unknown.
2. Client opens an `RNS.Link` to the PN's `lxmf.propagation` destination.
3. Client calls `link.identify(client_identity)` so the PN can derive the
   client's `lxmf.delivery` destination hash from the link's
   `remote_identity`.

The PN registers two request handlers on its propagation destination
(canon `LXMRouter.register_propagation_handlers`):

```
LXMPeer.OFFER_REQUEST_PATH = "/offer"     # used for peer-to-peer sync
LXMPeer.MESSAGE_GET_PATH   = "/get"       # used by clients to fetch messages
```

It also accepts unsolicited Link **packets** and **Resources** for upload
(see §5.2).

### 5.2 Upload (client → PN)

Two transports for the *same* `propagation_packed = msgpack([timebase, [lxmf_data, ...]])`:

#### 5.2.1 Single-packet upload — `propagation_packet`

If `len(propagation_packed) <= LINK_PACKET_MDU - LXMF_OVERHEAD`, the client
sends it as a single Link packet. The PN handler
(`LXMRouter.propagation_packet`):

```python
data = msgpack.unpackb(packet_data)
remote_timebase, messages = data[0], data[1]
min_accepted_cost = max(0, propagation_stamp_cost - propagation_stamp_cost_flexibility)
validated = LXStamper.validate_pn_stamps(messages, min_accepted_cost)
for (transient_id, lxm_data, value, stamp_data) in validated:
    self.lxmf_propagation(lxm_data, stamp_value=value, stamp_data=stamp_data)

if len(validated) == len(messages):
    packet.prove()
else:
    RNS.Packet(packet.link, msgpack.packb([LXMPeer.ERROR_INVALID_STAMP])).send()
    packet.link.teardown()
```

Notes:
- The packet must arrive on a `RNS.Destination.LINK` (the handler explicitly
  rejects others).
- The PN replies with a Reticulum **proof** if all messages validated.
- A single failure tears the link down with `ERROR_INVALID_STAMP`.

#### 5.2.2 Resource upload — `propagation_resource_concluded`

If the packed bytes exceed the single-packet content limit, the client
sends a `RNS.Resource(propagation_packed, link)`. The PN must accept it via
`propagation_resource_advertised` (size check against `per_sync_limit_kb`),
then on completion runs `propagation_resource_concluded`:

```python
data = msgpack.unpackb(resource.data.read())
if len(messages) > 1 and not peering_key_validated:
    resource.link.teardown()    # clients without a peering key may upload at most 1 message per resource
```

This path is the only way peers (PNs) push large batches; clients
generally use it only when they have a single oversized LXM.

### 5.3 Download — `/get` (`MESSAGE_GET_PATH`)

```python
link.identify(client_identity)
link.request("/get", [want_ids_or_None, have_ids_or_None],
             response_callback=..., failed_callback=...)
```

Payload is a 2- or 3-element list:

| Index | Field        | Type             | Meaning                                                              |
|-------|--------------|------------------|----------------------------------------------------------------------|
| 0     | `want_ids`   | `list[bin(32)]` or `None` | Transient IDs the client wants delivered.                  |
| 1     | `have_ids`   | `list[bin(32)]` or `None` | Transient IDs the client has already received and is asking the PN to purge from its store. |
| 2     | `transfer_limit_kb` | `int` (optional) | Client-imposed max response size (multiplied by 1000 server-side). |

PN behavior (`LXMRouter.message_get_request`):

- If `want == None and have == None` → **list mode**: return
  `[transient_id_1, transient_id_2, ...]` for every stored message whose
  recipient hash equals the client's `lxmf.delivery` destination, sorted by
  ascending message size.
- Otherwise:
  - For each id in `have_ids` belonging to this client, delete the on-disk
    file and remove the entry.
  - For each id in `want_ids` belonging to this client, read its stored
    `lxmf_data`, **strip the trailing 32-byte stamp**
    (`response_messages.append(lxmf_data[:-LXStamper.STAMP_SIZE])`), and
    add to the response while respecting `transfer_limit_kb`.
  - Return `list[bin]` — the bare LXMF blobs **without stamps**.

Authorization: the PN compares the file's stored recipient hash against
`RNS.Destination(remote_identity, OUT, SINGLE, "lxmf", "delivery").hash`,
i.e. the link **must be identified** and the client may only request
messages addressed to *its own* delivery dest hash.

### 5.4 Errors (`LXMPeer.ERROR_*`)

```
ERROR_NO_IDENTITY     # link was not identified
ERROR_NO_ACCESS       # static_only set and remote not in static peer list
ERROR_THROTTLED       # peer is currently throttled
ERROR_INVALID_DATA    # malformed offer payload
ERROR_INVALID_KEY     # peering key did not validate
ERROR_INVALID_STAMP   # one or more uploaded messages had invalid stamps
```

---

## 6. Peer-to-peer sync (PN ↔ PN)

Optional for clients to know about, included for completeness.

```
OFFER_REQUEST_PATH = "/offer"
SYNC_REQUEST_PATH  = "/pn/peer/sync"     # control-only, ALLOW_LIST
UNPEER_REQUEST_PATH= "/pn/peer/unpeer"   # control-only, ALLOW_LIST
```

### 6.1 Peering key

Cost determined by the receiving PN's announced `peering_cost` (§2.2 idx 5\[2\]).
Material:

```
peering_id  = receiving_pn.identity.hash + sending_pn.identity.hash      # 64 bytes
workblock   = stamp_workblock(peering_id, expand_rounds=25)              # WORKBLOCK_EXPAND_ROUNDS_PEERING
peering_key = nonce s.t. stamp_valid(peering_key, peering_cost, workblock)
```

The peering key is generated *once per peer pair* and reused across syncs.

### 6.2 `/offer` request

```
offer = [peering_key, [transient_id_1, transient_id_2, ...]]
```

PN returns:

| Return                | Meaning                                                          |
|-----------------------|------------------------------------------------------------------|
| `LXMPeer.ERROR_*`     | Identified failure mode.                                         |
| `False`               | Has all of them; nothing wanted.                                 |
| `True`                | Wants all of them.                                               |
| `[transient_id, ...]` | Wants exactly this subset.                                       |

After validating the peering key once per link, the PN flips
`validated_peer_links[link.link_id] = True` so subsequent multi-message
resource uploads (>1 message) are accepted on the same link.

### 6.3 Bulk transfer

The sending PN follows up with a `RNS.Resource` carrying
`msgpack([timebase, [lxmf_data_1, lxmf_data_2, ...]])` exactly as in
§5.2.2. The receiver runs the same stamp validation, accepts validated
entries, and persists.

---

## 7. Storage and dedup on the PN

After validation, `LXMRouter.lxmf_propagation(lxmf_data, ...)` stores:

- A file containing the raw `lxmf_data` **with stamp appended**.
- An entry in `propagation_entries[transient_id] = [recipient_hash, file_path, ...]`.
  `recipient_hash` = the 16-byte destination field (first 16 bytes of
  `lxmf_data`).
- Per-peer `unhandled_messages` queues for fanout to other peers.

Dedup is by `transient_id = full_hash(dest_hash || EC_encrypted_tail)`.
Because the EC encryption uses the destination identity's *current ratchet*
(§3.2), two encryptions of the same plaintext with different ratchets
produce different `transient_id`s — they will be treated as distinct
messages, but the recipient still successfully decrypts only those whose
ratchet it still holds.

---

## 8. Recipient pull and decrypt

A receiving client wakes (by whatever means — for canon LXMF this is just
a periodic background poll initiated by the client UI) and runs the
sequence in §5.3 against its outbound propagation node:

1. Path → Link → Identify on `lxmf.propagation`.
2. `/get` with `want=None, have=None` → list of available transient IDs.
3. `/get` with `want=[ids]` → list of `lxmf_data` blobs (stamps stripped).
4. For each blob, `LXMessage.unpack_from_bytes(lxmf_data)`:
   - Splits dest/source/signature/payload.
   - The encrypted tail is decrypted by the receiver's
     `RNS.Destination(..., "lxmf", "delivery")` identity. **Decryption uses
     whichever ratchet the EC blob was stamped with by the sender** —
     RNS Identity tracks recent ratchets and tries them in turn. If the
     sender used a ratchet the receiver has retired, decryption fails.
   - Signature is verified against the recovered `signed_part`.
   - Sets `signature_validated`. Messages with `signature_validated == False`
     **MUST be rejected** by the application.

5. Client re-issues `/get` with `have=[ids_just_received]` to purge.

---

## 9. Ratchets — what to know for propagation

Ratchets are an RNS Identity feature, not an LXMF one, but propagation
exercises them more aggressively than DM because the message can sit on a
PN for a long time before the recipient pulls it.

- `Destination.encrypt(plaintext)` selects `latest_ratchet_id` *at the time
  of encryption*. The sender records this in `LXMessage.ratchet_id`.
- A receiving Identity holds a bounded window of recent ratchet keys.
  Older ones are pruned. A blob encrypted with a pruned ratchet **cannot
  be decrypted**, even though signature material would still verify (it
  cannot be reached because the payload is encrypted).
- Ratchets advance when the destination owner emits a new announce that
  rotates the ratchet. Frequent re-announces while messages sit on the PN
  shorten the window in which a stored message is still decryptable.
- Propagation does not re-encrypt. The PN never sees plaintext and never
  rotates the inner ciphertext. The blob delivered on `/get` is byte-for-byte
  the EC-encrypted tail the sender produced.

Diagnosing a propagation ratchet failure:

1. Confirm `/get` returned bytes and `signature_validated` is **False with
   reason `SIGNATURE_INVALID`** (decryption succeeded, signing key wrong)
   versus a decrypt exception (ratchet missing).
2. Compare `lxmf_data[:16]` against the local `lxmf.delivery` dest hash —
   mismatch means a routing bug, not a ratchet bug.
3. Check whether the sender's `ratchet_id` (carried on the encryption
   header) is one the receiver still holds.

---

## 10. RFed alterations from canon LXMF Propagation

RFed = LXMF Propagation + the deltas below. Any RFed component whose wire
behavior is *not* listed here MUST behave exactly as canon LXMF prop above.

### 10.1 Channel destinations (see [Channel.md](Channel.md))

- A *channel* is a deterministic LXMF identity:
  `Identity::from_seed(sha256(channel_name))` → SINGLE destination at
  `lxmf/delivery`. All subscribers know the channel name and therefore
  hold the channel's keypair, so EC-decryption of fanout traffic works
  for every subscriber.
- `rfed.channel` is a *separate* server endpoint clients link to for
  subscribe/unsubscribe/send. It is **not** the channel hash.
- Stamp rule: per the universal stamp principle (§4 + DESIGN_PRINCIPLES),
  the **receiver** sets the cost. RFed fanout therefore re-stamps per
  subscriber on egress to satisfy each subscriber's required cost.
- Pull is a server-limited window (`more_pending`), always against an
  explicit address — never an unlimited dump.

### 10.2 Group LXMF (see [Group.md](Group.md))

- Pure LXMF DIRECT delivery with extra fields in the LXMF `fields` map.
- No interaction with the propagation protocol described in this file.
  Groups are completely separate from channels.

### 10.3 `rfed.notify` — **NOT in canon LXMF Propagation**

Canon LXMF has **no push/wake mechanism**. Clients pull on their own
schedule (§8). RFed adds a `rfed.notify` destination so a PN can fire a
plain DATA packet to a platform push bridge (APNs/FCM), waking the device
to run `/get`.

This is the suspect for the current ratchet failures because:

1. The wake packet is sent to the bridge's `rfed.notify` Single
   destination as a **plain DATA packet, not over a Link**. That means
   it is encrypted with the bridge's destination identity and is subject
   to the same ratchet semantics as any unsolicited Single-destination
   packet.
2. The rfed server may not have a fresh enough announce from the bridge to
   know the bridge's current ratchet. If the bridge has rotated and the
   server is still using a retired ratchet, the bridge cannot decrypt the
   wake.
3. There is no reverse direction (the bridge does not reply on the wake
   path), so the failure is silent — the wake packet appears to leave
   cleanly on the server side.

Deterministic events to investigate before any timeout/retry change
(DESIGN_PRINCIPLES §1, §3, §4):

- Bridge log line: `Wake: cannot parse msgpack map` — wake arrived but the
  ciphertext decoded to junk → ratchet mismatch is the most likely cause.
- Bridge log line: no log at all when the rfed server logged a wake send →
  packet was dropped at the RNS layer, almost certainly because the bridge
  destination ratchet was unknown to the sender.
- Compare `latest_ratchet_id` on the rfed server's cached
  `Destination(bridge_identity, OUT, SINGLE, "rfed", "notify")` with the
  bridge's currently active ratchet at send time.

The fix is to align the wake transport with one of the canon-supported
encryption paths (e.g., establish a Link to the bridge, which negotiates
the ratchet during Link setup), or to ensure the sender refreshes the
bridge's announce/ratchet **before** every wake send and waits for a
deterministic readiness signal — never a sleep, never a retry, per
DESIGN_PRINCIPLES.

### 10.4 `rfed.propagation.stream` — live-only RFed extension

Canon LXMF propagation is pull-based: clients upload via the propagation
link and retrieve stored traffic via `/get`. RFed adds `rfed.propagation.stream`
as a separate persistent-link destination for live delivery of newly stored
LXMF traffic while any interface is up.

- The destination is `APP_NAME="rfed"`, aspect `"propagation.stream"`.
- Clients open a persistent link to `rfed.propagation.stream` and then send
  `/rfed/propagation/stream/open` over that link.
- The request payload is msgpack `[bin(16 delivery_hash), bin(64 pubkey), bin(64 sig)]`.
- `delivery_hash` must equal the caller's canonical `lxmf.delivery` hash as
  derived from `pubkey`. The server rejects mismatches with `delivery_mismatch`.
- Response is msgpack `[bool, str|nil]` with reasons such as `bad_signature`,
  `bad_delivery_hash`, `bad_pubkey`, `delivery_mismatch`, `feature_disabled`,
  or `no_link`.
- After open succeeds, each live delivery is sent as a link DATA packet whose
  payload is the raw `lxmf_data` blob that would otherwise be returned by `/get`.
  The packet is sent with a receipt and the client MUST prove it (its link
  proof is the delivery proof, RFed SPEC §7).

This stream is live-only. It does not replace `/get`, does not replay backlog,
and does not change OFFER/GET semantics. Anything missed while the stream link is
down must still be recovered through canon propagation storage and `/get`; a
live delivery nobody proves sends the recipient its notify wake so it syncs.
Distro blobs are the exception: they live in the node's distro BlobStore, not
the messagestore, so `/get` never returns them. A distro blob pushed on this
stream and never proved goes to the distro deferred queue, and the device
collects it with `/distro/pull` (RFed SPEC §17.3).

### 10.5 Distro sync proof on the client upload — RFed alteration

RFed accepts a third element on a client's propagation upload:
`[timebase, [lxmf_data, ...], {"rfed.distro.sync": [claim, ...]}]`, with
`claim = [bin16 id, bin64 distro_pubkey, bin64 sig]` (RFed SPEC §17.13).
Canon LXMF reads only `data[0]` and `data[1]` of a packet upload
(`LXMRouter.propagation_packet`) and ignores a Resource whose envelope is not
exactly two elements (`propagation_resource_concluded`), so a client MUST
send the third element only to an RFed (§17.13: the `lxmf.propagation` of the
RFed it registered its distro with). An RFed before §17.13 reads `data[1]`
alone and stores the upload as an ordinary one. RFed reads the element only
from a client's batch; peers never send or forward it. Note: RFed's link
stack proves a client's DATA packet before its stamps are validated
(Reticulum-rust `link.rs`), unlike LXMF, which proves only when every stamp
validates. The departure is tracked, not fixed (James, 2026-10-10); the
messages of a client's batch that RFed drops are logged in one WARNING that
counts them by reason, an invalid stamp or too short to be an LXMF message
(`LXMF_OVERHEAD + STAMP_SIZE` = 144 bytes or fewer, which `validate_pn_stamp`
refuses before the stamp), and names the first four of each by transient id
(`[lxmf.prop] N message(s) from <origin> dropped, after the link proved the
upload: K with an invalid stamp (cost C required): <ids>; S too short to be
an LXMF message …`). A claim naming a dropped message is never verified: the
upload's claims summary counts it as `not checked`, apart from `unmatched`
(RFed SPEC §17.13), so a batch of N such messages with N claims writes three
lines, that WARNING, the summary and the usual `processed` line.

### 10.6 The propagation operations on `rfed.link` — RFed alteration

An RFed node also takes this section's client and peer operations on its
`rfed.link` destination, so a client holds one link to the node instead of
one to `rfed.link` and another to `lxmf.propagation`
([Link.md, LXMF propagation on `rfed.link`](Link.md#lxmf-propagation-on-rfedlink)):
`/propagation/upload` carries the §5.2 upload (and a peer's §6.3 bulk
transfer) as a request, `/propagation/get` is `/get` (§5.3), and
`/propagation/offer` is `/offer` (§6.2). Payloads are the same. What differs:
an upload is answered (`true`, or a one-element array holding an
`LXMPeer.ERROR_*` code) only after its stamps are validated, and an error never
tears the link down. The stamp cost and the per-message limit are also in
`rfed.link`'s announce, appended to the node app_data as
`propagation_stamp_cost` and `propagation_transfer_limit_kb` (RFed SPEC §12),
so a client needs no other announce. A client uses these paths only with a
node that announces protocol version 2 (RFed SPEC §12); an older RFed has
neither the paths nor the fields, and a client keeps its link to
`lxmf.propagation` and reads that announce (§2.2). `lxmf.propagation` keeps
running for canon LXMF clients and propagation nodes. Specified 2026-11-13;
implemented in RFed-rust the same day.

---

## 11. Quick reference — request paths & payloads

| Path                  | Direction       | Payload                                                           | Response                                                                    |
|-----------------------|-----------------|-------------------------------------------------------------------|-----------------------------------------------------------------------------|
| `/get`                | client → PN     | `[want_ids \| None, have_ids \| None, transfer_limit_kb?]`        | List of `lxmf_data` (stamps stripped) **or** list of `transient_id`s (list mode). |
| `/offer`              | peer  → PN      | `[peering_key, [transient_id, ...]]`                              | `False` / `True` / `[transient_id, ...]` / `LXMPeer.ERROR_*`.               |
| `/pn/peer/sync`       | control → PN    | (administrative)                                                  | (administrative)                                                            |
| `/pn/peer/unpeer`     | control → PN    | (administrative)                                                  | (administrative)                                                            |
| `/rfed/propagation/stream/open` | client → `rfed.propagation.stream` | `[delivery_hash, pubkey, sig]`                                           | `[ok, reason_or_nil]`                                                       |
| `/propagation/upload` | client or peer → `rfed.link` (§10.6) | the upload of §5.2 (with §10.5's element to an RFed), or a peer's §6.3 transfer | `true` after every stamp validated and every message stored, else `[ERROR_INVALID_STAMP]` / `[ERROR_INVALID_DATA]` / `[ERROR_NO_ACCESS]`; the link stays up. |
| `/propagation/get`    | client → `rfed.link` (§10.6) | as `/get`                                                         | as `/get`                                                                   |
| `/propagation/offer`  | peer → `rfed.link` (§10.6)   | as `/offer`                                                       | as `/offer`                                                                 |
| (link DATA packet)    | client → PN     | `msgpack([timebase, [lxmf_data, ...]])`; to an RFed also `msgpack([timebase, [lxmf_data, ...], {"rfed.distro.sync": [claim, ...]}])` (§10.5) | RNS proof on success, `msgpack([ERROR_INVALID_STAMP])` then teardown on failure. |
| (link Resource)       | client/peer → PN| `msgpack([timebase, [lxmf_data, ...]])`; to an RFed also `msgpack([timebase, [lxmf_data, ...], {"rfed.distro.sync": [claim, ...]}])` (§10.5) | None (stored after `propagation_resource_concluded`).                       |

| Constant                  | Value | Source                          |
|---------------------------|-------|---------------------------------|
| `APP_NAME`                | `"lxmf"` | `LXMF.LXMF`                  |
| `DESTINATION_LENGTH`      | 16    | `LXMessage`                     |
| `SIGNATURE_LENGTH`        | 64    | `LXMessage`                     |
| `STAMP_SIZE`              | 32    | `LXStamper`                     |
| `WORKBLOCK_EXPAND_ROUNDS_PN` | 1000 | `LXStamper`                  |
| `WORKBLOCK_EXPAND_ROUNDS_PEERING` | 25 | `LXStamper`                |
| `LXMF_OVERHEAD`           | 112   | `LXMessage`                     |

---

## 12. Cross-references

- Canon: [`LXMF-master/LXMF/LXMRouter.py`](../LXMF-master/LXMF/LXMRouter.py),
  [`LXMessage.py`](../LXMF-master/LXMF/LXMessage.py),
  [`LXStamper.py`](../LXMF-master/LXMF/LXStamper.py),
  [`LXMPeer.py`](../LXMF-master/LXMF/LXMPeer.py),
  [`Handlers.py`](../LXMF-master/LXMF/Handlers.py),
  [`LXMF.py`](../LXMF-master/LXMF/LXMF.py).
- RFed deltas: [`Channel.md`](Channel.md), [`Group.md`](Group.md),
  [`Notify.md`](Notify.md).
- Design rules every change MUST satisfy: [`DESIGN_PRINCIPLES.md`](../DESIGN_PRINCIPLES.md).
