> **See [DESIGN_PRINCIPLES.md](../DESIGN_PRINCIPLES.md) — must be considered on every reply.**

# Group Chat Protocol

> **Scope**: LXMF extension fields used by Retichat for serverless peer-to-peer group chat.  
> **Status**: Stable — implemented in Retichat-ios and Retichat-android.

---

## Overview

Retichat groups are **serverless, creator-bootstrapped** chat rooms.  
The creator distributes the initial member list and every member fans out their own messages independently.  
There is no persistent "group owner" after creation — any member can act as a relay for any other.

Wire format is plain LXMF (direct delivery). The group entries travel as keys 1–9 of the **Retichat field** `0xD1`, a msgpack map inside the standard LXMF fields map, or, during the transition below, as the old top-level fields `0xA0`–`0xA8`.

---

## Field Keys

Retichat owns one LXMF field number, `0xD1` (`FIELD_RETICHAT`). Its value is a
msgpack **map** whose keys are small non-negative integers (one byte each on the
wire). Key 0 is the sender's display name (LXMF-rust/DISPLAY_NAMES.md §2.1);
keys 1–9 are the group entries. Each entry keeps exactly the type it had as a
top-level field, so the group logic is the same in both forms. The full key
table and transition rule are DISPLAY_NAMES.md §10.

| Key in `0xD1` | Old field | Name               | Type         | Description |
|---|------|--------------------|--------------|-------------|
| 1 | 0xA0 | `GROUP_ID`         | `str`        | 32-hex-char (16-byte) random group identifier. Doubles as the channel hash for RFed delivery (see Channel.md). |
| 2 | 0xA1 | `GROUP_MEMBERS`    | `str`        | Comma-separated list of ALL member destination hashes (32 hex chars each). Present in `invite` only. |
| 3 | 0xA2 | `GROUP_NAME`       | `str`        | Human-readable group name. |
| 4 | 0xA3 | `GROUP_ACTION`     | `str`        | Control verb — see [Actions](#actions). Absent on regular messages. |
| 5 | 0xA4 | `GROUP_SENDER`     | `str`        | 32-hex original sender hash. May differ from the LXMF source hash when a message is relayed. |
| 6 | 0xA5 | `GROUP_RELAY_SEEN` | `str`        | Comma-separated hashes that have **already received** this relay hop. Sent by relayer to next relayer to avoid re-delivery. |
| 7 | 0xA6 | `GROUP_RELAY_FOR`  | `str`        | Hash of the member that **requested** the relay. Set by the relay requester and preserved through the relay chain. |
| 8 | 0xA7 | `GROUP_RELAY_DONE` | `bool`       | Relay-complete confirmation signal. Set to `true` (msgpack `0xc3`) by relayer in the reply to requester. |
| 9 | 0xA8 | `GROUP_MEMBER_KEYS` | `str`       | One `destination-hash:base64-public-key` entry. Every packet-safe `invite` chunk carries one member key. |

The names below (`GROUP_ID`, `GROUP_ACTION`, ...) mean the entry, whichever
form carries it.

### Transition from `0xA0`–`0xA8`

Groups used to send the nine entries as top-level LXMF fields `0xA0`–`0xA8`.
Field numbers above `0x7F` cost two bytes each in msgpack, while keys 0–127
inside a map cost one, so the Retichat field is no larger from three entries
up, and Retichat keeps one field number instead of ten.

- **Readers (every current build):** take each entry from the Retichat field
  when present there with the right type, otherwise from its old top-level
  field when that has the right type, otherwise the entry is absent. The rule
  applies entry by entry, so one message may mix the forms; where both carry an
  entry, the map wins (even an empty string or `false`). A `0xD1` that is not a
  map is ignored whole, and unknown keys inside it are ignored.
- **Senders, until the switch:** keep writing `0xA0`–`0xA8`, because released
  builds read only those. One constant per client selects the form:
  `GROUP_ENTRIES_IN_RETICHAT_FIELD = false` (Rust, Kotlin, JS;
  `groupEntriesInRetichatField` in Swift). Both send forms are implemented and
  tested.
- **The switch, around 2026-10-26** (with the proof re-enable), once most
  devices run a build that reads both: the constant becomes `true` in every
  client, and group entries go only into the Retichat field. Readers keep
  accepting `0xA0`–`0xA8` until a later release removes them.

Shared test vectors for both forms: `LXMF-rust/tests/retichat_field_vectors.json`.

---

## Actions

`GROUP_ACTION` (key 4 of `0xD1`, formerly `0xA3`) carries one of the following string values:

| Value        | Constant       | Direction            | Description |
|--------------|----------------|----------------------|-------------|
| `"invite"`   | `INVITE`       | Creator → all others | Contains `GROUP_MEMBERS` with full participant list. |
| `"accept"`   | `ACCEPT`       | Acceptor → all members | Recipient acknowledges the invite and adds all listed members. |
| `"leave"`    | `LEAVE`        | Leaver → accepted members | Member is voluntarily leaving. Receivers remove them. |
| `"relay_req"`| `RELAY_REQUEST`| Sender → chosen relayer  | Requests `relayer` to forward the message to remaining members. |
| `"relay_done"`| `RELAY_DONE`  | Relayer → requester  | Acknowledges relay completion. Also sets `GROUP_RELAY_DONE = true`. |
| *(absent)*   | —              | Any → members        | Regular group message — fan-out to accepted members. |

---

## Flows

### CREATE

```
creator                 member A              member B
   │──── LXMF (invite) ──────►│                 │
   │      GROUP_ID             │                 │
   │      GROUP_NAME           │                 │
   │      GROUP_MEMBERS: [A,B] │                 │
   │      GROUP_ACTION: invite │                 │
   │      GROUP_SENDER: creator│                 │
   │                           │                 │
   │──── LXMF (invite) ────────┼────────────────►│
   │                           │                 │
```

`GROUP_ID` is a random 32-hex string generated by the creator at group creation time.  
`GROUP_MEMBERS` includes the creator.
The invitation is a packet-safe sequence of `invite` envelopes. Every envelope
repeats `GROUP_ID`, `GROUP_MEMBERS`, `GROUP_NAME`, and `GROUP_SENDER`, and carries
one member's `GROUP_MEMBER_KEYS` entry. There is exactly one chunk for every hash
in `GROUP_MEMBERS`, emitted in sorted hash order. Chunks are independently
recognizable and may arrive in any order. A receiver MUST derive each key's
`lxmf.delivery` destination and ignore entries whose derived hash does not equal
the claimed hash. Valid entries are remembered before any accept or message
fanout, allowing propagation to members that have not announced to the receiver.

The authenticated LXMF source of an `invite` is **implicitly accepted** by every
recipient. Sending the invite is the creator's acceptance signal; the creator
does not send a redundant `accept` packet. Recipients therefore store the
invite source as `accepted` and all other listed members as `invited` until
their individual `accept` packets arrive. `GROUP_SENDER` does not override this
rule—the implicit acceptance is bound to the authenticated LXMF source hash.

---

### ACCEPT

```
member A               creator              member B
   │──── LXMF (accept) ──►│                  │
   │      GROUP_ACTION: accept                │
   │      GROUP_SENDER: A  │                  │
   │                       │                  │
   │──── LXMF (accept) ────┼─────────────────►│
   │                       │                  │
```

Each accepting member sends an `accept` to **every** member in `GROUP_MEMBERS` (not just the creator). Senders track which members have accepted; messages are only fanned out to accepted members.

### Pending and rejected invite state

Receiving an invite creates a local **pending group record** containing the full
member list. While that record exists, the client MUST process all messages for
the group, including `accept`, `leave`, regular content, `relay_req`, and
`relay_done`. In particular, another member's `accept` can arrive before the
local user accepts; dropping it would leave the local membership view incomplete.

Accepting changes the local user's member state to `accepted` but is not what
makes the group recognizable. Rejecting/declining deletes the local group record.
After deletion, subsequent non-`invite` messages for that group are unknown and
MUST be ignored. A later fresh `invite` is evaluated again under the stranger
filter rule.

---

### MESSAGE (fanout)

```
member A              member B               member C
   │──── LXMF ──────────►│                    │
   │  GROUP_ID            │                    │
   │  GROUP_SENDER: A     │                    │
   │                      │                    │
   │──── LXMF ────────────┼───────────────────►│
   │                      │                    │
```

No `GROUP_ACTION` field. Each member fans out to all members from whom they have received an `accept`.

### Direct-to-propagated fallback

Every group envelope, including `invite`, `accept`, `leave`, relay control, and
regular content, is sent directly to each recipient first. If direct delivery
reaches the AppLinks Timer P state (`PROP_FALLBACK_REQUESTED`) before proof, the
sender MUST submit exactly one propagated copy for that recipient. The direct
send remains in flight; propagation is a parallel fallback, not a retry.

The propagated copy MUST preserve the original destination, source, timestamp,
title, content, fields, and attachments. Consequently it has the same canonical
LXMF message hash as the direct copy, allowing receivers to deduplicate either
arrival order. A direct proof received before Timer P suppresses the fallback.

If direct delivery later reaches its terminal failure state, the sender may
escalate to a relay request according to the flow below.

---

### RELAY REQUEST

```
sender A              relayer B              target C
   │──── LXMF ──────────►│                    │
   │  GROUP_ACTION: relay_req                  │
   │  GROUP_RELAY_FOR: A  │                    │
   │  GROUP_RELAY_SEEN: [A, ...]               │
   │  content: <original> │                    │
   │                      │──── LXMF ─────────►│
   │                      │  GROUP_SENDER: A   │
   │                      │  GROUP_RELAY_FOR: A│
   │                      │  GROUP_RELAY_SEEN: [A, B, ...]
   │                      │                    │
   │◄─── LXMF ────────────│                    │
   │  GROUP_ACTION: relay_done                 │
   │  GROUP_RELAY_DONE: true                   │
```

`GROUP_RELAY_SEEN` accumulates to prevent duplicate delivery as the relay chain grows. Each relayer adds its own hash and the hashes of new targets before forwarding to a sub-relayer.

A relayer that itself cannot reach a target may recursively issue a `relay_req` to a third member, passing `GROUP_RELAY_SEEN` to skip already-covered members.

---

### LEAVE

```
member A              other members (accepted)
   │──── LXMF (leave) ──►│
   │  GROUP_ACTION: leave │
   │  GROUP_SENDER: A     │
```

Recipient removes the leaver from their accepted-member list for that group. The group entry itself is only removed locally on the leaver's device.

---

## Stranger-filter rule

Incoming invites from unknown senders (no prior contact) are **silently dropped** by default. The user must have an existing contact record for the inviter, or the invite UI must present an "Accept/Decline" prompt with a trust indicator.

---

## Delivery state tracking

For each group message the sender maintains a per-recipient delivery state:

| State     | Meaning |
|-----------|---------|
| `pending` | Direct send issued, polling for confirmation |
| `sent`    | Native `messageSend` returned success (routed) |
| `delivered` | LXMF proof-of-delivery received |
| `relayed` | Handed off to a relayer |
| `failed`  | All attempts exhausted |

The `DeliveryTrackingEntity` table stores one row per `(message_id, recipient_hash)`.

---

## Wire example (msgpack hex, invite message)

LXMF fields map for one invite chunk to two members, in the form senders use until
the switch (old top-level fields; field numbers above `0x7F` are `cc XX`):

```
86                            -- fixmap, 6 entries
  cc a0 d9 20 65 34 ...       -- field 0xA0 = "e4..." (GROUP_ID, 32-hex str8)
  cc a1 a3 61 2c 62           -- field 0xA1 = "a,b" (GROUP_MEMBERS csv)
  cc a2 a5 48 65 6c 6c 6f     -- field 0xA2 = "Hello" (GROUP_NAME)
  cc a3 a6 69 6e 76 69 74 65  -- field 0xA3 = "invite" (GROUP_ACTION)
  cc a4 d9 20 ...             -- field 0xA4 = "..." (GROUP_SENDER, 32-hex str8)
  cc a8 d9 ...                -- field 0xA8 = "<hash>:<base64 key>" (GROUP_MEMBER_KEYS)
```

The same invite after the switch, with the router's display name (key 0) merged
in:

```
81                            -- fixmap, 1 entry
  cc d1                       -- field 0xD1 (Retichat field)
  87                          -- fixmap, 7 entries, keys ascending
    00 c4 05 41 6c 69 63 65   -- key 0 = b"Alice" (display name, bin)
    01 d9 20 65 34 ...        -- key 1 = "e4..." (GROUP_ID)
    02 a3 61 2c 62            -- key 2 = "a,b" (GROUP_MEMBERS)
    03 a5 48 65 6c 6c 6f      -- key 3 = "Hello" (GROUP_NAME)
    04 a6 69 6e 76 69 74 65   -- key 4 = "invite" (GROUP_ACTION)
    05 d9 20 ...              -- key 5 = "..." (GROUP_SENDER)
    09 d9 ...                 -- key 9 = "<hash>:<base64 key>" (GROUP_MEMBER_KEYS)
```

Before the switch the router appends a `0xD1` holding only the name after the
app's old group fields: `87 cc a0 … cc a8 … cc d1 81 00 c4 05 41 6c 69 63 65`.
The name is present only when the sender's name ledger decides to include it
(DISPLAY_NAMES.md §4.1).
