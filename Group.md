> **See [DESIGN_PRINCIPLES.md](../DESIGN_PRINCIPLES.md) — must be considered on every reply.**

# Group Chat Protocol

> **Scope**: LXMF extension fields used by Retichat for serverless peer-to-peer group chat.  
> **Status**: Stable — implemented in Retichat-ios, Retichat-android and Retichat-js. [Member statuses and keys](#member-statuses-and-keys-2026-10-06) (decided 2026-10-06) is not yet in the code. [Distro holders](#distro-holders-2026-10-10) (decided 2026-10-10) is not yet in the code.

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
| 9 | 0xA8 | `GROUP_MEMBER_KEYS` | `str`       | One `destination-hash:base64-public-key` entry. Every packet-safe `invite` chunk carries one member key; an `accept` or `leave` carries its sender's own. |
| 10 | —   | `GROUP_STATUSES`   | `array` of `bin` | In `status` only: the members' own `accept`/`leave` messages as the creator received them, each a packed LXMF message. Retichat field only: it has no old top-level field. |
| 11 | —   | `GROUP_POST_ID`    | `str`        | 32-hex-char (16-byte) random id of a post, chosen by its author and the same on every copy of it, relays included. Reactions name a post by it ([Reactions](#reactions-2026-10-17)). Retichat field only. Absent from posts of clients older than 2026-10-17. |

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
- **The switch** has no date (James, 2026-10-12: both forms stay supported
  until he decides to clean that code up). When it comes, the constant
  becomes `true` in every client, and group entries go only into the
  Retichat field. Readers keep accepting `0xA0`–`0xA8` until a later release
  removes them.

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
| `"status"`   | `STATUS`       | Creator → a member who accepted | The other members' statuses, as their own signed messages, in answer to that member's `accept`. See [Member statuses and keys](#member-statuses-and-keys-2026-10-06). |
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

Every `accept` carries its sender's own key (`GROUP_MEMBER_KEYS`, one entry), and the creator answers it with a `status` ([below](#member-statuses-and-keys-2026-10-06)).

### Pending and rejected invite state

Receiving an invite creates a local **pending group record** containing the full
member list. While that record exists, the client processes the group's messages
that reach it (`accept`, `leave`, regular content, `relay_req`, `relay_done`).
Another member's `accept` can arrive before the local user accepts. Until the
user accepts, the privacy filter may drop it (the members pass only from the
user's accept, see [The privacy filter](#the-privacy-filter)), and the creator's
`status` answer to the user's own `accept` brings it back.

Accepting changes the local user's member state to `accepted`. Declining is
leaving (James, 2026-10-02): it sends exactly the `leave` message, and like a
leave it is final (James, 2026-10-01). The client remembers the group as left:
later messages for it are ignored, a later `invite` to it is ignored, and the
user is never offered to rejoin. Deleting a group conversation also leaves the
group (James, 2026-10-05). In a group where the user is listed as their distro
D, a decline, leave or delete on any one of the user's devices is the user's on
all of them: it is final at every member and, through the group sync, on every
device of D (James, 2026-10-10; [Distro holders](#distro-holders-2026-10-10)).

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
Every copy of one post carries the same `GROUP_POST_ID`.

### Reactions (2026-10-17)

A reaction to a post is a message like a post, with no `GROUP_ACTION`, an
empty title and content, and upstream LXMF's `FIELD_REACTION` (`0x40`):

```
fields[0x40] = { 0x00: <the post's GROUP_POST_ID as 16 raw bytes>,
                 0x01: <the reaction, UTF-8, at most 64 bytes; empty = taken back> }
```

Outside a group, `0x00` holds the target's 32-byte LXMF hash. In a group the
copies of a post have different hashes, so it holds the post id. A reaction
is fanned out, relayed and attributed exactly as a post: the reactor is
`GROUP_SENDER` when relayed, otherwise the source, under the same member
rules. A receiver applies it to the post with that id in that group: each
member has at most one reaction per post, a newer one (by LXMF timestamp)
replaces it, and an empty one removes it. It stores no message and raises no
notification. A reaction to a post it does not hold is dropped with a log
line. Posts without a `GROUP_POST_ID` take no reactions. Design and the
older clients' behaviour: REACTIONS-DESIGN.md (workspace root).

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

A recipient whose address is a distro (its announce carries `SF_RFED_DISTRO`,
RFed-rust SPEC.md §17.10) is the exception: no device answers a direct link to
a distro, so the sender submits the propagated copy at once and makes no direct
attempt, as for a direct message to it (James, 2026-10-10; [Distro
holders](#distro-holders-2026-10-10)).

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

A relay request and every relayed copy carry the original's `GROUP_POST_ID`
and `0x40` field, unchanged, when it has them.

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

Recipient removes the leaver from their accepted-member list for that group. The group entry itself is closed only by the leaver: on the leaver's device, and, when the leaver is listed as their distro D, on every device of D, each applying the group sync of the leave as its own leave ([Distro holders](#distro-holders-2026-10-10)).

A `leave` carries its sender's own key, as an `accept` does. It is final: a
later `accept` from the same member is ignored. For a member listed as a distro
D, every device of D signs as D, so a `leave` from any one of them is final for
D, and an `accept` from another of them afterwards is ignored too.

---

## Member statuses and keys (2026-10-06)

Decided by James on 2026-10-06 for the next release of every client; not yet in
the code. Two problems are closed: a member who accepts late never learns of the
`accept`s that the privacy filter dropped before, and an `accept` or `leave` from
a sender whose key the receiver never got cannot be verified, yet a `leave`
counts as final.

### The sender's key

Every `accept` and `leave` (a decline is a `leave`) carries `GROUP_MEMBER_KEYS`
with exactly one entry: the sender's own `destination-hash:base64-public-key`, in
the form an invite chunk uses. It is bound as an invite chunk's is: the key's
derived `lxmf.delivery` destination must equal the entry's hash, and the entry's
hash must be the message's LXMF source.

### Verifying an accept or leave

An `accept` or `leave` is **verified** when its LXMF signature is valid under its
sender's key: one the receiver already holds (from an announce or an invite
chunk), or the one the message carries, once bound. So a receiver that never
heard of the sender can still verify it.

| The message | Counts? |
|---|---|
| Verified | Yes, under the group rules (only about its sender, only from a listed member, a `leave` final). |
| Signature invalid under a held or bound key | No: ignored. |
| Unverifiable: no key held, none carried, or the carried one does not bind | Yes until the switch (no date: James, 2026-10-12); from then on only once it can be verified (James, 2026-10-06). It is what a client from before this change sends to a receiver that never got its key. |

On the phones the router checks the signature at receipt, and a message from an
unknown source arrives unverified (`SOURCE_UNKNOWN`). The receive path in the
app's Rust glue, which still holds the packed message, must then bind the
carried key, remember it, validate the signature with it, and report the result
as it reports any signature.

### The creator's answer: `status`

The creator (the invite's authenticated source) answers every `accept` it
receives that carries its sender's key, so a client from before this change is
never sent an action it does not know. When the creator is a distro D, "the
creator" is each device of D that holds the group: every one of them receives
the `accept` through D and answers it (James, 2026-10-10;
[Distro holders](#distro-holders-2026-10-10)).

- It sends one `status` to that member alone: `GROUP_ID`, `GROUP_ACTION` =
  `"status"`, `GROUP_SENDER` = the creator, and `GROUP_STATUSES`. For every other
  listed member (neither the creator nor the recipient) whose `accept` or `leave`
  the creator holds, `GROUP_STATUSES` holds the newest one exactly as the creator
  received it: the packed LXMF message (destination, source, signature, payload),
  addressed to the creator. A member who has not answered is absent: still invited.
  For a distro creator, "the creator" in that list is D, whichever of its devices
  answers, and each device answers from the copies it holds itself.
- To answer, the creator keeps per group and member the packed copy of the newest
  `accept` or `leave` that counted (verified, or until the switch unverified).
  Each device of a distro creator keeps its own copies, from the `accept`s and
  `leave`s that reach it through D.
- A `status` travels as every group envelope does (direct first, one propagated
  copy as the fallback; at once by propagation to a member that is a distro); one
  too large for a packet goes as a Resource. It is sent once per `accept` received
  and never re-sent; a repeated `accept` is answered again.
- Only the creator answers: when the creator is a distro D, any device of D that
  holds the group answers, so a member may receive one `status` per such device.
  That is harmless: each element is checked on its own ([below](#receiving-a-status)),
  so a repeated element changes nothing. A creator who has left answers nothing,
  and no device of D that has applied D's `leave` answers.

### Receiving a `status`

A `status` counts only from the group's creator (its authenticated source must be
the invite's source) and only in a group the user has accepted. Each element is
checked on its own as if it had arrived directly: it must unpack as an LXMF
message whose source is a listed member, about this `GROUP_ID`, with the action
`accept` or `leave`, and it must be verified as above, with the key it carries or
one the receiver holds. An element that fails is skipped, so the creator cannot
forge anyone's status: it can only pass on what the members signed. An element
that passes counts under the same rules as the message arriving directly, so
order does not matter and a `leave` stays final. Its destination is the creator,
not the receiver: it is the member's own statement to the creator.

### The privacy filter

With the creator's answer covering what a member missed, every client lets a
group's listed members through the privacy filter from the user's `accept` (or
from creating the group), not from the invite's arrival. The phones let them
through at the invite's arrival until this change, so that earlier `accept`s were
not lost. Members pass by association: they are never added as contacts (James,
2026-10-02).

### Mixed versions

- A client from before this change sends `accept` and `leave` without a key and
  never answers with a `status`. Its messages count unverified until the switch.
- Until the switch the sender's key travels in the old top-level field `0xA8` on
  an `accept`/`leave`, as every group entry does. Released builds read
  `GROUP_MEMBER_KEYS` only in an `invite` (checked 2026-10-06: Android and iOS
  `handleGroupInvite`, the web's `invite` case), so they ignore it there.
- The web holds an unverifiable `accept`/`leave` until its sender's key arrives
  (`_holdGroupStatusChange`). Until the switch it counts it instead, as the
  phones do; from the switch it holds it again, and it counts once verified.
- `GROUP_STATUSES` exists only as key 10 of the Retichat field, which released
  readers skip (unknown keys inside `0xD1` are ignored).

---

## Stranger-filter rule

With the privacy filter on, an `invite` counts only from an allowlisted inviter
and is otherwise ignored; with it off, the user is shown the invite and decides
(the web's filter is off by default, the phones' on). Membership is the creator's
list, fixed: nothing ever adds a member. `accept` and `leave` count only from a
listed member and only about that member; a `relay_req` only from an accepted
member, in a group the user joined (James, 2026-10-01). From
the user's `accept` the members pass the filter by association (see
[The privacy filter](#the-privacy-filter)). The rule is the same for a message
that reaches the user through their distro D: an `invite` to D counts only from
an inviter allowlisted on the receiving device, and the packet's own source
decides every other rule ([Distro holders](#distro-holders-2026-10-10)).

Two rules apply to every group message on every path (2026-10-10, with
[Distro holders](#distro-holders-2026-10-10)):
- A message whose LXMF signature is invalid is dropped, whatever its action. A
  regular message whose sender's key is not held (unverified, source unknown)
  keeps the rule above.
- A message that names one of the user's own addresses as its `GROUP_SENDER`
  while its packet source is not one of them is dropped. It is never shown as
  the user's own.

---

## Distro holders (2026-10-10)

Decided by James on 2026-10-10; not yet in the code. A user who holds a distro
identity D (RFed-rust SPEC.md §17) is known to others as D: direct messages go
out as D and the user's address shows D, so the groups other people make with
the user list D. This section says how such a user takes part in groups. The
wire is unchanged: to every other member, D is an ordinary member address. The
full contract for the user's own devices is RFed-rust SPEC.md §17.14; the design,
with every client's changes, is [GROUPS-DISTRO-DESIGN.md](../GROUPS-DISTRO-DESIGN.md).

### Which address the user is

The user acts in each group as the address the creator's fixed list names
(membership is fixed, so it cannot be anything else):

| The list names | The user acts as |
|---|---|
| D (the distro the device holds now) | D, on every device of D |
| the device, not D | the device, on that device only, as before |
| both the device and D | D for a group admitted after this section; the device for a group the device already held before it (nothing is migrated). The other entry is the user too |
| neither | nobody: the invite is not for this user and is ignored |

- A group created on a device that holds D is created as D: the creator's own
  list entry is D, the recorded creator is D, and the invite chunks are signed
  by D, with D's own key in D's chunk.
- Groups that already list a device address stay on that device, including
  one that lists D as well. Nothing is migrated.
- Whether the user has joined is read from the entry the user acts as, never
  from any other entry of the user's.
- Nothing is ever sent from the device address, or as another distro, instead
  of D. While the app is starting and D is not usable yet, a post waits as a
  direct message waits at start-up (sent when the start finishes, failed if D
  cannot sign it then), and the membership actions are not offered until the
  start finishes; nothing is shown about it (James, 2026-10-11).
- A device that no longer holds the D a group lists cannot act in that group:
  it shows that the group uses that distro address, which is no longer on
  this device, and offers only to delete the group from that device alone,
  which sends nothing (RFed-rust SPEC.md §17.14; GROUPS-DISTRO-DESIGN.md §8.7
  has the text).

### Sending as D

In a group where the user is D, every envelope (`invite`, `accept`, `leave`,
regular messages, `status`) goes out with LXMF source D, signed by D's key, with
`GROUP_SENDER` = D; an `accept` or `leave` carries `D:base64(D's public key)` as
its sender's key, which binds on every receiver because D's key produces D. The
display name in key 0 of `0xD1` is decided under D (LXMF-rust/DISPLAY_NAMES.md
§4.1). An envelope to a member that is a distro goes by propagation at once.

### Who is "me"

In a group whose list names D (the distro the device holds, or the one the
group was joined as), the user's own addresses are D, the device, and the
device addresses of the user's other devices that this device knows. None of
them is ever sent to, allowlisted or shown as another member; the user's own
`invite` handling adds the user only when the list names them. In a group that
lists only device addresses, only the device is "me", as before.

Whether a message is the user's own is decided by its packet source, never by
`GROUP_SENDER` alone:

- A group message that names one of the user's own addresses as its sender
  while its packet source is not one of them is never the user's own. It is
  dropped, on every path and in every group. Otherwise any member could make a
  post appear as the user's on every device.
- One whose packet source is D is the user's own echo, and is dropped.
- One whose packet source is another of the user's devices, validly signed, is
  that device acting as its own listed entry (a device from before this
  section). Its post shows as the user's own.
- The user's own posts otherwise appear on a device only from that device's
  own send or from the group sync.

### Messages that reach the user through D

Every device of D receives what is sent to D through RFed's distro fan-out. A
message there that carries group entries is a group message, handled exactly as
one that reached the device directly: the same [stranger-filter
rule](#stranger-filter-rule) on the packet's own source (an `invite` only from
an inviter allowlisted on that device, with the filter on), the same group rules,
deduplicated by its LXMF message hash. It is never shown as a direct message,
never makes a visible or allowlisted contact and never posts a direct-message
notification. Its sender gets only the hidden row a group message on the direct
path makes, which holds the sender's display name.

On every path, a group message whose signature is invalid is dropped. It is not
shown as the member it claims to come from.

A message for a group the device has not joined yet waits until the group is
joined there, but only when not being joined is the only reason the rules would
drop it. It must be signed validly (proven, when the device does not hold the
group at all), from a listed member when the group is pending there, and not
from one of the user's own addresses. The device never keeps traffic for a group
whose invite its own privacy filter dropped. The waiting messages are bounded
by count and size, per group and per sender, and are never counted as seen
until they are applied.

### The user's own actions reach the user's other devices

Group sends never go to oneself, so the user's other devices would never learn
what the user did on one of them. The device that acts therefore sends its own
devices a group sync (RFed-rust SPEC.md §17.14, `rfed.distro.group`), signed as
D: when the user creates a group, accepts an invite, declines, leaves or deletes
a group, and for each post, a copy of its text (attachments are not copied). A
device accepts a sync only when its source is D and its signature is valid under
D's key.

- A decline, leave or delete on one device is final for the user: no later
  accept, from any device, reopens it, and no device offers to rejoin. Each
  device that receives the sync closes the group as its own leave would, which
  removes the conversation there, as a leave removes it on the device that
  acts. The confirmation the user sees says so ("on all your devices").
- An accept on one device makes the group joined on all of them, including a
  device that had not received the invite. The members then pass that
  device's privacy filter, as an accept or a create on it would let them pass.
- A group created on one device is held on all of them, with D as its creator,
  and its members pass each device's privacy filter.
- The user's own sync outranks anyone else's invite for the same group id. A
  device holding a pending invite for that id from someone else, which a
  co-member can send, discards it without sending anything and takes the group
  from the sync. Only an accept whose group matches the pending invite joins
  that invite.
- The user's posts from one device show on the others as the user's own, once
  the post has been sent.
- The user's reactions (2026-10-17) reach the other devices the same way, as
  a `react` sync naming the post id; a post's sync carries its post id, so
  the other devices can match reactions to the user's own posts.
- Every sync also lists the groups D left most recently. A device that missed
  a leave sync (it was offline longer than RFed keeps messages, or its queue
  at RFed overflowed, which anyone who can send to D can cause) closes those
  groups when the next sync arrives. A device that missed a create or accept
  sync, and gets no later message about that group, does not learn it.

### Which device answers an `accept`

When the creator is D, each device of D that holds the group answers each
`accept` it receives that carries its sender's key ([The creator's
answer](#the-creators-answer-status)).

### Relays

A `relay_req` that reaches the user through D is not acted on by any of the
user's devices: every one of them would relay, and the relayed message would
arrive once per device. No Retichat client sends `relay_req` (2026-10-10).

### Mixed versions

- A device of the user from before this section ignores the group sync and acts
  in groups as its device address, which a group that lists D does not count.
  It files every group message that reaches it through D as a direct message.
  Once any updated device of the user accepts or creates a group as D, D is an
  accepted member, so members send their posts to D and the creator answers D
  with a `status`. On a device from before this section, each member's post
  then shows as a readable direct message in the poster's 1:1 chat, with a
  notification, and a reply typed there goes to the poster alone. Other group
  messages show as a placeholder or a blank direct message, as invites did
  before. The user should update every device before using groups as D.
- Another user's client sees D as an ordinary listed member. One that never
  heard D's announce reaches D by propagation after its direct attempt fails.
- A contact who allowlisted only the user's device address ignores invites from
  D, as it ignores the user's direct messages from D.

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
