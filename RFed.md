# RFed: what a node, a device and a push bridge say to each other

> **See [DESIGN_PRINCIPLES.md](../DESIGN_PRINCIPLES.md) — must be considered on every reply.**

**Draft standard for the new-version node, 2026-11-19, revised the same day to James's answers. Nothing here is built yet.**

This one file is the whole protocol of the new-version RFed node, after the
simplifications James decided on 2026-11-19
(`../RFED-SIMPLIFICATION-2026-11-19.md`). The other files in this folder
(`Link.md`, `Channel.md`, `Notify.md`, `LXMFProp.md`, `Group.md`) and
RFed-rust's `SPEC.md` stay as the record of the old-version node. "Today"
below means that node (RFed-rust main, e20c938).

James answered the first draft's ten decisions on 2026-11-19, and
Appendix B records them. A rule marked "(→ Open n)" is written as
recommended and still waits for his answer there.

| | Today | This standard |
|---|---|---|
| RFed addresses of a node | 16, beside LXMF's | 1, beside LXMF's |
| RFed addresses of a device | 2 | 1 |
| Addresses of a push bridge | 4 (Apple), 3 (Google) | 1 |
| Requests to a node | 21 on the link, 16 more on the old addresses | 16 |
| Pushes from a node to a connected device | 4 names | 2 |
| Other ways a node hands a device an item | 3 | none |
| Ways to say who you are | 2 | 1 |

## 1. Scope

RFed is an extension of an LXMF propagation node. It adds:

- **Channels.** Anyone who knows a channel can post to it and read it. A
  channel has only peers.
- **Distros.** One LXMF address shared by all of a user's devices. A Distro
  has an owner: the owner's devices hold its key, and others send to it.
- **Wakes** (Notify). One packet that tells a device holding no link to
  come and fetch.
- **Backup.** A second node that takes over while a device's home node is
  not heard.

Three parties speak: a **device** (one installed app with its own Reticulum
identity; the `lxmf.delivery` address of that identity is its Device
Address), a **node**, and a **push bridge** (which turns a wake into an
Apple or Google push).

A node never reads content. Posts and messages are encrypted by the
devices, and the node holds no key to them.

Outside this standard:

- Reticulum and LXMF themselves. RFed uses both as they are and changes
  neither.
- Rules between clients, which a node never reads: how a channel's hash and
  keys come from its name, what a post or a Distro Sync message contains,
  the Distro List and Distro Devices, groups, offline use of a Distro,
  identity transfer, display names. They belong in documents of their own.
- Implementation records: log lines, file layouts, tests, which commit
  implements which rule.

### Conventions

- Every payload is one msgpack value. Bytes are always msgpack `bin`, never
  hex text and never a packed value inside a `bin`
  (CHECK_THESE_THINGS_FIRST §11). `bin(16)` is a `bin` of 16 bytes. §11 has
  the one exception, and it goes with the old-version nodes.
- An address is a 16-byte Reticulum destination hash. A public key is the
  64-byte Reticulum public key. "Hash" with no other word is SHA-256, 32
  bytes.
- Nothing is sent again on a timer. A request is sent once; if it fails,
  the next attempt comes with the next event (the app starts, a wake
  arrives, the user acts). A wake is sent once.

## 2. Addresses

| Who | Address | Reached by | Announced |
|---|---|---|---|
| Node | `rfed.link`, under the node's identity | links | at start, then every 6 hours |
| Node | `lxmf.propagation`, as stock LXMF has it | as LXMF | as LXMF |
| Device | `rfed.notify`, under the device's alias (§6.2) | single packets | only by a device on a low data rate connection (§6.5) |
| Push bridge | `rfed.push`, under the bridge's identity | single packets, and links | at start, then every 6 hours |

A node has one RFed address, for links: "heavy link for heavy use". A
device has one RFed address, for wakes: "light weight notify for light
weight use". A device has no inbox and no other RFed address. During the
transition a node also keeps `rfed.node` (§11).

The app_data of a node's link announce is a msgpack array:

    [ bin name, bool backup, uint version ]

`name` is the node's display name in UTF-8. `backup` says whether the node
takes backup registrations (§7). `version` is 3. It stays third, where
old-version nodes have theirs (1 or 2), so that one look tells the two
apart: a device or node of this standard uses only nodes that announce 3.

## 3. The link

Everything a device asks of a node, and everything a node sends a device
that is connected, travels on one Reticulum link from the device to the
node's `rfed.link`.

### 3.1 Opening it

    device                                      node
      | -- link request ------------------------> |
      | <---------------------------- link proof  |
      | -- identify (Reticulum's own) ----------> |
      | -- /hello ------------------------------> |
      | <-------------------------------- answer  |

1. The device identifies with Reticulum's link identify, using the identity
   its Device Address is made from, and then sends `/hello`. It sends
   nothing else until the hello is answered.
2. A node answers any device request on a link whose caller it does not
   know with `[false, "no_identity"]`, at once. It never handles such a
   request as anonymous and never stays silent.
3. A device that is answered `no_identity` closes the link. That attempt
   has failed.
4. A node handles the packets of one link in the order they arrive.
5. Until its hello has been answered `true`, a device is refused everything
   else with `[false, "no_hello"]`.

**What proves the caller.** Reticulum's identify carries the device's
public key and a signature, made with the device's private key, over this
link's id followed by that key. Reticulum checks the signature, and only
then does the node know a caller on the link. The proof is good for this
link alone: the link's id is part of what is signed, and the packet is
encrypted with keys that only the two ends of this link hold. So a request
on an identified link comes from the device that proved itself on it. A
node takes the caller from nothing else: no payload names the caller, and
every new link starts with none.

The link's identity serves every request: no payload carries the caller's
key or a signature by it. The one signature left proves a second key
(§5.1).

A device may keep the link open to get deliveries as they arrive (§3.4),
or close it when it has what it came for. A device on a low data rate
connection (§6.5) closes it.

### 3.2 The hello

`/hello` data: `nil` for a home registration, or `bin(16)`, the link
address of the device's home node, for a backup registration (§7.1).

The node:

1. records the device's registration here as a home registration, or as a
   backup registration for the node named (the last hello decides);
2. makes this link the device's link at this node: live deliveries go to it
   from now on, and an earlier link of the same device is closed;
3. renews everything the device has registered here (§10);
4. answers. It starts no delivery: the device pulls what the answer lists.

The answer, by position:

    [ true,
      uint | nil,                         1  stamp cost of a channel post, for this device (nil: none asked)
      uint | nil,                         2  stamp cost of an LXMF upload (nil: none asked)
      uint,                               3  largest LXMF message taken, in kB of 1000 bytes
      [ [bin(16), bool], ... ],           4  the device's channels here, each with its wake flag
      [ [bin(16), bool], ... ],           5  its Distro Addresses here, each with "the node holds this Distro's announce"
      [ [bin(16), bin(16) | nil], ... ],  6  its relays: wake address, and the bridge it goes through
      [ [bin(16), uint], ... ],           7  waiting: a channel hash or Distro Address, and how many items are queued for the device
      uint ]                              8  LXMF messages held for its Device Address

Position 1 is the cost of the device's tier (§10). Positions 2 and 3 are
the values the node's LXMF propagation announces.

Refusals: `no_identity`; `is_distro` (the caller's own LXMF address is a
Distro Address registered here); `no_backup` and `home_unknown` (§7.1);
`invalid`.

The device compares lists 4 to 6 with its own and sends only the
differences: a subscription the node has lost, a row the device no longer
wants. It pulls each entry of list 7, and fetches from LXMF when 8 is not
zero. Nothing else is said at a start.

### 3.3 Requests

A request is a Reticulum link request: a path, and one msgpack value as
data (`nil` when there is nothing to say). One too large for a packet
travels as a Resource, as Reticulum does by itself. Every answer to a
device is an array that starts with a bool: `[true, ...]`, or `[false,
reason]` with the reason as a str. Any request can also be refused with
`no_identity`, `no_hello`, `invalid` (the data is not what this standard
describes) or `failed` (the node could not store what it was given).

From a device to the node:

| Path | Data | Answer when accepted | Other refusals | § |
|---|---|---|---|---|
| `/hello` | `nil`, or `bin(16)` home node | see §3.2 | `is_distro`, `no_backup`, `home_unknown` | 3.2 |
| `/channel/subscribe` | `[bin(16) channel, bool wake]` | `[true]` | `not_allowed`, `is_distro` | 4.1 |
| `/channel/unsubscribe` | `bin(16)` channel | `[true]` | | 4.1 |
| `/channel/publish` | `[bin(16) channel, bin post, bin(32) stamp or nil]` | `[true]` | `stamp_invalid`, `too_large`, `is_distro` | 4.2 |
| `/channel/pull` | `bin(16)` channel | `[true, [bin post, ...], bool more]` | `not_subscribed` | 4.4 |
| `/distro/register` | `[bin(64) Distro public key, bin(64) signature]` | `[true]` | `bad_signature` | 5.1 |
| `/distro/unregister` | `bin(16)` Distro Address | `[true]` | | 5.1 |
| `/distro/announce` | `[bin announce, bool ratchet]` | `[true]` | `not_registered`, `bad_signature` | 5.2 |
| `/distro/pull` | `nil` | `[true, [bin message, ...], bool more]` | | 5.4 |
| `/distro/sync` | `bin` message | `[true]` | `not_registered`, `too_large` | 5.5 |
| `/notify/register` | `[bin(64) alias public key, bin(16) bridge or nil]` | `[true]` | `not_allowed`, `too_many` | 6.2 |
| `/notify/unregister` | `[bin(16) wake address, bin(16) bridge or nil]` | `[true]` | | 6.2 |
| `/propagation/upload` | LXMF's upload, `[float timebase, [bin message]]` | `[true]` | `stamp_invalid`, `too_large` | 8 |
| `/propagation/get` | as LXMF's `/get` | as LXMF's `/get` | as LXMF | 8 |

From the node to a device, on the device's link (§3.4):

| Path | Data | Answer |
|---|---|---|
| `/channel/delivery` | `[bin(16) channel, bin post]` | `[true]` |
| `/lxmf/delivery` | `bin`: one LXMF message, for the Device Address or for a Distro the device is registered under | `[true]` |

From one node to another: `/node/offer` and `/node/get`. They need no
identity and no hello; §9.2 has their forms.

### 3.4 Live delivery and its proof

A device holds its link at a node from its hello until Reticulum reports
that link closed. To a device that holds its link the node sends each new
item as a request on that link. There is no sign-up per channel and no
filter.

The device's `[true]` is the proof of delivery. Anything else (`[false,
...]`, no answer within Reticulum's own request timeout, the link closing
first) means the item was not delivered, and the node goes on as if the
device held no link (§4.3, §5.3, §8). A push is never sent a second time
on the link.

An item can reach a device twice: pushed and then pulled, or from its home
node and from its backup node. A device knows an item by its hash, the one
a wake names (§6.3).

### 3.5 Pulling what is queued

What could not be delivered live waits in the node's queue under the device
(§10). `/channel/pull` and `/distro/pull` take it, oldest first, in pages
of at most 25 items (§10) and 1,048,511 bytes. `more` is true when something is
left for the same pull.

A page that holds anything is sent as a Reticulum Resource whatever its
size, and the node takes those items off the queue when the Resource is
proven. If it is not proven they stay queued, at the front. An empty page
is an ordinary answer.

## 4. Channels

A node knows a channel as a 16-byte hash and nothing more. It stores posts
under that hash, hands them to the devices subscribed to it, and shares
them with other nodes (§9).

### 4.1 Subscribing

`/channel/subscribe` `[channel, wake]` makes the caller a subscriber of the
channel at this node, or changes its wake flag. `wake` true means: wake me
for a post I could not be given live (§6.1). The node refuses with
`not_allowed` when its settings take no subscriptions from the caller's
tier (§10), and with `is_distro` when the hash is a Distro Address
registered at it.

`/channel/unsubscribe` `channel` ends the subscription and drops what is
queued for the caller under that channel. It answers `[true]` also when
there was nothing to end.

The node keeps a subscription; it is not sent again at a start. It ends 30
days after the device's last hello at the node (§10).

### 4.2 Posting

`/channel/publish` `[channel, post, stamp]`. The caller need not be
subscribed. When the node asks a stamp cost (hello, position 1), `stamp` is
an LXMF stamp for the post, made and checked with LXMF's own stamper:

    material  = channel (16 bytes) followed by post
    workblock = LXStamper.stamp_workblock(SHA-256(material), expand_rounds = 16)
    valid when  LXStamper.stamp_value(workblock, stamp) >= cost - flexibility

`cost` and `flexibility` are those of the caller's tier (§10). When the
node asks the caller no cost, `stamp` is `nil`, and one sent anyway is
ignored. The node refuses a bad or missing stamp with `stamp_invalid`, a
post of more than 1,000,000 bytes with `too_large`, and a hash that is a
Distro Address registered at it with `is_distro`.

The node stores an accepted post without its stamp under a new random
16-byte id, answers `[true]`, and fans it out.

### 4.3 Channel Fanout

For each device subscribed to the channel at this node, the poster's own
device included:

    if the device holds its link here:
        push /channel/delivery; done when it answers [true]
    otherwise, or when the push is not confirmed:
        queue the post for the device under the channel
        if its subscription has the wake flag: wake it (§6)

A device with a backup registration here is handled as §7.2 says. A post
that arrives from another node (§9) is fanned out the same way; its stamp
was checked where it was posted.

### 4.4 Pulling

`/channel/pull` `channel` answers the caller's queued posts of that channel
(§3.5), or `not_subscribed`.

## 5. Distros

A Distro is an LXMF identity that a user's devices share. Its
`lxmf.delivery` address is the Distro Address. Others send it ordinary LXMF
messages through propagation; no device answers at that address itself.
The node hands each message to every device registered under the Distro. A
Distro's identity is never used as a device's.

Channels and Distros are separate systems. At a node a hash is one or the
other, never both: a Distro Address registered at a node cannot be
subscribed to or posted under (§4), and what arrives for it goes to the
Distro Fanout only.

### 5.1 Registering a device

`/distro/register` `[Distro public key, signature]` registers the caller
under the Distro. `signature` is the Distro identity's signature over the
caller's own 64-byte public key: it proves that a holder of the Distro's
key wants this device in. The node checks it against the public key of the
link's identity and refuses with `bad_signature`. This is the only
signature in any payload.

`/distro/unregister` `Distro Address` removes the caller from the Distro at
this node and drops what is queued for it under that Distro. A device
removes only itself.

A registration ends one year after the device's last hello at the node
(§10).

### 5.2 The Distro's announce

Senders need the Distro's announce: for its key, and to know that the
address is a Distro. The devices do not answer at the Distro Address, so
the node sends its announce on for them.

`/distro/announce` `[announce, ratchet]`. `announce` is the data of a
Reticulum announce of the Distro Address, made and signed by a device with
the Distro's identity:

    public key (64) | name hash (10) | random hash (10) | ratchet (32, only when `ratchet` is true) | signature (64) | app_data

The node checks that the caller is registered here under the address the
public key gives (`not_registered`), that the name hash is that of
`lxmf.delivery`, and that the signature is valid as Reticulum checks an
announce (`bad_signature`). It keeps one announce for a Distro, the last
one accepted, and sends it into the network unchanged: at once, and again
each time the node announces itself, for as long as a device is registered
under the Distro.

A device hands in an announce after registering when the hello says the
node holds none (list 5), and whenever the Distro's announce changes. Not
at a start. What the announce's app_data says is between clients.

### 5.3 Catching a message, and the Distro Fanout

A node sees LXMF messages as a propagation node does (§8). A message whose
destination (its first 16 bytes) is a Distro Address registered here is
taken by RFed: LXMF does not keep it and does not offer it to LXMF peers.
RFed stores it without its propagation stamp. Its id is the first 16 bytes
of the hash of those stored bytes, so it is the same at every node. A
message the node already holds is not fanned out again.

Distro Fanout, for each device registered under the Distro at this node:

    if the device holds its link here:
        push /lxmf/delivery; done when it answers [true]
    otherwise, or when the push is not confirmed:
        queue the message for the device under the Distro
        wake it (§6)

A device with a backup registration here is handled as §7.2 says. Distro
messages travel between nodes by node-to-node sync (§9), to every node
where the Distro has a device, and are fanned out there on arrival.

### 5.4 Pulling

`/distro/pull` answers the caller's queued messages of all its Distros
(§3.5). Each message starts with its Distro Address.

### 5.5 Distro Sync

Distro Sync is what a device sends to its own Distro so that the user's
other devices have it too. It goes straight to RFed, not through LXMF's
upload.

`/distro/sync` `message`: one LXMF message addressed and encrypted to the
Distro, as LXMF would upload it but with no propagation stamp:

    Distro Address (16) | encrypted part

The caller must be registered here under that Distro (`not_registered`),
and the message may not be larger than the node's LXMF limit (hello,
position 3; `too_large`).

The node stores it as any message for the Distro (§5.3) and hands it to the
Distro's other devices here, not back to the caller:

    if the device holds its link here:
        push /lxmf/delivery; done when it answers [true]
    otherwise, or when the push is not confirmed:
        queue the message for the device under the Distro
        wake it only if it now has 64 or more messages of this Distro
        waiting, or the node's queue holds three-quarters or more of all
        the entries it may (§10)

So a user's own traffic wakes none of their devices; they fetch it at
their next start or wake. A node that receives the message by node-to-node
sync cannot tell it from any other message for the Distro, and wakes.

## 6. Notify: wakes

A wake is one packet that tells a device holding no link to open one and
fetch. It carries no content. It is sent once: no proof is asked for it,
and a wake that cannot leave is dropped, never kept for later.

### 6.1 When a node wakes a device

| What arrived for the device | It holds its link and confirms | Otherwise |
|---|---|---|
| An LXMF message for its Device Address | nothing more | wake |
| A message for its Distro | nothing more | queue, wake |
| A Distro Sync message from another of the user's devices | nothing more | queue; wake only at the bounds of §5.5 |
| A post in a channel it subscribes to | nothing more | queue; wake only if the subscription has the wake flag |

A wake goes to each of the device's relays. A device with no relay is not
woken. For a device with a backup registration, §7.2 decides first whether
anything is queued or sent at all.

### 6.2 The alias and the relays

A device makes one identity for wakes alone, its **alias**, and keeps it.
The alias is never the device's own identity, and only the node can tie
the two together. The device's wake address is `rfed.notify` under the
alias.

`/notify/register` `[alias public key, bridge]` registers a **relay**: a
way to reach the device with a wake.

- `bridge` `nil`: the wake goes straight to the wake address, as a packet
  over the network. Only for a device on a low data rate connection
  (§6.5).
- `bridge` an address: the wake goes to that push bridge, which turns it
  into an Apple or Google push (§6.4). The wake address is then never
  announced, and only the node and the bridge know it.

A device may register both, and it registers the same relays at its backup
node, always with the same alias. A node keeps at most 4 relays for a
device (`too_many`), and refuses with `not_allowed` when its settings take
none from the caller's tier (§10). `/notify/unregister` `[wake address,
bridge]` removes one. A relay ends one year after the device's last hello
at the node (§10). A device that replaces its alias registers again, here
and at its bridges, and removes the old rows or lets them end.

There is no relay for a channel: "wake me for this channel" is the flag on
the subscription (§4.1).

### 6.3 The wake

    wake = [ bin(16) node, bin(32) message, bin(16) channel or nil ]

- `node`: the link address of the node that sends the wake. The device
  links to that node to fetch.
- `message`: the hash of the item the wake is for. For an LXMF message (for
  the device or for its Distro) it is LXMF's transient id, the hash of the
  message without its propagation stamp. For a post it is the hash of
  `channel (16) | post`.
- `channel`: the channel, for a post; `nil` otherwise.

The node encrypts the packed wake to the alias, as Reticulum encrypts a
packet to a single destination, so that only the device can read it.

- **Straight to the device.** The encrypted wake is the packet, sent to the
  wake address. With no path to it, the node asks the network for the path
  and drops this wake.
- **Through a bridge.** The node sends the bridge one packet,

      [ bin(16) wake address, bin(16) id, bin encrypted wake ]

  where `id` is the first 16 bytes of the hash of `wake address (16) |
  message (32)`. With no path to the bridge, or no key for it yet, the
  node asks the network and drops this wake.

A device that gets a wake decrypts it with its alias. If `node` is its home
node or its backup node, it opens the link there, says hello and pulls
what the answer lists. Any other wake it ignores. (→ Open 2)

### 6.4 Push bridges

A push bridge holds Apple's or Google's keys so that no node has to. It has
one address, `rfed.push`.

A device registers its push token on a link to that address. It identifies
with its alias (Reticulum's link identify, proven as §3.1 says) and sends:

| Path | Data | Answer |
|---|---|---|
| `/register` | `[str token, str environment or nil]` | `[true]` |
| `/unregister` | `nil` | `[true]` |

The bridge files the token under the wake address of the link's identity,
so only the holder of the alias can set or move it. `environment` is
`"sandbox"` or `"production"` for Apple and `nil` for Google. A request on
a link with no identity is refused with `[false, "no_identity"]`. A token
ends one year after it was last registered, or when Apple or Google reports
it dead.

For each wake packet (§6.3) whose wake address it holds a token for, the
bridge sends one push. The push carries, under the key `rfed`, `id` as 32
hex characters and `wake` as base64, and uses `id` as its collapse id, so
that a message woken for by both the home node and the backup node shows
once. The bridge sends each push once and drops a wake for an address it
does not know. It can read neither the device's address nor what the wake
is for.

### 6.5 A device's own wake address

A device hosts its wake address only on a **low data rate connection**.
There it holds no link open (§3.1) and may have no internet for a push, so
a wake reaches it as one packet at its own address. The device judges the
connection at each start, by the node's response time: the round trip
Reticulum measures as the device's link to the node comes up. Over 1
second is a low data rate connection; 1 second or less is a fast one.

    device, when its link to a node has come up:
        if the link's round trip was over 1 second:        low data rate
            register a relay with no bridge (§6.2) at its nodes, where
            they have none
            announce the wake address, unless it has announced it over
            this same connection in the last day
        else:                                              fast
            remove a relay with no bridge from its nodes
            announce nothing

The 1 second sorts connections. It is not a deadline, and nothing waits on
it (DESIGN_PRINCIPLES §1, "LoRa connections"). On a fast connection a
device is woken only through a bridge: an app that sleeps on Wi-Fi or
mobile data holds no connection a packet could reach it on. A relay
through a bridge may be kept on either kind of connection. (→ Open 3)

## 7. Backup

The aim is no single node whose loss cuts a device off. The app arranges
it: besides its home node it registers with a second node, its backup
node. Nothing is copied from node to node. Backup is on by default at both
ends.

### 7.1 The backup registration

A device is registered at a node in one of two ways, and its hello says
which (§3.2):

- **Home registration** (hello `nil`). The node serves the device as §4 to
  §6 say.
- **Backup registration** (hello with the home node's link address). The
  node keeps everything for the device, but pushes nothing to it and wakes
  it for nothing unless the registration is active.

"Keeps everything" is what a home node keeps: the device's subscriptions,
Distros and relays, which the device registers here as it does at home,
and what arrives for them, which the node syncs (§9) and stores as it does
for its own devices.

A backup registration is **active** while the node does not hear the home
node (§7.2), and while the device holds its link at this node. At any
other time it is **silent**. (→ Open 3) The kind of registration belongs
to the device at that node and covers everything it has registered there.

A node whose settings say `backup = no` announces `backup` false and
refuses such a hello with `no_backup`. A node refuses with `home_unknown`
when it has never heard a version-3 link announce of the home node named,
or when its settings say `from_static_only` and that node is not listed:
it could not sync with that node, and so could not tell whether it is up.
Otherwise it makes the home node a peer (§9.1) if it is not one already,
and keeps it a peer for as long as a device has a backup registration here
for it.

### 7.2 What a node does

A node counts another node as **heard** from the moment that node's
announce arrives or a sync with it succeeds, and as **not heard** from the
moment a sync with it fails. A home node it has only just made a peer
counts as not heard until the first of these.

    node, when something arrives for a device registered here:
        if the device holds its link here:
            deliver it on the link
        else if its registration is a backup registration, and silent:
            keep it in the store, nothing more
        else:
            queue it, and wake the device as §6.1 says
                                                (the wake names this node)

    node, when a home node H becomes not heard:
                          (the backup registrations for H become active)
        for each device registered here in backup for H that holds no
        link here:
            queue what arrived here for it since H was last heard
            send it one wake, if anything was queued or an LXMF message
            for it arrived since then

    node, when H becomes heard again:
                          (they become silent)
        queue and wake nothing more for those devices
        what is queued stays until it is pulled or expires

"Arrives" covers every way in: a post made here, a message caught here, and
what node-to-node sync brings. A node syncs the channels and Distros of its
backup devices like those of its own. A delivery on the link that is not
confirmed goes on down the same list. A node keeps the time each item
arrived, and the time it last heard each home node, to know what arrived
since. The one wake at take-over names the newest item it is for. An LXMF
message for a Device Address needs no queue: LXMF holds it for
`/propagation/get`.

A device that links to its backup node while that node hears the home node
gets from it what arrives from then on. What arrived before is the home
node's to deliver, and waits there.

A device can get the same item from both nodes, for example after the home
node returns and catches up. It knows the item by its hash (§3.4).

### 7.3 What the app does

    app, with backup on:
        home   = the node the user chose
        backup = the nearest other node whose announce says backup, unless
                 the user chose one; kept until the user changes it, or it
                 answers no_backup or home_unknown

    app, when its registrations change, and before they expire (§10):
        link to the backup node; hello with home's link address
        bring the backup node's lists in step with its own (§3.2)
        close that link, unless the backup is the node it is using

    app, woken:
        link to the node the wake names; hello; pull
    app, started:
        link to home and say hello; if that link cannot be made, link to
        the backup and say hello with home's link address
        pull; post through the node it is linked to

"Nearest" is fewest hops. With backup switched off in the app, it registers
at no second node.

One single point is left: the push bridges. Any node can wake a phone
through them, but if they are down none can. A device on a low data rate
connection has its own relay and does not depend on them.

## 8. LXMF propagation

An RFed node is a stock LXMF propagation node. Its `lxmf.propagation`
address, its peers, its store, its stamps, limits and expiry are LXMF's,
untouched, and serve any LXMF client. RFed adds no element to LXMF's upload
and changes no LXMF message.

On the link a device has the same two operations without a second link:

- `/propagation/upload` takes LXMF's upload value with one message, stamped
  at the node's LXMF cost (hello, position 2). The node handles it as LXMF
  handles a client's upload and answers `[true]`, or refuses with
  `stamp_invalid`, `too_large` or `invalid`.
- `/propagation/get` is LXMF's `/get`: the same data and the same answers,
  LXMF's error numbers included.

What RFed does when LXMF takes in a message, from a device or from a peer:

1. The destination is a Distro Address registered here: RFed takes the
   message (§5.3).
2. Otherwise LXMF stores it as usual. If the destination is the Device
   Address of a device that holds its link here, the node pushes it with
   `/lxmf/delivery`. The message stays in LXMF's store either way, until
   the device's next `/propagation/get` reports it as had or LXMF expires
   it.
3. If that push is not confirmed, or the device holds no link, the node
   wakes the device (§6, §7.2). It wakes for a message once, when LXMF
   first stores it.

## 9. Node-to-node sync (FedSync)

Nodes pass channel posts and Distro messages to each other. The sync is
the one old-version nodes run today, with the same two requests, rounds
and limits, on the link address. Where this section leaves something open,
a node does as a standard LXMF propagation node does with its peers.

### 9.1 Peers and rounds

A node's peers are the nodes listed in its settings and the nodes whose
link announce (version 3) it has heard. A node whose settings say
`from_static_only` takes only the listed ones. A peer that is not listed
is forgotten as LXMF forgets a propagation peer: when the node has not
heard it for 14 days, counted from its last announce or from the last
round with it that worked. A listed peer is never forgotten, and neither
is the home node of a backup registration held here (§7.1).

With each peer the node runs rounds. One round: open a link to the peer's
`rfed.link`, send `/node/offer`, send `/node/get` if anything is wanted,
close the link. After a round that worked, the next one starts 10 seconds
later. After one that failed, the wait doubles each time, from 10 seconds
up to an hour; the peer's announce, or a round that works, ends the wait.

### 9.2 The two requests

Both are answered to any caller. Neither needs an identity.

`/node/offer`. Data: the ids of what the asking node holds for its own
devices' channels and Distros, `[bin(16) id, ...]` (today's nodes send
this list and none reads it). Answer: one pair for every item the
answering node stores,

    [ [bin(16) hash, bin(16) id], ... ]

where `hash` is the channel hash or Distro Address and `id` is the id of a
post (§4.2) or of a Distro message (§5.3).

The asking node wants a pair when `hash` is a channel one of its devices
subscribes to, or a Distro Address one of its devices is registered under,
and it holds no item with that `id`.

`/node/get`. Data: the wanted ids, `[bin(16) id, ...]`. Answer: one `bin`
that holds the items one after another, each as

    hash (16) | id (16) | length (4 bytes, big-endian) | item

up to the answering node's limits (§10): 100 MB in one answer, and 1000 MB
an hour for all peers together. What does not fit is left out and comes in
a later round.

### 9.3 Taking items in

The asking node stores each item under the id it came with. An item it did
not hold is fanned out: by the Distro Fanout (§5.3) when its hash is a
Distro Address registered here, by the Channel Fanout (§4.3) otherwise,
never both. Stamps are not checked again.

## 10. Limits, expiry and privacy

### Expiry

| What | Lives | Ended sooner by |
|---|---|---|
| Channel subscription | 30 days after the device's last hello at the node | `/channel/unsubscribe` |
| Distro registration | one year after the device's last hello at the node | `/distro/unregister` |
| Relay | one year after the device's last hello at the node | `/notify/unregister` |
| A Distro's announce at the node | while a device is registered under the Distro | a newer one |
| Stored post or Distro message | 30 days | the storage limit |
| Queue entry | 7 days | a pull, or the queue's limits |
| Push token at a bridge | one year after its last `/register` | `/unregister`, Apple or Google |
| LXMF message | as LXMF | as LXMF |

A hello is the one thing that renews a device's registrations, and it
renews all of them at that node.

### Limits

- Queue: for one device, as many entries as its tier allows (256, or 1024
  for a VIP), and 4096 in all. When a device's queue is full its oldest
  entry is dropped. When the whole queue is full, the oldest entry of the
  device that holds the most is dropped.
- A pull page: as many items as the device's tier allows (25), and
  1,048,511 bytes. A post: 1,000,000 bytes. A Distro Sync message: the
  node's LXMF limit. Relays for one device: 4.
- Storage: when the store is full the oldest items are dropped to make
  room; if that is not enough the new item is refused (`failed`).
- Node-to-node sync: 100 MB in one answer, 1000 MB an hour.
- Distro Sync wakes a device only at 64 messages waiting, or with the queue
  three-quarters full.

### A node's settings

| Setting | Default | What it sets |
|---|---|---|
| `name` | `rfed` | the display name in the announce |
| `announce_interval_minutes`, `announce_at_start` | 360, yes | when the link address is announced |
| `limit_mb` | 2000 | storage for posts and Distro messages |
| `channel_transfer_limit_mb`, `channel_sync_limit_mb` | 100, 1000 | the two sync limits |
| `static_peers`, `from_static_only` | none, no | the listed peers, and whether only they are peers |
| `backup` | yes | whether the node takes backup registrations |
| `[vip] subscribers` | none | the Device Addresses of the VIP devices |

A node sorts devices into two tiers: the **VIP tier**, for the devices its
settings list, and the **default tier**, for every other device. Each tier
has its own values of six settings, under `[policy.vip]` and
`[policy.default]`:

| Setting | Default tier | VIP tier | What it sets for a device of the tier |
|---|---|---|---|
| `stamp_cost` | 16 | 8 | the cost of its posts; 0 asks none |
| `stamp_flexibility` | 3 | 2 | how far below the cost a stamp may fall |
| `deferred_queue_limit` | 256 | 1024 | its queue |
| `deferred_pull_batch_limit` | 25 | 25 | the items in one of its pull pages |
| `allow_subscription` | yes | yes | whether it may subscribe to channels |
| `allow_notify_registration` | yes | yes | whether it may register relays |

LXMF's own settings stay LXMF's, and no tier touches them.

### Privacy

- A node holds no key to any content. It knows, for each device: its Device
  Address, the channel hashes it subscribes to and posts under, the Distro
  Addresses it is registered under, its alias and its bridges, and when and
  how much. It does not know a channel's name, a message's sender, or a
  push token.
- A bridge knows a wake address, its push token, and when a wake came. It
  does not know the device's address, the node, the channel or the message.
- The network sees a node's announces, a Distro's announce coming from
  where its node is, and the wake address of a device on a low data rate
  connection, which nothing in its announce ties to the device or its
  Distro.
- Node-to-node sync answers any caller with the list of everything a node
  stores and with any item asked for. The items are encrypted; the list
  shows which channel hashes and Distro Addresses a node carries, and how
  much. This is as today.
- Anyone who learns an announced wake address can send it a packet. A
  device therefore acts only on a wake that names its home or backup node,
  and all it then does is link and say hello.
- A wake leaves when its message arrives, so its timing is visible. Nothing
  is delayed or batched to hide it.

## 11. Transition

Old-version nodes will exist for a while, and they find and sync with a
peer only at `rfed.node`. Until the last of them is gone a new-version node
also does the following, and nothing else of the old protocol:

1. It holds `rfed.node` under its identity and announces it as an
   old-version node does, with the app_data
   `[name, channel stamp cost or nil, 2, LXMF stamp cost or nil, LXMF limit in kB or nil]`.
2. It answers there `/rfed/offer` and `/rfed/get`, which are `/node/offer`
   and `/node/get` (§9.2) under their old paths.
3. It runs its rounds with an old-version peer on that peer's `rfed.node`,
   with those two paths. An old-version peer is one it knows from an
   `rfed.node` announce, or by an `rfed.node` address in its settings, and
   not from a version-3 link announce.
4. It answers `/rfed/backup/push` there with the bare msgpack value `true`,
   and keeps nothing of it. An old-version node that is refused, or not
   answered, sends the same push again every 30 seconds.

On `rfed.node`, in both directions, every byte string of `/rfed/offer` and
`/rfed/get` (each `hash`, each `id`, and the whole answer of `/rfed/get`)
is written as a msgpack array of integers 0 to 255, one for each byte, and
not as `bin`. Old-version nodes write them so and read nothing else.

Posts and Distro messages cross between old and new nodes unchanged: their
ids are made the same way on both.

Every other old address, request, payload form and packet lives only on
old-version nodes. A device of this standard uses only version-3 nodes; an
old app uses only old-version nodes. A bridge that still serves old-version
nodes keeps its old addresses for them beside `rfed.push`. When the last
old-version node is gone, this section and `rfed.node` go with it.

## Appendix A. What changed from today

**Addresses**

| Today | Now | How, or why |
|---|---|---|
| Node: `rfed.link` | kept | The node's one RFed address. Its announce was `[name, channel stamp cost, version, LXMF stamp cost, LXMF limit]`; now `[name, backup, 3]`, and the costs are told in the hello |
| Node: `lxmf.propagation` | kept | Stock LXMF |
| Node: `rfed.node` | kept for the transition | §11; then gone, sync is on the link |
| Node: `rfed.channel`, `rfed.delivery`, `rfed.notify`, `rfed.channel.subscribe`, `rfed.channel.unsubscribe`, `rfed.channel.publish`, `rfed.channel.pull`, `rfed.channel.stream`, `rfed.propagation.stream`, `rfed.notify.register`, `rfed.notify.unregister`, `rfed.distro.register`, `rfed.distro.unregister`, `rfed.distro.list` | gone | Every operation is on the link. With them go 14 announces at each refresh and the rules for their order |
| Device: `rfed.delivery` (its inbox) | gone | Decided 11-19: everything is fetched over the link |
| Device: `rfed.notify` under its own identity, hosted whenever a Bluetooth radio is set up | changed | Under its alias (§6.2), and hosted only on a low data rate connection (§6.5) |
| Device: `rfed.distro.direct` and `rfed.distro.direct.<random>` | not in this standard | Offline use of a Distro is between clients; no node holds them |
| Apple bridge: `apns.relay`, `apns.register`, `apns.unregister`, `rfed.apns` | changed | One address, `rfed.push`: wakes as packets, the token on a link |
| Google bridge: `rfed.notify`, `fcm.register`, `fcm.unregister` | changed | The same one address, `rfed.push` |

**Requests on the link**

| Today | Now | How, or why |
|---|---|---|
| (none) | new: `/hello` | One hello at a start in place of the chatter for each channel. It also says whether the registration is a home or a backup registration |
| `/channel/subscribe` | changed | `[channel, wake]`, the caller known from the link; was `[channel, public key, signature]`. Answers `[true]`; was `[true, stamp cost]` or a bare `false`. Not sent at every start |
| `/channel/unsubscribe` | changed | `channel` alone; was the same signed payload as subscribe |
| `/channel/publish` | changed | A msgpack array; was one byte string ending in the stamp. `too_short`, `stamp_too_short` and `stamp_legacy` are now `invalid` or `stamp_invalid`; `store_failed` is `failed`; `too_large` and `is_distro` are new |
| `/channel/pull` | changed | Answers `[true, [post, ...], more]`; was `[[[hash, post], ...], more]` with bare numbers for errors. No longer renews the subscription |
| `/channel/stream/open` | gone | The hello makes the link the device's link for all its channels |
| `/propagation/stream/open` | gone | The same |
| `/propagation/upload` | changed | LXMF's upload as it is: the third element for Distro Sync is gone. Answers `[true]` or a reason; was `true`, `[0xF5]`, `[0xF4]`, `[0xF1]` |
| `/propagation/get` | kept | Stock LXMF's `/get` |
| `/propagation/offer` | gone | No node sends it on the link; LXMF peers use `lxmf.propagation` |
| `/notify/register` | changed | One form, `[alias public key, bridge]`; was three forms, with the relay as hex text and a row for each channel. Ends after a year; never ended before |
| `/notify/unregister` | changed | `[wake address, bridge]` |
| `/notify/clear` | gone | No app calls it (→ Open 1) |
| `/distro/register` | changed | `[Distro public key, signature]`, and the device is the caller; was `[device key, Distro key, signature]` from any caller. Ends after a year; never ended before |
| `/distro/unregister` | changed | `Distro Address`; a device removes itself |
| `/distro/announce` | changed | `[announce, ratchet]`; was `[flags and announce, Distro key, signature]`. The outer signature is replaced by the rule that the caller is registered under the Distro |
| `/distro/pull` | changed | Answers `[true, [message, ...], more]`; was pairs with the Distro Address |
| `/distro/list` | gone | No app calls it (→ Open 1) |
| (none) | new: `/distro/sync` | Distro Sync straight to RFed, decided 11-19 |
| `/node/offer`, `/node/get` | changed | Bytes are written as `bin` (§9.2). Today they are arrays of integers, a form kept only toward old-version nodes (§11) |
| `/node/backup/push` | gone | The app arranges the backup |
| `/node/capabilities` | gone | No app calls it; the hello tells the costs (→ Open 1) |

**Pushes to a connected device**

| Today | Now | How, or why |
|---|---|---|
| `/channel/delivery` | changed | `[channel, post]`; was one byte string. Answered `[true]`; was a bare `true` |
| `/delivery` | gone | An old name for the same push |
| `/lxmf/delivery` | kept | Answered `[true]`; was a bare `true` |
| `/notify` | gone | Reserved and never sent |

**Requests on the old addresses, and loose packets**

| Today | Now | How, or why |
|---|---|---|
| `/rfed/pull`, `/rfed/subscribe`, `/rfed/unsubscribe`, `/rfed/notify/register`, `/rfed/notify/unregister`, `/rfed/notify/clear`, `/rfed/capabilities`, `/rfed/channel/stream/open`, `/rfed/propagation/stream/open`, `/rfed/distro/register`, `/rfed/distro/unregister`, `/rfed/distro/list`, `/rfed/distro/announce` | gone | They go with their addresses |
| `/rfed/offer`, `/rfed/get` | kept for the transition | §11 |
| `/rfed/backup/push` | answered for the transition | `true`, nothing kept (§11) |
| A post as a bare packet to `rfed.channel` or `rfed.channel.publish` | gone | A post is `/channel/publish` |
| Posts and messages as data on a stream link | gone | One link, two pushes |
| A post sent whole in one packet to the device's inbox, and the queue flushed when the inbox announces | gone | With the inbox |
| The old pull of channels and Distros together | gone | Each system keeps its own pull |

**Payload forms and behaviour**

| Today | Now | How, or why |
|---|---|---|
| The signed payload `[value, public key, signature]` | gone | The link's identity, proven by Reticulum's identify (§3.1), serves every request |
| The Distro Sync proof in LXMF's upload | gone | `/distro/sync` |
| A sync upload goes to every device, the sender included | changed | To the Distro's other devices |
| The wake `{"receiver", "channel", "message"}`, sent to a relay found by trying two names | changed | `[node, message, channel]`, encrypted to the alias; the bridge gets `[wake address, id, encrypted wake]` |
| The bridge's registration map, unsigned | changed | `/register` on a link identified with the alias |
| The push's `rfed` fields: receiver, channel, message, in hex | changed | `id` and the encrypted `wake` |
| The retry schedule in `Notify.md` | gone | A wake is sent once |
| The capabilities map | gone | With its request |
| The backup push payload, the node's choice of a backup, rows dropped after 180 s, "not heard" after 90 s | gone | The app makes a backup registration at a node it chooses (§7) |
| The VIP tier | kept | Two tiers as today (§10). A VIP is listed by its Device Address; today by its identity hash. Its stamp cost applies to its posts; today the poster is not known, so everyone pays the default tier's |
| A peer that is not listed is forgotten two hours after its last announce | changed | After 14 days not heard, as LXMF forgets a peer (§9.1) |
| Protocol versions 1 and 2 side by side | gone | Version 3 only |
| A subscription renewed by subscribing, pulling or naming it on a link | changed | Renewed by the hello |
| A post under a Distro Address: stored, delivered to no one | changed | Refused with `is_distro` |
| A Distro's identity refused as a subscriber | changed | Refused at the hello, with `is_distro` |
| No largest size for a post; any number of relays | changed | 1,000,000 bytes; 4 relays |
| The Distro flag in a Distro's announce app_data | not in this standard | Unchanged; between clients |
| The poster gets its own post | kept | |

**Settings**

| Today | Now | How, or why |
|---|---|---|
| `name`, `announce_interval_minutes`, `announce_at_start` | kept | |
| `[policy.default]` `stamp_cost`, `stamp_flexibility`, `deferred_queue_limit`, `deferred_pull_batch_limit`, `allow_notify_registration`, `allow_subscription` | kept | The default tier (§10) |
| `[policy.vip]` (the same six), `[vip] subscribers` | kept | The VIP tier (§10). The list holds Device Addresses; today identity hashes |
| `limit_mb`, `channel_transfer_limit_mb`, `channel_sync_limit_mb` | kept | |
| `static_peers`, `from_static_only` | kept | They name link addresses now |
| `primary_node`, `secondary_nodes`, `owner_offline_secs`, `trusted_backup_peers`, and `trusted_backup_only` in each tier | gone | With the node-arranged backup. New: `backup` |
| `lxmf_propagation` | gone | An RFed node is an LXMF propagation node |
| `lxmf_propagation_autopeer`, `lxmf_propagation_from_static_only`, `lxmf_propagation_sequential_validation`, `lxmf_propagation_static_peers_bypass_sequential`, `lxmf_propagation_max_inbound_syncs`, `transfer_limit_mb`, `sync_limit_mb`, `propagation_peers`, `peering_cost` | not in this standard | LXMF's own settings |
| `[reticulum]`, `[interfaces]` | not in this standard | Reticulum's own |
| Command-line flags (`--config`, `--rnsconfig`, `--identity`, `--name`, `--announce-interval`, `--no-announce-at-start`, `--stamp-cost`, `--stamp-flexibility`, `--peering-cost`, `--storage-limit`, `--static-peer`, `--from-static-only`, `-v`, `-q`, `-h`) | not in this standard | Implementation |
| Bridge settings (`[bridge]` `identity_path`, `db_path`, `rns_config`, `rns_tcp_host`, `rns_tcp_port`, `rns_tcp_endpoints`; `[apns]` `key_file`, `key_id`, `team_id`, `bundle_id`, `sandbox`, `push_type`, `alert_title`, `alert_body`, `token_ttl`) | not in this standard | A bridge's own; `token_ttl` gives way to the one-year rule |

## Appendix B. Decisions

### Decided by James, 2026-11-19

His answers to the ten decisions of the first draft, in his words, and
where each stands in the text. Decisions 2 and 8 are still open, below.

1. **The VIP tier.** Asked: remove it? "No. It stays". §10 has the two
   tiers as today's node has them.

3. **One hello at a start.** "Yes". §3.2. A start costs six packets however
   many channels a device has (three to open the link, the identify, the
   hello and its answer), against about four for each channel today.

4. **One way to say who you are.** "Yes. Make sure identity is proven
   though". The link's identity serves every request, and §3.1 says what
   proves it: a signature over that one link's id, checked before the node
   knows any caller. The same holds at a bridge (§6.4).
   *The old race, looked at.* Reticulum's identify is one packet that gets
   no acknowledgement. When every operation opened its own link and sent
   its identify and its request back to back, the request could be handled
   first, or the identify lost; the node then saw a request from nobody
   and stayed silent. Here there is one identify for a connection; the
   hello's answer is the acknowledgement the identify lacks, and nothing
   is sent before it; a node handles one link's packets in order; and a
   request from an unknown caller is refused aloud. If the identify is
   lost, the hello is refused and that attempt fails: it can cost an
   attempt, it cannot give a wrong result.

5. **Who hosts a wake address.** "Only low data rate connections. Low data
   rate is determined by response time from RFed at start". §6.5, with the
   measure DESIGN_PRINCIPLES §1 already has: a round trip over 1 second.

6. **The new-version node is the Python node.** "Yes". Two things want a
   short trial first: sending a Distro's announce on unchanged, and
   catching a message for a Distro before LXMF stores it, both without
   touching LXMF's code. The Rust node stays the old-version node until
   the transition ends.

7. **Backup.** "Yes" to the three details: "not heard" is judged by the
   sync and not by a clock; on taking over, a node queues what arrived
   since it last heard the home node and nothing older; the app picks the
   nearest node that takes backup, and the user can choose another. And:
   "we might need to establish a specific Backup registration for a node.
   That way it keeps everything for the device but it doesn't push or
   notify anything unless activated". §7.1 defines it.

9. **Three readings of short answers.** "Correct." Distro Sync is a request
   of its own and needs no LXMF stamp (§5.5); the year of a relay, and of
   a Distro registration, runs from the device's last hello (§10); the
   kind of registration is said once, in the hello (§7.1).

10. **Found while writing.** "Anything unknown about peer to peer
    communication should default to standard LXMF Propagation protocol".
    §9 says so. Two things follow LXMF now: bytes between nodes are `bin`,
    and a peer that is not listed is forgotten after 14 days not heard.
    Today's forms stay only toward old-version nodes (§11).

### Still open

**Open 1 (was decision 2). Three things a node can be asked today that no
app ever asks.** James: "I have no idea what you're saying". Put plainly,
today's node answers these three questions, and none of the three apps
sends any of them:

- "Forget every way you have of waking me", all at once. The apps remove
  them one at a time, and in this standard an unused one ends by itself
  after a year.
- "Which devices are registered under this Distro?" The apps keep their
  own list of a Distro's devices and never ask the node for one.
- "What can you do, and what does a post cost?" The apps read the cost
  from the node's announce today, and from the hello in this standard.

This standard leaves all three out (Appendix A: `/notify/clear`,
`/distro/list`, `/node/capabilities`). Recommended: leave them out. A
question nobody asks is still something to describe, test and keep working.

**Open 2 (was decision 8). Keeping addresses out of push notifications.**
James: "Don't know what you're talking about". This is his item of that
name from 10-25 (`../STATUS.md` §4). Put plainly:

- *Today.* To wake a sleeping phone, a node hands the push bridge the
  phone's own address and the message's id, and Apple or Google see that
  address in every push. Anyone can register a push token under someone
  else's address, and so move that person's notifications to their own
  phone. Anyone who knows an address can make that phone ring.
- *Decided on 10-25, and written into §6.* Each phone makes a second
  identity, used only for being woken and never announced (the alias). It
  registers its push token by proving it holds that identity. The node
  gives the bridge only the alias. A message still makes one notification,
  and there is no extra shared key.
- *Suggested on 10-25, still waiting for a yes, and written into §6.*
  (a) Each push carries a number made from the alias and the message, so
  that a phone woken for one message by two nodes shows one notification;
  the number tells Apple or Google nothing. (b) What the wake is about
  (which node, which message, which channel) is locked so that only the
  phone can read it.
- *Added in this draft.* (c) The alias is also the address at which a
  device on a low data rate connection is woken (§6.5), so that its
  announce does not show whose it is. (d) A bridge has one address in
  place of three or four.

Recommended: yes to (a) to (d). A bridge, Apple and Google then learn only
"this token, now".

**Open 3. Readings taken of the 11-19 answers.** Say if one is wrong.

- *The backup registration.* "Keeps everything" is read as: the node holds
  the device's registrations and stores what arrives for them, and queues
  and sends nothing. "Activated" is read as: the node stops hearing the
  home node, or the device itself links to the node. The other reading of
  "keeps everything", that the node also queues every item so that all of
  it can be pulled on activation, would hand a device a full queue of
  items it already has at each take-over, against the yes to "nothing
  older". What follows from the reading taken: a device that turns to its
  backup node while that node still hears the home node gets what arrives
  from then on, and older items wait at the home node.
- *Low data rate.* "Response time from RFed at start" is read as the round
  trip Reticulum measures when the device's link to the node comes up,
  with the 1 second DESIGN_PRINCIPLES §1 already has. A device whose
  connection is fast at a start removes its own relay. How often the wake
  address is announced was not answered; it stays as first proposed, at
  most once a day over one connection. What follows: a phone that was on a
  fast connection at its last start, and then has only its radio left, is
  not woken over the radio until it is next opened. Today it is, because a
  radio that is set up is enough.
- *The VIP tier.* A VIP is listed by its Device Address (today by its
  identity hash; production's list is empty). Its stamp cost now applies
  to its posts: today the poster of a post is not known, so everyone pays
  the default tier's cost.
- *"Default to standard LXMF propagation"* is applied to the two things
  that were asked. What today's sync is known to do stays: who the peers
  are, the two requests, the rounds, the limits, and that it answers any
  caller.
- Two limits the standard needed and today's node lacks, which no answer
  covers: the largest post (1,000,000 bytes) and the relays one device may
  have (4).
