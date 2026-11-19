# RFed: what a node, a device and a push bridge say to each other

> **See [DESIGN_PRINCIPLES.md](../DESIGN_PRINCIPLES.md) — must be considered on every reply.**

**Draft standard for the new-version node, 2026-11-19. Nothing here is built yet.**

This one file is the whole protocol of the new-version RFed node, after the
simplifications James decided on 2026-11-19
(`../RFED-SIMPLIFICATION-2026-11-19.md`). The other files in this folder
(`Link.md`, `Channel.md`, `Notify.md`, `LXMFProp.md`, `Group.md`) and
RFed-rust's `SPEC.md` stay as the record of the old-version node. "Today"
below means that node (RFed-rust main, e20c938).

A rule marked "(→ Decisions n)" is written as recommended and waits for
James's answer in Appendix B.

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
  (CHECK_THESE_THINGS_FIRST §11). `bin(16)` is a `bin` of 16 bytes. §9.2 has
  the one exception.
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
| Device | `rfed.notify`, under the device's alias (§6.2) | single packets | only by a device with a mesh radio (§6.5) |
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

The link's identity serves every request: no payload carries the caller's
key or a signature by it. The one signature left proves a second key
(§5.1). (→ Decisions 4)

A device may keep the link open to get deliveries as they arrive (§3.4),
or close it when it has what it came for. A device on a slow interface
closes it.

### 3.2 The hello

`/hello` data: `nil` when this node is the device's home node, or
`bin(16)`, the link address of its home node, when the device is here for
backup (§7).

The node:

1. records the device as at home here, or as here in backup for the node
   named (the last hello decides);
2. makes this link the device's link at this node: live deliveries go to it
   from now on, and an earlier link of the same device is closed;
3. renews everything the device has registered here (§10);
4. answers. It starts no delivery: the device pulls what the answer lists.

The answer, by position:

    [ true,
      uint | nil,                         1  stamp cost of a channel post (nil: none asked)
      uint | nil,                         2  stamp cost of an LXMF upload (nil: none asked)
      uint,                               3  largest LXMF message taken, in kB of 1000 bytes
      [ [bin(16), bool], ... ],           4  the device's channels here, each with its wake flag
      [ [bin(16), bool], ... ],           5  its Distro Addresses here, each with "the node holds this Distro's announce"
      [ [bin(16), bin(16) | nil], ... ],  6  its relays: wake address, and the bridge it goes through
      [ [bin(16), uint], ... ],           7  waiting: a channel hash or Distro Address, and how many items are queued for the device
      uint ]                              8  LXMF messages held for its Device Address

Positions 2 and 3 are the values the node's LXMF propagation announces.

Refusals: `no_identity`; `is_distro` (the caller's own LXMF address is a
Distro Address registered here); `no_backup` and `home_unknown` (§7.1);
`invalid`.

The device compares lists 4 to 6 with its own and sends only the
differences: a subscription the node has lost, a row the device no longer
wants. It pulls each entry of list 7, and fetches from LXMF when 8 is not
zero. Nothing else is said at a start. (→ Decisions 3)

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

From one node to another (§9): `/node/offer` and `/node/get`. They need no
identity and no hello, and keep the answers they have today.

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
of at most 25 items and 1,048,511 bytes. `more` is true when something is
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
`not_allowed` when its settings take no subscriptions, and with `is_distro`
when the hash is a Distro Address registered at it.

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

`flexibility` is the node's own allowance (§10). When the node asks no
cost, `stamp` is `nil`, and one sent anyway is ignored. The node refuses a
bad or missing stamp with `stamp_invalid`,
a post of more than 1,000,000 bytes with `too_large`, and a hash that is a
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

A device that is here for backup is handled as §7.2 says. A post that
arrives from another node (§9) is fanned out the same way; its stamp was
checked where it was posted.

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

A device that is here for backup is handled as §7.2 says. Distro messages
travel between nodes by node-to-node sync (§9), to every node where the
Distro has a device, and are fanned out there on arrival.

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
(→ Decisions 9)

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
woken. For a device that is here for backup, §7.2 decides first whether
anything is queued or sent at all.

### 6.2 The alias and the relays

A device makes one identity for wakes alone, its **alias**, and keeps it.
The alias is never the device's own identity, and only the node can tie
the two together. The device's wake address is `rfed.notify` under the
alias.

`/notify/register` `[alias public key, bridge]` registers a **relay**: a
way to reach the device with a wake.

- `bridge` `nil`: the wake goes straight to the wake address, as a packet
  over the network. For a device with a mesh radio (§6.5).
- `bridge` an address: the wake goes to that push bridge, which turns it
  into an Apple or Google push (§6.4). The wake address is then never
  announced, and only the node and the bridge know it.

A device may register both, and it registers the same relays at its backup
node, always with the same alias. A node keeps at most 4 relays for a
device (`too_many`), and refuses with `not_allowed` when its settings take
none. `/notify/unregister` `[wake address, bridge]` removes one. A relay
ends one year after the device's last hello at the node (§10). A device
that replaces its alias registers again, here and at its bridges, and
removes the old rows or lets them end.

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
what the answer lists. Any other wake it ignores. (→ Decisions 8)

### 6.4 Push bridges

A push bridge holds Apple's or Google's keys so that no node has to. It has
one address, `rfed.push`.

A device registers its push token on a link to that address. It identifies
with its alias (Reticulum's link identify, as in §3.1) and sends:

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

A device with a mesh radio (an RNode or an RTNode) registers a relay with
no bridge and announces its wake address, so that a wake reaches it as one
packet with no internet. It announces when it connects to a radio through
which it has not announced in the last day, and at no other time. A device
without a mesh radio registers only through a bridge: a wake could not
reach an app whose connection is down. (→ Decisions 5)

## 7. Backup

The aim is no single node whose loss cuts a device off. The app arranges
it: besides its home node it registers with a second node, its backup
node, marked as backup for the home node. Nothing is copied from node to
node. Backup is on by default at both ends.

### 7.1 The mark

A device's hello carries the mark (§3.2): `nil` at the home node, the home
node's link address at the backup node. It belongs to the device at that
node and covers everything the device has registered there. At the backup
node the device registers what it has at home: the same subscriptions,
Distros and relays.

A node whose settings say `backup = no` announces `backup` false and
refuses such a hello with `no_backup`. A node refuses with `home_unknown`
when it has never heard a version-3 link announce of the home node named,
or when its settings say `from_static_only` and that node is not listed:
it could not sync with that node, and so could not tell whether it is up.
Otherwise it makes the home node a peer (§9.1) if it is not one already,
and keeps it a peer for as long as a device is registered here in backup
for it. (→ Decisions 7)

### 7.2 What a node does

A node counts another node as **heard** from the moment that node's
announce arrives or a sync with it succeeds, and as **not heard** from the
moment a sync with it fails. A home node it has only just made a peer
counts as not heard until the first of these. (→ Decisions 7)

    node, when something arrives for a device registered here:
        if the device holds its link here:
            deliver it on the link
        else if the device is here in backup for H, and H is heard:
            keep it in the store, nothing more
        else:
            queue it, and wake the device as §6.1 says
                                                (the wake names this node)

    node, when H becomes not heard:
        for each device here in backup for H that holds no link here:
            queue what arrived here for it since H was last heard
            send it one wake, if anything was queued or an LXMF message
            for it arrived since then

    node, when H becomes heard again:
        go quiet for H's devices
        what is queued stays until it is pulled or expires

"Arrives" covers every way in: a post made here, a message caught here, and
what node-to-node sync brings. A node syncs the channels and Distros of its
backup devices like those of its own. A delivery on the link that is not
confirmed goes on down the same list. A node keeps the time each item
arrived, and the time it last heard each home node, to know what arrived
since. The one wake at take-over names the newest item it is for. An LXMF message for a Device Address needs no queue:
LXMF holds it for `/propagation/get`.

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
        link to home; if that link cannot be made, link to the backup
        hello; pull; post through the node it is linked to

"Nearest" is fewest hops. With backup switched off in the app, it registers
at no second node. (→ Decisions 7)

One single point is left: the push bridges. Any node can wake a phone
through them, but if they are down none can. A phone with a mesh radio also
has its own relay and does not depend on them.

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

Nodes pass channel posts and Distro messages to each other. This section
describes the sync as old-version nodes speak it today. Nothing in it is
new but the address it runs on.

### 9.1 Peers and rounds

A node's peers are the nodes listed in its settings and the nodes whose
link announce (version 3) it has heard. A node whose settings say
`from_static_only` takes only the listed ones. A peer that is not listed is
forgotten two hours after its last announce, unless it is the home node of
a device registered here for backup (§7.1). (→ Decisions 10)

With each peer the node runs rounds. One round: open a link to the peer's
`rfed.link`, send `/node/offer`, send `/node/get` if anything is wanted,
close the link. After a round that worked, the next one starts 10 seconds
later. After one that failed, the wait doubles each time, from 10 seconds
up to an hour; the peer's announce, or a round that works, ends the wait.

### 9.2 The two requests

Both are answered to any caller. Neither needs an identity.

`/node/offer`. Data: the ids of what the asking node holds for its own
devices' channels and Distros, `[id, ...]` (today's nodes send this list
and none reads it). Answer: one pair for every item the answering node
stores,

    [ [hash, id], ... ]

where `hash` is the channel hash or Distro Address and `id` is the 16-byte
id of a post (§4.2) or of a Distro message (§5.3).

The asking node wants a pair when `hash` is a channel one of its devices
subscribes to, or a Distro Address one of its devices is registered under,
and it holds no item with that `id`.

`/node/get`. Data: the wanted ids, `[id, ...]`. Answer: the items one after
another, each as

    hash (16) | id (16) | length (4 bytes, big-endian) | item

up to the answering node's limits (§10): 100 MB in one answer, and 1000 MB
an hour for all peers together. What does not fit is left out and comes in
a later round.

In these two requests every byte string (each `hash`, each `id`, and the
whole answer of `/node/get`) is written as a msgpack array of integers 0
to 255, one for each byte, and not as `bin`. That is how old-version nodes
write them, and they read nothing else. (→ Decisions 10)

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

- Queue: 256 entries for a device and 4096 in all. When a device's queue is
  full its oldest entry is dropped. When the whole queue is full, the
  oldest entry of the device that holds the most is dropped.
- A pull page: 25 items, 1,048,511 bytes. A post: 1,000,000 bytes. A Distro
  Sync message: the node's LXMF limit. Relays for one device: 4.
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
| `stamp_cost`, `stamp_flexibility` | 16, 3 | the cost of a post, and how far below it a stamp may fall |
| `allow_subscription`, `allow_notify_registration` | yes, yes | whether the node takes subscriptions and relays |
| `deferred_queue_limit`, `deferred_pull_batch_limit` | 256, 25 | the queue for one device, and the items in a pull page |
| `limit_mb` | 2000 | storage for posts and Distro messages |
| `channel_transfer_limit_mb`, `channel_sync_limit_mb` | 100, 1000 | the two sync limits |
| `static_peers`, `from_static_only` | none, no | the listed peers, and whether only they are peers |
| `backup` | yes | whether the node takes backup registrations |

LXMF's own settings stay LXMF's. One set of limits serves every device.
(→ Decisions 1)

### Privacy

- A node holds no key to any content. It knows, for each device: its Device
  Address, the channel hashes it subscribes to and posts under, the Distro
  Addresses it is registered under, its alias and its bridges, and when and
  how much. It does not know a channel's name, a message's sender, or a
  push token.
- A bridge knows a wake address, its push token, and when a wake came. It
  does not know the device's address, the node, the channel or the message.
- The network sees a node's announces, a Distro's announce coming from
  where its node is, and the wake address of a device with a mesh radio,
  which nothing in its announce ties to the device or its Distro.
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
| Device: `rfed.notify` under its own identity | changed | Under its alias (§6.2). Announced only with a mesh radio, as today |
| Device: `rfed.distro.direct` and `rfed.distro.direct.<random>` | not in this standard | Offline use of a Distro is between clients; no node holds them |
| Apple bridge: `apns.relay`, `apns.register`, `apns.unregister`, `rfed.apns` | changed | One address, `rfed.push`: wakes as packets, the token on a link |
| Google bridge: `rfed.notify`, `fcm.register`, `fcm.unregister` | changed | The same one address, `rfed.push` |

**Requests on the link**

| Today | Now | How, or why |
|---|---|---|
| (none) | new: `/hello` | One hello at a start in place of the chatter for each channel |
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
| `/notify/clear` | gone | No app calls it (→ Decisions 2) |
| `/distro/register` | changed | `[Distro public key, signature]`, and the device is the caller; was `[device key, Distro key, signature]` from any caller. Ends after a year; never ended before |
| `/distro/unregister` | changed | `Distro Address`; a device removes itself |
| `/distro/announce` | changed | `[announce, ratchet]`; was `[flags and announce, Distro key, signature]`. The outer signature is replaced by the rule that the caller is registered under the Distro |
| `/distro/pull` | changed | Answers `[true, [message, ...], more]`; was pairs with the Distro Address |
| `/distro/list` | gone | No app calls it (→ Decisions 2) |
| (none) | new: `/distro/sync` | Distro Sync straight to RFed, decided 11-19 |
| `/node/offer`, `/node/get` | kept | As they are |
| `/node/backup/push` | gone | The app arranges the backup |
| `/node/capabilities` | gone | No app calls it; the hello tells the costs (→ Decisions 2) |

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
| The signed payload `[value, public key, signature]` | gone | The link's identity serves every request (→ Decisions 4) |
| The Distro Sync proof in LXMF's upload | gone | `/distro/sync` |
| A sync upload goes to every device, the sender included | changed | To the Distro's other devices |
| The wake `{"receiver", "channel", "message"}`, sent to a relay found by trying two names | changed | `[node, message, channel]`, encrypted to the alias; the bridge gets `[wake address, id, encrypted wake]` |
| The bridge's registration map, unsigned | changed | `/register` on a link identified with the alias |
| The push's `rfed` fields: receiver, channel, message, in hex | changed | `id` and the encrypted `wake` |
| The retry schedule in `Notify.md` | gone | A wake is sent once |
| The capabilities map | gone | With its request |
| The backup push payload, the node's choice of a backup, rows dropped after 180 s, "not heard" after 90 s | gone | The app arranges the backup (§7) |
| The VIP tier | gone | One set of limits (→ Decisions 1) |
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
| `[policy.default]` `stamp_cost`, `stamp_flexibility`, `deferred_queue_limit`, `deferred_pull_batch_limit`, `allow_notify_registration`, `allow_subscription` | kept | As plain settings: there is one tier |
| `[policy.vip]` (the same six, and `trusted_backup_only`), `[vip] subscribers` | gone | With the VIP tier |
| `limit_mb`, `channel_transfer_limit_mb`, `channel_sync_limit_mb` | kept | |
| `static_peers`, `from_static_only` | kept | They name link addresses now |
| `primary_node`, `secondary_nodes`, `owner_offline_secs`, `trusted_backup_peers`, `trusted_backup_only` | gone | With the node-arranged backup. New: `backup` |
| `lxmf_propagation` | gone | An RFed node is an LXMF propagation node |
| `lxmf_propagation_autopeer`, `lxmf_propagation_from_static_only`, `lxmf_propagation_sequential_validation`, `lxmf_propagation_static_peers_bypass_sequential`, `lxmf_propagation_max_inbound_syncs`, `transfer_limit_mb`, `sync_limit_mb`, `propagation_peers`, `peering_cost` | not in this standard | LXMF's own settings |
| `[reticulum]`, `[interfaces]` | not in this standard | Reticulum's own |
| Command-line flags (`--config`, `--rnsconfig`, `--identity`, `--name`, `--announce-interval`, `--no-announce-at-start`, `--stamp-cost`, `--stamp-flexibility`, `--peering-cost`, `--storage-limit`, `--static-peer`, `--from-static-only`, `-v`, `-q`, `-h`) | not in this standard | Implementation |
| Bridge settings (`[bridge]` `identity_path`, `db_path`, `rns_config`, `rns_tcp_host`, `rns_tcp_port`, `rns_tcp_endpoints`; `[apns]` `key_file`, `key_id`, `team_id`, `bundle_id`, `sandbox`, `push_type`, `alert_title`, `alert_body`, `token_ttl`) | not in this standard | A bridge's own; `token_ttl` gives way to the one-year rule |

## Appendix B. Decisions for James

Each is written into the text above as recommended. A "no" changes only the
part named.

1. **The VIP tier.** Recommended: remove it. Production's VIP list is
   empty, and one set of limits is one thing fewer to freeze.

2. **Three requests no app calls:** clear all wake registrations, list a
   Distro's devices, ask for capabilities. Recommended: remove all three.
   Registrations now end by themselves, the hello tells the costs, and a
   request nobody calls is only something to keep working.

3. **One hello at a start.** Recommended: yes (§3.2). A start costs six
   packets however many channels a device has (three to open the link, the
   identify, the hello and its answer), against about four for each
   channel today. The node's lists in the answer let the app repair what
   either side lost.

4. **One way to say who you are.** Recommended: the link's identity for
   everything, and a signature only for registering under a Distro (§3.1).
   *The old race, looked at.* Reticulum's identify is one packet that gets
   no acknowledgement. When every operation opened its own link, each sent
   its identify and its request back to back: the request could be handled
   before the node had taken in the identify, or the identify could be
   lost on a radio link while the request arrived. The node then saw a
   request from nobody and stayed silent, and clients slept after the
   identify and hoped. Since 2026-04-19 requests have carried their own
   key and signature instead, and only the pulls still rely on the
   identify. Here the cause is gone, not hidden: there is
   one identify for a connection instead of one for each operation; the
   hello's answer is the acknowledgement the identify lacks, and nothing
   is sent before it; a node handles one link's packets in order; and a
   request from an unknown caller is refused aloud, never handled. What is
   left: if the identify is lost, the hello is refused and that connection
   attempt fails, as it does when any packet of the link's opening is
   lost. It can cost an attempt; it cannot give a wrong result. The
   signatures had a weakness of their own: they signed only the value, so
   a subscribe was byte for byte an unsubscribe.

5. **Who hosts a wake address, and how often it is announced.**
   Recommended: only a device with a mesh radio, as today; it announces
   when it connects to a radio through which it has not announced in the
   last day (§6.5). An app on Wi-Fi or mobile data cannot be reached when
   it sleeps, so the node would spend a packet on every wake for nothing.
   An announce at every start would bring back the traffic the inbox's
   removal took away.

6. **Should the new-version node be the Python node itself?** Recommended:
   yes. A third of the Rust node is its port of LXMF's propagation node,
   which a Python node has by importing LXMF, and everything in this
   standard uses only what stock Reticulum and LXMF offer. Two things want
   a short trial first: sending a Distro's announce on unchanged, and
   catching a message for a Distro before LXMF stores it, both without
   touching LXMF's code. The Rust node stays the old-version node until
   the transition ends.

7. **Backup: the three open details** (§7).
   - *How "not heard" is judged.* Recommended: by the sync, not by a clock:
     from the moment a sync with the home node fails, until its announce
     arrives or a sync with it works. Nodes already sync every ten
     seconds, so a failure shows within seconds and needs no timer of its
     own. For this the backup node keeps the home node as a peer for as
     long as a device is registered for it, whatever becomes of other
     peers (10): a peer that had been forgotten would never fail a sync,
     and the backup node would stay quiet for a home node that is gone.
   - *What is queued on taking over.* Recommended: what arrived at the
     backup node since it last heard the home node, and nothing older.
     Anything older was the home node's to deliver and is in its queue
     when it returns; queueing the whole store, as today, would hand a
     device hundreds of posts it has.
   - *How the app picks its backup.* Recommended: the nearest node (fewest
     hops) that announces backup, and the user can choose another; a node
     refuses when it has never heard the home node's announce. The nearest
     is the one most likely to be reachable from where the device is, and
     a node that cannot reach the home node cannot stay quiet for it.

8. **Wakes through a bridge.** On 10-25 you decided: registrations at the
   bridges are signed, each phone has an alias that is never announced, the
   node gives the bridge only the alias, one notification for a message,
   no extra shared key. Suggested then and still waiting for your yes: the
   notification's id is a hash of the alias's address and the message id,
   and the channel and message id travel encrypted to the alias. §6 is
   written that way. Two things are added here: the alias also serves the
   device's own wake address on a mesh radio, so there is one wake form
   and that announce no longer shows the device's identity; and a bridge
   has one address, where "signed" means the device identifies with its
   alias on a link. Recommended: yes to all of it. A bridge then learns
   nothing but "this token, now".

9. **Readings taken of short answers.** Say if one is wrong.
   - "Distro Sync can occur directly with RFed": read as a request of its
     own to RFed (`/distro/sync`), not an LXMF upload, so it needs no LXMF
     stamp. The other reading keeps LXMF's upload on the link and has the
     node recognise the uploader; that costs the phone a stamp for every
     sync.
   - "Wake registration can have a 1 year expiry": read as one year after
     the device's last hello, which renews it, so an app in use never
     loses it. The same year is given to a device's registration under a
     Distro, which never ends today.
   - "The app arranges" the backup: the mark is said once, in the hello,
     and covers the device at that node; it is not repeated in each
     registration.

10. **Found while writing.**
    - Today a node forgets a peer that is not in its settings two hours
      after that peer's last announce, and nodes announce every six hours.
      As read in the code, such peers sync about two hours in six. §9.1
      describes it as it is. Say whether that is wanted, or whether a peer
      should be kept while its announces keep coming.
    - Old-version nodes write the ids in the sync as lists of numbers, not
      as bytes, which makes a transfer about half as large again. §9.2
      keeps that, so that one description serves old and new nodes. It can
      change only when the old-version nodes are gone, and should be
      settled before the standard is frozen.
    - Two limits the standard needed and today's node lacks: the largest
      post (1,000,000 bytes) and the relays one device may have (4).
