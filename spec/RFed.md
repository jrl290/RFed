# RFed: what a node, a device and a push bridge say to each other

**The standard of the new-version node, first drafted 2026-11-19 and revised since to the decisions of Appendix B. Sections 2 to 11 are built at the node (`python/` in this repository). Of sections 6 and 7 that is the node's side. A device's side of sections 2 to 4 is built in the client beside the node (`python/rfed/client.py`). The node has run in production since 2026-11-27, beside today's node, and the two are LXMF peers. The two push bridges in `rust/` take the new form of §6.4, prove each wake, and prove an app's old removal (§11.4), and have run in production since 2026-11-27. The Retichat apps speak this standard from Android 0.1.20 and iOS 1.38. Up to Android 0.2.0 and iOS 2.0 they don't stamp their Distros' announces, and Reticulum 1.6.2 on its default settings ignores an announce without a stamp. Where Appendix B says a part is unmerged or not yet built, that was so when it was written.**

This one file is the whole protocol of the new-version RFed node, a
simplification of today's (the table below). [`Channel.md`](Channel.md)
beside it holds the rules clients keep between them for channels, which a
node never reads (§1). The other files in this folder (`Link.md`,
`Notify.md`, `LXMFProp.md`, `Group.md`) and `rust/SPEC.md` stay as the
record of the old-version node. "Today" below means that node (the Rust
node in `rust/`, as of e20c938).

Appendix B records the decisions behind this standard, each as its rule
and the reason for it: the first draft's ten open points, and those that
came up as the node was built, run across two computers and tried beside
today's apps, and as the apps began to move to it. It also records how the
decisions given in a few words were read, and what building the node and
the bridges, and running them across two computers, has changed.

| | Today | This standard |
|---|---|---|
| RFed addresses of a node | 16, beside LXMF's | 1, beside LXMF's |
| RFed addresses of a device | 2 | 1 |
| Addresses of a push bridge | 4 (Apple), 3 (Google) | 1 |
| Requests to a node | 21 on the link, 16 more on the old addresses | 17 |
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
- **Backup.** A second node that keeps everything for a device, and takes
  over when the app finds its home node down.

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
  [`Channel.md`](Channel.md) holds those of channels.
- Implementation records: log lines, file layouts, tests, which commit
  implements which rule.

### Conventions

- Every payload is one msgpack value. Bytes are always msgpack `bin`, never
  hex text and never a packed value inside a `bin`: the other end would
  read such a value as bytes, not as the array or number packed in it.
  `bin(16)` is a `bin` of 16 bytes.
- The app_data of an announce is one msgpack value as well, but
  Reticulum 1.6 adds the announce's stamp after it: 18 bytes, the first of
  them 0xC1, which msgpack never writes. Reticulum 1.6 takes them off when
  the stamp is worth the cost it asks, and otherwise hands them on with
  the app_data, as Reticulum 1.5 always does. So a reader takes the one
  msgpack value at the start of an announce's app_data and leaves whatever
  follows it.
- An address is a 16-byte Reticulum destination hash. A public key is the
  64-byte Reticulum public key. "Hash" with no other word is SHA-256, 32
  bytes.
- Nothing is sent again on a timer, but for one thing. A request is sent
  once; if it fails, the next attempt comes with the next event (the app
  starts, a wake arrives, the user acts). The one thing is a wake that is
  not proved: a node tries it again, three tries at most in all (§6.3).

## 2. Addresses

| Who | Address | Reached by | Announced |
|---|---|---|---|
| Node | `rfed.link`, under the node's identity | links | at start, then every 65 minutes |
| Node | `lxmf.propagation`, as stock LXMF has it | as LXMF | as LXMF |
| Device | `rfed.notify`, under the device's alias (§6.2) | single packets | only by a device that hosts it (§6.5): as it starts to, then every 65 minutes |
| Push bridge | `rfed.push`, under the bridge's identity | single packets, and links | at start, then every 65 minutes |

65 minutes is for Reticulum 1.6. A node on it forgets a path that nobody has
used for 105 minutes, and counts an announce that comes less than an hour after
the last one against the address. Over an interface slower than 25 kbit/s it
keeps the path ten times as long, so a node that only sends over LoRa can
announce every 6 hours (`announce_interval_minutes`, §10).

A node has one RFed address, for links: "heavy link for heavy use". A
device has one RFed address, for wakes: "light weight notify for light
weight use". A device has no inbox and no other RFed address.

The app_data of a node's link announce is a msgpack array:

    [ bin name, uint | nil cost, uint version, bool backup ]

`name` is the node's display name in UTF-8. `cost` is the stamp cost of a
channel post (§4.2), `nil` when the node asks none. A device learns it
here, as LXMF learns a stamp cost: from the announce. It is second in the
array, where the announce of an LXMF address has its cost. `version` is 3,
and a device or node of this standard uses only nodes that announce 3.
`backup` says whether the node takes backup registrations (§7).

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
   nothing else until the hello is answered. (A device that only wants to
   be forgotten sends `/forget` in its place, §3.6.)
2. A node answers any device request on a link whose caller it does not
   know with `[false, "no_identity"]`, at once. It never handles such a
   request as anonymous and never stays silent.
3. A device that is answered `no_identity` closes the link. That attempt
   has failed.
4. Reticulum takes in an identify before the request sent behind it, so
   the hello finds the caller known. It hands each request to the node by
   itself: two requests that are on their way together may be handled in
   either order, each as a whole. A device that needs one handled before
   the other waits for the first one's answer.
5. Until its hello has been answered `true`, a device is refused everything
   else with `[false, "no_hello"]`, except `/forget`.

**What proves the caller.** Reticulum's identify carries the device's
public key and a signature, made with the device's private key, over this
link's id followed by that key. Reticulum checks the signature, and only
then does the node know a caller on the link. The proof is good for this
link alone: the link's id is part of what is signed, and the packet is
encrypted with keys that only the two ends of this link hold. So a request
on an identified link comes from the device that proved itself on it. A
node takes the caller from nothing else: no payload names the caller, and
every new link starts with none. A link has one caller, the first identity
proven on it: a later identify on that link changes nothing.

The link's identity serves every request: no payload carries the caller's
key or a signature by it. The one signature left proves a second key
(§5.1).

A device may keep the link open to get deliveries as they arrive (§3.4),
or close it when it has what it came for. A device on a low data rate
connection (§6.5) closes it.

### 3.2 The hello

`/hello` data: `[active, since]`.

- `active`, a bool: `true` asks the node to serve the device, `false` to
  keep its registration silent (the backup registration, §7.1).
- `since`, a uint or `nil`: a number of seconds, given with the hello that
  activates a backup registration (§7.3), and `nil` at any other time.

The node:

1. records the device's registration here as active or silent (the last
   hello decides);
2. makes this link the device's link at this node: live deliveries go to it
   from now on, and an earlier link of the same device is closed. A push
   still unconfirmed on the earlier link counts as not delivered, and the
   device is not woken for it: this answer counts what waits (list 4 and
   position 5);
3. renews everything the device has registered here (§10);
4. if the hello makes a silent registration active and gives `since`,
   queues what arrived here for the device in that time (§7.2). At any
   other hello `since` is ignored;
5. answers. It starts no delivery: the device pulls what the answer lists.

The answer, by position:

    [ true,
      [ [bin(16), bool], ... ],           1  the device's channels here, each with its wake flag
      [ [bin(16), bool], ... ],           2  its Distro Addresses here, each with "the node holds this Distro's announce"
      [ [bin(16), bin(16) | nil], ... ],  3  its relays: wake address, and the bridge it goes through
      [ [bin(16), uint], ... ],           4  waiting: a channel hash or Distro Address, and how many items are queued for the device
      uint,                               5  LXMF messages held for its Device Address
      uint | nil ]                        6  a VIP's own stamp cost of a post (nil: the announced cost applies)

Costs are not told here. A device reads the cost of a post from the node's
announce (§2), and LXMF's cost, its flexibility and its size limit from
the node's `lxmf.propagation` announce (§8). Position 6 is the
one thing an announce cannot say: the cost of a device in the VIP tier
(§10), with 0 for "no stamp asked". A VIP is told it at every hello,
active or silent.

Refusals: `no_identity`; `is_distro` (the caller's own LXMF address is a
Distro Address registered here); `no_backup` (§7.1);
`invalid`.

The device compares lists 1 to 3 with its own and sends only the
differences: a subscription the node has lost, a row the device no longer
wants. It pulls each entry of list 4 that it still wants, and fetches from
LXMF when 5 is not zero. Nothing else is said at a start, except a Distro's
announce when one is due (§5.2).

A device tells the entries of list 4 apart by lists 1 and 2 of the same
answer, or by its own record. It pulls a channel's with `/channel/pull`,
and the Distros' all at once with one `/distro/pull` (§4.4, §5.4). An
entry that is in neither list is left from a subscription or a
registration that has ended, and what is queued under it stays until it
expires (§3.5, §10). A device with no record of it, after a reinstall or
with an identity brought from another device, leaves it to expire.

### 3.3 Requests

A request is a Reticulum link request: a path, and one msgpack value as
data (`nil` when there is nothing to say). One too large for a packet
travels as a Resource, as Reticulum does by itself. Every answer to a
device is an array that starts with a bool: `[true, ...]`, or `[false,
reason]` with the reason as a str. The one exception is what LXMF answers
to `/propagation/get` (§8). Any request can also be refused with
`no_identity`, `no_hello`, `invalid` (the data is not what this standard
describes) or `failed` (the node could not store what it was given).

From a device to the node:

| Path | Data | Answer when accepted | Other refusals | § |
|---|---|---|---|---|
| `/hello` | `[bool active, uint since or nil]` | see §3.2 | `is_distro`, `no_backup` | 3.2 |
| `/channel/subscribe` | `[bin(16) channel, bool wake]` | `[true]` | `not_allowed`, `is_distro` | 4.1 |
| `/channel/unsubscribe` | `bin(16)` channel | `[true]` | | 4.1 |
| `/channel/publish` | `[bin(16) channel, bin post, bin(32) stamp or nil]` | `[true]` | `stamp_invalid`, `too_large`, `is_distro` | 4.2 |
| `/channel/pull` | `bin(16)` channel | `[true, [bin post, ...], bool more]` | | 4.4 |
| `/distro/register` | `[bin(64) Distro public key, bin(64) signature]` | `[true]` | `bad_signature` | 5.1 |
| `/distro/unregister` | `bin(16)` Distro Address | `[true]` | | 5.1 |
| `/distro/announce` | `[bin announce, bool ratchet]` | `[true]` | `not_registered`, `bad_signature` | 5.2 |
| `/distro/pull` | `nil` | `[true, [bin message, ...], bool more]` | | 5.4 |
| `/distro/sync` | `bin` marked message and stamp | `[true]` | `not_registered`, `stamp_invalid`, `too_large` | 5.5 |
| `/notify/register` | `[bin(64) alias public key, bin(16) bridge or nil]` | `[true]` | `not_allowed`, `too_many` | 6.2 |
| `/notify/unregister` | `[bin(16) wake address, bin(16) bridge or nil]` | `[true]` | | 6.2 |
| `/propagation/upload` | LXMF's upload, `[float timebase, [bin message]]` | `[true]` | `stamp_invalid`, `too_large` | 8 |
| `/propagation/get` | as LXMF's `/get` | as LXMF's `/get` | as LXMF | 8 |
| `/backup` | `nil` | `[true, bin(16) node or nil]` | | 7.2 |
| `/forget` | `nil` | `[true]` | | 3.6 |

From the node to a device, on the device's link (§3.4):

| Path | Data | Answer |
|---|---|---|
| `/channel/delivery` | `[bin(16) channel, bin post]` | `[true]` |
| `/lxmf/delivery` | `bin`: one LXMF message, for the Device Address or for a Distro the device is registered under | `[true]` |

From one node to another: `/node/offer`. It needs no hello. The calling
node identifies, and is answered only when it is one of the answering
node's peers; §9.2 has the rule and the form. What the peer wants of an
offer is then handed to it as a Resource, with no request (§9.2).

### 3.4 Live delivery and its proof

A device holds its link at a node from its hello until Reticulum reports
that link closed. To a device that holds its link the node sends each new
item as a request on that link. There is no sign-up per channel and no
filter. A device whose registration is silent is sent nothing (§7.2).

The device's `[true]` is the proof of delivery. Anything else (`[false,
...]`, no answer within Reticulum's own request timeout, the link closing
first) means the item was not delivered, and the node goes on as if the
device held no link (§4.3, §5.3, §8). A device refuses with the node's own
reasons (§3.3): `[false, "failed"]` when it cannot keep the item, and
`[false, "invalid"]` when the data is not what this standard describes.
The node writes the answer in its log and treats every refusal alike. A
push is never sent a second time on the link. Two pushes may reach a
device in either order, since Reticulum hands each request over by itself
(§3.1).

An item can reach a device twice: pushed and then pulled, or from its home
node and from its backup node. A device knows an item by its hash, the one
a wake names (§6.3).

### 3.5 Pulling what is queued

What could not be delivered live waits in the node's queue under the device
(§10). `/channel/pull` and `/distro/pull` take it, oldest first, in pages
of at most 25 items (§10) and 1,048,511 bytes, the items counted as
msgpack packs them. An item that does not fit ends the page, and one
larger than a page goes alone. `more` is true when something is left for
the same pull.

A page that holds anything is sent as a Reticulum Resource whatever its
size, and the node takes those items off the queue when the Resource is
proven. If it is not proven they stay queued, at the front. An empty page
is an ordinary answer.

An item leaves the queue only when a pull has delivered it, when it
expires, or by the queue's limits (§10). Ending a subscription or a
registration, by request or by expiry, deletes nothing that is queued: a
pull hands it over whatever the device still has registered here.

### 3.6 Forget me

`/forget` (data `nil`) ends everything the caller has registered at the
node, at once: its subscriptions, its registrations under Distros and its
relays. From then on the node queues nothing new for the device and cannot
wake it. With nothing registered, its registration at the node lasts only
while the device holds its link there: a hello on that link still finds
it, and when the link closes it ends (§7.1). A device may send `/forget`
in place of its hello; if it then holds no link there, its registration
ends at once. The node answers `[true]`, also when nothing was
registered.

Nothing that waits for the device is deleted. What is queued for it stays,
and can be pulled until it expires (§3.5). What LXMF holds for its Device
Address is LXMF's.

A device sends it to a node it gives up (§7.3). At a bridge, `/unregister`
forgets the push token (§6.4).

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

`/channel/unsubscribe` `channel` ends the subscription. It answers `[true]`
also when there was nothing to end.

The node keeps a subscription; it is not sent again at a start. It ends 30
days after the device's last hello at the node (§10).

### 4.2 Posting

`/channel/publish` `[channel, post, stamp]`. The caller need not be
subscribed. `stamp` is a stamp of 32 bytes for the post, made as LXMF 1.1
makes a stamp, with a workblock of 16 blocks:

    hash      = SHA-256(channel (16 bytes) | post)
    block n   = 256 bytes of HKDF-SHA256 (RFC 5869) of hash, with the salt
                SHA-256(hash | n), n written as a msgpack unsigned int,
                and no info
    workblock = block 0 | block 1 | ... | block 15
    value     = the number of leading zero bits of
                SHA-256(workblock | stamp); 0 when stamp is nil
    valid when  value >= cost - flexibility

LXMF 1.3 gives a stamp's worth in fractions of a bit. Its whole part is
`value`.

`cost` and `flexibility` are those of the caller's tier (§10). The device
takes `cost` from the newest announce of the node it has heard (§2), or,
in the VIP tier, from its hello's answer (§3.2). A missing stamp is worth
0, so `stamp` may be `nil` wherever the cost less the flexibility is 0 or
less: where the node asks the caller no cost, and where it asks one no
higher than the flexibility. The node refuses a stamp worth too little,
a missing one among them, with `stamp_invalid`, a post of more than
1,000,000 bytes with `too_large`, and a hash that is a Distro Address
registered at it with `is_distro`. A device refused with `stamp_invalid`
asks the network for the node's announce before it stamps another post:
the cost may have changed.

The node stores an accepted post with its stamp, answers `[true]`, and
fans it out. The post's id is the first 16 bytes of
SHA-256(channel | post), so it is the same at every node. A post whose id
the node remembers (§10) is answered `[true]` and is not stored or fanned
out again. The node looks for the id last: a post it would refuse is
refused, remembered or not. Of a post it still holds, the node keeps the
stamp it stored first.

The stamp stays with the post because every node the post reaches checks
it again, at the cost that node announces (§9.3). A post stamped for less
goes no further than the nodes that ask no more. So a device that is
asked less than its node announces, or nothing, may still stamp at the
announced cost or above: the node keeps whatever stamp it is given.

### 4.3 Channel Fanout

For each device subscribed to the channel at this node, the poster's own
device included:

    if the device holds its link here:
        push /channel/delivery; done when it answers [true]
    otherwise, or when the push is not confirmed:
        queue the post for the device under the channel
        if its subscription has the wake flag: wake it (§6)

A device whose registration here is silent is handled as §7.2 says. A post
that arrives from another node is fanned out the same way, once its stamp
has passed this node's own check (§9.3).

### 4.4 Pulling

`/channel/pull` `channel` answers the caller's queued posts of that channel
(§3.5). The caller need not be subscribed any longer.

## 5. Distros

A Distro is an LXMF identity that a user's devices share. Its
`lxmf.delivery` address is the Distro Address. Others send it ordinary LXMF
messages through propagation; no device answers at that address itself.
The node hands each message to every device registered under the Distro. A
Distro's identity is never used as a device's.

Channels and Distros are separate systems. At a node a hash is one or the
other, never both: a Distro Address registered at a node cannot be
subscribed to or posted under (§4), and what arrives for it goes to the
Distro Fanout only. A subscription made under a hash before it was
registered here as a Distro Address stays, and gets nothing more.

### 5.1 Registering a device

`/distro/register` `[Distro public key, signature]` registers the caller
under the Distro. `signature` is the Distro identity's signature over the
caller's own 64-byte public key: it proves that a holder of the Distro's
key wants this device in. The node checks it against the public key of the
link's identity and refuses with `bad_signature`. A Distro public key that
is the caller's own key is `invalid`. This is the only signature in any
payload.

`/distro/unregister` `Distro Address` removes the caller from the Distro at
this node. A device removes only itself.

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

An announce shorter than this layout, or longer than the 464 bytes a
Reticulum packet carries, is `invalid`. The node checks that the caller is
registered here under the address the public key gives (`not_registered`),
that the name hash is that of `lxmf.delivery`, and that the signature is
valid as Reticulum checks an announce (`bad_signature`). It keeps one
announce for a Distro, the one accepted last whatever the time inside it,
and sends it into the network unchanged: when the node starts, and again
106 minutes after it last sent one, for as long as a device is registered
under the Distro. A node that announces itself less often than that (§2)
repeats it at that interval.

The node sends an announce at once, too, when it tells the network
something new: the Distro's first, one with another ratchet or another
app_data than the last one sent, and the first with a network stamp. Each
device of a Distro hands in an announce of its own, so most of them tell
what the last one told, and those wait for the repeat. Reticulum 1.6 takes
in six announces of an address that come less than an hour apart and
refuses the next. So once six have gone out, each less than 65 minutes
after the one before, a new one waits for the repeat as well.

A device on Reticulum 1.5 makes its announces without a network stamp, and
Reticulum 1.6 drops those. An announce without a stamp does not take the
place of a stamped one that tells the same.

What the node sends is a new announce packet with that data, on each
interface Reticulum would announce one of the node's own addresses on. To
the network the Distro Address then lies where the node is, and messages
for it come to the node's `lxmf.propagation` by LXMF's own ways. The node
answers no path request for a Distro Address. A transport node that has
heard the announce does, as for any address.

Reticulum takes in an announce it has heard before only where it no longer
holds a path to the address. It holds a path for about a week after it
last heard from the address. Reticulum 1.6 drops one that was never used
sooner: after 12 minutes at an instance that runs no transport and after
1 3/4 hours at a transport node, ten times that on an interface slower
than 25,000 bits a second. A path is used when a packet is sent or passed
on along it. So the node's repeats bring a Distro back where it has been
forgotten, and change nothing where it is still known. They come a minute
after a transport node on Reticulum 1.6 has forgotten it. A repeat ends at
the first transport node that still holds the path: one on Reticulum 1.5
holds it for the week, and the nodes behind it hear of the Distro again
only with a device's next new announce. Only a new announce
is taken in everywhere, and only a device can make one. Reticulum counts
an announce as new only when the time inside it, in whole seconds, is
later than that of the last one it took in: of two that a device makes
within one second, the network keeps the first.

A node's repeats leave one after the other. Reticulum holds back announces
that arrive that fast when they are of addresses it does not know, and
takes them in later (Reticulum 1.6.2: after a quarter of a minute or more,
one every 5 seconds, holding at most 64 for an interface). So a forgotten
Distro comes back a little after the repeat, and where a neighbour has
forgotten more than 64 at once, the rest come back with later repeats.
Reticulum does not slow a node's own announces on their way out: a node
sends every announce it keeps on each of those interfaces, a slow one
included.

Since Reticulum 1.6.2, an instance takes in no announce without a stamp
worth its destination cost (23.5 by default). The stamp is part of the
app_data the announce signs, so a node cannot add one to a Distro's
announce: the device that makes the announce stamps it, or those
instances never take it in.

A device makes a new announce and hands it in:

- after registering, when the hello says the node holds none (list 2);
- whenever what the announce says changes;
- at a hello, when a day or more has passed since it last handed one in at
  this node.

At any other start it hands in none. What the announce's app_data says is
between clients.

### 5.3 Catching a message, and the Distro Fanout

A node sees LXMF messages as a propagation node does (§8). A message whose
destination (its first 16 bytes) is a Distro Address registered here is
taken by RFed: LXMF does not keep it and does not offer it to LXMF peers.
LXMF has checked its propagation stamp by then, and hands RFed the message
and the stamp apart. RFed stores both. The message's id is the first 16
bytes of SHA-256 of the message without the stamp, so it is the same at
every node. A message whose id the node remembers (§10) is not stored or
fanned out again.

RFed takes what arrives while the address is registered here. A message
LXMF stored for the address before that stays in LXMF's store, where a
device that holds the Distro's identity can fetch it as any LXMF client
does.

Distro Fanout, for each device registered under the Distro at this node:

    if the device holds its link here:
        push /lxmf/delivery; done when it answers [true]
    otherwise, or when the push is not confirmed:
        queue the message for the device under the Distro
        wake it (§6)

A device whose registration here is silent is handled as §7.2 says. Distro
messages travel between nodes by node peer sync (§9), each with its
stamp, to every node where the Distro has a device. Each of those nodes
checks the stamp again and then fans the message out (§9.3).

### 5.4 Pulling

`/distro/pull` answers the Distro messages queued for the caller, of every
Distro at once (§3.5). Each message starts with its Distro Address. Distro
Sync messages are among them, each without its mark (§5.5).

### 5.5 Distro Sync

Distro Sync is what a device sends to its own Distro so that the user's
other devices have it too. It goes straight to RFed, not through LXMF's
upload. It is an ordinary message for the Distro with a mark in front
that says: do not wake for this.

`/distro/sync` takes one `bin`:

    mark (16) | Distro Address (16) | encrypted part | stamp (32)

`mark` is the 16 ASCII bytes `rfed.distro.sync`. After it comes one LXMF
message addressed and encrypted to the Distro, as LXMF would upload it.
`stamp` is a propagation stamp (§8) over the mark and the message
together, valid at `cost`.

`cost` is what the node's `lxmf.propagation` announce asks, less LXMF's
flexibility, as for a message a device uploads (§8). The node refuses a
stamp that does not pass with `stamp_invalid`. The caller must be
registered here under that Distro (`not_registered`), and the message
with its stamp, without the mark, may not be larger than the node's LXMF
limit, the one its `lxmf.propagation` announce gives (`too_large`). That
is what §8 measures of an upload.

The stamp covers the mark. So no node can put the mark on a message or
take it off: either needs a new stamp, and makes another message with
another id.

The node stores the marked message with its stamp. Its id is the first 16
bytes of SHA-256(mark | message), so it is the same at every node. A
message whose id the node remembers (§10) is answered `[true]` and is not
stored or handed on again; the node looks for the id last, as with a post
(§4.2). The node hands the message, without the mark, to the Distro's
other devices here, not back to the caller:

    if the device holds its link here:
        push /lxmf/delivery; done when it answers [true]
    otherwise, or when the push is not confirmed:
        queue the message for the device under the Distro
        wake it only if it now has 64 or more messages of this Distro
        waiting, or the node's queue holds three-quarters or more of all
        the entries it may (§10)

The first count is of what waits for the device under the Distro: messages
for the Distro and Distro Sync messages together, the new one included.
The second is of the whole queue, all devices together. While either
bound is met, each further Distro Sync message brings a wake.

So a user's own traffic wakes none of their devices; they fetch it at
their next start or wake. The mark travels with the message to other
nodes (§9). Each of them checks the stamp as it does any item's (§9.3)
and hands the message on in this same way, to every device of the Distro
it has.

No node keeps the sender with a message. So a device's backup node can
hand it its own Distro Sync message: one that node peer sync brings while
the backup is activated, and any at a hello with `since` (§7.2). The
device knows its own message by its hash.

## 6. Notify: wakes

A wake is one packet that tells a device holding no link to open one and
fetch. It carries no content. Whoever takes it in proves it, as Reticulum
proves a packet. A wake that is not proved is tried again, with the path
to its relay asked for afresh after the first failure, and after three
tries it is given up. The node says each failure in its log (§6.3).

### 6.1 When a node wakes a device

| What arrived for the device | It holds its link and confirms | Otherwise |
|---|---|---|
| An LXMF message for its Device Address | nothing more | wake |
| A message for its Distro | nothing more | queue, wake |
| A Distro Sync message from another of the user's devices | nothing more | queue; wake only at the bounds of §5.5 |
| A post in a channel it subscribes to | nothing more | queue; wake only if the subscription has the wake flag |

A wake goes to each of the device's relays. A device with no relay is not
woken. For a device whose registration is silent, nothing is queued or
sent at all (§7.2).

Wakes for a device are coalesced: one wake stands for every item that
comes due for the device before the wake leaves, which is when its first
packet is sent. Items that come due together, such as the items of one
hand-over from a peer, make one wake. A node has at most two wakes on
their way to a device: one that has left, and one waiting behind it. A
wake that has left is on its way until each of the device's relays is
done with it: the wake was proved there, its three tries went unproved,
or no path to the relay came (§6.3). The first item that comes due after
it left makes the wake that waits, every later item joins that one, and
the waiting wake leaves when the one before it is done. An item that
joins a wake brings no wake of its own. It waits for the device like any
other item, and the device collects it at its next hello. So however
much arrives for a device, a node has at most two wakes on their way to
it, and a device whose relays never prove a wake costs the node no more
than that.

A node that stops sends no wake for a push still unconfirmed at that
moment, and none at its next start: what was on its way waits, and the
device's next hello counts it. Nor does a node that stops keep a wake it
has not finished, or one that waits (§6.3).

### 6.2 The alias and the relays

A device makes one identity for wakes alone, its **alias**, and keeps it.
The alias is never the device's own identity, and only the node can tie
the two together. The device's wake address is `rfed.notify` under the
alias.

`/notify/register` `[alias public key, bridge]` registers a **relay**: a
way to reach the device with a wake.

- `bridge` `nil`: the wake goes straight to the wake address, as a packet
  over the network. Only for a device that hosts its wake address (§6.5).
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

A relay is a wake address with a bridge, or with none. One the node
already keeps is answered `[true]` and stays one relay, and
`/notify/unregister` for one it does not keep is answered `[true]`. An
alias public key that is the caller's own key, or 64 bytes that are no
key, is `invalid`.

A node takes a relay as it is given. It does not look whether the bridge
exists or whether the device hosts its wake address, and nothing tells the
device that a relay leads nowhere: no wake comes through it. The node's
log shows a relay whose wakes are not proved (§6.3). It does not show a
bridge that holds no token for the wake address: such a bridge proves
the packet and sends no push (§6.4).

There is no relay for a channel: "wake me for this channel" is the flag on
the subscription (§4.1).

### 6.3 The wake

    wake = [ bin(16) node, bin(32) message, bin(16) channel or nil ]

- `node`: the link address of the node that sends the wake. The device
  links to that node to fetch.
- `message`: the hash of the item the wake is for, the first of them for a
  wake that stands for several (§6.1). For an LXMF message (for
  the device or for its Distro) it is LXMF's transient id, the hash of the
  message without its propagation stamp, and without the mark of a Distro
  Sync message (§5.5). For a post it is the hash of `channel (16) | post`.
- `channel`: the channel, for a post; `nil` otherwise.

The node encrypts the packed wake to the alias, so that only the device
can read it. A wake is one packet either way: the largest, a post's
through a bridge, is 199 bytes of the 383 an encrypted packet carries.

- **Straight to the device.** The wake is the packet, sent to the wake
  address. Reticulum encrypts it as it does any packet to a single
  destination: to the ratchet of the wake address's last announce when
  that announce had one, and to the alias's own key when it had none.
- **Through a bridge.** The node encrypts the wake to the alias's own key
  and to no ratchet (Reticulum's `Identity.encrypt`), so that the device
  opens it with the alias alone, whatever it has announced. It sends the
  bridge one packet,

      [ bin(16) wake address, bin(16) id, bin encrypted wake ]

  where `id` is the first 16 bytes of the hash of `wake address (16) |
  message (32)`. Where the key the node knows for that address does not
  make it an `rfed.push` address, the node sends nothing and gives the
  wake up.

**The proof.** Every wake packet asks for Reticulum's proof. Whoever holds
the address the packet was sent to signs the packet's hash with that
address's key and sends the signature back, and Reticulum at the node
checks it. A bridge proves every packet that reaches `rfed.push` (§6.4),
and a device every packet that reaches its wake address (§6.5). The proof
says that the packet arrived, and nothing more.

**Trying again.** A wake that is not proved is tried again, and has three
tries at most (Appendix B, item 18). It is the one thing a node sends
again by itself, the one exception to the rule that a send which fails is
not sent again. Every time in it is Reticulum's own, or a multiple of one:
a node sets none, and so has no timeout of its own to lengthen.

    T = the time Reticulum gives try 1 for its proof

    try 1:  send the wake, asking Reticulum for its proof
        the proof comes             ->  the wake is done
        Reticulum reports no proof  ->  log it; drop the path to the relay
    try 2:  when T has passed since that failure and a path is known,
            send the wake in a new packet, asking for its proof
        the proof comes             ->  the wake is done
        Reticulum reports no proof  ->  log it
    try 3:  when 2T has passed since that failure,
            send the wake in a new packet, asking for its proof
        the proof comes             ->  the wake is done
        Reticulum reports no proof  ->  log "not delivered"; give the
                                        wake up

    whenever a wake has no path to its relay (as it comes due, or when a
    wait is over):
        ask the network for one, and go on when it is known
        none in Reticulum's own time for a path request
                                    ->  log "not delivered: no path";
                                        give the wake up

The path is dropped at the first failure, and the network is asked for
another only when the wait before the second try is over: that wait ends
with no path known, so the node asks then, and the second try goes when
the answer is in. A node does not ask at the failure. Told to drop a
path, Reticulum keeps it a moment more (up to a quarter of a second in
1.5.2), and a question that comes in that moment is answered from it. A
Reticulum that the node shares with other programs then answers the node
from the very path it was told to drop and asks no one, and all three
tries are lost (Appendix B, the last block).

A relay has a path when Reticulum has one to its address and, for a
bridge, the node knows the bridge's key. A relay whose path the node has
dropped has none, even where Reticulum still says it has one, until the
node has asked and Reticulum has handed it an announce of the relay's
address, or until Reticulum's own time for that asking is over. The node
notes the drop itself: a node that shares its Reticulum with other
programs keeps a table of paths of its own, which the drop leaves as it
was. The two times are Reticulum's. In stock Reticulum 1.5.2 they are:

| Reticulum's own time | In 1.5.2 |
|---|---|
| for a proof, after which it reports none | 6 s for the first hop, more on a slow one, and 6 s for each hop: 12 s to a relay one hop away |
| for a path request | 15 s (`PATH_REQUEST_TIMEOUT`), or what `medium_path_timeout()` gives where that is longer, as its own path discovery takes it: a full round trip of its largest packet on its slowest interface, and 6 s |

The two waits take their length from the first of these: T, the time
Reticulum gave try 1 for its proof, and twice T. Each counts from the
failure before it, and neither has a random part.

T is the time of the first try for both waits, also where a later try
goes by a longer or a shorter path. For the proof of each try Reticulum
gives its own time, by the path that try goes by. Its time for a path
request bounds each asking, not the wake as a whole.

So a relay that answers costs one packet and its proof. To a relay one
hop away on a fast link, a wake that is never proved goes out three
times, about 25 and 60 seconds after the first, and is given up about 75
seconds after it came due. Reticulum looks at its receipts once a second,
so each report of no proof comes up to a second and a quarter after the
time for that proof is over. A relay that has gone, with no one to
answer for its path, costs one wake and one path request, and the wake
is given up after about 39 seconds: 12 for the proof, 12 of waiting, and
15 for the asking. One that comes due with no path, and gets no answer,
is given up after 15. On a slow link each of these times is longer,
because Reticulum's are.

A wake that is given up is never sent later. The node says in its log
each try that was not proved and each wake it gives up, with the relay,
and nothing else follows: the relay stays, and the item waits and comes
with the device's next start or wake. A node keeps a wake it has not
finished in memory only, so a node that stops forgets it.

Three rules close what the steps leave open. A try that Reticulum cannot
send at all, so that there is no receipt to wait by, ends the wake at
once, and the log says so. A proof that comes after Reticulum has
reported none does not count: Reticulum has let the receipt go by then,
and the wake is tried again. And a receipt that Reticulum ends early,
because it keeps those of 1,024 packets at most, counts as no proof.

A node hands Reticulum no packet it has no path for: Reticulum would send
such a packet out of every interface. The answer to its asking is the
address's announce, from its host or from a transport node that has heard
it, and brings the path and the key together. Reticulum keeps no paths
over a restart in an instance that runs no transport: at such a node the
first wake for each relay after a restart waits for the answer.

Stock Reticulum (1.5.2) lets an instance that runs no transport give that
answer too, from an announce it has heard, with itself named as the way,
and such an instance carries nothing that is sent that way. A node that
takes the answer sends its wakes for that address there, where they end,
and no proof comes. After the first such try the node drops that path and
asks afresh, as above, and an announce of the address's own that reaches
the node puts it right too. It was met between two nodes that are joined
to each other and each to the same bridge, with no transport node among
them, when a wake was still sent once (Appendix B, the run across two
computers). Forced again with the three tries, on one computer and
across two, the first try was lost and the second was proved every time:
the answer to the fresh asking was the bridge's own announce. That a
node is misled a second time by that answer was not seen, and nothing
rules it out. Such a wake ends "not delivered" after its three tries,
and the next one starts anew.

A device that gets a wake decrypts it with its alias. If `node` is its home
node or its backup node, it opens the link there, says hello and pulls
what the answer lists. Any other wake it ignores. A wake can come more
than once, when it arrived and its proof did not. A later one asks
nothing new of the device: it holds the link already, or it opens it and
finds nothing to pull.

### 6.4 Push bridges

A push bridge holds Apple's or Google's keys so that no node has to. It has
one address, `rfed.push`, and announces it with no app_data (§2).

A device registers its push token on a link to that address. It identifies
with its alias (Reticulum's link identify, proven as §3.1 says) and sends:

| Path | Data | Answer |
|---|---|---|
| `/register` | `[str token, str environment or nil]` | `[true]` |
| `/unregister` | `nil` | `[true]` |

The bridge files the token under the wake address of the link's identity,
so only the holder of the alias can set or move it. A second `/register`
puts its token in place of the first, and `/unregister` where no token is
filed is answered `[true]`. `environment` is `"sandbox"` or `"production"`
for Apple and `nil` for Google. A bridge takes the token as it is given:
any str, without looking whether Apple or Google would take it.

A request on a link with no identity is refused with `[false,
"no_identity"]`, whatever its data. Data of another form is refused with
`[false, "invalid"]`. A bridge that cannot store or remove the token
answers `[false, "failed"]`.

A token ends one year after it was last registered, or when Apple or
Google reports it dead. A bridge looks at a token's age when a wake comes
for it, and removes the token then if its year is over. It sweeps nothing:
a token no wake comes for stays in its file.

A bridge sets `rfed.push` to prove all (Reticulum's `PROVE_ALL`), so that
Reticulum proves every packet that reaches the address and opens there,
whatever it holds and whatever the bridge does with it. The proof tells a
node that its packet reached the bridge (§6.3). It does not say that a
push was sent: a wake for an address the bridge does not know is proved
like any other.

For each wake packet (§6.3) whose wake address it holds a token for, the
bridge sends one push. The push carries `id` as 32 hex characters in
lower case, and `wake` as base64 in the standard alphabet with its
padding. A message woken for by both the home node and the backup node
has one `id`, so that it shows once. A wake that reaches a bridge more
than once, because it arrived and its proof did not (§6.3), makes a push
each time, all with that one `id`. The bridge sends each push once. It
drops a wake for an address it does not know, a packet of another form,
and a wake packet that comes on a link. It can read neither the device's
address nor what the wake is for.

A bridge sends each push through Apple's or Google's service, in the way
that service asks, and the push carries:

    Apple    body    { "aps": as the bridge's settings have it,
                       "rfed": { "id": id, "wake": wake } }
             header  apns-collapse-id: id
    Google   a data message with the two fields "id" and "wake"

Apple shows one notification for one collapse id. A Google data message
is shown by the app, which shows one notification for one `id`. For a
sandbox token Apple's bridge sends the push to each of Apple's two hosts,
once. An Apple bridge refuses an `environment` that is
neither of the two with `invalid`. A Google bridge does not read it.

### 6.5 A device's own wake address

A device hosts its wake address, and registers a relay with no bridge, in
two cases:

- it has a mesh radio set up (an RNode or an RTNode): the radio is enough,
  whatever else the device is connected through;
- its connection to the node is a **low data rate connection**.

A device judges its connection at each start, by the node's response time:
the round trip Reticulum measures as the device's link to the node comes
up. Over 1 second is a low data rate connection; 1 second or less is a
fast one. The 1 second sorts connections. It is not a deadline, and
nothing waits on it.

Such a device announces the wake address as it starts to host it, and
every 65 minutes after that, as §2 has it for the other addresses: nobody
uses the path to it between two wakes. A path request for the address
Reticulum answers by itself (§6.3). A wake then reaches the device as one
packet, with no bridge and no internet. It may have a relay through a
bridge as well.

The device sets its wake address to prove all, as a bridge does its own
(§6.4), so that Reticulum proves each wake that reaches it. On a radio
that is one more packet for each wake: the proof is a signature of 64
bytes, as stock Reticulum sends it.

Every other device is woken only through a bridge: an app that sleeps on
Wi-Fi or mobile data holds no connection a packet could reach it on. A
device that is no longer in either case removes its relay with no bridge.

## 7. Backup

The aim is no single node whose loss cuts a device off. The app arranges
it: besides its home node it registers with a second node, its backup
node, and it is the app that turns to the backup when it finds the home
node down. No node watches another, and nothing is copied from node to
node. Backup is on by default at both ends.

### 7.1 The backup registration

A device's registration at a node is **active** or **silent**, and its
hello says which (§3.2):

- **Active.** The node serves the device as §4 to §6 say. This is the
  registration at the home node.
- **Silent.** The node keeps everything for the device, but queues
  nothing for it, pushes nothing to it and wakes it for nothing. This is
  the **backup registration**: the registration at the backup node, until
  the app activates it.

"Keeps everything" is what a home node keeps: the device's subscriptions,
Distros and relays, which the device registers here as it does at home,
and what arrives for them, which the node syncs (§9) and stores as it does
for its own devices.

A silent registration takes every request an active one takes: the device
registers, removes and pulls there as at its home node. Silence is only
about what the node queues for the device and sends it.

The app **activates** the backup registration with an active hello when it
finds its home node down, and makes it silent again with a silent hello
when the home node is back (§7.3). The state belongs to the device at that
node and covers everything it has registered there. The registration lasts
while the device holds its link there or has anything registered there
(§10). Once it has ended the node keeps nothing of the registration: the
device's next hello there is a first hello, and makes no silent
registration active. What waits for the device stays until it is pulled
or expires (§3.6).

A node is not told which node is a device's home node, and does not watch
it. So from the moment a home node goes down until the app next finds it
down, nothing wakes the device. That break is accepted (Appendix B). No
message is lost in it: what arrived meanwhile is handed over when the app
activates the backup (§7.2). From then on the backup node serves the
device as its home node did, wakes included, until the app makes the
registration silent again.

A node whose settings say `backup = no` announces `backup` false and
refuses a silent hello with `no_backup`. A refused hello changes nothing:
an active registration the device has there stays active. A node whose
`backup` is switched off keeps the silent registrations it has until they
end by themselves (§10).

### 7.2 What a node does

    node, when something arrives for a device registered here:
        if its registration is silent:
            keep it in the store, nothing more
        else if the device holds its link here:
            deliver it on the link
        otherwise, or when that delivery is not confirmed:
            queue it, and wake the device as §6.1 says
                                                (the wake names this node)

    node, at a hello that makes a silent registration active:
        queue what arrived here for the device in the last `since` seconds
        (the answer lists it as waiting, and the device pulls it)

    node, at a hello that makes an active registration silent:
        queue and wake nothing more for the device
        what is queued stays until it is pulled or expires

"Arrives" covers every way in: a post made here, a message caught here, and
what node peer sync brings. A node syncs the channels and Distros of its
silent registrations like those of its active ones. It keeps the time each
item arrived, to know what arrived in the last `since` seconds. An LXMF
message for a Device Address needs no queue: LXMF holds it for
`/propagation/get`, and the hello's answer says how many it holds.

At a hello that makes a silent registration active, the node goes by the
device's channels and Distros as they stand at that hello, and by when
each item arrived here. It queues every post of those channels and every
message of those Distros, Distro Sync messages among them, that arrived no
earlier than `since` seconds before the hello and is not in the device's
queue already. The node keeps no record of what a device has had, and no
time for a subscription or a registration. So it queues an item the device
had from it before, and one that arrived before the device subscribed.
`since` 0, or `nil`, queues nothing. Where more arrived than the device's
queue may hold (§10), the newest are queued. An entry queued this way
waits its 7 days (§10) from that hello.

A push that is on its way when a hello makes the registration silent is
delivered if the device confirms it. If it does not, the item stays queued
and the device is not woken for it.

A device can get the same item from both nodes: what the home node had
queued when it went down waits there until the device pulls it, and the
backup node may hand over the same item. It can get one twice from the
backup node too, at a second hello with `since`. A device knows an item by
its hash (§3.4).

`/backup` (data `nil`) asks the node to name a backup node for the
caller. The node answers `[true, node]`, where `node` is the link address
of one of its peers (§9.1) whose newest announce, as Reticulum at the node
holds it, says version 3 and backup, and whose last round with this node
worked (§9.1), or `nil` when it has no such peer. A peer the node has had
no round with yet is not named, nor one whose last round failed: the
node named must be one that takes this node's items, and that its rounds
reach. A peer heard since the node last stored anything has had no round
yet, so it is not named until the node stores something and a round with
it works. Of the peers that may be named, the node names one listed in
its settings before one it has only heard, and of those the nearest: the
fewest hops, as Reticulum at the node knows them. It never names itself.
The node named gets the device's posts and
Distro messages by node peer sync (§9), and its chats by LXMF's own sync
(§8), as any node does, from the time the device registers there. The
node keeps no record of whom it named.

### 7.3 What the app does

    app, with backup on:
        home   = the node the user chose
        backup = with the automatic choice on, the node the home node
                 names (/backup, §7.2); with it off, the node the user
                 chose; kept until the user changes it or the home node,
                 or it answers no_backup

    app, with backup on, the automatic choice on, and no backup node:
        /backup at its home node, once an active hello there is
        answered: at a start, after the user changed the home node, or
        after the user switched the automatic choice on
        the node named is the backup from then on; nil leaves it none

    app, when its registrations change, and before they expire (§10):
        link to the backup node; hello, silent (active while the backup
        is activated)
        bring the backup node's lists in step with its own (§3.2)
        close that link, unless the backup is the node it is using

    app, started or woken:
        link to home, or to the node the wake names; hello, active; pull
        if the link to home cannot be made:
                            (the home node is down, as the app sees it)
            link to the backup; hello, active, with since = the seconds
            since the device last heard from its home node; pull
                            (the backup registration is now activated)
        post through the node it is linked to

    app, at the first hello the home node answers while the backup is
    activated:
        link to the backup; pull what is waiting; hello, silent

    app, when it gives up a node (another one chosen, or backup switched
    off):
        link to that node; hello, active or silent as it was there
        pull what is waiting
        /forget (§3.6), also when the hello was refused
        close that link: the registration there ends with it (§7.1)
    app, when the identity is removed from the app:
        link to each of its nodes; /forget; close that link
        /unregister at each of its bridges (§6.4)

The automatic choice is on unless the user switches it off. Every device
asks its home node: a phone's Reticulum takes no announce it did not ask
for, so a device does not pick a backup node from announces it hears.
With backup switched off in the app, it registers at no second node. At a
node the app cannot reach to say `/forget`, the device's registrations end
by themselves (§10).

One single point is left: the push bridges. Any node can wake a phone
through them, but if they are down none can. A device that hosts its own
wake address (§6.5) does not depend on them.

## 8. LXMF propagation

An RFed node is a stock LXMF propagation node. Its `lxmf.propagation`
address, its peers, its store, its stamps, limits and expiry are LXMF's,
and serve any LXMF client. RFed adds no element to LXMF's upload and
changes no LXMF message.

A propagation stamp is the last 32 bytes of what is uploaded. For the data
in front of it (an LXMF message, or for Distro Sync the mark and the
message together):

    hash  = SHA-256(data)
    value = the larger of
              the leading zero bits of SHA-256(workblock | stamp), with
                the workblock made from hash as in §4.2 but of 1000
                blocks: the form devices of this standard make, and the
                only one LXMF 1.1 takes;
              the leading zero bits of SHA-256(hash | stamp): the form
                LXMF 1.3 makes. LXMF 1.3 takes both.
    valid when value >= cost, and the data is longer than 112 bytes

The node asks a propagation stamp cost of 16 where its operator sets none:
LXMF 1.1's own, which any LXMF client stamps for. LXMF 1.3 asks 22.5 by
default, and at that cost the stamps today's apps make would not pass. The
node sets LXMF's flexibility to 8 where its operator sets none (§10). LXMF
then takes a propagation stamp worth 8 or more: from a device on the link,
from any LXMF client, and from another node in LXMF's own sync. A device
of this standard stamps at 8, the cost the announce asks less its
flexibility, as today's apps stamp for today's node; a stamp of 16 is 256
times that work. The 8 is LXMF's own setting, and not a rule of RFed's,
because LXMF carries a chat from one node to the next and hands a peer
only a message whose stamp is worth what that peer takes. Were RFed to
take a stamp of 8 on the link while LXMF asked 13, 16 less LXMF's own
flexibility of 3, LXMF would hand that message to no peer asking 13, and
the chat would stay at the node it was handed to (Appendix B, item 24).

On the link a device has the same two operations without a second link:

- `/propagation/upload` takes LXMF's upload value with one message, stamped
  at the cost the node's `lxmf.propagation` announce asks less the
  flexibility it gives, which a device reads from that announce. The node
  handles it as LXMF handles a client's upload and answers `[true]`, also
  for a message LXMF already holds. It refuses with `stamp_invalid`, with
  `invalid`, or with `too_large` when the message with its stamp is larger
  than the limit for one message that the node's `lxmf.propagation` announce
  gives. (At `lxmf.propagation` itself LXMF leaves that limit to the sender,
  and refuses only an upload larger than its limit for a whole sync.)

  A cost or a flexibility in that announce may be a fraction. A device
  rounds a fractional cost up and a fractional flexibility down, so that a
  stamp worth the cost less the flexibility always meets the node's own
  cost less its flexibility.
- `/propagation/get` is LXMF's `/get`: the same data and the same answers,
  LXMF's error numbers included. LXMF's answer is handed on as it is: a
  list of message ids, a list of messages, or a number. It is the one
  answer on the link that does not start with a bool. A refusal of RFed's
  own is `[false, reason]` here as everywhere, and a device knows it by
  that `false`.

What RFed does when LXMF takes in a message, from a device or from a peer:

1. The destination is a Distro Address registered here: RFed takes the
   message (§5.3).
2. Otherwise LXMF stores it as usual. If the destination is the Device
   Address of a device that holds its link here, the node pushes it with
   `/lxmf/delivery`. The message stays in LXMF's store either way, until
   the device's next `/propagation/get` reports it as had or LXMF expires
   it.
3. If that push is not confirmed, or the device holds no link, the node
   wakes the device (§6, §7.2).

The node pushes and wakes for a message once, when LXMF first stores it: a
message LXMF already holds is neither pushed nor woken for again.

LXMF does not know of a message RFed has taken. So each LXMF peer that
offers the node such a message hands it over once more; the node knows it
by its id, which it remembers after the message itself has expired (§10),
and hands it on to no one again. LXMF does the same with a message for an
address of its own.

The node has LXMF announce `lxmf.propagation` each time it announces
itself, as LXMF's own daemon does at its interval.

## 9. Node peer sync

Nodes pass channel posts and Distro messages to each other. A node offers
each peer what is new to that peer, once, and hands over what the peer
wants of it. With nothing new, no link is opened and nothing passes
between two nodes. LXMF propagation nodes sync this way, and RFed's own
sync does the same (Appendix B, item 17). Every item
travels with its stamp, and every node checks it for itself (§9.3), as
LXMF does with a message's stamp. Where this section leaves something
open, a node does as a standard LXMF propagation node does with its peers.

### 9.1 Peers and rounds

A node's peers are the nodes listed in its settings and the nodes whose
link announce (version 3) it has heard. A node whose settings say
`from_static_only` takes only the listed ones. A peer that is not listed
is forgotten as LXMF forgets a propagation peer: when the node has not
heard it for 14 days, counted from its last announce or from the last
round with it that worked. A listed peer is never forgotten. An announce
that answers a path request makes no peer and does not count as hearing
one, as with LXMF: the node asked for it itself. A node keeps its peers
over a restart, each with the wait that was running, with whether its
last round with the peer worked (§7.2), and with what is still to offer
it.

A listed address is the `rfed.link` address of a node of this standard.
Until the node knows the identity Reticulum has for the address, it asks
the network for the path and opens no link to the address. What it stores
meanwhile it keeps as still to offer that address.

For each peer a node keeps the ids of the items it has still to offer that
peer, as LXMF keeps a peer's unhandled messages:

    the node stores an item, whichever way it came:
        it is still to offer to every peer, but not to the one that
        handed it over
    a peer offers or hands the node an item the node holds:
        it is no longer to offer to that peer, which has it
    the node drops an item from its store:
        it is to offer to no peer
    a node becomes a peer:
        nothing is to offer to it
    a peer is forgotten:
        what was still to offer it is forgotten with it

So a new peer is offered what the node stores from then on, and nothing
from before. And what a peer has turned down, or has been handed, it is
not offered again (§9.2). A node therefore gets a channel's posts, and a
Distro's messages, from the time one of its own devices subscribes or
registers: what it turned down before does not come again.

These rules cross an item off for a peer only once that peer has offered
or handed it while the node holds it. So an item is now and then offered
to a peer that has it: when two nodes that both hold it offer it to each
other in the same moment, and when a node has asked two peers for it and
stores the first copy before the second has come. The peer does not ask
for it, and the offer costs one entry. LXMF's notes have both cases.

While something is still to offer a peer, the node runs a round with it:

    open a link to the peer's rfed.link
    identify with the node's own identity (Reticulum's link identify, §3.1)
    while something is still to offer the peer:
        /node/offer    what is to offer, the oldest first
                       the peer answers with the ids it wants
                       what it does not want is crossed off
        a hand-over    the wanted items, when it wants any, as one
                       Reticulum Resource on the link, with no answer
                       asked, as LXMF hands its messages to a peer
                       they are crossed off when Reticulum reports the
                       Resource complete
    close the link

What the node stores while a round runs goes with that round's next
offer. A node runs one round at a time with a peer. It starts its first
rounds once its own first announce has left: a peer that does not list it
knows it only from that. A node whose settings have it send no announce
at its start begins its rounds at its start all the same, and is refused
by the peers that do not list it until they hear it.

A round fails when the link does not come up, when it closes before the
round is done, when an offer fails or is refused, and when a hand-over
does not complete. What was not crossed off is still to offer. After a
failed round the node waits before its next round with that peer: 20
seconds, and twice as long after each further round that fails, up to an
hour. A round that works ends the doubling. Any announce of the peer,
also one that answers a path request, ends the wait, and the doubling
begins again from 20 seconds. So a node with no path to a peer asks the
network for it, counts that round as failed, and is back with the peer
when the answer comes, or at the end of a wait of 20 seconds. Reticulum
does not answer every one of many path requests that reach it in the same
moment: a node that asks for more than about ten at once is back with the
rest of those peers a round later.

No timer of the node's own ends a round. Reticulum does: a link that
closes, an offer that fails or is not answered within Reticulum's own
time, and a Resource that Reticulum reports as not complete. Reticulum
tells an asking node nothing when an answer too large for one packet
breaks off on a link that stays up. The answering node is told, and it
closes the link, which ends the asking node's round. When an answer of
one packet is lost on the way, Reticulum's own time for the offer ends
the round. Reticulum has no such time for an offer it sends in more than
one piece, which an offer of more than about 26,000 entries is: when no
answer to such an offer ever comes, the round stays open for as long as
the link is up (Appendix B).

### 9.2 The offer and the hand-over

A node offers and hands its items only to its peers, as an LXMF
propagation node does, and it answers an offer only to a peer. The
answering node takes the caller from the link's identity (§3.1) and works
out the link address that identity gives (`rfed.link`, §2):

    no identity on the link                       [false, "no_identity"]
    that address is not one of its peers (§9.1)   [false, "not_a_peer"]
    the peer is held off (§9.3)                   [false, "throttled"]
    data of another form                          [false, "invalid"]
    an error of the answering node's own          [false, "failed"]
    otherwise                                     the answer below

A node knows another as a peer once it has heard its announce, or by its
settings. So a node that has just started is answered by every node that
heard the announce it sent at its start. It refuses the others itself
until their announces reach it, unless its settings list them. Sync
between the two, in either direction, begins then.

`/node/offer`. Data: one entry for each item offered,

    [ [bin(16) hash, bin(16) id, uint value, bool distro], ... ]

where `hash` is the channel hash or Distro Address, `id` is the id of a
post (§4.2) or of a Distro message (§5.3, §5.5), and `value` is what the
item's stamp is worth, a whole number: a post's as §4.2 works it out, a
Distro message's as §8 does, and 0 for an item with no stamp. `distro` is
true for a Distro message, a Distro Sync message among them, and false for
a post.
The entries are in the order the items arrived at the offering node, the
oldest first.

Answer: `[true, [bin(16) id, ...]]`, the ids the answering node wants,
which may be none. It wants an entry when it does not remember that `id`
(§10: no item with it has arrived at the node in the last 180 days), and

    distro is false, and hash is a channel one of its devices subscribes
            to and no Distro Address registered at the node, and
        value >= the cost the node announces, less its flexibility (§10)
    or distro is true, and hash is a Distro Address one of its devices is
            registered under, and
        value >= the cost LXMF asks at the node for a propagation stamp,
                 less LXMF's flexibility

So a node does not ask for an item it would then refuse (§9.3). LXMF has
the same rule from the other side: a node does not offer a peer a message
stamped for less than that peer asks. `distro` is there because a hash can
be a channel at one node and a Distro Address at another (§5). Without it
a node would ask for items it cannot check, and would hold off (§9.3) a
peer that passed them on in good faith.

The offering node crosses off every entry the peer did not want, and does
not offer those again. An id in the answer that the offer did not hold is
passed over, and one named twice counts once. An answer of another form
ends the round as failed. The answering node crosses off, from what it
has still to offer the caller, every item of the offer that it holds.

The hand-over. The offering node sends the wanted items as one Reticulum
Resource on the same link, as LXMF hands its messages to a peer. No
request carries it and no answer is asked: Reticulum tells the offering
node whether the Resource arrived whole. Its data is the items one after
another, with no msgpack around them, in the order the peer asked for
them, each as

    hash (16) | stamp length (1 byte) | stamp | item length (4 bytes, big-endian) | item

`item` is the post, or the Distro message without its stamp; a Distro
Sync message has its mark in front (§5.5). `stamp` is the item's stamp (32
bytes), or nothing (length 0) for an item that has none. When Reticulum
reports the Resource complete, the offering node crosses off what it
sent: a peer is handed an item once, whatever its check then makes of it
(§9.3). A Resource that does not complete, or that the peer does not
accept, leaves what it held still to offer, and the round has failed
(§9.1).

A node accepts such a Resource only on a link where it has asked for
items: from a peer whose offer on that link it has answered with ids, and
that it does not hold off (§9.3). Reticulum sends a Resource of more than
about a megabyte in pieces and asks the node at each piece, so the rule
is asked again at each. Having asked on a link, the node accepts every
Resource that peer sends there while the link is up, and what it did not
ask for there does not pass (§9.3). At an RFed address it accepts no
other Resource that comes without a request. At `lxmf.propagation` LXMF's
own rule holds (§8).

A node hands over up to its limits (§10): 100 MB in one hand-over, and
1000 MB an hour to all nodes together. The limits count each item as the
data lays it out, a megabyte being 1,000,000 bytes as LXMF counts its
own, and they count it when the data is made, whether or not it arrives.
The hour is one for every node. The first begins when the node starts,
and each next one with the first hand-over 3600 seconds or more after the
last began. An offer holds
no more than the limits would let the node hand over if the peer wanted
all of it: an item that does not fit is passed over for this offer, and
the ones after it are still looked at. An item larger than one hand-over
may carry, or than a whole hour allows, is crossed off: it would never
go. While the limits allow none of what is still to offer a peer, the
node runs no round with it. What the hour did not allow goes once that
hour is over. So does what a peer asked for and the hour no longer allows
when the hand-over is made, another node having drawn on it meanwhile: it
is left out of the hand-over, stays to offer, and is offered a second
time.

### 9.3 Taking items in

A node takes nothing on a peer's word. When Reticulum has given it a
hand-over whole, it makes the id of each item itself and checks the
stamp, as LXMF checks the stamp of every message a peer hands over. The
entry it asked for the item by says what the item is:

    a post (distro false):
        id = first 16 bytes of SHA-256(hash | item)
        a stamp of 32 bytes, or none
        passes when its value, worked out as in §4.2, is at least the
            cost this node announces, less its flexibility (§10)
    a Distro message (distro true):
        id = first 16 bytes of SHA-256(item)
        the item must begin with hash, or with the mark and then hash
            (a Distro Sync message, §5.5)
        a stamp of 32 bytes: a propagation stamp (§8) over the item, valid
            at the cost LXMF asks at this node, less LXMF's flexibility
        no stamp: passes only where that cost is 0

    in both cases the node must have asked for the item on this link:
    an entry it wanted there has this hash, and this id as the entry's
    kind makes it

An item that passes is stored with its stamp and fanned out: a post by the
Channel Fanout (§4.3), a Distro message by the Distro Fanout (as §5.3
says, or as §5.5 says when it carries the mark), never both. Two kinds of
item pass and are still left out, with no fault of the peer's: one whose
hash has become a Distro Address registered at the node, or has stopped
being one, since the node asked for it (§5), and one larger than the
node's whole storage (§10). The peer has handed them over, and does not
offer them again.

An item that does not pass is not stored. The others handed over with it
are kept. When it has gone through the whole hand-over, the node closes
the link and holds the peer off, as LXMF does with a peer whose messages
fail their stamps: for 180 seconds it refuses that peer's offers with
`throttled` and accepts no Resource from it, on any link. A restart ends
the hold, as at an LXMF node. The hold stops nothing else: the node's own
rounds toward that peer go on. The peer meets the hold as a refused
offer, and so as a failed round (§9.1).

A stamp is 32 bytes or there is none: one of another length does not
pass. An item that passes and whose id the node has come to remember
meanwhile (§10) is not stored or fanned out a second time. Where the data
ends in the middle of an item, the whole items before it are taken in,
and the hand-over counts as one with an item that did not pass. An
item's time at a node is when that node took it in: its 30 days, and a
hello's `since` (§7.2), count from then.

Reticulum tells the offering node that a Resource arrived before the
node that got it has looked inside. So an error of that node's own, while
it takes a hand-over in, costs it the items it had not stored yet: the
peer has crossed them off. It is the same at an LXMF node. Such an item
can still come from another peer.

A node asks its own cost of every post that reaches it this way, whoever
posted it and whatever the poster was asked. A post stamped for a node
that asks less, or at a VIP's own cost, stops at the nodes that ask more,
and a node that asks no cost takes any post. LXMF does the same with its
messages.

## 10. Limits, expiry and privacy

### Expiry

| What | Lives | Ended sooner by |
|---|---|---|
| Channel subscription | 30 days after the device's last hello at the node | `/channel/unsubscribe`, `/forget` |
| Distro registration | one year after the device's last hello at the node | `/distro/unregister`, `/forget` |
| Relay | one year after the device's last hello at the node | `/notify/unregister`, `/forget` |
| A Distro's announce at the node | while a device is registered under the Distro | a newer one |
| Stored post or Distro message | 30 days | the storage limit |
| The id of a post or Distro message the node has stored | 180 days after the item arrived | |
| Queue entry | 7 days | a pull, or the queue's limits |
| Push token at a bridge | one year after its last `/register` | `/unregister`, Apple or Google |
| LXMF message | as LXMF | as LXMF |

A hello is the one thing that renews a device's registrations, and it
renews all of them at that node. Holding a link renews nothing: a device
that keeps one link for weeks says hello on it again before the 30 days
are over. A year is 365 days.

A node remembers the id of every item it has stored for 180 days after
the item arrived, six times the 30 days, as LXMF remembers the messages it
has had. An item whose id it remembers is not taken in again, whichever
way it comes: it is answered `[true]` to a device that hands it in, and
wanted from no node (§9.2). Without that memory an item a node has
dropped, at its 30 days or for the storage limit, would come back from a
peer that still holds it and has not offered it yet, and would be handed
to the devices a second time.

### Limits

- Queue: for one device, as many entries as its tier allows (256, or 1024
  for a VIP), and 4096 in all. When a device's queue is full its oldest
  entry is dropped. When the whole queue is full, the oldest entry of the
  device that holds the most is dropped.
- A pull page: as many items as the device's tier allows (25), and
  1,048,511 bytes. A post: 1,000,000 bytes. A Distro Sync message: the
  node's LXMF limit. Relays for one device: 4.
- Storage: when the store is full the oldest items are dropped to make
  room; if that is not enough the new item is refused (`failed`). A
  message for a Distro that came in at `lxmf.propagation` cannot be
  refused there, and is dropped.
- Node peer sync: 100 MB in one hand-over, 1000 MB an hour, a megabyte
  being 1,000,000 bytes (§9.2).
- Distro Sync wakes a device only at 64 messages waiting, or with the queue
  three-quarters full.

### A node's settings

| Setting | Default | What it sets |
|---|---|---|
| `name` | `rfed` | the display name in the announce |
| `announce_interval_minutes`, `announce_at_start` | 65, yes | when the link address is announced |
| `limit_mb` | 2000 | storage for posts and Distro messages, counted by the items' own bytes in megabytes of 1,000,000. An item the store drops while it still waits in the queue is kept for the queue, outside this limit (§3.5). The ids a node remembers are outside it too |
| `channel_transfer_limit_mb`, `channel_sync_limit_mb` | 100, 1000 | the two sync limits |
| `static_peers`, `from_static_only` | none, no | the listed peers, each by its address in 32 hex digits with commas between them (§9.1), and whether only they are peers |
| `backup` | yes | whether the node takes backup registrations |
| `[vip] subscribers` | none | the Device Addresses of the VIP devices, each as 32 hex digits, with commas between them |

In the settings file `name`, the two announce settings and `backup` are in
a section `[node]`, the three limits in `[storage]`, and the two peer
settings in `[peering]`. A name the node does not know, or a value it
cannot read, stops it at its start.

A node sorts devices into two tiers: the **VIP tier**, for the devices its
settings list, and the **default tier**, for every other device. Each tier
has its own values of six settings, under `[policy.vip]` and
`[policy.default]`:

| Setting | Default tier | VIP tier | What it sets for a device of the tier |
|---|---|---|---|
| `stamp_cost` | 0 | 0 | the cost of its posts; 0 asks none, so no post needs a stamp until the operator sets a cost. The default tier's is the cost the node announces, and the one it asks of every post another node hands it (§9.3) |
| `stamp_flexibility` | 3 | 2 | how far below the cost a stamp may fall |
| `deferred_queue_limit` | 256 | 1024 | its queue |
| `deferred_pull_batch_limit` | 25 | 25 | the items in one of its pull pages |
| `allow_subscription` | yes | yes | whether it may subscribe to channels |
| `allow_notify_registration` | yes | yes | whether it may register relays |

A setting left out of `[policy.vip]` has the VIP tier's default above,
whatever `[policy.default]` says. So a node whose operator sets a cost for
the default tier alone asks its VIP devices none. The two `allow`
settings refuse the request. What a device registered while its tier
allowed it stays until the device removes it or it expires, and removing
is always allowed.

LXMF's own settings stay LXMF's, and no tier touches them. A node reads
them from a section `[propagation]`, each under the name LXMF's own daemon
reads it by, and hands them to LXMF unchanged. One that is left out is
left to LXMF, but for three: the size of LXMF's store, where the node
takes the daemon's 500 MB, LXMF's propagation stamp cost, where it takes
16, and LXMF's flexibility, where it takes 8 (§8).

### Privacy

- A node holds no key to any content. It knows, for each device: its Device
  Address, the channel hashes it subscribes to and posts under, the Distro
  Addresses it is registered under, its alias and its bridges, and when and
  how much. It does not know a channel's name, a message's sender, or a
  push token.
- A bridge knows a wake address, its push token, and when a wake came. It
  does not know the device's address, the node, the channel or the message.
- The network sees a node's announces, a Distro's announce coming from
  where its node is, and the wake address of a device that hosts it
  (§6.5), which nothing in its announce ties to the device or its Distro.
- Node peer sync offers every peer each item a node stores from the time
  it knows that peer: the item's channel hash or Distro Address, its id,
  and what its stamp is worth. The items are encrypted; the offers show
  which channel hashes and Distro Addresses a node carries, and how much,
  also to a peer that takes none of them. What a node asks for shows which
  of them its own devices have. A peer is not a trusted party: unless a
  node takes only its listed peers, any node whose announce it has heard
  is one, as with LXMF.
- A Distro Sync message carries its mark in the open, so that every node
  can leave the user's devices asleep for it (§5.5). A peer that is handed a
  Distro's messages can therefore tell which of them the user's own
  devices sent.
- Anyone who learns an announced wake address can send it a packet. A
  device therefore acts only on a wake that names its home or backup node,
  and all it then does is link and say hello. The device proves that
  packet like any other (§6.5), which tells the sender that the device is
  within reach just then.
- A wake leaves when its message arrives, so its timing is visible. Nothing
  is delayed or batched to hide it.

## 11. Transition

Today's nodes and apps, the old version, will run for a while beside
those of this standard. An old-version node runs beside a new-version
node until the three outside nodes that sync with production today have
changed over. Everything this standard asks
for that time is in this section, and nothing in sections 1 to 10 depends
on it. When the last old-version node is gone, this section goes, and
with it `rfed.node` and the bridges' old addresses.

### 11.1 Which node a device uses

A device of this standard uses only nodes that announce version 3 (§2),
and an old app uses only old-version nodes. A node's version stays third
in its announce, where old-version nodes have theirs (1 or 2), so that one
look tells the two apart. Every old address, request, payload form and
packet lives only on old-version nodes, but for what this section names.

### 11.2 Posts and Distro messages between the two kinds of node

Old-version nodes find and sync with a peer only at `rfed.node`. Every 10
seconds such a node asks each peer for the list of everything that peer
holds, and fetches what it wants of it. A node of this standard does the
following with them, and nothing else of the old protocol:

1. It holds `rfed.node` under its identity and announces it as an
   old-version node does, with each of its own announces and with the
   app_data
   `[name, channel stamp cost or nil, 2, LXMF stamp cost or nil, LXMF limit in kB or nil]`.
   The two LXMF values are never `nil` at a node of this standard, which
   always runs LXMF's propagation node.
2. It answers there `/rfed/offer` and `/rfed/get` as an old-version node
   does: to any caller, with no identity asked. So for as long as it
   holds `rfed.node`, anyone can have from it the list of everything it
   stores, and any item it stores.

   `/rfed/offer`. What comes with it is not read, as no old-version node
   reads it. Answer: one pair `[hash, id]` for every item the node
   stores, the oldest first by its arrival there. A node that stores
   nothing answers with the empty list.

   `/rfed/get`. Data: the wanted ids. Answer: the items one after
   another, each as

       hash (16) | id (16) | length (4 bytes, big-endian) | item

   with no stamp. A Distro Sync message goes there without its mark, as
   the plain message: an old-version node knows no mark, and wakes for
   the message as it does today. Data that is no list of ids is answered
   with the empty list. An item is handed over under the id it is asked
   for by: its own, or one an old-version node gave it (below). The answer
   goes up to the node's limits (§10): 100 MB in one answer, and what is
   left of the hour's 1000 MB, the hour that its hand-overs to its peers
   draw on too (§9.2). The limits count each item as laid out above,
   before its bytes are written as integers (below), which makes the
   answer up to twice as large on the link. An item that does not fit is
   left out, and the ones after it are still looked at; it comes in a
   later round, unless it is larger than one answer may carry. Where
   Reticulum reports that an answer of the node's did not arrive, the
   node closes the link (§9.1).
3. It runs rounds with the old-version nodes whose `rfed.node` address
   its settings list, and with no other old-version node. One round:

       open a link to the node's rfed.node, with no identify
       /rfed/offer    with the empty list
       /rfed/get      for the pairs the node wants, when it wants any
       close the link

   After a round that worked, the next one starts 10 seconds after its
   end, and no announce shortens that. A round fails, and the node then
   waits, as §9.1 says of a round with a peer; an announce of the
   old-version node ends such a wait as it does there. The node runs one
   round at a time with such a node, and starts its first rounds when
   §9.1 has it start those with its peers.

   The node wants a pair when the hash is a channel one of its devices
   subscribes to, or a Distro Address one of its devices is registered
   under, and it does not remember that id (§10). An old-version node
   keeps no stamp, so nothing it hands over can be checked (§9.3): the
   operator's list is all that stands for those items. The node stores
   whatever such a node hands it, also what it did not ask for, and fans
   it out as today's node does. It leaves out only an item whose id it
   remembers (§10), and one whose hash has changed its kind at the node
   meanwhile (§9.3). What it stores this way is still to offer to its
   peers like any other item (§9.1). It offers an old-version node
   nothing: that node asks for itself, as item 2 has it.
4. It answers `/rfed/backup/push` there with the bare msgpack value `true`,
   and keeps nothing of it. An old-version node that is refused, or not
   answered, sends the same push again every 30 seconds.

On `rfed.node`, in both directions, every byte string of `/rfed/offer` and
`/rfed/get` (each `hash`, each `id`, and the whole answer of `/rfed/get`)
is written as a msgpack array of integers 0 to 255, one for each byte, and
not as `bin` as §1 has it. Old-version nodes write them so and read
nothing else.

An old-version node gives a post a random id, and a Distro message the id
of §5.3. A new-version node stores every item under the id this standard
gives it (§4.2, §5.3). For every item an old-version node hands it, also
one it already has or remembers, it keeps the id that node gave beside
the item's own, and remembers it as long as the item's (§10): it does not
ask for that id again, and on `rfed.node` it names the item by the first
such id it was given. Every other item it names there by its own id; an
old-version node takes any id. An old-version node lists everything it
holds at every round, so without that memory an item the node has
dropped would come back from it and be handed to the devices a second
time.

The id an old-version node gave stays at the node that took the item from
it. The next node of this standard knows the item only by this standard's
id, and names it so on its own `rfed.node`. So where two nodes of this
standard lie between two old-version nodes, the second old-version node
can come to hold a post twice and hand it to its devices twice. That is
left as it is for the time the two kinds run side by side.

An operator lists an old-version node by its `rfed.node` address. The
node tells such an address from that of a node of this standard by the
identity Reticulum knows for it (§9.1), and drops what it kept as still
to offer an address that turns out to be an old-version node's. Such a
node hosts an `rfed.link` address too and answers there in the old forms:
listed by that address, every round with it fails. A node of this
standard is listed by its link address. Listed by its `rfed.node` address
it is synced with as an old-version node, so its items arrive without
their stamps and marks; the listing node writes a warning that names the
address to list instead.

An item taken from an old-version node has no stamp. To new-version nodes
it is worth 0 (§9.2), so it passes on only to a node that asks no cost.
For a post that is every node whose operator has set none (§10). For a
Distro message it is no node of this standard: its LXMF asks 16, less 8
(§11.3). So until the old-version nodes are gone, a new-version node gets
their Distro messages, and their posts where it asks a cost, by listing
them itself.

### 11.3 Chat messages between the two kinds of node

A chat message, an LXMF message for a Device Address, goes between the
two kinds of node by LXMF's own sync, as between any two LXMF propagation
nodes: each node takes the other for a peer from its announce (§8). A
node hands a peer only a message whose stamp is worth what that peer
asks, less its flexibility. Today's node asks 8 of a propagation stamp,
and today's apps stamp for that. A node of this standard takes a stamp
worth 8 or more (§8), and today's node learns so from its LXMF announce.
So a message that an old app leaves in its node's store for a device of
this standard reaches the device; with LXMF's flexibility as it comes it
would stay there, though the app shows it sent (Appendix B, item 19).
The other way, a device stamps for its own node, and its messages reach
old apps.

### 11.4 Push bridges, and an app that changes to this standard

A bridge that still serves old-version nodes keeps its old addresses for
them beside `rfed.push`. Its old forms file a push token under the Device
Address, and such a token never ends by age. Of the old addresses, the
old removal address, `apns.unregister` or `fcm.unregister`, proves every
packet that reaches it, as `rfed.push` does (§6.4); the others prove no
packet sent straight to them, as today.

As a rule an app has the same token from Apple or Google before and after
its update. While the token is filed in both forms, the bridge's file
ties the device's wake address to its Device Address, which this standard
keeps from the bridge (§10). So an app that changes to this standard
first removes its token in the old form, as one packet to the old removal
address, and asks for Reticulum's proof of it. The proof says that the
removal reached the bridge, and no more: a removal for a Device Address
that holds no token there is proved like any other. The app registers the
token in the new form (§6.4) once the removal is proved. A removal that is
not proved is written in the app's log and sent again at the app's next
start, never on a timer, and the new form waits for its proof (Appendix
B, items 20 and 23).

At its first start after the update, the app also asks its old-version
node once, in the old form, to forget the device (Appendix B, item 21).

## Appendix A. What changed from today

**Addresses**

| Today | Now | How, or why |
|---|---|---|
| Node: `rfed.link` | kept | The node's one RFed address. Its announce was `[name, channel stamp cost, version, LXMF stamp cost, LXMF limit]`; now `[name, channel stamp cost, 3, backup]`. LXMF's cost and limit are read from LXMF's own announce |
| Node: `lxmf.propagation` | kept | Stock LXMF, at LXMF's cost of 16, with LXMF's flexibility set to 8: a device stamps at 8, as today's apps do, and the stamps today's apps make still pass (§8, §11.3) |
| Node: `rfed.node` | kept for the transition | §11; then gone, sync is on the link |
| Node: `rfed.channel`, `rfed.delivery`, `rfed.notify`, `rfed.channel.subscribe`, `rfed.channel.unsubscribe`, `rfed.channel.publish`, `rfed.channel.pull`, `rfed.channel.stream`, `rfed.propagation.stream`, `rfed.notify.register`, `rfed.notify.unregister`, `rfed.distro.register`, `rfed.distro.unregister`, `rfed.distro.list` | gone | Every operation is on the link. With them go 14 announces at each refresh and the rules for their order |
| Device: `rfed.delivery` (its inbox) | gone | Decided 11-19: everything is fetched over the link |
| Device: `rfed.notify` under its own identity, hosted when a Bluetooth radio is set up | changed | Under its alias (§6.2). Hosted with a radio set up, as today, and also on a low data rate connection (§6.5) |
| Device: `rfed.distro.direct` and `rfed.distro.direct.<random>` | not in this standard | Offline use of a Distro is between clients; no node holds them |
| Apple bridge: `apns.relay`, `apns.register`, `apns.unregister`, `rfed.apns` | changed | One address, `rfed.push`: wakes as packets, the token on a link. While old-version nodes exist the old ones stay, and `apns.unregister` proves every packet it takes; today it proves none (§11) |
| Google bridge: `rfed.notify`, `fcm.register`, `fcm.unregister` | changed | The same one address, `rfed.push`. The old ones stay as Apple's do, and `fcm.unregister` proves every packet it takes (§11) |

**Requests on the link**

| Today | Now | How, or why |
|---|---|---|
| (none) | new: `/hello` | One hello at a start in place of the chatter for each channel. It also says whether the node is to serve the device or keep its registration silent, as a backup |
| `/channel/subscribe` | changed | `[channel, wake]`, the caller known from the link; was `[channel, public key, signature]`. Answers `[true]`; was `[true, stamp cost]` or a bare `false`. Not sent at every start |
| `/channel/unsubscribe` | changed | `channel` alone; was the same signed payload as subscribe |
| `/channel/publish` | changed | A msgpack array; was one byte string ending in the stamp. `too_short`, `stamp_too_short` and `stamp_legacy` are now `invalid` or `stamp_invalid`; `store_failed` is `failed`; `too_large` and `is_distro` are new. The post is stored with its stamp, under an id made from it; was stored without, under a random id (§4.2) |
| `/channel/pull` | changed | Answers `[true, [post, ...], more]`; was `[[[hash, post], ...], more]` with bare numbers for errors. No longer renews the subscription |
| `/channel/stream/open` | gone | The hello makes the link the device's link for all its channels |
| `/propagation/stream/open` | gone | The same |
| `/propagation/upload` | changed | LXMF's upload as it is: the third element for Distro Sync is gone. Answers `[true]` or a reason; was `true`, `[0xF5]`, `[0xF4]`, `[0xF1]` |
| `/propagation/get` | kept | Stock LXMF's `/get` |
| `/propagation/offer` | gone | No node sends it on the link; LXMF peers use `lxmf.propagation` |
| `/notify/register` | changed | One form, `[alias public key, bridge]`; was three forms, with the relay as hex text and a row for each channel. Ends after a year; never ended before |
| `/notify/unregister` | changed | `[wake address, bridge]` |
| `/notify/clear` | changed | Now `/forget`, Forget me (§3.6): it ends everything the device has registered at the node, its subscriptions and its Distro registrations as well as its relays. Nothing queued for it is deleted |
| `/distro/register` | changed | `[Distro public key, signature]`, and the device is the caller; was `[device key, Distro key, signature]` from any caller. Ends after a year; never ended before |
| `/distro/unregister` | changed | `Distro Address`; a device removes itself |
| `/distro/announce` | changed | `[announce, ratchet]`; was `[flags and announce, Distro key, signature]`. The outer signature is replaced by the rule that the caller is registered under the Distro. Handed in when the node holds none, when what it says changes, and at a hello once a day at most; was handed in at every start |
| `/distro/pull` | changed | Answers `[true, [message, ...], more]`; was pairs with the Distro Address |
| `/distro/list` | gone | No app calls it |
| (none) | new: `/distro/sync` | Distro Sync straight to RFed: the message with a mark in front, and LXMF's stamp over both (§5.5) |
| (none) | new: `/backup` | The home node names a backup node for the device, from its peers that take backup; a phone hears no announce it did not ask for (§7.2, §7.3) |
| `/node/offer`, `/node/get` | changed | Now `/node/offer` and a hand-over that needs no request: a node offers a peer what is new to that peer and hands over what the peer wants as a Resource, as LXMF does, where today a node asks its peer for the list of everything it holds and fetches from it (§9). An offer is answered only to a caller that has identified itself and is one of the node's peers; today to any caller, which stays so only on `rfed.node` (§11). Bytes are written as `bin`; today they are arrays of integers, a form kept only toward old-version nodes (§11). An offer tells of each item what its stamp is worth and whether it is a post or a Distro message. Each item comes with its stamp, and without its id, which the node that takes it makes itself; today an item comes with its id and no stamp (§9.2) |
| An item a node has dropped, still offered by another node | changed | Not taken again: a node remembers an item's id for 180 days, as LXMF does (§10). Today's node takes it as new and hands it to its devices again |
| A channel's posts from before the first device of a node subscribed | changed | Not fetched from a peer of this standard: a node gets what arrives from the time one of its devices subscribes, as every later subscriber at it does (§9.1). Today's node fetches what its peers hold of the channel, up to 30 days back, and hands it to that device. It still does so from a listed old-version node (§11) |
| `/node/backup/push` | gone | The app arranges the backup |
| `/node/capabilities` | gone | No app calls it. The cost of a post is read from the node's announce |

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
| The Distro Sync proof in LXMF's upload, a signature made with the Distro's key | gone | A mark in front of the message takes its place, and the message's LXMF stamp covers it. The message needs that stamp, as today (§5.5) |
| A stamp is checked once, where an item enters, and is not kept | changed | Kept with the item and checked again by every node it reaches, as LXMF does with a message's stamp (§9.3) |
| Every 10 seconds a node asks each peer for the list of everything it holds, whatever is new | changed | A node offers each peer what is new to that peer, once. With nothing new no link is opened, as between LXMF propagation nodes (§9). The old way stays toward old-version nodes (§11) |
| A node stores whatever another node hands it, under the id it is told | changed | It makes the id itself and checks the stamp; what does not pass is not stored, and the node that handed it over is held off for 180 seconds, as LXMF does (§9.3) |
| A post's id is 16 random bytes | changed | Made from the post, so one stamp pays for one post however often it is handed over (§4.2) |
| A Distro Sync message that arrives from another node wakes like any message | changed | Known by its mark at every node, and wakes only at the bounds (§5.5) |
| Sync with any old-version node that is heard | changed | Only with the old-version nodes the settings list: their items carry no stamp (§11) |
| A sync upload goes to every device, the sender included | changed | To the Distro's other devices |
| The wake `{"receiver", "channel", "message"}`, sent to a relay found by trying two names | changed | `[node, message, channel]`, encrypted to the alias; the bridge gets `[wake address, id, encrypted wake]` |
| The bridge's registration map, unsigned | changed | `/register` on a link identified with the alias. A token ends one year after it was last registered; today it never ends |
| The push's `rfed` fields: receiver, channel, message, in hex | changed | `id` and the encrypted `wake` |
| A wake is sent once and asks no proof. With no path the node asks the network and drops the wake | changed | Whoever takes a wake in proves it. A wake that is not proved is tried again, three tries at most, with its path asked for afresh after the first failure. One with no path waits for the answer (§6.3) |
| The retry schedule in `Notify.md`, by which a device registers a relay again and again | gone | A request is sent once, and again with the next event (§1) |
| The capabilities map | gone | With its request |
| The cost of a post told in the announce, in the answer to every subscribe, and in the capabilities | changed | In the announce alone, as LXMF tells a stamp cost; a VIP's own cost in the hello's answer |
| The backup push payload, the node's choice of a backup, rows dropped after 180 s, "not heard" after 90 s | gone | The app makes a backup registration at the node its home node names, or at one the user chooses, and activates it itself when it finds its home node down. No node watches another (§7) |
| The VIP tier | kept | Two tiers as today (§10). A VIP is listed by its Device Address; today by its identity hash. Its stamp cost applies to its posts, and the hello tells it that cost; today the poster is not known, so everyone pays the default tier's. Other nodes ask their own cost of a post that reaches them (§9.3) |
| A peer that is not listed is forgotten two hours after its last announce | changed | After 14 days not heard, as LXMF forgets a peer (§9.1) |
| Protocol versions 1 and 2 side by side | gone | Version 3 only |
| A subscription renewed by subscribing, pulling or naming it on a link | changed | Renewed by the hello |
| A subscription that expires takes its queued posts with it | changed | Nothing queued is deleted because a subscription or registration ended; it waits to be pulled until its 7 days are over (§3.5) |
| A post under a Distro Address: stored, delivered to no one | changed | Refused with `is_distro` |
| A Distro's identity refused as a subscriber | changed | Refused at the hello, with `is_distro` |
| No largest size for a post; any number of relays | changed | 1,000,000 bytes; 4 relays |
| The Distro flag in a Distro's announce app_data | not in this standard | Unchanged; between clients |
| The poster gets its own post | kept | |

**Settings**

| Today | Now | How, or why |
|---|---|---|
| `name`, `announce_interval_minutes`, `announce_at_start` | kept | |
| `[policy.default]` `stamp_cost`, `stamp_flexibility`, `deferred_queue_limit`, `deferred_pull_batch_limit`, `allow_notify_registration`, `allow_subscription` | kept | The default tier (§10). A `stamp_cost` left out asks no stamp, as today. One default differs: a `stamp_flexibility` left out is 3 here and 0 at today's node |
| `[policy.vip]` (the same six), `[vip] subscribers` | kept | The VIP tier (§10). The list holds Device Addresses; today identity hashes. A VIP `stamp_cost` left out asks no stamp. Today's node has 8 for it and never applies it: it asks every poster what the default tier asks |
| `limit_mb`, `channel_transfer_limit_mb`, `channel_sync_limit_mb` | kept | |
| `static_peers`, `from_static_only` | kept | They name link addresses now |
| `primary_node`, `secondary_nodes`, `owner_offline_secs`, `trusted_backup_peers`, and `trusted_backup_only` in each tier | gone | With the node-arranged backup. New: `backup` |
| `lxmf_propagation` | gone | An RFed node is an LXMF propagation node |
| `lxmf_propagation_autopeer`, `lxmf_propagation_from_static_only`, `lxmf_propagation_sequential_validation`, `lxmf_propagation_static_peers_bypass_sequential`, `lxmf_propagation_max_inbound_syncs`, `transfer_limit_mb`, `sync_limit_mb`, `propagation_peers`, `peering_cost` | not in this standard | LXMF's own settings |
| `[reticulum]`, `[interfaces]` | not in this standard | Reticulum's own |
| Command-line flags (`--config`, `--rnsconfig`, `--identity`, `--name`, `--announce-interval`, `--no-announce-at-start`, `--stamp-cost`, `--stamp-flexibility`, `--peering-cost`, `--storage-limit`, `--static-peer`, `--from-static-only`, `-v`, `-q`, `-h`) | not in this standard | Implementation |
| Bridge settings (`[bridge]` `identity_path`, `db_path`, `rns_config`, `rns_tcp_host`, `rns_tcp_port`, `rns_tcp_endpoints`; `[apns]` `key_file`, `key_id`, `team_id`, `bundle_id`, `sandbox`, `push_type`, `alert_title`, `alert_body`, `token_ttl`) | not in this standard | A bridge's own. `token_ttl` is how long the bridge reuses its own sign-in at Apple or Google, and has nothing to do with a device's push token |

## Appendix B. Decisions

Each item is one decision on this standard: its rule, and the reason for
it. The numbers are those of the first draft's questions; 11 to 14 came up
afterwards, 15 to 17 while the node was being built, 18 after the run
across two computers, and 19 to 27 after that.

1. **The VIP tier.** It stays; removing it was considered and not taken.
   §10.
2. **Three requests no app sends.** Of the three, only Forget me stays.
   `/forget` (§3.6) ends every registration, wakes and notifies included,
   and deletes nothing that waits, so that no message is lost before it is
   delivered. No request lists a Distro's devices. No request asks for
   capabilities: the cost of a post is learnt the standard way, from the
   node's announce (§2).
3. **One hello at a start**, as §3.2 has it.
4. **The link's identity for every request.** A request is taken as from
   the identity proven on its link, so that identity has to be proven: §3.1
   says what proves it. The old race between the identify and the first
   request is gone, not hidden: there is one identify for a connection, the
   first answer is the acknowledgement the identify lacks, Reticulum takes
   the identify in before the request behind it, and an unknown caller is
   refused aloud. A lost identify costs one attempt and cannot give a wrong
   result.
5. **Who hosts a wake address.** Only a device on a low data rate
   connection, judged by the node's response time at a start, or a device
   with a radio set up. §6.5.
6. **The new-version node is the Python node.** Two things wanted a
   trial first: sending a Distro's announce on unchanged, and catching a
   message for a Distro before LXMF stores it. Both were tried on
   2026-11-19 and both work, on Reticulum 1.5.2 and LXMF 1.1.1 as
   published, with no line of either changed or copied. §5.3 and §8 can be
   met as written. Each of the two leans on a part of the library that its
   documentation does not describe:
   - a message is caught by putting RFed's own step in front of one method
     of LXMF's router, a method that has the same form in LXMF 0.9.4 and
     1.1.1;
   - a Distro's announce goes out only when the node hands it to each of
     its interfaces itself. Reticulum 1.5.2 no longer sends an announce
     for an address that the node neither hosts nor holds a path to, so
     the plain way is closed, and a later release could close this one
     too. Today's node sends the plain way, through the Rust port, which
     has that rule only in its older and narrower form.

   The trial also showed what a repeated announce does (§5.2, and item 11).
   The Rust node stays the old-version node until the transition ends.
7. **Backup.** The app picks the nearest node that takes backup, and the
   user can choose another. A node has a backup registration of its own:
   it keeps everything for the device, and pushes and notifies nothing
   until the registration is activated. The app activates it, and the
   backup node does not watch the home node, so notifications break off
   until the app finds its home node down. That break is accepted. This
   replaces two details first agreed, in which the backup node judged the
   home node by its sync and took over by itself. On activating, the app
   says how long ago it last heard from its home node, and the backup node
   hands over what arrived in that time, so that no message is lost in the
   break. Once activated, the backup node notifies as the home node did.
   §7.
8. **Keeping addresses out of push notifications.** All five parts are
   taken: the alias and the proven registration at a bridge; a push id
   made from the alias and the message; a wake only the phone can read;
   the alias also for a device's own wake address; one address for a
   bridge. §6.2 to §6.5.
9. **Three readings of earlier answers**, all three confirmed. Distro Sync
   is a request of its own and needs no LXMF stamp (§5.5; item 14 has since
   put the stamp back); the year of a relay, and of a Distro registration,
   runs from the device's last hello (§10); whether a registration is the
   backup one is said once, in the hello (§7.1).
10. **Open points between nodes.** Anything not settled about how nodes
    talk to each other follows the standard LXMF Propagation protocol.
    §9: bytes are `bin`, and a peer that is not listed is forgotten after
    14 days not heard.
11. **How often a device hands in a new announce of its Distro.** Once a
    day. The question came out of the trial of item 6. Today a device
    makes a new announce and hands it in at every start, so the network
    hears of a Distro whenever one of its devices starts. The first
    write-up of this standard had cut that to "when it changes", to keep a
    start at six packets. The trial showed what that costs: the node can
    only repeat the announce it holds, and a repeat is taken in only where
    the Distro has been forgotten. In each week there could then be up to
    six hours, then the time between two of the node's repeats, in which
    someone new who has only the Distro Address cannot get its key. Today
    that happens only to a Distro whose devices have all been off for a
    week. With a new announce once a day, one start in a day costs eight
    packets and the others six. The choices not taken: every start, as
    today, and only when it changes. §5.2.
12. **Who a node answers when it is asked what it holds.** Only its peers,
    as the LXMF standard has it. Today `/node/offer` and `/node/get` are
    answered to any caller, and no identity is asked: anyone on the network
    can read the list of everything a node stores and fetch any item,
    encrypted as it is. Today's specification records that as decided. An
    LXMF node hands its messages only to its peers, and with its default
    settings any node whose announce it hears becomes a peer, so the one
    wall is an operator's own list. So in this standard the two requests
    are answered only to a caller that has identified itself and is one of
    the node's peers. §9.2. On `rfed.node` nothing changes until it goes
    (§11). Item 17 has since changed the two requests themselves: a node
    offers its items to its peers, and no request reads what a node holds
    any longer, but on `rfed.node`.
13. **Proof of work between nodes.** As LXMF does: a stamp stays with its
    item, and every node checks it again at its own cost, as LXMF does
    with a message's stamp. For ordinary LXMF messages there is proof of
    work between nodes, and it is LXMF's own. RFed's own sync had none, in
    today's node and in this standard as first written: a stamp was
    checked once, where an item entered, and not kept, and a node stored
    whatever another node handed it. A node syncs with any node whose
    announce it has heard, so whoever announced as a node could put posts
    into any channel, and messages into any Distro, without paying for
    them. The choice not taken: as today, the cost paid once and nodes
    taking each other's items on trust. §4.2, §5.3, §5.5, §9, §11.
14. **How a Distro Sync message passes between nodes.** With a plain mark
    and a stamp. A device's message to its own Distro should not wake the
    user's other devices. Today only the node the device hands it to knows
    it for Distro Sync, by a signature made with the Distro's key that goes
    no further, and every other node wakes for it. With item 13 that
    signature had been written in to go from node to node in place of a
    stamp; the plain mark and the stamp replace it. A message's hash
    already keeps it from being altered in transit, so the mark sits where
    the stamp and the id cover it, and it needs no rule of its own against
    a node that puts it on or takes it off. A mark that only the Distro's
    own nodes could read was considered and turned down as more than the
    case needs: a key shared with every node of a Distro, to hide that an
    app sends to its own other devices. So the mark is in the open (§10).
    §5.5, §9.2, §9.3, §11.
15. **Proof of work for a post when the operator sets no cost.** None, as
    today. Today's node asks no stamp of a post unless its operator sets a
    cost. This standard had 16 for the default tier and 8 for the VIP tier
    where none was set, and it said so when item 13 was decided. Now no
    post needs a stamp until a node's operator sets a cost, and until then
    a node takes any post another node hands it (§9.3). Item 13 stands:
    where a cost is set, the stamp stays with the post and every node
    checks it. §2, §10.
16. **The push bridges.** The new form is added to the Rust bridges, rather
    than built as a new bridge in Python beside the two old ones. So no
    bridge is built in Python. The two bridges that run today, Apple's and
    Google's, each take `rfed.push` beside the addresses they hold for
    old-version nodes (§11). Item 6 stands for the node. §6.4. Built on
    2026-11-22 (the last block of this appendix, on the bridges).
17. **How nodes sync with each other.** As LXMF does, so as not to waste
    bandwidth. Today two nodes in step send each other their whole list
    every 10 seconds: each node asks each of its peers, 10 seconds after
    their last round, what it stores, and gets the whole list, whatever is
    new. Between two nodes that is about 0.7 GB a day at 1,000 stored
    items, and about 65 GB at 100,000. An LXMF propagation node notes each
    new message for each of its peers but the one it came from, offers a
    peer only what is noted for it, and opens no link when nothing is. Two
    costs were weighed with it. It is a rebuild of the part of the Python
    node's last stage that runs between new-version nodes. And the first
    device at a node to subscribe to a channel then gets only what arrives
    from then on, where today the node fetches the channel's last 30 days
    from its peers. The choice not taken: a small step, in which the asking
    node says where it left off and the peer lists only what came since,
    which keeps a short exchange with every peer every 10 seconds. §9, and
    §11 for the old-version nodes, with which the sync stays as it is.
18. **A wake is proved, and tried again when it is not.** The run across
    two computers lost wakes, with nothing at the node to show it (the
    block on that run, below). A wake was the one thing this standard sent
    with no acknowledgement. None of RFed's sends is latency sensitive, and
    a node should know when a packet is dropped, so a wake that is not
    proved is sent again, not only said in the log. LXMF's own schedule
    for sending again was taken first, and dropped once it was set out: a
    try every 10 seconds up to five, the path dropped only at the second
    failure, and one send with no path known. In its place: sending again
    as ALOHAnet does, with another path looked for after the first
    failure; waits that back off exponentially, which matters more than
    making them random; and three tries at most. So every wake asks for
    Reticulum's proof; a bridge, and a device at its own wake address,
    prove each wake packet they take in; and a wake that is not proved is
    tried again, three tries at most: after the first failure its path is
    asked for afresh, and the wait before a try doubles. It is the one
    exception to the rule that a send which fails is not sent again. §6,
    §6.3, §6.4, §6.5. It is built at the node and at both bridges (the
    last block of this appendix).
19. **The stamp a node of this standard takes from today's apps.** The
    side-by-side device test found that a chat message from today's app,
    left in today's node's store for a device of this standard, never
    reaches the device, though the app shows it sent (the last block of
    this appendix). Today's apps stamp for the 8 that today's node asks,
    and today's node hands such a message to no node that asks more; a
    node with LXMF's settings as they come asks 16, less 3. LXMF cannot be
    set to ask less than 13, but it has a setting for how far below its
    cost it takes a stamp. So a node of this standard takes the stamps
    today's apps make: it keeps asking 16 and takes a stamp worth 8 or more
    while old nodes are around, its guard against floods then no stronger
    than today's node's. §8, §11.
20. **Knowing that the old push token was removed.** An app that changes
    to this standard removes its old token at the bridge, in the old form,
    before it registers the token in the new one (§11), and the bridge's
    old removal address answered nothing and proved nothing. So the app
    cannot know whether the removal arrived, and if it is lost the old
    node's wakes can still reach the phone. Every send is acknowledged, and
    a missing proof is logged and acted on, so the bridges' new branch
    proves the removal: the bridge confirms it. §6.4, §11.
21. **The old node's rows for a device that moves.** The old node keeps a
    device's subscriptions, Distro registration and wake registrations
    with no end, and after an update keeps queuing items for the device
    and sends wakes that go nowhere. So the moved app tells its old node
    once to forget it: on its first start after the update, with today's
    request for just that. §11.
22. **The transition in a section of its own.** After items 20 and 21,
    every note of this standard that holds only for the transition goes in
    a section of its own, and the transition stays light, since little has
    adopted RFed yet. Most of §11 is the new node's sync with old-version
    nodes, which keeps posts and Distro messages crossing between people
    who have updated and people who have not; without it only chats are
    sure to cross. So the new node keeps syncing with the old node during
    the transition. §11.
23. **An old removal that the bridge does not confirm.** The app sends it
    again at its next start. Sending it again is a retry, and nothing is
    sent again without a decision for that send: the three tries of item 18
    are a wake's alone. So a removal that is not proved is logged and sent
    again at the app's next start, and never on a timer. It is the one
    re-send decided for that send. §11.4.
24. **The stamp a device of this standard makes for LXMF.** The apps'
    move found that a device stamping at the cost LXMF announces, 16, does
    256 times the work of today's 8: one upload took 3 seconds and the
    next 69 on the computer that ran it. So LXMF's cost is left at LXMF's
    default, and a device stamps at 8 for its RFed node: Retichat makes
    heavy use of RFed, and its sends have to stay quick while RFed is
    being adopted. §3.2, §8, §10, §11.3.
25. **The backup node, named by the home node.** A phone's Reticulum takes
    no announce it did not ask for, so a phone never heard the announces
    from which §7.3 had the app pick its backup node. So the phone asks its
    RFed node for a backup node, and the answer is set on the phone by
    itself; the user has a setting that turns the automatic backup node on.
    The choice not taken: phones that hear RFed nodes' announces and pick a
    backup themselves. §3.3, §7.2, §7.3.
26. **Only a peer whose rounds work is named as backup.** On 2026-11-30 a
    test node that took only its listed peers became a peer of a node in
    use. As that node's only peer that took backup, it was named to every
    device that asked, though no round with it could work. While it was
    named, devices' channel pulls at the node went unanswered; how is not
    known. The faults found were fixed rather than looked into further.
    §7.2: a node names only a peer whose last round with it worked. §9.1:
    the node keeps that over a restart.
27. **One wake for what comes due before it leaves, and at most two on
    their way.** A node in use, just started again, sent 87 wakes in one
    minute to three wake addresses whose wakes had failed all along: the
    backlog it took in brought a wake for each item, and each wake its
    three tries. A device that cannot be reached is told nothing more by a
    hundred wakes than by one, and a device that can be reached collects
    everything at its next hello, so a backlog needs one wake. So wakes are
    coalesced: a wake stands for every item that comes due for the device
    before it leaves. Once it has left, the next item makes one wake that
    waits behind it, every later item joins that one, and no third is
    made. §6.1.

**How these decisions were read.** Where a decision left something open,
it was read as follows. Each reading stands until a decision replaces it.

- Item 27 is read per device, across all of its relays: a wake is on its
  way until each relay is done with it, so a relay that proves late holds
  up the device's next wake through the others. A wake given up frees its
  place as a proved one does. A wake that waits for a path to its relay
  has not left: no packet of it has been sent, and it still takes items
  in. A wake names the first of its items and goes to the relays the
  device had when that item arrived. A waiting wake leaves when the wake
  before it is done, also if the device has opened its link since. Items
  come due together when they arrive in one hand-over, or before the node
  has sent the wake of the first; an item that comes due a moment after a
  wake left makes the waiting wake.

- The phone asking its node for a backup node (item 25) is read for
  every device, the web's too, so that §7.3 has one way: a device asks its
  home node with `/backup`. Which node the home node names is a reading
  too: one of its peers whose announce says backup, a
  listed one before one it has only heard, and of those the nearest.
  Listing a peer is how an operator puts the backup where they want it,
  on another computer for one, since the nearest may share the home
  node's. The user's setting for an automatic backup node is read as a
  switch that is on unless the user turns it off, as backup
  itself is; with it off, the user chooses the backup node. The app asks
  while it has none: at a start, after the user changed the home node,
  and after the user switched the choice on. After a `nil` it asks again
  at its next start.

- Item 24 is read as two costs: LXMF's cost,
  which any LXMF app stamps for, at LXMF's default of 16; and the stamp a
  device of this standard makes at its node, 8. The 8 is LXMF's
  flexibility, set as in item 19 and now for good rather than for the
  transition, and a device reads it from LXMF's announce, as it reads the
  cost of Distro Sync (§5.5). It is not a rule of RFed's, since LXMF
  carries a chat from node to node and hands a peer only what that peer
  takes. With LXMF's flexibility at its default of 3, a chat stamped at 8
  would stay at the node it was handed to: it would reach no device whose
  node is another, no backup node, and, from today's apps, no device of
  this standard (item 19).

- The next start of item 23 is read as every start while the removal is
  not yet proved, since the new form waits for its proof: a
  removal sent again and still not proved is sent again at the start
  after that. Only the app's start brings it, not a wake or the user's
  act, which §1 counts as events too.

- The section of its own (item 22) is read for sections 1 to 10: what
  holds only while
  old-version nodes exist is in §11, and sections 1 to 10 neither name the
  old version nor depend on it. The appendices keep their record of it.
  A light transition is read as no more than §11 holds, with its sync
  with old-version nodes (§11.2) kept, as item 22 then settled.

- The bridge's confirmation (item 20) is read for the old removal address
  alone: a bridge proves every packet that reaches it, as at `rfed.push`,
  and its other old addresses prove no packet sent straight to them, as
  today. What "acted on" means was decided next (item 23). The app
  keeps the order of §11 and registers in the new form only once a removal
  is proved, so that the bridge never files the token under both addresses
  at once.

- Item 19 is read as it was proposed: a node leaves LXMF's cost as it
  comes and sets LXMF's flexibility to 8. LXMF
  applies it to a device's stamp and to another node's alike. "While old
  nodes are around" was read as the time of §11, until item 24 kept the
  setting for good. A node does not look for old-version nodes before it
  sets it, since today's nodes find it by LXMF's announce, not by its
  list.

- The end of item 18 is read as §6.3 has it: three tries; a try has
  failed when
  Reticulum reports no proof in its own time for one; and every time is
  Reticulum's or a multiple of one, so that a node sets none. With it:
  - the back-off is read as having no random part at all. The wait before
    the second try is as long as Reticulum gave the first try for its
    proof, and the wait before the third is twice that;
  - looking for another path is read for the first failure alone. After the
    second the node keeps the path it has. The path is dropped at that
    failure and asked for when the wait before the second try is over, not
    at the failure: asked at once, Reticulum can answer from the path it
    was just told to drop (§6.3, and the last block of this appendix);
  - each wait counts from the failure before it. The second try goes when
    its wait is over and a path is known, whichever comes later. Both
    waits are as long as Reticulum gave the first try, whatever path a
    later try goes by;
  - a wake that comes due with no path asks the network and waits for the
    answer, for Reticulum's own time for a path request, as a wake does
    before its second try. Its first packet is its first try. Before
    item 18 a node dropped such a wake at once. That time bounds each
    asking, not the wake as a whole;
  - a relay whose path the node dropped has no path for the node until it
    has asked and been handed an announce of that relay, or the time for
    that asking is over. The node notes the drop itself (§6.3);
  - LXMF's schedule, which had been taken first, is gone from this
    standard with all its numbers;
  - the proof says that the packet arrived, and no more. A bridge proves
    every packet that reaches `rfed.push`, also a wake for an address it
    holds no token for, so that such a wake is not sent three times
    (§6.4);
  - a node keeps a wake it has not finished in memory only and forgets it
    when it stops, as stock LXMF forgets a message it has yet to send
    (§6.1, §6.3);
  - each wake tries for itself. One that drops the path of a relay
    leaves any other wake for that relay to ask for the path again, and
    each drops the path at its own first failure, whoever's asking
    brought that path. A device with two relays has its wake tried for
    each by itself: one relay's proof does not end the tries at the
    other;
  - a wake that arrived, whose proof did not, is sent again, and a bridge
    then sends another push with the same `id` (§6.4). A proof that
    comes after Reticulum has reported none counts as none;
  - a try that Reticulum cannot send at all ends the wake at once. A
    receipt that Reticulum ends early counts as no proof (§6.3);
  - each try that is not proved, and each wake given up, is said in the
    node's log, at a level a node shows by default, and nothing else
    follows from it (§6.3). A wake that is proved at once writes nothing
    there;
  - nothing ends a wake but its proof or its last try. A device that says
    hello in between can still get a push for an item it already has, as
    it can today when a wake and a hello cross;
  - the old-version node and the bridges' old addresses stay as they
    are, with no proof (§11).

- Item 15 is read for both tiers: a VIP is asked no stamp
  either, until the operator sets the VIP tier's cost. Today's node has 8
  for a VIP where none is set and never applies it: it asks every poster
  what the default tier asks.
- Item 16 is read for both bridges, and as adding: what they do for
  old-version nodes stays as it is until those are gone (§11). What
  Google's push carries had not been written; it is today's data message
  with the two new fields (§6.4).
- Item 17, of the sync itself, is read as it was proposed: a node keeps for
  each peer what that peer has not been offered, offers only that, and
  opens no link when there is nothing. Taken from LXMF with it: a new peer
  is offered nothing from before; what a peer did not want is not offered
  to it again; a peer that hands over an item that does not pass is held
  off for 180 seconds; and items are handed over as a Resource with no
  answer asked, which was first written as a request with an answer (below,
  from "The sync of item 17 was built"). Kept from RFed's own sync: who the
  peers are, the two limits (now on what a node hands over), the waits
  after a round that failed, and that a node asks only for what its own
  devices have, where an LXMF node takes everything. Not taken from LXMF:
  its look every 24 seconds (a round starts when an item arrives), and the
  key a node works out before it hands messages to a peer, left out with
  item 13. Three things follow that the proposal did not say in so many
  words:
  - an offer says of each item whether it is a post or a Distro message.
    A hash can be a channel at one node and a Distro Address at another,
    so without that anyone could hand one node a post that the next node
    asks for and cannot check, and get the first held off for it (§9.2);
  - a node that is offered an item it holds does not offer it back, but
    where two offers cross (§9.1);
  - toward a listed old-version node everything stays as it was built:
    a round every 10 seconds, the whole list, and a channel's last 30
    days fetched for a node's first subscriber (§11).

- The registrations Forget me ends (item 2) are read as everything a hello
  renews: the device's subscriptions, its registrations under Distros and
  its relays. The push token is the bridge's, and is removed there (§6.4).
- The messages Forget me keeps (item 2) are read as what the node has
  queued for the device.
  The rule is applied to every way a registration ends, not to Forget me
  alone (§3.5): today's node already leaves the queue when a device
  unsubscribes or leaves a Distro, and hands it over without a
  subscription. Only a subscription that expires takes its queued posts
  with it today, and that rule goes.
- The standard way of learning a cost (item 2) is read as LXMF's: the cost
  is in the announce. An announce is the same for everyone, so a VIP's own
  cost is the one cost the hello still tells (§3.2). A changed cost reaches
  a device with the node's next announce; a post stamped at the old cost is
  refused, and the device then asks for the announce (§4.2).
- Item 5 is read as a radio set up, or a low data rate connection, either
  one. The response time at a start is the round trip Reticulum measures as
  the link comes up, and over 1 second is a low data rate connection, as
  the apps already count it. The wake address is announced as often as a
  node's own.
- *The backup registration* (item 7). Keeping everything is read as holding
  the device's registrations and storing what arrives for them, with
  nothing queued or sent. The app finding its home node down is read as:
  the app cannot open its link to the home node. The backup node is no
  longer told which node is the home node, and so no longer keeps it as a
  peer.
- *The VIP tier.* A VIP is listed by its Device Address (today by its
  identity hash; production's list is empty), and its stamp cost applies
  to its posts (today the poster is not known, so everyone pays the
  default tier's).
- Item 10 is applied to what was open.
  What today's sync is known to do stayed: who the peers are, the two
  requests, the rounds and the limits. Who is answered was decided
  afterwards (item 12), and then how the sync itself runs (item 17).
- Two limits the standard needed and today's node lacks: the largest post
  (1,000,000 bytes) and the relays one device may have (4).
- Once a day (item 11) is read as it was proposed: at a start, which begins
  with a hello, when the device's last hand-in is a day old or more. The
  day is counted for each node, so a backup node gets a new announce at
  the device's hellos there. Nothing is sent on a timer: a device that
  keeps one link for days hands in none until its next hello.
- Item 12 is read as the choice proposed as "only its peers", which makes
  RFed as open as LXMF and no more. It was not read as changing how the
  sync works, which item 17 decided later. Who the peers are stays as
  §9.1 has it. LXMF's two limits on peers it finds
  by itself (heard within 4 hops, 20 at most) are not taken over: today's
  sync has neither, and they would change who syncs with whom. LXMF's
  proof of work between nodes was left out of this reading, for a reason
  that does not hold (that no node pushes into another: a node asks every
  peer for items, which protects it no better). Item 13 decided it
  afterwards.
- Item 13, of proof of work between nodes, is read with what was proposed
  beside it. A VIP's own cost of a post holds at its node, and every other
  node asks its own. A post from a node that asks no cost stops at the
  nodes that ask one. Old-version nodes' items are taken only from the
  old-version nodes a node's settings list. LXMF's other proof of work, the
  key a node works out before it hands messages to a peer, is not taken
  over: it is paid once and prices nothing after that. Four things follow
  that the proposal did not say in so many words:
  - a post's id is made from the post and is no longer random, so that
    one stamp pays for one post however often it is handed over (§4.2);
  - the offer tells what each stamp is worth, so that a node does not
    ask for what it would refuse (§9.2);
  - a peer that hands over an item that does not pass has to wait. First
    that was a longer wait between rounds; since item 17 the peer is
    held off as LXMF holds one off (§9.3);
  - a device that is asked less than its node announces may stamp higher,
    so that its post passes other nodes too (§4.2).
- The plain mark and stamp of item 14 are written as the 16 bytes
  `rfed.distro.sync`
  in front of the message, with LXMF's stamp made by the device over the
  mark and the message together. Making a stamp is work today's apps
  already do for a Distro Sync message; item 9 had taken it away. A
  device is handed the message without the mark. So is an old-version
  node, which wakes for it as it does today (§11). Every new-version node
  that gets a marked message wakes for it only at the bounds, as the node
  it was handed in to does (§5.5).

**What building the node has changed.** The node of §2 to §4 was built
first, on 2026-11-19, on Reticulum 1.5.2 and LXMF 1.1.1 as published
(`python/` in this repository; its `REPORT.md` is the record). These
were written in from it. Each reading stands until a decision replaces
it.

- Rule 4 of §3.1 said that a node handles one link's packets in the order
  they arrive. Reticulum hands each request to a node by itself, so no
  node can keep the order of two requests. The rule now says what does
  hold, and §3.4 says the same of pushes.
- Where the standard was silent, the build's reading is now the
  standard's: a link has one caller (§3.1, which is also what Reticulum
  1.5.2 does); how a page counts its bytes, and that an item larger than
  a page goes alone (§3.5); a post handed in again keeps the stamp stored
  first, as LXMF does not take again a message it holds (§4.2); holding a
  link renews nothing (§10); what the queue keeps is outside the storage
  limit (§10).
- Two things the standard asks are met on Reticulum 1.5.2 only through
  parts its documentation does not describe: learning that a push got no
  answer (§3.4), and sending a small page as a Resource (§3.5). A later
  release could close either.
- Left as it is: a node takes in a request of any size before it refuses
  it. Reticulum can cap the size, but a request over the cap then fails at
  the device with no reason given. LXMF sets no cap either.

§5 and §8 were built next, on 2026-11-20, and tried against a stock LXMF
client, a stock LXMF propagation node and a third Reticulum instance that
listened. From that build:

- §8 and §5.2 are met only through parts of LXMF and Reticulum that their
  documentation does not describe. LXMF has no entry for an upload or a
  `/get` that arrives on another address's link, and no callback where a
  message enters its store: the node calls LXMF's own handlers, and
  extends the one method every message passes on its way in. Reticulum
  has no call that sends an announce the program did not sign: the node
  sends it as a packet, on each interface by name. A later release could
  close either.
- Where the standard was silent, the build's reading is now the
  standard's: LXMF's answer to `/propagation/get` does not start with a
  bool (§3.3, §8); what `too_large` measures on the link, and `[true]`
  for a message LXMF already holds (§8); a push, like a wake, comes once,
  when LXMF first stores the message (§8); a Distro key that is the
  caller's own, and an announce of the wrong length, are `invalid` (§5.1,
  §5.2); the announce kept is the one handed in last, whatever the time
  inside it (§5.2); a message LXMF stored before the address was
  registered stays LXMF's (§5.3); a subscription under a hash that later
  becomes a Distro Address (§5); a pull hands over Distro Sync messages
  too (§5.4); a year is 365 days, and where LXMF's settings are read
  (§10).
- Three things Reticulum and LXMF do by themselves are now said: an
  announce is new only by a later second, and a run of announces is held
  back by a neighbour (§5.2); each LXMF peer hands the node a message
  RFed has taken once more (§8).
- Left as it is: a node sends its repeats one after the other, though a
  neighbour holds such a run back for a short while. A forgotten Distro
  comes back a little later for it, and nothing is lost. Spreading the
  repeats out would avoid it.
- Written in ahead of the build of §6: a push still unconfirmed on a link
  that the same device's new hello replaces is not woken for, since the
  hello's answer counts it (§3.2).

§6 was built next, on 2026-11-20: the node's side of it, tried against a
stand-in push bridge and a scripted device that hosts its wake address. No
push bridge and no app was built then (§6.4, §6.5). Whether the bridges
are rebuilt or changed in place was decided afterwards (item 16), and
the two bridges took the new form on 2026-11-22 (the last block of this
appendix). From that build:

- §6 is met with calls Reticulum documents, and needed no other.
- Where the standard was silent, the build's reading is now the
  standard's: what one relay is, that registering one twice or removing
  one the node does not keep is `[true]`, and that an alias key which is
  the caller's own, or no key at all, is `invalid` (§6.2); a node takes a
  relay as it is given (§6.2); the copy of a wake for a bridge is
  encrypted to the alias's own key and to no ratchet, so that whatever
  opens the push needs the alias alone (§6.3); a node sends nothing to a
  bridge address that is no `rfed.push` address (§6.3); a bridge refuses
  data of another form with `invalid` (§6.4); how the two bounds of
  Distro Sync count, and that each further message wakes while a bound is
  met, as at today's node (§5.5).
- Three things Reticulum does by itself are now said (§6.3): a packet for
  an address it has no path to leaves on every interface, so a node looks
  first; the answer to a path request brings the path and the key
  together; an instance that runs no transport keeps no paths over a
  restart.
- Left as it was then: each dropped wake asks the network once, and
  nothing spaces the asking. A relay that cannot be reached costs one path
  request for each item that would have woken through it. Stock LXMF asks
  the same way for each message it has no path for. Item 18 changes this:
  a wake with no path asks once and waits for the answer (§6.3).
- Left as it was then: around a node's restart a wake can be missed, for
  a push still unconfirmed when the node stopped (§6.1), and for the first
  wake for each relay after the start of a node that runs no transport.
  The item waits, and comes with the device's next start or wake. Item 18
  ends the second: such a wake waits for the path (§6.3).

§7 and the tiers of §10 were built next, on 2026-11-20: the node's side,
tried with a scripted device against two nodes, its home node and its
backup node. Node peer sync is not built, so the checks handed each item
to both nodes themselves. No app is built (§7.3). From that build:

- §7 and §10 are met by the node's own store and settings, and needed no
  call into Reticulum or LXMF.
- Where the standard was silent, the build's reading is now the
  standard's: what a hello with `since` queues, by the device's channels
  and Distros as they stand at that hello and by each item's arrival, also
  what the device had before, the newest where the queue cannot hold all,
  and nothing for `since` 0 or `nil` (§7.2); that such an entry waits its
  7 days from that hello (§7.2); a push on its way when a hello makes the
  registration silent (§7.2); that a refused silent hello changes nothing,
  and that a registration which has ended leaves no state (§7.1); that a
  setting left out of `[policy.vip]` has the VIP tier's own default, as at
  today's node, and that the two `allow` settings refuse the request only
  (§10).
- A reading taken with no decision to go by, which stands until one
  replaces it: a device's backup node can hand it its own Distro Sync
  message (§5.5, §7.2). The other way is for a node to keep, with each
  Distro Sync message a device hands it, which device that was. That is
  one more thing kept about a user, and it would not cover what node peer
  sync brings.
- Found while checking that build: at today's node a `stamp_cost` left
  out of `[policy.default]` asks no stamp of a post, where this standard's
  node asked 16. Item 15 settled it.
- For §9: a node holds, and offers its peers, a VIP's posts worth less
  than its own default tier asks. §9.3 already has such a post stop at the
  nodes that ask more.

§9 and §11 were built last, on 2026-11-20, and tried against scripted
peers, against more nodes of this standard, and against an old-version
node itself: the Rust node in a build of 2026-10-18, which is not the
build in production. §9 was built as today's nodes sync: every 10 seconds
a node asked each peer for the list of everything it holds. Item 17 has
since replaced that between nodes of this standard, and it stays toward
old-version nodes (§11). From that build:

- §9 is met through the two parts of Reticulum named for §2 to §4 above,
  which its documentation does not describe, and through two more: the
  reason a link closed, and LXMF's own check of a propagation stamp. A
  later release could close any of them.
- Where the standard was silent, the build's reading is now the
  standard's: an announce that answers a path request makes no peer, and
  a node keeps its peers over a restart (§9.1); one list of peers, each
  told apart by the identity Reticulum knows for it (§9.1, §10); the 10
  seconds count from a round's end (now §11), a node runs one round at a
  time with a peer, and it starts its first rounds once its own first
  announce has left (§9.1); what ends a round, the node running no timer
  for it (§9.1); the order of an offer (§9.2), and the two empty answers
  (now §11); that an item too large for what is left is passed over, and
  where the hour begins (§9.2); a stamp of another length, an item the
  node has come to hold meanwhile, items that end in the middle of one,
  and that an item's 30 days count from its arrival at each node (§9.3);
  that the
  node announces `rfed.node` with each of its own announces, answers
  unreadable data there with the empty list, and counts both addresses
  against the same limits (§11).
- Four readings taken with no decision to go by, each standing until one
  replaces it:
  - A node remembers the id of what it has stored for 180 days (§10). The
    build showed what happens without it: an item a node has dropped
    comes back from a peer that still holds it, is handed to the devices
    again, and can go on returning every 30 days. Today's node does the
    same by its code: it wants every id it does not hold, and takes the
    item in as new. Item 10 decides it, since LXMF remembers what it has
    had for that long.
  - Nothing is sent with `/rfed/offer` (§11). The list of ids was a
    third of every round, and no node reads it.
  - A megabyte of the two limits is 1,000,000 bytes, as LXMF counts its
    own. Today's node counts 1,048,576.
  - A node whose answer does not arrive closes the link (§9.1). Reticulum
    tells the asking node nothing of it, and its round would not end.
- Every round sent the whole offer, whatever was new, as between today's
  nodes: 38 bytes for each item the answering node stores, so that two
  nodes that each store 100,000 items passed 3.8 MB each way every 10
  seconds while they were in step. This was first left as it is, until
  item 17 changed it. It stays so only toward old-version nodes (§11).
- Left as it is: a node takes whatever an old-version node on its list
  hands it, also what it did not ask for (§11). Nothing such a node hands
  over can be checked, and the operator's list is all that stands for it.
- Left as it is: where two nodes of this standard lie between two
  old-version nodes, the second old-version node can hold a post twice
  (§11). It ends when the old-version nodes are gone.
- Left as it is: a caller at `rfed.node` needs no identity and draws on
  the same hour as the node's peers (§11), so anyone who reaches a node
  there can use up the hour's 1000 MB. Today's node is the same.
- Not tried with the old-version node itself, only with a stand-in for
  it: a Distro message and a Distro Sync message passing through it, a
  post worth nothing stopping at a node that asks a cost, and its
  announce ending a wait. Not tried at all: LXMF's own sync and node peer
  sync at work between the same two nodes, and anything across more than
  one computer.
- The node has since taken three changes of that day: no stamp asked
  until the operator sets a cost (item 15), the remembered ids, and
  nothing sent with `/rfed/offer`. It has since taken the sync of item 17
  as well, which replaced what was built of §9 between nodes of this
  standard (below, from "The sync of item 17 was built").

With those three changes in the node, sections 4.2, 5.3, 5.5, 8, 10 and
11 were read against it place by place, on 2026-11-20 (the list is the
end of section 6 of the node's `REPORT.md`). Nothing was found in §5.3
and §8. From that reading:

- Where the standard was silent, or could be read two ways, the build's
  reading is now the standard's: a missing stamp is worth 0, so a cost no
  higher than the flexibility asks none, though the announce still tells
  it (§4.2); a node looks last whether it remembers an id, so a hand-in
  it would refuse is refused (§4.2, §5.5); what `too_large` measures of a
  Distro Sync message (§5.5); a node that sends no announce at its start
  begins its rounds all the same, and an announce ends only a wait longer
  than 10 seconds (§9.1); an error of the node's own is `failed` (§9.2);
  when an hour begins, and what the two limits count (§9.2, §11); what
  `limit_mb` counts, that the remembered ids are outside it, and the
  sections of the settings file (§10); which id an item is handed over
  by on `rfed.node`, and that the id an old-version node gave is kept for
  every item it hands over (§11).
- Stock Reticulum does not answer every one of a burst of path requests
  (§9.1). A node with more than about ten nodes to reach in the same
  moment is back with some of them a round later. Nothing is lost.
- Left as it is: no size is checked of what another node hands over. An
  old-version node sets a post no largest size, and such a post passes on
  between nodes that ask no cost. Handed to a device, it goes in a pull
  page of its own.
- Left as it is: an item larger than a node's whole storage, offered by a
  listed old-version node, fails every round with that node and holds
  back what the node offers behind it (§11). With the storage as it
  comes, 2000 MB, no such item exists.
- Left as it is: nothing bounds the ids a node remembers but what arrives
  in 180 days. At the Python node an id takes about 67 bytes: 12 MB for a
  node that takes 1,000 items a day.

The sync of item 17 was built on 2026-11-20 as §9 then had it: an offer,
and then the wanted items in a second request, `/node/items`, which the
peer answered once it had checked them. Sections 9 to 11 were read
against that build place by place (the list is the end of section 6 of
the node's `REPORT.md`), and the writer ran its checks again on
2026-11-22. From it:

- The hand-over is now a Resource with no answer asked, as LXMF hands its
  messages over (§9.1 to §9.3). The request with an answer was the
  writer's and not LXMF's, and the build showed three things about it:
  - a hand-over under about 1 MB that the peer needed more than about 11
    seconds to check was a failed round, though all of it was taken in.
    Reticulum gives such a request up after that time. About 1,600 Distro
    messages were enough on the build's computer, and fewer would be on a
    slower one;
  - an answer of one packet that was back within about a millisecond was
    dropped by stock Reticulum at the asking end, once in 24 runs between
    nodes on one computer;
  - a hand-over over about 1 MB that was never answered left the round
    open for as long as the link was up, with a peer made to say nothing.
    Stock Reticulum reports nothing for a request it sends in more than
    one piece.

  With a Resource the offering node waits for no answer, and Reticulum
  reports by itself whether the transfer arrived. Items 10 and 17 decide
  it: what is open between nodes is done as LXMF does it. Two things go
  with the answer. The offering node is no longer told that an item did
  not pass, which changed nothing in what it crosses off; it meets the
  hold at its next offer, as at an LXMF node. And an error of the
  answering node's own no longer leaves the items to offer (§9.3). The
  node took this change on 2026-11-22 (below).
- Where the standard was silent, or said otherwise, the build's reading
  is now the standard's: the first wait after a failed round is 20
  seconds and not 10 (the 10 seconds are those between two rounds with an
  old-version node, and the first failure doubles them), so a peer's
  announce ends every wait between nodes of this standard (§9.1); a
  listed address whose kind is not known yet is kept as a peer, with no
  link opened to it (§9.1); an item larger than either limit is crossed
  off, and what the hour no longer allows when a hand-over is made is
  offered a second time (§9.2); an answer of another form fails the round
  (§9.2); the hold stops the peer's offers and its Resources, and nothing
  else (§9.3); an answering node learns that its answer did not arrive
  only where the answer was too large for one packet (§9.1, §11).
- Left as it is: an item is now and then offered to a peer that has it,
  where two offers cross (§9.1). It was seen between three nodes that
  list each other, costs one entry of 39 bytes, and is the same between
  LXMF nodes. So that a node does not offer back what it was offered, as
  the reading of item 17 has it, holds where offers do not cross.
- Left as it is: a node that is held off is back after about 300 seconds,
  not 180. Its offers are refused, each is a failed round, and its waits
  are 20, 40, 80 and 160 seconds. LXMF's offering side waits the 180
  seconds once.
- Left as it is: an offer of more than about 26,000 entries, which is
  over 1 MB, leaves the round open while the link is up when no answer to
  it ever comes (§9.1). It takes a peer at fault, or an answer of one
  packet lost on a link that stays up, and was not seen between two
  nodes.
- Left as it is: an offer that fits one packet, answered within about a
  millisecond, can lose its answer at the asking end in stock Reticulum.
  The round then fails after about 12 seconds and the next begins 20
  seconds later. Nothing is lost. It takes two nodes on one computer or
  one local network.
- Not tried: anything but TCP on one computer, so no slow link and no
  loss; the turn of the hour, but with the hour made 15 seconds long; how
  much memory a node takes at a hand-over of 100 MB, 34 MB being the
  largest made between two nodes; with the old-version node itself,
  anything but posts.

The hand-over as a Resource was built on 2026-11-22, and sections 9 to 11
were read against the node again (the end of section 6 of its
`REPORT.md`). No place was found where the node does other than the text
says, and the writer ran its checks again the same day. From it:

- What the request could not do, the Resource does. A hand-over that the
  peer then checked for 16 seconds was a round that worked, with 2,401
  Distro messages in 0.67 MB: Reticulum tells the offering node that the
  Resource arrived before the other node looks inside. With a peer made
  to say nothing to the Resource, Reticulum gave it up and the round
  failed about 5 seconds after its offer, at 0.1 MB and at 3.1 MB in
  three pieces. With the line dead in the middle of a hand-over, the
  round failed 15 seconds after, and the other node took nothing of it.
  Each time the items were offered again after the wait and stored once.
- Measured on the build's computer: 102 MB handed over in about a second,
  each node holding one item of it in memory at a time. Reticulum's own
  compression of a Resource is left as Reticulum has it, as LXMF leaves
  it. On items that are encrypted it saves nothing, and it costs about
  0.065 seconds a megabyte, at most about 4 seconds for a hand-over just
  under 64 MiB: Reticulum compresses nothing larger.
- The build's reading is now the standard's: having asked on a link, a
  node accepts every Resource that peer sends there while the link is up,
  and an item it did not ask for there does not pass (§9.2); the hold
  begins when the node has gone through the whole hand-over, and is on
  every link of that peer (§9.3); at `lxmf.propagation` LXMF's own rule
  holds (§9.2).
- Left as it is: nothing limits a hand-over at the node that takes it. A
  node hands over at most 100 MB at once, but a peer at fault can send
  more, and Reticulum writes all of it to the disk before the node sees
  any of it. LXMF refuses a Resource larger than its sync limit when it
  is advertised, and tells its peers that limit in its announce. A limit
  here alone would close nothing: a node already takes in a request of
  any size, from any caller (above).
- Left as it is: a node accepts no Resource from a peer it holds off,
  where LXMF looks at its throttle only when a peer offers. The two
  differ only for a peer with a second link up when the hold begins.
- Left as it is, as before: an answer of one packet can be lost at the
  asking end, and `[true, []]` and the refusals are such answers. It was
  not seen in this build: 79 of them passed between two nodes, none lost.
- Not tried: a peer that accepts a hand-over and then stops in the middle
  with its link up; a later piece that is not accepted, the peer having
  been held off or forgotten after the first; a caller forgotten as a
  peer while its link is up, which was read in the code only; and, as
  before, anything but TCP on one computer.

The new form of §6.4 was built at the two push bridges that run today on
2026-11-22, as item 16 has it: in `rust/`, on a branch of its own
(`push-new-form`), which is neither merged nor deployed. Both bridges
were read against §6.3 and §6.4, by the build (section 8 of the node's
`REPORT.md`) and by the writer, and the writer ran the checks again the
same day. No push was sent to Apple or to Google. From it:

- A wake packet from the node, on stock Reticulum, reaches a bridge on
  the Rust port of Reticulum and opens there. The link identify and the
  two requests work between a device on stock Reticulum and such a
  bridge, and the answers arrive as arrays.
- Every old address, form, push and row of the two bridges is as it was.
  A bridge with the new form opened a file of tokens written by the
  unchanged bridge and lost nothing, and the unchanged bridge opened that
  file again afterwards. So the change can be put in place and taken out
  again.
- Where the standard was silent, or could be read two ways, the build's
  reading is now the standard's (§6.4): the announce has no app_data; a
  second `/register` replaces the token, and `/unregister` with none
  filed is `[true]`; any str is taken as a token; `no_identity` comes
  whatever the data; an error of the bridge's own is `failed`; a token's
  year is looked at when a wake comes for it, and nothing sweeps; the hex
  is lower case and the base64 has its padding; a packet of another form
  and a wake packet on a link are dropped; only Apple's push has the key
  `rfed` and a collapse id; for a sandbox token Apple's bridge sends to
  both of Apple's hosts.
- Found by the build, and now said (§10, §11): a push token still filed
  in a bridge's old form ties the device's wake address to its Device
  Address in that bridge's file. An app that changes to this standard
  removes the old one first.
- Left as it is: the two bridges take an empty `bin` for the `nil` of
  `/unregister`, and a `bin` that holds the packed array for the array of
  `/register`, where §6.4 has both refused. The port of Reticulum under
  them hands a request's data over as bytes, and telling the two apart
  needs a change there. A device that sends what §6.4 says does not meet
  it.
- Left as it is: the two bridges drop a wake packet with anything behind
  its array, which the text does not ask.
- Left as it is: `rfed.push` is the last address a bridge announces after
  its start, 30 to 40 seconds after it, because the port sends a
  program's own announces ten seconds apart. A node with a wake due
  before then drops it and asks the network, and the bridge answers a
  path request at once. With item 18 the node holds such a wake and
  sends it when the answer is in (§6.3). The announce carries no
  ratchet.
- Left as it is, as at today's bridges: each wake is handled by itself,
  and nothing bounds how many are under way at once, nor how many tokens
  a bridge files. Nothing bounds the length of a token either: like any
  request, `/register` is taken at any size (above).
- Not tried: a real push through Apple or Google, and what they make of
  the new push; the removal of a token they report dead, in the new form;
  production's own file of tokens; the apps, the device being scripted;
  production's old-version node, the build's being one of 2026-10-18,
  whose own wake was driven for a post alone; the announce every 6 hours;
  the images that are built for production, nothing having run on Linux;
  any distance or load.

One run across two computers was made on 2026-11-23: one node on one
Mac, and a second node, the scripted devices and one of
the Rust push bridges on another, joined by TCP across one house's Wi-Fi
with no transport node among them (section 9 of the node's `REPORT.md`).
The build passed it three times in a row with Apple's bridge and once
with Google's, and the writer once with each the same day. Its checks
are ones of the earlier stages, with the far node where a near one
stood. Nothing at the node or at the bridges changed for it, and the
earlier checks passed whole again on the files it shares with them.
From it:

- Each kind of traffic works across the link as it does on one computer:
  a device with a node (the link and its hello, a request, a post
  reaching a second device, a relay registered, a message left, its wake
  straight to the device, and the fetch); node peer sync each way, with
  one hand-over of 2.97 MB; a wake through a bridge; and the home node
  and the backup node waking for one item, with one `id` (§6.4).
- One round trip took about 11 ms. Every step that the checks give 5
  seconds took 0.6 seconds at most, and the hand-over of 2.97 MB under a
  second. No bound was lengthened for the link. The far node ran
  translated, as a program for another kind of processor, and its times
  carry that.
- No answer of one packet was lost: 168 crossed the link in the build's
  four passes, and the quickest was back after about 8 ms. The loss
  recorded above needs an answer that is back within about a
  millisecond, so it stays a matter of one computer, or of a network far
  quicker than this one.
- Found by the run, and now said (§6.3): stock Reticulum (1.5.2) lets an
  instance that runs no transport answer a path request with an announce
  it has heard, naming itself as the way, and such an instance carries
  nothing. In two of the build's first five passes one node took the
  other node for its way to the bridge, and its wake ended there. The
  link is not the cause: forced on one computer, it failed three times
  of three. It takes two nodes joined to each other and each to the same
  bridge, a question for the bridge that reaches a node while another is
  under way there, and a bridge that answers the two nodes in different
  seconds. The misled node did what §6.3 then said: it sent its wake
  once, and asked no proof. By Reticulum's own lines its way is put
  right when an announce of the bridge's own next reaches it, and
  today's bridges announce every 6 hours. The checks now have both nodes
  take the bridge's address from the bridge's own announce; the asking
  of §6.3 stays checked with one node.
- Item 18 followed from it: every wake is proved, and one that is
  not proved is tried again. A wake that ends at such an instance then
  shows as a proof that does not come, and the node drops that path and
  asks afresh before it tries again (§6.3).
  Nothing else is set against that answer: it is Reticulum's, and this
  standard changes nothing of Reticulum's. By the same lines a transport
  node that answers for a path does carry what is sent that way. That
  was not tried, and no run for it is asked for.
- Left as it is: the link had no network name and no passphrase
  (Reticulum's own, on an interface). The port of Reticulum under the
  bridges sends without them whatever its settings say, so a bridge
  cannot join a listener that has them. The two nodes and the devices,
  on stock Reticulum, joined with them.
- Not tried: an app, every device being scripted; a real push; LoRa or
  any slow link; anything beyond one house, with a router or the
  internet between; load; a hand-over of megabytes from the far node to
  the near one; a link that breaks in the middle of a step; hours of
  running; a transport node anywhere; an old-version node, or a third
  node, across a link.

Item 18 was built on 2026-11-23: at the node
(`python/`, `3f846a1`, with its report in `9aeb6e3`) and at both
bridges (`push-new-form`, `51adf14`: one call in each, which sets
`rfed.push` to prove all). The writer read the node's code against §6.3
and ran the checks again the same day, on one computer and across two.
The blocks above tell of the node and the bridges before it: where they
say that a wake is dropped or sent once, they say what was built then.
From the build:

- It works as §6.3 says, with every time taken from Reticulum. Stock
  Reticulum at the node takes the proof that the port of Reticulum under
  the bridges makes, and nothing in the port was changed for it. To a
  relay one hop away T was 12 seconds. A wake that was never proved left
  again 24 and 61 seconds after its first packet and was given up after
  73. A relay that had gone was given up 39 to 40 seconds after the
  wake's one packet. A wake whose proof was lost was proved at its
  second try, and a Rust bridge then sent two pushes with one `id`.
- The case that lost wakes in the run across two computers was forced
  again, six times on one computer and three times across two. Each time
  the first try ended at the instance that carries nothing, the node
  dropped that path, the bridge's own announce answered its asking, and
  the second try was proved. T was 18 seconds there, for a path of two
  hops, and the second try left 18 seconds after the failure.
- One thing was built differently from §6.3 as it stood, and §6.3 now
  says it: the node asks for a path when the wait before the second try
  is over, not at the first failure. The writer of this standard read it
  from stock Reticulum, and a run of the node as a program on a shared
  instance, a Reticulum that several programs on one computer share,
  then showed it. Told to drop the path, the shared instance kept it
  until it next looked at its tables, up to a quarter of a second. The
  node's question came before that, and the shared instance answered
  its own program from that path, with the announce it had kept, and
  asked no interface. The node's own Reticulum knew that announce and
  handed the node nothing. Then the path went. The second and third
  tries ended at the shared instance, which had no path for them, and
  the wake was lost with the network never asked. With the asking at
  the end of the wait, the question left the shared instance 12 seconds
  after the failure, the bridge answered, and the second try was proved.
- The same run showed why a node notes a dropped path itself (§6.3): as a
  program on a shared instance it keeps that path in a table of its own.
  Run once without the note, the second try left with nothing asked, and
  was lost.
- What it costs. A relay that cannot be reached cost one path request for
  each item that would have woken through it. It now costs one wake and
  one path request, or the path request alone where no path was known. A
  relay that takes the packets and proves none costs three wakes and one
  path request. A wake that arrives costs one packet more, its proof.
- On a radio link each of those is airtime, and a device that hosts its
  wake address and is switched off can draw three wakes for an item
  where it drew one. No try leaves before Reticulum's own time for the
  proof of the one before it is over, on any kind of link.
- Before a node of this version meets real relays, a bridge has to be
  built from `51adf14` of `push-new-form` or later, and an app that hosts
  its wake address has to set it to prove all (§6.5). A relay that takes
  wakes and proves none gets each wake three times, and the node logs
  each as not delivered. An earlier build of that branch is such a
  bridge. Neither is out: the branch is unmerged, and no app speaks this
  protocol.
- Read from Reticulum's code and the node's, and not run:
  - on a shared instance, a relay that has gone. When the time for the
    asking is over, the node's own table still has the path, so the
    second and third tries leave and end at the shared instance. The
    wake ends "none of its 3 tries was proved", where a node with a
    Reticulum of its own gives it up after one packet, with "no path";
  - on a shared instance, an asking that a transport node answers from
    an announce it has stored. The node's own Reticulum knows that
    announce and hands the node nothing, so the second try leaves when
    Reticulum's time for a path request is over, 15 seconds late;
  - both would end if such a node dropped the path in its own table too.
    That is not built: no run needed it;
  - more than 1,024 packets out at once. Reticulum keeps that many
    receipts at most, for all the packets a node has out, and ends the
    oldest early. Each wake among them counts as not proved, drops the
    path to its relay and is tried again, though its packet may have
    arrived. A node that sends that many faster than their proofs come
    back would so send wakes again, and ask for paths, for nothing.
    Nothing bounds it;
  - a try that Reticulum cannot send at all.
- Not tried: an app, every device being scripted; a real push; the proof
  through production's gateway, a transport node on the port of
  Reticulum, which has to carry it back; a transport node anywhere; a
  slow link; and on a shared instance anything but a lost proof and the
  first wake after the node's restart, with one bridge on one computer.
- LXMF's schedule stood in §6.3 for a few hours of 2026-11-23, in the
  two commits before the text of item 18, and was built nowhere.

The side-by-side device test ran on 2026-11-23 and 24, with the iPad
left out. Today's node, built from
the set production runs, had a node of this standard beside it; two of
today's apps, unchanged, ran in an iOS simulator and an Android
emulator, and then the phone took the emulator's place; a scripted
device of this standard used the new node. Everything ran on one
computer, on its own loopback address, with a stock Reticulum with
transport on between the apps and today's node (`python/`,
`75b0b7e`, its report's section 11). Nothing reached production. From
it:

- Today's apps kept working when the new node joined: posts and chat
  messages between two apps arrived, each once, before it and after.
- Posts crossed both ways, and so did Distro messages, each once. A post
  from the device reached the apps by today's node's own sync, with no
  stamp, as §11 says.
- A chat message from the device reached the apps, by LXMF's sync from
  the new node to today's node.
- A chat message from an app for the device did not arrive, four times
  of four. The app found no way straight to the device, and left the
  message in today's node's store with a stamp worth 8 to 11. Today's
  node dropped it from its sync to the new node, whose LXMF asks 13 (16
  less 3), and kept it. Item 19 has a node of this standard take such a
  stamp (§11). Run again with that
  setting (`python/`, `f401bd6`), the message arrived four times of
  four, twice from each app, each once, within 25 seconds. Today's node
  then wrote that the new node asks 8, and kept back only a message the
  rig had stamped at 6.
- Not shown: production's shape, where today's node runs transport and
  sits behind the house's gateway; a push; a slow link; more than one
  channel, one device and one computer.

The apps began to move to this standard on 2026-11-24. Building their
first stage
found three things this standard had not said, and it now says them:

- the reason a device gives when it refuses a push: the node's own,
  `failed` or `invalid` (§3.4);
- how a device tells a channel's entry in the hello's list 4 from a
  Distro's: by lists 1 and 2 of the same answer, or by its own record. An
  entry in neither is left from a subscription or registration that has
  ended, and a device with no record of it leaves it to expire (§3.2);
- how an app knows that its old token was removed at the bridge: the
  bridge proves the removal (item 20, §11).

Item 20 was built at both bridges the same day (`push-new-form`,
`0c5bf8e`: one call in each, which sets the old removal address to prove
all), with its checks in `python/` `cec51b3` and its report in
`fc10ddd`. The bridges' checks passed 227 of 227 on one computer. A
removal of a filed token, one where none is filed, and packets of other
forms were each proved within 0.02 seconds of their sending, and handled
and logged as before; an old wake for the removed token then made no
push. The other old addresses proved none of the packets sent straight to
them. Read from the code and not changed: the port of Reticulum under the
bridges proves a packet that comes on a link whenever the link has a
handler for packets, whatever the address is set to prove, where stock
Reticulum goes by the address's setting. So a packet on a link to any of
a bridge's old addresses is proved, as it was before. The removal of
§11.4 is one packet sent straight to the address.

Item 24 needed no change in what the node does: it has run with LXMF's
flexibility at 8 since item 19 (`python/`, `f401bd6`). Its words now
follow §8 (`354293c`, with the report in `259c136`), and a run of its own
showed what §8 rests on. Two nodes had LXMF's settings as the node sets
them, and a third had LXMF's flexibility set to 3. A chat stamped at
exactly 8, handed to the first node on a device's link for a device of
the second, went to the second node by LXMF's own sync, and the device
there fetched it. The third node was not handed it: LXMF wrote that its
stamp was below that peer's requirement of 13. The node's checks passed
875 of 875 on one computer.

Item 25 was built at the node on 2026-11-25 (`python/`,
`6eaf429`, with the report in `ea57fc1`). A run of five nodes and a stock
Reticulum hub, all on one computer, showed what §7.2 asks. A node with no
peers answered `nil`, and one whose only peer announced backup off
answered `nil` as well. A node that listed a peer two hops away, and had
heard another one hop away, named the listed one. Of two peers it had
only heard, one and two hops away, it named the nearer. Each node named
answered the device's silent hello `true`. The node's checks passed 892 of
892. Not shown: a peer with no path, two peers equally near, and a newer
announce that turns backup off.

The apps' seventh stage read §7.1's "knows nothing of the device" as
holding at once after `/forget`. The node keeps the registration while
the device holds its link there, as §3.6 had it, and ends it when that
link closes. Its checks show both: after `/forget` and the link's close
the device's next hello is a first hello, and with nothing registered the
node keeps no record of a device once its link is gone (`python/`,
passed in the run of item 25). The apps close the link after `/forget`.
§3.6, §7.1 and §7.3 now say when the registration ends; nothing changed
at the node.

Item 26 was built at the node on 2026-11-30 (`python/`,
`adabd2b`). A run of six nodes and a stock Reticulum hub, all on one
computer, showed what §7.2 now asks. A node had heard three peers that
take backup and had stored nothing since, and it named none of them. Once
it had stored a post and run a round with each, it named the nearer of
the two whose round worked. It did not name a peer one hop away that
takes only its listed peers and had refused the round. With that nearer
peer stopped, its next round failed, and the node named the farther peer
whose round had worked. On the node as it was before, the same run named
the peer that refuses its rounds, both times. A store made before took
the new column in place and kept its version, so a node from before still
opens it. The node's checks passed 894 of 895. The one that failed found
no old-version node built beside the copy that ran them; given one, that
run passed 25 of 25.
