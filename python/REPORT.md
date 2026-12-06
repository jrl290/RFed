# Stages 1 to 5 of the RFed node in Python, with items handed to a peer as a Resource, the new form at the two Rust push bridges, one run across two computers, and the proof of every wake: report

Stage 1 was written on 2026-11-19. Stages 2 to 5, the three changes that
followed stage 5, and the rebuild of node peer sync were written on
2026-11-20. The hand-over as a Resource was written on 2026-11-22, and its
last runs are of that day.

Section 8 is not of the Python node. On 2026-11-22 today's two Rust push
bridges, Apple's and Google's, took the new form of section 6.4 beside their
old forms, on a branch of `RFed-rust` that is not pushed (the standard's
Appendix B, item 16). Section 8 tells what was built there, which check ran
against which bridge, what is not proven, and, as points 193 to 212, where
the bridges and sections 6.3 and 6.4 part. The node itself did not change
for it: only the rig did.

Section 9 is one run of the checks across two computers, of 2026-11-23: one
node on the M1, and a second node, the rig and a Rust push bridge on the M5,
joined across the house's Wi-Fi. It tells what ran where, each check, what
each step took beside the same step on one computer, what is not proven,
and, as points 213 to 216, what was met on the way. The node did not change
for it either: only the rig did.

Section 10 is the proof of every wake and the three tries of a wake that is
not proved, of 2026-11-23, built from the standard at `a63d7e7` (the
standard's Appendix B, item 18: a node should know when a packet is
dropped). It changed the node's wakes (`rfed/wakes.py`) and, by one call
each, the two Rust bridges. It tells what was built, each check with its
times, the case of point 214 again, the node as a program on a shared
Reticulum instance, the two-computer run again, what is not proven, and, as
points 217 to 237, how section 6.3 was read and what was found. In one thing
the build parts from 6.3 at `a63d7e7`: after a wake's first failure the node
asks the network for another path when the wait before try 2 is over, and
not at the failure (points 235 to 237).

Built from the standard `RFed-spec-next/RFed.md`, branch `next-protocol`.
The node as it stands is built from commit `6258c38`, but for its wakes,
which are built from `a63d7e7` (section 10 of this report). `6258c38`
revised section 9: what a peer wants of an offer is handed to it as a
Reticulum Resource with no answer asked, as LXMF hands its messages over,
and the request `/node/items` is gone. The commit before it, `82e83f6`, had
rewritten section 9 so that nodes of this standard sync the way LXMF
propagation nodes do, each offering a peer what is new to that peer, once
(the standard's Appendix B, item 17), and node peer sync between nodes of
this standard was rebuilt for it. The way stage 5 first built it, a round
every 10 seconds with the whole list, now runs toward old-version nodes only
(section 11). Section 1 tells what is built under "Stage 5", and section 3
has what was measured under "Stage 5". The places where the code and
sections 9 to 11 part are in section 6: points 147 to 171 for the rebuild,
and points 172 to 192 for the hand-over as a Resource, which also say what
is not proven.

Before that the node was built from `3af5bcd`, which took in the findings
of stage 5 and settled its open points. Three of its decisions changed the
node: no stamp is asked until the operator sets a cost, the node remembers
the ids of what it has stored, and nothing is sent with an offer. The last
now holds toward old-version nodes only. They are told under "After stage
5" in section 1, and the readings taken while building them are points 106
to 116 of section 6. Points 117 to 146 are the places where the standard's
text at `3af5bcd` and the node of that commit parted, found by reading
seven of its sections against the node.

Stage 5 was first built from commit `1265373`, which took in the findings of
stage 4. Stage 1 was built from `f26fb3b`, stage 2 from `35a20f5`, stage 3 from
`66d7a78` and stage 4 from `05d6f42`. What each later commit changed in the
sections already built is what the stage before it had built, so that code
needed no change for it.

## 1. What is built

The node of sections 2 to 11 of the standard: everything the standard asks
of a node. It runs as `python -m rfed`, on RNS 1.5.2 and LXMF 1.1.1 as they
are installed in the workspace `.venv`, and on RNS 1.6.2 and LXMF 1.3.2
(section 16). It imports both and changes or copies nothing of either.
LXMF's stamper weighs every stamp (`rfed/stamps.py`, section 16, point
304). Nothing was translated from `RFed-rust/` or from the Rust ports. For
stage 5 the old node's own sync code was read for how today's sync
behaves, as the brief allows, and the Python was written from that
behaviour. For the rebuild of node peer sync LXMF's own peer sync was
read the same way, for how it behaves. Section 3 lists each thing taken from
either (stage 5, point 1).

### Stage 1

- **Section 2.** The node has one address, `rfed.link`, under its own
  identity. It announces it at its start and at the announce interval, with
  the app_data `[name, cost or nil, 3, backup]`.
- **Section 3.** A device opens a link, identifies and says hello. The node
  knows the caller only from Reticulum's identify. It answers `no_identity`
  and `no_hello` as the standard says, for every one of the 15 device
  requests of section 3.3. The hello makes the link the device's link, closes
  an earlier one, renews what the device has registered and answers with the
  lists. Live delivery is a request on the device's link, and the device's
  `[true]` is its proof. What is not delivered waits in the queue and is
  pulled in pages, each page a Reticulum Resource whose proof takes the items
  off the queue. `/forget` ends everything the device has registered and
  deletes nothing that waits for it.
- **Section 4.** Subscribe and unsubscribe, posting with its stamp, Channel
  Fanout to every subscriber (the poster's own device included), and pulling.
  A post is stored with its stamp under an id made from the post.

### Stage 2

- **Section 8, the LXMF propagation node.** Beside `rfed.link` the node runs
  a stock LXMF propagation node under the same identity: `LXMF.LXMRouter` as
  LXMF publishes it, with its propagation node switched on. Its address
  `lxmf.propagation`, its announce, its peers, its store, its stamps, limits
  and expiry are LXMF's. Any LXMF client and any LXMF propagation node is
  served there by LXMF itself, with nothing of RFed in between.
  - `/propagation/upload` and `/propagation/get` on the device's link.
  - What RFed does when LXMF takes in a message, from a device or from a
    peer, in the three cases of section 8: a message for a Distro Address is
    taken by RFed and not kept by LXMF; a message for the Device Address of
    a device that holds its link is pushed to it and stays in LXMF's store;
    where that push is not confirmed, or the device holds no link, the node
    comes to where it decides about a wake, once for a message.
- **Section 5, Distros.**
  - 5.1: `/distro/register` and `/distro/unregister`, with the Distro
    identity's signature over the caller's own public key.
  - 5.2: `/distro/announce`. The node checks the announce as Reticulum
    checks one, keeps one for a Distro, and sends it into the network
    unchanged: at once, and again each time the node announces itself, for
    as long as a device is registered under the Distro.
  - 5.3: catching a message for a Distro Address as LXMF takes it in, and
    the Distro Fanout to every device registered under the Distro.
  - 5.4: `/distro/pull`.
  - 5.5: Distro Sync, `/distro/sync`: the 16-byte mark in front, and LXMF's
    propagation stamp checked over the mark and the message together.
- **The parts of earlier sections that waited for Distros and LXMF.**
  - The hello: list 2 (the caller's Distro Addresses, each with whether the
    node holds the Distro's announce), list 4 (which now counts Distro
    messages under their Distro Address) and position 5 (how many messages
    LXMF holds for the caller's Device Address).
  - The refusal `is_distro` in the hello (3.2), in subscribing (4.1) and in
    posting (4.2).
  - `/forget` ends the caller's registrations under Distros too.
- **Section 10.** A Distro registration lives one year from the device's
  last hello, a Distro's announce for as long as a device is registered
  under the Distro, a stored Distro message 30 days, a queue entry 7 days.
  The queue limits and the storage limit count posts and Distro messages
  together. LXMF's own settings are handed to LXMF.

### Stage 3

- **Section 6.2, the alias and the relays.** `/notify/register` and
  `/notify/unregister`. A relay is a wake address (`rfed.notify` under the
  alias) with a bridge or with none. A device has at most 4 (`too_many`),
  and the node refuses with `not_allowed` when `allow_notify_registration`
  is off for the caller's tier. A relay ends with `/forget`, and one year
  after the device's last hello. A device that has only a relay registered
  stays registered while it holds no link.
- **Section 6.1, when a node wakes a device.** The one place `Links.queued`
  asks the table for whatever was not given live. An LXMF message for the
  Device Address wakes, and so does a message for the Distro. A Distro Sync
  message wakes at the two bounds of section 5.5. A post wakes when the
  subscription has the wake flag. A wake goes to each of the device's
  relays, and a device with none is not woken.
- **Section 6.3, the wake.** `[node, message, channel or nil]`, encrypted to
  the alias. It goes straight to the wake address as one packet, or to a
  push bridge as one packet `[wake address, id, encrypted wake]`. With no
  path, or for a bridge with no key yet, the node asks the network and
  drops the wake. A wake is sent once, asks no proof and is never kept.
  *(No longer so. Since the standard at `a63d7e7` every wake packet asks
  for Reticulum's proof, a wake that is not proved has three tries, and a
  wake with no path waits for one: section 10 of this report.)*
- **The hello (3.2).** List 3 names the caller's relays. A push still
  unconfirmed on a link that the device's new hello replaces is not woken
  for: the item waits, and the hello's answer counts it.
- **Not built, as the brief says:** a push bridge (6.4) and a device's own
  wake address (6.5). `tests/bridge.py` is a stand-in for the first, and the
  scripted device does the second, only so that the node's side can be
  checked. Nothing here talks to Apple or Google.

### Stage 4

- **Section 7.1, the registration's state.** A device's registration at a
  node is active or silent. The last hello decides, and the node keeps the
  state with the device for as long as the device is registered there. The
  setting `[node] backup` (default yes) is what the announce's `backup`
  says. With `backup = no` the announce says false, and a silent hello is
  refused `no_backup`. A silent registration takes every request an active
  one takes: the device subscribes, registers under a Distro, hands in the
  Distro's announce, registers relays, posts and pulls there as at its home
  node, and its silent hello renews what it has registered.
- **Section 7.2, what a node does for a silent registration.** Nothing is
  queued for the device, nothing is pushed to it, and it is woken for
  nothing, whether it holds its link or not. The item is kept in the store
  as for any device, and LXMF holds an LXMF message as always. Everything
  that arrives for a device comes through one place, `Links.hand`
  (`Links.hand_lxmf` for an LXMF message), and that is where a silent device
  gets nothing, whichever way the item came in: a post made here, a message
  for a Distro that LXMF took in from a device or from another LXMF node, a
  Distro Sync message, an LXMF message for the Device Address. What node
  peer sync brings (stage 5) comes through the same place.
- **A hello that makes a silent registration active and gives `since`**
  (3.2, step 4; 7.2). The node queues what arrived here for the device in
  the last `since` seconds: the posts of its channels and the messages of
  its Distros, Distro Sync messages among them, that the store holds with an
  arrival time in that span. The answer lists them as waiting, and the
  device pulls them. No push and no wake comes of it. An item already queued
  for the device is not queued a second time, and the queue's limits apply.
  At any other hello `since` is ignored.
- **A hello that makes an active registration silent** (7.2). Nothing more
  is queued or woken for. What is queued stays until it is pulled or
  expires. A push that was on its way at that moment, and is then not
  confirmed, stays queued in the same way and wakes no one.
- **Section 10, the VIP tier.** `[vip] subscribers` holds the Device
  Addresses of the VIP devices, and `[policy.vip]` the VIP tier's six
  settings. `Settings.tier(device)` sorts a device into its tier, and each
  of the six acts for a device of its tier: the cost and the flexibility of
  its posts, its queue, the items in its pull page, whether it may
  subscribe, whether it may register relays. Position 6 of the hello's
  answer tells a VIP device its tier's stamp cost of a post, with 0 for "no
  stamp asked". For a device of the default tier it is nil.
- **Left to stage 5 then:** node peer sync and old-version nodes (sections 9
  and 11). **Not built, as the brief says:** the app's side (7.3), which the
  scripted device plays in the checks; and a push bridge, as before.

### Stage 5

Built first, and replaced, twice. First a round with every peer each 10
seconds, in which the peer listed every item it stores (`/node/offer`) and
the node fetched what it wanted (`/node/get`): that way now runs toward
old-version nodes only (section 11). Then, with the rounds of today, the
items a peer wanted were handed over as the data of a request,
`/node/items`, which the peer answered `[true]` or `[false, "invalid"]`:
that request is gone.

Built now, between nodes of this standard, from the standard at `6258c38`:
node peer sync the way LXMF propagation nodes sync, with the items handed
over as a Reticulum Resource that asks no answer, as LXMF hands its messages
over. That was decided on 2026-11-20 (the standard's Appendix B, item 17),
and the rule of 2026-11-19 is that anything open between nodes is done as
standard LXMF Propagation does it (item 10).

- **Section 9.1, the peers.** As before. A node's peers are the nodes its
  settings list (`[peering] static_peers`) and the nodes whose link announce,
  with version 3, it has heard. With `from_static_only` only the listed ones
  are. The node keeps its peers in its store, so it knows them after a
  restart. A peer that is not listed is forgotten when the node has not
  heard it for 14 days, counted from its last announce or from the last
  round with it that worked. A listed peer is never forgotten.
- **Section 9.1, what is still to offer.** For each peer of this standard
  the node keeps, in its store and over a restart, the ids of the items it
  has still to offer that peer. An item the node stores is to offer to every
  such peer but the one that handed it over, whichever way it came: handed
  in by a device, caught from LXMF, taken from a peer, or taken from an
  old-version node. An id is crossed off for a peer when the peer has
  answered for it (it was handed the item, or did not want it), when the
  peer itself offers that id, when the node lets go of the item, and when
  the peer is forgotten. A node that becomes a peer is offered what the node
  stores from then on, and nothing from before.
- **Section 9.1, the rounds.** The node runs a round with a peer only while
  something is to offer it: one link to the peer's `rfed.link`, the node's
  identity shown, an offer (`/node/offer`) and the hand-over of what the
  peer wants of it, in turns until nothing is left to offer, and the link
  closed. What the node stores while a round runs goes in that round's next
  turn, on the same link. With nothing to offer no link is opened, and
  nothing of node peer sync passes between two nodes. A round that fails
  leaves what was not crossed off still to offer, and the next round waits:
  20 seconds after the first that fails, twice as long after each further
  one, up to an hour. An announce of the peer ends a wait that still runs,
  and the doubling begins again; so does a round that works. After a round
  that worked there is no wait.
- **Section 9.2, the offer.** `/node/offer` is the one request of node peer
  sync, and it is answered only to a peer. It carries `[[hash, id, value,
  distro], ...]`, the oldest item first, and is answered `[true, [the ids
  wanted]]`. `/node/get` and `/node/items` are gone. The refusals, in the
  standard's order: no identity on the link `no_identity`, an identity that
  gives no peer's address `not_a_peer`, a peer that is held off `throttled`,
  data of another form `invalid`, an error of the node's own `failed`.
- **Section 9.2, the hand-over.** When the answer names ids, the offering
  node sends the items wanted as one Reticulum Resource on the same link,
  with no request and no answer. Its data is the items one after another in
  the order asked, each as `hash (16) | stamp length (1) | stamp | item
  length (4) | item`, a Distro Sync message with its mark in front, and no
  msgpack around them. The node writes them to a file as it reads them from
  its store, one item in memory at a time, and gives Reticulum the file. It
  crosses off what it sent when Reticulum reports the Resource complete, as
  LXMF's `LXMPeer` marks its messages handled then. A Resource the peer does
  not accept, or one that does not arrive whole, is a failed round: what it
  held stays to offer, and the wait is the one after any failed round. The
  node sets no timer of its own on a hand-over: Reticulum ends one that gets
  no further.
- **Section 9.2, accepting a hand-over.** Reticulum asks the node whether it
  accepts a Resource that comes with no request, once for each piece of one
  it sends in several. The node accepts it only on a link where it has asked
  for items: from a peer whose offer on that link it answered with ids,
  which is still a peer, and which it does not hold off. Every other is
  rejected, which Reticulum tells its sender at once. Nobody is held off for
  a Resource that was not accepted. This holds on every link at `rfed.link`,
  a device's too.
- **What a node wants of an offer.** An entry whose id it does not remember;
  whose hash is, with `distro` false, a channel one of its devices
  subscribes to and no Distro Address registered here, or with `distro`
  true, a Distro Address one of its devices is registered under; and whose
  value is at least its own cost less its flexibility. For a post that is
  the cost the node announces, and for a Distro message the cost LXMF asks
  here. A silent registration counts like an active one. Every id a peer
  offers is crossed off for that peer: it has the item.
- **Section 9.3, taking items in.** The node takes nothing on a peer's word.
  Reticulum hands it the whole Resource as a file, once, however many pieces
  it came in, and the node reads it item by item. Each item is checked as
  the kind the wanted entry gave it. The node makes the id itself and takes
  only an id it asked for on this link; it checks the stamp itself; and a
  Distro message must begin with the Distro Address it came under. What
  passes is stored with its stamp and fanned out through the place every
  item comes through, so a device is pushed, queued and woken for it as for
  an item a device handed in. An item that does not pass is not stored, and
  the others of the hand-over are kept. The node then closes the link and
  holds the peer off for 180 seconds, as LXMF tears the link down and
  throttles the peer: its offers are refused `throttled`, and no Resource of
  its is accepted on any link. The hold stops nothing else: the node's own
  rounds toward that peer go on. It is kept in memory only, so a restart
  ends it. Two kinds of item are left out with no fault of the peer's, and
  then the link stays up and nobody is held off: one whose hash has changed
  its kind at the node since the node asked, and one larger than the node's
  whole storage. By the time the node looks inside a hand-over, Reticulum
  has told the peer that its Resource arrived, so the peer has crossed off
  every item of it and offers none of them again, whatever the node made of
  them. An error of the node's own while it takes a hand-over in can be
  answered to nobody: the node writes it to its log, and what it had not
  stored of that hand-over is lost to it from that peer, as at an LXMF node.
- **Section 9.2, what a node hands over.** One hand-over carries up to
  `channel_transfer_limit_mb` (100 MB), and all hand-overs of an hour
  together up to `channel_sync_limit_mb` (1000 MB). The answers on
  `rfed.node` draw on the same hour. An offer names no more than those
  limits would let the node hand over if the peer wanted all of it. What
  does not fit stays to offer and goes in a later turn, or once the hour is
  over. An item larger than one hand-over may carry is crossed off and never
  offered. Nothing limits a hand-over at the node that accepts it: the
  limits are the sender's.
- **Section 11, old-version nodes.** As before. The node holds `rfed.node`
  under its identity and announces it with the old app_data, each time it
  announces itself. There it answers `/rfed/offer` and `/rfed/get` in
  today's forms to any caller, and `/rfed/backup/push` with the bare `true`,
  keeping nothing. With the old-version nodes its settings list, and with no
  other, it runs a round every 10 seconds on those two paths. Every byte
  string of the two requests is a msgpack array of integers there, in both
  directions. An item taken from an old-version node is stored under the id
  this standard gives it, with the id the old-version node gave kept beside
  it; it has no stamp, is worth 0 to the nodes of this standard, and is to
  offer to every peer of this standard. An old-version node is offered
  nothing: it asks for itself, and `/rfed/offer` lists every item the node
  stores, whichever way it came.
- **Which kind of node a listed address is.** As before. `static_peers` is
  one list of addresses. The node learns the kind from the identity
  Reticulum knows for the address: a new-version peer when that identity
  makes the address an `rfed.link` address, an old-version node when it
  makes it an `rfed.node` address. Until it knows the identity it does
  nothing with the address but ask the network for its path.
- **Not built, as the brief says:** the push bridges, the apps, anything of
  production. Nothing changed in how channels and Distros work.

### After stage 5: the three changes at `3af5bcd`

The standard at `3af5bcd` settles the open points of stage 5 (section 7).
Three of its decisions change the node, and they are built. Nothing else of
the node changed.

- **A. No stamp is asked until the operator sets a cost (section 10).**
  `stamp_cost` is 0 by default in both tiers; it was 16 and 8.
  `stamp_flexibility` keeps its defaults, 3 and 2. A setting left out of
  `[policy.vip]` still has the VIP tier's own default, so an operator who
  sets a cost for the default tier alone asks the VIP devices none. With
  nothing set, the node's announce says nil for the cost and so does the
  announce of its old address; a VIP's hello says 0 at position 6; a post
  with no stamp is taken from a device and from a peer; and a post is wanted
  from a peer whatever it is worth. LXMF's own cost for a Distro message is
  not touched.
- **B. Remembered ids (section 10, "Expiry").** The node remembers the id of
  every item it stores for 180 days from the item's arrival there: over a
  restart, and after the item itself is gone, whether it went at its 30 days
  or for the storage limit. Nothing renews the 180 days. An item whose id
  the node remembers is not stored and not fanned out again, whichever way
  it comes:
  - a device that hands it in at `/channel/publish` or `/distro/sync` is
    answered `[true]`;
  - it is wanted from no peer, and from no old-version node;
  - what LXMF's own sync hands over once more is dropped, and a device that
    uploads it at `/propagation/upload` is answered `[true]`, both as before.

  The id an old-version node gave to an item is remembered beside the item's
  own, for the same time. It is recorded also when the item it came with was
  not taken in, because the node remembers the item's own id. The ids are
  forgotten by the means the 30 days end by: at the start of each request,
  each time LXMF takes in a message, and at each step of a round. The node
  runs no timer for it. For a round the ids are never loaded: the offered
  ids that could be wanted are looked up in the store.
- **C. Nothing is sent with an offer (sections 9.2 and 11).** The data of
  the node's own `/node/offer` and of its own `/rfed/offer` was the empty
  list. *Since the rebuild this holds for `/rfed/offer` alone, toward
  old-version nodes. Between nodes of this standard `/node/offer` now
  carries the offer itself (section 9.2 at `82e83f6`).* The node still
  reads nothing of what a caller sends with `/rfed/offer`.

So the return of point 95 no longer happens. An item a node has let go of is
not fetched back from a peer that still offers it, and no device is handed
it or woken for it a second time. The store's form changed with B, so its
build number was 6 then, and nothing is converted (point 116). It is 7 since
the rebuild (point 170).

### How the code is laid out

| File | The part of the standard |
|---|---|
| `rfed/settings.py` | Section 10: the settings, the two tiers and which devices are VIP, the fixed limits and lifetimes |
| `rfed/store.py` | Everything RFed keeps, in one SQLite file, and every statement that touches it |
| `rfed/node.py` | Section 2: the address and the announce |
| `rfed/link.py` | Section 3, in the standard's own order: 3.1 to 3.6. Section 7 is here too: the state a hello sets, the hello with `since`, and the one place where a silent device gets nothing |
| `rfed/channels.py` | Section 4, in the standard's own order: 4.1 to 4.4 |
| `rfed/distros.py` | Section 5, in the standard's own order: 5.1 to 5.5 |
| `rfed/wakes.py` | Section 6: the relays (6.2), the table of 6.1, and the wake (6.3) |
| `rfed/propagation.py` | Section 8: LXMF's router, the two requests on the device's link, and the three cases |
| `rfed/peers.py` | Section 9, in the standard's own order: 9.1 the peers and the rounds, 9.2 the offer and the hand-over, 9.3 taking items in |
| `rfed/old.py` | Section 11: the old address and its announce, the three old requests, the rounds with old-version nodes, and the old form of a byte string |

What node peer sync uses is in one place each, for a post and for a Distro
message:

| | A post (section 4.2) | A Distro message (sections 5.3 and 5.5) |
|---|---|---|
| What the node stores | the `items` table in `rfed/store.py` | the same table |
| | its id, its channel, the hash a wake names it by, when it arrived here, its stamp as it came, what the stamp is worth, the post | its id, its Distro Address, whether it came with the mark (the row's `kind`), the hash a wake names it by, when it arrived here, its stamp as it came, what the stamp is worth, the message without the mark and without the stamp |
| How its id is made | `post_id` in `rfed/channels.py` | `message_id` in `rfed/distros.py` |
| How its stamp is checked | `stamp_value` and `least_worth` in `rfed/channels.py` | LXMF's `LXStamper.validate_pn_stamp`, over the message, or over the mark and the message together |
| The hash a wake names it by | `post_hash` in `rfed/channels.py` | `message_hash` in `rfed/distros.py` |
| How long its id is remembered (section 10) | 180 days from its arrival here: the `remembered` table in `rfed/store.py`, written by `Store.put` and asked by `Store.remembers` | the same |
| What a hello's `since` is measured against (section 7.2) | when the post arrived at this node | when the message arrived at this node |
| What a peer is told its stamp is worth (section 9.2) | `stamp_value`, worked out once when the post arrives and kept with it; 0 for a post with no stamp | what LXMF's check found the stamp to be worth, kept with the message; 0 for one with no stamp |
| Where one from a peer is taken in (section 9.3) | `Peers.take` and `Peers.keep` in `rfed/peers.py`, then `Channels.fanout` | the same two, then `Distros.fanout` |

### How the node keeps things

- One request is one database transaction. A post or a Distro message that
  is stored is, in the same transaction, noted for each device it is for.
- Nothing that waits for a device lives only in memory. A push that is on its
  way is written down before it leaves. If the node is killed at that moment,
  the item is found queued at the next start. This is checked by killing the
  node, for a post and for a Distro message.
- An LXMF message for a Device Address is never in RFed's store or queue. It
  is in LXMF's store, where the device fetches it. A Distro message is in
  RFed's store and never in LXMF's.
- RFed runs two timers, both the standard's own: the announce interval, and
  the wait before the next round with a peer. That wait follows a round that
  failed; it lasts until the hour is over where the hour allows a peer
  nothing; and it is the 10 seconds between two rounds with an old-version
  node. Between nodes of this standard nothing waits after a round that
  worked: the next round begins when something is to offer. What has
  outlived its time is forgotten at the start of each request, each time
  LXMF takes in a message and at each step of a round, so nothing that has
  expired is ever acted on.
  The ids the node remembers are forgotten there too, 180 days after their
  items arrived.
  LXMF runs its own schedule for its own store and its peers.
- Nothing is sent a second time, and nothing waits and tries again. An item
  whose id the node remembers is answered `[true]` and handed on to no one
  again.
- The ids the node remembers are one table of its store, `remembered`: the
  id, and when the item arrived. A row is written once, by the statement
  that stores the item, and nothing changes it afterwards. Whether an id is
  remembered is asked inside the transaction that would store the item, by
  the table's key. The table is never read as a whole. For a round, the ids
  a peer offers that could be wanted are looked up 400 at a time, each 400
  in a short transaction of its own (section 3, "The changes at `3af5bcd`",
  point 1). An id takes 67 bytes of the store's file, outside `limit_mb`.
- The hash a wake names an item by is taken once, when the item arrives, and
  kept with each queue entry (32 bytes). No wake reads an item.
- A wake is decided inside the transaction that queues the item, and leaves
  once that transaction is on disk, from one thread of its own. No request
  waits for a wake to be encrypted or sent. A wake that is due is in memory
  only, until it has left or been dropped.
- Whether a device's registration is active or silent is kept in the
  device's row, so it is the same after a restart. The row ends when the
  device has nothing registered here and holds no link, and the state ends
  with it.
- A hello with `since` asks each of the device's channels and Distros by
  itself, for no more items than the device's queue may hold, and reads no
  item's body: the store keeps the small things of an item in front of its
  body, and has an index by channel or Distro Address and arrival time. So
  the work is bounded by what is for the device, whatever else the store
  holds. Timed with the store alone, no Reticulum: 4 ms for a device with
  500 items in its span, 200 of them of 500,000 bytes each, in a store of
  118 MB that also held 100,000 posts of other channels.
- What the node knows of its peers is one table of its store: the address,
  which kind of node it is, when it was last heard, the wait that runs, and
  when the next round is due. A second table has what is still to offer
  each peer, one row for a peer and an item's id. The row is written by the
  statement that stores the item, for every peer but the one that handed it
  over, and the store itself drops the rows of an item it lets go of and of
  a peer that is forgotten. Both tables are the same after a restart
  (section 3, stage 5, point 2).
- A round is driven by Reticulum's own reports: the link came up, an answer
  arrived, the link closed, a request failed. One thread starts a round
  with a peer when something is to offer it, or when the 10 seconds of an
  old-version node are over, and sleeps otherwise; a stored item, a peer's
  announce and a round's end wake it. No round holds the store's lock while
  it waits for the network, none runs on the thread of a request the node
  is answering, and no timer of the node's ends one.
- A hand-over is one Reticulum Resource the node makes itself, with no
  request around it. The node reads the items one at a time from its store
  and writes them to a temporary file, so it holds one item in memory, and
  gives Reticulum the open file. Reticulum sends it in pieces of about a
  megabyte, and whether it compresses them is left to Reticulum, as LXMF
  leaves it. A hand-over the node is given comes from Reticulum as an open
  file too, and is read item by item. The answer to `/node/offer` that names
  ids, and the answers at the old address, leave as a Reticulum Resource the
  node makes itself, without compression.
- What a stamp is worth is worked out once, when the item arrives, and kept
  with the item. So an offer reads a few small columns of each item still
  to offer the peer, and no item's body.
- The bytes that the hand-overs of an hour have carried are counted in
  memory. A node that is started again begins a new hour. The hold on a
  peer whose item did not pass, what the node asked a peer for on a link,
  and which peer it asked there, are in memory too.
- An id that an old-version node gave to an item is kept in a table of its
  own, beside the item's own id among the ids the node remembers. It is
  forgotten with that id, 180 days after the item arrived, so it outlives
  the item.

## 2. The checks

`tests/device.py` is a scripted device on stock RNS and stock LXMF.
`tests/run.py` holds the checks. They drive the real program over Reticulum
links, and each check names the section it proves. Four more programs stand
around the node as strangers would, with nothing of RFed's code in them:

- `tests/outsider.py`: a third Reticulum instance, joined to the node alone.
  It hears what the node sends into the network, and it holds a stock LXMF
  client (`LXMF.LXMRouter`) that sends through the node's `lxmf.propagation`
  and fetches from it.
- `tests/peer.py`: a stock LXMF propagation node (`LXMF.LXMRouter` with its
  propagation node on). It and the node's LXMF peer and sync by themselves.
- `tests/bridge.py`: a stand-in for a push bridge, which speaks section 6.4
  as it is written. It has the one address `rfed.push`, and takes `/register`
  and `/unregister` on a link identified with an alias. For each wake packet
  whose wake address it holds a token for, it writes down the push it would
  send: the token, `id` as 32 hex characters and the wake as base64 under the
  key `rfed`, and `id` as the collapse id. It sends nothing to Apple or
  Google. It is a stand-in for the checks, not a bridge.
- `tests/stock.py`: the stock RNS behaviour the node leans on, tried with no
  RFed code in between.

`tests/bridges.py` is not among them. It holds the checks of the two Rust
push bridges, with a Rust bridge where the stand-in stands, and section 8
tells them.

For section 9 three more things stand around the node. A scripted peer
(`ScriptedNode` in `tests/device.py`) is as much of a node as node peer sync
sees of one: it hosts a link address in the checks' own Reticulum and
announces it. It answers `/node/offer` as the check has set it: which ids
it wants, a refusal, or no answer at all. With the Resource it is then
handed it does what the check has set: it accepts it, does not accept it,
says nothing to it, or closes its link as it begins to arrive. And it
offers and hands over itself, on a link of its own to the node, so a check
can hand over exactly the items it means to, the wrong ones among them, and
can send a Resource where the node has asked for nothing. Real nodes are
joined to each other: a node can listen for other nodes of the run, which
join it by a TCP connection of their own, so that chains can be made in
which two nodes never hear each other. And a relay of the rig's (`Tap` in
`tests/device.py`) can stand in that connection and count every byte that
passes each way between two nodes. A check can have it pass nothing more
from a given byte on, in both directions and without a word to either node:
that is a line that goes dead.

For section 11 there are two stand-ins and the real thing. The scripted peer
can stand in for an old-version node: it then hosts `rfed.node` and speaks
the old forms. `OldDevice` is a device of the old protocol, scripted from
the old node's own test clients. And `RealOldNode` starts the old-version
node itself, the program RFed-rust built on the M5, with a data folder of
its own under the run's folder and interfaces on 127.0.0.1 alone.

`tests/measure.py` is not a check. It measures the bytes between two nodes
in step, for this build and for an earlier one that it runs from a folder of
its own; how fast a node takes in what a peer hands it; what a hand-over
does to the round when the peer needs long to check it; what the largest
hand-over costs two nodes in time and in memory; what a large offer costs;
and what working out what a node wants costs when it remembers 600,000 ids
(section 3, stage 5, points 3 to 5).

For section 6 the scripted device has an alias. It can host its wake address
(section 6.5), and it can register a token at the stand-in bridge. It opens
each wake with its alias and compares the wake's `node`, `message` and
`channel` with what it then pulls or fetches: `message` must be the hash the
device works out by itself from the item.

For section 7 the scripted device plays the app of section 7.3 against two
nodes, a home node and a backup node. In the `backup` run each node is
joined to the checks' own Reticulum instance alone. The two do not hear each
other, and nothing syncs between them. Where section 7.2 needs "what arrived
here", the check hands the same post or message to both nodes itself. In the
`backup-sync` run the two nodes list each other, and everything the backup
node has of the device's channels and Distros came by node peer sync.

How to run them (on the M5, from this folder on the M1; `<host>` is the M5
as ssh reaches it, and `<folder>` the folder there that holds RFed-python,
`.venv` and RFed-rust):

    rsync -a --delete --exclude runs/ --exclude __pycache__/ --exclude .git/ ./ <host>:<folder>/RFed-python/
    ssh <host> 'cd <folder>/RFed-python && ../.venv/bin/python tests/run.py'
    ssh <host> 'cd <folder>/RFed-python && ../.venv/bin/python tests/stock.py'
    ssh <host> 'cd <folder>/RFed-python && ../.venv/bin/python tests/measure.py'

`--only RUN ...` runs some of the runs alone. The `real` run needs the
old-version node built at `RFed-rust/target/release/rfed`; nothing of that
checkout is changed.

Results on the M5 on 2026-11-22, with Python 3.13.16 and stock rns 1.5.2 and
lxmf 1.1.1, on the code of commit `cb52115`. Every check was run three times
in a row, `tests/stock.py` after each run of `tests/run.py`:

| | Passed | Failed | Time |
|---|---|---|---|
| `tests/run.py`, first run | 835 | 0 | 1242.7 s |
| `tests/stock.py` after it | 39 | 0 | 208.5 s |
| `tests/run.py`, second run | 835 | 0 | 1242.8 s |
| `tests/stock.py` after it | 39 | 0 | 208.4 s |
| `tests/run.py`, third run | 835 | 0 | 1243.4 s |
| `tests/stock.py` after it | 39 | 0 | 208.4 s |

*(Since section 10 of this report `tests/run.py` has 863 checks and
`tests/stock.py` 43: the table there.)*

The three runs name the same 835 checks, and the three of `tests/stock.py`
the same 39. Four checks name a number that a run measures or counts, and
those differ from run to run: the seconds after which a round with no answer
ends (11.3, 12.3 and 11.9); the megabytes that had passed when the line went
dead (1.52, 1.53 and 1.52); the seconds a node needed to check 2,401
propagation stamps (16.2, 16.2 and 16.6); and one check of the triangle,
whose count depends on the order its three nodes fall into (below, under how
the checks of sections 9 and 11 are made).

The code is that of commit `cb52115`: the checksums of the 20 Python files
under `rfed/` and `tests/` on the M5, taken before the runs and after them,
are that commit's. The node's part of the hand-over as a Resource is commit
`63a20ba`, and the checks are `104eda5`; `cb52115` changed wording only
(next paragraph).

**These three runs were the second attempt.** The first was stopped by hand
eight minutes into its first run, with nothing failed: one check's text and
three comments still spoke of a hand-over as answered. They were corrected
(`cb52115`), and the three runs began again. Before the attempts each run
was made by itself until it passed, and the node was broken on purpose in 24
ways (below).

Before this build there were 817 checks. 785 of them are there as they were:
783 word for word, and 2 that differ only in a number they count (how many
ids of items that did not pass are looked up in the stopped store, and how
many answers the devices were given). 32 say the same rule as the node keeps
it now. 18 are new. No check went whole: each check that named
`/node/items`, or an answer to a hand-over, is there as a check of the
hand-over.

**The 32 checks that changed** are in the runs `defaults`, `small`, `step`,
`forms`, `allowance` and `pieces`. Where a check had "the answer is
`[true]`" it has "Reticulum reports the Resource complete". Where a caller
was refused both requests, its offer is refused and its Resource is not
accepted. Where an item that does not pass was answered `[false, "invalid"]`
with the peer held off, the node closes the link and holds the peer off (the
ten ways of the build before, each with its check). Where a peer closed its
link in place of answering, it closes it as the Resource begins to arrive.
Three things those checks tried went with the request:

| What a check tried | What is there now |
|---|---|
| A hand-over of nothing is answered `[true]` | Nothing: a node sends no Resource when nothing is wanted. The offer answered `[true, []]` ends that turn of the round (`forms`, `sync`) |
| `/node/items` with data that is no `bin` (nil, a list of items, a str) is refused `invalid`, and the caller is not held off | The data of a Resource is bytes whatever the peer sends. Bytes that are not laid out as a hand-over are read as one that ends in the middle of an item, or as items that were not asked for, and the peer is held off: a hand-over cut three bytes short, and a post with msgpack around it (`forms`) |
| The peer's answer decides what becomes of what was sent: crossed off on `[true]` and on `[false, "invalid"]`, still to offer on any other refusal | What Reticulum reports decides: crossed off when the Resource is complete, whatever the peer makes of the items; still to offer when it is not accepted, when nothing is said to it, when the link closes and when the line goes dead (`forms`, `handover`) |

The 18 new checks: 1 of section 9.1, 4 of 9.2 and 9 of 9.3, and 4 about the
two programs of the `handover` run. Of 9.1: a hand-over that breaks when the
line goes dead. Of 9.2: `/node/items` has no answer; a peer that says
nothing to the Resource; a hand-over the peer checks for longer than
Reticulum waits for an answer; and which Resources the node accepts, on its
own code. Of 9.3: a post with msgpack around it, the eleventh way an item
does not pass; the hold stopping nothing else of the node's; between two
real nodes, an item left out with no fault, an item that does not pass, a
restart that ends the hold, every hand-over taken in once, and the stores
afterwards; an item's length, which is a peer's word; and an error of the
node's own while it takes a hand-over in.

**The build before this one,** node peer sync rebuilt as LXMF syncs, was run
the same way on 2026-11-20, on the code of commit `44eb7e7`:

| | Passed | Failed | Time |
|---|---|---|---|
| `tests/run.py`, first run | 817 | 0 | 1109.5 s |
| `tests/stock.py` after it | 32 | 0 | 168.8 s |
| `tests/run.py`, second run | 817 | 0 | 1109.7 s |
| `tests/stock.py` after it | 32 | 0 | 168.3 s |
| `tests/run.py`, third run | 817 | 0 | 1109.3 s |
| `tests/stock.py` after it | 32 | 0 | 169.1 s |

Its three runs named the same 817 checks, and the three of `tests/stock.py`
the same 32. Three checks named a number that a run measures or counts, and
those differed from run to run: the seconds after which a round with no
answer ends (11.7, 11.3 and 11.7), and the two checks of the triangle, whose
counts depend on the order its three nodes fall into (below, under how the
checks of sections 9 and 11 are made).

The code was that of commit `44eb7e7`: the checksums of the 20 Python files
under `rfed/` and `tests/` on the M5, taken before the runs and after them,
were that commit's. The node's part of the rebuild is commit `360c0fc`. The
checks are `c35f140`, `2d02b9a` and `44eb7e7`. The writer of the
standard ran that build's last commit, `142af82`, once more on the M5 on
2026-11-22: 817 of 817, and 32 of 32.

**Those three runs were the third attempt.**

- The first attempt ran the checks of `c35f140` and was stopped after its
  first run, in which 814 checks passed and 2 failed. Both faults were the
  checks' own. One looked for an older wording of the line a node writes at
  its start. The other counted the offers of the triangle pair by pair, and
  those counts depend on the order in which three nodes that all hold an
  item come to offer it (point 153). Both were rewritten, and the triangle's
  run was made six times by itself. In one of the six its other check
  failed the same way, in the mirrored order, and was rewritten too
  (`2d02b9a`). Twelve more runs of the triangle followed: eleven passed, and
  one stopped on a lost answer, which is point 171.
- The second attempt, on `2d02b9a`, passed its first run (816 checks in
  1110.4 s) and the `tests/stock.py` after it, and was stopped in its second
  run. While it ran, the checks that had gone were gone through one by one,
  and one rule of section 11 turned out to have lost its only check: what
  one answer at the old address may carry. The check was written
  (`44eb7e7`), and nothing else was changed.
- The third attempt is the table above.

Before the rebuild there were 778 checks. 697 of them were kept as they
were: 695 word for word, and 2 that differed only in a number they measure
or count (the seconds after which a round with no answer ends, and how many
answers the devices were given). 64 said the same rule as the node kept it
then: `/node/items` where it was `/node/get`, a hand-over where it was an
answer, an item that does not pass answered `invalid` with its peer held off
where its round used to count as failed, and counts that moved with the
items a run makes. 17 went, and 56 were new.

**The 17 checks that went with the rebuild.** Each tried the round of every
10 seconds between nodes of this standard, the list of everything in every
offer, or `/node/get`. The old way still runs toward old-version nodes, so
for each the table says where its rule was checked on that side. The middle
column names the checks as that build had them:

| The check that went | Between nodes of this standard, in its place | Toward old-version nodes |
|---|---|---|
| After a round that worked, the next one starts 10 seconds later | no round without something to offer (`sync`, `step`) | became a check of the round with an old-version node (`old`): 10.1 s between the ends of two rounds |
| A node with nothing new runs its round all the same: a link, `/node/offer`, nothing wanted, closed | with nothing to offer no link is opened (`sync`), and in 240 seconds not one byte passes (`step`) | covered already: a round in which nothing is wanted (`old`, `real`) |
| The node runs its first round with a new peer at once | a node becomes a peer, and no link is opened to it (`forms`, `sync`); the link, and the identity shown on it, are checked on the round the next item begins (`forms`) | covered already: the first round with a listed old-version node (`old`) |
| A node that has just started refuses a node whose announce has not reached it, and that node's round counts as refused | no node asks a new peer anything; `not_a_peer` is checked with scripted callers (`forms`, `allowance`), and a round that is refused with a scripted peer (`forms`) | does not arise: the old address answers any caller |
| A node that takes another for a peer fetches at once what that node stores for its devices | a new peer is offered nothing from before (`sync`, `forms`) | a new check: from a listed old-version node a channel's earlier posts still come (`old`) |
| In the next two rounds every item is offered again, and none is wanted | an item is offered to a peer once, and not offered back (`sync`, `forms`, `costs`) | covered already: an old-version node offers everything in every round, and nothing is asked for twice (`old`, `real`) |
| What a node no longer stores after 30 days, between two real nodes: the node's store, and no device handed the items again or woken (2 checks) | a scripted peer offers the items again: none is wanted, no device is pushed anything, and the store is read in the same check (`forms`). The count of wakes went for the 30 days; it stays for the storage limit (`small`) | covered already (`old`, `real`) |
| The third node of the chain pushes what it fetched as a new peer; no device handed anything twice (2 checks) | three nodes in a line: a post from each end is with each device once (`sync`) | |
| `/node/get` with data that is no list of ids, and with ids the node does not hold | data of another form for both of today's requests, and an id in an answer that the offer did not hold (`forms`) | covered already for `/rfed/get` (`old`) |
| The data of the node's own `/node/offer` is the empty list | each offer is read entry by entry (`forms`, `allowance`, `real`) | covered already for `/rfed/offer` (`old`, `real`) |
| The node reads nothing of what is sent with `/node/offer` | what comes with it is read as entries, in its own form only (`forms`, `pieces`) | covered already: the list of ids at the old address is not read (`old`) |
| An item larger than one answer may carry is never handed over; what does not fit one answer comes in a later round (2 checks) | an offer holds no more than one hand-over may carry, and an item larger than one is offered to no one (`allowance`) | was not covered: a new check asks `/rfed/get` for more than one answer may carry (`allowance`) |
| All peers draw on the one hour: a peer is handed nothing the hour has no room for, and its round works | an item that fits what the hour has left still goes, and what the hour did not allow goes once that hour is over (`allowance`) | a new check: a caller at the old address is held to the same hour (`allowance`) |
| The node says each time what it leaves out, and why | said within the checks of the `allowance` run that leave something out | the same |

The 56 new checks of the rebuild: 22 of section 9.1, 12 of 9.2, 9 of 9.3, 2
of section 9 and 4 of section 11. The other 7 are about the programs
themselves: the two nodes of the `step` run, one more node in the `small`
run, and one more stop of a node in `sync`.

The 778 had come from stage 5's 741 like this: 718 as they were, and 23
that said what the node no longer did after the three changes at `3af5bcd`
(the default cost, the list of ids that went with an offer, "holds" become
"remembers", and an item the node has let go of), each with a check in its
place. Of stage 4's 594 checks, 581 are still there word for word.

The checks, by the section each one proves:

| Section | Stage 1 | Stage 2 | Stage 3 | Stage 4 | Stage 5, as first built | After `3af5bcd` | After the rebuild | Now |
|---|---|---|---|---|---|---|---|---|
| 2, the address and the announce | 8 | 8 | 8 | 8 | 8 | 8 | 8 | 8 |
| 3.1, opening the link | 11 | 11 | 11 | 11 | 11 | 11 | 11 | 11 |
| 3.2, the hello | 16 | 27 | 34 | 46 | 46 | 47 | 47 | 47 |
| 3.3, requests | 8 | 8 | 7 | 7 | 7 | 7 | 7 | 7 |
| 3.4, live delivery | 13 | 17 | 17 | 18 | 18 | 18 | 18 | 18 |
| 3.5, pulling | 16 | 20 | 21 | 21 | 21 | 21 | 21 | 21 |
| 3.6, forget me | 11 | 17 | 18 | 18 | 18 | 18 | 18 | 18 |
| 4.1, subscribing | 8 | 9 | 9 | 9 | 9 | 9 | 9 | 9 |
| 4.2, posting | 22 | 24 | 24 | 25 | 25 | 26 | 26 | 26 |
| 4.3, Channel Fanout | 5 | 5 | 5 | 6 | 6 | 6 | 6 | 6 |
| 4.4, pulling a channel | 2 | 2 | 2 | 2 | 2 | 2 | 2 | 2 |
| 5.1, registering under a Distro |  | 11 | 11 | 11 | 11 | 11 | 11 | 11 |
| 5.2, the Distro's announce |  | 20 | 20 | 22 | 22 | 22 | 22 | 22 |
| 5.3, catching a message, and the Distro Fanout |  | 11 | 11 | 11 | 11 | 11 | 11 | 11 |
| 5.4, pulling Distro messages |  | 10 | 10 | 10 | 10 | 10 | 10 | 10 |
| 5.5, Distro Sync, and its two bounds for a wake |  | 21 | 28 | 28 | 28 | 28 | 28 | 28 |
| 6.1, when a node wakes a device |  |  | 28 | 29 | 29 | 29 | 29 | 29 |
| 6.2, the alias and the relays |  |  | 16 | 16 | 16 | 16 | 16 | 16 |
| 6.3, the wake |  |  | 18 | 18 | 18 | 18 | 18 | 18 |
| 6.4, the stand-in bridge speaking as a bridge would |  |  | 8 | 8 | 8 | 8 | 8 | 8 |
| 7, a home node and a backup node with node peer sync between them |  |  |  |  | 1 | 1 | 1 | 1 |
| 7.1, the registration's state, and a node that takes no backup registrations |  |  |  | 19 | 21 | 21 | 21 | 21 |
| 7.2, what a node does for a silent registration, and the hello with `since` |  |  |  | 35 | 37 | 37 | 37 | 37 |
| 7.3, the app's side, as the scripted device plays it |  |  |  | 8 | 9 | 9 | 9 | 9 |
| 8, the LXMF propagation node |  | 43 | 44 | 45 | 45 | 45 | 45 | 45 |
| 9, an item's way from a device at one node to a device at another |  |  |  |  | 8 | 8 | 8 | 8 |
| 9.1, the peers, what is still to offer, the rounds and their waits |  |  |  |  | 23 | 23 | 42 | 43 |
| 9.2, the offer and the hand-over, what a node wants, and the two limits |  |  |  |  | 27 | 31 | 32 | 36 |
| 9.3, taking items in |  |  |  |  | 13 | 14 | 24 | 33 |
| 10, lifetimes, limits, settings, the two tiers and the remembered ids | 25 | 45 | 55 | 85 | 87 | 104 | 102 | 102 |
| 11, old-version nodes |  |  |  |  | 37 | 44 | 48 | 48 |
| The program itself: it stops when it is told to, it closes its links, it wrote no error and broke the 5-second rule nowhere | 25 | 53 | 67 | 78 | 109 | 115 | 122 | 126 |
| All | 170 | 362 | 472 | 594 | 741 | 778 | 817 | 835 |

The folders of these runs are on the M5 under `tests/runs/`:
`rfed-20261122-171107`, `rfed-20261122-173518` and `rfed-20261122-175929`,
and `stock-20261122-173149`, `stock-20261122-175601` and
`stock-20261122-182013`. Each holds `result.json` with every check, each
node's output and each node's stores. The measurements of this build are in
`measure-20261122-160423` (the largest hand-over and the memory of both
nodes), `measure-20261122-163553` (what taking in costs) and
`measure-20261122-164959` (a hand-over that is checked for long). The three
runs of the build before are in `rfed-20261120-171201`,
`rfed-20261120-173320` and `rfed-20261120-175438`, with
`stock-20261120-173031`, `stock-20261120-175150` and
`stock-20261120-181307`; the first run of that build's second attempt is in
`rfed-20261120-164430`, and its run with the lost answer of point 171 in
`rfed-20261120-163803`. Nothing of this work is left running on the M5, the
old-version node included.

The checks are twenty-five runs, one after the other. Each has a node or
more of its own, the real program with its own settings. The last ten are
stage 5's; `step` came with the rebuild, `handover` with the hand-over as a
Resource, and `tries` and `shared` with the proof of a wake (section 10 of
this report):

| Run | Its node | What it checks |
|---|---|---|
| `defaults` | no settings file; then the same node with a VIP device listed and nothing else set; then with the two costs set, 16 and 8; then with a cost of 2 | a node with nothing set asks no stamp: nil for the cost in its announce and in its old address's announce, a post with no stamp taken from a device and from a peer, a post wanted from a peer whatever it is worth, and 0 at position 6 of a VIP's hello; an operator's two costs, each with its tier's default flexibility; a cost at or below its flexibility, which is announced and asks nothing; LXMF's own defaults, as its announce says them; LXMF's announce 20 seconds after the node is up; a relay is taken, since `allow_notify_registration` is yes by default |
| `main` | cost 6, flexibility 2, a 3-second announce interval | most of sections 2, 3 and 4, and their lifetimes; a post the node remembers handed in again, 30 days after it arrived and an hour short of 180, and the same post taken as new an hour past the 180 |
| `no-cost` | `stamp_cost = 0` | nil cost in the announce, nil stamps, the default queue of 256 and page of 25, the whole queue of 4096 |
| `small` | a queue of 5, a page of 3, storage of 3000 bytes | the tier's settings, the storage limit, `failed`; a post the store dropped to make room is not taken again, from the device that hands it in or from a peer that offers it, and a device with a relay and the wake flag is woken for neither; a post larger than the whole storage, handed over by a scripted peer and by a real node: left out with no fault of the peer's, the one behind it taken, and not offered again |
| `closed` | `allow_subscription = no`, `allow_notify_registration = no`, `backup = no` | `not_allowed`, for a subscription and for a relay; `no_backup` for a silent hello, and the announce's `backup` false |
| `settings` | fifteen wrong settings files, eleven of them wrong forms of `backup`, `[vip] subscribers` and `[policy.vip]`; and a store made by another build | the node does not start, and says why |
| `distros` | LXMF's cost 13 with a flexibility of 10, a 3-second announce interval | sections 5 and 8 through two devices under one Distro, a stock LXMF client and a third instance that listens; their lifetimes; a Distro Sync message the node remembers handed in again after its 30 days, and taken as new once its id is forgotten |
| `limits` | storage of 1500 bytes, a queue of 5, a page of 3, LXMF's limit of 2 kB a message | `too_large` and `failed` for Distro messages and uploads; the queue and page limits across posts and Distro messages; a Distro message the store dropped to make room, uploaded again, is answered `[true]` and handed to no one |
| `peers` | LXMF's cost 13 | a stock LXMF propagation node beside the node: the three cases of section 8 for messages that come from a peer, what a device uploads going out to the peer, a device with a relay woken for what the peer brought, and a device whose registration is silent getting nothing of it |
| `wakes` | no stamp for a post, LXMF's cost 13 with a flexibility of 13; the stand-in bridge beside the node | section 6 through devices that host their wake address, devices behind the bridge, and one with both: the relays and their limit; every row of the table of 6.1 in every state; both ways a wake travels, with the sizes; no path, and no key for a bridge; the replaced link of 3.2; a node that stops with pushes on their way; the relays' year |
| `bounds` | the same settings | the two bounds of section 5.5, each from one below it |
| `tries` | the settings of `wakes`; four stand-in bridges beside the node, each joined to it through a line of the rig's that keeps every packet | the proof of a wake and its three tries (section 6.3), with Reticulum's own times: a wake proved at once, straight and through a bridge; a relay that proves nothing; a relay that has gone; no path as a wake comes due, with a relay that answers and with none; a proof that is lost; one wake's failure among the others for its relay; a node that stops with a wake unfinished |
| `shared` | the settings of `wakes`; the node as a program on a shared Reticulum instance, which is a stock Reticulum in a process of the rig and has the node's interface; one stand-in bridge, joined to the shared instance through a line of the rig's that keeps every packet | the proof of a wake where the node has no interface of its own (section 6.3): a wake proved at once; a proof that is lost, where the node drops the path, asks when the wait before try 2 is over, and try 2 is proved; the first wake after the node alone is started again |
| `backup` | a home node and a backup node, both with no stamp for a post and LXMF's cost 13 with a flexibility of 13 | section 7: a silent registration takes every request; every row of the table of 6.1 for a silent device, with its link and without; the hello with `since`, by the clock; back to silent, with pushes on their way; two hellos on one link; the app of 7.3 through a home node that goes down and comes back; the state after a restart; a silent registration's lifetimes |
| `vip` | two nodes that list two VIP devices: one with the two tiers set apart, and one whose VIP tier asks no stamp, which is then started again with a VIP tier left at its defaults | section 10: each of the six settings for a VIP device and a default device side by side; position 6 as a number, as 0 and as nil; a cost set for the default tier alone asks the VIP devices none; the queue's limits at a hello with `since`; what the node stores for a VIP's post |
| `sync` | three nodes in a chain, a - b - c. No node runs Reticulum's transport, so a and c never hear each other. b lists a; c lists no one and no one lists c; b announces every 6 seconds; the stand-in bridge beside b | section 9 between real nodes: a listed peer that has never announced, and peers found by their announces; no link opened while nothing is to offer; a post, a Distro message and a Distro Sync message made at a reaching the devices of b; what sync brings pushed, queued and woken for as section 6.1 says, straight and through the bridge, and kept for a silent device; an item offered to a peer once and not offered back; what a node turned down not coming again when a device subscribes later; the kind an entry tells, with a hash that is a Distro Address at one node and a channel at the other; a new peer offered nothing from before; three nodes in a line, each post with each device once; a round with a peer that has stopped, while another peer is served; the peers, a running wait and what is still to offer kept over a restart; the announce that ends a wait |
| `step` | two nodes that list each other, joined through a relay of the rig's that counts every byte between them; a device on each | one item, stored at one node, with a subscribed device of the other in one round, and the bytes that round took; then 240 seconds with nothing new: no round begun, and not one byte through the relay in either direction; then an item each way again, to show the two were not cut off |
| `forms` | one node (a post costs 6 less 2, LXMF asks 13 less 10, one VIP device), scripted peers, one of them listed, and a listed address nothing answers for | sections 9.1 to 9.3 step by step: who is answered, and whose Resource is accepted; the forms of the offer, of its answer and of the hand-over; `/node/items` no longer answered; an item offered once, and an id the offer did not hold passed over; what a node wants of an offer of 15 entries, and what a hash that is a channel and a Distro Address at once counts as; an item to offer to every peer but the one that handed it over, and what a peer offers crossed off; what is taken in and fanned out; eleven hand-overs with an item that does not pass, each with the good items kept, the link closed by the node, the peer's offers refused `throttled` and its Resources not accepted; the node's own rounds toward the peers it holds off; the 180 seconds by the clock, and a restart that ends the hold; an item whose hash changed its kind left out with no fault; what Reticulum's report of a hand-over does to what was sent, for a Resource that is not accepted, one that nothing is said to, and one whose link closes in the middle; a refused offer, and an offer never answered; the doubling wait up to an hour and the announce that ends it; one round at a time, with what is stored meanwhile going on the same link; what is still to offer kept over a restart; an announce that answers a path request; a peer forgotten after 14 days, with what was still to offer it, and refused `not_a_peer` then though it is still held off; an item the node has let go of wanted from no peer, and taken again once its id is forgotten |
| `costs` | three nodes that list each other and ask different costs: of a post 16 less 3, 8, and none; of a VIP's post 8 less 2 and none; LXMF 13 less 5, 13 less 10 and 13 less 13 | sections 9.2 and 9.3 between real nodes in a triangle: each node wants and takes only what is worth its own cost; a VIP's post stops where more is asked; LXMF's cost decides for Distro messages; an item with no stamp passes only where the cost is 0; no node offers a peer what that peer has handed it; an item two nodes take from the third is offered between those two once, or twice where their offers cross, and comes back to the third in an offer only where one of the two took it from the other first; then nothing moves; what each node keeps as an item's worth |
| `allowance` | a node that takes only its listed peers, whose hand-overs carry 2000 bytes and 7100 in an hour; a node beside it; scripted peers; then the same node with its hour made 15 seconds long | `from_static_only`; the two limits of 9.2: an offer held to what one hand-over may carry, with the round going on in its next turn; an item that does not fit passed over and the ones after it still looked at; an item larger than one hand-over crossed off; one hour for all peers and for the callers at the old address with them; an item that fits what the hour has left going at once; a new hour after a restart; one answer at the old address held to what one hand-over may carry, with an item that does not fit left out and the ones after it still looked at; what the hour did not allow going once that hour is over; what the node says in its log |
| `handover` | two nodes joined through a relay of the rig's, one of which has items to hand to the other; a scripted peer whose link takes no Resource | the hand-over between real nodes: a peer that asks for items and says nothing to the Resource, at 0.1 MB and at 3.1 MB; 2,000 posts in one hand-over of three pieces, with the line going dead in the middle of the second, offered again after the wait and taken in once; 2,401 Distro messages that the node offered checks for longer than Reticulum waits for an answer, as a round that works; an item left out with no fault of the peer's; a post that does not pass, crossed off by the node that handed it over, which is held off, and a restart that ends the hold; each hand-over taken in once; each item in the store once |
| `backup-sync` | a home node and a backup node that list each other | section 7 with node peer sync: what is made at the home node arrives at the backup node for a silent registration and is kept; the hello with `since` after the home node stops; pushes and wakes for what sync brings once the registration is active; silent again |
| `old` | a node that lists a scripted old-version node and an address that is neither kind of node's; three more nodes of this standard beside it, one of which lists the node's old address; an old-version node that is not listed | section 11 against the stand-in: the old address and its announce; rounds with the listed old-version node and with no other; the two old requests in both directions, every byte string an array of integers; the ids, and what is named by which; an item from an old-version node worth 0 and passing on only to a node that asks no cost; `/rfed/backup/push`; a node of this standard listed by its old address; what the node has let go of not coming back from an old-version node, under the id that node gave or under one the node has never seen; the ids an old-version node gave forgotten with their items' own; the 10 seconds between rounds, which now run toward old-version nodes only; an item taken from an old-version node offered to the node's peers, and nothing noted as to offer to an old-version node; a channel's earlier posts still coming from a listed old-version node |
| `pieces` | no node: parts of the node's own code, called directly | the turn of the hour at its real length, which no check can wait for; the old form of a byte string for every kind of byte, and what is not read as one; the header the node writes itself; what is read as an offer; a hand-over, and an answer of `/rfed/get`, that end in the middle of an item; which Resources the node accepts, the branch for a peer that has been forgotten among them; an error of the node's own while it takes a hand-over in; the version an announce tells; the ids the node remembers, second by second at the store alone; what a node wants of 1,108 offered entries, looked up 400 at a time |
| `real` | two real old-version nodes, each with a device of the old protocol, a node of this standard between them that lists the first, and a scripted peer of this standard | section 11 against the real program (below); rounds with it that send the empty list; old and new together: a post taken from the real node offered to the peer of this standard, once, and a post that peer hands over fetched by both real nodes; an item the node has let go of not coming back from the real node |

The table of section 6.1 is checked row by row for one device with one
relay: an LXMF message for the Device Address, a message for the Distro, a
Distro Sync message, a post with the wake flag and a post without it. Each
row is run in four states of the device: it holds its link and confirms; it
holds no link; it holds its link and answers something other than `[true]`;
its link closes with the push on its way. The device was sent 10 wakes in
all: nine for the nine cases the table wakes for, and one for a message that
was then handed in a second time and woke no one again (section 8, case 3:
once).

The same five rows are run again for a device whose registration is silent,
each with the device holding its link and holding none: ten cases. The device
has a relay and a flagged channel, so an active device would have been pushed
to, or woken, in every one. In all ten nothing was queued, not one push
reached the device and not one wake left, and the node's log names each item
as kept and nothing more. Then the device's hello makes the registration
active with a `since` that covers the ten. The eight posts and Distro
messages are listed as waiting and pulled in the order they arrived, and the
two LXMF messages are fetched from LXMF.

The span is checked by the clock. A post arrives; two seconds later another
post and two Distro messages arrive; two seconds after that the device says a
hello with `since` = 3, on a link it opened beforehand. What arrived one
second inside the span is queued, and what arrived one second outside it is
not.

The app of section 7.3 is played through once against the two nodes. It
registers at both and brings the backup node's lists in step. Items reach
both nodes while its home node serves it. The home node is stopped. The
app's link to it cannot be made, so it links to the backup node, says an
active hello with `since` = the seconds since it last heard from its home
node, and pulls what it missed. The backup node then serves it and wakes it.
The home node comes back, the app pulls there what had waited, makes its
registration at the backup node silent again, and at the end gives the
backup node up with `/forget`.

The lifetimes are checked on the real program with no test switch in it. The
node is stopped, every time in its store is moved into the past, and the node
is started again. So the checks see a queue entry still there after 6 days
and 23 hours and gone after 7 days and 1 hour, the same for the 30-day
lifetimes, and a Distro registration still there after 364 days and 23 hours
and ended after 365 days and 1 hour. A relay is still there an hour short of
365 days and ended an hour past them, and a hello in between renews it. A
silent registration's lifetimes are checked the same way, 20 and 31 days
after its hello and then 366 days after the last one: a silent hello renews
as an active one does, and what is not renewed ends at the same times.

**How the checks of sections 9 and 11 are made.**

- **That nothing passes between two nodes in step is counted.** In the
  `step` run the two nodes are joined through a relay of the rig's, and the
  check reads the relay's count of bytes, each way, at the start and at the
  end of 240 seconds: it must not have moved. Each node also says in its log
  when a round begins, and none may. The watch begins once each node's LXMF
  has announced its propagation node, which stock LXMF does 20 seconds
  after it is switched on.
- **The waits are checked by the clock where they are short, and by the
  store's clock where they are long.** The 20 and 40 seconds after rounds
  that fail, the 10 seconds between two rounds with an old-version node,
  the 180 seconds of a hold, and Reticulum's own timeouts are waited for
  and measured. For the doubling up to an hour and the 14 days the node is
  stopped, its peers are made older in its store, and it is started again,
  as the lifetimes are checked: the real program, with no test switch in
  it. So the checks see the wait go 20, 40, and on to 3600 twice, a peer
  kept 13.8 days after its announce, and another kept because a round with
  it worked 10 days later. The first is forgotten while the node runs: the
  node is started 30 seconds before that peer's 14 days end, and the check
  waits them out. In those 30 seconds the peer is held off, which is the
  one way to see that a caller is asked whether it is a peer before
  whether it is held off.
- **Every kind of item that does not pass is handed over between two posts
  that do.** A scripted peer offers the three, is asked for them, and hands
  them over as one Resource. The check sees that Reticulum tells the peer
  "complete"; that the bad one is stored under no id and not fanned out, and
  the other two are; that the node closes the link, which the peer sees as
  closed by the other end; and that the peer's offer on a new link is then
  refused `throttled` and a Resource it sends there is not accepted. Each of
  the eleven cases has a scripted peer of its own, since a peer that is held
  off cannot hand over the next case. A post made at the node while the
  eleven are held off is offered and handed to each of them: the node's own
  rounds go on. 181 seconds after the last of them was held off, the offer
  of each is answered again; those asked again before 170 seconds were still
  refused. And a peer that is held off a moment before the node is stopped
  is answered when the node is up again.
- **What Reticulum reports of a hand-over is brought about, not waited
  for.** A scripted peer does not accept the Resource, says nothing to it,
  or closes its link as it begins to arrive; and between two real nodes the
  rig's relay lets the line go dead at a byte the check names, in the middle
  of the second of three pieces. The checks read how the offering node's
  round ended, when, and that what the hand-over held was offered again and
  stored once.
- **A slow check is made with real work.** The node offered is handed 2,401
  Distro messages, whose propagation stamps it checks one by one with LXMF's
  own call: about 17 seconds on the M5, with no sleep in any program.
- **Who was offered what is read from both ends.** A scripted peer keeps
  every request it was sent, so a check reads each offer entry by entry and
  each hand-over item by item. A real node says at the end of each round
  how many offers it made, with how many items, how many were wanted and
  how many handed over, and the checks add those up for each pair of nodes.
- **The triangle's counts are bounds.** Nothing settles which of two nodes
  that both hold an item offers it to the other first, or which of two
  hand-overs on their way to a node arrives first (point 153). So the two
  checks of the `costs` triangle bound what each pair of nodes may offer
  and ask for, and let an item come back to the node it started at only
  where one of that node's peers took it from the other first. The 21 runs
  of the triangle on 2026-11-20 that reached those checks fell out like
  this. The two nodes that both take two of the items offered those two to
  each other 2 times in 12 runs and 3 times in 9; 4 would be both offers
  crossing for both items, and did not happen. One item came back to the
  node it started at in 11 runs, and none in 10. And in 8 of the 15 runs
  whose check counts it, a node asked two peers for the same item and
  stored it from the one that handed it over first.
- **What is still to offer is read in the store.** Each node is stopped and
  its store opened. Besides the items, their ids, their stamps and what
  each is worth, the checks read the peers with their waits, and the rows
  of what is still to offer each peer: none at the end of each run, and the
  right ones in the middle of a restart.
- **The hour is made short once.** The two limits are checked with the hour
  at its real length and limits of 2000 and 7100 bytes. That what the hour
  did not allow goes once the hour is over is checked with the node's hour
  made 15 seconds long: the rig sets one number in the program's memory as
  it starts it, and changes no file of the program. The turn of an hour of
  3600 seconds is checked on the node's own code with no network
  (`pieces`).
- **A stamp is made to be worth exactly what the check says.** So "one below
  the least" and "exactly the least" are tried on both sides of every cost:
  what a node asks for, and what it takes.
- **Items go through real nodes with real devices at the ends.** In the
  `sync` and `costs` runs a device makes the item at one node and a device
  at another node is pushed it, or woken for it and pulls it. Each device
  compares what it got with what was made, byte for byte.
- **The old form of every byte** is checked on the node's own code with no
  network (`pieces`).
- **The remembered ids are checked as the lifetimes are.** The node is
  stopped, what it stores is made 30 days old, or the ids it remembers 180
  days, and it is started again: the real program, with no test switch in
  it. A scripted peer then offers again what the node has let go of, and an
  old-version node goes on offering it in every round; the check reads what
  the node asks for, and that it takes nothing in. For the
  storage limit nothing is made older: the store holds 3000 bytes, and it
  drops two posts to make room for later ones. There a device that holds no
  link and has a relay stands by: a wake would reach it, and the check
  counts the wakes that do. For the 30 days the device holds its link, and
  is pushed nothing. Each stopped node's store is then read:
  the items it holds, the ids it remembers, and the ids old-version nodes
  gave.

**Section 11, and which checks ran against which.** Of the 48 checks of
section 11, 22 ran against the scripted stand-in (the `old` run) and 20
against the real old-version node (the `real` run). Three ran on the node's
own code with no network (`pieces`): the old form of a byte string, and how
an answer of `/rfed/get` is read. One is the nil cost in the old address's
announce at a node with nothing set (`defaults`). Two are in the
`allowance` run, with a scripted caller at the old address: what one answer
to it may carry, and that it is held to the hour. One check of section 9.2
goes to the old address too: the hour's limit, in the same run. And two
checks of section 9.1 in the `real` run show old and new together: an item
taken from a real old-version node is offered to the node's peer of this
standard. Against the stand-in that is one of the 22.

| What section 11 asks | The scripted stand-in (`old`) | The real old-version node (`real`) |
|---|---|---|
| `rfed.node` held and announced with the old app_data | the announce element by element, the nil cost, announced again with each of the node's announces | both real nodes take the node for a peer from that announce and ask it |
| `/rfed/offer` and `/rfed/get` answered in today's forms to any caller | every byte string as an array of integers, the list of ids not read, data that is no list of ids, the layout of `/rfed/get` | a real node, showing no identity, fetches the node's items with both requests, stores them and hands them to its device |
| An answer to `/rfed/get` goes up to the node's two limits | a scripted caller in the `allowance` run: one answer carries no more than one hand-over may, an item that does not fit is left out and the ones after it are still looked at, and the hour is the one the hand-overs to peers draw on | not shown: what the real nodes fetched was far below both limits |
| `/rfed/backup/push` answered with the bare `true`, nothing kept | checked, whatever is sent | a real node that names the node as its secondary node sends its push, logs it as accepted and does not send it again; nothing of it is in the node's store |
| Rounds with the listed old-version nodes and no other | a listed one is synced with; one that only announces itself is left alone; an answer in `bin` fails the round | the node syncs with the real node it lists, in both directions, and runs no round with the real node it does not list |
| An item taken from an old-version node keeps that node's id | stored under this standard's id with the old id beside it; not asked for again; named by the old id at `rfed.node` and by this standard's id to peers | a post made at one real node reaches the other real node's device through the node, under the first node's id; nothing is asked for a second time in either direction |
| Such an item has no stamp and is worth 0 | told as 0 in `/node/offer`; taken only by a node that asks no cost | stored with no stamp and worth 0 (looked up in the store); that it stops at a node which asks a cost is not shown: it needs a second node of this standard |
| A Distro message and a Distro Sync message on the old paths | checked: the Distro Sync message leaves without its mark and is not taken twice | not shown: the real nodes had posts only |
| With its own `/rfed/offer` the node sends the empty list | the request's data is read: the empty list, also when the node holds items for its devices | every round that reached the real node worked with it, the ones in which the node held one, two and three items among them |
| What the node has let go of does not come back from an old-version node | made 30 days old, the node's items are offered again: a pair it once took is not wanted, and its own post, offered under an id it has never seen, is fetched once, not stored, and wanted in no later round. Made 180 days old, the ids are forgotten with the ids that were given, and the items are taken again | the real node offers the node's three posts in every round, two of them under ids of old-version nodes' making, and the node wants none; its device finds nothing waiting |

What a real old-version node would still have to show: Distro messages and
Distro Sync messages through it; an item that is worth 0 stopping at a node
of this standard that asks a cost; an answer to it held to the two limits;
today's build of it, whose announce has
five elements and says 2 (the one on the M5 is older and says 1, with the
same sync code); and its announce ending a wait, which it did not do in the
rig (point 104).

**The checks were tried against a node broken on purpose.** For the
hand-over as a Resource the node's code was changed in 24 ways, one at a
time, in a copy on the M5, and the runs concerned were run against each
copy:

| The break | Runs | Checks that failed |
|---|---|---|
| What is handed over is crossed off when it is sent, not when Reticulum reports it complete | `handover`, `forms` | 1 in `forms`, and both runs stopped, waiting for a round that did not come |
| A Resource that did not arrive whole, or was not accepted, counts as handed over | `handover`, `forms` | 1 in `forms`, and both runs stopped the same way |
| What was handed over is not crossed off | `sync`, `handover` | 5 in `sync`, and `handover` stopped |
| A Resource is accepted on a link where the node answered an offer with no ids | `forms` | 1, and the run stopped there |
| A Resource of a peer that is held off is accepted | `forms` | 1, and the run stopped later |
| An item that does not pass does not hold the peer off | `forms`, `handover` | 12: 11 and 1, and both runs stopped |
| After an item that does not pass the link stays open | `forms` | 11 |
| An item that does not pass ends the taking-in: the items behind it are not looked at | `forms` | the run stopped: the post behind the first such item was not pushed to its device |
| Data that ends in the middle of an item is taken as a whole hand-over | `forms` | 4 |
| An item larger than the node's whole storage counts as one that did not pass | `small` | the run stopped: the node had closed the link, and the peer's next offer could not be sent on it |
| An item whose hash has changed its kind since the node asked for it holds the peer off | `handover`, `forms` | 2 in `forms`, and `handover` stopped |
| The hold lasts 18 seconds | `forms` | 1 |
| The hold is kept over a restart | `forms`, `handover` | 1 in `forms`, and `handover` stopped |
| The hold also stops the node's own rounds toward that peer | `forms` | 1, once its check was written |
| A Resource the node does not accept holds its sender off | `forms` | 2, and the run stopped there |
| A hand-over holds the items in another order than the peer asked for them | `forms`, `allowance` | 2: 1 and 1 |
| What the node stores while a round runs waits for a round of its own | `forms` | 1 |
| An error of the node's own while it takes a hand-over in closes the link and holds the peer off | `pieces` | 2 |
| An item the node did not ask for on the link is taken in when its stamp is enough | `forms` | 6, and the run stopped there |
| `/node/items` is answered `[true]` again | `forms` | 1 |
| The node hands over an id the peer asks for though the offer did not hold it | `forms` | 1 |
| A hand-over that failed counts as a round that worked, with no wait after it | `handover` | 2 |
| Every Resource that comes with no request is accepted | `forms` | 14, and the run stopped there |
| A hand-over is taken in twice | `handover`, `forms` | 2: 1 and 1, the one in `handover` once its check was written |

Two of the 24 were first missed, and a check was written for each:

- **The hold stopping the node's own rounds.** Nothing checked that a node
  goes on offering to a peer it holds off. The `forms` run now makes a post
  at the node while its scripted peers are held off, and reads at each of
  them that it was offered the post and handed it while its own offers were
  still refused.
- **A hand-over taken in twice.** One check of `forms` noticed it and none
  of `handover`, whose checks read what the node wrote right after its first
  line of a hand-over. The `handover` run now reads every such line of its
  whole run.

A third, `/node/items` answered again, was badly written the first time: the
handler it added could not be called, so the run failed for the error the
node wrote and not for the answer. Written right, it was noticed by the
check that the request has no answer.

The counts are those of the first run of each break, but for those three.
The copies and the script that made them are gone from the M5.

For the rebuilt node peer sync, the build before this one, the node's code
was changed in 33 ways, one at a time, in a copy on the M5, and the runs
concerned were run against each copy:

| The break | Runs | Checks that failed |
|---|---|---|
| An item is still to offer also to the peer that handed it over | `forms` | 1 |
| A node that becomes a peer is offered everything the node stores | `forms` | 7 |
| What was handed over is not crossed off | `sync` | 5 |
| What a peer offers is not crossed off for that peer | `forms` | 1 |
| What is still to offer is not kept over a restart | `forms` | 1, and the run stopped there |
| A round with every peer each 10 seconds, though nothing is to offer, as in the first build | `step` | the run stopped at its second check: the other node's device was not pushed the item in time, the next round being up to 10 seconds away |
| The wait after a round that failed does not double | `forms` | 2 |
| The peer's announce does not end the wait | `forms` | the run stopped at its fourth check: the listed peer's announce, which answers the node's question for its path, began no round |
| An item that does not pass does not hold the peer off | `forms` | 12 |
| The hold lasts 18 seconds | `forms` | 1 |
| An item larger than the node's whole storage counts as one that did not pass | `small` | 1, and the run stopped there |
| An item whose hash has changed its kind is stored all the same | `forms` | 2 |
| The node asks for a post under a hash that is a Distro Address registered at it | `forms` | 1, once its check was written |
| The kind an entry tells is not looked at: what the hash is at the node decides alone | `forms`, `sync` | 6: 5 in `forms`, and 1 in `sync`, which stopped there |
| An offer is not held to what one hand-over may carry | `allowance` | 2 |
| The hour's limit is not kept | `allowance` | 4, and the run stopped there |
| The answers at the old address do not draw on the hour | `allowance` | 4 |
| On `[false, "invalid"]` what was handed over stays to offer | `forms` | 1 |
| What the node asked a peer for on one link passes on another | `forms` | 3 |
| A post's stamp is not checked when a peer hands it over | `forms` | 4 |
| A Distro message need not begin with its Distro Address | `forms` | 3 |
| An old-version node is noted as still to be offered what the node stores | `old`, `real` | 3: 2 and 1, once its check was written |
| What the node stores while a round runs waits for a round of its own | `forms` | 3 |
| Any refusal of `/node/items` crosses off what was sent | `forms` | the run stopped in the check of what each answer to a hand-over does |
| An offer tells the newest item first | `forms` | 2 |
| The node hands over an id the peer asks for though the offer did not hold it | `forms` | 1 |
| `/node/items` with data that is no `bin` holds the peer off | `forms` | 1, and the run stopped there |
| An offer tells every item as worth 0 | `forms` | 6 |
| An offer says of every item that it is a post | `forms` | 1 |
| A caller that is held off is refused `throttled` before it is asked whether it is a peer | `forms` | 2, once its check was written |
| An item taken from an old-version node is to offer to no peer | `old`, `real` | 3 in `real`, and `old` stopped, waiting for the item at a peer's device |
| One answer at the old address is not held to what one hand-over may carry | `allowance` | 1, once its check was written |
| An item that does not fit ends an answer at the old address: the ones after it are not looked at | `allowance` | 1, the same check |

Three of the first 31 were first missed, and a check was written for each:

- **A post under a registered Distro Address.** The check of what a node
  wants had no hash that was both a channel one of its devices subscribes
  to and a Distro Address one of them is registered under. It has one now.
- **An old-version node noted as still to be offered items.** Such notes
  change nothing a peer can see, since no round offers an old-version node
  anything. The `old` run now reads them in the stopped node's store: none.
- **`not_a_peer` before `throttled`.** A caller is both held off and no
  peer only when its 14 days end within the 180 seconds of its hold. The
  `forms` run now starts its node 30 seconds before a peer's 14 days end,
  has that peer held off, and asks again when they have ended.

A fourth, what `[false, "invalid"]` does to what was handed over, was run
against the wrong runs the first time and was noticed by its own. The
counts are those of the first pass, but for the six breaks that were run
again. Three checks were written and four widened after that pass, so a
break of the hold, or of what a node wants, may fail a check more today.

The last two breaks belong to a check that was written last. Between nodes
of this standard an offer already holds no more than one hand-over may
carry, so the limit of one answer shows only at the old address, where a
caller names what it wants itself. The checks that tried that limit had
been checks of `/node/get`, and went with it. The gap was found by going
through the checks that went, one by one (the table above); the check was
written, and the node was broken in those two ways to try it.

The copies and the scripts that made them are gone from the M5.

For the three changes at `3af5bcd` the node's code was changed in nine
ways, one at a time, in a copy on the M5, and the runs concerned were run
against each copy. Every one of the nine was noticed:

| The break | Runs | Checks that failed |
|---|---|---|
| The default cost is 16 again | `defaults` | 3, and the run stopped there |
| The node asks whether it holds an item, not whether it remembers its id, as at stage 5 | `main`, `small`, `sync` | 11: 3, 4 and 4, and `main` stopped there |
| A remembered id is never forgotten | `main`, `pieces` | both runs stopped: `main` waiting for a push that did not come, `pieces` at an id stored a second time |
| A post handed in again renews the 180 days | `main` | the run stopped, waiting for a push that did not come |
| An id an old-version node gave goes with its item, as at stage 5 | `old` | 3 |
| An id an old-version node gave is recorded only with an item that is new here | `old` | 3 |
| The ids old-version nodes gave are not looked up when the node works out what it wants | `old` | 3 |
| The node sends an id with its offer | `forms`, `old` | 4: 2 and 2 |
| An item dropped for the storage limit is forgotten | `small`, `limits` | 7: 5 and 2 |

The first, the second and the last were run again after the two checks of
commit `f4d49a0` were added: the new check of the `small` run, that no
device is woken, fails under both breaks that touch it. The copies and the
script that made them are gone from the M5.

For stage 5 the node's code was changed in 40 ways, one at a time, in a
copy on the M5, and the run concerned was run against each copy. That was
stage 5's first build: the breaks of this table that name the round between
nodes of this standard, `/node/get`, or what a node asks a peer for, name
code that is gone, and the table above is the one for the build that
stands. (Two of the 40 name the node as it was then in another way: "a
node asks for ids it holds" and "an id an old-version node gave does not
count as held" are now about the ids it remembers.)

| The break | Run | Checks that failed |
|---|---|---|
| A caller that is no peer is answered | `forms` | 2 |
| A caller that has shown no identity is not refused `no_identity` | `forms` | 1 |
| An announce that answers a path request makes a new peer | `forms` | 1 |
| `from_static_only` is not looked at when an announce is heard | `allowance` | 1 |
| A link announce of any version makes a peer | `forms` | 1 |
| An announce that answers a path request counts as hearing the peer | `forms` | 2 |
| A listed peer is forgotten like any other | `forms` | 1: the run stopped, waiting for what did not come |
| An unlisted peer is forgotten after 28 days | `forms` | 2 |
| A round that worked does not count as hearing the peer | `forms` | 2 |
| A peer found by its announce is not kept over a restart | `sync` | 2, and the run stopped there |
| The peer's announce ends the wait also after an item that did not pass | `forms` | 6 |
| The peer's announce never ends the wait | `forms` | 1: the run stopped, waiting for what did not come |
| The wait does not double | `forms` | 1: the run stopped, waiting for what did not come |
| The wait doubles up to two hours | `forms` | 3 |
| After a round that worked the next one starts 13 seconds later | `forms` | 1 |
| A second round with a peer starts while one is open | `forms` | 1 |
| A round with an item that did not pass counts as one that worked | `forms` | 6 |
| A round with an item that did not pass is not marked, so the announce ends its wait | `forms` | 6 |
| A node asks for ids it holds | `forms` | 2, and the run stopped there |
| A node asks for items whatever they are worth | `costs` | 1: the run stopped, waiting for what did not come |
| A node asks for every channel and Distro, not only its devices' | `forms` | 2, and the run stopped there |
| The offer tells every item as worth 0 | `forms` | 2 |
| `/node/get` hands a Distro Sync message over without its mark | `forms` | 1 |
| One answer is not held to its own limit | `allowance` | 4, and the run stopped there |
| The hour's limit is not kept | `allowance` | 4 |
| The hour never begins anew | `pieces` | 1 |
| A Distro item that was not asked for is taken | `forms` | 7 |
| A post that was not asked for is taken | `forms` | 7 |
| A post's stamp is not checked | `forms` | 6 |
| A Distro item need not begin with its Distro Address | `forms` | 4 |
| A Distro item with no stamp passes whatever LXMF asks | `forms` | 3 |
| A Distro Sync message's stamp is checked without the mark | `forms` | 1: the run stopped, waiting for what did not come |
| The old address writes hashes and ids as `bin` | `old` | 4, and the run stopped there |
| The old address names every item by this standard's id | `old` | 3 |
| An id an old-version node gave does not count as held | `old` | 2 |
| The id an old-version node gave is not kept | `old` | 7 |
| `/rfed/backup/push` is answered `[true]`, not the bare `true` | `old` | 1 |
| The old address announces version 3 | `old` | 2 |
| An item taken from an old-version node is worth 16 | `old` | 4 |
| A listed address that is neither kind of node's is taken for a link address | `old` | 1 |

Two of the 40 were first missed, and one more gap was found by reading. A
check was written for each: an announce that answers a path request, a
Distro message that was not asked for, and a listed address that is neither
kind of node's. The copies and the script that made them are gone from the
M5.

For stage 4 the same was done in 21 ways, and every one of the 21 was
noticed:

| The break | Checks that failed |
|---|---|
| `Links.hand` does not look at the state: a silent device is queued and pushed posts and Distro messages | 27 |
| `Links.hand_lxmf` does not look at it: a silent device is pushed LXMF messages and woken for them | 3 |
| `Links.queued` does not look at it: a push on its way when the device went silent wakes it | 2 |
| `since` is honoured at every active hello, not only at one that makes a silent registration active | 1 |
| `since` is never honoured | 14 |
| An item already queued is queued a second time | 1 |
| A later hello does not change the state | 1: the run stopped at the first wake that did not come |
| The span is 1.5 seconds shorter than `since` | 5 |
| The span is 1.5 seconds longer than `since` | 5 |
| An entry that a hello with `since` queues is as old as its item | 1 |
| A hello with `since` queues the newest item first | 7 |
| A hello with `since` queues posts and no Distro messages | 9 |
| A hello with `since` queues Distro messages and no posts | 14 |
| Of more items than a queue may hold, a hello with `since` queues the oldest | 2 |
| Every device is in the default tier | 3, and the run stopped there |
| Position 6 is always nil | 4 |
| Position 6 is nil for a VIP whose cost is 0 | 1 |
| A device's queue holds one entry more than its tier allows | 7 |
| The announce always says `backup` false | 1 |
| The announce always says `backup` true | 1 |
| A node with `backup = no` takes a silent hello | 4 |

One of them was first missed: the check of a span larger than the queue used
one channel, where the newest and the oldest come to the same. It uses two
channels now. The copy and the script that made it are gone from the M5.

What the checks do not cover:

- **Rule 4 of section 3.1 between two requests.** Stock RNS hands each
  request to a thread of its own. The standard now says so (`35a20f5`).
- **A node killed while a pulled page is on its way.** The store puts such a
  page back in the queue at the next start, by the same statement that puts
  back a push in flight, and that one is checked.
- **A node killed while a wake is due.** A wake that is due is in memory
  only, and the node wakes no one at its start for what was on its way when
  it went down (points 55 and 59). The checks stop the node in the ordinary
  way with pushes on their way, and see that no wake comes then or at the
  next start. Killing it at that moment was not tried for wakes. (For a post
  and a Distro message the kill itself is checked: the item is found queued.)
- **A real push bridge.** Nothing was sent to Apple or Google. The stand-in
  writes down the push it would send. A token's year at a bridge, and a token
  that Apple or Google reports dead, are a bridge's matter and are not built.
- **No answer within Reticulum's request timeout, for a device that has a
  relay.** In the checks of the table, the device that does not confirm
  answers `[false, "busy"]`. The timeout itself is checked in section 3.4,
  for a device with no relay. Both come to the one place where the node
  decides about a wake, by the same code.
- **A wake over more than one hop, or over a slow interface.** Every wake in
  the checks goes one hop over TCP on 127.0.0.1.
- **A device that replaces its alias.** Relays under two aliases are checked
  (they count together towards the four). Registering again at a bridge under
  a new alias is the device's and the bridge's matter.
- **LXMF's error numbers in `/propagation/get`.** LXMF gives them only where
  its node asks clients to be on its allowed list, which this build does not
  set up. See point 25.
- **An LXMF sync of more than 256 messages.** LXMF then checks the stamps in
  worker processes of its own. Untried.
- **A neighbour that holds back announces.** The checks keep at most three
  Distros' announces at a node at a time. See point 38.
- **More than one hop.** Every instance in the checks is joined to the node
  directly.
- **The defaults that are too large to try:** storage of 2000 MB (checked at
  3000 and 1500 bytes), LXMF's store of 500 MB, and the 6-hour announce
  interval (checked at 3 seconds).
- **Low data rate links.** The 5-second watch is off for a link whose round
  trip is over 1 second. No such link was tried.
- **The apps' side of section 7.3.** The scripted device plays it once, in
  the standard's order. How an app measures "the seconds since it last heard
  from its home node", and how long it waits before it gives a link up, are
  the apps': the scripted device gives up after 5 seconds and rounds `since`
  up to a whole second.
- **A home node and a backup node over more than one hop, or over a slow
  interface.**
- **A node whose `backup` is switched off while it holds silent
  registrations.** Read in the code, not tried (point 71).
- **A node killed while a hello with `since` is queueing.** The hello is one
  transaction, so all of it is in the store or none. Killing the node at
  that moment was not tried.
- **A queue that already holds entries when a hello with `since` overflows
  it.** More items than a queue may hold is checked with nothing waiting
  before. With entries already waiting, the older entries go first (point
  68): read in the code, not tried.
- **A hello with `since` at a store of a node's real size, over Reticulum.**
  The lookup was timed with the store alone (section 1). The largest span in
  the checks queues eight items.
- **The VIP tier at LXMF.** The tiers are RFed's, and the VIP tier's cost is
  the cost of a post. LXMF's stamp cost, for `/propagation/upload`, for a
  Distro Sync message and at `lxmf.propagation`, is the same for every
  device.

Of sections 9 and 11:

- **Node peer sync over more than one hop, or over a slow link.** Every
  node in the checks is joined to its peers directly, over TCP on
  127.0.0.1. Reticulum's time for a request grows with a link's round trip:
  the 11 seconds of point 148 are those of a fast link.
- **A hand-over that is answered late, or never, as a check.** Both are
  tried with stock RNS alone in `tests/stock.py`, and each was seen once
  between nodes with `tests/measure.py` (section 3, stage 5, point 3). No
  check of `tests/run.py` makes a hand-over larger than 1 MB or a peer that
  is slow to check: its check of a request that is never answered sends a
  request of one packet.
- **An answer of one packet that is lost on the way** (point 149). No check
  loses a packet. Reticulum itself dropped one at the asking end in one run
  of the `costs` triangle (point 171), and that run stopped there.
- **A node's own answer that breaks off part way.** That the asking program
  is told nothing is tried with stock RNS alone. That the node then closes
  the link is in the code (`send` in `rfed/peers.py`), and no check makes an
  answer break off.
- **The memory of a node at a hand-over of 100 MB.** Not measured in this
  build. The largest hand-over between two real nodes was 34 MB, and the
  largest request tried with RNS alone 100 MB.
- **Two offers of the same item that cross on the way, and an item that
  two peers offer a node in the same moment** (point 153). Both were seen
  in the triangle of the `costs` run, whose two checks take every order
  the three nodes can fall into. Nothing makes either happen on purpose.
- **An item whose hash changed its kind, between two real nodes.** That the
  node leaves it out with no fault is checked with a scripted peer handing
  it over. That the offering node then does not offer it again is the same
  code as for an item larger than the storage, which is checked between two
  real nodes.
- **A node stopped while a round's link is still coming up.** The node then
  leaves that link to Reticulum. Closing it at that moment made RNS write
  errors of its own in one run of stage 5, which is how it was found. No
  check brings the moment about on purpose: the `forms` run stops and
  starts its node many times with rounds due, and its last check reads the
  log for errors.
- **Node peer sync and LXMF's own sync between the same two nodes.** LXMF's
  peering is switched off in every run (point 97).
- **The 14 days, the 180 days and the hour by the clock.** The 14 and the
  180 days are checked by making the store older, to short of the time and
  past it; of the 14 days, the last 30 seconds are waited for. The hour's
  turn is checked at its real length on the node's code alone, and on the
  running program with the hour made 15 seconds long.
- **An item that comes back after 180 days through a row of nodes** (point
  108). Read, not tried.
- **Offers and stores of real size, as a check.** They were measured
  (section 3, stage 5, point 5). The largest offer in a check is of 1,108
  entries, on the node's own code.
- **Many peers.** The most a node had in the checks is sixteen, almost
  all of them scripted. A node that is started again with something to
  offer more than about ten peers is not answered every path it asks for
  (point 115). One check waits for a round after such a start, and sends
  that peer's answer itself.
- **An item larger than the node's whole storage, handed over by an
  old-version node** (point 168). That the round then counts as failed, as
  before the rebuild, is read in the code (`_got` in `rfed/old.py`), not
  tried: the node that lists an old-version node in the checks has the
  default storage.
- **A real old-version node** beyond the table above.

## 3. The points that were to be settled by trying

### Stage 2

**1. A Distro message larger than a pull page.** It works in every direction.
A Distro Sync message of 1,100,000 bytes (more than a page, and more than one
segment of a Reticulum Resource) was handed in with `/distro/sync`, pushed
whole to a device that held its link, and pulled by a device that held none.
The pull page held that one message alone, and its Resource had more than one
segment. All three transfers kept moving, so the 5-second rule held.

**2. `/propagation/upload` and `/propagation/get` through LXMF's own code.**
LXMF offers no entry for either request when it arrives on another address's
link. Its two upload handlers take LXMF's own packet or Resource, and prove
or close LXMF's own link. So:

- `/propagation/upload` makes the same three calls LXMF's upload handler
  makes, in the same order, and copies none of its code:
  `LXStamper.validate_pn_stamp` (the stamp, at the cost the node's
  `lxmf.propagation` announce asks less LXMF's flexibility),
  `LXMRouter.lxmf_propagation` (LXMF takes the message in), and LXMF's count
  of client uploads.
- `/propagation/get` calls `LXMRouter.message_get_request`, the very handler
  LXMF registers for `/get` on `lxmf.propagation`. It needs the caller's
  identity and not LXMF's link, so it is called as Reticulum would call it.
  The answer is LXMF's own and is handed on as it is.
- What RFed does when LXMF takes in a message hangs on
  `LXMRouter.lxmf_propagation`. Every message passes that method on its way
  into LXMF's store, from a client or from a peer, after LXMF has checked its
  stamp. LXMF has no callback there, so the node's router is a subclass of
  `LXMF.LXMRouter` that extends this one method and calls LXMF's own for
  everything LXMF keeps.

All of these are calls LXMF does not document (section 5 below). They are
checked from both sides: a scripted device on the link, a stock LXMF client
that uploads to and fetches from `lxmf.propagation`, and a stock LXMF
propagation node that syncs with the node both ways.

**3. What Reticulum does with an announce it has heard before (section 5.2).**
The standard has it right. A third Reticulum instance that listened:

- took in a Distro's announce at once when a device handed it to the node;
- took in none of the node's repeats of it (one every 3 seconds in the
  check) while it held a path to the Distro Address;
- took in a new announce of the same Distro at once;
- took in the next repeat once it had dropped its path.

Reticulum 1.5.2 holds a path for 7 days (`RNS.Transport.PATHFINDER_E`), and a
stock LXMF client that knew the Distro by that announce alone sent it a
message encrypted to the announce's ratchet. Two things came up on the way,
both for the standard to know. They are points 38 and 39.

**4. Point 17 of the stage 1 report** said that RNS would accept a second
identify on a link. That was wrong. RNS 1.5.2 keeps the first identity proven
on a link and ignores a later identify (`RNS/Link.py`, line 986). The point is
corrected below.

### Stage 3

**1. Which calls encrypt the wake, and whether a ratchet comes into it.**
Two documented calls, one for each way a wake travels. `tests/stock.py`
tried both against an alias that has never announced, one that announced
with no ratchet, and one that announced with a ratchet.

- *Straight to the device.* The node makes the wake address from the alias's
  public key (`RNS.Destination(alias, OUT, SINGLE, "rfed", "notify")`) and
  sends the packed wake as an `RNS.Packet`. Reticulum encrypts a packet to a
  single destination by itself: to the ratchet of the address's last
  announce when that announce had one, and to the alias's own key when it
  had none. The device hosts the address, so Reticulum there opens the
  packet either way. A wake address that takes ratchets only was reached.
- *Through a bridge.* The node calls `Identity.encrypt(wake)` under the
  alias's public key, with no ratchet, and puts the result in the bridge's
  packet. The device opens it with `Identity.decrypt` on its alias alone,
  whatever the alias has announced; a device that is reached only through a
  bridge never announces. The bridge cannot open it.
- Once a ratchet exists the two are not the same. A wake encrypted to a
  ratchet is opened only by the hosted address that holds that ratchet, not
  by the alias's key alone. An address that takes ratchets only does not
  open one encrypted to the alias's key. So the copy for a bridge must never
  be encrypted to a ratchet. The standard's words, "as Reticulum encrypts a
  packet to a single destination", fit both ways; point 52 asks it to say
  which.
- The sizes. A packed wake is 54 bytes, and a post's 71. Encrypted they are
  144 and 160 bytes. Straight to the device the packets are 163 and 179
  bytes. Through a bridge the packet carries 183 bytes, and for a post 199,
  in packets of 291 and 307 bytes. Reticulum carries up to 383 bytes of data
  in an encrypted packet of at most 500, so every wake is one packet.

**2. How the node tells "no path" and "no key yet", and what leaves when a
wake is dropped.** `RNS.Transport.has_path(address)` says whether there is a
path. `RNS.Identity.recall(bridge)` gives a bridge's key, or nothing when its
announce has not been heard. `RNS.Transport.request_path(address)` asks the
network. All three are documented.

- The node has to look first. Handed a packet for an address it has no path
  to, Reticulum 1.5.2 sends it out of every interface (`tests/stock.py`: it
  arrived at a host one hop away). So a node that drops a wake hands
  Reticulum nothing but the path request. In the check the device hosts its
  wake address on the very connection the node has, and never announces it:
  the dropped wake does not arrive, the path request is answered, the next
  wake arrives, and the dropped one never does.
- The address's host answers a path request with its announce, also when it
  runs no transport. For a bridge that one answer gives the node both the
  path and the key.
- The straight wake needs no key from the network. The node holds the
  alias's public key from the registration.
- *(Since section 10 of this report a wake with no path is no longer
  dropped: it waits while the network is asked, and its first packet goes
  when the answer is in. The node still hands Reticulum nothing it has no
  path for.)*

**3. Where the 32-byte `message` hash comes from.** It is taken once, when
the item arrives and is in hand anyway, and kept with each queue entry. No
wake reads an item, large or small.

| Item | The hash a wake names | Where it is taken |
|---|---|---|
| A post | SHA-256 of `channel` followed by `post` | `post_hash` in `channels.py`. The post's id is its first 16 bytes and the stamp is checked against it, so one hash serves all three |
| An LXMF message for the Device Address | LXMF's transient id | `Propagation.take_in`, as LXMF hands the message over |
| A message for a Distro | LXMF's transient id | the same place. The message's id in the store is its first 16 bytes |
| A Distro Sync message | LXMF's transient id of the message without the mark | `Distros._sync`. This one item is hashed twice, because the standard defines two hashes for it: its id over the mark and the message, and the wake's over the message alone |

**4. What section 6 needs that stock RNS 1.5.2 cannot give, or gives only
through an undocumented call.** Nothing. Every call `rfed/wakes.py` makes is
one RNS documents (section 5 below). Four things about stock RNS and LXMF
came up on the way, for the standard to know: points 53, 54, 61 and 62.
*(Since section 10 of this report the proof of a wake and its three tries
lean on three parts of RNS that its documentation does not describe:
section 5.)*

**5. An alias key that is the caller's own key** is refused `invalid`, as a
Distro key is. It is a reading (point 49).

### Stage 4

**1. What "arrived here for the device" takes in when a subscription or a
Distro registration was made after the item arrived.** The span is measured
on the items alone. At the hello that makes the registration active, the node
takes the device's channels and Distros as they stand at that moment, and
queues every post and Distro message of theirs that the store holds with an
arrival time in the span. The node keeps no time for a subscription or a
registration, so it cannot tell one made after an item arrived from one made
before.

- A device that subscribed, or registered under a Distro, after an item
  arrived is still queued the item, when the span covers it. Checked: a
  silent device subscribes and registers after two posts and a message have
  arrived, says an active hello with `since`, and is queued all three.
- A channel or a Distro that the device adds only after that hello gets
  nothing of the span. The device can make its registration silent and
  active again with a `since`: each such hello queues by its own span
  (checked).
- The node keeps no record of what a device has had either. A hello with
  `since` queues every item of the span that is not in the device's queue at
  that moment, also one the device was pushed or pulled before (checked).
  The device knows an item by its hash (3.4), as it must for the same item
  from its home node and its backup node (7.2).
- The store keeps no sender with an item. So the span takes in the device's
  own posts, which Channel Fanout hands a poster's own device anyway (4.3),
  and also its own Distro Sync messages, which the node did not hand back to
  it when they were handed in (5.5). Checked. Point 65 puts that to the
  standard.

**2. What becomes of the state when the device's row ends and it says hello
again.** The state ends with the row. A device's row ends when it has nothing
registered here and holds no link. Its next hello is a first hello: nothing
says that the registration was silent, `since` is ignored, and nothing is
registered that anything could be queued for. Checked twice: for a silent
device that removes everything, closes its link and then says an active hello
with `since` while the store still holds posts of its old channel; and for
two devices with silent registrations, once everything they had registered
has expired after 366 days. That first hello may itself be silent or active,
as any first hello.

**3. Whether a silent device that holds its link is handed anything, and
LXMF's own `/propagation/get`.** It is handed nothing. A push starts in two
places only, `Links.hand` and `Links.hand_lxmf`, and a wake in one,
`Links.queued`. All three look at the state first.

- Checked for every row of the table of 6.1 with the device holding its
  link and holding none: in ten cases not one push reached the device and
  not one wake left, though it has a relay and a flagged channel. The node's
  log names each item as kept and nothing more. The same is checked for what
  LXMF's own sync brings from a stock LXMF node.
- What the device asks for on that link is answered as ever: its hello, its
  pulls, its `/propagation/get`. Those are answers, not deliveries.
- LXMF's `/propagation/get` is untouched by the state. RFed's code for it
  never looks at the state: it hands the request to LXMF. Checked: LXMF
  messages that arrived while the registration was silent are counted in
  position 5 at every hello, silent or active, and the device fetches them
  on a link whose last hello was silent. LXMF's own address
  `lxmf.propagation` knows nothing of RFed's registrations at all.

**4. A VIP's post at the cost of its tier.** The node stores it with the
stamp it came with, as any post: its id, its channel, the post, the stamp.
Nothing kept with it says whose it was or which tier it was weighed at
(looked up in a stopped node's store: three posts with stamps worth 4, 2 and
3, at a node whose default tier takes nothing under 4). Here it is fanned out
as any post, to devices of either tier (checked).

For stage 5 to know:

- Section 9.3 has every node check a post at its own default tier's cost,
  and already says that a post at a VIP's own cost stops at the nodes that
  ask more. So a VIP's post reaches as far as its stamp is worth, and one
  with no stamp reaches only nodes that ask none.
- This node will therefore hold, and offer its peers, posts worth less than
  its own default tier asks.
- A post that comes from a peer is weighed at the default tier here, never
  at the VIP tier: the node cannot know who posted it.
- What a peer needs to decide, a post's worth, can be worked out from two
  things the store keeps with the post, its hash and its stamp, without
  reading the post.

*(Stage 5 is built so. The `costs` run checks the first three between three
real nodes. A post's worth is now worked out once, when the post arrives,
and kept with it: point 90.)*

**5. What sections 7 and 10 need that stock RNS 1.5.2 and LXMF 1.1.1 cannot
give, or give only through an undocumented call.** Nothing. Stage 4 adds no
call into either: the state, the span and the tiers are the node's own store
and settings.

### Stage 5

Stage 5 was built three times. These are the points of the build that
stands: node peer sync between nodes of this standard as LXMF propagation
nodes sync, with the items handed over as a Resource, and today's way toward
old-version nodes only. Where a point of an earlier build still holds it is
carried over here. What the first build measured of the 10-second round is
in point 4, as the "before", and what the second met with a hand-over that
was a request is told in point 3.

**1. Each place where sections 9 to 11 are silent, and what decided it.**
Section 9 says that where it leaves something open, a node does as a
standard LXMF propagation node does with its peers. Section 11 says the old
way runs as today's nodes run it.

Taken from LXMF 1.1.1, between nodes of this standard:

- An announce that answers a path request makes no new peer and does not
  count as hearing one. LXMF skips such announces for the peers it finds by
  itself.
- A listed peer the node has never heard is asked for by its path. A node
  found by its announce is a peer at once.
- The 14 days run from the last time the peer was heard.
- A megabyte is 1,000,000 bytes.
- A peer whose item did not pass is held off for 180 seconds, and the hold
  is kept in memory, so a restart ends it. The standard says both; LXMF's
  own hold for a peer whose messages fail their stamps is the same 180
  seconds, read in `LXMF/LXMPeer.py` and `LXMRouter.py` for how it behaves.
- What is still to offer a peer is kept per peer and over a restart, as LXMF
  keeps a peer's unhandled messages.
- What a peer wants is handed to it as a Resource with no request, and is
  crossed off when Reticulum reports the Resource complete. After an item
  that does not pass, the link is closed. LXMF does both with its messages,
  read in the same two files for how it behaves.

Not taken from LXMF, by the standard's own Appendix B: its two limits on the
peers it finds by itself (heard within 4 hops, 20 at most).

Taken from today's node, toward old-version nodes only (section 11): the 10
seconds after a round that worked; that nothing sent with an offer is read;
that an id asked for and not held is left out without a word; that what an
old-version node hands over is stored and fanned out as it comes, with
nothing of it checked (point 98); the forms at the old address; and why
`/rfed/backup/push` must be answered `true`.

Where the text leaves something open and the node had to do one thing, the
choice is a point of section 6 (147 to 171 for the rebuild, 186 to 192 for
the hand-over as a Resource). Where LXMF has an answer the point says so
(153, 164, 165, 186, 187 and 189). For most of the others it has none: they
are about the limits and the wait, which LXMF does not have in this form.

**2. What a node keeps about its peers, and what a restart keeps.** Two
tables of the node's store. `peers` has one row for a peer:

| Column | What it holds |
|---|---|
| `address` | The peer's address: an `rfed.link` address, or the `rfed.node` address of a listed old-version node. |
| `old` | Which kind of node it is: 0 a node of this standard, 1 an old-version node, empty while the node does not yet know the identity behind a listed address. |
| `heard` | When the node last heard it: its own announce, or a round that worked. Empty for a listed peer never heard. |
| `wait` | The wait the next failed round doubles: 10 after a round that worked or an announce that ended a wait, 20 to 3600 after rounds that failed. |
| `due` | When the next round may begin. |

`to_offer` has one row for each item still to offer a peer: the peer's
address and the item's id. The store itself removes the rows of an item it
lets go of and the rows of a peer that is forgotten. The first build's
`failed` column is gone: no wait depends on why a round failed any more.

A restart keeps the peers, each with the time it was last heard; a wait
that was running; and what is still to offer each peer. All three are
checked: a peer refused before the restart is offered the same post after
it, and the peers that were offered everything are offered nothing.

A restart does not keep:

- the count of the hour (point 6): a node that starts again begins a new
  hour;
- the hold on a peer whose item did not pass (section 9.3 says so);
- what the node asked a peer for on a link: the link is gone with it;
- a round that was open: the node's stop closes its link, when the link has
  come up, and notes nothing. What that round had not crossed off is still
  to offer;
- Reticulum's paths, where the node's Reticulum does not keep them. Then the
  first round with each peer that has something to offer ends with a
  question to the network for the path, counts as failed, and the answer
  ends its wait: the round follows within a second or two (checked).

At a start the list in the settings is applied: a new listed address is a
peer with nothing to offer it yet; an old-version node that is no longer
listed is dropped; a node of this standard that is no longer listed stays
while its announce still counts, unless the node takes its listed peers
alone.

**3. The large hand-over, and the large offer.** The brief asks whether a
Resource that comes with no request arrives whole on stock RNS 1.5.2 at 0.1,
3, 30 and 100 MB, what the sender is told when it does not, and what a slow
check at the accepting end does to it. Tried in `tests/stock.py` with no
RFed code in between, over TCP on 127.0.0.1 (section 6, point 185), and then
between nodes.

- **It arrives whole at every size.** RNS sends a Resource of a megabyte or
  more in pieces of a megabyte: 3, 29 and 96 of them for 3, 30 and 100 MB.
  On one machine 100 MB took 0.8 seconds. Between two real nodes the most
  one hand-over may carry, 101 posts of 990,000 bytes, went with 2 more in
  one round of 1.0 second (`tests/measure.py --only largest`).
- **Reticulum tells the sender the outcome in every case tried:** rejected,
  at once, when the other end does not accept the Resource; failed, about 5
  seconds later, when the other end says nothing to it; failed, at once,
  when the link closes in the middle; and by the link's own end, 15 seconds
  later in the rig, when the line goes dead. The table is in section 6,
  point 173.
- **A slow check does nothing to the round.** Reticulum proves a Resource to
  its sender before it hands it to the accepting program. `tests/measure.py
  --only late`, between two real nodes on this build: 93,307 posts of 300
  bytes, 30 MB as one hand-over, were still to offer when the offering node
  started. Its round worked 5.9 seconds after it began, and all 93,307 were
  crossed off. The node offered said 16.8 seconds after that what it had
  taken in: all of them. Afterwards nothing was still to offer, the node
  offered held each post once, and neither node wrote anything of the
  5-second rule.
- **What checking costs** on the M5: a post with no stamp 0.15 to 0.17 ms, a
  post with a stamp 0.24 to 0.26 ms, and a message for a Distro with its
  propagation stamp 6.7 to 6.9 ms, which is LXMF's own check (1,000 and
  10,000 posts of 300 bytes, 200 and 1,000 messages, each lot handed over by
  a scripted peer as one Resource; `tests/measure.py --only taking`). Each
  time runs from Reticulum's word to the peer that its Resource is complete
  to the node's line of what it took in. So 10,000 stamped posts are checked
  in 2.6 seconds and 1,000 Distro messages in 6.9, and about 1,600 Distro
  messages take as long as Reticulum waits for an answer to a request.

The build before this one handed items over as the data of a request, and
met two things there that are gone with it. A hand-over under about a
megabyte that the peer checked for more than 11 seconds was a failed round,
though the peer took all of it in: seen with 1,800 Distro messages. And a
hand-over over about a megabyte that was never answered left the round open
for as long as the link was up: seen still open after 900 seconds. Both came
from what Reticulum does with a request, and that still holds for the one
request node peer sync has left.

**What Reticulum does with a request that is answered late, or never,
depends on whether the request left as one Resource or as more than one**
(under or over about a megabyte). Tried in `tests/stock.py`. It touches
`/node/offer` alone now, whose data is over a megabyte from about 26,000
entries on:

| | A request in one packet or one Resource (under about 1 MB) | A request in more than one Resource (over about 1 MB) |
|---|---|---|
| Never answered | Reticulum tells the asking end that the request failed, about 11 seconds after it was delivered. A node's round ends there. | Reticulum tells the asking end nothing while the link is up. A node's round stays open. |
| Answered after more than Reticulum's time | The asking end has been told "failed" by then, and the answer reaches no one. | The answer is taken whenever it comes. |

A node of this standard answers an offer of 100,000 entries in under a
second (point 5), so either case needs a peer at fault, or an answer of one
packet lost on the way. The standard says so now, in 9.1 (section 6, point
147).

**4. The bytes between two nodes in step, before this stage and after it.**
Two nodes that list each other, joined through a relay of the rig's that
counts every byte from one to the other (`Tap` in `tests/device.py`). Posts
of 300 bytes are made at one node and go over to the other, which has a
device for them; then nothing is stored for 240 seconds. "Before" is the
tree of commit `1ca73a3`, run from a folder of its own by the same script
(`tests/measure.py --only between --source ...`).

| In 240 seconds with nothing new | Each node holds 2 posts | Each node holds 1,000 posts |
|---|---|---|
| Before: bytes between the two nodes | 62,993 | 1,899,357 |
| Before: rounds that ended | 24 from each node | 24 from each node |
| Before: that is | 0.94 MB an hour, 22.7 MB a day | 28.5 MB an hour, 684 MB a day |
| After: bytes between the two nodes | 0 | 0 |
| After: rounds | none | none |

The check of the `step` run says the same of the build that stands, in
every run of the checks: 240 seconds, both nodes up with a device on each,
no round begun, and not one byte through the relay in either direction. Its
watch begins once each node's LXMF has announced its propagation node, which
stock LXMF does 20 seconds after it is switched on: that announce, about 200
bytes, is LXMF's and not node peer sync's. A node's own announces are six
hours apart by default.

**5. What a round costs now.** A round's cost grows with what is new for the
peer, and no longer with what the peer stores.

- **One item.** One post of 25 bytes, from the moment it is stored: one
  link, one `/node/offer`, one hand-over, the link closed. 637 to 646 bytes
  went toward the offering node and 1,173 to 1,198 toward the other, about
  1.8 kB in all, in each of the three rounds the `step` run counts. With the
  request of the build before it was about 1.6 kB: a Resource is advertised,
  asked for and proven in packets of its own.
- **An entry of an offer is 39 bytes, and an id in its answer 18.**
- **Building an offer** reads every item still to offer that peer, without
  its body, with the store's lock held: 11 ms for 10,000, 164 ms for
  100,000, 536 ms for 300,000 (of which 283,286 fit the 100 MB one
  hand-over may carry). It is done once for each turn of a round.
- **The node offered** reads 100,000 entries in 115 ms and works out what it
  wants of them in 60 to 124 ms, looking the ids up 400 at a time. At a node
  that remembers 600,000 ids it is 118 to 142 ms, as before (point 1 of "The
  changes at `3af5bcd`").
- **Over Reticulum**, a scripted peer's offer of 100,000 entries (3.9 MB)
  was answered with 100,000 ids after 0.7 seconds, and one of 300,000
  entries (11.7 MB) after 2.3 seconds.
- **Taking in** is what checking costs (point 3).
- **Memory.** The node holds one item of a hand-over in memory at either
  end. What the two programs take while 102 MB pass is in section 6, point
  182: the offering node goes from 27 MB to between 54 and 62, and the node
  offered to between 105 and 114, which is stock Reticulum's own. The first
  build made an answer of 100 MB whole in memory, at about 250 MB for the
  node that made it.

**6. How the hour of the hourly limit is counted.**

- One count for all hand-overs to all peers together, and for the answers to
  the callers at the old address with them (section 11's `/rfed/get`).
- The hour begins when the node starts. It begins anew with the first
  hand-over that is made 3600 seconds or more after it began, at that
  moment. So it is a fixed hour, not the last 60 minutes.
- It is kept in memory. A node that is started again begins a new hour.
- A hand-over counts when the node gathers it, with all its bytes as the
  Resource's data lays them out. It still counts when it then does not
  arrive.
- An offer names no more than the two limits would let the node hand over
  if the peer wanted all of it. An item that does not fit is passed over,
  and the ones after it are still looked at.
- When the hour allows none of what is still to offer a peer, the node runs
  no round with that peer until the hour is over, and says so in its log. A
  newly stored item that does fit what the hour has left is offered at once,
  alone.

Checked in the `allowance` run with limits of 2000 bytes a hand-over and
7100 an hour. The same run asks at the old address for more than one
answer may carry: there the first limit shows by itself, since a caller
names what it wants. The turn of the hour is checked twice: on the node's
own code with no network (`pieces`), and on the running program with its
hour made 15 seconds long. For that the rig sets one number in the
program's memory as it starts it (`rfed.peers.HOUR`), and no file of the
program is changed. Every other check runs the program as it is.

**7. How a round ends.** The node sets no timer for a round. Each of these
ends by something Reticulum itself reports:

| What happens | What ends the round | Seen in the checks |
|---|---|---|
| No path to the peer is known | Nothing is sent. The round is noted as failed, and the network is asked for the path. | "no path to it is known" |
| The peer has stopped, and the node still has its path | Reticulum gives up the link it tried to open, and reports it closed. | about 12 s after the round began: "the link: it timed out" |
| The peer closes its link in the middle | Reticulum reports the link closed. | at once: "the link: the peer closed it" |
| An offer is refused | The refusal is the answer. | "/node/offer was refused: not_a_peer", "/node/offer was refused: throttled" |
| An offer that left in one packet is never answered | The packet's own receipt times out at Reticulum's request timeout. The node then closes the link. | about 12 s after the offer arrived |
| An offer that left as one Resource is never answered, or is answered too late | RNS reports the request as failed, at the same timeout. | in `tests/stock.py` |
| An offer that left as more than one Resource is never answered | Nothing. The round stays open while the link is up. | in `tests/stock.py` |
| The peer does not accept the hand-over | Reticulum reports the Resource rejected, at once. | "the hand-over of 1 item(s) was not accepted by the peer" |
| The peer says nothing to the hand-over | Reticulum advertises the Resource again, gives it up, and reports it failed. | about 5 s after the offer arrived: "the hand-over of 1 item(s) did not arrive whole" |
| The link closes in the middle of a hand-over | Reticulum reports the Resource failed, and then the link closed. | at once |
| The line goes dead in the middle of a hand-over | Reticulum gives the link up by itself, and reports the Resource failed. | 15 s after the line died, in the rig |
| An answer of one packet is back before Reticulum has noted the request | Reticulum drops the answer. For the asking node the offer was never answered, and the round ends as in the row for one packet above. | the drop is tried in `tests/stock.py`; between two real nodes it was seen once, in the build before, for the answer a hand-over then had (point 171) |
| The peer's answer, a Resource, breaks off on a link that stays up | Reticulum tells the asking program nothing. So the answering node closes the link when its answer does not arrive, and the asking node's round ends by that. | the first half tried with stock RNS alone; the node's own closing is in the code and no check makes an answer break off |

Only the answer to `/node/offer` that names ids is a Resource. `[true, []]`
and every refusal leave as one packet, and Reticulum reports nothing about
whether a packet arrived, so the answering node cannot know that one of
those was lost (point 149). A hand-over has no answer.

**8. Whether anything of 9 to 11 cannot be met on stock RNS 1.5.2 and LXMF
1.1.1, or only through a call they do not document.** One thing cannot: a
round whose offer is over about 1 MB and is never answered is not ended by
Reticulum (point 3 above, and point 147). Everything else can be met. The
hand-over itself needs no call that is not documented: a Resource made from
an open file with its two callbacks, a link's resource strategy and its
callbacks for a Resource that is advertised and one that has concluded,
and the four things Reticulum tells of an advertised Resource are all in
RNS's reference. The calls that are not documented are in section 5; the
ones node peer sync uses:

- **What a propagation stamp is worth.** `LXStamper.validate_pn_stamp`, as
  before.
- **The answer to `/node/offer` as one Resource, and its outcome.** The two
  arguments `request_id` and `is_response` of `RNS.Resource`, as for a
  pulled page. The answers at the old address use them too.
- **Ending a round whose one-packet offer is never answered.**
  `RequestReceipt.packet_receipt`, as for a push.
- **Following an offer on its way out, for the 5-second watch.**
  `RequestReceipt.resource` and `Resource.progress_callback`, as for a push.
  They only feed a log line.
- **Telling a hand-over the peer did not accept from one that broke.**
  `Resource.REJECTED`. RNS documents `COMPLETE` and no other status. It
  only words a log line: the round has failed either way.
- `Link.teardown_reason` is read only to word a log line.

Two facts about stock RNS that the first build met still hold, both tried in
`tests/stock.py`: Reticulum sends bytes of a megabyte or more in parts of a
megabyte, one Resource after another, and tells both ends once, after the
last; and an answer that is back before `Link.request` has noted its request
is dropped by the asking side, which is why the rig's scripted peers wait
0.05 seconds before they answer. Real nodes do not wait, and in one run of
the triangle, in the build before, a node's `[true]` to a hand-over was
dropped this way (point 171). A hand-over has no answer now.

One fact about stock LXMF that this build met: LXMF announces a node's
propagation node 20 seconds after it is switched on. Between two nodes that
are joined to each other that announce is the one thing that passes in the
first minute with nothing stored (point 4).

**9. With the real old-version node.** The one built on the M5 (`rfed`
`47caf4d`), run from the rig only, with its own data folder under the run's
folder and interfaces on 127.0.0.1 alone. Its sync code is today's line for
line; its announce is an older form, `[name, cost or nil, 1]`, where today's
has five elements and says 2.

- **Our `rfed.node` announce.** It takes the node for a peer from that
  announce alone, and looks at no version in it. Five seconds later it runs
  a round: `/rfed/offer` with its own ids as arrays of integers, no
  identity, then `/rfed/get`.
- **Ids it is handed.** It stores each item under the id it was handed, and
  fans it out to its devices. So this standard's ids live in an old-version
  node beside its own random ones.
- **An item that travels old to new to old.** It keeps the first node's id
  all the way. That holds across one node of this standard, and not across
  two (point 101).
- **Old and new together.** A post made at a real old-version node is taken
  by the node of this standard that lists it and offered to a peer of this
  standard, once, with value 0 and no stamp. A post a peer of this standard
  hands the node shows in the node's answer to `/rfed/offer`, and both real
  nodes fetch it and hand it to their devices.
- **Its backup push.** It came about 23 seconds after a device subscribed
  there. Answered `true`, the old-version node logs it as accepted and does
  not send it again.
- **Its own announces.** At its start it sends sixteen in a burst, which
  Python RNS holds back. Its later announces Python RNS did not take in as
  new. So in the rig its announce never ended a wait: the rounds with it
  went by the clock.
- **Its `rfed.link`.** It hosts that address too, and answers `/node/offer`
  there in the old form. A node of this standard that lists an old-version
  node by its `rfed.link` address fails every round with it (point 104).
- It was stopped by the rig at the end of each run, with exit code 0, and
  `~/.rfed` was not touched.

**10. A new-version node's `rfed.node` address listed in another
new-version node's `static_peers`.** As before: it works, and it loses
things. The listing node syncs with it as with an old-version node, in the
old way: every 10 seconds, the whole list. Every item arrives without its
stamp and counts as worth 0 there, and a Distro Sync message arrives without
its mark. When the listing node hears that node's link announce, it writes
a warning that names the address to list instead. Checked in the `old` run
(point 103).

**11. What is not proven.** The whole list is at the end of section 2
("What the checks do not cover", of sections 9 and 11). The ones that
matter most:

- **A hand-over that is answered late, or never, is no check of
  `tests/run.py`.** What Reticulum does with each is tried with stock RNS
  alone, every time `tests/stock.py` runs. What two nodes then do was seen
  once each with `tests/measure.py` (point 3), and is not run again with
  the checks.
- **An answer of one packet that is lost, and an answer that breaks off,**
  were never made to happen. One answer was dropped by Reticulum at the
  asking end, in one run (point 171); what the two nodes do after it was
  not watched in that run.
- **Everything ran over TCP on 127.0.0.1, one hop.** No slow link, no
  second hop, no loss.
- **The hour's turn on the running program** is checked with the hour made
  15 seconds long, and at its real length on the node's code alone.
- **The memory of a node at a hand-over of 100 MB** was not measured in
  this build.
- **Two offers of the same item that cross, and an item offered back to
  the node it started at,** were seen in the triangle and not made on
  purpose (point 153 of section 6).
- **LXMF's own sync beside node peer sync between the same two nodes:**
  LXMF's peering is off in every run.
- **With the real old-version node:** posts only, no Distro messages; the
  build on the M5, whose announce is an older form; its announce never
  ended a wait in the rig; and nothing it fetched came near the two limits,
  which are checked at the old address with a scripted caller.
- **An item larger than the node's whole storage from an old-version node**
  fails the round as before (point 168 of section 6): read in the code, not
  tried.

### The changes at `3af5bcd`

*These are the measurements of the node at `3af5bcd`, when a round ran every
10 seconds with every peer. Point 1 still holds for a node that is offered
that many entries, and the rebuild measured the same (stage 5, point 5).
Point 2 still holds: toward old-version nodes nothing changed. The burst of
point 3 now happens only for the peers a node has something to offer when
it starts.*

**1. What the remembered ids cost.** The brief asks that the ids are not
all loaded for each round: 180 days is six times what a round loaded at
stage 5, for every peer, every 10 seconds. So the node looks the offered
ids up in its store. Of what a peer offers it first drops, in memory, every
entry that is not for a channel or Distro of its devices or is not worth
enough. The ids that are left are looked up 400 in one statement, each
statement in a transaction of its own, so the store's lock is never held
for long and nothing is read but what is asked for. (400, because SQLite
takes 999 values in one statement wherever it runs, and each id is named
twice: among the items' own ids and among the ids old-version nodes gave.)

Measured on the M5 with `tests/measure.py`, at the store alone with the
node's own code: a node that is offered 100,000 entries and remembers
600,000 ids, 100,000 of them of items it holds and 500,000 of items it has
let go of.

| | |
|---|---|
| The store's file with 100,000 posts of 300 bytes and their ids | 60.8 MB |
| The same with the 500,000 further ids | 94.2 MB: 67 bytes an id |
| Forgetting what has outlived its time when nothing has, as before every request | less than 0.05 ms |
| Working out what it wants of 100,000 entries, each of an item it holds (two nodes in step) | 125 ms, none wanted |
| The same at a node that remembers those 100,000 ids and no more | 104 ms, none wanted |
| The same, each of an item it has let go of and a peer still offers | 124 ms, none wanted |
| The same, when it remembers none of the 100,000 | 109 ms, all wanted |
| How often that takes the store's lock, and for how long | 251 times: 0.6 ms at the longest, 0.5 ms in the middle |
| Forgetting 500,000 ids in one go, in the transaction of one request | 0.32 s |

What follows:

- **The cost grows with what the peer offers, and little with what the
  node remembers.** 100,000 entries take 104 ms at a node that remembers
  100,000 ids and 125 ms at one that remembers 600,000: about 1.2 ms for
  each 1,000 entries that are for the node's devices. No other request
  waits on it for more than 0.6 ms.
- **The ids take room outside `limit_mb`:** 67 bytes for each item that
  arrived in the last 180 days. That is 12 MB at 1,000 items a day, and 1.2
  GB at 100,000 a day (point 111).
- **A node that was stopped for long forgets a lot in its first request.**
  Half a million ids took 0.32 seconds, in one transaction, and that request
  holds the store's lock for as long. While a node runs, ids run out one at
  a time, as their items arrived.

**2. The empty list at the real old-version node.** In the `real` run the
node sends `/rfed/offer` with the empty list to the real old-version node in
every round, and every round that reached it worked: the first, in which
the real node held nothing; the rounds in which the node took a post from
it; and the later ones with three items offered and none wanted. The real
node's own log names each `/rfed/offer` it was sent, each from a caller that
showed no identity. That log does not show a request's data. That the data
is the empty list is read at the stand-in in the `old` run, which the same
code of the node asks. At stage 5 the real node's sync code was read for
this: it does not read what comes with the offer.

**3. A burst of path requests, and what stock Reticulum does with it.**
Found when a check of the `forms` run that had passed at stage 5 failed,
after the run's node had been given one more peer. Nothing of A to C causes
it, and it is the same RNS as at stage 5.

A node that is started again holds no paths, where its Reticulum does not
keep them. Its first round with each peer that is due finds no path, and
asks the network for one: all of them in the same moment. Stock RNS 1.5.2
at the instance that receives those questions does this (read in
`RNS/Transport.py` and `RNS/Interfaces/Interface.py`; the node calls none of
it):

- On an interface that came up less than two hours ago, more than 3 path
  requests a second are a burst (`IC_PR_BURST_FREQ_NEW`). On an older one it
  is more than 8. A node that has just started is on a new interface at its
  neighbour.
- A path request that arrives in a burst goes into a queue of its own, which
  holds 8 (`INBOUND_IL_QUEUE_LENGTH`). One that finds it full is dropped.
- Each path request is noted as in flight for its address when it arrives,
  before it is queued. The note is cleared when the request is answered,
  when an announce of that address arrives, or after 45 seconds
  (`PATH_REQUEST_GATE_TIMEOUT`). A path request that arrives in a burst for
  an address noted so is dropped without a word. So a request that was
  dropped for the full queue leaves its note behind, and for 45 seconds a
  further request for that address is dropped too when it comes in a burst
  again.

Seen in the rig, where a node is joined to the checks' own Reticulum over
TCP on 127.0.0.1:

- A node started with 16 listed peers and no path to any of them asked for
  16 paths in the same second. The rig's Reticulum saw 15 of them and
  answered each at once; the sixteenth it never saw. Rounds with the 15
  worked within that second. The sixteenth peer's next round was due 20
  seconds later.
- In the `forms` run the node is stopped and started fifteen times, seconds
  apart, with sixteen peers by then. After one of those starts, in the run
  that failed, three of the sixteen were answered within 5 seconds. In a
  second run with the rig's Reticulum at its most verbose, it saw 10 of the
  16 questions of that start, answered those 10, and logged no dropped
  packet in that moment: the other six had been noted as in flight by the
  start before.

What it means for a node: nothing is lost for good. A round that finds no
path counts as failed, the wait doubles, and the peer's next round asks
again; an announce of the peer ends the wait at any time. But a node with
more than about ten peers is back with some of them only after a wait when
it is started again: 20 seconds at the least, and as long as the wait that
was running for that peer where rounds with it had failed before, up to an
hour. The node does not spread its questions out, and nothing was added to
ask again sooner: section 9.1 says what a node does when it has no path, and
the brief allows no timer or retry as a fix. It is put to the standard as
point 115.

The check that failed waits for a peer's round after such a start. It now
sends that peer's answer itself, as an announce marked as one that answers
a path request, and no longer relies on the rig's Reticulum answering all
sixteen.

## 4. What is left for a push bridge and for the apps

With stage 5 the node is whole: everything sections 2 to 11 ask of a node is
built and checked. What is left belongs to the standard's other parties: a
push bridge, the apps, and the day the last old-version node is gone. The
node has run only in the test rig on the M5. Nothing of production was
touched, and nothing here has been deployed.

**A push bridge (section 6.4).**

- **The node's side is done.** A wake for a relay with a bridge leaves as
  one packet `[wake address, id, encrypted wake]` to the bridge's
  `rfed.push` address. With no path or no key for the bridge yet, the node
  asks the network and drops the wake (section 6.3; since section 10 of
  this report the wake waits for the answer, and every wake packet asks
  for the bridge's proof). Stage 5 adds nothing
  here: an item from a peer comes through the same place as any item, so a
  device is woken for it by the same table of 6.1 (checked in the `sync`
  run, straight to a wake address and through the stand-in bridge).
- **`tests/bridge.py` is section 6.4 as written, on stock RNS, without Apple
  or Google.** It holds one address, takes `/register` and `/unregister` on
  a link identified with the alias, refuses a link with no identity, files
  the token under the wake address, and writes one push for each wake packet
  whose wake address it has a token for. Its push is a line of JSON in a
  file. A real bridge can be compared against it request by request.
- **Left to a real bridge** (point 60), as these stages left it: the token's
  year, a token that Apple or Google reports dead, the two services
  themselves, and what it answers to data of the wrong form. The stand-in
  answers `[false, "invalid"]`, which 6.4 has named since. Today's two
  bridges now have the year and the refusals (section 8). The two services
  themselves, and a token they report dead, are still what no check has
  run.
- **Old-version nodes.** While they run, they wake devices the old way,
  through today's bridges. The node of this standard does nothing of the old
  wake protocol (section 11 keeps four things, and a wake is none of them).
  So a bridge that serves both kinds of node keeps its old address beside
  `rfed.push` until the last old-version node is gone.
- **Decided on 2026-11-20:** today's two bridges are changed, and none is
  written anew: the new form is added to the Rust bridges (the standard's
  Appendix B, item 16). It is built on a branch of `RFed-rust`,
  not pushed and not deployed; section 8 tells it.
- **A bridge sets its `rfed.push` to prove all** (6.4; section 10 of this
  report). Both Rust bridges do, from `51adf14` of that branch on. A bridge
  put out from an earlier commit of the branch would take every wake and
  prove none. The node would then send each wake three times, the bridge
  would write three pushes with one `id`, and the node would log the wake
  as not delivered.

**The apps.**

- **The device's side of sections 3 to 8 is in `tests/device.py`**, as the
  scripted device plays it on stock RNS: the link and its hello, every
  request and what it is answered, a push and its answer, stamps, the
  Distro's registration and announces, Distro Sync, the alias and its
  relays, a device's own wake address (6.5), and LXMF's `/get` on RFed's
  link. It is a script for the checks, not an app's code, and it holds the
  forms an app must speak.
- **The app's side of backup (7.3) is not built.** The checks play it: the
  silent registration at the backup node, the hello with `since` when the
  home node is gone, and the hello that makes it silent again. Which node
  is the backup, and when the app gives a node up, is the app's to decide.
- **An item can reach a device more than once.** From its home node and its
  backup node (7.2), and after a hello with `since` (point 1 of stage 4). A
  device knows an item by its hash, and drops what it has had. An item no
  longer comes back from a peer after a node has let go of it: the node
  remembers its id for 180 days (point 108).
- **No stamp is asked until the operator sets a cost.** A node with nothing
  set says nil for the cost in its announce, and tells a VIP 0 in its
  hello's answer. An app stamps a post where it is told a number.
- **The same bytes handed in a second time are answered `[true]` and reach
  no one,** for 180 days after they first arrived at that node: a post
  under the same channel, a Distro Sync message, a message for a Distro. An
  app that means to say the same thing again makes a new post of it.
- **A post travels as far as its stamp is worth.** Every node checks a post
  at its own cost (9.3). A post stamped for the home node's cost alone
  stops at a neighbour that asks more, and a VIP's post with no stamp
  reaches only nodes that ask none. An app that wants a post to reach the
  devices of other nodes stamps it for the highest cost among them, which
  each node says in its announce.
- **A backup node is one round behind.** It has what the home node took up
  to their last round, 10 seconds earlier or more when rounds fail. What a
  device handed its home node in that gap is not at the backup node when the
  home node goes down (point 96).
- **A device's own Distro Sync message can come back to it** through its
  backup node or a peer: no node keeps the sender with a message (5.5).
- **Old apps reach only old-version nodes.** At `rfed.node` a node of this
  standard answers the two sync requests and the backup push, and nothing
  else of the old protocol.
- **A device that hosts its own wake address sets it to prove all** (6.5;
  section 10 of this report). The node sends a wake up to three times until
  one of its packets is proved. An app that leaves its wake address proving
  nothing gets every wake three times, about 25 and 60 seconds after the
  first, and the node logs each as not delivered. No app does this yet.
- **One wake can reach a device twice,** where its proof was lost on the
  way back (through a bridge: two pushes with one `id`). The wake names its
  item, and fetching for it a second time finds nothing new.

**When the last old-version node is gone.** Section 11 is one module,
`rfed/old.py`, its two lines in `rfed/node.py`, and one table of the store
(`given_ids`, with its index and the trigger that empties it) with the
store functions that read it: `give_id`, `named`, `offer_named`, and the
second half of `remembered_of`. Nothing else of the node knows of
old-version nodes.

**Between nodes, LXMF's own sync still runs beside node peer sync**, as
between any two LXMF propagation nodes, for what LXMF keeps. A message for a
Distro can so reach a node both ways. It has the same id either way, and is
stored once: the node remembers the id (point 97).

## 5. Calls into parts of RNS and LXMF that their documentation does not describe

Each is marked `UNDOCUMENTED` in the code, with its reason. Stage 1 has six,
stage 2 adds six, and stages 3 and 4 add none. Stage 4 adds no call into RNS
or LXMF at all: backup and the tiers are the node's own store and settings.
Stage 5 adds one, `Link.teardown_reason`, which only words a log line, and
uses four of the earlier ones in new places: the table names each place.
The three changes at `3af5bcd` add no call into RNS or LXMF, documented or
not: the remembered ids are the node's own store, and the other two are a
default and the data of a request the node already made.
The rebuild of node peer sync added none either. It follows a round's offer
on its way out with the two calls a push is followed with
(`RequestReceipt.resource` and `Resource.progress_callback`). The hand-over
as a Resource adds one, the constant `Resource.REJECTED`, which only words a
log line. A hand-over itself is made and taken with documented calls alone:
`RNS.Resource` with an open file, `callback` and `progress_callback`; a
link's `set_resource_strategy` with `ACCEPT_APP`, `set_resource_callback`
and `set_resource_concluded_callback`; `get_data_size` of a Resource that is
advertised; and `status` and `data` of one that has concluded, as RNS's
Filetransfer example reads them. The table names each place.
Hearing announces (`RNS.Transport.register_announce_handler` with
`aspect_filter` and `receive_path_responses`), a link out with
`Link.identify`, `RNS.Link` with its two callbacks, and `Link.request` with
its callbacks are documented calls.
Until the proof and the three tries (section 10 of this report) every call
`rfed/wakes.py` made was one RNS documents (`RNS.Transport.has_path` and
`request_path`, `RNS.Identity.recall`, `Identity.encrypt`,
`RNS.Identity.full_hash`, `RNS.Destination` and its static `hash`,
`RNS.Packet` and `Packet.send`). The proof and the three tries add three
that RNS does not document, the last three rows of the table. What else
they use is documented: the receipt `Packet.send` returns, its
`set_delivery_callback`, `set_timeout_callback`, `get_status` and
`get_rtt`; `RNS.Transport.register_announce_handler` with `aspect_filter`
and `receive_path_responses`, and `deregister_announce_handler`; and
`Reticulum.get_medium_path_timeout`.

| Call | Where | Why there is no documented way |
|---|---|---|
| `Link.link_id` (attribute) | `link.py`, `link_id()`, which `peers.py` and `old.py` use too | RNS hands a request handler the link's id and nothing else, and has no getter for a link's id. The node needs it to find the link a request came on. |
| `RNS.Resource(..., request_id=, is_response=)` (two arguments) | `link.py`, `Links.page`; `peers.py`, `send` | Section 3.5 wants a page sent as a Resource whatever its size, and its proof. RNS itself sends a small answer as a plain packet and reports no proof of it. With these two arguments the node's own Resource is the answer to the request, as RNS does for a large answer. Node peer sync sends the answer to `/node/offer` that names ids, and the answers at the old address, the same way: without compression, and so that the node learns whether its answer arrived (section 3, stage 5, point 7). |
| `RequestReceipt.packet_receipt` (attribute) | `link.py`, `Links._push`; `peers.py`, `Round.ask` | RNS 1.5.2 never reports "failed" for a request that left in one packet and is not answered. The packet's own receipt does time out, at Reticulum's request timeout, and setting its timeout callback is documented. This is how the node learns "no answer within Reticulum's own request timeout" (section 3.4), and how a round ends whose request is never answered (section 9.1). |
| `RequestReceipt.resource` (attribute) and `Resource.progress_callback()` (method) | `link.py`, `Links._push`; `peers.py`, `Round.ask` | For a push too large for a packet, and for a round's `/node/offer` that is. RNS documents no way to follow a request on its way out, and the 5-second rule needs to see that it keeps moving. In a round they only feed a log line. |
| `Link.rtt` (attribute) | `link.py`, `Links.fast` | The 5-second rule does not hold on a low data rate link (round trip over 1 second). RNS has no getter for a link's round trip. |
| `LXStamper.stamp_workblock`, `LXStamper.stamp_value` | `channels.py`, `stamp_value` | LXMF documents no stamper calls at all. The standard names these two (section 4.2). |
| `LXMRouter.lxmf_propagation` (method: extended in a subclass, and called) | `propagation.py`, `Router` and `Propagation._upload` | The one place every message passes on its way into LXMF's store. LXMF has no callback there, and no entry that takes a message which arrived on another link (point 2 of section 3 above). Since stage 5 the node also keeps the `stamp_value` LXMF hands it there: what the stamp of a message LXMF took in is worth (section 9.2). |
| `LXStamper.validate_pn_stamp` | `propagation.py`, `Propagation._upload`; `distros.py`, `Distros._sync`; `peers.py`, `Peers.take` | LXMF documents no stamper calls. The standard names this one (sections 5.5 and 9.3). Its third answer is what the stamp is worth, which section 9.2 has a node tell its peers; LXMF has no other call that says it. |
| `Link.teardown_reason` (attribute) | `peers.py`, `Round._down` | RNS has no getter for why a link closed. The node reads it only to say in its log whether a round's link timed out or the peer closed it. The round ends the same either way. |
| `Resource.REJECTED` (constant) | `peers.py`, `Offering._handed` | RNS documents `Resource.COMPLETE` and no other status. Reticulum sets this one when the other end does not accept a Resource, and RNS has no documented way to tell that from a Resource that broke on its way. The node reads it only to say in its log which of the two ended a hand-over. The round has failed either way, and what the hand-over held stays to offer. |
| `LXMRouter.message_get_request` (method) | `propagation.py`, `Propagation._lxmf_get` | LXMF's own handler for `/get`. There is no other way to give a device LXMF's `/get` on RFed's link without copying it. It also gives position 5 of the hello: the length of the list `/get` would give the caller. |
| `LXMRouter.client_propagation_messages_received` (attribute) | `propagation.py`, `Propagation._upload` | LXMF's own count of what clients uploaded, which its upload handler adds to. Kept right so that LXMF's statistics stay true. |
| `RNS.Transport.interfaces` (list), an interface's `OUT`, `online` and `mode`, and the arguments `packet_type`, `context_flag` and `attached_interface` of `RNS.Packet` | `distros.py`, `Distros.send_on` | Section 5.2 has the node send on an announce it did not sign. RNS documents one way to announce, `Destination.announce`, and it signs with the private key of an address the program answers at. The node holds no Distro's key. A plain announce packet is stopped inside RNS when the address is neither local nor known by a path; a packet with its interface named passes. So the node sends one on each interface RNS would announce a local address on. |
| `LXMRouter.propagation_destination` (attribute) | `propagation.py`, `Propagation.start` | Only to write the node's `lxmf.propagation` address in the log. |
| `PacketReceipt.timeout` (attribute) | `wakes.py`, `Wakes._send` | Section 6.3 takes T, the length of a wake's two waits, from the time Reticulum gives try 1 for its proof. RNS documents how to set that time (`set_timeout`) and has no getter for it. The node reads it once for each wake, from the receipt of try 1 (section 10, point 217). |
| `Reticulum.drop_path` (method) | `wakes.py`, `Wakes._unproved` | Section 6.3 has the node drop the path to a relay after a wake's first failure. RNS documents no call that drops a path. This is the one its own utility `rnpath -d` makes. In a program on a shared instance it drops the path at the shared instance and leaves the program's own table as it is (points 219 and 236). |
| `Transport.PATH_REQUEST_TIMEOUT` (constant) | `wakes.py`, `path_time` | Section 6.3 bounds the wait for a path by Reticulum's own time for a path request. RNS names that time nowhere a program can ask for it. With the documented `Reticulum.get_medium_path_timeout()` the node takes the larger of the two, as Reticulum's own path discovery does (point 220). |

Used as LXMF's own daemon (`lxmd`) uses them, though LXMF's documentation
describes none of a propagation node's calls: the arguments of
`LXMF.LXMRouter` that the `[propagation]` settings become,
`enable_propagation`, `announce_propagation_node`,
`get_propagation_node_app_data`, `set_message_storage_limit`, and the path
`LXMPeer.MESSAGE_GET_PATH`.

Used as RNS's own examples use them, though the reference does not list them:
`RNS.vendor.umsgpack`, `RNS.log` and its levels, `RNS.loglevel`,
`RNS.prettyhexrep`, a destination's `hash`, a resource's `status` with
`RNS.Resource.COMPLETE`, `RNS.Packet.PLAIN_MDU`, `RNS.Destination.expand_name`
and `RNS.Identity.load_public_key`.

How an RNS or LXMF update that changes one of these would show:

- `tests/stock.py` tries the first three with no RFed code in between: the
  link's id, a Resource as the answer to a request, and the packet receipt's
  timeout.
- The next three are tried through the node by `tests/run.py`: a post of
  1,000,000 bytes pushed live (the request's own Resource), every push and
  page (the link's round trip), and every stamp.
- Stage 2's six are tried through the node from both sides: by the scripted
  device on RFed's link, by a stock LXMF client and a stock LXMF propagation
  node at `lxmf.propagation`, and by a third Reticulum instance that hears
  the announces the node sends on.
- The three of the proof and the three tries are tried through the node by
  the `tries` and `shared` runs of `tests/run.py`, whose times are
  Reticulum's own, and
  `tests/stock.py` tries each with no RFed code in between: the time a
  receipt is given, the two calls on it, and a path that is dropped and
  asked afresh.
- For stage 5, `tests/stock.py` also tries what a round leans on: an answer
  of 3 MB sent as a Resource, an answer whose Resource fails on a link that
  stays up, and a link to a host that no longer answers, with the reason
  Reticulum gives. What a stamp is worth is tried through the node by the
  `forms`, `costs` and `old` runs, where a scripted peer is told each item's
  value and the stamps are made to be worth exactly so much.
- For the rebuild, `tests/stock.py` tried what a hand-over leaned on while
  it was the data of a request. What stays of that is what an offer leans
  on: requests of 100 kB and 3 MB arriving whole in one call of the handler;
  an answer that comes after Reticulum's request timeout, to a request of
  one Resource (the asking end has been told "failed", and is not handed it)
  and to one of two Resources (it is handed it); and a request of two
  Resources that is never answered (the asking end is told nothing).
- For the hand-over as a Resource, `tests/stock.py` tries a Resource that
  comes with no request: 0.1, 3, 30 and 100 MB arriving whole from an open
  file; what the accepting end is asked and handed; one the other end does
  not accept, one it says nothing to, and one whose link closes in the
  middle, each with what the sender is told; and the sender told complete
  though the receiving program's callback takes 15 seconds (section 6, point
  185).

In the checks, the scripted device makes and weighs its stamps with the same
LXStamper calls, and `tests/peer.py` reads three attributes of LXMF's router
and peer records (`peers`, a peer's `outgoing`, `propagation_entries`) to see
what LXMF has done. For section 6 the scripted device and the stand-in bridge
read `Packet.raw`, for the size of a packet as it travelled. The wake checks
also wait on one line of Reticulum's own log, "Destination ... is now ...
hops away", which it writes at log level 7: that is how a check knows the
node has a path before it expects a wake to leave.

For stage 5 the checks use four more things RNS does not document for a
program's use. The scripted peer sends one announce with `path_response`
set, the flag Reticulum's own transport sets when it answers a path request:
there is no other way to send a node such an announce for an address it has
not asked for. `tests/stock.py` reads `Resource.total_segments` and
`Link.teardown_reason`. The rig also reads the store of a stopped node with
SQLite, and for the old-version node it starts the program RFed-rust built.
Everything else the checks do is a documented call.

The checks for the three changes at `3af5bcd` use nothing further. One more
check of the `forms` run has a scripted peer send an announce with
`path_response` set, in place of waiting for Reticulum's answer to a path
request (section 3, "The changes at `3af5bcd`", point 3).

The checks of the rebuild use nothing further of RNS or LXMF. Two things of
the rig's own are new. The bytes between two nodes are counted by a relay
the rig puts between them (`Tap` in `tests/device.py`), a plain TCP relay on
127.0.0.1 that reads no call of RNS. And for one check the rig starts the
node with its hour made 15 seconds long: it sets `rfed.peers.HOUR` in the
program's memory as it starts it, and changes no file of the program
(section 3, stage 5, point 6). `tests/stock.py` follows its large requests
with `RequestReceipt.resource`, `Resource.progress_callback` and
`Resource.total_segments`, as before.

The checks of the hand-over as a Resource use three more things RNS does
not document for a program's use. The scripted peer and `tests/stock.py`
read the statuses of a Resource other than `COMPLETE`, to say what a sender
was told: rejected, or failed. `tests/stock.py` reads `i` of a Resource
that is advertised, which piece of how many it is. And `tests/run.py` reads
`Link.teardown_reason`, to see that it was the node that closed a link.
Three things of the rig's own are new as well. Its relay between two nodes
can stop passing bytes at a byte a check names, in both directions and
without a word to either node. `tests/harness.py` reads a program's memory
with macOS's `vmmap`. And the rig's waits on a node's log now look at each
line once: before, a wait read every line again at each new one, which
held a node up while it wrote thousands of lines (found when taking in
10,000 posts measured 4.3 seconds where it takes 1.7).

The checks of the two Rust push bridges (`tests/bridges.py`, section 8) add
no call to the node: no line of `rfed/` changed for them. In the rig they
use four constants RNS does not list for a program's use, in one function
(`announces_in` in `tests/device.py`, marked): `RNS.Packet.ANNOUNCE`,
`RNS.Packet.PATH_RESPONSE`, `RNS.Identity.NAME_HASH_LENGTH` and
`RNS.Identity.SIGLENGTH`. That function reads announces out of the bytes
the rig's relay saw pass, laid out as Reticulum's manual has a packet
("Wire Format"). RNS hands a program an announce it has taken in and never
one that only passed by, and one check needs what a bridge sent toward a
node that was not to hear it. What stock RNS itself took in of a bridge's
announce is read with documented calls (`RNS.Identity.recall_app_data` and
`RNS.Identity.current_ratchet_id`). Of the rig's own: it starts the two
Rust bridges, the programs `RFed-rust` builds, each with settings and a key
made for the run; it reads a bridge's token file with SQLite, and for the
year it sets a token's time back in that file while the bridge is stopped;
and it reads the file a bridge writes its pushes to.

The old forms the rig speaks there are not RFed-python's: the unsigned maps
and the old wake at the bridges' old addresses, and the old node's signed
`/rfed/notify/register`. They were read from the two bridges and from the
old-version node, for how they look on the wire, and the rig's Python was
written from that. Nothing was copied or translated.

## 6. Where the standard could not be met as written, or had to be read one way

Points 1 to 22 are stage 1's, 23 to 48 stage 2's, 49 to 62 stage 3's, 63 to
79 stage 4's, and 80 to 105 stage 5's as it was first built. Points 106 to
146 are of the changes at `3af5bcd`. Points 147 to 171 are of node peer
sync as rebuilt, read against sections 9 to 11 at `82e83f6`: they are at the
end, and they say which of the earlier points the rebuild replaced. The
standard has taken many points in, so they are its text now and no longer
readings. Each of those is marked below.

- At `35a20f5`, of stage 1's: 1, 7, 8, 10, 12, 16, 17, and 19 (left as it
  is).
- At `66d7a78`, of stage 2's: 25, 26, 27, 29, 31, 33, 34, the two cases
  under 37, 39, 40, 42, 43, 45, and 38 (left as it is). The same commit wrote
  the rule for a link that a new hello replaces (3.2, step 2) before stage 3
  was built; stage 3 builds it as written.
- At `fdc3562`, of stage 3's: 49 to 56, each as it is built. Points 57 to 62
  were for the standard to know.
- At `05d6f42`: the answer to the question stage 3 left for stage 4. A silent
  registration takes every request an active one takes (7.1).
- At `1265373`, of stage 4's: 65 is said and not changed. No node keeps the
  sender with a message, so a device's backup node can hand it its own
  Distro Sync message (the new last paragraph of 5.5, and 7.2). 74 is left
  as built. The other points of stage 4 stand as readings.

### Could not be met as written on stock RNS

1. **Section 3.1, rule 4: "A node handles the packets of one link in the
   order they arrive."** RNS takes a link's packets in order, and it takes in
   an identify at once, so an identify always comes before the request sent
   behind it (checked on 20 links, and on 30 by `tests/stock.py`). But RNS
   hands each request to a thread of its own. Two requests that a device
   sends back to back can therefore be worked on in either order. The node
   handles each request as one transaction, so they never mix, but it cannot
   promise their order. *(The standard now says this.)*

### Met, but only with a call RNS or LXMF does not document

2. **Section 3.4, "no answer within Reticulum's own request timeout"**, and
   **section 3.5, "sent as a Reticulum Resource whatever its size"**. Both
   are met and checked. Each needs one of the calls of section 5 above.
23. **Section 8, `/propagation/upload` and `/propagation/get` "by calling
    LXMF's code"**, and acting on what LXMF takes in. Met and checked. LXMF
    has no documented entry for any of it (point 2 of section 3 above).
24. **Section 5.2, sending a Distro's announce on.** Met and checked with a
    third instance. Reticulum documents no way to send an announce the
    program did not sign (section 5 above).
80. **Section 9.2, the value in the offer, and section 9.3, the stamp
    checked at the node that takes an item in.** Met and checked. What a
    propagation stamp is worth is said only by
    `LXStamper.validate_pn_stamp`, and for a message LXMF itself took in by
    the `stamp_value` LXMF hands its own `lxmf_propagation` (section 5
    above).
81. **Section 9.1, a round with a peer that never answers, and section 9.2,
    an answer of any size.** Met and checked. A round whose request is never
    answered ends by the packet receipt's timeout, and an answer goes as the
    node's own Resource: the same two calls as point 2. No timer of the
    node's ends a round (section 3, stage 5, point 5).
217. **Section 6.3, T, the path that is dropped, and the time for a path
    request.** Met and checked. Each needs a part of RNS that its
    documentation does not describe: the receipt's attribute `timeout`,
    `Reticulum.drop_path`, and the constant
    `Transport.PATH_REQUEST_TIMEOUT` (section 5 above). The points
    themselves are 217, 219 and 220, in section 10 of this report.

### Read one way: stage 1

3. **A device request whose stage is not built yet** was refused `[false,
   "failed"]` after the hello. *(This ended with stage 3: all 15 device
   requests of section 3.3 are served now, and the node does not start
   unless each of them is.)* A path the standard does not have gets no answer
   at all: that is how Reticulum treats a path nobody serves.
4. **The order of refusals** when more than one applies. `no_identity` comes
   first, then `no_hello` (also when the data is wrong), then for
   `/channel/publish`: `invalid`, `too_large`, `stamp_invalid`, `is_distro`,
   and last `failed`. For `/channel/subscribe`: `invalid`, `not_allowed`,
   `is_distro`. For `/hello`: `invalid`, `is_distro`, `no_backup`.
5. **A stamp that is neither nil nor 32 bytes** is `invalid`, not
   `stamp_invalid`: the data is not what the standard describes.
6. **An empty post** (0 bytes) is accepted.
7. **A post the node already holds, handed in again.** Its stamp must still
   pass for the caller. The node then answers `[true]` and keeps the stamp it
   stored first. *(The standard now says this.)*
8. **What the 1,048,511 bytes of a page count.** Each item is counted as it
   is packed. An item that does not fit ends the page, and one larger than a
   page goes alone. *(The standard now says this.)*
9. **A pull that comes while an earlier page is still unproven** hands over
   the items after that page, not the same ones again. `more` counts what
   neither page took. Reticulum sends one Resource at a time on a link, so
   the pages still arrive in order.
10. **The store and the queue do not cut each other short.** When the store
    lets go of an item that still waits for a device, the queue entry keeps
    its bytes, outside `limit_mb`. *(The standard now says this.)*
11. **`limit_mb`** counts megabytes of 1,000,000 bytes, as LXMF counts its
    own limit, and it counts the bytes of the stored items, not the size of
    the database file. `failed` is given only for an item larger than all the
    storage. Any other item makes room by dropping the oldest.
12. **"After the device's last hello" is taken literally**, also while the
    device holds its link. *(The standard now says this.)* A subscription or
    registration made after the lifetime has passed without a new hello is
    answered `[true]` and ends at the node's next request.
13. **What has expired is forgotten when the next request arrives**, since
    the node runs no timer for it. A node that gets no request keeps expired
    things on disk until one comes. Nothing expired is ever handed over.
14. **A push that is on its way** is not counted in the hello's list 4 and
    cannot be pulled, until it is confirmed or not. The queue's limits count
    what waits, not what is on its way. The one push this does not hold for
    is the standard's own case now (3.2, step 2): a push still unconfirmed on
    a link that the same device's new hello replaces counts as waiting, and
    that hello's answer counts it.
15. **The device's `[true]` counts whenever it comes.** If it arrives after
    the node gave the push up (the timeout passed, or the link closed first)
    the item is taken off the queue again. Only `[true]` itself counts: an
    answer of `[1]` does not.
16. **Live deliveries of two items can reach a device in either order.**
    *(The standard now says this.)*
17. **A link's caller is the first identity proven on it.** A second identify
    on the same link changes nothing. RNS 1.5.2 does the same: it keeps the
    first identity proven on a link and ignores a later identify
    (`RNS/Link.py`, line 986). *(Corrected: this point said that RNS would
    accept a second one. The standard now has the rule.)*
18. **`/forget` with data other than nil** is `invalid`.
19. **No limit is set on the size of a request.** A post of more than
    1,000,000 bytes is received whole and then refused `too_large`. *(The
    standard leaves this as it is.)*
20. **The settings file.** The standard names the settings but not the file.
    The file is called `config` and has the form of Reticulum's own config,
    with the section names of today's node: `[node]`, `[storage]`,
    `[peering]`, `[policy.default]`, `[policy.vip]`, `[vip]`, and now
    `[propagation]` (point 31). A name the standard does not have stops the
    node at its start. The announce interval and `limit_mb` may be fractions
    (the checks use them).
21. **The node closes its devices' links when it is stopped**, so that no
    device waits for a node that is gone.
22. **The order inside the hello's lists** is not said. Lists 1 and 2 are in
    the order of their hashes, list 4 has the oldest waiting item first.

### Read one way: section 8

25. **`/propagation/get` answers as LXMF does, so its answer is not an array
    that starts with a bool.** It is LXMF's own: a list of ids, a list of
    messages, or one of LXMF's error numbers. A device tells RFed's refusals
    from it by their form, `[false, reason]`. RFed's own come first:
    `no_identity`, `no_hello`, then `invalid` for data LXMF's `/get` could
    not read (LXMF itself would leave such a caller without an answer, and
    rule 2 of section 3.1 forbids that), and `failed` if LXMF gives no
    answer. LXMF's error numbers come only from a node that keeps an allowed
    list of clients, which this build has no setting for, so none of them
    was seen. *(The standard now says this.)*
26. **`too_large`** is measured as LXMF's announce says it: the message with
    its stamp, against the limit for one message in the node's
    `lxmf.propagation` announce (kilobytes of 1000 bytes). LXMF itself
    refuses a client's upload only above its limit for a whole transfer, so
    RFed's link is the stricter of the two for a message between those two
    limits. `/distro/sync` has the same limit, measured without the mark. *(The standard now says this.)*
27. **`/propagation/upload` is answered `[true]` whenever LXMF was handed the
    message**, as LXMF proves a client's upload: also for a message LXMF
    already holds, and also if LXMF then fails to write it (LXMF tells its
    caller nothing). `failed` is given only where RFed's own store cannot
    take a message for a Distro (it is larger than all the storage). When
    such a message comes in at `lxmf.propagation` instead, from a client or
    in a peer's sync, LXMF has no way to refuse it, and its sender holds
    Reticulum's proof of the transfer before the node looks at it. There the
    node drops the message, says so in its log, and lets LXMF go on with the
    rest of the transfer, as LXMF does when it cannot write a message
    (checked). It needs a storage limit smaller than one message. *(The standard now says this.)*
28. **The order of refusals.** `/propagation/upload`: `invalid`, `too_large`,
    `stamp_invalid`. Bytes too few to be a message and a stamp are
    `stamp_invalid`, as LXMF's stamper sees them. A timebase that is not a
    float is `invalid`. More than one message in the upload value is
    `invalid` (the standard says one).
29. **RFed acts on a message once, when LXMF first stores it** (the
    standard's words for the wake). The push of case 2 is tied to the same
    moment: a message LXMF already holds is not pushed again. *(The standard now says this.)*
30. **LXMF announces `lxmf.propagation` by itself.** It does so 20 seconds
    after its propagation node goes on, also when `announce_at_start` is no,
    and 20 seconds after each time the node asks it to, which is each time
    the node announces itself. The delay is LXMF's.
31. **LXMF's settings** (section 10 says they stay LXMF's) are read from a
    section `[propagation]`, each under the name LXMF's own daemon reads it
    by, and handed to LXMF unchanged: the two size limits, the stamp cost and
    its flexibility, the peering costs, autopeering, the static peers, and
    the store's size. One that is left out is left to LXMF, but for the
    store's size, where the node takes lxmd's 500 MB (LXMF's router by itself
    sets none). LXMF's settings for an allowed list, for remote control and
    for prioritised addresses are not read. *(The standard now says this.)*
32. **What LXMF's `/get` lists for a caller is what position 5 of the hello
    counts.** Both ask LXMF the same way, so they agree.
33. **A message LXMF stored for an address before that address became a
    Distro Address here stays in LXMF's store.** RFed takes only what
    arrives while the address is registered. An LXMF client that holds the
    Distro's identity can fetch it at `lxmf.propagation`. *(The standard now says this.)*
34. **A message RFed took is wanted again from each LXMF peer that offers
    it**, since LXMF answers an offer from its own store, and the message is
    not there. RFed then finds it in its own store and hands it on to no one
    again. After RFed's 30 days it is taken as new if a peer still offers it;
    LXMF's own messages live 30 days as well, so that needs two nodes whose
    clocks for the message started apart. *(The standard now says this.)*
35. **A push of an LXMF message is tracked in memory only.** If the node is
    killed while it is on its way, the node comes to no wake for it at the
    next start. Nothing is lost: LXMF holds the message and the next hello's
    position 5 counts it. For a post or a Distro message the push is written
    down, because there the queue is RFed's. Since stage 3 the node wakes no
    one at its start for any kind of item (point 55).
36. **What LXMF's `/get` handler reads is not guarded by LXMF** against a
    message arriving at the same moment. On RFed's link the node guards it
    with a lock of its own. At `lxmf.propagation` it is LXMF's as it is.

### Read one way: section 5

37. **The order of refusals.** `/distro/register`: `invalid`, then
    `bad_signature`. `/distro/announce`: `invalid`, `not_registered`,
    `bad_signature`, as the standard orders the last two. `/distro/sync`:
    `invalid`, `too_large`, `not_registered`, `stamp_invalid`, and last
    `failed`. Before each: `no_identity`, `no_hello`.
    - A Distro key that is the caller's own key is `invalid`: a Distro's
      identity is never a device's.
    - An announce that is shorter than its layout, or longer than a
      Reticulum packet carries (464 bytes, `RNS.Packet.PLAIN_MDU`), is
      `invalid`. One whose name hash is not that of `lxmf.delivery` is
      `bad_signature`.

    *(The standard now says both of these: the caller's own key, and an
    announce of the wrong length, are `invalid`.)*
38. **A node's repeats come as a burst, and Reticulum holds bursts back.**
    Each time the node announces itself it sends every announce it keeps,
    one after the other. A neighbour's Reticulum 1.5.2 counts the announces
    arriving on an interface, over its last 48. When they come faster than
    3 a second (10 a second once the interface is two hours old), it holds
    back every announce of an address it does not know. It lets the held
    ones through one every 5 seconds, half a minute after the burst began at
    the earliest, and holds at most 256 for an interface. Announces of
    addresses it knows pass, and are then dropped as repeats. So the repeats
    are held back exactly where they matter, where the Distro has been
    forgotten: a forgotten Distro comes back half a minute or more after the
    repeat, and of more than 256 forgotten at one neighbour the rest wait
    for the next round. On an interface that has seen little else, two
    announces in a row are a burst already. This was seen in the checks: a
    node started again with three kept announces put the rig's interface
    into this state, and the rig then held back the node's own next
    announce, whose path it had just dropped. The node is built as the
    standard says. The standard may want the repeats spread over the
    announce interval. Two more things follow from sending them as the
    node's own announces: Reticulum does not slow them on the way out, so a
    node with a slow interface sends every kept announce over it at each
    round; and each repeat costs every neighbour a signature check before it
    is dropped. *(The standard names this now, and leaves it as it is.)*
39. **Reticulum takes an announce as new only when its time, kept in whole
    seconds, is later than the last one's.** Two announces of one Distro
    made within one second count as one, and the second is not taken in. A
    device that hands in two in one second gets `[true]` for both, and the
    network keeps the first. The same holds for the node's own announce: a
    node that is started again within the second of its last announce is
    heard at its next one. (The checks met this once in a full run, and now
    let that second pass.) *(The standard now says this.)*
40. **The node keeps the announce handed in last**, as the standard says,
    whatever the times inside the announces. A device that hands in an older
    announce than the one kept replaces it; Reticulum itself would not take
    the older one where it knows the newer. *(The standard now says this.)*
41. **The node answers no path request for a Distro Address.** It is no
    address of the node's, so Reticulum does not answer for it. A neighbour
    that runs Reticulum's transport answers from the announce it heard, as
    for any address.
42. **What is sent on is the announce's data in a new announce packet** that
    starts at the node. To the network the Distro Address is at the node,
    which is what section 5 needs: messages for it come to the node's
    `lxmf.propagation` by LXMF's own ways. The packet goes out on every
    interface that sends, but for access points, as Reticulum does for a
    local address. *(The standard now says this.)*
43. **"One year" is 365 days.** *(The standard now says this.)*
44. **A hash that is a channel here and then becomes a Distro Address.** A
    subscription made before stays, and its hello still lists it, but a post
    under that hash is refused `is_distro` from then on. List 4 counts by
    hash, so it would show both kinds under the one hash. Nobody can make
    this happen to another's Distro: registering takes the Distro's key.
45. **`/distro/pull` hands over messages for every Distro of the caller at
    once**, Distro Sync messages among them, each without the mark. A
    message and the same message with the mark are two items with two ids,
    as section 5.5 says, and each is fanned out. *(The standard now says this.)*
46. **A Distro Sync message is fanned out to the Distro's other devices
    here, not back to the caller.** A message for a Distro that a device
    uploads (`/propagation/upload`) is fanned out to all of them, the
    caller's own device included, as a post is.
47. **A registration made on a link is kept only for a device the node
    knows**: the statements that register and subscribe are guarded, so a
    request that races the end of its device's registration leaves nothing
    half made. This closed a gap of the same kind in stage 1's subscribing.
48. **A store made by another build stops the node at its start**, with a
    line that says so. The store carries its build's number, and stage 2
    changed its tables.

### Read one way: section 6

49. **The order of refusals.** `/notify/register`: `invalid`, then
    `not_allowed`, then `too_many`. `/notify/unregister` has `invalid` alone,
    and is answered `[true]` also at a node that takes no relays. Before
    each: `no_identity`, `no_hello`. Three things are `invalid` at
    `/notify/register`:
    - data that is not `[bin(64) alias public key, bin(16) bridge or nil]`;
    - an alias key that is the caller's own key. The standard says the alias
      is never the device's own identity, and names no reason for refusing
      one that is. The build gives `invalid`, as for a Distro key that is
      the caller's own;
    - 64 bytes that are no key. Reticulum takes any 64 bytes for a public
      key, and finds out only when it encrypts to them. So the node encrypts
      to the alias once as it takes the relay, and a wake never meets a key
      it cannot be encrypted to.

    *(The standard now names what is `invalid`, `not_allowed` and `too_many`
    here. It sets no order among them.)*
50. **One relay is a wake address with a bridge, or with none.** The same
    pair registered again is answered `[true]` and stays one relay, also
    when the device already has four. `/notify/unregister` for a pair the
    node does not keep is answered `[true]` and removes nothing. Relays under
    two aliases count together towards the four, as they do while a device
    replaces its alias. List 3 of the hello is in the order of the wake
    addresses, a relay with no bridge before one with a bridge. *(The
    standard now says how a relay registered twice, and one removed that is
    not there, are answered.)*
51. **The node does not look at a relay's far end when the relay is
    registered.** Any 16 bytes are taken for a bridge: a node need not have
    heard a bridge's announce when a device names it. A relay with no bridge
    is taken from any device: the node cannot see whether the device hosts
    its wake address. The node looks when a wake is due. With no path, or no
    key for the bridge, it asks and drops the wake, as the standard says
    *(since section 10 of this report the wake waits for the answer)*.
    Where the key it knows for the address does not make that address an
    `rfed.push` address, it sends nothing and says so in its log (checked
    with an address of another kind). Nothing tells the device that a relay
    leads nowhere: the relay stays, and no wake comes through it. *(The
    standard now says this.)*
52. **Which key a wake is encrypted to.** The standard says "as Reticulum
    encrypts a packet to a single destination". Reticulum encrypts such a
    packet to the ratchet of the address's last announce when that announce
    had one, and to the identity's own key when it had none. The build does
    this:
    - straight to the device, the wake is the packet and Reticulum encrypts
      it: to the ratchet, when the wake address was announced with one;
    - through a bridge, the wake is encrypted to the alias's own key and
      never to a ratchet, so that a device opens it with its alias alone.

    A device may have both relays under one alias. If the copy for a bridge
    were encrypted to the ratchet of an announced wake address, whatever
    opens the push would need that ratchet as well as the alias (tried in
    `tests/stock.py`: the alias alone does not open it). The standard may
    want to say that the copy for a bridge is encrypted to the alias's own
    key. *(The standard now says this.)*
53. **Each dropped wake asks the network once, and nothing spaces the
    asking.** Reticulum 1.5.2 sends every path request a program makes, out
    of every interface. So a relay that cannot be reached costs one path
    request for each item that would have woken through it: a hundred posts
    in a flagged channel, for a device whose bridge is away, are a hundred
    path requests. The standard says to ask and to drop, and sets no bound on
    the asking. For the standard to decide whether that is wanted where a
    node has a slow interface. *(The standard now says it as it is built:
    each dropped wake asks once, and nothing spaces the asking. Since
    section 10 of this report a wake is not dropped but waits; it still
    asks for itself, as it finds no path, and once more where its first
    try fails and no path is known when the wait before try 2 is over:
    point 221.)*
54. **A node that runs no transport has no paths after a restart.**
    Reticulum 1.5.2 loads its path table at its start only in an instance
    that runs transport (read in its code). So at a node that runs none, the
    first wake for each relay after a restart is dropped and asks for the
    path, and the next one goes out (checked; since section 10 of this
    report that first wake waits for the answer and goes too). This is
    what 6.3 says to do with no path. The standard may want to name it,
    since a device announces its wake address at most once a day (6.5):
    after a restart it is the node's path request that brings the path
    back, not the device's next announce. *(The standard now says this.)*
55. **A node that stops, or starts, wakes no one for what was on its way.**
    A node that is stopped closes its devices' links itself (point 21). A
    push still unconfirmed at that moment is "otherwise" in the table of 6.1,
    but the node sends no wake for it: the device sees its link close, and
    the wake would have to leave while Reticulum is being shut down. At its
    next start the node wakes no one either, after a stop or after a kill.
    What was on its way waits, and the device's next hello counts it. This
    widens point 35 from LXMF messages to every kind of item. What it costs:
    a device that slept behind a link that still looked open gets no wake for
    those items, and finds them at its next start or its next wake. For the
    standard to decide. (Checked for the stop and for the start after it.)
    *(The standard now says it as it is built.)*
56. **The bounds of section 5.5, as built.**
    - "Messages of this Distro waiting" counts the device's queue entries
      under the Distro: messages for the Distro and Distro Sync messages
      together, the new one included. A push on its way is not counted
      (point 14).
    - From the 64th on, each further Distro Sync message wakes: the 64th,
      the 65th and so on, a wake for each, until the device has pulled.
    - "The node's queue" is the whole queue, of all devices and all kinds of
      item: three-quarters of 4096 is 3072 entries. From there on each
      Distro Sync message wakes every device of the Distro it is queued for,
      also a device with one message waiting.

    Both bounds are checked from one below them. The standard may want one
    wake at a bound and none beyond it; as written it is a wake for each
    message. *(The standard now says it as it is built: each further message
    brings a wake.)*
57. **One wake for each item, to every relay.** A hundred posts in a channel
    a device has flagged are a hundred wakes, and through a bridge a hundred
    pushes. `id` is made from the message, so a bridge's collapse id folds
    together only the pushes of the home node and the backup node for one
    message, as 6.4 says. This is the standard as written. For the standard
    to know.
58. **The relays and the wake flag are read at the moment an item is not
    given live**: when it is queued for a device that holds no link, or when
    its push is not confirmed. A subscription that has ended, or lost its
    flag, while a push was on its way brings no wake for that post.
59. **A wake leaves once its transaction is on disk, from one thread, in the
    order the wakes came due.** No request waits for a wake to be encrypted
    or sent. What is due is held in memory only, so a node killed at that
    moment sends no wake for it: "never kept" is taken to cover this.
60. **The stand-in bridge** (`tests/bridge.py`, for the checks only).
    Section 6.4 names one refusal, `no_identity`. The stand-in refuses data
    of the wrong form with `[false, "invalid"]` as well, since a request must
    be answered something. It keeps no time for a token: a token's year, and
    a token that Apple or Google reports dead, are not in it. A real bridge
    has to settle both.
61. **LXMF 1.1.1 loses a message whose stamp is worth 0 at its next start.**
    It names the file of such a message without the worth, and at its start
    it indexes only the files whose names carry one. A stamp worth 0 is taken
    only by a node whose LXMF flexibility is as large as its cost; with
    LXMF's defaults (16 and 3) nothing under 13 is taken. The nodes of two
    check runs are set that way to save the work of stamping, and the checks
    there make their stamps worth 1 or more. Nothing in RFed leans on it. For
    the standard to know.
62. **A wake address's announce can be held back at the node**, like any
    announce in a burst (point 38). Until it is let through the node has no
    path, and drops the wakes for that relay. Read in Reticulum's code and
    not tried: an announce of an address the node has itself asked the path
    of is not held, so the path request of a dropped wake brings the path in.
    The checks space their devices' announces 0.75 seconds apart.

### Read one way: sections 7 and 10

63. **"What arrived here for the device" is measured on the items alone.**
    At the hello that makes a registration active, the node takes the
    device's channels and Distros as they stand at that moment, and queues
    every post and Distro message of theirs that the store holds with an
    arrival time in the span. The node keeps no time for a subscription or a
    registration. So a device that subscribed, or registered under a Distro,
    after an item arrived is still queued the item when the span covers it
    (checked). A channel or a Distro the device adds only after that hello
    gets nothing of the span, until the device makes its registration silent
    and active again with a `since`.
64. **The node keeps no record of what a device has had.** A hello with
    `since` queues every item of the span that is not in the device's queue
    at that moment, also one the device was pushed, or pulled, before
    (checked). So an item can reach a device twice from one node, as it can
    from its home node and its backup node (7.2). The device knows an item
    by its hash (3.4). A registration can be made silent and active any
    number of times, and each activating hello queues by its own span.
65. **A device's own Distro Sync message comes back to it at a hello with
    `since`.** Section 5.5 hands a Distro Sync message to the Distro's other
    devices, not back to the caller. The store keeps no sender with an item,
    so a hello with `since` cannot leave the device's own Distro Sync
    messages out of the span: it queues them as it queues any message of the
    Distro (checked). Node peer sync will do the same, and 5.5 already says
    so for another node: it hands the message "to every device of the
    Distro", and an item carries no sender. The device knows its own message
    by its hash. For the standard to decide: say that a device may be handed
    its own Distro Sync message at a hello with `since`, or have a node keep
    the sender with a Distro Sync message that a device hands it. That would
    be one more thing kept with an item, and it would not cover what node
    peer sync brings.
66. **The span.** `since` is a whole number of seconds, 0 or more, or nil;
    anything else is `invalid`, as before. An item is in the span when its
    arrival time at this node is not earlier than the hello's time less
    `since`: the edge counts as inside. Checked with a clock, one second
    inside and one second outside. `since` = 0 queues nothing. A `since`
    longer than the store's 30 days queues what the store still holds. A
    hello that makes a registration active with `since` nil queues nothing:
    the registration is active from then on, and what arrived before stays
    in the store, where a later hello with `since` can still find it.
67. **A queue entry made by a hello with `since` counts its 7 days from that
    hello**, not from the item's arrival. It is a queue entry like any
    other, and the node keeps one time for an entry: when it was queued. So
    a post that arrived 11 days ago and is queued today can be pulled for 7
    days from today (checked). The item itself leaves the store 30 days
    after it arrived, and an entry that still waits then takes the item's
    bytes with it, as any waiting entry does.
68. **More items than the device's queue may hold.** The queue's limits
    apply as at any time: a queue keeps its newest entries. Of the span's
    items the newest are queued, in the order they arrived (checked for both
    tiers). Entries that waited before the hello are older in the queue than
    everything the hello queues, so where the queue overflows they go first
    (read in the code, not tried).
69. **A push on its way when a hello makes the registration silent.** If the
    device confirms it, it is delivered. If it does not, the entry joins the
    queue and stays there, as "what is queued stays", and the device is not
    woken for it though it has a relay. For an LXMF message the same: LXMF
    holds it, position 5 counts it, and no wake is sent. All checked.
70. **The state ends with the device's row.** The row ends when the device
    has nothing registered here and holds no link (7.1: "the registration
    lasts while the device holds its link there or has anything registered
    there"). Its next hello is a first hello: nothing says that it was
    silent, `since` is ignored, and nothing is registered that anything
    could be queued for (checked).
71. **A refused silent hello changes nothing.** At a node with `backup = no`
    a silent hello is refused `no_backup`, whatever its `since`. Where it is
    the link's first hello, the link has no hello yet: the next request is
    refused `no_hello`, and `/forget` is still answered `[true]`, so the app
    of 7.3 can give such a node up. Where the device said an active hello on
    the link before, the link stays its link, its registration stays active
    and it is served as before. All checked. Read in the code and not tried:
    a node whose `backup` is switched to no later keeps the silent
    registrations it has. They stay silent, their devices' silent hellos are
    refused from then on and renew nothing, and what those devices
    registered ends when its time is up, unless a device says an active
    hello there.
72. **Two hellos on one link.** The last hello decides, on one link as on
    two. Active then silent leaves the link the device's link and open, and
    nothing more is pushed on it. Silent then active makes the next item go
    out on it again, and with a `since` queues the span (checked). A hello
    on the link the device already holds replaces no link, so nothing that
    is on its way there is taken off it.
73. **A silent device's own post is not handed back to it.** Channel Fanout
    includes the poster's own device (4.3). Where that device's registration
    is silent it gets nothing, as any silent device (7.2): its post through
    its backup node is stored and is not queued for itself (checked). The
    channel's other subscribers there get it as any post.
74. **A setting left out of `[policy.vip]` has the VIP tier's own default,
    whatever `[policy.default]` says.** The table of section 10 gives each
    tier its own defaults: cost 16 and 8, flexibility 3 and 2, queue 256 and
    1024. So a node whose settings say only `[policy.default] stamp_cost = 0`
    and list a VIP device asks that device a stamp worth 6 or more, and asks
    every other device none (checked). An operator who lowers the default
    tier has to lower the VIP tier too, or the VIP devices are worse off
    than the rest. For the standard to decide: leave it so, or have a VIP
    setting that is left out follow the default tier's.
75. **`allow_subscription` and `allow_notify_registration` refuse the
    request and touch nothing that exists.** A subscription or a relay made
    while the device's tier allowed it stays until the device removes it or
    it expires, also after the settings have changed (checked, by starting a
    node again with other settings). Removing is always allowed.
76. **`[vip] subscribers`** is read as a list of Device Addresses, each 32
    hex digits in capitals or not, with commas between them. An empty value
    is no VIP device. Anything else stops the node at its start (checked for
    three wrong forms of the list). The node keeps no tier with a device: it asks the
    list each time, so a changed list holds for everything from the node's
    next start.
77. **Position 6** is the VIP tier's `stamp_cost` for a listed device, at
    every hello, silent or active: a uint, 0 when the VIP tier asks no
    stamp, and given also when it is the same as the announced cost. For
    every other device it is nil (checked, each).
78. **A VIP's post at another node.** The node stores a VIP's post with the
    stamp it came with and keeps nothing that says whose it was (checked in
    the store). Section 9.3 already has it stop at the nodes that ask more.
    What follows for stage 5: a node holds, and offers its peers, posts
    worth less than its own default tier asks, down to posts with no stamp
    where the VIP tier asks none. For the standard and stage 5 to know.
79. **The store's build number is 4.** Stage 4 changed its tables: a
    device's state, the hash kept with each item, the order of an item's
    columns and one more index. A store made by stage 3's build stops the
    node at its start (point 48). Nothing is converted, since no node of
    this code keeps a store that matters yet.

### Read one way: sections 9 and 11

*These are the readings of stage 5 as it was first built, with a round every
10 seconds between all nodes. Between nodes of this standard that round is
gone. The list after point 170 says which of these points the rebuild
replaced; the others stand, and everything said of old-version nodes
stands.*

82. **Which kind of node a listed address is.** Built as the brief reads it.
    `[peering] static_peers` is one list of addresses. Once the node's
    Reticulum knows the identity behind a listed address, the address is a
    peer of this standard when that identity makes it an `rfed.link`
    address, and an old-version node when it makes it an `rfed.node`
    address. Until then the node asks the network for its path and does
    nothing else with it. The kind is noted in the store when it is known.
    An address that is neither, a push bridge's for one, is no peer of
    either kind: each round with it ends at once with a line that says so,
    no link is opened to it, and the wait doubles as after any round that
    failed (the line, and that no link is opened, are checked).
    The node's own two addresses are never its peers, also when they are
    listed.
83. **Who is a peer, and when it counts as heard.**
    - A listed address is a peer from the node's start. A node whose
      version-3 announce is heard is a peer from that announce. Either way
      its first round is due at once.
    - "Heard", for the 14 days, is the peer's own announce or a round that
      worked. An announce that answers a path request makes no new peer and
      does not count as hearing one, as LXMF has it (checked, each).
    - An `rfed.link` announce that says another version makes no peer and
      counts for nothing. A listed peer that announces another version
      stays a peer, and the node writes a warning: its rounds will be
      refused or fail.
    - With `from_static_only`, a peer found earlier by its announce is
      dropped at the node's next start.
84. **The wait after a round.**
    - After a round that worked, the next one starts 10 seconds after that
      round ended.
    - After a round that failed or was refused: 20 seconds, then 40, up to
      3600. Every refusal counts, and so does no path, a link that closed,
      a request never answered, and an answer of the wrong form.
    - The peer's announce ends that wait, and the next round is due at
      once. Today's node waits 5 seconds more.
    - An announce that answers a path request ends it too. That is how a
      node that was started again, and holds no paths, is back with its
      peers within a second or two: its first round asks the network for
      the path, and the answer ends the wait (checked). With more than
      about ten peers not every such question is answered: point 115.
    - After a round that brought an item which did not pass, the wait runs
      its whole length whatever the peer announces. That holds for the one
      wait: when the next round fails for another reason, an announce ends
      the wait again.
    - An announce does not shorten the 10 seconds between rounds that work.
85. **The answering node closes the link when its answer does not arrive.**
    Reticulum tells the asking program nothing when an answer's Resource
    breaks off on a link that stays up: the request stays at "receiving"
    (tried with stock RNS alone). So the asking node's round could not end
    by itself. The node therefore closes the link when a Resource it sent
    as an answer does not arrive, and the closed link ends the asking
    node's round. Section 9 does not say this. For the standard to decide:
    say that the answering node closes the link then. A peer that keeps the
    link up after its answer failed would leave the other node's round
    open, and that node runs no further round with it while the link
    stands. *At `3af5bcd` the standard says it so (section 9.1).*
86. **A node that has just started** runs its first rounds only after its
    own first announce has left. A peer that does not list it knows it only
    from that announce. A peer that has not heard the node yet refuses it
    `not_a_peer`; the round counts as failed, and that peer's next announce
    ends the wait (checked between three nodes).
87. **The offer tells the oldest item first**, by arrival at this node. The
    asking node asks for what it wants in the order it was offered, and the
    answer holds the items in the order they were asked for. So items
    travel in the order they arrived, and what a limit leaves out is the
    newest. Today's node tells its items in no order.
88. **The list of ids sent with the offer.** The node sends it as 9.2 says:
    the ids of what it holds for its devices' channels and Distros. To an
    old-version node each id goes as that node knows it. No node reads the
    list, at either address (checked), and today's node does not read it
    either. It is a third of every round: 1.8 MB at 100,000 held items,
    every 10 seconds, with each peer (section 3, stage 5, points 3 and 9).
    For the standard to decide: keep it, or have a node send the empty
    list. *Decided at `3af5bcd`: the empty list. Built (point 113), so this
    point tells how the node was at stage 5.*
89. **What a node wants of an offer.** As 9.2 says, and:
    - an id offered twice in one offer is asked for once;
    - an id that an old-version node gave to an item the node holds counts
      as held, whoever offers it (since `3af5bcd`: to an item whose id the
      node remembers, points 110 and 112);
    - a silent registration counts like an active one, as the brief reads
      7.2 (checked in the `backup-sync` run);
    - the channels and Distros are taken as they stand when the offer is
      answered;
    - "holds" means in the store now, so an item that has expired here is
      wanted again (point 95). *That was stage 5. Since `3af5bcd` the node
      asks whether it remembers the id, and such an item is not wanted
      (point 108);*
    - the value is the one the peer says, and decides only what is asked
      for.
90. **The value in the offer** is what the item's stamp was worth when the
    item arrived here. It is kept with the item and not worked out again
    for each offer. It is 0 for an item with no stamp: a VIP's post where
    the VIP tier asks none, and anything taken from an old-version node.
    For a Distro Sync message it is what its stamp is worth over the mark
    and the message together. Every item is weighed again where it is taken
    in (9.3): a post offered as worth 9 whose stamp is worth 2 does not
    pass (checked).
91. **The two limits.**
    - They count the bytes of the answer as `/node/get` lays it out: each
      item with its 21 bytes of layout, its stamp and its mark. Today's
      node counts the items' own bytes alone.
    - A megabyte is 1,000,000 bytes, as LXMF counts its limits. Today's
      node counts 1,048,576. For the standard to decide which. *At
      `3af5bcd` it says 1,000,000, as built.*
    - An item that does not fit is left out, and the ones after it are
      still looked at (checked). Today's node stops at the first.
    - An item larger than one answer may carry is never handed over, in any
      round. With the defaults there is none: a post is at most 1,000,000
      bytes and an answer carries 100 MB. With a small
      `channel_transfer_limit_mb` there can be, and the node says in its
      log each time that it left the item out (checked).
    - When nothing fits, the answer is the empty byte string and the round
      works. The asking node asks again in its next round, 10 seconds
      later, and is answered the same until the hour turns.
92. **The hour of the hourly limit** is counted as today's node counts it
    (section 3, stage 5, point 4): a fixed hour from the node's start, one
    for all callers, kept in memory. Two things for the standard to know.
    Around the turn of an hour up to twice the limit can leave. And a
    caller at `rfed.node` needs no identity and draws on the same hour, so
    anyone who reaches the node can use up the hour for its peers. Today's
    node is the same in both.
93. **Two refusals that 9.2 does not name, and the empty answers.**
    `/node/get` with data that is no list of 16-byte ids is refused
    `[false, "invalid"]`. An error of the node's own is answered `[false,
    "failed"]` and logged. A node that stores nothing answers `/node/offer`
    with the empty list, and a `/node/get` with nothing to hand over is
    answered with the empty byte string. The asking node takes any refusal,
    and any answer of another form, as a round that failed.
94. **Taking items in (9.3), where the section is silent.**
    - A stamp is 32 bytes or there is none. An item with a stamp of another
      length does not pass.
    - The checks run in this order: the form (a Distro item begins with its
      Distro Address, or with the mark and then the address), the id (asked
      for in this round), the stamp.
    - Whether a hash is a Distro Address or a channel is decided by what is
      registered at this node when the answer arrives. When that changed
      between the asking and the storing, the item is neither stored nor
      counted as one that did not pass: the next round looks at it afresh.
    - An item that passes and that the node holds by then is not stored or
      fanned out a second time, and the round works. (Since `3af5bcd`: an
      item whose id the node remembers by then, point 110.)
    - An answer that ends in the middle of an item: the whole items before
      it are taken in, and the round counts as failed. It is not marked as
      a round with an item that did not pass.
    - An item larger than the node's whole storage ends the round as
      failed, with a line that says so.
    - An item's arrival time here is when this node took it in. Its 30 days
      count from then, and a hello's `since` is measured against it.
95. **An item that has expired at one node comes back from a peer, and is
    handed to the devices again.** Built and checked as the standard is
    written. A node drops an item 30 days after it arrived there, and then
    holds no item with that id. A peer that took the same item a few
    seconds later still holds it and offers it. The first node wants it
    again, takes it in as new, and hands it to its devices a second time
    (checked: three items made 30 days old at one node are fetched again at
    its next round and pushed to its device again). It then holds the
    younger copy, so 30 days later the other node fetches it back the same
    way. Not tried beyond the first return, but nothing in the standard
    ends it: between two nodes whose devices want an item, the item can go
    on returning every 30 days. For the standard to decide. Two ways out
    that were seen: a node remembers the ids it has dropped for a while, or
    an item carries the time it was first taken and every node counts the
    30 days from that. *Decided at `3af5bcd` by the first way out: a node
    remembers the id of what it has stored for 180 days. Built, and the
    return no longer happens (checked for the 30 days, for the storage
    limit, and for an old-version node's pair): points 108 to 112. What is
    told above is the node of stage 5.*
96. **Backup with node peer sync (section 7).** A backup node wants items
    for a silent registration as for an active one, and node peer sync
    brings them from the home node. It keeps them and does nothing more
    until the registration is made active (checked). Three things follow.
    - The backup node is one round behind: 10 seconds or more. What a
      device handed its home node after their last round is not at the
      backup node when the home node goes down.
    - A device's own Distro Sync message is among what the backup node hands
      it, as the standard now says (5.5).
    - A hello's `since` is measured against the arrival at the backup node,
      which is later than at the home node. So the span takes in a little
      more than the device missed, never less, and the device drops what it
      has had by its hash.
97. **LXMF's own sync runs beside node peer sync.** A message for a Distro
    can reach a node both ways. It has the same id either way, so whichever
    comes second finds it held (since `3af5bcd`: finds its id remembered,
    also after the message itself is gone). In every run of stage 5 LXMF's own peering
    is switched off (`autopeer = no`), so that each check shows node peer
    sync alone. The two at work together between the same nodes are not
    checked.
98. **Nothing an old-version node hands over is checked**, not even whether
    it was asked for. Section 11 says such an item has no stamp, and the
    operator's list is all that stands for an old-version node. So whatever
    a listed old-version node puts into its answer is stored, under the id
    this standard gives it, and fanned out: also an item for a channel or a
    Distro the node did not ask for. Today's node does the same. For the
    standard to decide: leave it, or have the node drop what it did not ask
    for in that round. *At `3af5bcd` it is left as built, and said in
    section 11. One thing is no longer stored: an item whose id the node
    remembers (point 112).*
99. **The old address's announce.** The node announces `rfed.node` with
    each of its own announces, and Reticulum answers a path request for it
    with the same app_data. It is today's form, five elements: `[name,
    channel stamp cost or nil, 2, LXMF stamp cost, LXMF limit in kB]`. The
    cost is nil where the node asks none. The last two are what the node's
    `lxmf.propagation` announce says.
100. **The old requests, where section 11 is silent.**
    - `/rfed/get` with data that is no list of ids, each an array of 16
      integers, is answered with the empty list, as an old-version node
      answers what it cannot read (checked).
    - An error of the node's own leaves an old request unanswered and is
      logged: the old requests have no refusal to answer with.
    - Both limits hold for `/rfed/get` as for `/node/get`, counted on its
      own layout.
    - A node that stores nothing answers `/rfed/offer` with the empty
      list.
    - At `rfed.node` nothing else is answered: any other request of the old
      protocol gets no answer (checked).
101. **A post born at an old-version node can reach another old-version
    node under two ids.** The id an old-version node gave stays with the
    node of this standard that took the post from it. That node names the
    post by the old id at `rfed.node`, and by this standard's id to its
    peers. The next node of this standard knows only this standard's id,
    and names the post so at its own `rfed.node` (checked). So an
    old-version node that syncs with both, or with the first old-version
    node and the second node of this standard, comes to hold the post twice,
    and hands it to its devices twice. Across one node of this standard the
    old id is kept, and that was seen with two real old-version nodes. For
    the standard to decide: leave it for the time the two kinds run side by
    side, or pass the old id on between nodes of this standard. *At
    `3af5bcd` it is left, and said in section 11.*
102. **A Distro Sync message through an old-version node.** An old-version
    node knows no mark, so the message leaves it as an ordinary message,
    under the plain message's id. A node of this standard that holds the
    Distro Sync message is offered it again under that other id. The id is
    kept beside the item, so it is not taken a second time (checked).
103. **A node of this standard listed by its `rfed.node` address** is
    synced with as an old-version node: no stamp travels, every item is
    worth 0 at the listing node, and a Distro Sync message arrives as an
    ordinary message (checked). The listing node writes a warning that
    names the address to list instead, and does not switch by itself. For
    the standard to decide: say that an operator lists a node of this
    standard by its link address, or have the listing node switch. *At
    `3af5bcd` it says that an operator lists it by its link address, and
    what happens otherwise, as built.*
104. **A real old-version node, for the standard to know.**
    - It hosts `rfed.link` too, and answers `/node/offer` there in the old
      form. A node of this standard that lists it by that address fails
      every round with it. It has to be listed by its `rfed.node` address.
    - It takes a node of this standard for a peer from that node's
      `rfed.node` announce alone, whatever the operator of either has
      listed, and asks it every 10 seconds. The node of this standard
      answers it, as section 11 says, and runs its own rounds only with the
      old-version nodes its settings list.
    - Its own announces did not end a wait in the rig: Python RNS held back
      its burst of sixteen at its start, and did not take its later ones in
      as new.
105. **The store's build number is 5.** Stage 5 added the peers, what a
    stamp is worth with each item, and the ids old-version nodes gave. A
    store made by stage 4's build stops the node at its start (point 48).
    Nothing is converted. *It is 6 now: point 116.*

### Read one way: the changes at `3af5bcd`

106. **A cost at or below the flexibility asks nothing, and is still
    announced.** A stamp passes when it is worth the cost less the
    flexibility, and a missing stamp is worth 0. So with `stamp_cost = 2`
    and the default flexibility of 3 a post with no stamp is taken, from a
    device and from a peer, while the announce says 2 and a VIP's hello
    says the VIP tier's number at position 6. Only a cost of 0 is told as
    nil in the two announces. Section 4.2 says "when the node asks the
    caller no cost, `stamp` may be `nil`", which reads as a cost of 0
    alone. With the defaults it cannot be told apart, since the default
    cost is 0. For the standard to say which it means: the formula, as
    built, or that a cost above 0 always needs a stamp. (Checked in the
    `defaults` run: with `stamp_cost = 2` and nothing else set, the node
    announces 2 and takes a post with no stamp.)
107. **A hand-in is checked first, and only then does the node ask whether
    it remembers the id.** The standard says a remembered post, or Distro
    Sync message, is answered `[true]`. The node keeps the order it had for
    an item it holds:
    - `/channel/publish`: the form, the size, the stamp at the caller's
      tier, whether the hash is a Distro Address registered here, and then
      the remembered id. So a remembered post that comes with a stamp worth
      too little is refused `stamp_invalid`, and one for a hash that has
      since become a Distro Address here `is_distro`.
    - `/distro/sync`: the form, the size, whether the caller is registered
      under the Distro, the stamp, and then the remembered id. So a
      remembered message from a device that is not registered under the
      Distro is refused `not_registered`.
    - `/propagation/upload` and LXMF's own sync: LXMF checks the size and
      the stamp before the node sees the message, as before.

    A device that hands in what it handed in before, as it was, is answered
    `[true]` in each (checked). For the standard to say, if it wants the
    order fixed.
108. **The 180 days.**
    - They count from the moment the item was stored here, the same moment
      its 30 days count from.
    - Nothing renews them: not a second hand-in, not an offer by a peer,
      not a hello, not a pull (checked for a hand-in: a post handed in
      again 30 days after it arrived, and again an hour short of the 180,
      is forgotten an hour past the 180 all the same).
    - Once the id is forgotten the item is new to the node. Handed in or
      offered again, it is stored, fanned out, and remembered for 180 days
      from then (checked each way in: a post from a device, a Distro Sync
      message from a device, an item from a peer).
    - So the same bytes posted to the same channel a second time within 180
      days reach no one, and the device is answered `[true]`. At stage 5
      that held for the 30 days.
    - An item can still come back after 180 days, where a peer holds it
      then. That needs a row of nodes of which each took it shortly before
      the one before let go of it: six or more, since each holds it for 30
      days. LXMF's own memory of the messages it has had is as long.
109. **What was never stored here is not remembered.** The node remembers
    an id when it stores the item, and at no other time. So these are
    wanted, or taken, as before:
    - an item offered while no device here was registered for its channel
      or Distro: it is wanted once a device registers (checked);
    - an item that did not pass (section 9.3): it is asked for again in the
      next round, and the round counts as failed each time;
    - an item larger than the node's whole storage: the same;
    - a post or message a device handed in that was refused.
110. **How a node works out what it wants.** Of what a peer offers, the
    node first passes over every entry that is not for a channel or Distro
    of its devices, or is worth too little, or was offered earlier in the
    same answer. It looks the ids that are left up in its store, 400 in one
    statement, among the remembered ids and among the ids old-version nodes
    gave, and asks for those it finds in neither. Between the asking and
    the answer the item may arrive another way. So the node asks once more
    whether it remembers the id, in the transaction that stores the item:
    it is then not stored or fanned out, and the round works. Section 9.3
    says "has come to hold meanwhile" there; the node asks whether it
    remembers the id. What it costs is in section 3 ("The changes at
    `3af5bcd`", point 1).
111. **The remembered ids take room outside `limit_mb`.** `limit_mb` bounds
    the posts and Distro messages. An id takes 67 bytes of the store's
    file, for 180 days, whatever became of its item. Nothing bounds their
    number but what arrives in 180 days: 12 MB at 1,000 items a day, 1.2 GB
    at 100,000. An id an old-version node gave takes its own room beside
    that. For the standard to know; section 10 says of `limit_mb` only what
    is kept for the queue outside it.
112. **The id an old-version node gave.**
    - It is remembered as long as the id of its item: the two are
      forgotten in the same moment, 180 days after the item arrived
      (checked). At stage 5 it went with the item.
    - It is recorded whenever an old-version node hands the node an item
      under an id of its own, also when the item is not stored because the
      node remembers its id: an item it holds that came another way, and
      an item it has let go of. Without that the node would fetch such an
      item again in every round, since the id it is offered under is none
      it knows (checked: offered under an id the node has never seen, the
      item is fetched once, not stored, and wanted in no later round).
    - A pair is not wanted when the node remembers its id either way: as
      an item's own id, or as one an old-version node gave.
    - At `rfed.node` the node names an item by the first id an old-version
      node gave it, whether or not the item came from that node. Section
      11 says "every other item it names there by its own id". So an item
      that came from a device or a peer, and that a listed old-version node
      later handed over under its own id, is named by that id from then
      on. It keeps that old-version node from being offered, under a second
      id, an item it has. For the standard to say.
    - "It stores whatever such a node hands it" (section 11) holds but for
      an item whose id the node remembers.
113. **Nothing is sent with an offer.** The data of the node's `/node/offer`
    and `/rfed/offer` is the empty list, one byte. Read at the scripted
    peer and at the stand-in for an old-version node, and run against the
    real old-version node, whose rounds work with it (section 3, "The
    changes at `3af5bcd`", point 2). What a caller sends with either
    request is still not read (checked with nil, a str, ids of the wrong
    length and 5000 ids).
114. **An item the store dropped to make room is remembered like one that
    ran out.** Handed in again it is answered `[true]`, and a peer that
    offers it is not asked for it; no device is pushed it or woken for it
    (checked in the `small` and `limits` runs). One thing follows that is
    not checked beyond that. A node whose storage is smaller than what its
    peers hold for its devices takes each item once and lets the oldest go.
    At stage 5 it would have asked for the dropped ones again in every
    round, and handed them to its devices again each time.
115. **Stock Reticulum drops part of a burst of path requests. For the
    standard to know.** A node that is started again with no paths asks
    for all its peers' paths in the same moment. The Reticulum instance
    that receives them takes more than 3 a second on a new interface for a
    burst, holds 8 of the later ones and drops the rest, and for 45 seconds
    drops a further one for an address whose request it dropped (section
    3, "The changes at `3af5bcd`", point 3). So with more than about ten
    peers a node is not back with all of them as soon as it is started:
    the rounds without an answer count as failed, and those peers' next
    rounds come 20 seconds later, or as much later as the wait that was
    running for them. Nothing is lost. Section 9.1 says a node "is back
    with the peer when the answer comes", which holds for each answer that
    comes. The node was not changed for it.
116. **The store's build number is 6.** The change is the table of
    remembered ids, and that the ids old-version nodes gave are forgotten
    with them and no longer with their items. A store made by stage 5's
    build stops the node at its start (point 48). Nothing is converted, so
    a node that moves to this build starts with an empty store and
    remembers nothing of what it had.

### The standard at `3af5bcd`, read against the node

The brief asked that sections 4.2, 5.3, 5.5, 8, 9, 10 and 11 be read, as
they stand at `3af5bcd`, against the node as it stands, and that every place
be listed where the node does something the text does not say, or the text
says something the node does not do. Points 106 to 116 are such places too
and are only named here. Nothing in `RFed-spec-next` was edited. Sections
5.3 and 8 are as the node does: nothing was found there.

*Sections 9 and 11 were read again at `82e83f6`, against the rebuilt node:
points 147 to 171. Of the points below, the rebuild changes 124 (point
155) and 129 to 131, 134 and 135 (the list after point 170).*

**Section 4.2, posting**

117. **The order of the refusals.** The node asks in this order: `invalid`,
    `too_large`, `stamp_invalid`, `is_distro`, then whether it remembers the
    post (`[true]`), then `failed`. The text gives no order. What follows
    for a remembered post is point 107. A stamp that is neither nil nor 32
    bytes is refused `invalid`, not `stamp_invalid`.
118. **"A missing one"** is refused `stamp_invalid` only where the tier's
    cost less its flexibility is above 0 (point 106).

**Section 5.5, Distro Sync**

119. **The order of the refusals:** `invalid` (no byte string, no mark in
    front, or shorter than the mark, an address and a stamp: 64 bytes),
    `too_large`, `not_registered`, `stamp_invalid`, then whether the node
    remembers the message (`[true]`), then `failed`. The text gives no
    order (point 107).
120. **What `too_large` measures.** The text says the message may not be
    larger than the node's LXMF limit. The node measures the message with
    its stamp, without the mark, which is what section 8 says of an upload.

**Section 9.1, peers and rounds**

121. **A node with `announce_at_start = no` starts its rounds at its
    start.** The text says a node starts its first rounds once its own
    first announce has left. Such a node's first announce leaves one
    interval later, and until then a peer that does not list it refuses it
    `not_a_peer`.
122. **A peer that announces another version.** A peer known by its
    announce alone: the announce is passed over, it does not count as
    hearing the peer and ends no wait, and the peer stays until its 14 days
    end. A listed peer: the node writes a warning, the announce counts like
    any other, and the rounds go on.
123. **A listed address that is neither kind of node's** (a push bridge's,
    for one): each round with it ends at once and counts as failed, no link
    is opened, and the wait doubles. The node's own two addresses, when
    listed, are passed over.
124. **What an announce does to a wait.** It ends a wait that is longer
    than 10 seconds and still running. It does not shorten the 10 seconds
    after a round that worked, where the text says "any announce of the
    peer ends a wait". And it puts the wait back to 10 seconds: a round
    that fails after it is followed by 20 seconds, not by twice the wait
    before.
125. **Peers kept over a restart, when the settings have changed.** An
    address taken off the list stays a peer for the rest of its 14 days
    when it is a node of this standard that was heard. An old-version
    node, an address whose kind was never learnt, and one never heard are
    dropped at the start. With `from_static_only` newly set, every peer
    that is not listed is dropped at the start.
126. **A round that runs when the node stops** is noted neither as worked
    nor as failed, and is due again at the next start. An error of the
    node's own in a round ends the round as failed.
127. **"Is back with the peer when the answer comes."** True of each answer
    that comes; stock Reticulum does not answer every one of a burst (point
    115).

**Section 9.2, the two requests**

128. **Two outcomes the text does not name.** An error of the node's own is
    answered `[false, "failed"]`. A request whose link closed while it was
    coming in is not answered.
129. **What the asking node does with an offer.** An id offered twice is
    asked for once. An answer to `/node/offer` that is not the list the
    text describes, or one to `/node/get` that is no `bin`, ends the round
    as failed.
130. **`/node/get`.** An id the node does not hold is left out, without a
    word. An id asked for twice is handed over once.
131. **What the two limits count.** Each item as the answer lays it out:
    the 21 bytes around it, its stamp and its mark. Not the header of the
    `bin`. They are counted when the answer is made, whether or not it
    arrives. An item larger than one answer may carry is never handed
    over, where the text says what does not fit "comes in a later round".
132. **The hour.** The text says when the first begins. The next begins
    with the first `/node/get` or `/rfed/get` that is asked 3600 seconds or
    more after the hour began, not at a fixed turn. It is kept in memory,
    so a node that is started again begins a new hour.

**Section 9.3, taking items in**

133. **No size is checked of what a peer hands over.** A post of more than
    1,000,000 bytes, or a Distro message over LXMF's limit, is taken in
    when its stamp passes. A node of this standard refuses both at its own
    requests (4.2, 5.5 and 8). But an old-version node sets a post no
    largest size, and what it hands over passes on to every node that asks
    no cost, which is the default now. Handed to a device, such an item
    goes in a pull page of its own.
134. **An item larger than the node's whole storage.** The round ends as
    failed, and the items behind it in that answer are not looked at. It
    was never stored, so it is not remembered, and it is asked for again in
    every round. It comes first each time, so what the peer offers behind
    it is never taken from that peer while the peer holds it. With the
    defaults no such item exists: the storage is 2000 MB.
135. **A hash that became a Distro Address registered here, or stopped
    being one, between the answer's arrival and the storing.** The item is
    not stored and not remembered, the round works, and the next round
    looks at it afresh.
136. **"Has come to hold meanwhile."** The node asks whether it remembers
    the id (point 110).

**Section 10, expiry, limits and settings**

137. **A cost at or below the flexibility** (point 106), and **the room the
    remembered ids take outside `limit_mb`** (point 111).
138. **What `limit_mb` counts:** the items' own bytes, without their stamps
    and marks, in megabytes of 1,000,000. The text says which megabyte
    only for the two limits of node peer sync.
139. **The settings file.** The text names `[vip]`, `[policy.vip]`,
    `[policy.default]` and `[propagation]`. The node reads the other
    settings from three more sections: `[node]` (`name`,
    `announce_interval_minutes`, `announce_at_start`, `backup`),
    `[storage]` (`limit_mb`, `channel_transfer_limit_mb`,
    `channel_sync_limit_mb`) and `[peering]` (`static_peers`,
    `from_static_only`). A name the standard does not have stops the node
    at its start, and so does a value that cannot be read or is out of
    bounds: a limit or an interval of 0 or less, a queue or a page below 1,
    a cost below 0, an address that is not 32 hex digits.
140. **`[propagation]`.** The node hands on twelve of the names LXMF's
    daemon reads: `propagation_message_max_accepted_size`,
    `propagation_sync_max_accepted_size`, `propagation_stamp_cost_target`,
    `propagation_stamp_cost_flexibility`, `peering_cost`,
    `remote_peering_cost_max`, `autopeer`, `autopeer_maxdepth`,
    `max_peers`, `static_peers`, `from_static_only` and
    `message_storage_limit`. Any other name there stops the node at its
    start.

**Section 11, old-version nodes**

141. **The announce of `rfed.node`.** The two LXMF values are never nil
    here: the node always runs LXMF's propagation node.
142. **`/rfed/get`.** The two limits count each item as the old layout has
    it, 36 bytes and the item, before the bytes are written as integers.
    On the link such an answer is up to twice as large. An item is handed
    over under whichever id it is asked for by: its own, or one an
    old-version node gave it.
143. **An old request the node cannot answer** for an error of its own is
    not answered, and neither is one whose link closed while it was coming
    in.
144. **Nothing an old-version node hands over is checked, also what could
    be without a stamp:** that an item under a Distro Address begins with
    that address (section 5.4 says every message of `/distro/pull` starts
    with it), and any size (133).
145. **"It stores whatever such a node hands it."** But for an item whose
    id it remembers (point 112), one whose hash changed kind meanwhile
    (135), and one larger than its whole storage (134). And **which id an
    item is named by at `rfed.node`:** the first an old-version node gave
    it, also for an item that did not come from such a node, where the
    text says "every other item it names there by its own id" (point 112).
146. **The announce of a listed `rfed.node` address** ends a wait as section
    9.1 says, whatever version it tells, and one that answers a path
    request does too.

### Node peer sync as LXMF syncs: sections 9 to 11 at `82e83f6`, read against the node

The brief asked for every place where the code and sections 9 to 11 differ,
for anything the code cannot do as written, and for what the text leaves
open, with the choice that was made. Where LXMF has an answer the node does
as stock LXMF 1.1.1 does, and the point says so. Nothing in `RFed-spec-next`
was edited. The points of stage 5's first build that this build replaced are
named at the end. These points were written for the build before the one
that stands, whose hand-over was the request `/node/items`. They are left
as they were written. Points 147 to 149, 154, 159, 160, 164, 166 and 171
are changed or gone since, and the part after this one says how.

**Could not be done as written on stock RNS**

147. **A round whose request is larger than about 1 MB, and is never
    answered, does not end.** Section 9.1 says "No timer of the node's own
    ends a round. Reticulum does: a link that closes, a request that fails,
    or one that is not answered within Reticulum's own time." Stock RNS
    1.5.2 sends a request of more than about a megabyte as several
    Resources, one after another, and for such a request it tells the
    asking end nothing when no answer comes, for as long as the link is up
    (tried with RNS alone in `tests/stock.py`, and seen between a node and
    a peer that says nothing: section 3, stage 5, point 3). The node's
    round then stays open and the node writes nothing. It runs one round at
    a time with a peer, so that peer is offered nothing more until the link
    closes or the node is started again.
    - Which requests: a `/node/items` of more than about 1 MB, and a
      `/node/offer` of more than about 26,000 entries.
    - When: a peer at fault that takes the request and does not answer; or
      an answer of one packet (`[true]`, `[true, []]`, a refusal) that is
      lost on the way, since Reticulum sends a packet once. A node of this
      standard always answers. An answer lost on the way, on a link that
      then stays up, was not seen in any run. An answer dropped at the
      asking end was seen once, for a small request (point 171); a request
      this large is noted long before its answer comes, and cannot be hit
      by that.
    - Not fixed, because each way out is a choice for the standard: a timer
      of the node's own, which 9.1 rules out; holding one hand-over to what
      Reticulum sends as one Resource, which turns point 148 into the rule
      for every large hand-over; or handing the items over as LXMF does, as
      a Resource on the link with no answer asked, whose outcome Reticulum
      reports to the sender by itself. With the last, the offering node
      would no longer be told `[false, "invalid"]`, which today changes
      nothing in what it crosses off (9.2: "on either answer the offering
      node crosses off what it sent"), and the peer's hold would still meet
      it at its next offer, as at an LXMF node.
148. **A hand-over under about 1 MB that the peer needs more than about 11
    seconds to check is a failed round, though the peer takes all of it
    in.** A request that left as one packet or one Resource is given up by
    Reticulum about 11 seconds after it was delivered, on a fast link, and
    an answer that comes later reaches no one. Checking is 0.15 to 0.25 ms
    for a post and 6.8 ms for a Distro message on the M5, so about 1,600
    Distro messages in one hand-over are the most that fit. Seen between
    two nodes with 1,800 Distro messages: the round failed, the peer took
    all of them in, and 20 seconds later the next round offered them again
    and the peer wanted none. Nothing was lost and nothing was handed over
    twice. What it costs is one failed round, its wait, and the items
    offered a second time, where 9.2 says a peer is offered an item once.
    A hand-over over about 1 MB has no such bound (point 147): its answer
    is taken whenever it comes.
149. **"A node whose answer to either request does not arrive closes the
    link" (9.1)** is built where the answer is a Resource: the answer to
    `/node/offer` that names ids, and the answers at the old address that
    do not fit a packet. `[true, []]`, `[true]` and every refusal leave as
    one packet, and Reticulum tells a program nothing about whether a
    packet of an answer arrived. So the answering node cannot know that
    such an answer was lost. The asking node's request is then ended by
    Reticulum's own time, unless it is one of point 147. Point 171 is a
    way such an answer is lost that was seen.

**Built as before, where the text says otherwise**

150. **The first wait after a failed round is 20 seconds, where 9.1 says
    10.** The node keeps a wait of 10 seconds for each peer and doubles it
    with each round that fails: 20, 40, up to 3600. A round that works, and
    an announce that ends a wait, put it back to 10. This is stage 5's wait
    (point 84), kept because the brief says the wait stays as built. Two
    sentences of 9.1 read otherwise: "10 seconds, and twice as long after
    each further round that fails", and "is back with the peer when the
    answer comes, or at the end of a wait of 10 seconds", which is 20 here.
    And since no wait after a failed round is 10 seconds, "ends a wait that
    is longer than 10 seconds" is every such wait. Section 11's rounds wait
    the same way. To have the text's 10, one line of the store changes
    (`round_over` in `rfed/store.py`); it was left.

**Read one way: section 9.1**

151. **The first offer of a round is made before the link is opened.** The
    text's round opens the link and then offers. The node works out the
    first offer first, so that no link is opened while the limits allow
    none of what is still to offer the peer, as 9.2 asks. An item larger
    than one hand-over may carry is crossed off at that moment, without a
    link.
152. **A listed address whose kind is not known yet is a peer from the
    node's start.** What the node stores meanwhile is noted as still to
    offer it. The notes are dropped when the address proves an old-version
    node's, and offered when it proves a node of this standard. The text
    says the node "does nothing else with the address" until then; no link
    is opened to it and nothing is sent.
153. **In a triangle, a node that has an item can be offered it again, in
    two ways.** 9.1 has an item still to offer to every peer but the one
    that handed it over, and crosses it off for a peer that offers it, or
    hands it over, while the node holds it. Take three nodes that list each
    other, A, B and C, and an item that starts at A and that B and C both
    take.
    - **B and C each offer it to the other.** Where one offer arrives
      before the other leaves, only one is made. Where the two cross on the
      way, both are made, and neither is asked for. So the brief's "offered
      by at most one of them to the other" holds only when the offers do
      not cross.
    - **B offers it back to A.** C's offer of the item can reach B while
      A's hand-over of it is still on its way to B. B has it from neither
      yet, so it asks C for it as well: a node wants what it does not
      remember. When C's hand-over arrives first, B stores the item from C,
      and by 9.1 it is then still to offer to A. A round of B's with A that
      begins before A's own hand-over has arrived offers it to A, which
      does not want it. Once A's hand-over has arrived, the item is crossed
      off for A. So the brief's "B does not offer A what A handed it" holds
      for what A has handed B by that moment, and an item can still come
      back to the node it started at, in an offer, once.

    Both were seen in the `costs` run, whose three nodes are on one
    machine: the two such items were offered between B and C 2 or 3 times
    in all, where 4 would be both crossing, and in about half the runs one
    of them came back to A (section 2 has the counts, under how the checks
    of sections 9 and 11 are made). Nothing is stored twice, nothing is handed to a device
    twice, and nothing is handed over that was not asked for. The cost is
    an entry of 39 bytes in an offer, and, for an item asked for from two
    peers, one hand-over that is not stored. Stock LXMF keeps the same
    notes, a message being unhandled for every peer but the one it came
    from, and so has both cases. The node was left as the text has it. For
    the standard to know: one sentence could have a node not note an item
    as still to offer to a peer it has itself asked for that item.
154. **A request that stands still is logged, and nothing else.** Every
    request of a round is watched as every transfer of the node is, by the
    5-second rule: when one moves again after more than
    5 seconds of silence on a fast link, the node writes an error line. It
    ends nothing. A peer that needs more than 5 seconds to check a large
    hand-over makes that line appear at the offering node, though nothing
    is at fault: seen once, 20.4 seconds, for 106,000 posts in one
    hand-over.
155. **Still as points 86, 115, 121 to 123 and 125 to 127 say:** a node
    that has just started, a node with `announce_at_start = no`, a peer
    that announces another version, a listed address that is neither kind
    of node's, the peers kept when the settings changed, a round that runs
    when the node stops, and the burst of path requests at a start. The
    burst now happens only for the peers the node has something to offer.
    Point 124 holds but for its second sentence: between nodes of this
    standard there is no wait after a round that worked.

**Read one way: section 9.2**

156. **"An item larger than one `/node/items` may carry is crossed off"**
    is built as: larger than the smaller of the two limits. An item larger
    than a whole hour's limit would never go either. With the defaults, 100
    and 1000 MB, it is the same thing.
157. **What a peer asked for and the limits then do not allow stays to
    offer, and is offered a second time.** An offer is made by what the
    hour has left at that moment, and the hand-over is counted when it is
    made. Between the two, a hand-over to another peer, or an answer at the
    old address, can use the hour up. What then does not fit is left out of
    the hand-over, is not crossed off, and is offered again once the hour
    is over. The text says a peer is offered an item once and is silent on
    this case.
158. **While the hour allows none of what is still to offer a peer,** the
    node runs no round with it until that hour is over, and says so in its
    log once. An item stored meanwhile that does fit what the hour has left
    is offered at once, alone, and the older ones wait on. The text has
    "the node runs no round with it" and does not speak of the newer item.
159. **`/node/items` whose data is no `bin`** is refused `invalid`, and the
    peer is not held off: nothing was handed over. LXMF does the same with
    an offer it cannot read. Data that ends in the middle of an item is
    answered `invalid` and the peer is held off, as 9.3 says.
160. **Answers of another form.** An answer to `/node/offer` that is
    neither `[true, [ids]]` nor a refusal, and one to `/node/items` that is
    neither `[true]` nor a refusal, end the round as failed. What was sent
    with that `/node/items` stays to offer. An id asked for twice in one
    answer is handed over once.
161. **The order of a hand-over** is the order in which the peer asked. The
    text gives the order of the offer only.
162. **Still as points 90, 128 and 132 say:** the value in an offer is what
    the stamp was worth when the item arrived; an error of the node's own
    is answered `failed`, and a request whose link closed while it came in
    is not answered; the hour is kept in memory.

**Read one way: section 9.3**

163. **What the node asked for on a link** stays asked for as long as that
    link is up, also once it has been handed over: handed over again, the
    item finds its id remembered and is not stored twice. It counts on no
    other link, also not on another link of the same peer that is open at
    the same time (checked).
164. **The hold stops the peer's two requests, and nothing else.** The
    node's own rounds toward a peer it holds off go on. LXMF does the same:
    it refuses the offers of a peer it has throttled and goes on syncing
    toward it.
165. **A node that is held off comes back after 20, 40, 80 and 160
    seconds.** Its rounds are refused `throttled`, each counts as failed,
    and the wait doubles; the peer's announce ends a wait, and that round
    is refused too. So what it has to offer that peer goes about 300
    seconds after the item that did not pass, not 180. LXMF's offering
    side, told it is throttled, waits the 180 seconds once. The text has a
    refused request as a failed round, so the node does that. For the
    standard to decide: leave it, or say that a node refused `throttled`
    waits 180 seconds.
166. **An item that is left out with no fault of the peer's is not offered
    again by that peer.** The answer is `[true]`, and the offering node
    crosses it off. So a post whose hash was a Distro Address at the node
    in that moment does not come from that peer once the registration has
    ended, and an item larger than the node's whole storage does not come
    once the storage is larger. It can still come from a peer that has not
    offered it. As the text has it; for the standard to know.
167. **No size is checked of what a peer hands over,** but for the node's
    whole storage (point 133 stands). **A stamp, the order of the checks,
    an item's time at the node:** as the first two bullets and the last of
    point 94 say, and as 9.3 says now.

**Read one way: section 11**

168. **An item larger than the node's whole storage, from an old-version
    node, still fails the round** (point 134). The code the two kinds of
    round share does not make it the same as between nodes of this
    standard: there the item is left out and the answer is `[true]`; here
    the round ends as failed, the items behind it in that answer are not
    taken, and it is asked for again in the next round. The brief allows
    it. With the defaults no such item exists. This is read in the code
    (`_got` in `rfed/old.py`); no check tries it.
169. **Everything else toward old-version nodes is as before:** points 98
    to 104, 112 and 141 to 146 stand. One thing is new there. An item taken
    from an old-version node is noted as still to offer to every peer of
    this standard, and an item taken from a peer shows in the answer to
    `/rfed/offer`; nothing is ever noted as to offer to an old-version
    node.
170. **The store's build number is 7.** The change is the table of what is
    still to offer each peer, and the `peers` table without its `failed`
    column. A store made by an earlier build stops the node at its start
    (point 48). Nothing is converted.

**Found in the last runs**

171. **An answer that is back within about a millisecond can be dropped by
    Reticulum at the asking end, and the round then fails though both
    nodes did everything right.** Stock RNS notes a request that fits one
    packet only after it has sent the packet, and it drops an answer that
    arrives before that (tried in `tests/stock.py`; section 3, stage 5,
    point 8). Until now only the rig's scripted peers had met this, which
    is why they wait 0.05 seconds before they answer. A real node answers
    as soon as it has taken the items in. Between nodes on one machine,
    whose link has a round trip of about a millisecond, its answer can be
    back first.
    - **Seen once,** in one of 24 runs of the `costs` triangle on
      2026-11-20, twelve of them made in a row to try its checks. A node
      handed two posts over in one packet. The peer took both in and
      answered `[true]`, and the offering node was never given the answer.
      Its round stood still, and the three items behind those two did not
      leave in the 5 seconds the check waited.
    - **What follows** is what 9.1 has for a request that is not answered:
      Reticulum's own time for the request ends the round after about 12
      seconds, it counts as failed, and the next round begins after its
      wait of 20 seconds and offers again what was not crossed off, of
      which the peer wants none of what it took. Nothing is lost and
      nothing is stored twice. The cost is about half a minute for the
      items behind. That run was stopped after its 5 seconds, so the rest
      was not watched there: it is the path the `forms` run checks with a
      peer that never answers.
    - **Which requests:** one that leaves as a single packet, answered
      before the asking program is back from sending it. How large a
      packet may be depends on the link: the TCP links of the rig agreed
      on 16 kB. A request that leaves as a Resource is noted before it is
      sent, and cannot be hit.
    - **Where:** nodes on one machine or one local network, when the
      asking node is busy with other work at that moment. Over a link
      whose round trip is tens of milliseconds the answer cannot be back
      in time.
    - **Not fixed.** The node has no way into `Link.request`, and holding
      an answer back for a moment would be a timer of the node's own.
      Handing items over as LXMF does, as a Resource with no answer asked
      (point 147), takes the answer to a hand-over away, and this case
      with it for `/node/items`. The answer to `/node/offer` that names
      ids already leaves as a Resource. `[true, []]` and the refusals
      would still be packets.
    - **In the checks,** the runs between real nodes are open to it. It
      shows as a check that waits for an item at another node's device
      and does not get it within 5 seconds.

**Points of stage 5's first build that this build replaced.** They tell
the 10-second round between nodes of this standard, which is gone:

- 83, its sentence "its first round is due at once": a peer's first round
  is due when something is to offer it.
- 84: the 10 seconds after a round that worked, and the wait that ran its
  whole length after an item that did not pass. Both now hold only toward
  old-version nodes, the second not at all.
- 87 and 129: who asks in which order. The offering node now tells the
  oldest first.
- 88 and 113: the list sent with an offer. `/node/offer` now carries the
  offer itself; the data of `/rfed/offer` is still the empty list.
- 91, 93, 130 and 131: `/node/get`, which is gone. The limits now count
  each item as `/node/items` lays it out.
- 94, from its third bullet to its sixth; 109, its second and third
  bullets; 134 and 135 between nodes of this standard: an item that does
  not pass, one whose hash changed its kind, an answer that ends in the
  middle of an item, and one larger than the whole storage. Each is now as
  9.3 says, and none is asked for again by the node in every round.
- 96, its first bullet: a backup node is no longer a round of 10 seconds
  behind. The home node's round with it begins when the item is stored.
- Section 3, stage 5 as first written: its points 3 and 9 (what a round
  costs when every round sends the whole list) are the "before" of point 4
  there now.

### The hand-over as a Resource: sections 9 to 11 at `6258c38`, read against the node

The brief for this stage: hand items to a peer as LXMF does, as a Reticulum
Resource with no answer asked, and take `/node/items` away (the standard's
section 9, revised at `6258c38`). It asked for nine groups of checks, for
five points to be settled by trying, and for every place where the code and
sections 9 to 11 differ or the text leaves something open. Where LXMF has an
answer the node does as stock LXMF 1.1.1 does, and the point says so.
Nothing in `RFed-spec-next` was edited. The points of the build before that
this one replaced are named at the end.

**Built first, and replaced.** The build before this one (`44eb7e7`) handed
the items a peer wanted over as the data of a request, `/node/items`, and
crossed them off on the peer's answer, `[true]` or `[false, "invalid"]`.
That request, its handler and its three answers are gone; the rest of node
peer sync, and everything toward old-version nodes, is as it was built.

**What is now true of the hand-over**

172. **The hand-over is one Reticulum Resource on the link of the offer,
    with no request and no answer.** When `/node/offer` is answered with
    ids, the offering node sends the items wanted as one Resource: the bytes
    `/node/items` carried without the msgpack around them, the items one
    after another in the order asked (`Offering._wanted` in
    `rfed/peers.py`). LXMF's `LXMPeer` hands its messages over the same way.
    Checked:
    - byte by byte, by a scripted peer that is handed a post, a Distro
      message and a Distro Sync message with their stamps and a post with
      none, and reads the data against the layout (`forms`);
    - between two real nodes with one item (the rounds of the `step`,
      `sync`, `costs` and `backup-sync` runs), with 2,000 posts in one
      hand-over of 2.1 MB, which Reticulum sent in three pieces, and with
      2,401 Distro messages in one of 0.67 MB, one piece (`handover`);
    - with the most one hand-over may carry (`tests/measure.py`): 103 posts
      of 990,000 bytes, 102 MB, went in one round of 1.0 second as a
      hand-over of 101 posts and one of 2.

    Each arrived whole, was stored once and was crossed off: the checks read
    the stores of the stopped nodes.
173. **What was handed over is crossed off when Reticulum reports the
    Resource complete** (`Offering._handed`), as `LXMPeer` marks its
    messages handled when its Resource concludes, and by nothing else. A
    Resource that does not complete, or that the peer does not accept, is a
    failed round: what it held stays to offer, and the wait is the one after
    any failed round. Reticulum reports each of these by itself, and the
    node sets no timer for any:

| What happens to the hand-over | What Reticulum reports, and when | Checked in |
|---|---|---|
| The peer does not accept it | Rejected, at once. The node says "the hand-over of 1 item(s) was not accepted by the peer". | `forms` |
| The peer says nothing to it: a scripted peer whose link accepts no Resource, which is Reticulum's own setting for a link | Reticulum advertises the Resource again, gives it up and reports it failed. The round counted as failed 5.1 seconds after the offer arrived for a hand-over of 0.1 MB, and 5.3 for one of 3.1 MB in three pieces, in the three runs. | `handover`, `forms` |
| The peer closes its link as the Resource begins to arrive | Failed, at once, and then the link closed. | `forms` |
| The line between the two nodes goes dead in the middle: the rig's relay passes nothing more when 1.52 MB of 2.1 MB have passed, and tells neither node | Reticulum gives the link up at both ends. The offering node's round counted as failed 15.0 seconds after the line died. The node offered said 12.3 seconds after it that the hand-over did not arrive whole, and took nothing of it, the piece that had arrived included. | `handover` |

    In each case the items were offered again after the wait of 20 seconds,
    or at the peer's announce where the check sent one, and were then handed
    over and stored once.
174. **A hand-over that the peer needs long to check is a round that works**
    (point 148, turned round). Reticulum proves a Resource to its sender
    before it hands it to the receiving program: with stock RNS alone the
    sender is told complete though the receiving program's callback takes 15
    seconds. Between two real nodes, 2,400 messages for one Distro and one
    for another went as 0.67 MB in one piece. The round worked as soon as
    the Resource had arrived, and every item was crossed off. The node
    offered then checked 2,401 propagation stamps for 16.2 to 16.6 seconds
    in the three runs, longer than the 11.3 seconds after which Reticulum
    gives a request up. The offering node began no other round with it
    meanwhile, and nothing was offered twice (`handover`).

    The same with more than a megabyte (`tests/measure.py --only late`):
    93,307 posts of 300 bytes, 30 MB as one hand-over, were still to offer
    when the offering node started. Its round worked 5.9 seconds after it
    began, and all 93,307 were crossed off. The node offered said 16.8
    seconds after that what it had taken in: all of them. Afterwards nothing
    was still to offer, the node offered held each post once, and neither
    node wrote anything of the 5-second rule.
175. **Which Resources the node accepts** (`Peers._accepts`). Reticulum asks
    the node about every Resource that comes with no request on a link at
    `rfed.link`. The node accepts one only on a link where it has answered a
    peer's offer with ids, while that caller is still a peer and is not held
    off. Not accepted, each tried with a post the node would take from a
    peer it had asked for it:
    - from a caller that has shown no identity;
    - from a caller that is no peer: a node whose announce has not been
      heard, and a device;
    - from a peer, on a link where its offer was answered `[true, []]`: the
      node asked for nothing there;
    - from a peer that is held off: on a new link, and on a link where the
      node had asked it for a post before the hold began.

    In each case the sender was told at once that its Resource was rejected,
    nothing was stored or fanned out, and nobody was held off for it: the
    peer's next offer was answered as before (`forms`). One branch is
    checked on the node's own code alone (`pieces`): a caller that has been
    forgotten as a peer while its link is still up. Its 14 days cannot be
    waited for with a link open.
176. **An item that does not pass** (`Peers.take_in`). The node keeps the
    others of the hand-over, closes the link, and holds the peer off for 180
    seconds, as LXMF tears the link down and throttles the peer. Eleven ways
    a scripted peer can make one, each with a scripted peer of its own
    (`forms`): a post that was not asked for; a Distro message that was not
    asked for; a post whose stamp is worth less than the node asks; a stamp
    of 31 bytes; a post under another channel's hash; a Distro message that
    does not begin with its address; a Distro message with no stamp; a
    Distro Sync message whose stamp does not cover the mark; a post the node
    asked for on another link of the same peer; data that ends in the middle
    of an item; and a post with msgpack around it, as `/node/items` carried
    one. In each:
    - Reticulum had told the peer that its Resource was complete before the
      node looked inside;
    - the posts that pass were stored and pushed, and the other was stored
      under no id;
    - the node closed the link: the peer saw it closed by the other end;
    - the peer's offer on a new link was refused `[false, "throttled"]`, and
      a Resource it sent was not accepted, there and on a link where the
      node had asked it before;
    - the node's own rounds toward that peer went on: a post made at the
      node meanwhile was offered to each of the eleven and handed to each;
    - 181 seconds after the last of them was held off, each one's offer was
      answered again, and a Resource was accepted again on the link where
      the node had asked before.

    A restart ends the hold: a peer refused a moment before the node is
    stopped is answered when the node is up again.

    And between two real nodes (`handover`). A post whose stamp is worth 2
    stands in a node's store as worth 5, put there by the check while the
    node was stopped. The node offers it as worth 5, its peer asks for it,
    and it is handed over. Reticulum reports the Resource complete, so the
    offering node's round has worked and the post is crossed off. Its peer
    finds the stamp worth 2 where a post needs 4, does not store the post,
    and holds the offering node off: the next post made there is refused
    `throttled`, and that round fails. (The offering node has closed the
    link itself by then, its round having worked.) The node that holds it
    off is then stopped and started; the next offer that reaches it is
    answered, and holds the new post alone. The post that did not pass is
    not offered again.
177. **An item left out with no fault of the peer's** leaves the link up and
    holds nobody off, and the items behind it are taken. With a scripted
    peer: a post whose channel hash became a Distro Address at the node, and
    a Distro message whose Distro the last device left, each after the node
    had asked and before the hand-over (`forms`); and a post larger than the
    node's whole storage, from a scripted peer and from a real node
    (`small`). Between two real nodes: while the node offered checked the
    2,401 messages of point 174, the one device registered under the second
    Distro left it. 2,400 were taken in, the link stayed up, the next offer
    was answered, and the message left out was not in it (`handover`). The
    peer has crossed such an item off and does not offer it again (point
    166).
178. **An error of the node's own while it takes a hand-over in** can be
    answered to nobody: Reticulum has told the peer that its Resource
    arrived. The node writes the error to its log. The items it had stored
    by then are kept, the ones behind are not taken, and that peer has
    crossed all of them off. The link is not closed and the peer is not held
    off: nothing of the peer's was at fault. Checked on the node's own code
    alone, with the fan-out made to fail for the second of three posts
    (`pieces`). It is 9.3's paragraph before the last, and it is the same at
    an LXMF node. An error of the node's own while Reticulum asks it whether
    it accepts a Resource is written to the log too, and that Resource is
    not accepted.
179. **`/node/items` is gone:** its handler and its answers `[true]`,
    `[false, "invalid"]` and `[false, "failed"]`. A peer that sends it gets
    no answer (checked: none after 5 seconds). `/node/offer` keeps its five
    refusals.
180. **As before, and checked again on this build:** what the node stores
    while a round runs goes on the same link, in that round's next turn
    (`forms`); the two limits and the hour (`allowance`, and `pieces` for
    the turn of an hour of its real length); three nodes in a line (`sync`)
    and in a triangle (`costs`); a home node and a backup node
    (`backup-sync`); old and new together, against the scripted old-version
    node and the real one (`old`, `real`).

**The points the brief asked to settle**

181. **Compression is left as Reticulum has it, as LXMF leaves it.** The
    items are encrypted and do not shrink. RNS 1.5.2 tries to compress each
    piece of a Resource of up to 64 MiB and none of a larger one, and sends
    a piece that did not shrink as it was: with compression left on, no
    piece of the hand-overs tried went compressed. So the trying costs time
    and saves nothing. Measured with stock RNS alone on the M5, from the
    first byte until the sender is told complete, in the three runs: 30 MB
    took 2.1 to 2.2 seconds with compression as it comes and 0.25 with it
    turned off; 100 MB took 0.8 seconds either way, since nothing is tried
    there. That is about 0.065 seconds for each megabyte up to 64, so about
    4 seconds for the costliest hand-over, one just under 64 MiB. The
    brief's bound is real time at 100 MB, and there it costs nothing. The
    node passes Reticulum no word on compression, as LXMF passes none.
182. **Memory at both ends.** The node reads a hand-over item by item at
    both ends. The offering node writes the items to a file as it reads them
    from its store, and gives Reticulum the file. Reticulum hands the
    accepting node the whole Resource as an open file, and the node reads
    one item at a time from it. So the node itself holds one item in memory,
    whatever the size of the hand-over. Measured between two real nodes on
    the M5 (`tests/measure.py --only largest`), as each program's own memory
    the way macOS counts it (`vmmap`), read 10 seconds after the round, with
    the most it has been in brackets:

| | The offering node | The node offered |
|---|---|---|
| At rest, with a device and nothing stored | 27 MB | 27 MB |
| After a hand-over of 12 MB | 45 MB (46) | 44 MB (45) |
| After one of 32 MB | 50 MB (51) | 46 MB (47) |
| After 102 MB, handed over in 1.0 second | 54 to 57 MB (57 to 62) | 105 to 106 MB (105 to 114) |

    What grows at the node offered is stock Reticulum's. It keeps each piece
    it has finished, about a megabyte as it arrived and a megabyte as it was
    put together, until a thread of its own that watches the piece wakes
    again, about a second later. At the 100 MB a second of one machine those
    pieces pile up: at the moment a hand-over of 102 MB concluded, 15 of
    them were alive in the node, holding 28 MB, and four seconds later none
    was. macOS goes on counting that memory to the program afterwards,
    though nothing holds it. Stock RNS alone, with nothing of RFed's in
    either program, shows the same (`tests/stock.py`): a receiving program
    at 34 to 40 MB is at 38 to 49 after 30 MB that came at 13 to 14 MB a
    second, and at 97 to 106 after 100 MB that came at 124 to 125 MB a
    second. The 30 MB and the 100 MB that follow, with compression turned
    off, leave it at 99 to 109 and at 101 to 110. The sending program stays
    between 52 and 77 MB. The slower a hand-over comes, the fewer pieces are
    alive at once. Not measured: a hand-over over a link of a real network's
    speed.
183. **What the accepting side is asked, and that one hand-over is taken in
    once.** Reticulum sends a Resource of more than about a megabyte in
    pieces of a megabyte and advertises each piece by itself. It asks the
    accepting program once for each piece, in their order: 1, 3, 29 and 96
    times for 0.1, 3, 30 and 100 MB (stock RNS alone). Each time it tells
    the program the size of the whole Resource and how many pieces there
    are. It hands the program the Resource once, after the last piece, as an
    open file, and tells the sender once. So the node answers the question
    of point 175 for every piece, and takes a hand-over in once. For the 2.1
    MB in three pieces (`handover`), and for the hand-overs of 30 MB, of 100
    MB and of 2 MB that `tests/measure.py` made, each of more than one
    piece, it wrote one line of what it took in for each hand-over, and the
    stores hold each item once. The `handover` run reads every such line of
    its whole run: four hand-overs that arrived whole, one line each, and
    one line for the one that broke. A node made
    to take every hand-over in twice was noticed by that check and by one of
    `forms`. Since the question comes with every piece, a later piece is
    refused when the peer has been held off or forgotten since the first.
    Reticulum then tells the sender, whose round fails with the items still
    to offer. That case was not tried.
184. **Point 171 can still happen with `/node/offer`, for the answers that
    are one packet:** `[true, []]` and the five refusals. An answer that
    names ids leaves as a Resource, as before. A hand-over is no answer at
    all, so the case as it was seen, a lost `[true]` to a hand-over, is
    gone. In the three runs 76 offers between two real nodes were answered
    `[true, []]` and 3 were refused, each in one packet, and none was lost:
    189 rounds between two real nodes worked, and none failed for an answer
    that did not come. The one round in each run that ended at Reticulum's
    request timeout is the one the `forms` run brings about, with a scripted
    peer that never answers. The single runs made before the three, with 45
    such answers, show the same. So it was not seen in this build; the build
    before saw it once in 24 runs of the triangle. When it does happen, the
    round fails at Reticulum's request timeout, about 12 seconds, and the
    offer is made again after the wait of 20. With a lost `[true, []]`
    nothing the peer wanted is late; only an item stored at the offering
    node in that half minute waits for the next round.

**Stock RNS alone**

185. **`tests/stock.py` tries a Resource with no request as a hand-over uses
    one,** with no RFed code in either program, over TCP on 127.0.0.1. Seven
    checks are new, which makes 39:
    - 0.1, 3, 30 and 100 MB, sent from an open file, arrive whole, and the
      sender is told complete; the three larger ones go in 3, 29 and 96
      pieces;
    - what the accepting end is asked, and what it is handed (point 183);
    - the same 30 and 100 MB with compression turned off arrive whole too,
      and with it left on no piece went compressed (point 181);
    - a Resource the other end does not accept: the sender is told at once,
      at 0.1 MB and at 3 MB, where the first piece is refused and no further
      one is advertised; the link stays up;
    - a Resource the other end says nothing to: Reticulum advertises it
      again, gives it up by itself, and tells the sender that it failed; the
      link stays up;
    - a link that closes in the middle of a Resource, as the tenth of the 29
      pieces of 30 MB begins: the sender is told at once that the Resource
      failed, and then that the link closed; the receiving program is told
      once that the Resource did not arrive, and is handed nothing of the
      nine pieces that had;
    - the sender is told complete though the receiving program's own
      callback takes 15 seconds.

    The checks of a request with large data stay, since `/node/offer` is
    one. Two notes say what was measured of compression and of memory
    (points 181 and 182).

**Not proven**

- A peer that accepts a hand-over and then stops in the middle with its link
  up. Tried were: not accepted, nothing said, the link closed, and the line
  dead, where the link dies too. Stock RNS has a watch of its own at the
  sending end for a Resource whose parts are no longer asked for; that was
  read in its source and not tried.
- A later piece of a hand-over that is not accepted (point 183).
- Anything over a real distance. Every run was on one machine, over TCP on
  127.0.0.1. The times of point 173 are Reticulum's for links with a round
  trip of about a millisecond, and the memory of point 182 is for 100 MB a
  second.
- That a caller forgotten as a peer is no longer accepted on a link still
  up: checked on the node's own code, not over a link (point 175).
- How often point 171 shows with `/node/offer` over a real network. It was
  not seen in this build: 79 answers of one packet between two real nodes in
  the three runs, and none lost. The build before saw it once in 24 runs of
  the triangle, on the same machine.
- A round whose offer of more than about 26,000 entries is never answered
  still does not end while its link is up (point 147). The standard says so
  now, in 9.1.

**Where the code and sections 9 to 11 differ, and what the text leaves open**

No place was found where the node does other than sections 9 to 11 at
`6258c38` say. The text took in the readings of points 150, 152, 153, 156,
157, 160, 161 and 164 to 166, and nothing changed in the node for them. What
follows is what the text leaves open, each with what was chosen.

186. **One answer with ids opens that link for hand-overs for as long as it
    is up.** 9.2 has a node accept a Resource "only on a link where it has
    asked for items". The node does not count Resources against answers:
    after one answer with ids it accepts any number of Resources on that
    link from that peer, until the link closes. What a peer can do with that
    is bounded by the check of every item: an item whose id the node did not
    ask for on that link does not pass, and the peer is held off for it.
    Stock LXMF is wider here: it accepts a Resource on any link at its
    propagation address, whether or not it answered an offer there.
187. **Nothing limits a hand-over at the node that accepts it.** The limits
    of 9.2 and section 10 are the sender's. A node of this standard hands
    over at most 100 MB at once. A peer at fault can send more, and
    Reticulum writes all of it to the accepting node's disk before the node
    sees any of it. Stock LXMF has a limit at the accepting end, which it
    announces, and refuses a larger Resource when it is advertised. The
    standard gives a node no such limit and no place to announce one, so
    none was added. For the standard to decide.
188. **The hold begins when the node has gone through the whole hand-over,**
    not at the item that did not pass. Until then that peer's other links
    are served as before: an offer is answered and a Resource is accepted.
    The link of the hand-over is then closed. Other links of that peer stay
    up, and its offers and Resources on them are refused. The text has "then
    closes the link and holds the peer off" and no more.
189. **Stock LXMF accepts a Resource from a peer it has throttled; the node
    does not.** LXMF looks at its throttle when a peer offers, and not when
    a Resource is advertised. 9.3 has the node accept no Resource from a
    peer it holds off, and the node does that, on every link of that peer.
190. **At the node's other addresses nothing is set.** On a link at
    `rfed.node` a Resource that comes with no request is not accepted and
    its sender is told nothing: that is Reticulum's own setting for a link,
    and the Resource ends when Reticulum gives it up. At `lxmf.propagation`
    LXMF's own rule decides, as at any LXMF propagation node. Devices are on
    links at `rfed.link`, where point 175 holds for them too.
191. **The 5-second watch on a hand-over** (point 154,
    changed). The offering node follows its Resource on the way out, and
    writes its line when the Resource moves again after more than 5 seconds
    of silence on a fast link. A peer's slow check no longer shows there:
    Reticulum has reported the Resource complete before the check begins.
    The node offered writes one line when it has gone through the hand-over,
    and nothing while it checks.
192. **In the rig, the first round with a peer that has just been started
    again can fail once.** A Reticulum instance that does not run transport
    still passes an announce on when it has just heard a path request for
    that address: with one hop more, and itself as the way. In the rig every
    node is joined to the rig's own Reticulum as well as to its peers. A
    node that asks for the path to a restarted peer can so be told a way
    through the rig's Reticulum, which carries no links. The link then does
    not come up, Reticulum gives it up after 18 seconds, the round counts as
    failed, and the next one goes the direct way. Seen each time the
    `handover` run starts a node again; its check reads the rounds up to the
    first that worked. It is stock RNS's behaviour and the rig's layout, and
    nothing of the node's.

**Points of the build before that this build replaced.** They tell the
hand-over as a request, which is gone:

- 147: gone for a hand-over, which Reticulum gives up by itself when it gets
  no further (point 173). It stands for an offer of more than about 26,000
  entries.
- 148: gone (point 174).
- 149: its `[true]` went with `/node/items`. The rest stands: `[true, []]`
  and the refusals are one packet, and the answering node cannot know that
  one was lost.
- 154: changed (point 191).
- 159: gone with the request. Data that is not laid out as a hand-over is
  now read as one that ends in the middle of an item: nothing of it is
  taken, the link is closed and the peer is held off (point 176).
- 160: its half on an answer to `/node/items`. The half on an answer to
  `/node/offer` stands.
- 164: "the peer's two requests" are its offers and its Resources now. 166:
  where it says the answer is `[true]`, Reticulum's report that the Resource
  is complete stands now.
- 171: gone for a hand-over (point 184).
- Section 3, stage 5, as the rebuild wrote it: its point 3, the large
  request, and the two rows of its point 7 on a hand-over that is not
  answered.

## 7. Left for later

- **What the proof of a wake leaves** (section 10 of this report, points
  217 to 237).
  - For the standard to bring up to date: after a wake's first failure
    the node drops the path, and asks the network when the wait before
    try 2 is over and not at the failure. Asked at the failure, a node
    that is a program on a shared instance is answered from the path it
    has just dropped, and loses the wake (235 to 237). With the new order
    a relay that has gone is given up about 39 seconds after the wake's
    one packet, not about 27.
  - For the standard to weigh: more than 1,024 wakes out at once, where
    Reticulum ends receipts early and 6.3 counts each as a failure (the
    end of section 10); that the tries are a second or so further apart
    than T and twice T, since Reticulum looks at its receipts once a
    second (217, 232); and whether a node that is a program on a shared
    instance drops the path in its own table as well (236, and the cases
    read for it at the end of section 10).
  - To say, each with what the node does: 217 (T is that of try 1 for both
    waits), 219 (a dropped path counts as none until the relay is heard of
    again), 220 and 224 (Reticulum's time for a path request bounds each
    asking), 221 (each wake asks and drops for itself), 223 (a packet that
    cannot be sent), 225 (a late proof) and 227 (two relays).
  - To know: 218 and 222 (how the node learns of a path, and that nothing
    runs while no wake is unfinished), 226 (the log), 228 and 229.
  - Before a node of this stage meets them: a bridge has to prove
    (`51adf14` of `push-new-form` or later), and an app that hosts its wake
    address has to set it to prove all. Section 4 says what happens
    otherwise.
  - Not proven: no transport node and no slow link was in any run, the
    node was a program on a shared instance in one case only, and the node
    being misled a second time was not seen. The list is at the end of
    section 10.
- **What the hand-over as a Resource leaves for the standard** (section 6,
  points 186 to 192). To decide: whether a node limits what it accepts in
  one hand-over, as LXMF does and announces (187). To say or to know, each
  with what the node does: one answer with ids opens that link for
  hand-overs for as long as it is up (186); the hold begins when the whole
  hand-over has been gone through (188); and the node accepts no Resource
  from a peer it holds off, where LXMF would (189).
- **What is not proven** is listed in section 6, after point 185. In short:
  a peer that accepts a hand-over and then stops in the middle with its link
  up; a later piece of a hand-over that is not accepted; and everything over
  a real distance, since every run was on one machine.
- **Two things of stock Reticulum still stand for the one request that is
  left, `/node/offer`.** A round whose offer is over about 1 MB, more than
  about 26,000 entries, and is never answered does not end while its link is
  up (147); the standard says so now. And an answer of one packet that is
  back within about a millisecond can be dropped at the asking end (171),
  which `[true, []]` and the refusals still are; it was not seen in this
  stage's runs. Neither can lose an item.
- **The readings of the rebuild.** The standard at `6258c38` took in 149,
  150, 152, 153, 156, 157, 160, 161 and 164 to 166, with 165 left as built:
  a node that is held off is back after about 300 seconds. Points 148 and
  159 are gone with the request. Still as written, for the standard to know:
  151, 155, 158, 162, 163 and 167 to 170.
- Nothing else in stages 1 to 5, in the three changes, in the rebuild or in
  the hand-over as a Resource is open in the node itself.
- **The decisions stage 5 asked of the standard are settled at `3af5bcd`.**
  - 95, an item that returns from a peer after it expired: the node
    remembers the ids of what it has stored for 180 days. Built (points 108
    to 112, and 114).
  - 88, the list of ids sent with every offer: the empty list. Built (point
    113).
  - 85, 91 and 103: the standard now says what was built. The answering
    node closes the link when its answer does not arrive, a megabyte of the
    two limits is 1,000,000 bytes, and a node of this standard is listed by
    its link address.
  - 98 and 101: left as built, and said in section 11. Nothing an
    old-version node hands over is checked, and a post born at an
    old-version node can reach another old-version node under two ids.
  - No stamp until the operator sets a cost was the standard's own decision
    (its Appendix B, item 15). Built (section 1, "After stage 5"); point 106
    is the one reading it left.
- **What the three changes leave for the standard.**
  - To say, where the text and the node part: 106 (a cost at or below the
    flexibility), 107 (a hand-in is checked before the node asks whether it
    remembers the id), 110 (section 9.3 says "has come to hold" where the
    node asks whether it remembers) and 112 (which id an item is named by at
    `rfed.node`, and what of an old-version node's is not stored).
  - To know: 108 and 109 (what the 180 days do and do not cover), 111 (the
    ids' room outside `limit_mb`), 114 (a store that is full), 115 (a burst
    of path requests at a node's start) and 116 (the store's build number).
  - Sections 4.2, 5.3, 5.5, 8, 9, 10 and 11 were also read against the
    node as it stands, place by place: points 117 to 146, at the end of
    section 6. They name places in the text. The text was not touched: it
    is for the writer of the standard to change.
- Points 82 to 84, 86, 87, 89, 90, 93, 94, 96, 99, 100 and 102 are the
  readings of stage 5. The standard at `3af5bcd` took readings in from this
  report; where its text and the node still part is in points 117 to 146.
  Points 92, 97, 104 and 105 are for it to know. Sections 9 to 11 at
  `82e83f6` are read against the rebuilt node in points 147 to 171, which
  also say which of the points named here the rebuild replaced, and at
  `6258c38` in points 172 to 192.
- What node peer sync costs is in section 3 (stage 5, points 4 and 5).
  Between nodes of this standard a round's cost grows with what is new for
  the peer, and two nodes in step exchange nothing. Toward an old-version
  node every round still asks for the whole list, every 10 seconds, as
  section 11 has it.
- From stage 4, both settled at `1265373`: 65 is said in the standard now,
  and 74 is left as built.
- No app was touched. Today's two push bridges have the new form of section
  6.4 on a branch of `RFed-rust` that is not pushed: it was decided on
  2026-11-20 that they are changed in place and none is built in Python.
  Section 8 tells it, with what is not proven there and what it leaves for
  the standard (points 193 to 212). Section 4 says what is left for the
  apps.
- Nothing has been deployed, and nothing of production was touched. The
  node has run only in the test rig on the M5.
- The folder name `RFed-python` and the default node folder `~/.rfed-python`
  are working names.

## 8. The two Rust push bridges with the new form of section 6.4

Written on 2026-11-22, from the standard at `5526fbf`. On 2026-11-20 it
was decided to add the new form to the Rust bridges (Appendix B, item 16).
So no bridge is built in Python, and `tests/bridge.py` stays what it is:
the rig's stand-in, and the behaviour the bridges were matched against.

The two bridges are Rust programs in `RFed-rust` (`apns-bridge/` for Apple,
`fcm-bridge/` for Google), on the Rust port of Reticulum. The change is on
a new branch, `push-new-form`, off `main` at `e20c938`, in a worktree of
its own (`RFed-rust-push`). It is two commits: `222acc0`, the setting for
checks alone, and `24e354a`, the new form. The branch is not pushed. Only
the two bridges' folders changed: nothing in `Reticulum-rust`, `LXMF-rust`,
`app-links` or the `rfed` crate. Nothing was deployed, nothing of
production or of the NAS was touched, and no push was sent to Apple or to
Google. In RFed-python the node did not change; the rig did
(`tests/bridges.py` is new, and `tests/device.py` and `tests/run.py` can
put a Rust bridge where the stand-in stands).

### What was built

At each of the two bridges:

- **One more address, `rfed.push`,** under the bridge's own identity. It is
  announced by the same call as the bridge's other addresses, at start and
  every 6 hours after, with no app_data, and after them (point 196).
- **`/register` and `/unregister` on a link to it** (sections 6.4 and 3.1).
  The caller is the first identity proven on the link. `/register` with
  `[str token, str environment or nil]` files the token under the caller's
  wake address, which is `rfed.notify` under that identity, and answers
  `[true]`. `/unregister` with nil removes it and answers `[true]`. A link
  with no identity is answered `[false, "no_identity"]`, and data of
  another form `[false, "invalid"]`. Apple's bridge takes "sandbox" and
  "production" for the environment and refuses anything else as `invalid`.
  Google's bridge does not use it.
- **A wake packet to it** (section 6.3), `[bin(16) wake address, bin(16)
  id, bin encrypted wake]`. With a token filed under the wake address the
  bridge sends one push, once. With none it drops the wake and says so in
  its log in the words of today's skip. A packet of another form is dropped
  with a line in the log.
- **The push** (the block at the end of 6.4).
  - Apple: `{"aps": as the settings have it, "rfed": {"id": 32 hex
    characters, "wake": base64}}`, with `apns-collapse-id` the same 32 hex
    characters. It goes out as today's push does to a token of that
    environment: the same two hosts, to both for a sandbox token, and the
    token is removed when the host of its own environment reports it dead.
  - Google: today's data message with the two fields `id` and `wake` as its
    data, the same `android` block, the same removal.
- **Its tokens** are in the bridge's database file, in a table of their
  own, `push_tokens`, made beside `tokens`, which is not touched. A token
  ends 365 days after its last `/register`. That is looked at when a wake
  asks for the token, and the row is removed then. There is no timer.
- **One setting for checks, `write_pushes_to`** (the first commit). With a
  file named there the bridge writes each push it would send as one line
  of JSON: the host, the address, the token, the headers and the body. It
  then contacts neither Apple nor Google, and does not sign in there. Both
  `sample.conf` files say it is for checks, and a bridge that has it set
  says at its start, as a warning in its log, that no push is sent.

Every old address, form, push and row is as it was. The lines that send a
push were reshaped so that the old and the new push leave through the same
ones. Read against `main`, the request an old push makes is the same: the
address, the headers in their order, the body.

The bridges' own unit tests pass: 44 at Apple's bridge (20 on `main`) and
39 at Google's (17 on `main`).

At the end the new code was read through once more for four things: a wake
that could give two pushes, anything from the network that could make a
bridge panic, the database's lock held while Apple or Google is asked, and
the SQL of the new table. None was found. One push can still leave for a
token that is removed while its wake is being handled, as with today's
form.

### What the tested bridges were built from

Built on the M5, in a folder of their own (`push-build/`), from clones of
the four repos. Each program says what it was built from (`--build`), and
the rig writes that into every run.

| Program | Built from |
|---|---|
| The two bridges with the new form | `RFed-rust` `24e354a` (branch `push-new-form`), the clone clean at that commit |
| The two unchanged bridges, for the database check | `RFed-rust` `e20c938` (`main`) |
| Under all four | `Reticulum-rust` `d38cbbf`, `LXMF-rust` `4e1b396`, `app-links` `8dc3578`: the head of each repo's default branch on 2026-11-22, which is what `main`'s CI clones for a build |
| The old-version node | the M5's build of 2026-10-18: `RFed-rust` `47caf4d`, `Reticulum-rust` `c8e938b`, `LXMF-rust` `7a23d6e`, `app-links` `9fddda2`. Not rebuilt |
| The Python node | `rfed/` as at RFed-python `5ab31a2` |
| The device | scripted, on stock RNS 1.5.2 and LXMF 1.1.1 |

### Which check ran against which bridge

`tests/bridges.py` holds eight runs, four for each bridge: 207 checks. All
of it runs on the M5 with every interface on 127.0.0.1. Each bridge runs
with a key made for the run, a key of nobody's. Each bridge with the new
form runs with `write_pushes_to` set, and six of the eight runs, all but
the two on the database, look that every network socket it holds is on
127.0.0.1. The unchanged bridges have no such setting. The rig sends them
registrations alone and never a wake, and without a wake a bridge contacts
neither Apple nor Google: it signs in there only to send a push.

| Run | What stands there | Checks |
|---|---|---|
| `apple-old`, `google-old` | the bridge with the new form, and the rig's own stock RNS sending it today's packets | 27 and 20 |
| `apple-new`, `google-new` | the Python node, scripted devices on stock RNS, and the Rust bridge between them; a second bridge behind a line that passes none of its announces | 66 and 66 |
| `apple-db`, `google-db` | the unchanged bridge, then the bridge with the new form, then the unchanged one again, on one database file | 7 and 7 |
| `apple-real`, `google-real` | the real old-version node, a scripted device of the old protocol, and the bridge with the new form | 7 and 7 |

**The old forms** (`apple-old`, `google-old`). They passed at the first
commit alone, before the new form was written (47 of 47), and pass at the
final build.

- Each way to register a token and to remove one: the unsigned map at
  `apns.register` and at `rfed.apns` (Apple), at `fcm.register` (Google),
  the map without a token there, and the map at `apns.unregister` and
  `fcm.unregister`. Each as one packet straight to the address and as one
  packet on a link to it.
- The `env` field at Apple's bridge: none, each name today's bridge takes,
  and one it refuses. What each bridge takes for a token, and what it
  refuses. A second registration replaces the first.
- An old wake `{receiver, sender, channel, message}` gives today's push:
  the body, the headers, the message's hash as collapse id, and at Apple's
  bridge the production host alone for a production token and both hosts
  for a sandbox token. A wake that names only its receiver, and one with a
  field of the wrong length.
- A wake for an unknown receiver is skipped.
- The bridge started again holds every token it held.

**The new form** (`apple-new`, `google-new`).

- The checks of section 6 that `tests/run.py` runs with the stand-in are
  two functions of the rig, which now take any bridge. `tests/run.py`
  still calls them with the stand-in. `tests/bridges.py` calls them with
  each Rust bridge: the same lines, the Python node, the Rust bridge
  between it and the scripted devices. They are the registration, the wake
  through the bridge with its id (at Apple's bridge the collapse id too,
  at Google's the field `id` of the data message), the wake opened with
  the alias alone, a device with two relays, the post's wake, the sizes,
  `/unregister`, and the node with no path or no key for a bridge.
- Added, as the brief lists them: both refusals; a second `/register`
  replaces the token; `/unregister`; another alias cannot move or remove a
  token; a link identified twice has its first identity for caller; a wake
  for an unknown wake address is dropped; the year; tokens kept over a
  restart; Apple's host by the environment.
- Added beyond that: 22 forms of `/register` data at Apple's bridge that
  are refused (15 at Google's), and 8 of `/unregister`; 14 forms of a
  packet that is no wake packet; a wake packet on a link; a token of 805
  characters, which Reticulum sends as a Resource; a token with characters
  that could break an address.
- **Old and new at one bridge at once:** a token of each kind under the
  same 16 bytes, each in its own table; a wake of each kind, each push in
  its own form; neither address takes the other's wake; removing one kind
  of token leaves the other.
- **The year:** a token an hour short of a year still gives its push. One
  a year old is still in the file when the bridge starts, gives no push
  when a wake comes for it, and is removed there and then. A token
  registered the old way two years ago is still pushed to: today's tokens
  never end by age. `/register` again gives a year from then.

**The database** (`apple-db`, `google-db`). The unchanged bridge, built
from `main`, files tokens as today's apps register them. The bridge with
the new form opens that file: every row of `tokens` is as it was, the new
table stands empty beside it, and an old wake for one of those tokens
gives today's push. Tokens of both kinds are then registered. The
unchanged bridge opens the file once more: it holds every old token, files
another, and does not look at the new table. So the change can be put in
place and taken out again on one file.

**The old-version node's own wake** (`apple-real`, `google-real`). A
scripted device of the old protocol registers its token at the bridge the
old way, subscribes to a channel at the real old-version node, and names
the node the bridge's old wake address (`/rfed/notify/register`, signed).
A post is published at the node. The node cannot reach the device, queues
the post and sends its own wake, one packet `{receiver, channel}`, to the
bridge. The bridge with the new form writes today's push for it. The same
bridge then takes a token and a wake packet of the new form. Every other
old wake in these checks is scripted: the node's wake for an LXMF message,
which names the sender, and every wake that names a message (point 208).

**How often.** All eight runs passed three times in a row on the M5
against the final build, 207 of 207 each time. `tests/run.py` then passed
whole, 835 of 835, and `tests/stock.py`, 39 of 39.

**Faults put in on purpose.** To see that the checks notice, a copy of the
bridges was broken in sixteen places, built, and run against. Fifteen of
the faults were each caught by a check that names it. At Apple's bridge:
the wrong refusal on a link with no identity; a token that ends a day
late; any environment taken for production; a sandbox token's push to the
production host alone, in the new form and in the old; `/unregister` that
takes any data; a new push with no collapse id; the year applied to
today's tokens. At Google's bridge: the wrong refusal; a token that ends a
day late; an id of 17 bytes taken; a second `/register` that keeps the
first token; a wake packet on a link taken; bytes behind the array taken;
a third field in the data message. The sixteenth, at Google's bridge, was
meant as a token that never ends and broke the bridge's question to its
database instead: no wake gave a push, and the run stopped at its first.
The copy was deleted.

### The points that were to be settled

1. **A packet from stock RNS reaches the Rust bridge's `rfed.push` and
   opens there.** The Python node, on stock RNS 1.5.2, sends its wake
   packet and the bridge on the port takes it: 183 bytes of data in a
   packet of 291, and the largest, a post's, 199 in a packet of 307. The
   bridge's announce of `rfed.push` carries no ratchet and no app_data,
   read both from the bytes on the line and from what stock RNS took in.
   So the node's Reticulum encrypts the packet to the bridge's own key.
2. **The link identify and a request with its answer work** between stock
   RNS 1.5.2, the device, and the port, the bridge. The answers arrive as
   arrays: `[True]`, `[False, "no_identity"]`, `[False, "invalid"]`. A
   request too large for one packet goes as a Resource and is answered the
   same. The caller is the first identity proven on the link.
3. **What the bridges cannot do as written, and what the text leaves
   open,** is the list that follows.

### Where sections 6.3 and 6.4 and the bridges part

The points go on from section 6.

**Not as the text has it:**

193. **The bridges cannot tell nil from an empty bin, nor an array from a
    bin that holds that array packed.** The port of Reticulum hands a
    request's data to a handler as bytes: the content of a bin, and nothing
    for nil. So `/unregister` with an empty bin is answered `[true]` and
    removes the token, and `/register` with a bin that holds `[token,
    environment]` packed is answered `[true]` and files it. 6.4 has both
    refused as `invalid`, and the stand-in refuses both. A device that
    sends what 6.4 says is not touched by it. Telling them apart needs a
    change in `Reticulum-rust`, which was not made.
194. **For a sandbox token Apple's bridge sends one wake's push twice:** to
    Apple's sandbox host and then to its production host, each once, as it
    sends today's push to such a token. 6.4 says the bridge sends one
    push, and also that the bridges send as they do today.
195. **Google's push has no key `rfed` and no collapse id.** The paragraph
    of 6.4 that begins "For each wake packet" reads as if every push had
    both. The block after it, and the sentence that the app shows one
    notification for one `id`, give Google's as a data message with the
    two fields `id` and `wake`. The bridge follows the block.

**Left open by the text, and how the bridges do it:**

196. **What a bridge's announce carries, and when it leaves.** No app_data
    and no ratchet. The port of Reticulum sends a program's own announces
    one at a time on a connection, ten seconds apart, and `rfed.push` is
    the last: it left Apple's bridge 40 seconds after its start (the fifth
    of five) and Google's after 30 (the fourth of four). The old addresses
    keep their places. A node with a wake due before it has heard that
    announce drops the wake and asks the network, as 6.3 says, and the
    bridge answers at once: an answer to a path request is not held back.
    After that the announce leaves every 6 hours.
197. **A link with no identity is refused before its data is looked at:**
    `no_identity`, whatever the data. As at the stand-in.
198. **`[false, "failed"]` when the bridge cannot store or remove the
    token,** which is when its database fails. Section 3.3 names `failed`;
    6.4 does not. No check makes the database fail.
199. **The form of a token is not checked.** Any str is taken, as at the
    stand-in. Today's forms check it: 64 hex characters at Apple's bridge,
    not empty at Google's. In the address of Apple's push the token is one
    segment of the path, and every character that could end the segment is
    written as `%XX`.
200. **The environment.** Apple's bridge takes exactly "sandbox" and
    "production". nil, another case, and the other names today's form
    takes (prod, dev, development) are `invalid`. Google's bridge does not
    use the environment, and still refuses one that is neither a str nor
    nil: the data is then not of the form 6.4 gives.
201. **The year.** 365 days from the last `/register` (section 10), ended
    from the second it is a year old. It is looked at only when a wake
    asks for the token. A token no wake ever asks for again stays in the
    file: nothing sweeps it. `/register` again, with the same token or
    another, gives a year from then. The year is the new form's alone.
202. **A token that Apple or Google reports dead** is removed as today's
    is, from the new form's table. At Apple's bridge that is when the host
    of the token's own environment reports it; what the other host says of
    a sandbox token removes nothing. A token registered both ways is
    removed from each table by a push of that form. No check ran this:
    with `write_pushes_to` every push succeeds (see "What is not proven").
203. **A wake packet is the array and nothing more.** One more byte behind
    it and the packet is dropped; the stand-in does not look behind the
    array. An empty encrypted wake gives a push with an empty wake, as at
    the stand-in: the bridge does not look into it. The same bytes sent on
    a link to `rfed.push` are dropped, as they give nothing at the
    stand-in. The old wake addresses still take a wake on a link, as they
    do today.
204. **`/unregister` with no token filed is answered `[true]`,** and a
    second `/register` puts its token in place of the first.
205. **base64 is the standard alphabet with its padding, and the hex is
    lower case.** As at the stand-in.
206. **The same push token registered both ways ties the two addresses
    together in the bridge's file.** The old form files a token under the
    device's address, the new one under its wake address. A device whose
    app registers the same push token both ways, or registered it the old
    way before an update and did not remove it, has both rows in one file,
    alike in their token. The bridge never compares the two tables. But
    section 10 says a bridge does not know the device's address, and for
    such a device its file holds what would tell it. An old row goes when
    the app removes it (the map without a token, or `apns.unregister` and
    `fcm.unregister`) or when Apple or Google reports the token dead. It
    never ends by age.

**To know:**

207. **A line in the file of `write_pushes_to` holds no `Authorization`
    header.** With the setting the bridge makes no sign-in token at all.
208. **The rig's old-version node names no message in its wake.** It is
    the build of 2026-10-18. Since 2026-10-24 the old wake names the
    message, and the bridges make the collapse id of an old push from it.
    So the push for the real node's own wake has no collapse id, and the
    old wakes that name a message are scripted.
209. **`tests/run.py` still runs with the stand-in,** and so does its one
    check of section 9 that wakes a device through a bridge. The Rust
    bridges are in `tests/bridges.py` alone, which needs them built on the
    machine: where they are not, each run's first check fails and the rest
    of that run is left out.
210. **An answer that is back within about a millisecond** can be dropped
    at the asking end of stock RNS (point 171). A bridge's answers are one
    packet, and here both ends were on one machine. It was not seen in
    any run.
211. **Each wake is handled in a thread of its own, as today's is,** so
    that a slow answer from Apple or Google holds up no other wake and
    nothing of Reticulum. Nothing bounds how many are under way at once,
    today or with the new form.
212. **Nothing bounds the length of a token.** Today a registration is one
    packet. A `/register` too large for a packet comes as a Resource
    (checked with 805 characters), and the bridge files the str it is
    given, of any length. 6.4 names no bound, and none was added. The port
    has Reticulum's own limit for an address (`set_max_request_size`: a
    larger request is turned away with no answer); the bridges do not set
    it. Nor does anything bound how many tokens a bridge files, today or
    with the new form: each alias has one.

### What is not proven

- **A real push through Apple or Google.** None was sent. The lines that
  make the request are read against `main`, not run: with
  `write_pushes_to` the bridge stops just before them. So is the sign-in
  at Apple and at Google.
- **What Apple and Google do with the new push:** whether Apple takes the
  body and the collapse id and shows the push, and whether Google delivers
  the data message with the two fields.
- **The removal of a token that Apple or Google reports dead,** in the new
  form. The database's part has unit tests. The lines that decide it are
  today's, pointed at the new table, and were not run.
- **Production's own database.** It was never opened. The database check
  ran on files the unchanged bridge wrote in the rig. The bridge with the
  new form opens `tokens` with the lines `main` has, and adds its own
  table beside it.
- **The apps.** No app speaks the new form. The device in every check is
  scripted (`tests/device.py`), on stock RNS.
- **Production's old-version node.** The node the rig runs is the build of
  2026-10-18, and its own wake was driven for a channel post alone.
- **The announce every 6 hours.** It is the same call as for the bridge's
  other addresses, and no run waited for it.
- **The images CI builds.** The bridges were built and run on macOS, on
  the M5. No Docker image was built, and nothing ran on Linux.
- **Any real distance, and any load.** Every run was on one machine, with
  nothing between the node and the bridge but the rig's relay, and with a
  handful of wakes.

## 9. One run across two computers

Written on 2026-11-23. Until then every check had run on one computer,
over 127.0.0.1. That day the M1 was allowed as a second computer, for one
process: one new-version node. So one run now has a node on the M1
and everything else on the M5, joined across the house network.

The run checks no new behaviour. Its checks are ones `tests/run.py` and
`tests/bridges.py` have, with the node on the other computer where a node
on the same computer stands there. No line of `rfed/` changed, nor
anything in `RFed-rust` or in the standard. The bridges are the ones
section 8 built, from `push-new-form` at `24e354a`, which is still
unmerged and not pushed. No app ran, no real push was sent, and nothing
of production or of the NAS was touched.

The rig changed:

- **`tests/across.py`,** new: the program that is given on the M1. It
  starts the node there, runs the rest on the M5 over ssh, stops the node
  and removes what the run left. It loads neither RNS nor LXMF.
- **`tests/across_rig.py`,** new: the M5's part, the rig and the checks.
  With `--near` it runs all of it on one computer, which gives the times
  to set beside the ones across the link.
- **`tests/harness.py` and `tests/device.py`:** a program of the rig can
  be given one more interface, a connection to the listener on the other
  computer, and the rig keeps how long each answered request took. The
  other runs share these two files, so `tests/run.py`, `tests/bridges.py`
  and `tests/stock.py` were run whole on the M5 again after the change:
  835, 207 and 39 checks, all passed.

In this section the node on the M1 is the far node, and the node on the
M5 the near node.

### What ran where

| Where | What ran | On what |
|---|---|---|
| The M1 | The far node: `python -m rfed`, one process. Beside it only `tests/across.py`, which starts and stops it | Python 3.13.5 for x86_64, translated by Rosetta. RNS 1.5.2, LXMF 1.1.1 |
| The M5 | The near node, `python -m rfed`. The rig with its scripted devices. One Rust push bridge with `write_pushes_to` | Python 3.13.16, arm64. RNS 1.5.2, LXMF 1.1.1. The bridge as section 8 built it |

- **The link.** The far node listens on the M1's address in the house
  network, on a port the system gives it for the run. That listener is its
  one interface. The rig's Reticulum, the near node and the bridge each
  connect to it: three TCP connections, all from the M5 to the M1. Nothing
  on the M5 listens on anything but 127.0.0.1, where the three are joined
  to each other as in every other run. No program runs Reticulum's
  transport.
- **Both computers are on the house's Wi-Fi.** Reticulum measured the
  round trip of the links between the two nodes at 8 to 14 ms, against 1
  to 2 ms on one computer (and see point 216).
- **The far node's own folders.** It is started with `--config` and
  `--rnsconfig`, both naming folders of the run in the system's folder for
  temporary files, so it never reads the Reticulum config of the Mac's
  user. Its own config has no shared instance, no AutoInterface, no
  discovery, and the one interface.
- **No network name and no passphrase** are on the listener (point 213).
- **What is left.** However a run ends, `tests/across.py` stops the far
  node, deletes its folders, and looks on both computers that nothing of
  the run still runs. A run that fails and a run that is told to stop
  (SIGTERM) were both tried, and neither left anything. The run's log
  stays under `tests/runs/` on both computers.
- **What the far node cost the M1:** 53 to 56 MB of its own memory as
  macOS counts it, 67 MB at most as `ps` shows it, and 1.2 seconds of
  processor time in a pass. The Mac's load averages stayed between 1.6
  and 1.9, with other work running on it. The run would stop the node
  at 1000 MB.

### The checks

One pass is 47 checks: 42 on the M5, and 5 of `tests/across.py`'s own on
the M1. It passed three times in a row with Apple's bridge and once with
Google's: four passes, 188 checks, none failed. The same checks passed
three times on the M5 alone (`--near`, 42 checks each). Before the run
went around what point 214 tells, two of five passes had failed.

By the five things the run was to show:

1. **A device on the M5 with the far node,** and the same steps with the
   near node beside them:
   - the link, its identify and the first hello (3.2);
   - a request and its answer (4.1);
   - a post handed in, and pushed to a second device that holds a link
     (3.4);
   - a registration for wakes (6.2);
   - a message left for a device that holds no link, the wake straight to
     its wake address, and the device fetching the message with LXMF's
     `/get` (6.3, 8).
2. **Node peer sync, each way.**
   - The near node lists the far node and has never heard it. It asks the
     network for the path, the answer crosses the link, and each node is
     the other's peer (9.1).
   - From the near node to the far node: three posts of 990,000 bytes
     each, in the near node's store when it starts, go in one offer and
     one hand-over, a Resource of 2.97 MB. A device of the far node then
     pulls the same bytes (9.2, 9.3).
   - A post and a message for a Distro, made at the far node, are on the
     link of a device of the near node, each within 5 seconds. And a post
     made at the near node is on the link of a device of the far node (9).
3. **A wake from the far node through the bridge on the M5:** one packet
   across the link to the bridge's `rfed.push`, 183 bytes of data in a
   packet of 291, and one push in the bridge's file. The push has the id,
   and the wake in it opens with the device's alias (6.3).
4. **The home node and the backup node wake for one message.** The home
   node is the far node and the backup node the near one. A post made at
   the home node wakes the app there, reaches the backup node by node
   peer sync, and wakes it there too: two pushes with one id (6.4). The
   app pulls the same post at both nodes (7.2).
5. **The answers of one packet that crossed the link** are counted, and
   none was lost (point 215).

For the link itself, twice in each pass and once over the whole of it:

- **The far node's own sockets,** as `lsof` names them on the M1: one
  listener and three connections to it, each from the M5's address, and
  nothing else. It spoke with the M5 alone.
- **The same three connections, seen from the M5.** The rig, the near
  node and the bridge hold one connection each to the listener, with the
  same ports at both ends as the far node's three. Every other socket of
  theirs is on 127.0.0.1. So each of the three reached the far node
  across the link.
- **Every connection the listener accepted over the run,** as Reticulum
  wrote each in the far node's log: four, all from the M5's address. They
  are the rig's, the near node's at each of its two starts, and the
  bridge's.
- **Each node's way to the bridge is the direct one to the end** (point
  214).
- **The bridge** holds no socket but on 127.0.0.1 and its one connection
  to the far node. It contacted neither Apple nor Google.
- **On the M1 at the end,** the far node's folders are deleted, nothing
  of the run runs or listens, and `tests/across.py` has loaded neither
  RNS nor LXMF. On the M5 nothing of the run runs.

### The times

Each step as the rig's clock had it, in milliseconds: the middle one of
three passes with Apple's bridge, with the least and the most where they
differ. "On one computer" is the same program with the far node on the
M5 too, at 127.0.0.1 (`--near`).

| Step | On one computer | Across the link |
|---|---|---|
| The rig asks the network for the far node and has its answer (it looks every 50 ms) | 60 | 60 |
| The near node asks for the node it lists, and knows it by the answer | 1 | 16 (14 to 30) |
| A link to the far node is opened and identified, and its hello is answered | 2 | 27 (25 to 30) |
| One request to the far node and its answer | under 1 | 11 (10 to 12) |
| A post handed in at the far node is on a second device's link (the scripted device takes a push in after 50 ms) | 61 | 71 (70 to 72) |
| A relay is registered at the far node | 1 | 13 (13 to 14) |
| A message is left at the far node, and its wake is at the device's wake address | 9 | 114 (106 to 160) |
| The device fetches the message from the far node, three requests | 1 | 29 (27 to 31) |
| The hand-over of 2.97 MB from the near node to the far node, the round from its beginning to its end | 214 (214 to 270) | 655 (583 to 701) |
| A link to the far node is opened, and its hello lists what waits | 2 | 25 (24 to 28) |
| The device pulls the 2.97 MB from the far node | 35 (34 to 35) | 585 (549 to 589) |
| A post made at the far node is on the link of a device of the near node | 66 (66 to 68) | 123 (119 to 551) |
| A message for a Distro made at the far node is on the link of a device of the near node | 83 (81 to 87) | 271 (231 to 540) |
| A post made at the near node is on the link of a device of the far node | 61 (59 to 68) | 125 (121 to 502) |
| A message is left at the far node, and its push is in the bridge's file | 46 (45 to 46) | 151 (118 to 426) |
| A post is made at the home node, and the push of the first wake for it is in the bridge's file | 32 (31 to 32) | 36 (35 to 89) |
| and the push of the other node's wake, after node peer sync brought the post to the backup node | 32 | 93 (78 to 171) |
| Both nodes have the bridge's `rfed.push` from its own announce, counted from the bridge's start | 40,215 | 40,319 |

- **No bound was lengthened for the link.** Every step the rig bounds at
  5 seconds took 0.6 seconds at most. The megabytes fit too: the start of
  the near node that hands them over is bounded at 10 seconds, as
  `tests/run.py` bounds such a start for its two rounds, and the hand-over
  took 0.58 to 0.71 seconds, 4 to 5 MB a second.
- **One bound is new, and it is no wait for the link:** 60 seconds for the
  bridge's own announce of its `rfed.push`, which leaves Apple's bridge 40
  seconds after its start and Google's after 30 (point 196). It takes the
  same on one computer. It is most of a pass: 52 to 55 seconds with
  Apple's bridge and 43 with Google's, against 45 to 46 on one computer.
  Point 214 tells why the run waits for it.
- **One round trip is about 11 ms.** One request and its answer took 10
  to 12 ms, three requests 27 to 31, and a link with its identify and its
  hello 25 to 30.
- **The times across the link carry Rosetta as well as the link.** The far
  node's own work ran translated. The step with the most of that work in
  it, a message left and its wake sent, took 106 to 160 ms against 9. The
  two were not told apart.
- **The pass with Google's bridge** took much the same, step by step. Its
  first link to the far node took 113 ms, the most of any pass, and its
  bridge's announce came after 30 seconds.
- **The near node's own steps,** which cross no link in either run, took
  the same in both but for the first: a link opened and identified, with
  its hello, took 8 to 10 ms in the passes across the link and 2 ms on one
  computer. Why was not looked into.

### What was met on the way

The points go on from section 8.

**Could not be done as asked:**

213. **The link has no network name and no passphrase, because the Rust
    bridge cannot join a listener that has them.** Reticulum's own access
    code on an interface (`network_name` and `passphrase`) was to guard
    the listener. It was tried in one run (`tests/across.py --access`),
    with a name and a passphrase made for that run on the listener and on
    the three ends.
    - The rig and the near node, on stock RNS, joined, and everything
      between them and the far node worked.
    - The bridge, on the port of Reticulum, did not get through. The far
      node's Reticulum dropped what the bridge sent ("IFAC violation ...
      Missing IFAC flag on packet for IFAC-enabled interface"), and the
      bridge dropped what the far node sent ("inbound_raw IFAC drop").
      The port reads both settings (`reticulum.rs`, lines 1740 to 1742 at
      `d38cbbf`), and the config the bridge wrote for its Reticulum held
      both. Its packets still left without the access code.
    - Why was not looked into: nothing in `Reticulum-rust` is this stage's
      to change.

    So the run leaves them out. For the minute of a pass the listener is
    open to the house network, on a port the system picks. Each pass shows
    from the far node's sockets, and from every connection its listener
    accepted, that the M5 alone joined it. `--access` still puts them on:
    the run then fails where the bridge is to be reached, and takes the
    passphrase out of the configs it leaves in the run's folder.

**To know:**

214. **With its transport off, stock Reticulum can still answer a path
    request in another program's place and name itself as the way, and it
    carries nothing that is sent that way.** That lost the far node's wake
    in two of the first five passes across the link. The node did what 6.3
    says. The fault is not in `rfed/`.
    - **What was seen.** In the far node's log its way to the bridge's
      `rfed.push` was "1 hops away", over the bridge's own connection. A
      second later Reticulum replaced it, "since it was more recently
      emitted", with "2 hops away via" the near node. The node then wrote
      that the wake had left through the bridge. The bridge never got it,
      and no push was written. In the passes that passed, the near node
      had sent the far node the same answer, and the far node had not
      taken it.
    - **How it comes about** (RNS 1.5.2, `Transport.py`):
      1. A path request that an instance cannot answer is still noted
         there as under way, for 45 seconds, whether or not the instance
         runs transport (lines 1862 to 1868). Here that was the rig's own
         question for the bridge's address at the bridge's start, which
         reached both nodes.
      2. A second request for the same address within that time is looked
         at no further. The interface it came on is put on a list of those
         that wait for an answer (lines 1869 to 1884). Here the far node,
         with a wake due through a bridge it had not heard, asked the
         network as 6.3 says, and its question reached the near node as
         well as the bridge.
      3. When the instance next takes in an announce of that address, it
         sends the announce on to each interface on the list, as the
         answer to a path request, with itself named as the next hop
         (lines 2431 to 2455). It does so with its transport off. Where
         the requests come in, the source says: "TODO: Add early filtering
         here for non-transport nodes". Here the near node asked for the
         bridge too, a second after the far node, took in the bridge's
         answer, and sent it on to the far node.
      4. The one that receives it keeps the shorter way it has, unless the
         announce was emitted later than the one it knows (lines 2252 to
         2286). An announce carries its time in whole seconds
         (`Destination.py`, line 283). So the far node took the near node
         for the way exactly when the bridge had answered the near node in
         a later second than it had answered the far node.
      5. An instance with its transport off carries no packet for another.
         The wake went to the near node and ended there, and nothing tells
         the sender.
    - **Tried on purpose,** on one computer: `tests/across_rig.py --near
      --ask` has both nodes ask, the near node in the second after the far
      node. It failed each of three times, in the same place and with the
      same lines in both logs *(it passes since section 10 of this
      report, which checks there what the node now does about it)*. So
      this is not the link's doing. It needs
      two nodes that hear each other's questions about a third program
      that each of them is joined to, which no run before this one had.
    - **How long it lasts** (read from the same lines, not run). Until a
      later announce of the bridge's own reaches the node directly. The
      bridge announces its `rfed.push` 30 or 40 seconds after its start,
      and then every 6 hours (point 196). A node that is misled after
      that first announce loses every wake through that bridge for up to
      6 hours. *(No longer so: since section 10 of this report a wake
      that is not proved drops the path and asks afresh, and in every run
      of this case its second try was proved. Point 231.)*
    - **What the run does.** Both nodes take the bridge's `rfed.push` from
      the bridge's own announce, and neither asks the network for it. That
      is the wait of 30 or 40 seconds in every pass. Each pass checks at
      its end that each node's way to the bridge is the direct one, and
      that neither node's Reticulum sent an announce on as an answer. The
      asking that 6.3 describes stays checked with one node, in
      `tests/bridges.py`.
    - **Where it could arise in use:** two nodes with their transport off
      that are joined to each other and each to the same bridge, when one
      node's question for the bridge reaches the other within 45 seconds
      of an unanswered question there for the same address, and the other
      node then hears the bridge. A transport node that answers for a path
      does carry what is sent that way. Whether a network with transport
      nodes in it can be misled like this was not tried.
215. **No answer of one packet was lost across the link, and across this
    link point 171 has no room to arise.** In each pass 35 answers of one
    packet went from the far node to a device's request, 3 from the far
    node to an offer of the near node's, and 4 from the near node to an
    offer of the far node's: 42 in a pass and 168 in the four passes, and
    every one arrived. The quickest was back after 8.6 ms. Point 171 needs
    an answer that is back within about a millisecond, before the asking
    Reticulum has noted its request. It stays a matter of one computer, or
    of a network far quicker than this one.
216. **For a few seconds in one pass the link was slow.** Right after the
    wait for the bridge's announce, four steps in a row took about half a
    second each: they are the most in the table above. Reticulum measured
    a round trip of 331 ms for a link the far node opened to the near node
    in those seconds, where it measured 8 to 14 ms otherwise. In the other
    two passes with Apple's bridge the link opened at that point measured
    36 and 71 ms, and with Google's bridge 10. All of it is far inside 5
    seconds. Both computers are on Wi-Fi. What slowed the link was not
    looked into.

### What is not proven

- **An app.** Every device is scripted, on the M5.
- **A real push.** The bridge ran with `write_pushes_to`.
- **LoRa, or any slow link.** This link is Wi-Fi in one house, with a
  round trip of 8 to 14 ms.
- **Distance beyond one house.** One network, with no router between the
  two computers, no address translation, and nothing over the internet.
- **Load.** One device at a time and a handful of items. The megabytes
  went one way only, from the near node to the far node, 2.97 MB once in
  each pass.
- **A pass of more than a minute.** Nothing was left running across the
  link for hours.
- **A link that breaks.** No check cut the link between the two computers
  in the middle of a step.
- **The access code with a bridge** (point 213).
- **Transport nodes.** No program ran Reticulum's transport. What point
  214 tells was seen and tried only among programs with their transport
  off, and with the timing forced only on one computer. *(Since section
  10 of this report it was forced across the two computers too: point
  233.)*
- **The far node not translated.** On the M1 it ran under Rosetta. The
  node has run natively only on the M5.
- **The old-version node, or more than two nodes,** across a link.

## 10. Every wake is proved, and a wake that is not proved has three tries

Written on 2026-11-23. Section 9 ended with wakes that were lost with
nothing at the node to show it (point 214), and a wake was the one thing
the standard sent with no acknowledgement. It was decided the same day that
it gets one, since a node should know when a packet is dropped: exponential
back-off, three tries at most, and a fresh look for a path after the first
failure, built into the node and the push bridges. The standard has it at
`a63d7e7`: section 6.3 from "The proof." on, the proof at a bridge in 6.4
and at a device in 6.5. It is the one decided exception to the rule that a
send which fails is not sent again, and it holds for wakes alone.

This section tells what was built, each check with its times, how 6.3 was
read where it is silent, and what is not proven. Nothing in
`RFed-spec-next` or in Reticulum-rust was changed. No app ran, no real
push was sent, nothing of production or of the NAS was touched, and
nothing was deployed or pushed.

**One thing is built differently from 6.3 as it stands at `a63d7e7`.** The
writer of the standard read the build against stock RNS and
asked for one more check: the node as a program on a shared Reticulum
instance. That check showed that a node which asks the network at the
moment it drops the path is answered from the very path it dropped, and
then loses all three tries with the network never asked. So the node
drops the path at the first failure and asks only when the wait before
try 2 is over. The part "The node as a program on a shared instance"
below tells it (points 235 to 237), and the writer brings 6.3 up to date
from it.

### What was built

**The node** (`rfed/wakes.py`, and one line of `rfed/node.py`). These are
the steps as built. They are 6.3's, but for the moment at which the
network is asked after the first failure:

    T = the time Reticulum gives try 1 for its proof

    try 1:  send the wake, asking Reticulum for its proof
        the proof comes             ->  the wake is done
        Reticulum reports no proof  ->  log it; drop the path to the relay
    try 2:  when T has passed since that failure and a path is known,
            send the wake in a new packet, asking for its proof
        Reticulum reports no proof  ->  log it
    try 3:  when 2T has passed since that failure,
            send the wake in a new packet, asking for its proof
        Reticulum reports no proof  ->  log "not delivered"; give the wake up

    whenever a wake has no path to its relay (as it comes due, or when a
    wait is over):
        ask the network for one, and go on when it is known
        none in Reticulum's own time for a path request
                                    ->  log "not delivered: no path"; give the wake up

- **Every wake packet keeps Reticulum's receipt.** "Proved" and "no proof"
  are Reticulum's two calls on that receipt and come from nowhere else
  (point 217).
- **The node sets no time of its own.** T is the time Reticulum gave try
  1: 12.0004 seconds to a relay one hop away on these interfaces, 18.0004
  for two hops. The two waits are T and twice T, each counted from the
  failure before it, with no random part. The wait for a path is bounded
  by Reticulum's own time for a path request, 15 seconds here (point 220).
- **After the first failure** the node drops the path (point 219). It asks
  the network afresh when the wait before try 2 is over, and try 2 goes
  when the answer is in (point 236). After the second failure it keeps the
  path it has.
- **Nothing is handed to Reticulum with no path known,** at any try. A
  wake that comes due with no path, or for a bridge whose key the node
  does not have, waits while the network is asked, and its first packet is
  its try 1 (point 221). Where the key the node knows for a bridge address
  does not make it an `rfed.push` address, nothing is sent and the wake is
  given up, as before.
- **One thread, and nothing that runs while no wake is unfinished** (point
  222). No request and no callback of Reticulum's waits for a wake, as
  before: each only leaves a note for the wake thread.
- **Each try that is not proved, and each wake given up, is in the log
  with its relay,** at a level a node shows by default (point 226). A wake
  given up is never sent later, and nothing else follows from it: the
  relay stays, and the item waits for the device.
- **A wake that is not finished is in memory only.** A node that stops
  forgets it and sends none at its next start (point 229).
- **Nothing more:** no setting for the number of tries, no count for a
  relay, no list of relays that failed, nothing on disk.

`rfed/wakes.py` grew from 179 lines to 418. Sections 6.1 and 6.2 in it are
as they were.

**The two Rust bridges** (`RFed-rust`, branch `push-new-form`, commit
`51adf14`, "Push bridges: rfed.push proves every packet that reaches it").
Each bridge sets its `rfed.push` to prove all, with one call where the
address is made (`set_proof_strategy(PROVE_ALL)`, in
`apns-bridge/src/bridge.rs` and `fcm-bridge/src/bridge.rs`). The port of
Reticulum under the bridges has that setting and proves by it, and
nothing in Reticulum-rust was changed. Nothing else changes at a bridge:
its old addresses prove nothing (since `0c5bf8e` the old removal address
proves all as well: section 12), and it does not look whether it has seen
a wake before. The rest of the commit is comments, and a sentence in the
Google bridge's README. The branch is unmerged and not pushed, as before.
(The commit was first made as `9e1217e`. Its message said that a node
sends a wake again "three times at most", which reads as four packets.
The message was put right, the tree is the same, and the bridges were
built again from `51adf14` before the runs that are counted here.)

**The checks' own tools** (`tests/`). No app is part of this stage.

- **The stand-in bridge** (`tests/bridge.py`) sets its `rfed.push` to
  prove all. A check can tell it to prove nothing, or to leave its next n
  packets unproved. It writes its push either way.
- **A scripted device that hosts its wake address** sets it to prove all
  (6.5), and can be told the same two things (`tests/device.py`).
- **A line that keeps what passes.** A stand-in or a Rust bridge can join
  the node through a line of the rig's that keeps every packet from either
  side. A check reads the wake packets, the proofs and the path requests
  from the line itself, and not from what either end says. The line can be
  cut, and can go dead right behind the next packet. A dead line tells
  neither end that the other has gone, so a relay can be stopped behind it
  while the node keeps its path.
- **`tests/run.py`:** the new runs `tries` and `shared`. `through_a_bridge`
  and `no_path`, which `tests/bridges.py` runs against each Rust bridge
  too, check the proof, and that a wake with no path waits.
- **A shared instance** (`tests/shared.py`): a stock Reticulum in a process
  of the rig, with an instance name and two ports of the run's own on
  127.0.0.1. It holds the interfaces the node otherwise has, and the node
  of the run `shared` joins it as a program does. Nothing of RFed is in
  it, and no RNS utility is used.
- **`tests/bridges.py`:** the proof at each Rust bridge, a wake whose
  proof is lost, and the old addresses.
- **`tests/stock.py`:** four checks of what the tries lean on in stock
  RNS, with no RFed code in between. Its own addresses now come up two a
  second at most (point 234).
- **`tests/across_rig.py` and `tests/across.py`:** the proof in each part
  of the two-computer run, and `--ask`, the case of point 214 with what
  the node now does about it.

### What the tested bridges were built from

Built on the M5 in `push-build/`, as in section 8, from clones of the four
repos. Each program says what it was built from, and the rig writes that
into every run.

| Program | Built from |
|---|---|
| The two bridges | `RFed-rust` `51adf14` (branch `push-new-form`), the clone clean at that commit |
| The two unchanged bridges, for the database check | `RFed-rust` `e20c938` (`main`), as in section 8 |
| Under all four | `Reticulum-rust` `d38cbbf`, `LXMF-rust` `4e1b396`, `app-links` `8dc3578`, as in section 8 |
| The old-version node | the M5's build of 2026-10-18, as in section 8. Not rebuilt |
| The Python node | `rfed/` as at RFed-python `3f846a1` |
| The device | scripted, on stock RNS 1.5.2 and LXMF 1.1.1 |

Each bridge says `51adf14d778f` for itself when asked (`--build`), and
the clone it was built from is clean at that commit. The bridges' own unit
tests pass as before, 44 at Apple's bridge and 39 at Google's. Nothing was
built on the M1.

### The checks

Every time in these checks is Reticulum's own, as stock RNS 1.5.2 gives
it: no check sets the time of a receipt or a constant of Reticulum's. So
the run of a wake that is never proved takes its 73 seconds.

| Program | Checks before | Now | Time now |
|---|---|---|---|
| `tests/run.py`, whole (25 runs; the new runs `tries` and `shared` are 20 and 7 of its checks, and `wakes` has one more) | 835 | 863 | 1,380 s (23 minutes) |
| `tests/bridges.py`, whole | 207 | 219 | 229 s |
| `tests/stock.py` | 39 | 43 | 224 s |
| `tests/across_rig.py --near`, one pass | 42 | 46 | 46 s (35 with Google's bridge) |
| `tests/across.py` from the M1, one pass | 47 | 51 | 55 s (45 with Google's bridge) |
| `tests/across_rig.py --near --ask`, one pass | it failed, on purpose | 48 | 44 to 46 s |

The new checks passed three times in a row on the M5: two rounds of
`tests/stock.py`, `tests/run.py --only tries shared wakes bounds`,
`tests/bridges.py --only apple-new google-new apple-old google-old` and
`tests/across_rig.py --near` (43, 135, 191 and 46 checks), and a third
round as the whole suites (43, 863, 219 and 46). None failed. All of it
ran from the code as it is committed, after the change of the order told
above; two earlier rounds with the first order had passed as well (43,
128, 191 and 46 checks, twice) and are not counted.

By the ten cases of the task, and an eleventh that was asked for later:

1. **Proved at once.** Shown from what the node did: it writes "left ...
   try 1" when it hands Reticulum the packet, and "was proved ... try 1"
   only from Reticulum's own call on that packet's receipt, which
   Reticulum makes once it has checked the proof.
   - **Straight to a device** (`tries`, and each pass of the two-computer
     run): one packet arrives at the wake address, which a scripted device
     hosts and has set to prove all, and the node writes that the wake was
     proved at its first try. In the passes of the two-computer run the
     proof came after 1 ms on one computer, and after 10 to 13 ms across
     the two.
   - **Through the stand-in** (`tries`, `wakes`): one packet for its
     `rfed.push` passes the line, one proof comes back and names that
     packet's hash, one push is written.
   - **Through each Rust bridge** (`tests/bridges.py`): the wakes are read
     from the line between the node and the bridge. Each is one packet, and
     the port of Reticulum under the bridge sent one proof for each, which
     names the packet's hash and came after it. A proof's data is a
     signature of 64 bytes, as stock Reticulum sends it. Stock RNS at the
     node took each, and one push was written for each (point 230).
2. **A relay that takes the packets and proves none** (the stand-in, told
   to prove nothing; it writes its push all the same). Three packets pass
   the line, each a new one with a hash of its own, and no fourth: none had
   come a second after the wake was given up, and none in the half minute
   for which the run's last case then watches the same line. The node
   writes two notices
   and then, as a warning, "was not delivered through the bridge ...: none
   of its 3 tries was proved". The times are below. The relay is still
   registered afterwards, and the message waits: the device's next hello
   counts it.
3. **The case that lost wakes in the two-computer run** has its own part
   below.
4. **A relay that has gone.** The node has the relay's path. Then the line
   to the relay goes dead and the relay is stopped, so nothing tells the
   node's Reticulum, and nobody answers for the relay. One packet leaves
   the node. When Reticulum reports no proof, the node drops the path.
   When T has passed it asks the network: one path request passes the
   line. No answer comes, and when Reticulum's time for a path request is
   over the node writes "was not delivered: no path to the bridge ... came
   in the 15 s Reticulum gives a path request (1 of its tries had left)".
   That is 27 seconds after the failure, T and the 15, and 39 after the
   packet. No second packet left the node.
5. **No path as the wake comes due.**
   - **(a) The relay can be reached.** Checked as the first wake after the
     restart of a node that runs no transport, whose Reticulum kept no
     path. The node writes that the wake waits and that the network was
     asked; Reticulum writes that it has the path; and only then the node
     writes "left ... try 1". The wake is proved, and one packet arrived.
     `wakes` has the same for a bridge whose announce the node has not
     heard, with the stand-in and with each Rust bridge: the answer brings
     the path and the key together.
   - **(b) Nobody answers.** The wake address is hosted nowhere. The node
     asks once, on each of its interfaces, and hands Reticulum no packet at
     all: none for that address came from the node on any of four lines.
     After 15 seconds it writes "was not delivered: no path ... (0 of its
     tries had left)".
6. **The packet arrived and its proof did not.**
   - **With the stand-in,** told to leave its first packet unproved: two
     packets leave the node, one proof comes back, for the second, and the
     wake is done. Two pushes are written, with one id.
   - **With each Rust bridge:** the line goes dead right behind the wake's
     packet, so the bridge has the wake and its proof finds no way back.
     Half a second later the line is back. Reticulum at the node reports
     no proof, and the node drops the path. When T has passed it asks, has
     the bridge's answer, and sends the wake again as a new packet, which
     is proved. The bridge sent a proof for each of the two packets, and
     wrote two pushes with one `id`, the same collapse id, and wakes that
     open to the same thing (point 228).
7. **One wake's failure and the others.** Wakes come due for one relay, a
   stand-in that proves, every 1.2 seconds. One of them is left unproved.
   - While that one is out, each of the 9 others goes at once and is
     proved: a wake that waits for its proof holds up no other.
   - A second before Reticulum's time for that proof is over, the line to
     the relay goes dead, so that a wake that asks then gets no answer at
     once. The failure is reported, and the node drops the path. Two wakes
     come due meanwhile: each finds no path, asks, and waits, and no
     packet for the relay leaves the node, on that line or on any other.
   - The line is back. The next wake that comes due asks, the relay
     answers, and the three that waited go, each as its try 1, and are
     proved.
   - The wake that was not proved goes again as its try 2 when T has
     passed. A path is known by then, the one the other wakes' asking
     brought, so it asks nothing itself. It is proved. Every wake arrived:
     a push for each of the 13, and two with one id for the one that was
     sent twice.
   - The node asked the network for that relay three times: once for each
     wake that came due and found no path (point 221).
8. **A node that stops with a wake unfinished.** One wake is out and
   unproved when the node is told to stop. The node writes "1 wake(s) were
   not finished. They are forgotten: none is sent when the node starts
   again", and its store has no table that could hold a wake. Started
   again, it writes no line about that wake, no further packet for the
   relay comes from it, and no further push is written, 27 seconds after
   the wake's first packet, which is past the time its second would have
   gone. The item is still there: the device's next hello counts it, and
   the device fetches it.
9. **The old forms.** A packet in an old form to an old address of a
   bridge gets no proof. The rig keeps Reticulum's receipt of every packet
   it sends a bridge itself. In the runs of the old forms it sent 48
   packets straight to the old addresses of Apple's bridge and 32 to those
   of Google's, and Reticulum reported no proof of any, each when its 12
   seconds were over. In the runs of the new form all 34 packets it sent
   to each bridge's `rfed.push` were proved, wakes for an address the
   bridge does not know and packets of other forms among them, and of the
   8 it sent to the old addresses none was. The four suites pass whole,
   with the counts above.
10. **The two-computer run from the M1** has its own part below.
11. **The node as a program on a shared instance** (`shared`) has its own
    part below. It was asked for after the first ten had passed.

`tests/stock.py` has four more checks of what the tries lean on in stock
RNS, with no RFed code in between:

- A packet to an address that is set to prove all: Reticulum keeps a
  receipt and gives it its time for the first hop and 6 seconds for each
  hop (12.0004 s here), and calls the receipt's delivery callback when it
  has the proof, 4 ms after the packet left.
- `drop_path`: right after the call Reticulum still says that it has the
  path, and has none 75 to 88 ms later, at its next look at its tables.
- Asked afresh, the address's host answers with a new announce, Reticulum
  hands it to the program's announce handler, and the next packet is
  proved.
- A packet to an address that proves nothing arrives all the same, and
  Reticulum calls the receipt's timeout callback when its time is over,
  12.97 to 13.00 s after the packet left. Its time for a path request is
  15 s.

The folders of the counted runs are on the M5 under `tests/runs/`, each
with `result.json` and each node's output:

- round 1: `stock-20261123-200056`, `rfed-20261123-200440`,
  `bridges-20261123-200718` and `across-20261123-201047`;
- round 2: `stock-20261123-201134`, `rfed-20261123-201519`,
  `bridges-20261123-201757` and `across-20261123-202131`;
- round 3, the whole suites: `stock-20261123-202218`,
  `rfed-20261123-202603`, `bridges-20261123-204903`,
  `across-20261123-205253` and, with Google's bridge,
  `across-20261123-205340`;
- the forced case on one computer: the six from `across-20261123-205416`
  to `across-20261123-205802`;
- the runs from the M1: the rig's part in the seven from
  `across-20261123-205850` to `across-20261123-210409`, and the M1's own
  results on the M1, in `across-20261123-205848` to
  `across-20261123-210407`;
- the node on a shared instance with the first order:
  `rfed-20261123-194821`, and without the node's own note of the drop:
  `rfed-20261123-195140`.

### The times

Seconds, over the three rounds on the M5, with a relay one hop away. The
node's own count is what it writes in its log; the line is the rig's line
between the node and the relay. The column "6.3 says" is 6.3 at `a63d7e7`,
which has the node ask at the failure; where the new order moves a time,
the row says so.

| What | 6.3 says | Measured |
|---|---|---|
| T: what Reticulum gave try 1 for its proof | 12 | 12.0004 |
| Reticulum's report of no proof, after the packet left | | 12.01 to 12.83 (12.97 to 13.00 in `tests/stock.py`) |
| Try 2 after the report for try 1, by the node's own count | not before T | 12.010 to 12.015 |
| Try 3 after the report for try 2, by the node's own count | not before 2T | 24.008 to 24.011 |
| The second packet on the line, after the first | about 25 | 24.04 to 24.06 |
| The third packet on the line, after the first | about 60 | 60.84 to 60.88 |
| The wake given up, after it came due | about 75 | 72.94 to 73.00 |
| A relay that has gone: given up, after the failure | 15; with the new order T and 15, so 27 | 27.011 to 27.017 |
| and after the wake's one packet | about 27; with the new order about 39 | 39.03 to 40.04 |
| No path as the wake comes due: given up | after 15 | 15.003 to 15.010 |
| The proof lost once (stand-in): try 2 after the report | not before T | 12.011 to 12.013 |
| The proof lost once (each Rust bridge): try 2 after the report | not before T | 12.008 to 12.015 |
| The proof lost once (node on a shared instance): try 2 after the report | not before T | 12.019 to 12.020 |

- **Neither wait has a random part.** Try 3 left within 11 ms of twice T
  after the report. Try 2 leaves when T has passed and the answer to the
  node's question is in: within 20 ms of T here, where the relay is on the
  same computer.
- **Reticulum's report comes up to a second and a quarter after T,**
  because it looks at its receipts once a second (point 217). So the
  second packet may leave 24 to 25.25 seconds after the first and the
  third 60 to 62.5, and a wake that is never proved is given up 72 to
  75.75 seconds after it came due (point 232).
- **With two hops T is 18.0004 seconds.** The forced case below has it.

### The case that lost wakes in section 9 (point 214)

In section 9 a node could be misled about its way to a bridge. Its
Reticulum took another node for the way, that node carries nothing, and
every wake sent that way was lost, with nothing at the node to show it.
`tests/across_rig.py --near --ask` forces it on one computer: both nodes
ask the network for the bridge, the near node in the second after the far
node. Before this stage that run failed each of three times.

The same run now passes, and it checks what the node does about it. In
every run:

1. **The far node is misled.** When its wake comes due its way to the
   bridge's `rfed.push` is "2 hops away via" the near node, and the near
   node's log has the line with which it sent the bridge's announce on
   ("answering waiting discovery path request").
2. **Try 1 goes that way and is lost.** Reticulum gave it 18.0004 seconds
   for its proof, since the way has two hops, and reports none.
3. **The node writes the notice and drops the path.**
4. **When T has passed since the failure, the node asks the network.** The
   bridge answers, and the far node's Reticulum has "1 hops away" again,
   over the bridge's own connection.
5. **Try 2 goes the direct way when the answer is in, and is proved.** One
   push is written, with the wake's id.

Each outcome, with the code as built:

| Run | T | Try 2, after the failure | The wake done, after its first packet |
|---|---|---|---|
| One computer, Apple's bridge, 1 | 18.0 s | 18.008 s, proved | 36.5 s |
| One computer, Apple's bridge, 2 | 18.0 s | 18.011 s, proved | 36.4 s |
| One computer, Apple's bridge, 3 | 18.0 s | 18.015 s, proved | 36.9 s |
| One computer, Apple's bridge, 4 | 18.0 s | 18.015 s, proved | 37.0 s |
| One computer, Apple's bridge, 5 | 18.0 s | 18.015 s, proved | 36.1 s |
| One computer, Google's bridge | 18.0 s | 18.006 s, proved | 36.1 s |
| Across the two computers, Apple's bridge, 1 | 18.0 s | 18.064 s, proved | 36.5 s |
| Across the two computers, Apple's bridge, 2 | 18.0 s | 18.078 s, proved | 36.6 s |
| Across the two computers, Apple's bridge, 3 | 18.0 s | 18.138 s, proved | 36.5 s |

So nine of nine, and in none was the fresh answer the wrong one. One push
was written in each.

A pass on one computer is 48 checks and one from the M1 is 53, and none
failed. Over each pass the near node sent one announce of the bridge on to
the far node: the one that misled it. Eight more runs on one computer,
made with the first order, where the node asked at the failure, ended the
same way: try 2 went 18.005 to 18.011 s after the failure and was proved.

**Why the fresh answer was the right one here** (read from both nodes'
logs of these runs, and from RNS 1.5.2):

- When the far node asks, 18 seconds after it dropped the path, its
  Reticulum has no path to the bridge at all, so it takes the first
  announce of the bridge that comes.
- Its question reaches the bridge and the near node.
- The bridge answers on the connection the question came on, with a new
  announce, one hop away. That is the one the far node takes.
- The near node cannot answer. It has the bridge's path for its own use,
  but an instance with its transport off gives no path from its table, and
  it writes "Ignoring path request ... no path known". It sends the far
  node nothing more, because it takes in no announce of the bridge
  afterwards: the bridge's answer went to the far node alone.

**When it would be wrong again** (read, not seen). Point 214 needs two
things to come together, and both would have to happen again after the
fresh question:

- a question of the far node's for the bridge that reaches the near node
  while it has an earlier question for the bridge noted, whoever asked
  that one. It keeps such a note for 45 seconds, or until it takes in an
  announce of the bridge. The fresh question of a second wake, a moment
  after that of a first, would be one; and
- after it, an announce of the bridge that the near node takes in: the
  answer to a question of the near node's own, or the bridge's own
  announce every 6 hours.

Then the near node would send that announce on. The far node would take
it where it has no path at that moment, or where the announce was emitted
in a later second than the one its path came from. Tries 2 and 3 of a wake
would then both go the wrong way, since the path is dropped after the
first failure only. That wake would end "not delivered" after its three
tries, and say so in the log. The next wake begins with its own three
tries and its own fresh question. So a node that is misled no longer
loses wakes without a word, and the cases seen here cost one try and
twice T, 36 seconds, each. Whether a node can stay misled for longer than
one wake was not seen, and is not ruled out.

### The node as a program on a shared instance

Every run before this one gave the node a Reticulum of its own. A node
can also be a program on a shared instance: another process on the
computer holds the interfaces, and the node's Reticulum joins it and has
none. The writer of the standard read `rfed/wakes.py` against
RNS 1.5.2 and expected the wakes of such a node to fail in one case, so
it asked for case 6 again that way: the stand-in bridge leaves the wake's
first packet unproved, and nothing is wrong with the path.

**How it is run** (`tests/run.py --only shared`, on the M5, 127.0.0.1
only). `tests/shared.py` is a stock Reticulum that comes up as a shared
instance in a process of the rig, with the interface the node otherwise
has and with ports of the run's own. The node is started with the same
Reticulum config folder and so joins it. The run checks that this is so:
the node's process listens nowhere, and every connection it holds is to
the shared instance. The bridge joins the shared instance's interface
through the rig's line, which keeps every packet. So what is read from
the line is what left the shared instance, and what came back to it.

**With the order of 6.3 at `a63d7e7`, the wake was lost** (the run of
19:48, kept as it was seen). The node asked the network at the moment it
dropped the path.

| When | What happened |
|---|---|
| 19:48:23 | Try 1 leaves. The bridge has it, writes its push, and proves nothing. |
| 19:48:35 | Reticulum reports no proof. The node drops the path, which drops it at the shared instance, and asks. The shared instance writes "Answering path request ..., path is known": it answers from the path it was just told to drop. |
| 19:48:36 | The shared instance takes the path out ("timed out and was removed"). No path request left it: on the line there is none. |
| 19:48:51 | The node heard no answer, since its own Reticulum had that announce already. When Reticulum's time for a path request is over (15.014 s after the failure) its own table still has the path, so try 2 leaves. The shared instance has no path for it and drops it. |
| 19:49:03 | Reticulum reports no proof of try 2. |
| 19:49:27 | Try 3 leaves, 24.010 s later, and ends at the shared instance too. |
| 19:49:40 | "was not delivered ...: none of its 3 tries was proved" |

On the line: one packet for the bridge, no proof, no path request. The
bridge wrote one push. So the reading was right, in every step. The
network was never asked, and two of the three tries never left the
computer.

**As built, the wake arrives.** The node drops the path at the failure and
asks nothing then. When T has passed it asks. By then the shared instance
has the path no longer, and passes the question on to the network: one
path request for the bridge left it, 12.014 s after the failure. The bridge
answers with a new announce, the node's own Reticulum takes it, and try 2
goes 12.02 s after the failure and is proved. Two packets left the shared
instance and one proof came back, for the second. The bridge wrote two
pushes with one id.

**The node's own table keeps the path, so the node's own note of the drop
stays** (point 219). `drop_path` in a program on a shared instance tells
the shared instance and leaves the program's own table as it is. The
node was run once without its note, to see whether the new order makes it
needless: try 2 then left unasked when T was over, 12.012 s after the
failure, since the node's own Reticulum still said that it had the path.
The shared instance had none and dropped the packet, and try 3 went the
same way. With the note the node takes the relay to have no path, and
asks.

**The first wake after the node alone is started again.** The run stops
the node and starts it again while the shared instance runs on. The
node's own Reticulum then has no path to the bridge, and the shared
instance has one. The wake waits and the node asks; the shared instance
answers from its own table and asks the network nothing; try 1 goes when
that answer is in, and is proved. That is the usual case for a program
on a shared instance, and it is the same answer from the table that lost
the wake above. There the table had just been told to drop the path.

**What this run does not show.** One bridge, one hop from the shared
instance, on one computer. The other cases of `tries` were not run on a
shared instance, and "What is not proven" has what was read for them.

### The two-computer run again

From the M1, under the rules of section 9: one node process there, in
folders of the run under the system's folder for temporary files, and
everything else on the M5. Nothing was built on the M1, and no RNS
utility, device, bridge or second node ran there.

| Run from the M1 | Checks | Time |
|---|---|---|
| Apple's bridge, 1 | 51, none failed | 55.4 s |
| Apple's bridge, 2 | 51, none failed | 55.3 s |
| Apple's bridge, 3 | 51, none failed | 54.8 s |
| Google's bridge | 51, none failed | 44.9 s |
| The forced case (`--ask`), three times | 53 each, none failed | 53.7 s each |

- **Every wake of the far node is proved across the link.** The far node
  runs on the M1; the device that hosts its wake address, and the bridge,
  run on the M5. The far node's Reticulum, stock RNS, took the device's
  proof after 10 to 13 ms, and the proof that the port of Reticulum under
  each bridge made after 8 to 45 ms, over the four passes. On one computer
  each came after 1 ms.
- **The case of point 214 can be forced across the two computers too**
  (point 233): it was, in each of three runs, and each ended with try 2
  proved. So it is not a thing of `--near` alone.
- **A pass is 51 checks where section 9 had 47:** the proof of the wake
  straight to a device at each node, the proof at the bridge, and that
  each node's wake for one post is proved by itself.
- **What it cost the M1.** The far node held 56 to 62 MB and used a
  second and a half of processor time in each run. The computer's load
  averages over a minute were 1.3 to 2.0 while the seven runs went, one
  after the other.
- **Left behind: nothing.** Each run checks at its end that the far node
  is stopped, that its folders are deleted, that nothing listens where it
  listened, and that nothing of the run still runs on the M5. After the
  last one no process of a run was left on either computer.

### What was read one way, and what was found

Points 217 to 229 are readings of section 6.3 where it is silent or leaves
a choice. Points 230 to 234 are what the checks found. Points 235 to 237
are the check that was asked for later, and what it changed.

217. **T is read from the receipt of try 1, and "no proof" is Reticulum's
     call and nothing else.** Reticulum gives each packet's receipt its own
     time for a proof when the packet is sent: its time for the first hop
     and 6 seconds for each hop of the path it has then. It has no getter
     for that time, so the node reads the receipt's attribute `timeout`
     (section 5), once for each wake. Both waits of the wake go by that T,
     also where the path it then has is shorter or longer; for the proof of
     tries 2 and 3 Reticulum gives its own time, by the path each goes by.
     "No proof" is the receipt's timeout callback. Reticulum makes that call
     when the time is over, and also for a receipt it ends early because it
     holds more than 1,024: the node treats both the same. Reticulum looks
     at its receipts once a second, so its report comes up to a second and a
     quarter after T is over (measured: 12.01 to 13.00 s after a packet
     left, with T 12.0004).
218. **"A path is known" is learnt from an announce handler, which is
     registered only while a wake waits for a path.** When the first wake
     comes to wait, the node registers a handler with Reticulum
     (`Transport.register_announce_handler`, which is documented), with no
     filter and with path responses. Reticulum then calls it for every
     announce it takes in, after it has written the path. The handler does
     one thing: where a wake waits for that address, it tells the wake
     thread. When the last wake that waited has gone on or is given up,
     the node takes the handler away again
     (`Transport.deregister_announce_handler`, documented).
     - **Why this and not `Transport.await_path`:** that call looks every
       50 ms inside and holds a thread for each wake that waits.
     - **Why no filter:** one handler then serves both kinds of relay, a
       device's wake address and a bridge. And an address that a device
       named as its bridge and that is no `rfed.push` address is found out
       as soon as its announce is in, not only when the time for the path
       request is over.
     - **Why not registered for good:** Reticulum starts a thread of its
       own for each call of a handler. With no filter that would be one
       short thread for every announce the node ever takes in, whoever's
       it is, to look an address up in an empty table.
     - **What the registering costs:** the wake is noted as waiting and
       the handler is registered before the network is asked, so the
       answer finds both. An announce of the relay that Reticulum takes in
       in the instant between the node's look for a path and the
       registering is not passed on (it was not forced; see "What is not
       proven"). And Reticulum's `deregister_announce_handler` runs
       Python's garbage collector each time, which the node so does once
       when the last wake that waited goes on.
     - The answer to the node's own question is not held back by
       Reticulum's ingress control (point 234).
     - No check sees the handler come and go: that is read from the code.
219. **The node notes a dropped path itself, until it hears of the relay
     again.** `Reticulum.drop_path` (not documented: section 5) is what
     RNS's own `rnpath -d` calls. What it does depends on where the node
     runs.
     - **With a Reticulum of its own,** the call marks the path as over,
       and the path is gone at Reticulum's next look at its tables, up to
       a quarter of a second later (`tests/stock.py` measures it). In that
       time `has_path` still says yes.
     - **As a program on a shared instance,** the call tells the shared
       instance, which does the same, and leaves the node's own table as
       it is. There `has_path` goes on saying yes (seen in the run
       `shared`: point 236).

     So the node keeps the address of a relay whose path it dropped. It
     takes that relay to have no path until a wake waits for it and
     Reticulum hands the node an announce of that address, or until
     Reticulum's own time for a path request is over for the wake that
     asked. From then on Reticulum's own table says what there is. The
     note is in memory, and ends at the latest with the last wake that
     waits for that relay. Without it a wake would go out
     on the path that had just failed: another wake for the same relay in
     that quarter second, and on a shared instance try 2 of the same wake.
     By reading, a packet sent on a path that is marked as over also makes
     Reticulum keep that path, where it has more than one hop.
220. **The bound on waiting for a path is the one Reticulum's own path
     discovery takes:** the larger of `Transport.PATH_REQUEST_TIMEOUT` (15
     seconds; not documented: section 5) and
     `Reticulum.get_medium_path_timeout()` (documented; 6.0008 seconds on
     these interfaces). When that time is over the node looks once more
     whether a path is known, and gives the wake up only if none is. The
     log line of a wake given up so says how many of its tries had left.
221. **A wake that comes due with no path waits for one, and its first
     packet is try 1** (the reading given with the task; before this stage
     such a wake was dropped at once). Each wake asks for itself: three
     wakes that find no path to one relay are three path requests. A wake
     whose first try failed asks when its wait before try 2 is over,
     unless a path is known by then, which another wake's asking may have
     brought (case 7). Point 53 said that nothing spaces the asking, and
     that still holds. A wake does not ask again while its own asking is
     under way. Each wake also drops the path at its own first failure,
     whoever's asking brought that path. Where a second wake's first try
     fails after the first one's asking has brought a new path, the second
     drops that path too: one more asking and, as far as the checks show,
     no loss.
222. **Nothing runs while no wake is unfinished.** One thread handles every
     wake. It waits on a queue for the next thing: a wake that comes due,
     one of Reticulum's two calls on a receipt, an announce for an address
     a wake waits for. The waits (T, twice T, and the bound of point 220)
     are one-shot timers in one list, ordered by when they end, and the
     thread's wait on the queue ends with the first of them. A timer whose
     wake is done is thrown away when it comes up. With no wake unfinished
     the list is empty, no handler is registered with Reticulum (point
     218), and the thread waits on the queue with no end time. There is no
     thread for each wake and nothing that looks at the unfinished wakes
     every so often.
223. **A packet that Reticulum cannot send at all** (`Packet.send` returns
     false, and there is no receipt): the wake is given up at once and the
     log says so, as a warning. With no receipt there is no time of
     Reticulum's to wait by, and the node has none of its own. This was not
     made to happen in a check: with a path known, stock RNS returns a
     receipt.
224. **When a wait is over and the relay has no path,** the node asks the
     network, with Reticulum's time for a path request as the bound, and
     the try goes when the answer is in. Before try 2 that is the usual
     course, since the path was dropped. Before try 3 it happens where the
     path was lost again in between. So the bound of point 220 holds for
     each asking, not for the wake as a whole.
225. **A proof that comes after Reticulum has reported none** cannot reach
     the node: Reticulum has let the receipt go by then, and drops the
     proof. The wake is tried again, and the relay gets it twice. That is
     the case 6.4 names (two pushes with one id), and it was checked with
     a proof that was lost outright.
226. **The log's words and levels.** A try that is not proved is a notice;
     a wake given up is a warning. Both name the wake address, the first 8
     hex digits of the item's hash, and the relay, and a node shows both at
     Reticulum's default log level. A wake that leaves, one that is proved,
     and one that waits for a path are lines at "verbose", so a node that
     runs at the default level writes nothing for a wake that is proved at
     once. The lines:

         A wake for <wake address> (item 1a2b3c4d) was not proved, through
           the bridge <address>: try 1 of 3, for whose proof Reticulum gave
           12.000 s. The path to the bridge <address> is dropped. Try 2
           goes when 12 s have passed and a path is known: with none known
           then, the network is asked
         ... was not proved, ...: try 2 of 3. Try 3 goes when 24 s have
           passed
         ... was not delivered through the bridge <address>: none of its 3
           tries was proved
         ... was not delivered: no path to the bridge <address> came in the
           15 s Reticulum gives a path request (1 of its tries had left)

227. **A device with two relays:** the wake tries for each relay by itself.
     One relay's proof does not end the tries at the other, and one relay's
     failure does not touch the other.
228. **Every try carries the same `id`, in a new packet.** Through a bridge
     the wake inside is encrypted to the alias anew for each try, so no two
     tries are the same bytes. The bridge writes a push for each, with the
     one `id`.
229. **A node that stops says how many wakes it forgets,** as one notice.
     The task did not ask for the line. It is there so that a node's log
     shows that wakes were under way when it stopped.
230. **The port of Reticulum under the Rust bridges proves as stock RNS
     does, and stock RNS at the node takes its proof.** The task said to
     stop if it did not, and it did. One call at each bridge sets
     `rfed.push` to prove all; nothing in Reticulum-rust was changed. Read
     from the line, each proof names the hash of the packet it proves,
     came after that packet, and carries 64 bytes of data, a signature,
     which is the form stock Reticulum sends by default. A wake for an
     address the bridge holds no token for is proved like any other, as
     6.4 says. The old addresses prove nothing: Reticulum at the rig
     reported no proof of any packet it sent straight to them.
231. **The case of point 214, forced: in every run try 1 was lost and try
     2 was proved.** Nine runs with the code as built, six on one computer
     and three across the two. Eight more with the
     first order, where the node asked at the failure, ended the same
     way. The part above tells each, why the fresh answer was right, and
     what would make it wrong again.
232. **The times are Reticulum's.** To a relay one hop away T was 12.0004
     seconds in every run, and Reticulum's time for a path request 15.
     Since Reticulum looks at its receipts once a second, the second
     packet may leave 24 to 25.25 seconds after the first, the third 60
     to 62.5, and a wake that is never proved is given up 72 to 75.75
     seconds after it came due. The measured ones are in those ranges,
     and 6.3's "about 25", "about 60" and "about 75" hold. A relay that
     has gone is given up later than 6.3 at `a63d7e7` says: 39.0 to 40.0
     seconds after the wake's one packet, against its "about 27" (point
     237).
233. **The case of point 214 can be forced across the two computers as
     well, and there too try 2 was proved.** `tests/across.py --ask` from
     the M1 misled the far node, the one on the M1, in each of three runs.
     Try 1 ended at the near node on the M5. Try 2 went the direct way
     across the link, 18.06 to 18.14 s after the failure, and was proved.
     A proof took 8 to 45 ms across the link, and 1 ms on one computer.
234. **Reticulum holds back announces that come fast, but not the answer
     to the node's own question.** Met while the four checks of
     `tests/stock.py` were written: the fifth announce of a new address
     within a second was not handed to the program. RNS 1.5.2 counts the
     announces that arrive on an interface (`Interface.py`,
     `should_ingress_limit`). From the third on, where they have come at
     more than 3 a second on an interface less than two hours old (10 a
     second on an older one), it holds back those of addresses it has no
     path to, for 15 seconds at least, and lets them out one every 5
     seconds. An announce of an address the instance itself has asked for
     is let through (`Transport.py`, lines 1819 to 1825). A wake's node
     asks before it waits, so the answer it waits for is not held back.
     The checks' own addresses now come up two a second at most.
235. **A node that asks at the failure is answered from the path it has
     just dropped, where it is a program on a shared instance.** Seen as
     the writer of the standard had read it from RNS 1.5.2, in
     the run kept above.
     - `drop_path` there only marks the path at the shared instance,
       which takes it out at its next look at its tables.
     - The node's question reaches the shared instance before that. A
       shared instance answers a program of its own from a path it has,
       with the announce it kept, and asks no interface.
     - The node's own Reticulum has had that announce, takes nothing in,
       and so calls no handler.
     - Then the shared instance takes the path out.

     Nobody asked the network. Tries 2 and 3 ended at the shared
     instance, which had no path for them, and the wake was lost with
     "none of its 3 tries was proved" in the log, though only its first
     proof was missing.
236. **So the node drops the path at the failure and asks when the wait
     before try 2 is over.** That is the one place where the build and 6.3
     at `a63d7e7` part in what the node does. Seen with it: the question
     left the shared instance 12.014 s after the failure, the bridge answered,
     and try 2 was proved. Two things were weighed with it.
     - **The node's own note of the drop stays.** Run once without it,
       try 2 left unasked when T was over and was lost, since on a shared
       instance the node's own table keeps the path (point 219).
     - **The node's own table is left alone.** The writer of the
       standard named one more step for the case that try 2 leaves late:
       to drop the path in the node's own table as well, where it is a
       program on a shared instance. Try 2 did not leave late here, where
       the bridge answers with a new announce. So that step was not built
       and not tried. "What is not proven" has two cases, read and not
       run, where it would make a difference.
237. **What else the new order changes.**
     - **A relay that has gone is given up later.** The node learns that
       nobody answers when T and Reticulum's time for a path request have
       both passed since the failure, 27 seconds here. Asked at the
       failure it took the 15 alone.
     - **Try 2 goes when the answer is in,** which is after T by the time
       the answer takes: 10 to 20 ms here. Asked at the failure, the
       answer had the whole of T to come in. On a slow link that can be up
       to Reticulum's time for a path request more.
     - **Another wake may ask first.** A wake that comes due for the same
       relay during the wait finds no path and asks for itself, then. The
       wake that failed then finds a path when its wait is over, and asks
       nothing (case 7).
     - **With a Reticulum of its own, the wake's own asking no longer
       meets the path it dropped.** A dropped path stays in the table for
       up to a quarter of a second. Asked at the failure, an answer that
       came in that time and carried an announce the node had seen would
       not be taken in; the path would then go, and the wake would end
       "no path" with its relay in reach. The writer of the
       standard read that too. It was never seen, and the asking now
       comes T later.

### Where the build and section 6.3 part

Section 6.3 is 6.3 at `a63d7e7`. One of these is a difference in what the
node does; the others are places where 6.3 is silent or less exact.

- **When the network is asked after the first failure.** 6.3 has the node
  drop the path and ask at once. The build drops the path at once and asks
  when the wait before try 2 is over (points 235 to 237).
- **"A path is known"** has one more condition after the node's own drop:
  the relay counts as having no path until the node is handed an announce
  of it, or Reticulum's time for the path request is over (point 219).
- **Reticulum's time for a path request bounds each asking,** not the
  wake as a whole (point 224).
- **T is the time of try 1 for every wait of the wake.** Reticulum gives
  tries 2 and 3 their own time for a proof, by the path they go by. In
  the forced case T was 18 seconds and try 2, on the direct way, had 12
  for its proof (point 217).
- **Reticulum's report of no proof comes up to a second and a quarter
  after T.** The waits count from the report, as 6.3 says ("since that
  failure"), so the tries are that much further apart than T and twice T.
- **A packet that Reticulum cannot send** ends the wake at once (point
  223).
- **A proof that comes after Reticulum reported none** is dropped by
  Reticulum, and the wake is sent again (point 225).
- **Each wake drops the path at its own first failure,** whoever's asking
  brought that path (point 221).
- **The log** (point 226), **two relays** (point 227) and **the line a
  stopping node writes** (point 229) are the build's own.

### What is not proven

- **No app and no real push.** The device that hosts its wake address and
  proves all (6.5) is the checks' scripted one. No app sets a wake address
  to prove all yet, and a node's wake straight to such an app will go
  unproved three times and be logged as not delivered, though it arrived
  each time. The bridges wrote their pushes to a file.
- **Nothing was deployed or pushed.** `push-new-form` is unmerged. The
  proof was not seen through production's gateway, which is a transport
  node on the port of Reticulum: there a proof has to be carried back
  through it.
- **No transport node was in any run.** A transport node answers a path
  request from its own table. So a fresh question may bring back the same
  way that failed, and tries 2 and 3 then go that way too. And a relay
  that has gone behind a transport node would take three packets and end
  "not delivered", where the check here ended "no path" after one.
- **No slow link.** On LoRa both of Reticulum's times are longer. Nothing
  of that was run.
- **On a shared instance: one case, one bridge, one computer.** The other
  cases of `tries` were not run that way. Three were read from RNS 1.5.2
  and the code, and not run:
  - **A relay that has gone.** The node's own table keeps the path. So
    when the time for the path request is over the node finds a path and
    sends try 2, and then try 3. Both end at the shared instance, which
    has none. The wake ends "none of its 3 tries was proved", where a
    node with a Reticulum of its own ends "no path" after one packet.
  - **A transport node that answers from its store.** Its answer carries
    an announce the node's own Reticulum has had, so the node is handed
    nothing. Try 2 then leaves when Reticulum's time for a path request
    is over, 15 seconds late, and by then the shared instance has a path
    for it.
  - **Another wake for the same relay in the quarter second after the
    drop** asks at once and is answered from the dropped path, as in
    point 235. It goes on when the asking of the wake that failed brings
    a new announce, T after the failure.

  Dropping the path in the node's own table as well (point 236) would end
  the first two. It was not built, since the run did not need it.
- **The node being misled again after its fresh question** was not seen,
  in nine runs of the forced case. The part above says what it would
  take.
- **A relay joined to the node itself, that stops.** In the check the
  line to the relay goes dead first, so the node keeps its path. Where
  the relay's own connection to the node closes, Reticulum takes the path
  out by itself within some seconds, and the wake goes the way of case
  5(b). That was read from Reticulum, not run.
- **A packet that Reticulum cannot send** was not made to happen.
- **More than 1,024 wakes out at once.** Reticulum keeps 1,024 receipts at
  most, for all the packets of the instance, and ends the oldest early,
  which counts as no proof (6.3). By reading, a burst of more wakes than
  that, sent faster than their proofs come back, has its oldest reported
  unproved at Reticulum's next look, a second later at most, though their
  packets may have arrived. Each of those drops the path and goes again
  after T, so the relay gets them twice or three times. Not run: the most
  that were out together in a check was a handful. For the standard to
  weigh, since 6.3 says to treat a receipt that is ended early like any
  other failure.
- **A wake that comes due in the quarter second after a drop,** at a node
  with a Reticulum of its own. It asks at once, while the dropped path is
  still in the table. While a path is in its table, Reticulum takes in a
  new announce of that address only if it was emitted in a later whole
  second than the one the path came from. An answer emitted in that same
  second is not taken in, and the path then goes. That wake goes on when
  the asking of the wake that failed brings an answer, T after the
  failure. Where T is longer than Reticulum's time for a path request it
  is given up with "no path" before that. Read from RNS 1.5.2
  (`Transport.py`, where an announce is weighed against the path in the
  table); neither seen nor forced.
- **An announce in the instant between the node's look for a path and
  the registering of its handler** is not passed on to the wake (point
  218). By reading, the wake then goes on when Reticulum's time for the
  path request is over, 15 seconds late, and is not lost. Not forced.
- **That the handler is taken away when no wake waits** is read from the
  code. No check sees Reticulum's list of handlers inside the node.

## 11. Today's apps with the two kinds of node side by side

Written on 2026-11-24. Device tests on the M5 were asked for on 2026-11-23,
and this one was chosen: today's apps on a test node of today's kind, with
the new node beside it, and a scripted device of the new protocol on the new
node. The iPad was left out, and the apps were not to change. Nothing of an
app was changed, nothing in `RFed-spec-next` or in the old node's source,
and nothing was pushed, merged or deployed. Everything ran on the M5, on
127.0.0.1. The iPad was not touched.

**In short.** Today's apps keep working when a new node joins: posts and
chat messages between two apps arrived once each, before and after. Across
the two nodes, posts arrived both ways, and so did Distro messages, both
ways. A chat message from a device on the new node arrived at an app. **A
chat message from an app for a device on the new node did not arrive**, with
the simulator, the emulator and the phone alike: today's node keeps it and
does not hand it to the new node, since its stamp is worth less than the 13
the new node's LXMF asks (point 245). It was then decided that the new node
takes the stamps today's apps make: with that setting the same crossing
arrived four times of four (points 254 to 262).

### The rig

```
today's apps ── the hub ── today's node ──┬── the new node ── the rig's Reticulum ── the scripted device
 (127.0.0.1:47305)  (stock RNS,    (transport off) └─ (it joins today's node's listener, 127.0.0.1:47303)
                    transport on)
```

238. **Today's node is production's set, built on the M5 for this test**
     (`rfed=2aded87 reticulum=b5b5755 lxmf=4e1b396 app_links=81ae4a2`, the
     set recorded as deployed on 2026-11-14), at
     `~/Offline/side-by-side-ws/node/RFed-rust/target/release/rfed`. **The
     build the checks of sections 8 to 10 used is not that one:** it is
     `rfed=47caf4d reticulum=c8e938b lxmf=7a23d6e app_links=9fddda2`, of
     2026-10-18. With production's set the checks of section 11 against a
     real old node pass 25 of 25 (run `rfed-20261123-230715` on the M5,
     with `RFED_OLD_NODE` naming the build). Its settings are the rig's
     Reticulum part with production's node sections (channel stamp cost 8,
     flexibility 3; peering cost 18; LXMF propagation on, with autopeer),
     but with transport off, no interface discovery, and an announce every
     2 minutes instead of 360, so that the new node hears it during a test.
239. **Why a hub.** Today's app sends a chat message straight to the other
     app first, through a path that only a transport node answers for, and
     production's apps reach each other through transport nodes. So the
     apps join a stock Reticulum with transport on (`tests/hub.py`), and
     the hub joins today's node, as in the 11-18 device test. Nothing
     between the two nodes, or between the new node and the scripted
     device, passed through the hub. Through it went the apps' links to
     today's node and their chat messages to each other: in the first run
     its side to the apps took 77,402 bytes and gave 74,138, its side to
     today's node took 52,577 and gave 47,575; in the second 47,025 and
     52,281, 31,423 and 43,587. It knew 19 to 20 paths, all one hop.
240. **Each Reticulum of the test** has its own folder, `share_instance =
     No`, its own ports (47300 to 47310), and no AutoInterface. The rig
     checks at its start and at its end that no program of it holds a
     socket but on 127.0.0.1: it passed in both runs. Each run ended with
     every program stopped with exit code 0 and nothing listening.

### What the apps were built from, and how each was given the test network alone

241. **iOS 1.36 (37) from `e7145aa`**, built for the simulator in the
     Release configuration (Info.plist 1.36 / 37), and **Android 0.1.18
     (20) from `3596f08`**, as a debug build, which has the app's own debug
     receivers. Their Rust libraries: Reticulum-rust `d38cbbf`, LXMF-rust
     `4e1b396`, app-links `8dc3578`. No patch of any kind. Neither build
     has a push bridge's settings file, so neither registered for a push.
     Each run used a simulator (iPhone 17, iOS 26.5) and an emulator
     (Pixel 5 profile, Android 16) made for it, deleted afterwards.
242. **Before an app's first start, its settings and its one row were
     written.** An app of today that starts with no enabled row and
     Default TCP on joins public hubs, and its node is production's unless
     one is set. iOS (`tests/apps/ios.sh point`): with the simulator shut
     down, one row in the app's store (`SeedInterfaces.swift`, 127.0.0.1:
     47305) and its preferences (Default TCP, AutoInterface and RTNode
     Bluetooth off, the privacy filter off, the test node); the same on its
     command line at each start. Android (`android.sh point`): the
     emulator's radios off (airplane mode, wifi and mobile data off: no
     network at all), the same settings written into the app's file before
     it had ever run, read back and compared, and then the row added by the
     app's own `staging` operation. Shown before the first start: those
     settings, the one row, no Reticulum config, no process. Shown after:
     the Reticulum config each app wrote has that one interface and no
     other (iOS writes it for its notification extension too), the iOS
     app's only socket goes to 127.0.0.1:47305, the Android app's only way
     out is `adb reverse` of that one port, and each says it skips push
     registration since it has no bridge settings.
243. **The first Android attempt was not as above.** The first write of the
     settings file failed without a word, and the app's `staging` operation
     then ran as its first process without it. It set the node and switched
     Default TCP off itself; the emulator had no network, and the app's
     Reticulum never started (no config was written). The app was taken off
     and pointed again from a clean install, as point 242 says. Nothing
     could have reached a network. The iOS simulator got an Apple push
     token from Apple's sandbox at its first start; the app, with no bridge
     settings, did not register it anywhere.

### The crossings

Times are the M5's clock. The emulator's clock was 0.21 s behind it in the
first run and 0.49 s ahead in the second, the phone's 1.5 s ahead; app lines
are given here in the M5's time. "Shown once" is the iOS screen's count of
the text and, on Android, the one row of it in the app's store.

244. **Steps 1 and 2: between two apps, before and after the new node
     joined** (first run, simulator and emulator). A post each way and a
     chat message each way, twice in a row: all sixteen arrived, each shown
     once. Posts went app, today's node (`[CHANNEL-RX] … fanning out to 2
     subscriber(s)`), other app, which had each within 0.1 s of the node's
     line. Chat messages went straight between the apps through the hub,
     within 1 s (a new link) or at once (a link held); the node was not
     asked. The new node joined at 00:05:30; today's node took it
     for a peer from its announce at once, and the eight steps after it
     went as the eight before. Nothing at the apps was changed.
245. **Step 3b, app to scripted device: did not arrive.** Seen four times:
     once from each app in the first run, twice from the phone in the
     second. The app tries the device straight for 5 s; no path answers,
     since the device has no address of its own on the network, and the app
     says so (the Android app also writes its own "DESIGN_PRINCIPLES §1
     VIOLATION … stuck for 5.01s" line). It then hands the message to
     today's node's LXMF propagation on rfed.link, and the node holds it
     (`processed 1 msgs: 1 stored`); the app shows it sent. 1 to 16 s
     later today's node opens its LXMF sync to the new node and writes
     `dropped 1 unhandled message(s) for peer … since their stamp value is
     lower than the peer's requirement of 13`. The stamps the apps made
     were worth 11, 9, 8 and 11: today's node asks 8 less 3, and the
     new node's LXMF, left as it comes, 16 less 3. The messages stay in
     today's node's store. Nothing was changed to make it pass. This is
     stock LXMF at both nodes (section 8 of the standard): with LXMF's
     settings as they come, a new-version node takes no message from
     today's apps by way of an old node.
246. **Step 3b, scripted device to app: arrived**, six times, each shown
     once. The device uploads at the new node with a stamp worth 13 or
     more; the new node offers it to today's node by LXMF sync, which
     pushes it on the app's rfed.link (`/lxmf/delivery`, `rfed.link pushed
     recipient …`). The first one waited 48 s: 24 s of it for the new
     node's peering key for today's node (cost 18), made once. After that,
     4 to 26 s, the time the new node's LXMF took to come to its next
     sync. Android: `xcs2a1` 00:18:15.9 to 00:19:03.7, `xcs2a2` 00:19:23.3
     to 00:19:27.7. iOS: `xcs2i1` 00:19:29.7 to 00:19:51.8, `xcs2i2`
     00:19:52.5 to 00:20:15.8. The phone: 00:58:36.9 to 00:59:01.4 (with a
     new peering key, the second run's first), and 00:59:04.5 to 00:59:25.3.
247. **Step 3a, posts, app to scripted device: arrived**, six times, each
     once, read as the app made it, its signature good. The eight posts of
     steps 1 and 2 came too, at 00:07:30, in the first round after the
     device subscribed. A post goes to today's node, which fans it out to
     the apps, and the new node takes it in its next round (`… 1 wanted, 1
     handed over, 1 taken in`), and pushes it: Android `xpa2s1` 00:07:48.5
     to 00:07:50.7, `xpa2s2` 00:07:50.8 to 00:08:00.7; iOS `xpi2s1`
     00:13:16.8 to 00:13:21.2, `xpi2s2` 00:13:27.1 to 00:13:31.2; the phone
     00:56:25.5 to 00:56:30.8 and 00:56:31.0 to 00:56:40.9. Up to 10 s: the
     new node's rounds come every 10 s.
248. **Step 3a, posts, scripted device to app: arrived**, four times, each
     shown once: at both apps in the first run, at the phone in the second. The device publishes at the new node as the
     new protocol has it, with no stamp; today's node fetches it in its own
     node peer sync (`[sync] requesting 1 blob(s) …`, `ingested 1`) and fans
     it out, though it asks a stamp of 8 of a post an app gives it. First
     run: `xps2a1` 00:13:51.96 to Android 00:14:01.9, iOS 00:14:01.9;
     `xps2a2` 00:14:18.9 to 00:14:22.2 at both. The phone: 00:56:41.0 to
     00:56:43.6, 00:56:45.2 to 00:56:54.2. Today's node asks every 3 to 10 s.
249. **Step 3c, a Distro: tried, and arrived both ways**, 12 times, each
     shown once. It took two steps and no change to an app: the scripted
     device made a Distro and registered at the new node (`distro` in the
     rig: `/distro/register` and `/distro/announce`, answered `[true]`), and
     the Android app was given the same Distro by its own debug `import`
     operation. It registered at today's node at once (`[distro] registered
     device …`, `stored pre-signed announce … (ratchet=false)`). The
     Distro's announce holds no ratchet, since an app given it would not
     hold the scripted device's ratchet.
     - **To the Distro from the scripted device**, at the new node: the
       device, a holder there, has it at once; today's node fetches it in
       its node peer sync and fans it out to its holder (`[distro] fanning
       out LXMF blob (208 bytes)`): the emulator 00:47:13.0 to 00:47:15.9
       and 00:47:17.4 to 00:47:26.6, the phone 01:00:41.5 to 01:00:47.0 and
       01:00:47.9 to 01:00:57.6. The app files it as a chat from its sender
       (`onDistroMessageReceived … via=distro`).
     - **To the Distro from the iOS app**, which sends to a Distro Address
       by propagation at once (`dest is a distro address — sending
       PROPAGATED`): today's node takes it (`[distro] intercepted
       propagated message`), pushes it to its holder, and the new node
       takes it in its next round and pushes it to the scripted device:
       00:48:08.9 to 00:48:10.2, 00:48:17.2 to 00:48:20.2, and with the
       phone 01:01:04.3 to 01:01:11.2, 01:01:17.1 to 01:01:21.2.
     - **The app's own copy for its Distro**: an app that holds the Distro
       and sends a chat message makes a copy for its other devices
       (`Sent-copy … propagated to the distro`). The scripted device got
       all four, from the Distro Address with fields 252 (to whom) and 253
       (which device), signed: 00:48:42.9 to 00:48:50.3, 00:48:50.4 to
       00:49:00.3, and from the phone 01:01:37.4 to 01:01:41.3, 01:01:41.5
       to 01:01:51.3. The chat messages themselves reached the iOS app
       straight, from the Distro Address.
250. **The phone, in the emulator's place, for step 3** (second run): posts
     both ways arrived (points 247, 248), the device's chat messages
     arrived (point 246), Distro messages both ways arrived (point 249),
     and the phone's chat messages for the device did not (point 245),
     twice each.

### The phone, before and after

251. **Before** (written down, and its package file and whole data folder
     backed up, 108 files with the md5 of each): Pixel 5, Android 14; the
     app 0.1.17 (19), the build the 11-18 test left on it (`4195938`, its
     package file the same, md5 `2b4d0469…`), not running; airplane mode
     on with wifi and Bluetooth on, connected to the house wifi; its RFed
     node `5143274d…` (not production's), Default TCP off, RTNode Bluetooth
     on, the filter off; one interface row, "Staging RPi" 192.168.2.107:
     4242, switched off. Both commits have the store at version 19, so the
     released build ran over its data without changing a table. The way
     back was rehearsed on the test emulator first.
252. **For the test** (`tests/apps/phone.sh point`): wifi and Bluetooth
     off, and the phone shown to have no network, before anything of the
     app was changed; 0.1.18 installed over it, its data kept; while it was
     stopped, its settings changed (the test node, RTNode Bluetooth off,
     AutoInterface off); the app's `staging` operation added the one row
     and left the old one off. After its start: one interface in its
     config, 127.0.0.1:47305, reached by `adb reverse` over the USB cable.
     At its start it did two things of its own: finding no Bluetooth radio,
     it unregistered its mesh wake relay at the node, and it uploaded two
     copies for a Distro that its outbox still owed from earlier. Both went
     to the test node, the only thing it could reach.
253. **After** (`phone.sh back`, 01:03): the package that was on it, the
     data folder as backed up (all 108 files as in the backup, so its
     outbox owes those two copies again and its relay is as it was), the
     radios as before, the house wifi again, no port forwarded, the app not
     running. What differs is the time of the last install (2026-11-24
     01:03:32). The backup stays in `~/Offline/side-by-side-ws/phone-
     0A011FDD400277` on the M5: it holds the phone's identity and chats,
     and can be deleted.

### What is not shown

- **A chat message from today's app reaching a device on the new node**,
  with LXMF's settings as they come (point 245). It was shown since, with
  the node's own flexibility of 8 (point 258). For the standard to weigh: a new-version
  node with LXMF's settings as they come takes no such message by way of an
  old node, so a device of the new protocol gets it only where it is
  pulled from the old node, which section 11 has it not use.
- **Production's network shape.** Production's node runs transport itself
  and sits behind the house gateway, a transport node; here today's node
  ran transport off behind a stock hub. It announced every 2 minutes, not
  360.
- **No push, and no bridge.** The apps stayed in front. A Distro holder that
  has no link is only queued at today's node (`1 queued, 0 woken`).
- **Steps 1 and 2 ran in the first run only**; the second run was for the
  Distro and the phone, with new devices pointed and shown as before.
- **One channel, one scripted device, one computer, on 127.0.0.1.** No
  slow link, no load.
- The apps' privacy filter was off, as a user can set it.

### What touched, or could have touched, production

Nothing. Every app had its node and its one interface set before its first
start, and was shown to have that alone. The emulators and the phone had no
network but the one forwarded port; the simulator's app had one socket, to
127.0.0.1:47305. No program of the test used AutoInterface, and none held a
socket but on 127.0.0.1. No key, token or database of production was used.
The first Android attempt (point 243) and the phone's own two acts at its
start (point 252) are told above: neither could reach anything but the test.

### What is kept

On the M5: the two runs' folders, `tests/runs/side-by-side-20261123-235210`
and `tests/runs/side-by-side-20261124-004441`, each with the apps' logs in
`apps-logs/`; `~/Offline/side-by-side-ws`, with the builds a second run
needs (nine worktrees at the commits above, the iOS build, the store tool,
the driver's build) and the phone's backup; the ref
`refs/side-by-side/ios-1.36-37` in the M5's Retichat-ios, which holds
`e7145aa` there. The test's simulator and emulators were deleted; the
simulator "Retichat-Staging-M5", booted before, is as it was.

### The stamps today's apps make (2026-11-24)

It was decided the same day that the new node takes the stamps today's apps
make. The standard has it from `0859c12`: sections 8 and 11,
Appendix A's row on `lxmf.propagation`, and Appendix B item 19. The setting
is built at `f401bd6`, and the rig's `old_upload` at `f4ee066`. Nothing of
LXMF, RNS, the old node or the apps was changed.

254. **The setting.** Where the node's settings leave
     `propagation_stamp_cost_flexibility` out, the node hands
     `LXMF.LXMRouter` a flexibility of 8 (`LXMF_FLEXIBILITY` in
     `rfed/settings.py`). LXMF's cost stays as LXMF has it, 16. So LXMF
     takes a propagation stamp worth 8 or more, on a device's link and from
     another LXMF node alike, and announces `[16, 8, 18]` at
     `lxmf.propagation`, where today's node reads it. An operator's own
     value stands.
255. **The checks** (`tests/run.py`). A node with no settings announces 16
     and 8; an upload whose stamp is worth exactly 8 is taken, and one worth
     exactly 7 is refused `[false, "stamp_invalid"]`. These three take the
     place of the three that showed LXMF's own 16 and 3 (13 taken, 12
     refused). Where an operator sets 13 and 10, the node announces 13 and
     10: that check was there, and its text now says the operator's
     flexibility stands.
256. **The suites, once each on the M5, from `f401bd6`:** stock 43 of 43,
     the node 862 of 863, the bridges 219 of 219, the near run of
     `across_rig.py` 46 of 46 with each bridge, and 48 of 48 with `--ask`.
     The counts are as before: three checks took the place of three, and no
     other check leaned on LXMF's own flexibility at a node with no settings
     (the stock node of the peers run still asks 13 less 3, and the stamps
     there are worth 10 or more). The one that failed: in the run of the
     node on a shared Reticulum instance (point 235), the node exited with
     code 255 at its second stop, after its line "RFed node stopped". 255 is
     stock RNS's panic, which a client of a shared instance calls when its
     connection to the instance breaks and `panic_on_interface_error` is on,
     as the rig sets it; a panic also leaves the program's last lines
     unwritten. That run alone then passed 8 of 8, twice. It has nothing to
     do with LXMF's flexibility; the cause is read from RNS 1.5.2, not
     proven. The real old-version nodes of the node suite were the 10-18
     build, as before (point 238).
257. **Step 3 again, with a new simulator and a new emulator** (run
     `side-by-side-20261124-020358` on the M5). Each app was pointed before
     its first start and shown as point 242 tells: before it, its settings
     and its one row, no Reticulum config, no process; after it, a config
     with that one interface, the iOS app's only socket to
     127.0.0.1:47305, the emulator's radios off ("Active default network:
     none") and its only way out `adb reverse` of that port. The new node
     announced `[16, 8, 18]` at `lxmf.propagation`, and today's node took
     it for an LXMF peer from that announce at 02:05:42. The emulator's
     clock was 0.35 s ahead of the M5's; the times here are the M5's.
258. **Crossing 3b, app to scripted device: arrived, 4 of 4**, twice in a
     row from each app, each once at the device:
     - Android `zca2s1`, sent 02:07:05.0. The app tried the device straight
       for 5 s, then uploaded on rfed.link at 02:07:12.1. Today's node
       stored it, wrote `establishing link for sync to peer f701e870… (1
       unhandled)` and `syncing 1 messages to peer f701e870… completed`,
       and the new node answered LXMF's `/offer`, all at 02:07:12. At the
       scripted device 02:07:12.5. Its stamp was worth 9.
     - Android `zca2s2`, sent 02:07:12.7; uploaded at 02:07:15.0, while the
       app still tried straight; today's node synced it at 02:07:36; at the
       device 02:07:36.8. Worth 11.
     - iOS `zci2s1`, sent 02:07:58.6; the app sends its propagated copy at
       once, uploaded 02:08:00.7; today's node synced it at 02:08:00; at
       the device 02:08:01.0. Worth 11.
     - iOS `zci2s2`, sent 02:08:06.7; uploaded 02:08:08.8; synced at
       02:08:25; at the device 02:08:25.3. Worth 8, the least the new node
       takes.

     Today's node dropped none of them. Its wait of up to 21 s between
     storing a message and its sync is its LXMF's own: it syncs to a peer
     when it next comes to it.
259. **Today's node's line now names 8.** A message for the scripted device
     uploaded at today's node with a stamp worth exactly 6 (`old_upload`,
     02:09:01; today's node takes 8 less 3 from a client) was stored, and
     at 02:09:13 today's node wrote `dropped 1 unhandled message(s) for
     peer f701e870… since their stamp value is lower than the peer's
     requirement of 8`. Before the setting the same line said 13 (point
     245). Today's node learns it from the new node's announce; nothing at
     today's node was set.
260. **The other crossings of step 3, once each: all arrived**, each shown
     once (the Android store's one row; iOS's one `DELIVERING` line; the
     device's one push):
     - a post from the scripted device, `zps2a1`, published 02:06:30.6:
       today's node fetched it at 02:06:38, and both apps had it at
       02:06:38.7;
     - a post from the Android app, `zpa2s1`, 02:06:40.9: today's node
       fanned it out at once, the new node took it in its round at
       02:06:42, at the device 02:06:42.7;
     - a chat message from the scripted device to the Android app, `zcs2a1`,
       02:09:48.5: the new node made its peering key for today's node, then
       offered it at 02:10:31; today's node pushed it on rfed.link, and the
       app had it at 02:10:31.2;
     - a Distro message from the scripted device, `zds2a1`, 02:10:56.7, for
       a Distro the Android app holds at today's node (given by its own
       `import`): today's node fetched it at 02:11:02 and fanned it out;
       the app had it at 02:11:02.3;
     - a Distro message from the iOS app, `zdi2s1`, 02:11:24.8, for the
       Distro the scripted device holds at the new node: today's node took
       it at 02:11:26, the new node in its round at 02:11:33, at the device
       02:11:33.1.
261. **What passed through the hub** in this run: its side to the apps took
     16,604 bytes and gave 25,087, its side to today's node took 13,560 and
     gave 21,497.
262. **Not run this time:** the phone, which gave the emulator's results
     before; steps 1 and 2, since nothing changed at today's node or at the
     apps. The iPad was not touched. The run's simulator and emulator were
     deleted, and nothing of the test runs or listens on the M5. Its folder
     is kept, with the apps' logs in `apps-logs/`, and so is
     `side-by-side-20261124-020327`: a start of 29 s, stopped before
     anything was done, to start again with `old_upload`. Nothing touched
     production: each app had its node and its one interface set before its
     first start, and nothing used AutoInterface.

## 12. The bridges' old removal address proves what it takes

Written on 2026-11-24. An app that changes to this standard removes its old
push token at the bridge, in the old form, before it registers the token in
the new one (RFed.md section 11). The bridges' old removal address answered
nothing and proved nothing, so the app could not know whether the removal
arrived. That day it was decided that the bridge confirms it: the bridges'
new branch proves the removal. The standard has it from `d5b0dbc`: section 6.4,
section 11, and Appendix B item 20 with its reading. The bridges changed at
`0c5bf8e` on `push-new-form`, and the checks at `cec51b3` here. Nothing
in `RFed-spec-next`, the node's code, Reticulum-rust or the apps was
changed, and nothing was pushed, merged or deployed: `push-new-form` stays
unmerged.

263. **The change.** Each bridge sets its old removal address to prove
     all, with one call where the address is made, as `51adf14` did for
     `rfed.push`: `apns.unregister` in `apns-bridge/src/bridge.rs` and
     `fcm.unregister` in `fcm-bridge/src/bridge.rs`
     (`set_proof_strategy(PROVE_ALL)`). Reticulum then proves every packet
     that reaches the address, whatever it holds and whatever the bridge
     does with it. The removal's form, its handling and its log lines are
     as they were, and the bridge answers nothing. The other old addresses
     prove nothing, as before: `apns.register`, `rfed.apns` and
     `apns.relay` at Apple's bridge, `fcm.register` and `rfed.notify` at
     Google's. A map without a token at `apns.register`, `rfed.apns` or
     `fcm.register`, which also removes, is not changed. The Google bridge's README says
     which of its addresses prove; the Apple bridge has none. `51adf14`
     added no unit test for the proof of `rfed.push`, so none was added for
     this one.
264. **Built on the M5**, in `push-build` as before, from the commit
     carried there as a bundle: the bridges' unit tests passed, 44 and 39
     as before, and both programs name `0c5bf8e` as their build, with no
     change beside it, on Reticulum-rust `d38cbbf`, LXMF-rust `4e1b396`
     and app-links `8dc3578`. The apps' own runs on the M5 take the
     Apple bridge from the same folder: from 13:18 that day they run this
     build, and the old removal they send is proved there.
265. **The checks** (`tests/bridges.py`), at each bridge, in its run of the
     old forms:
     - the removal as an app sends it, the map `{subscriber_hash}` as one
       packet straight to the removal address, for a subscriber hash with
       a token filed: stock RNS at the rig had its proof 0.011 s after the
       send at Apple's bridge and 0.007 s at Google's. The bridge removed
       the token and said so, as before, and an old wake for that
       subscriber hash was then skipped and gave no push;
     - the same removal for a subscriber hash with no token filed: proved
       (0.013 s and 0.017 s); the bridge said as before that it found
       none, and its table of tokens was as it was;
     - packets of other forms, a map whose subscriber hash is 8 bytes and
       bytes that are no msgpack: each proved (0.008 to 0.013 s), each
       refused in the log as before, and the table as it was;
     - the check "the bridge's old addresses prove nothing, as before"
       became two. The removal address proved every packet the rig sent
       straight to it in the run, 9 at each bridge: removals of a token
       and of none, maps with a token in them, and packets of other forms.
       The other old addresses proved none of theirs: at Apple's bridge 45
       (32 to `apns.register`, 3 to `rfed.apns`, 10 to `apns.relay`), at
       Google's 29 (20 to `fcm.register`, 9 to `rfed.notify`). Stock RNS
       at the rig reported each of those unproved when its time for a
       proof was over, 12 s to an address one hop away.

     In the runs of the new form, the one check of the proof at
     `rfed.push` now also says that the removal address proves all in the
     same way and the others nothing: at each bridge the one packet the
     rig sent straight to the removal address there (the old form's
     removal beside a token of the new form) was proved, and none of the
     7 it sent to the other old addresses.
266. **The count:** the bridges suite, once on the M5 from `0c5bf8e` and
     these checks (run `bridges-20261124-132128`): 227 of 227, in 235 s.
     It was 219 of 219 before. The 8 more are the four of point 265 at
     each bridge: three new checks, and the one that became two. Nothing
     else was run: not the node's checks, not the stock ones, and no run
     across two computers.
267. **A packet on a link to the removal address is proved too, and was
     before this change.** Read from the port's code; nothing was built or
     run for it. The port of Reticulum under the bridges (Reticulum-rust
     `d38cbbf`) proves a plain packet on a link whenever the link has a
     packet callback, before it hands the packet on, and does not look at
     the address's proof strategy (`src/link.rs`, `handle_data_packet`,
     lines 4138 to 4140; a packet that comes before the callback is set is
     kept, and proved when it is set, lines 2995 to 3005). Both bridges set
     that callback on every link to each of their old addresses as the
     link comes up: Apple's in `bridge.rs` for each address, Google's
     through app-links' `wire_inbound_destination`. So a removal on a link
     to `apns.unregister` or `fcm.unregister` is proved, and so is a plain
     packet on a link to any of the other old addresses. Stock RNS 1.5.2
     proves a packet on a link by its address's proof strategy (`Link.py`,
     lines 961 to 968): under it, setting the removal address to prove all
     would prove the packets on its links, and those on links to the other
     old addresses would stay unproved. The standard has the app send its
     removal as one packet, which is what this change proves; how the port
     proves packets on links is the port's, and this stage left it as it
     is.
268. **What touched, or could have touched, production:** nothing. Every
     program of the run was on the M5, on 127.0.0.1, with its own folder
     and ports; each bridge wrote its pushes to a file and contacted
     neither Apple nor Google (each run's check of its sockets). Nothing
     of the run runs or listens on the M5 now. The port and folders of the
     work on the apps there were not used; what runs there now is that
     work's own run,
     started at 13:25:26, after this one had ended.

## 13. A device stamps at 8, and LXMF's flexibility of 8 is for good

Written on 2026-11-24. The apps' move found that a moved phone stamped its
upload on the link at the cost LXMF announces, 16: 256 times the work of 8,
and on the M5 one upload took 3 s and the next 69 s. It was decided to leave
LXMF's cost at LXMF's default and keep the RFed node at 8, since Retichat
makes heavy use of RFed and its sends have to stay quick while RFed is being
adopted. The standard reads it as two costs, from `00f999b` (section 8, and
Appendix B item 24 with its reading). LXMF's cost stays at its default of
16, which any LXMF app stamps for. A device of this standard stamps at 8,
the announced cost less the announced flexibility. The 8 is LXMF's
flexibility as `f401bd6` set it, now kept for good and not only for the
transition: LXMF hands a peer only what that peer takes, so with LXMF's own
flexibility of 3 a chat stamped at 8 would stay at its first node. The
node's behaviour did not change. What changed is what its code and checks
say the 8 is for, and one run was added that shows the property the standard
now rests on. The words and the run are in `354293c`. Nothing was pushed.

269. **The words.** The node's settings (`rfed/settings.py`: the module's
     text; `LXMF_FLEXIBILITY`, now under a heading of its own for section 8;
     the comment at `Settings.lxmf`), the comment where the node makes
     LXMF's router (`rfed/propagation.py`), and the README's
     `[propagation]` paragraph now say that the 8 is section 8's, for good,
     and why. The settings' text also says, as section 10 does, that the
     node sets two of LXMF's values where the operator sets none, the
     store's 500 MB and the flexibility; it had said one. Behaviour,
     defaults and the names of settings are as they were.
270. **Checks that changed only in their words: four.** The three of the
     node with no settings (its announce of 16 and 8; a stamp worth exactly
     8 taken; one worth 7 refused) are filed under section 8 now, not 11,
     and the second says "the stamp a device of this standard makes" where
     it said "as today's apps make for today's node". The check of an
     operator's 13 and 10 now ends "not the node's 8 of section 8". A
     comment in the peers run says section 8 too.
271. **The new run, `chat`.** No run had two nodes of this standard with
     LXMF's settings as they come: every run with two nodes sets
     `[propagation]` (13 with 10 or 13, or a flexibility of 5 to 13 in
     `costs`). So it is a run of its own, the least that shows it: three
     nodes, `chat-a` with no settings file, `chat-b` with none, joined to
     it, and `chat-c`, joined to `chat-a` as well, whose one setting is
     `propagation_stamp_cost_flexibility = 3` under `[propagation]`. Its
     checks:
     - `chat-a` and `chat-b` announce `[16, 8]` at `lxmf.propagation`, and
       `chat-c` `[16, 3]`. LXMF at `chat-a` made the other two its peers
       from their announces, 20 s after the start;
     - a device at `chat-a` uploaded on its link a chat stamped at exactly
       8 for a device registered at `chat-b` (by a channel subscription,
       with no link and no relay there): accepted. LXMF at `chat-a`
       offered it to `chat-b`, which wanted it, and synced it ("Syncing 1
       messages to peer … completed"). LXMF at `chat-b` validated its
       stamp, and `chat-b` wrote that the device holds no link and has no
       relay;
     - the device's next hello at `chat-b` counted 1 in position 5, and
       `/propagation/get` listed the chat and handed it over as it was
       made;
     - to `chat-c`, LXMF at `chat-a` handed nothing. It wrote "Dropping
       unhandled message … for peer … since its stamp value is lower than
       peer requirement of 13.", and then that it had nothing to offer;
     - the counts LXMF keeps, read from LXMF's file `peers`, which LXMF at
       `chat-a` saved as the program ended. These are the counts
       `tests/peer.py` reads in a running stock node: what LXMF offered a
       peer, what it handed it, and the ids the peer has or is still to be
       offered. To `chat-b`: 1 offered, 1 handed, the chat among those it
       has. To `chat-c`: none offered, none handed, nothing held for it.
       LXMF's store at `chat-b` holds the chat, and `chat-c`'s does not;
     - each node stops with exit code 0 and wrote no error, as every run
       ends.

     That is 12 checks: 5 of the property and 7 of the three nodes' ends.
     The new reader of LXMF's file is `Node.lxmf_peers` in
     `tests/device.py`; the file and what LXMF writes in it are LXMF's own
     and undocumented, and they are read, never written.
272. **Its times**, in the run alone (`rfed-20261124-155723`, 117 s). The
     nodes started at 15:57:23, LXMF at `chat-a` peered both at 15:57:43,
     and the chat was uploaded a moment later. LXMF at `chat-a` then went
     by its own rounds of 24 s: at 15:58:07 it made its peering key for
     `chat-b` (in under a second), at 15:58:31 the one for `chat-c`, at
     15:58:55 it synced the chat to `chat-b`, and at 15:59:19 it dropped
     it for `chat-c`. So the chat reached the other node 71 s after its
     upload, all of it LXMF's own schedule: two rounds making peering keys,
     then the round that synced it. The first try of the run
     (`rfed-20261124-155401`) failed one wait. Its device at `chat-b` had
     only said hello and registered nothing, so it was registered there no
     longer than its link (section 7.1), and `chat-b` had no device to
     write about. LXMF held the chat all the same, and the device fetched
     it. The run now registers the device with a subscription.
273. **The whole suite on the M5**, once, from `354293c` (run
     `rfed-20261124-155954`): 875 of 875, in 25 minutes. It had 863 checks
     before (862 passed in its last run, point 256); the 12 more are the
     chat run's. The run of the node on a shared Reticulum instance, whose
     node exited with 255 once at point 256, passed this time. Nothing else
     was run.
274. **What touched, or could have touched, production:** nothing. Every
     node of the runs was on the M5, on 127.0.0.1, with its own folder and
     ports; nothing used AutoInterface. Nothing of them runs or listens on
     the M5 now, and the port, folders and builds of the work on the apps
     there were not touched. When the suite ended, a rig of the side-by-side
     test (`tests/side_by_side.py serve`, run folder
     `side-by-side-20261124-162136`) was running on the M5 from this tree,
     on 127.0.0.1:47300 to 47310. Other work started it at 16:21:36, not
     this stage, and it was left as it was.

## 14. The home node names a backup node (`/backup`)

Written on 2026-11-25. The apps' move built backup in the apps, and found
that a phone's Reticulum takes no announce it did not ask for, so a phone
never hears the announces from which section 7.3 had the app pick its backup
node. So the phone asks its RFed node for a backup node, which is set on
the phone by itself, and the user has a setting that turns the automatic
backup node on. The standard has the request from `30f8801` (sections 3.3,
7.2 and 7.3, and Appendix B item 25 with its reading). It is built at
`6eaf429`, with its checks. Nothing was pushed.

275. **The request.** `/backup` on the device's link, with data `nil`; any
     other data is refused `invalid`. It comes after the hello, as every
     request but `/hello` and `/forget` does (`no_hello` before it), and has
     no refusal of its own. The answer is `[true, node]`, where `node` is
     the `rfed.link` address of the peer the node names, as `bin(16)`, or
     `nil`. It is in `rfed/peers.py` (`Peers._backup`), beside the peers it
     names from, and in the table of requests in `rfed/link.py`, so the
     node does not start without something that answers it.
276. **Which peer.** The candidates are the node's peers of section 9.1, as
     its store holds them, whose newest announce, as Reticulum at the node
     holds it (`RNS.Identity.recall_app_data`), says version 3 and backup
     true: positions 2 and 3 of the announce's data. A listed peer whose
     announce the node has not heard has no data there, and is not named;
     an old-version node's announce says version 2. A peer listed in
     `[peering] static_peers` comes first. Then come the fewest hops, as
     Reticulum knows them (`RNS.Transport.hops_to`), with a peer that has
     no path (`RNS.Transport.has_path` false) last. Among equals, the first
     in the store's order. The node's own address is never among them.
     Nothing of the answer is kept. The node writes one line at log level 5
     with the peer it named and how many took backup, without the device.
     All three calls into RNS are documented.
277. **The checks.** The run `backup-ask` has five nodes and a stock
     Reticulum with its transport on (`tests/hub.py`). The hub joins the
     node that is asked first, and is joined by the far node and by the
     second node that is asked, so the far node is two hops from both. Its
     checks:
     - a node with no peers answers `[true, nil]`;
     - a peer one hop away whose announce says backup false (`backup = no`;
       it announces version 3) is taken for a peer and not named: the
       answer is `[true, nil]` still;
     - of two peers the node has only heard that take backup, one hop and
       two hops away, it names the nearer. The one with backup false, one
       hop away too, is still not named;
     - a second node lists the farther of the two (two hops away) and has
       heard the nearer (one hop away). It names the listed one;
     - each node named takes the device: its silent hello at each is
       answered true;
     - the five nodes' ends, as every run ends (11 checks).

     Reticulum's own log at the two asked nodes gave the hops: "is now 1
     hops away" for the near node, "2 hops away" for the far one. In the
     main run, `/backup` is in the rig's table of every request of
     section 3.3. Two checks there count it now and changed only in their
     words: "each of the 16 device requests" are refused `no_identity` on a
     link with no caller, where they said 15, and "each of the other 14
     requests" `no_hello` before the hello, where they said 13. One check is
     new there: five forms of data other than `nil` are refused `invalid`.
     That is 17 new checks: 16 in `backup-ask` and 1 for the forms.
278. **What the first try met.** In the first try of the run
     (`rfed-20261125-064332`), three nodes started within one second, and
     two of them announced through the hub. The asked node took in the
     first one's two announces and held back the far node's for longer than
     the check waited (20 s), so the run did not reach its end. That is
     Reticulum 1.5.2's hold of announces that come fast on a young
     interface (point 38). The run now starts the listing node with
     `announce_at_start = no`, so only the far node announces through the
     hub, and the rig finds the listing node by a path request. That is the
     rig's choice, and the node is the same. It also leaves the asked node
     exactly two peers that take backup.
279. **Not shown:** a peer with no path known coming last; two peers at the
     same hops (any one is named); a peer whose newer announce says backup
     false after an older one said true. The code reads only the newest
     announce, as Reticulum holds it. Nor is the phones' side shown: the
     work on the apps builds it against the same request.
280. **The whole suite on the M5**, once, from `6eaf429` (run
     `rfed-20261125-064611`): 892 of 892, in 25 minutes. It had 875 checks
     before (point 273). The run `backup-ask` alone took 2.4 seconds.
281. **What touched, or could have touched, production:** nothing. Every
     node and the hub ran on the M5, on 127.0.0.1, with folders and ports
     of their own (47160 to 47165); nothing used AutoInterface. Nothing of
     them runs or listens on the M5 now. The ports, folders, rigs and builds
     of the work on the apps there were not touched.

## 15. Ready for the NAS: the image, its workflow, the NAS's files, and a private dry run

Written on 2026-11-25. The new node was to be made ready for the NAS, as a
new node beside today's. Everything was done short of creating the node's
repository, pushing and deploying, which are left to the project's owner.
The work is in `69585e8` (the node's three additions, the image, its
workflow, the NAS's files and the README) and in `4a07fcc`, `c4c836a` and
`ea63f7d` (the dry run, `tests/nas_dry_run.py`). Nothing was pushed, no
remote was added, and nothing was done on the NAS.

282. **`requirements.txt`** pins `rns==1.5.2`, `lxmf==1.1.1`,
     `cryptography==49.0.0`, `cffi==2.0.0`, `pycparser==3.0` and
     `pyserial==3.5`: the versions in the M5's venv, which the 892 checks ran
     with. Read from each package's metadata there, they are all that is
     needed: RNS needs `cryptography` and `pyserial`, LXMF needs RNS,
     `cryptography` needs `cffi`, and `cffi` needs `pycparser`. The node
     imports nothing else but the standard library. The venv's `bleak` and
     `pyobjc` are the Mac's.
283. **The image** (`Dockerfile`, `.dockerignore`). It starts `FROM
     python:3.13-slim`. pip installs `requirements.txt` from PyPI with
     `--no-cache-dir`: RNS and LXMF unmodified, their licence files where pip
     puts them. It copies `rfed/`, `LICENSE` and `README.md`; the
     `.dockerignore` sends nothing else, so no `tests/`, `REPORT.md`, runs or
     `deploy/`. `ARG`/`ENV RFED_PYTHON_COMMIT` carries the commit, `VOLUME
     ["/data"]`, and it runs as root, as rfed's image does. The entrypoint is
     `python -m rfed --config /data --rnsconfig /data/reticulum --logfile
     /data/rfed.log`.
284. **The workflow** (`.github/workflows/build-rfed-python.yml`), modelled
     on rfed's `build-rfed.yml`. It runs on a push to `main` that touches
     `rfed/`, the `Dockerfile`, `requirements.txt` or the workflow, and by
     hand. It builds the image with the commit as its build argument. It
     checks three things: that `--version` runs, that RNS and LXMF import at
     the pinned versions, and that the node's build line names the commit.
     Then it pushes `ghcr.io/<owner>/rfed-python:latest` and `:<sha>`,
     labelled with the revision and the two versions. The YAML parses; none
     of it can run before the repository exists and is pushed.
285. **The node's three additions** (`rfed/node.py`, `rfed/__main__.py`).
     - `--logfile FILE`. The node sets `RNS.logfile` and starts Reticulum
       with `logdest=RNS.LOG_FILE`, as `rnsd` does; both are undocumented.
       RNS 1.5.2 then writes every line of the node, of LXMF and of
       Reticulum to FILE. When the file has grown past 5 MB
       (`RNS.LOG_MAXSIZE`, 5 × 1024 × 1024 bytes), it moves the file to
       FILE.1 and removes an older FILE.1 (`RNS/__init__.py`, `log`).
     - `status.json` in the node's folder, written once when the node has
       been made: first to `status.json.new`, then moved in place. It holds
       `node_name`, `identity`, `destinations` (`rfed.link`,
       `lxmf.propagation` and `rfed.node`) and `build`, as `rfed-python=<the
       commit's first 12 hex characters, or local> rns=… lxmf=… python=…`.
       It also holds `started` (UTC, in seconds) and `interfaces`: the name,
       type and target of each interface Reticulum brought up from its
       config. That list reads Reticulum's undocumented
       `Transport.interfaces`. The node logs one line with the path and the
       build, and nothing rewrites the file until the next start.
     - The guard. When the folder named with `--rnsconfig` holds no
       `config`, the node stops before Reticulum starts. It exits with code
       1 and gives the reason on its error output and in the log file:
       Reticulum would otherwise write its default config, which has an
       AutoInterface. Without `--rnsconfig` nothing changes.
286. **`deploy/`.**
     - `deploy/nas/config`: `[node] name = rfed`, a post's stamp cost of 8
       with a flexibility of 3, and `static_peers =
       8772cfeaee0489ba496c4b229e849472`, today's node. There is no
       `[propagation]` section. Backup stays at its default, yes.
     - `deploy/nas/reticulum/config`: transport off, no shared instance,
       `panic_on_interface_error = No`, log level 4, and the one interface
       `[[Gateway LAN]]` to 192.168.2.1 port 4243, with a comment that the
       gateway routes and a node of this standard needs no transport.
       `discover_interfaces = No` is added beyond the brief, as the rig
       writes it; RNS 1.5.2's default is off already.
     - `deploy/NAS.md`, for the operator: make the folder and copy the two
       files, pull, run as `rfed-python` with `--restart unless-stopped`,
       print the identity, the `rfed.link` address and the build from
       `status.json`, the lines of the log that tell the start and the
       gateway, and the rollback.

     Nothing secret is in any of them.
287. **The dry run, how it ran.** On the M5, with the M5's venv, which has
     the pinned versions, so nothing was downloaded. It ran from an export
     of the committed tree (`git archive`) in a folder of its own. It did not
     run from the M5's copy of RFed-python, because the apps' current stage
     runs one of its nodes from that copy. The node was started exactly as
     the entrypoint starts it, from the tree as the image's working folder,
     with `RFED_PYTHON_COMMIT` set to the commit. DATA was `deploy/nas/` with
     two changes and no other, both checked with `diff`:
     - the `Gateway LAN` interface goes to 127.0.0.1:47605, a private stock
       Reticulum with its transport on (`tests/hub.py`), which also joins
       the rig;
     - `static_peers` names the `rfed.node` of a stand-in for today's node.
       The stand-in is RFed-rust's `rfed` built from production's commits
       (rfed `2aded87`, reticulum `b5b5755`, lxmf `4e1b396`, app_links
       `81ae4a2`), with the rig's settings for an old-version node, joined
       to the rig and to the hub, and announcing every 6 seconds.

     Ports 47600 to 47605. Run `nas-dry-run-20261125-095836`, from
     `ea63f7d`: 12 checks of 12, in 33 seconds.
288. **What it showed.**
     1. The first start made `identity`, `rfed.db`, `lxmf/`, `status.json`
        and `rfed.log` in DATA, and `storage/` (and `interfaces/`) under
        DATA/reticulum.
     2. `status.json` gave `"build": "rfed-python=ea63f7de0dd3 rns=1.5.2
        lxmf=1.1.1 python=3.13.16"`, the identity and the three addresses.
        The identity behind each of the node's three announces was the one
        it names, and gave those addresses.
     3. The link announce said `[rfed, 8, 3, true]`, and LXMF's `[16, 8]`.
     4. The log was in DATA/rfed.log. At Reticulum's default level 4 it
        holds the node's and LXMF's notices, among them `Wrote …/status.json:
        rfed-python=…`, `RFed node <…> is up`, and, 20 s after the start,
        `Listed peer <…> is an old-version node: the address is its
        rfed.node`. The program wrote nothing to its own output in either
        start; that is what Docker would keep.
     5. `interfaces` in `status.json` was `Gateway LAN`,
        `TCPClientInterface`, `127.0.0.1:47605`, and nothing more. The
        program held one socket, that connection.
     6. Section 11.2 worked, an item each way. The stand-in took the node for
        a peer from its `rfed.node` announce one second after the node's
        start. A post made at the node with a stamp of 8 was requested and
        taken in by the stand-in in its round, and reached its device of the
        old protocol. A post made at the stand-in reached the node in its
        round with the stand-in it lists, and was pushed to its device.
     7. A device said hello, `/backup` was answered `[true, nil]` (the node
        has no peer of this standard), and a chat stamped at exactly 8 was
        taken on its link.
     8. A restart kept the identity (the file's md5 unchanged) and wrote
        `status.json` again, with a later start time and the same identity
        and addresses. Before the restart the dry run filled the log past
        5 MB. Reticulum moved it to `rfed.log.1` (5,244,437 bytes) at the
        restarted node's first line, and wrote on in `rfed.log`.
     9. A data folder whose Reticulum folder is empty stopped the node at its
        start, with code 1 and `… holds no Reticulum config (the file
        config). The node does not start without one: Reticulum would write
        its default config there, which has an AutoInterface`, on its error
        output and in its `rfed.log`. That folder then held only `config`,
        the empty `reticulum/` and `rfed.log`: no identity, no store, and no
        file of Reticulum's.

     Last, the node stopped with code 0 and no error in its log, and the
     stand-in held no socket but on 127.0.0.1.
289. **What the dry run met.** Two tries stopped early, and both causes
     were the rig's. In the first, the stand-in was joined to the hub alone.
     A stock Reticulum with its interfaces in their default mode answers a
     path request only from the announces it has heard, and asks no one
     else. The stand-in's announce at its start had left before its
     connection to the hub was up. In the second, the rig asked for the
     path to `lxmf.propagation` at once, but LXMF announces it 20 seconds
     after the start. The stand-in now joins the rig too and announces every
     6 seconds, and the rig waits for LXMF's announce. The same holds at the
     NAS. If the gateway's interfaces are in their default mode, it answers
     the node's path request for today's node from the announces it has
     heard. Today's node announces every 6 hours, and the gateway keeps its
     paths.
290. **The suite.** Every node now writes `status.json` at its start, so
     `tests/run.py` ran once, whole, from the same export (ports 47620 on):
     868 checks of 869. The one that failed is the first check of the
     `real` run. That run looks for today's node built beside the checkout,
     and the export folder has none beside it, so the rest of the run was
     left out. The `real` run alone, from the same tree with that build
     named (`RFED_OLD_NODE`), passed 24 of 24. So the suite's 892 checks
     pass on `ea63f7d`.
291. **What could not be shown without Docker or a download:**
     - that the image builds, with pip finding these versions on PyPI for
       Linux;
     - the image's Python, `python:3.13-slim` as Docker resolves it (the M5
       has 3.13.16), and its paths `/app` and `/data` (the dry run used the
       M5's);
     - the node on Linux rather than macOS;
     - the workflow, which needs the repository on GitHub;
     - Docker on the NAS: its restart policy, the bridge network, the
       volume, and root in the container;
     - the real gateway at 192.168.2.1:4243, its interfaces' mode, and
       today's node itself.
292. **What touched, or could have touched, production:** nothing. The dry
     run and the suite ran on the M5, on 127.0.0.1 alone (ports 47600 to
     47605, and 47620 on), in folders of their own under
     `~/Offline/nas-dry-run/`. Nothing ran on the NAS, and nothing was
     pushed. Nothing of them runs or listens on the M5 now. The stage, ports,
     folders and builds of the work on the apps were not touched. Its
     Python node runs from the M5's copy of RFed-python, which this stage
     left as it was.

## 16. Reticulum 1.6.2 and LXMF 1.3.2

Written on 2026-12-05. Reticulum 1.6.2 and LXMF 1.3.2 were published on
2026-12-02. This section tells what the node needed to run on them, what
it still takes from either that they do not document, and what the move
means for the devices, bridges and nodes that stamp nothing. Everything
ran on the M1, whose Python 3.13 is an x86_64 build run under Rosetta, in
a venv of its own with `rns==1.6.2` and `lxmf==1.3.2`. The work is on the
branch `node/rns-1.6.2`; nothing was pushed or deployed.

293. **What Reticulum 1.6 adds: network stamps.** Every announce, path
     request and link request an instance sends carries proof of work, and
     an instance drops an announce or a path request with none and refuses
     a link request with none. The defaults: an announce's stamp is made
     worth 25 bits, once for each address, and kept in the instance's
     `storage/stamps`; one worth 23.5 is taken. A path request's is worth
     15.8. A link request's stamp is its X25519 key, made again until it is
     worth the link cost the address announces (12.5 unless the address
     sets one; LXMF sets 3.25 on `lxmf.propagation`). Its config's
     `[stamps]` section sets the costs, and can switch stamping and
     checking on but never off. An announce carries its stamp in 18 bytes
     after its app_data: the byte 0xC1, which msgpack never writes, a byte
     of flags, 14 bytes of stamp and 2 of link cost, signed with the rest.
     An instance of 1.6 takes them off before it hands the app_data on; an
     instance of 1.5 hands them on as part of it.
294. **What LXMF 1.3 changes.** Its stamper is now Reticulum's
     (`RNS.Stamps`). A stamp's worth is given in 256ths of a bit. It makes
     propagation stamps and peering keys in a new form, over the hash with
     no workblock, and takes the old form too. Its defaults rose:
     propagation cost 22.5 (was 16), peering cost 23.2 (was 18), the most
     it pays a peer 31.5 (was 26). The `lxmf.propagation` announce gives
     the three costs rounded up in element 5 and as given in a new element
     7, and names the program (0xFE) and its version (0) in element 6.
295. **What broke in the node.** The first run on the two
     (`rfed-20261205-141637`) failed 9 checks of 235 and ended in the
     seventh run.
     - The node had left LXMF's propagation cost to LXMF where the
       operator sets none. LXMF 1.3 asks 23 there, so the node took a
       stamp worth 15 or more (23 less its flexibility of 8), and every
       upload stamped at 8 by a device of this standard was refused
       `[false, "stamp_invalid"]`. Three checks of section 8 failed, and
       one of section 11: the announce of the old address said 23. The node
       now sets 16 itself where the operator sets none (`LXMF_COST` in
       `rfed/settings.py`). An operator's `propagation_cost` still decides,
       and like the flexibility it is a whole number.
     - LXMF's stamper. The node weighed every stamp with LXMF's
       `LXStamper` (section 4.2's posts, section 8's uploads, section 9's
       items). Under LXMF 1.3 `stamp_value` returns fractions: three post
       stamps LXMF 1.1.1 weighs at 0, 7 and 14 come back as 0.14, 7.14
       and 14.96. A scripted peer that offered posts with those values was
       answered `[false, "invalid"]`, since a value on the wire is a whole
       number (section 9.2). And `validate_pn_stamp` tries the new form
       first and reports its worth when it passes: two stamps today's
       devices made, worth 5 and 10, come back as 0.20 and 0.50 when asked
       at a cost of 0. The node now keeps the whole part of what
       `stamp_value` gives, and weighs a propagation stamp in both forms
       and keeps the more, in `rfed/stamps.py` (point 304). Two checks of
       the `pieces` run hold it to fixed stamps: the three posts at 0, 7
       and 14, and two propagation stamps of the old form at 5 and 10 and
       one LXMF 1.3.2 made in its own form at 15.
     - Its speed. A propagation stamp of the old form needs a workblock of
       1000 rounds, 256,000 bytes. `stamps.py` first made its own, in 34
       ms, and in the `handover` run the node offered 2,401 Distro
       messages did not finish checking them in the 60 s the check waits
       (four checks failed). A second version, which kept HMAC's padded
       key states and copied them for each 32 bytes, took 21.0 ms, against
       24.9 ms for Reticulum 1.6.2's own and 28.8 ms for LXMF 1.1.1's (the
       best of three passes over 30 hashes, all on the M1). Point 304 has
       the times with LXMF's stamper. A Distro message uploaded on the
       device's link is weighed once: its worth goes with it through
       LXMF's router to the Distro's catch.
     - In the checks: `Transport.PATHFINDER_E` is gone (the path's
       lifetime, point 301); Reticulum writes what an announce's stamp is
       worth into its path line ("Destination <…> (v:25) is now 1 hops
       away"), and the checks' waits for that line looked for it without;
       a Distro's announce, made by the device's Reticulum, is 18 bytes
       longer when that Reticulum stamps; and the checks' own stamps were
       made with LXMF's stamper. `tests/device.py` makes and weighs them
       now.
296. **What the node still takes from either that they do not document.**
     The code marks each place UNDOCUMENTED, with the reason: 17 for
     Reticulum and 5 for LXMF. Each name is still there in 1.6.2 and
     1.3.2, and the suite passes. From Reticulum: `Transport.interfaces`;
     an interface's `OUT`, `online` and `mode`, and the TCP interfaces'
     `name`, `target_ip`, `target_port`, `bind_ip` and `bind_port`; the
     arguments `packet_type`, `context_flag` and `attached_interface` of
     `RNS.Packet`; `RNS.logfile` with `logdest`; `Link.link_id`,
     `Link.rtt` and `Link.teardown_reason`; `RequestReceipt.packet_receipt`
     and `.resource`; `Resource.progress_callback` and `Resource.REJECTED`;
     the arguments `request_id` and `is_response`;
     `Transport.PATH_REQUEST_TIMEOUT`, `PacketReceipt.timeout` and
     `Reticulum.drop_path`. From LXMF: the router's `lxmf_propagation`,
     extended, `message_get_request`, `get_propagation_node_app_data` and
     `client_propagation_messages_received`; and in `rfed/stamps.py` the
     stamper's `stamp_workblock` and `stamp_value`, with `STAMP_SIZE` and
     `LXMessage.LXMF_OVERHEAD` (point 304). Main's three calls of
     `validate_pn_stamp` are gone. `RequestReceipt.packet_receipt` means
     less now: Reticulum 1.6 reports a request that left in one packet and
     was not answered through `failed_callback` itself, from the packet
     receipt's timeout callback, which the node sets for the same purpose
     since Reticulum 1.5 never reported it (`rfed/link.py`,
     `rfed/peers.py`). The node's callback
     takes the place of Reticulum's, and the push or round is settled once
     either way. With 1.6 as the least version that branch can go.
     `tests/stock.py`, the checks of stock Reticulum behaviour the node
     relies on, passed 43 of 43 on 1.6.2 (`stock-20261205-141135`).
297. **The node's own stamps.** The node on 1.6.2 at Reticulum's default
     costs was started twice on one folder, with a stock 1.6.2 instance at
     its defaults (destination cost 23.5, path request 15.8, link 12.5)
     joined to it over TCP. The scripts are kept with the notes of this
     work. On the first start:

     | address            | stamp worth | made in       | taken in by the other instance |
     |--------------------|-------------|---------------|--------------------------------|
     | `rfed.link`        | 25.82       | 5.83 s        | 6.3 s after the node started   |
     | `rfed.node`        | 27.46       | 19.76 s       | 25.9 s                         |
     | `lxmf.propagation` | 25.33       | 1 min 58.02 s | 144.0 s                        |

     Reticulum made the three one after another on one core ("Multi-core
     stamp generation on this platform is not supported, work limited to
     single CPU core."), at 325,930 to 329,290 tries a second. A stamp
     worth 25 takes 2^25 tries on average, about 100 s at that rate. The
     same stamper run natively (arm64, Python 3.12) made four stamps worth
     25 in 56.0, 26.1, 98.3 and 38.8 s; its hashing alone does 671,525
     tries a second on one core there. On Linux Reticulum uses up to all
     the cores; the NAS was not measured. On the second start Reticulum
     loaded the three stamps it had kept ("Loaded stamp with value 25.824
     for <rfed.link…>") and announced at once; the other instance, which
     joined after those announces, had all three paths within about a
     second of asking. The suite, at costs of 8, shows the same keeping
     and loading, and the node's own link requests stamped ("Generating
     stamped key with cost 8.0").
     - The node writes "Announced <…>" when it calls `announce()`. Under
       1.6 that only queues the announce until its stamp is made: on the
       first start the line for the old address was written 25 seconds
       before its announce left.
     - Path requests wait behind a destination stamp that is being made
       (Reticulum's stamper is one thread with a queue for each, 32
       entries, path requests first).
298. **Devices, bridges and nodes that stamp nothing.** A run outside the
     suite, whose scripts are kept with the notes of this work and not in
     the repository. The node on 1.6.2 joined a stock Reticulum 1.5.2 with
     transport on, in the gateway's place: like the Rust gateway it stamps
     and checks nothing. A device on stock Reticulum 1.5.2 joined the same
     transport node. It asked for the paths to `rfed.link` and
     `lxmf.propagation`, read the two announces, opened three links to
     `rfed.link` and five to `lxmf.propagation`, and announced an address
     of its own, as an app announces its wake address. A second 1.5.2
     instance joined the node directly and asked it for the path to
     `rfed.link`. The node was started four ways, with costs of 8 for its
     own stamps:
     - as it is: Reticulum 1.6.2 stamps what the node sends and checks what
       arrives;
     - checks off: `Transport.STAMPS_ENFORCED` and
       `Transport.LR_STAMPS_ENFORCED` set false before Reticulum starts,
       two class attributes Reticulum does not document. It still stamps;
     - link cost 0: `rfed.link` asks a link cost of 0, with Reticulum's
       documented `Destination.set_link_cost`;
     - `lr_cost = 0` in the `[stamps]` section of the node's Reticulum
       config.

     |                                          | as it is  | checks off         | link cost 0 | `lr_cost = 0` |
     |------------------------------------------|-----------|--------------------|-------------|---------------|
     | the two paths, from the transport node   | yes       | yes                | yes         | yes           |
     | links to `rfed.link`                     | 0 of 3    | 3 of 3             | 3 of 3      | 3 of 3        |
     | links to `lxmf.propagation`              | 0 of 5    | 5 of 5             | 0 of 5      | 0 of 5        |
     | the device's own announce taken in       | no        | yes                | no          | no            |
     | a path request straight to the node      | no answer | answered in 0.06 s | no answer   | no answer     |

     With checks on, the node logged a refusal for each link request that
     reached it ("Validating incoming link request failed: Insufficient
     link request stamp value 0.33203125"), and dropped the announce and
     the path request without a line. A link request to `lxmf.propagation`
     passes there by chance about one time in ten (a key worth 3.25,
     LXMF's link cost for it), and none did. In each of those runs one of
     the five never reached the node: after a link that never comes up,
     the device's Reticulum drops the path and asks for it again at most
     every 20 seconds, and that request went out while it had none.
     `lr_cost = 0` did what link cost 0 did. Reticulum takes the config's
     cost for each of the node's addresses that sets none of its own
     (`Destination.get_link_cost`), so it covers `rfed.node` as well, and
     LXMF sets 3.25 on `lxmf.propagation` itself.

     What that means for each thing of ours that stamps nothing:
     - the apps (Reticulum-rust through app-links): their links to the node
       pass only with checks off or a link cost of 0, and the node takes in
       the announce of a device's wake address only with checks off. Either
       way they cannot read the node's announces (point 299);
     - the push bridges announce `rfed.push` with no stamp, as the device
       announced its address here: only with checks off does the node take
       it in, and so learn the bridge's key and send it wakes. The bridges
       were not run: those built on the M1 predate the form of section 6.4;
     - RFed-rust's nodes (point 302): node peer sync works with checks off,
       and not otherwise;
     - the gateway relays path requests as it gets them, with no stamp: a
       request that reaches the node through it is answered only with
       checks off.

     Stock Reticulum 1.5.2 and LXMF 1.1.1 read both stamped announces: their
     `umsgpack` stops after the first value, and LXMF 1.1.1 takes the node's
     `lxmf.propagation` announce for a propagation node's.
299. **The stamp at the end of an announce, read by our own code.** The
     standard says every payload is one msgpack value, and two of the
     clients that read a node's announces hold them to it:
     - app-links, which both apps use (`rfed.rs`, `unpack`: "One msgpack
       value that takes all of `bytes`"), for `rfed.link`
       (`NodeAnnounce::read`) and `lxmf.propagation`
       (`PropagationTerms::read`);
     - the web client (`lib/rfed.js`, `decode`: "Exactly one msgpack value
       from `bytes`"), for the same two.

     Their Reticulum stacks do not take the 18 bytes off, so neither
     announce of a node on 1.6 is read: app-links reports the node "not
     heard", with no name, post cost or version, and no LXMF terms. Both
     apps then leave LXMF's propagation off the node's link and cannot
     make a Distro Sync message ("LXMF's terms at the RFed node are not
     heard yet", in each app's Distro outbox). Stock Reticulum 1.5.2
     (`umsgpack`), LXMF 1.1.1, RFed-rust and LXMF-rust read the first
     value and leave the rest, and so does the node.
300. **LXMF's own peering across the versions.** LXMF 1.3.2 makes a
     peering key in its new form; LXMF 1.1.1 checks one in the old form
     only, with a workblock of 25 rounds (`LXStamper.validate_peering_key`
     in each; LXMF 1.1.1 answers an offer with a key that does not pass
     with its error for an invalid key). So LXMF's own sync runs from
     older nodes to a node on LXMF 1.3, and not back. LXMF-rust, which
     today's node runs, checks the old form only too. Node peer sync
     (section 9) is the node's own and is not touched.
301. **The path's lifetime.** Reticulum 1.6 keeps a path that is used for
     about a week, but drops one that has never been used after 12
     minutes at an instance with no transport and after 1¾ hours at a
     transport node, ten times that on an interface slower than 25,000
     bits a second; a path is used when a packet is sent or passed on
     along it. A Distro's address is announced by its node every 6 hours,
     and the node answers no path request for it. So a Distro that
     nobody sends to for 1¾ hours can be unknown to the transport nodes
     between it and a sender until its next announce, and a sender that
     asks for a path then gets none. Read from the code; not run.
302. **The whole suite on both pairs.** On 1.6.2 and 1.3.2, run
     `rfed-20261205-143015`, before the faster `stamps.py`: 901 of 907 in
     33 minutes. The six failures:
     - four in `handover`, the slow stamp check of point 295. With the
       faster one the run passed 28 of 28 (`rfed-20261205-150620`, with
       `pieces`); the node offered checked the 2,401 stamps in 54.7 s, which
       is close to the check's 60 s wait on the M1. The two checks the
       `pieces` run has for `stamps.py` passed there;
     - one in `shared`: the node exited with code 255 at its first stop,
       after "RFed node stopped". It is the intermittent failure point 256
       tells of, which main has as well; the run alone then passed 8 of 8,
       twice (`rfed-20261205-151503`, `rfed-20261205-151534`);
     - one in `real`: no old-version node is built beside this worktree.
       Given RFed-rust's build of 10-18 (`RFED_OLD_NODE`), the run stops at
       its first wait (`rfed-20261205-151606`): the rig's Reticulum takes in
       no announce of the real node, which stamps nothing. With stamp checks
       off in every Python program of the rig (a `sitecustomize.py` outside
       the repository setting the two attributes of point 298), it passed
       25 of 25 (`rfed-20261205-151639`): the node and the real node took
       each other for peers, and items went both ways, as on 1.5.2. The
       real node read the node's stamped `rfed.node` announce.
     The branch on Reticulum 1.5.2 and LXMF 1.1.1, the workspace `.venv`,
     with RFed-rust's build of 10-18 as the real node: 931 of 932 in 34.5
     minutes (`rfed-20261205-153349`). The one failure is in `shared`, as
     on 1.6.2: the node exited with code 255 (point 256), and the run
     alone then passed 8 of 8, twice (`rfed-20261205-160835`,
     `rfed-20261205-160906`). The `real` run, where neither side stamps,
     passed whole, and so did the two checks of `stamps.py`. The node's
     changes run on both pairs.
303. **What touched, or could have touched, production:** nothing. Every
     program ran on the M1, on 127.0.0.1, with folders of its own;
     nothing used AutoInterface; the main RFed checkout was not touched.
304. **The node weighs stamps with LXMF's stamper.** The node takes LXMF
     as a dependency and re-implements none of it, so `rfed/stamps.py`
     no longer hashes for itself: LXMF's `stamp_workblock` makes each
     workblock and `stamp_value` weighs each stamp. Two things stay the
     node's own, as the standard defines them: a worth is the whole part
     of what `stamp_value` gives, and a propagation stamp is worth the
     more of its two forms, the 1000-round one and the newer one whose
     workblock is the hash itself. The hash is passed as it is, since
     LXMF 1.1.1 has no `no_expand` and makes an empty workblock for 0
     rounds. The worth `validate_pn_stamp` reports is still not used
     (point 295). The checks' own workblock (`workblock` in
     `tests/device.py`) is still written from its definition, so that
     the checks hold the node's weighing to it.
     - The same worth. On both pairs LXMF's workblocks of 16 and 1000
       rounds are byte for byte the ones the node made, and over 2,000
       post stamps and 300 propagation stamps of random bytes the new
       `stamps.py` and the one it replaces gave the same worth every
       time, both forms included. Reticulum 1.6.2's `stamp_value` lies
       between the leading zero bits and 255/256 above them (its table of
       256 steps begins at 2^33, the least mantissa it can be given), so
       its whole part is the leading zero bits; LXMF 1.1.1's is the
       leading zero bits.
     - Its speed. A propagation stamp takes 25.5 ms on LXMF 1.3.2 and
       29.4 ms on LXMF 1.1.1, against 22.0 ms for the code it replaces
       (the best of three passes over 30 stamps, on the M1, whose Python
       runs under Rosetta). The node offered in `handover` checks 2,401
       of them: 62.7 and 67.3 s with LXMF 1.3.2 and 76.5 s with LXMF
       1.1.1, against 54.7 s for the code it replaces (point 302).
     - The wait in `handover`. The check gave the node offered a fixed 60
       s to say it had checked them; on the M5 that took 16.2 to 16.6 s
       (point 174). On the M1 the first run with LXMF's stamper failed
       four checks of `handover` (`rfed-20261205-190123`). The wait is
       now `CHECK_BOUND` in `tests/run.py`, 120 s. It ends when the node
       says it is done, so a run that passes waits no longer; `handover`
       then passed 13 of 13 (`rfed-20261205-191108`).
     - The whole suite on 1.6.2 and 1.3.2: 909 of 910 in 32.7 minutes
       (`rfed-20261205-192002`). The one failure is `real`, which stops at
       its first wait as in point 302; with stamp checks off in every
       Python program of the rig, as there, it passed 25 of 25
       (`rfed-20261205-195243`). On 1.5.2 and 1.1.1: 928 of 932 in 34.2
       minutes (`rfed-20261205-195446`). One failure is `shared`'s exit
       code 255 (point 256). The other three are the `chat` run, where
       LXMF 1.1.1 at chat-b refused the chat for an invalid stamp: the
       checks had made a stamp worth 8 in the newer form alone (point
       305).
305. **The checks' propagation stamps.** Since point 295, `pn_stamp` in
     `tests/device.py` took the first random stamp whose larger form was
     worth what a check asked, so about half of its stamps were worth
     that in the newer form alone. The node and LXMF 1.3.2 take either
     form; LXMF 1.1.1 weighs the 1000-round form alone. In the `chat` run
     on 1.5.2 (point 304) chat-a took such a chat in, since the node
     weighs both forms, and LXMF there handed it to chat-b, whose LXMF
     said the transfer "contained 1 message with invalid stamps, throttled
     for 3m". Read back from chat-a's store, the chat's stamp was worth 0
     in the 1000-round form and 8 in the newer one. The run on 1.5.2 of
     point 302 passed `chat` by that half chance. `pn_stamp` now makes a
     stamp whose 1000-round form is the one worth it, as today's apps
     make one. Thirty such stamps all passed LXMF 1.1.1's own
     `validate_pn_stamp` at 8, and the ones made to be worth exactly 8
     were worth exactly 8 to the node. `peers`, `chat` and `shared` on
     1.5.2 then passed 39 of 39 (`rfed-20261205-203009`). On the old pair
     a node of this branch takes a stamp worth enough in the newer form
     alone, and its LXMF then hands that message to LXMF 1.1.1 peers,
     which refuse it in the same way. On 1.6.2 and 1.3.2 no LXMF 1.1.1
     takes the node's sync (point 300).
306. **Two nodes, and the node's two options for network stamps.** The
     apps released today read a node's `rfed.link` and `lxmf.propagation`
     announces as one msgpack value that takes every byte (point 299),
     and a device on stock Reticulum 1.6.2 drops an announce that carries
     no stamp (point 293). So that each kind of device has a node, the
     node today's apps use keeps its identity and sends its announces
     without a stamp, and a second node, with an identity of its own,
     stamps its announces. Each lists the other as a peer, so a message
     reaches a device at either. Two options of the program decide what
     its Reticulum does with stamps (README.md):
     - `--stamp-announces`, on by default. `--no-stamp-announces` sets
       `RNS.Transport.STAMP_DESTINATIONS` off, and the node's
       `rfed.link`, `lxmf.propagation` and `rfed.node` announces carry no
       stamp.
     - `--take-unstamped`, on by default, sets `STAMPS_ENFORCED` and
       `LR_STAMPS_ENFORCED` off, so an announce, a path request or a link
       request that comes without a stamp is taken in.
       `--no-take-unstamped` leaves both on, as Reticulum 1.6.2 has them.

     `STAMPS_ENABLED` stays on either way, so a valid stamp is taken off
     an announce's app_data before the node or LXMF reads it. The node's
     own path requests and link requests are stamped either way
     (`STAMP_PRS` and `STAMP_LRS` are not touched): Reticulum 1.5 reads a
     path request up to the stamp and no further, and a link request's
     stamp is its key. The two are options of the program, beside
     `--rnsconfig`, and not settings in the node's folder, which hold the
     standard's own (section 10): what they decide is Reticulum's.
     `set_stamps` in `rfed/node.py` sets them once Reticulum has read its
     config, whose `[stamps]` section can only switch them on, and before
     the node makes any address, and the node logs them at its start.
     They are class attributes that Reticulum does not document, so
     `set_stamps` first checks that all four are there; where one is
     missing the node stops at its start, names it, and says it needs
     Reticulum 1.6.2 or later. Reticulum 1.5.2 has none of the four, so
     the node no longer runs on it; `requirements.txt` pins 1.6.2.

     The run `two-nodes` (`tests/run.py`) has two nodes that list each
     other: two-stamped runs with neither option, two-unstamped with
     `--no-stamp-announces`. The rig's own Reticulum stands for the apps
     of Reticulum 1.5, with six of the switches off: it stamps nothing,
     checks nothing, and reads an announce's app_data whole. A stock
     Reticulum 1.6.2 with its checks on, with a stock LXMF client
     (`tests/outsider.py`), joins both nodes, two-unstamped through a tap
     that keeps what passes. It passed 15 of 15 in 95 s on the M1
     (`rfed-20261205-203733`):
     - Each of the 5 announces of two-unstamped's `rfed.link` and
       `lxmf.propagation` that the rig took in holds exactly one msgpack
       value that takes every byte, as the apps of point 299 read it.
       Each of the 5 of two-stamped's holds 18 bytes after that value,
       the first 0xC1: the stamp.
     - The stock Reticulum, asked for a path to two-stamped's two
       addresses, held one to each and heard both announced. Asked for
       the same two of two-unstamped's, it held neither, though the tap
       saw the node answer each request once, and it heard neither
       announced, though 4 announces of each passed the tap toward it.
       Reticulum takes in the answer to its own path request past its
       ingress limit, and checks the stamp before that limit, so the
       missing stamp is what kept them out.
     - A Distro message uploaded at either node reached a device at the
       other by node peer sync, and a chat stamped at 8 by LXMF's own
       sync, each way, and each was pushed on the device's link. For that
       each node took in the other's announces: two-stamped those of
       two-unstamped, which carry no stamp, and two-unstamped those of
       two-stamped, with the stamp taken off. Both nodes took in the
       devices' link requests, which carry none.
     - Each node said at its start what its Reticulum does with stamps,
       and a node whose Reticulum lacked `LR_STAMPS_ENFORCED` stopped at
       its start and named it. Both nodes stopped with exit code 0 and
       wrote no error.

     A node joined to a shared instance was not run with either option.
     Read from Reticulum 1.6.2's code (`Transport.inbound`,
     `Identity.validate_announce`): `rnsd` checks each announce and path
     request it passes on by its own settings, its local clients' too,
     and drops those without a stamp, and its config can only switch the
     checks on. A node with `--no-stamp-announces` joined to `rnsd` would
     be heard by nothing beyond it, and one that takes in what comes
     without a stamp would get no such announce or path request. README.md
     says such a node runs a Reticulum instance of its own. Link requests
     to the node's addresses are the node's alone to check
     (`Link.validate_request`).

     The whole suite on 1.6.2 and 1.3.2, `two-nodes` with it: 914 of 917
     in 44.3 minutes (`rfed-20261205-204007`); `two-nodes` passed there
     too. One failure is `real`, which stops at its first wait, as in
     point 302. The other two are in `peers`: three minutes after the
     node's LXMF began its peering key for the stock LXMF node, it had
     not finished, so the message a device handed in for the stock client
     never went to that node, and the run stopped there. The key's cost
     is 23.2, and Reticulum 1.6.2 makes a stamp of that cost on one core
     on macOS and Windows and on every core on Linux (`RNS/Stamps.py`).
     In the other runs on 1.6.2 of this section the node's peering keys
     took 4 to 61 s; in this suite all five were slow, 25 to 101 s and
     the one unfinished, and the suite took 44.3 minutes against 32.7 in
     point 304. `peers` alone then passed 20 of 20, its key made in 37 s
     (`rfed-20261205-212452`).

     Not shown here: the released apps themselves with the two nodes,
     which is a run with the M5's devices, and LoRa. A node that today's
     apps use needs `--no-stamp-announces` in its start command, which
     `deploy/NAS.md` does not have yet. Every program ran on the M1, on
     127.0.0.1, with folders of its own.
307. **LXMF's peering with the old-version node, and three nodes.** Point
     300 found that LXMF's own sync runs from older nodes to a node on
     LXMF 1.3 and not back. Two things stood in the way back: the form of
     the peering key, and LXMF 1.3's check of a propagation node's
     announce. Two more, LXMF's own, decide which messages a new peer is
     offered.

     The key's form. LXMF 1.3.2 makes a peering key over the key material
     alone; LXMF 1.1.1 and the old-version node (LXMF-rust) check only
     the old form, over the key material expanded to a workblock of 25
     rounds. LXMF keeps the key it made with a peer and makes no other
     when the peer refuses it (`LXMPeer.offer_response` has no case for
     the refusal). A third option of the program decides the form:
     - `--old-peering-keys`, off by default, sets
       `LXMF.LXStamper.WORKBLOCK_EXPAND_ROUNDS_PEERING` to
       `WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY`, so the node's LXMF makes
       its keys in the old form, which LXMF 1.3.2, LXMF 1.1.1 and the
       old-version node all take.

     `set_stamps` sets it with the other two, before the node starts
     LXMF; where LXMF lacks either attribute the node stops at its start
     and names it, and the node logs the form at its start ("LXMF's
     peering keys: made over a workblock of 25 rounds"). A node turns it
     on before it first makes a key for a peer that checks the old form
     only.

     What the old form costs, on one core of an M1: LXMF 1.3.2's stamper
     made 200,271 tries a second in the new form and 30,272 in the old,
     whose workblock is 6,400 bytes. That is 1.3 s and 8.7 s on average
     for a key at a cost of 18, and 48 s and 318 s at 23.2. Eight keys in
     the old form at 18 took 17.82, 12.44, 4.31, 21.33, 9.92, 1.31, 23.25
     and 9.28 s, 12.46 s on average, and LXMF 1.3.2 and LXMF 1.1.1 took
     all eight. Three at 23.2 took 302.62, 58.82 and 88.35 s, and LXMF
     1.3.2 took all three. Reticulum 1.6.2 makes a stamp on one core on
     macOS and on every core on Linux at a cost of 14 or more
     (`RNS/Stamps.py`), and the old-version node works on one core on
     macOS too ("Running stamp generation on darwin, work limited to
     single CPU core"). The old-version node makes its key at the cost
     its peer announces, and LXMF checks a key it is offered against its
     own `peering_cost` (`LXMRouter.offer_request`). So a node of this
     standard that has the old-version node among its LXMF peers sets
     `peering_cost` to 18 under `[propagation]`, the old-version node's
     own (`rust/rfed-nas.config`): a key in the old form then takes
     seconds rather than minutes, and the node takes a key the
     old-version node made at 18 before. The node's own default stays
     LXMF's 23.2, for a node with no such peer.

     The announce. LXMF 1.3.2 takes another propagation node for its
     peer only from an announce that passes `pn_announce_data_is_valid`
     (`LXMF.py`), which asks that the metadata, the announce's seventh
     field, hold an implementation name (key 0xFE) and a version (key
     0x00). Nothing switches the check off, and LXMF uses the two values
     only to show them (`LXMPeer.remote_impl` and `remote_vers`, and
     lxmd's status). `Handlers.py` calls `LXMRouter.peer` only for an
     announce that passes, for a node in `static_peers` as for one LXMF
     peers with by itself, and a node in `static_peers` is a peer from
     LXMF's start with no time it was last heard, which `sync_peers`
     never picks. So LXMF 1.3.2 never syncs with a node whose announce it
     has not taken. The metadata of LXMF 1.1.1 holds the node's name
     (0x01) alone, and so did the old-version node's. LXMF 1.3.2's client
     learns a node's stamp cost through the same check
     (`LXMRouter.get_outbound_propagation_cost`): where the announce does
     not pass, it asks the network for a path, waits, and then fails the
     message ("Failed to get propagation node stamp cost, cannot generate
     propagation stamp"). Read from the code; no client on LXMF 1.3 used
     the old-version node in these runs.

     The old-version node's announce now names both, on RFed's branch
     `old-node/announce-implementation`. It starts at `0882fcc`, the
     commit the production node is built from: that build's stamp is
     `rfed=0882fccbc571 reticulum=d38cbbfb3432 lxmf=a2bbad36fe58
     app_links=b3b9869a9ec0`, and the branch is built with Reticulum-rust,
     LXMF-rust and app-links at those commits beside it. A build with
     their `main` beside it would bring in their later commits as well.
     - `f841b4f` adds to `rust/Cargo.lock` the three dependencies
       app-links lists at `b3b9869`: rmpv, serde_json and sha2 0.10.9.
       The lock already held all three at those versions, so no crate
       changes; without it a build with `--locked` stops, and one without
       marks the build stamp dirty.
     - `5448240` puts 0xFE `rfed` and 0x00 `0.1.0`, the crate's name and
       version as Cargo gives them, in the metadata of the
       `lxmf.propagation` announce, before the node's name under 0x01,
       in the order LXMF 1.3.2 writes its own. LXMF 1.1 and LXMF-rust
       read the name alone and take any other key. Its test
       `rfed_announces_its_implementation_and_version_for_lxmf_1_3` reads
       the three keys back and runs LXMF-rust's check on the announce; it
       and the two other tests of the announce passed. The build's stamp
       is `rfed=5448240f7797 reticulum=d38cbbfb3432 lxmf=a2bbad36fe58
       app_links=b3b9869a9ec0`.

     The other way needed no change. LXMF 1.3.2's announce has 8 fields,
     the costs rounded up in the sixth and as set in the eighth.
     LXMF-rust's `pn_announce_data_is_valid` takes 7 fields or more, with
     a map for the metadata and an integer for the first cost, and the
     old-version node reads the costs from the sixth.

     Which messages a new peer is offered. Both rules are LXMF 1.3.2's:
     - A node in `static_peers` whose identity Reticulum did not know
       when LXMF started is never synced with. LXMF makes a peer for each
       node in `static_peers` at its start, and `LXMPeer.__init__`
       recalls the node's identity and makes its destination from it;
       where Reticulum does not know it, neither is made ("Could not
       recall identity for LXMF propagation peer <…>, will retry identity
       resolution on next sync"). `LXMPeer.generate_peering_key` then
       recalls the identity alone, and `LXMPeer.sync` makes the
       destination only while the identity is unknown, so once the key
       is made the destination never is, and each sync stops at "Could
       not request sync to peer <…> since its identity could not be
       recalled." LXMF still takes that node's offers. Where Reticulum
       knows the identity when LXMF starts, `LXMPeer.__init__` makes the
       destination at once; read from the code, not run.
     - A node LXMF takes for its peer by its autopeering is made when its
       announce is taken, identity and destination at once, and is
       offered only the messages that come after:
       `LXMRouter.flush_peer_distribution_queue` queues a message for the
       peers LXMF has when the message comes, and `LXMRouter.peer` queues
       nothing for a new peer.

     The run `three-nodes` (`tests/run.py`) takes the place of
     `two-nodes`, and adds the old-version node and its client:
     - three-stamped runs with none of the three options;
       three-unstamped runs with `--no-stamp-announces` and
       `--old-peering-keys`. Both set `peering_cost` to 18 and list each
       other.
     - three-unstamped lists the old-version node as well, in section 11,
       and its LXMF takes it for a peer by autopeering, as it takes
       three-stamped; no node is in `static_peers`. The old-version node,
       the program `RFED_OLD_NODE` names, runs with LXMF's settings from
       `rust/rfed-nas.config`: propagation on, peering by itself,
       `peering_cost` 18, three-unstamped's `lxmf.propagation` in
       `propagation_peers`, and a stamp cost of 8 with a flexibility of
       3.
     - A stock LXMF client on Reticulum 1.5.2 and LXMF 1.1.1, the Python
       `RFED_OLD_PYTHON` names, joins the old-version node. It and ann, a
       device at three-unstamped, send each other a chat stamped at 8.
       ann's goes up once three-unstamped's LXMF has taken the
       old-version node for its peer, and the client fetches once the
       old-version node says it has stored what it was handed
       ("[lxmf.prop] processed 1 msgs: 1 stored, 0 streamed, 0 notified,
       0 bad-stamp, from peer <…>").
     - The rest is the run `two-nodes` of point 306, with three-stamped
       and three-unstamped in its two nodes' places.

     With the old-version node built from `5448240`, it passed 21 of 21
     in 168 s (`rfed-20261205-222906`):
     - New to old. three-unstamped's LXMF took the old-version node for
       its peer from its announce, made its peering key in the old form
       at 18 in 5 s, and offered it two chats between ann and bea, then
       ann's chat for the client, 23 s after ann uploaded it. The
       old-version node stored each ("0 bad-stamp"), and the client
       fetched ann's chat.
     - Old to new. The old-version node read three-unstamped's 8-field
       announce, made its peering key at 18 in about a second, and handed
       three-unstamped the client's chat, which reached ann on her link.

     With the old-version node built from `0882fcc`, as production's
     is, 19 of 21 passed in 261 s (`rfed-20261205-223211`). Old to new
     worked as above. New to old did not: LXMF at three-unstamped refused
     the old-version node's announce ("Could not validate propagation
     node announce data: Invalid announce data: No implementation name in
     metadata"), never took it for its peer, and ann's chat stayed at
     three-unstamped. These are the two failures. A run with the
     old-version node in `static_peers` failed the same two
     (`rfed-20261205-221111`).

     On the way there the run failed in three ways, all with `5448240`
     but the first:
     - The first run gave the old-version node the stamp cost of section
       11's other runs, 0, and its LXMF handed three-unstamped nothing:
       "[lxmf.prop] dropped 1 unhandled message(s) for peer … since their
       stamp value is lower than the peer's requirement of 8". A node of
       this standard asks 16 less 8 (section 13), and the old-version node
       hands a peer only what that peer takes. Production's node asks its
       clients for 8, so the run gives the old-version node production's
       settings, and its client stamps at 8.
     - With the old-version node in three-unstamped's `static_peers`
       (`rfed-20261205-221529`, 19 of 21): LXMF took its announce, made
       the key in 3 s and took its offer, and never synced with it,
       logging "Could not request sync to peer <…> since its identity
       could not be recalled." 7 times, from 45 s after the key on.
     - With autopeering, and ann's chat uploaded about 20 s before LXMF
       took the old-version node for its peer (`rfed-20261205-222134` and
       `rfed-20261205-222439`, 20 of 21 each): the old-version node was
       offered and stored the two chats between ann and bea, which came
       later, and never ann's chat for the client.

     Nothing else crossed badly. At three-unstamped, Reticulum 1.6.2
     logged "Protocol violation on TCPInterface[to_three-old/…]: Tunnel
     synthesis packet on already established tunnel" 1 to 5 times in
     each run, with each of the three builds of the old-version node.
     The old-version node sends its tunnel synthesis again on an
     interface that already has its tunnel ("synthesize_tunnel:
     sent=true", 8 to 20 times in a run's log), and Reticulum 1.6.2
     counts each as a protocol violation of that interface, which
     `rnstatus` shows, logs it at log level 6 and drops the packet
     (`Transport.tunnel_synthesize_handler`,
     `Interface.protocol_violation`); the tunnel stays as it was.

     Not shown here: a client on LXMF 1.3 at the old-version node. Its
     propagation stamps are in LXMF 1.3's own form, and the old-version
     node checks a propagation stamp over a workblock of 1000 rounds
     only (Reticulum-rust's `WORKBLOCK_EXPAND_ROUNDS_PN`), LXMF 1.3.2's
     old form; with `5448240` such a client learns the node's cost, and
     its message is weighed at the node rather than failed at the
     client. Nor the released apps with the three nodes, which is a run
     with the M5's devices, or LoRa.

     The whole suite on 1.6.2 and 1.3.2, with the old-version node built
     from `5448240` and the client on the workspace's Reticulum 1.5.2 and
     LXMF 1.1.1: 928 of 930 in 42.0 minutes (`rfed-20261205-223644`), and
     `three-nodes` passed whole there. One failure is `real`, which stops
     at its first wait, as in point 302. The other is in `shared`: the
     node exited with code 255 (point 256); the run alone then passed 8
     of 8, twice (`rfed-20261205-231904`, `rfed-20261205-231937`).

     Every program ran on the M1, on 127.0.0.1, with folders of its own.
     Nothing was pushed, built for the NAS or deployed.

308. **The released apps with the three nodes, on real devices.** The
     rig of point 307 ran on the M5, laid out as production is
     (`tests/apps/rig.sh`, README.md): Reticulum-rust's `rnsd` as the
     gateway, started first; the old-version node built from `5448240`,
     with LXMF's settings from `rust/rfed-nas.config`; today's node with
     `--no-stamp-announces --old-peering-keys`, `peering_cost` 18 and
     production's `[peering]`, with the old-version node in
     `static_peers`; the new node, stamping its announces, with
     `peering_cost` 18; and a stand-in for the Google push bridge
     (`push_stand_in.py`), which holds no push keys and pushes nothing.
     Three devices joined the gateway:
     - an iPad on Retichat 1.34 (35), which predates the version-3
       protocol, on the old-version node;
     - a Pixel 5 on Retichat for Android 0.1.21, a debug build of its
       release tag, on today's node;
     - a stock device on Reticulum 1.6.2 and LXMF 1.3.2
       (`stock_device.py`), on the new node.

     The iPad's own sends could not be driven. Its UI test runner builds
     and signs, and Xcode 26.6 then stops on iPadOS 27.2.1: "Root install
     style is not supported on this device". So the iPad's sends came from
     a simulator running 1.36 (37), whose commit only raises the version
     over 1.34's. Everything the iPad received, it received itself.

     What each check showed:
     - The iPad on the old-version node. It took the node's
       `lxmf.propagation` announce with the implementation name and
       version ("Announce VALID dest=<…>"), joined by the old protocol
       ("[RfedPropagation] 50184974: LXMF propagation on rfed.link
       (protocol version 2)"; at the node, "[rfed] notify/register stored
       lxmf subscriber=<…> delivery=<…> relay=<…>" and "[rfed]
       /propagation/stream/open linked delivery=<…>"), and at its next
       start fetched a message left for it while it was off
       ("[LXMF-DELIVERY] enter data_len=144 method=Some(3)").
     - Today's node and its static peer. At its first start Reticulum did
       not know the old-version node, and LXMF logged "Could not recall
       identity for LXMF propagation peer <…>, will retry identity
       resolution on next sync". Restarted once the node was known, it
       logged "Loaded 8 known destinations from storage" and "Rebuilt peer
       <…> with 0 unhandled messages", synced with it ("Initiating LXMF
       Propagation Node sync with peer <…>"), and the old-version node
       stored what it was handed ("[lxmf.prop] processed 1 msgs: 1 stored,
       0 streamed, 0 notified, 0 bad-stamp, from peer <…>"). Point 307
       read this case from the code; this is it run.
     - The Pixel on today's node. Its hello was answered. It sent the
       token's old-form removal to the bridge's `fcm.unregister`, and once
       Reticulum proved it, registered the token in the new form ("the
       bridge proved the token's old-form removal: registering it in the
       new form", "RfedNotify: relay via <…> at <…>: registered"). A
       message for it while it was stopped brought a wake, which the
       bridge proved in 5 ms. The stand-in pushes nothing, so the wake
       reached the app through its debug receiver (`--es op wake`), here
       and below, and the app then fetched the message.
       It made a Distro, which today's node registered and announced, and
       the Distro Sync message of a chat sent as the Distro was taken
       ("Request /distro/sync from <…> on link <…>: answered 0.025 s after
       it arrived"). The node shows as heard with LXMF's terms known: the
       app logs "LXMF propagation on rfed.link, stamped at 8" only for a
       node whose announce it holds, with LXMF's stamp cost read from it.
     - The Pixel and the iPad. Online, both ways went direct. Offline,
       both ways crossed both nodes' peering: the Pixel's chat went to
       today's node, which synced it to the old-version node, and the iPad
       fetched it at its start; a chat from the iPad's code went to the
       old-version node, which synced it to today's node, which woke the
       Pixel through the bridge, and the Pixel fetched it.
     - The stock device and the Pixel. The Pixel took the stock device's
       stamped announce from a path response ("Announce VALID dest=<…>")
       and named the contact from it. Its chats reached the stock device,
       online and offline, through the nodes only: Reticulum 1.6.2 takes a
       link request only with a key ground to the destination's link cost
       (`Link.validate_request`), which the app does not grind, so after
       5 s the app handed each chat to today's node, which passed it on to
       the new node, and the stock device fetched it ("received from <…>:
       'check4-online_pixel-to-stock_0055' (signature checked: False,
       method 3)"). The signature was not checked because the stock device
       has no key for the Pixel. The other way, nothing left the stock
       device. Reticulum 1.6.2 drops an announce without a network stamp
       before it takes the key (`Identity.validate_announce`), path
       responses too (point 293). After a path request for the Pixel one
       announce came and was dropped, and LXMF had no key to encrypt to
       ("not sent to <…>: its key is not known (no announce of it was
       taken)"). So a device on stock Reticulum 1.6.2 cannot send to
       anyone on the released apps, whichever node each uses.
     - The stock device and the iPad, offline. Nothing left the stock
       device, for the same reason. As a probe, the stock device was given
       the iPad's key by hand, which no stock device does. The new node
       took the chat, today's node offered it to the old-version node, and
       the old-version node refused its stamp and stopped taking today's
       node's transfers for 3 minutes ("[lxmf.prop] processed 1 msgs: 0
       stored, 0 streamed, 0 notified, 1 bad-stamp, from peer <…>",
       "[lxmf.prop] propagation transfer from peer <…> contained 1 message
       with invalid stamps, throttled for 180s"). Today's node counted the
       hand-over as done ("Syncing 1 messages to peer <…> completed") and
       did not offer the chat again. Given the Pixel's key the same way,
       the stock device's chat reached the Pixel through the new node,
       today's node and a wake.

     Also seen:
     - Android froze the Pixel's app in the background with the screen
       off (`dumpsys activity processes`: `isFrozen=true`). A broadcast to
       its debug receiver thaws it, and the thaw interrupted its TCP read,
       which the app takes for a socket error ("TCP read loop: socket
       error on fd=90: Interrupted system call (os error 4)", then
       "Interface Staging RPi transitioned offline"); the interface came
       back 5 s later. It happened at 7 broadcasts, and not at the three
       that came 7 to 9 s after another. A chat sent in those 5 s went by
       propagation, and a first chat to an address whose key the app did
       not have yet stayed unsent ("Could not resolve destination for
       <…>: Destination public key not found in known destinations"); the
       app did not try it again when the key came 6 s later. The later
       sends thawed the app first.
     - Two Distro Sync messages the Pixel owed from before the run, for a
       Distro it no longer held, were refused `not_registered` each time
       its link came up, as section 5.5 has it.

     Both devices ended as backed up. The iPad: Retichat 1.34 (35), all 70
     files of its two folders as backed up by md5, the same files and
     folders, and the same apps. The Pixel: the package that was there
     (0.1.18, version code 20), all 108 files of its data folder as backed
     up by md5, its settings file as backed up, and its radios as they
     were. The first `ipad.sh back` used devicectl's
     `--remove-existing-content`, which empties the folder that holds the
     destination, and it left 5 of the 70 files; the backup was then
     copied back over them. `ipad.sh` now never uses that option.

     Not shown here: the iPad driven by hand or by its UI, LoRa, and the
     updated apps. Nothing was pushed, built for the NAS or deployed, and
     production was not touched.

309. **The old-version node takes LXMF 1.3's newer form of the
     propagation stamp.** The old-version node weighed a propagation stamp
     in the 1000-round form alone. LXMF 1.3 stamps over the message's hash
     itself, so the old-version node refused its messages, but for the one
     in 32 whose stamp happened to be worth its 5 in the other form too.
     Point 308's probe showed what follows: the old-version node turns
     away the transfers of the peer that hands such a message over for 3
     minutes, which holds up everything else that peer has for it, and
     the message is lost, since the peer counts the transfer as done.
     LXMF 1.3 clients already send stamps in the newer form to
     today's node. LXMF 1.1.1 refuses them there; on LXMF 1.3.2 today's
     node takes them and hands them on to the old-version node.

     `b6d5ae5` on `old-node/announce-implementation` gives the
     old-version node LXMF 1.3.2's check (`rust/rfed/src/propagation_stamp.rs`):
     a stamp is taken when it is worth the cost in either form, and it is
     worth the more of its two forms, as this branch's node weighs it
     (`rfed/stamps.py`). The message is stored under that worth, and the
     old-version node compares it with a peer's cost when it chooses what
     to offer that peer. A stamp in the 1000-round form, the form the apps
     make, is checked as before. `cargo test -p rfed` passed 375 of 375.
     Six of them are new. Four use three stamps for one message that LXMF
     1.3.2 packed for propagation:
     - one made by LXMF 1.3.2's `LXMessage.get_propagation_stamp` at 8,
       worth 12 in the newer form and 0 in the other, is taken, where the
       1000-round check alone refuses it;
     - one made by LXMF 1.1.1's `LXStamper.generate_stamp` at 8, worth 8
       and 0, is taken with the worth the old check gives it;
     - one worth 4 in both forms is refused at the old-version node's 5,
       its cost of 8 less its flexibility of 3.

     The other two refuse a message too short to be LXMF's at any cost,
     and check that a batch keeps its order, whether it is checked on one
     core or, past 256 messages, split across the cores.

     The three-node run (point 307) has three new checks:
     - The stock LXMF client of the stock Reticulum 1.6.2 sends a chat
       through three-stamped, its stamp in the newer form at 16. LXMF hands
       it from three-stamped to three-unstamped and on to the old-version
       node, which stores it under the more of its two worths, and the
       old-version node's LXMF 1.1 client fetches it.
     - ann then uploads a chat at three-unstamped for that client, and
       three-unstamped hands it to the old-version node at LXMF's next
       sync; no node logs a hold-off ("throttled") in the whole run.
     - A second stock client of Reticulum 1.6.2 and LXMF 1.3.2 joins the
       old-version node and uses it as its propagation node. A stock
       Reticulum 1.6.2 drops the old-version node's announces, which carry
       no stamp, so it never learns that node's key: this client runs with
       `--takes-unstamped` (`tests/outsider.py`), which switches off
       Reticulum's check as the node's own `--take-unstamped` does.
       Reticulum's config has no setting for it. Its LXMF stamps the chat
       in the newer form at the old-version node's 8; the old-version node
       takes it, and hands it to three-unstamped, whose LXMF takes a stamp
       worth 8 or more, and ann gets it on her link.

     The old-version node was built from `b6d5ae5`'s tree; that build's
     stamp reads `d5940a0`, the same tree before the commit's message was
     corrected. With it the run passed 25 of 25 in 4.5 minutes
     (`rfed-20261206-013757`):
     - The chat through three-stamped had a stamp worth 20 in the newer
       form and 3 in the 1000-round form. three-stamped and
       three-unstamped each handed it on ("Syncing 1 messages to peer <…>
       completed"), the old-version node stored it under 20 ("[lxmf.prop]
       processed 1 msgs: 1 stored, 0 streamed, 0 notified, 0 bad-stamp,
       from peer <…>"), and its client fetched it.
     - ann's next chat for that client was stored at three-unstamped's
       next sync, and no node logged "throttled" in the run.
     - The stock client at the old-version node took its announce, and
       its chat's stamp was worth 8 in the newer form and 2 in the other.
       The old-version node stored it under 8 ("processed 1 msgs: 1
       stored, 0 streamed, 0 notified, 0 bad-stamp, from a sender with no
       identity (handled as a client's)"), offered it to three-unstamped's
       LXMF a second later ("[lxmf.prop] offering 1 message(s) to peer
       <…>"), and three-unstamped pushed it on ann's link.

     In the 1000-round form both stamps were worth less than 5, the
     old-version node's cost, and the build before, `5448240`, weighs
     that form alone. With that build the same run passed 22 of 25
     (`rfed-20261206-014238`), and the three new checks failed:
     - three-stamped and three-unstamped each handed the chat through
       three-stamped on and counted it as done. The old-version node
       refused it and turned away three-unstamped's transfers
       ("[lxmf.prop] processed 1 msgs: 0 stored, 0 streamed, 0 notified,
       1 bad-stamp, from peer <…>", "[lxmf.prop] propagation transfer
       from peer <…> contained 1 message with invalid stamps, throttled
       for 180s"). Its client never got the chat.
     - ann's next chat for that client waited at three-unstamped. Its
       offer at the next sync was turned away ("[lxmf.prop] propagation
       offer from node <…> rejected, throttled for 132s more"), and
       three-unstamped's LXMF put off its next sync for 5 minutes
       ("Remote indicated that we're throttled, postponing sync for 5m").
       After a hold-off LXMF 1.3.2 waits its own `PN_STAMP_THROTTLE` of
       300 seconds; LXMF 1.1.1 and the old-version node wait 180.
     - The stock client at the old-version node counted its chat as
       sent, since the link proved the upload, and the old-version node
       dropped it ("[lxmf.prop] 1 message(s) from a sender with no
       identity (handled as a client's) dropped, after the link proved the
       upload: 1 with an invalid stamp (cost 5 required): <…>"). ann
       never got it.

     Neither sender was told: three-unstamped and the stock client both
     counted the chat as handed over.

     What else changes: the old-version node now hands messages stamped
     in the newer form on to its LXMF peers. A peer on LXMF 1.1.1 refuses
     them and holds the old-version node off for 3 minutes, as it does any
     node on LXMF 1.3 (point 305); the nodes of this branch take them. The
     apps stamp in the 1000-round form, which is checked as before, so
     nothing they do changes and no device run was made. Nothing was
     pushed, built for the NAS or deployed.

310. **`real` turns the rig's stamp checks off itself.** On Reticulum
     1.6.2 the run stopped at its first wait every time (points 302,
     304, 306 and 307): the rig's Reticulum checks network stamps, and
     the real old-version nodes make none, so it took in none of their
     announces. It passed only with the checks switched off from
     outside the repository. In production the old-version node makes
     no stamp either, and the node of this standard takes in traffic
     without one (`--take-unstamped`, its default). So `real` now turns
     off the rig's two checks, `RNS.Transport.STAMPS_ENFORCED` and
     `LR_STAMPS_ENFORCED`, for its own run and puts them back after it,
     and its listener at real-1 runs with `--takes-unstamped`. The rig
     still stamps what it sends, and takes a stamp off an announce's
     app_data, so it reads the node's stamped announces as before.

     On 1.6.2 and 1.3.2, with the old-version node built from
     `b6d5ae5`'s tree: 25 of 25 (`rfed-20261206-030146`).
