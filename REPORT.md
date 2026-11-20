# Stages 1 to 5 of the RFed node in Python, and the three changes at `161a818`: report

Stage 1 was written on 2026-11-19, stages 2 to 5 on 2026-11-20, and the three
changes that followed stage 5 on the same day.

Built from the standard `RFed-spec-next/RFed.md`, branch `next-protocol`.
The node as it stands is built from commit `161a818`, which took in the
findings of stage 5 and settled its open points. Three of its decisions
change the node: no stamp is asked until the operator sets a cost, the node
remembers the ids of what it has stored, and nothing is sent with an offer.
They are told under "After stage 5" in section 1, and the readings taken
while building them are points 106 to 116 of section 6. Points 117 to 146
are the places where the standard's text and the node still part, found by
reading seven of its sections against the node.

Stage 5 was built from commit `b420575`, which took in the findings of stage
4. Stage 1 was built from `b2dd1e5`, stage 2 from `d80971b`, stage 3 from
`cc29833` and stage 4 from `1a43a8e`. What each later commit changed in the
sections already built is what the stage before it had built, so that code
needed no change for it.

## 1. What is built

The node of sections 2 to 11 of the standard: everything the standard asks
of a node. It runs as `python -m rfed`, on RNS 1.5.2 and LXMF 1.1.1 as they
are installed in the workspace `.venv`. It imports both and changes or
copies nothing of either. Nothing was translated from `RFed-rust/` or from
the Rust ports. For stage 5 the old node's own sync code was read for how
today's sync behaves, as the brief allows, and the Python was written from
that behaviour. Section 3 lists each thing taken from it, and each thing
taken from LXMF (stage 5, point 1).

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

- **Section 9.1, the peers.** A node's peers are the nodes its settings list
  (`[peering] static_peers`) and the nodes whose link announce, with version
  3, it has heard. With `from_static_only` only the listed ones are. The
  node keeps its peers in its store, so it knows them after a restart. A
  peer that is not listed is forgotten when the node has not heard it for 14
  days, counted from its last announce or from the last round with it that
  worked. A listed peer is never forgotten.
- **Section 9.1, the rounds.** With each peer the node runs rounds, one at a
  time: a link to the peer's `rfed.link`, identify with the node's own
  identity, `/node/offer`, `/node/get` if anything is wanted, close. After a
  round that worked the next one starts 10 seconds later. After one that
  failed or was refused the wait doubles: 20 seconds, 40, and so on up to an
  hour. The peer's announce ends the wait, and so does a round that works. A
  round in which the peer handed over an item that did not pass counts as
  failed, and after it the peer's announce does not end the wait.
- **Section 9.2, the two requests.** They are answered only to a peer. A
  caller with no identity on its link gets `[false, "no_identity"]`, and one
  whose identity gives no peer's address `[false, "not_a_peer"]`.
  `/node/offer` is answered with one entry `[hash, id, value]` for every
  item the node stores, the value being what the item's stamp is worth.
  `/node/get` is answered with one `bin` that holds the items asked for,
  each with its stamp, and a Distro Sync message with its mark in front. One
  answer carries up to 100 MB and all answers of an hour up to 1000 MB
  (section 10). What does not fit comes in a later round.
- **What a node wants of an offer.** An entry whose hash is a channel one of
  its devices subscribes to, or a Distro Address one of them is registered
  under; whose id it does not remember (below, "After stage 5"); and whose
  value is at least its own cost less its flexibility. For a post that is the
  cost the node announces, and for a Distro message the cost LXMF asks here.
  A silent registration counts like an active one.
- **Section 9.3, taking items in.** The node takes nothing on a peer's word.
  It makes the id itself, checks the stamp itself, and takes only an id it
  asked for in this round. What passes is stored with its stamp and fanned
  out through the place every item comes through. So a device is pushed,
  queued and woken for it as for an item a device handed in, and for a
  silent registration it is kept and nothing more. What does not pass is not
  stored. The others of the same answer are kept, and the round counts as
  failed.
- **Section 11, old-version nodes.** The node holds `rfed.node` under its
  identity and announces it with the old app_data, each time it announces
  itself. There it answers `/rfed/offer` and `/rfed/get` in today's forms to
  any caller, and `/rfed/backup/push` with the bare `true`, keeping nothing.
  It runs rounds, with those two paths, with the old-version nodes its
  settings list and with no other. Every byte string of the two requests is
  a msgpack array of integers there, in both directions. An item taken from
  an old-version node is stored under the id this standard gives it, with
  the id the old-version node gave kept beside it. It has no stamp and is
  worth 0 to the nodes of this standard.
- **Which kind of node a listed address is.** `static_peers` is one list of
  addresses. The node learns the kind from the identity Reticulum knows for
  the address: a new-version peer when that identity makes the address an
  `rfed.link` address, an old-version node when it makes it an `rfed.node`
  address. Until it knows the identity it does nothing with the address but
  ask the network for its path.
- **Not built, as the brief says:** the apps, a push bridge, anything of
  production. Nothing changed in how channels and Distros work.

### After stage 5: the three changes at `161a818`

The standard at `161a818` settles the open points of stage 5 (section 7).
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
  the node's own `/node/offer` and of its own `/rfed/offer` is the empty
  list. As before, the node reads nothing of what a caller sends with
  either.

So the return of point 95 no longer happens. An item a node has let go of is
not fetched back from a peer that still offers it, and no device is handed
it or woken for it a second time. The store's form changed with B, so its
build number is 6 now, and nothing is converted (point 116).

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
| `rfed/peers.py` | Section 9, in the standard's own order: 9.1 the peers and the rounds, 9.2 the two requests, 9.3 taking items in |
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
  the wait between two rounds with a peer. What has outlived its time is
  forgotten at the start of each request, each time LXMF takes in a message
  and at each step of a round, so nothing that has expired is ever acted on.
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
  in a short transaction of its own (section 3, "The changes at `161a818`",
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
  which kind of node it is, when it was last heard, the wait that runs, when
  the next round is due, and whether its last round brought an item that did
  not pass. All of it is the same after a restart (section 3, stage 5, point
  2).
- A round is driven by Reticulum's own reports: the link came up, an answer
  arrived, the link closed, a request failed. One thread starts the rounds
  that are due and sleeps until the next one is. No round holds the store's
  lock while it waits for the network, none runs on the thread of a request
  the node is answering, and no timer of the node's ends one.
- An answer of node peer sync that holds anything leaves as a Reticulum
  Resource the node makes itself, without compression. The node reads the
  items of a `/node/get` one at a time from its store, and holds the whole
  answer in memory once before it hands it to Reticulum.
- What a stamp is worth is worked out once, when the item arrives, and kept
  with the item. So `/node/offer` reads three small columns of every item
  and no item's body.
- The bytes that the answers of an hour have carried are counted in memory.
  A node that is started again begins a new hour.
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

For section 9 two more things stand around the node. A scripted peer
(`ScriptedNode` in `tests/device.py`) is as much of a node as node peer sync
sees of one: it hosts a link address in the checks' own Reticulum, announces
it, and answers `/node/offer` and `/node/get` with what the check has put
there, so a check can offer and hand over exactly the items it means to, the
wrong ones among them. And real nodes are joined to each other: a node can
listen for other nodes of the run, which join it by a TCP connection of
their own, so that chains can be made in which two nodes never hear each
other.

For section 11 there are two stand-ins and the real thing. The scripted peer
can stand in for an old-version node: it then hosts `rfed.node` and speaks
the old forms. `OldDevice` is a device of the old protocol, scripted from
the old node's own test clients. And `RealOldNode` starts the old-version
node itself, the program RFed-rust built on the M5, with a data folder of
its own under the run's folder and interfaces on 127.0.0.1 alone.

`tests/measure.py` is not a check. It measures what a round costs at stores
of 1,000, 10,000 and 100,000 items (section 3, stage 5, point 3), and what
working out what a node wants costs when it remembers 600,000 ids (section
3, "The changes at `161a818`", point 1).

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

How to run them (on the M5, from this folder on the M1):

    rsync -a --delete --exclude runs/ --exclude __pycache__/ --exclude .git/ ./ 192.168.2.120:/Users/james/Offline/Reticulum/RFed-python/
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/run.py'
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/stock.py'
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/measure.py'

`--only RUN ...` runs some of the runs alone. The `real` run needs the
old-version node built at `RFed-rust/target/release/rfed`; nothing of that
checkout is changed.

Results on the M5 on 2026-11-20, with Python 3.13.16 and stock rns 1.5.2 and
lxmf 1.1.1, on the code of commit `f4d49a0`. Every check was run three times
in a row:

| | Passed | Failed | Time |
|---|---|---|---|
| `tests/run.py`, first run | 778 | 0 | 823.2 s |
| `tests/run.py`, second run | 778 | 0 | 821.2 s |
| `tests/run.py`, third run | 778 | 0 | 824.1 s |
| `tests/stock.py`, once | 27 | 0 | 79.3 s |

The three runs name the same 778 checks. One of them names a time it
measures, the seconds after which a round with no answer ends: 12.1, 12.1
and 12.0.

The code is that of commit `f4d49a0`: the checksums of the 20 Python files
under `rfed/` and `tests/` on the M5, taken before the runs and after them,
are that commit's. The node's part of the three changes is commits
`1d3a087` and `d5bb737` (the second changes two comments and no statement),
and the checks are `45d1ece` and `f4d49a0`. A run of `45d1ece`, before the
last two checks were added, passed with 776 checks in 820.9 s.

Stage 5 had 741 checks. 718 of them are there as they were: 716 word for
word, and 2 that differ only in a number they measure or count. The other
23 said what the node no longer does, or have had their words moved on
with it. Each has a check in its place that says what the node does now:

- the default cost: a node with no settings announces no cost, and the
  checks of a tier's defaults set the cost they need;
- the list of ids that went with an offer: the empty list now, at both
  addresses;
- what a node wants of an offer, where "holds" is now "remembers";
- an item the node has let go of: handed in again it was taken as new, and
  it is answered `[true]` now; offered by a peer it was fetched and handed
  to the devices again (the return of point 95), and it is wanted from no
  peer now.

With those 23, 60 checks are new or have new words. Of stage 4's 594
checks, 581 are still there word for word. One counts more answers, one had
its words moved on at stage 5, and 11 are among the 23.

The checks, by the section each one proves:

| Section | Stage 1 | Stage 2 | Stage 3 | Stage 4 | Stage 5 | Now |
|---|---|---|---|---|---|---|
| 2, the address and the announce | 8 | 8 | 8 | 8 | 8 | 8 |
| 3.1, opening the link | 11 | 11 | 11 | 11 | 11 | 11 |
| 3.2, the hello | 16 | 27 | 34 | 46 | 46 | 47 |
| 3.3, requests | 8 | 8 | 7 | 7 | 7 | 7 |
| 3.4, live delivery | 13 | 17 | 17 | 18 | 18 | 18 |
| 3.5, pulling | 16 | 20 | 21 | 21 | 21 | 21 |
| 3.6, forget me | 11 | 17 | 18 | 18 | 18 | 18 |
| 4.1, subscribing | 8 | 9 | 9 | 9 | 9 | 9 |
| 4.2, posting | 22 | 24 | 24 | 25 | 25 | 26 |
| 4.3, Channel Fanout | 5 | 5 | 5 | 6 | 6 | 6 |
| 4.4, pulling a channel | 2 | 2 | 2 | 2 | 2 | 2 |
| 5.1, registering under a Distro |  | 11 | 11 | 11 | 11 | 11 |
| 5.2, the Distro's announce |  | 20 | 20 | 22 | 22 | 22 |
| 5.3, catching a message, and the Distro Fanout |  | 11 | 11 | 11 | 11 | 11 |
| 5.4, pulling Distro messages |  | 10 | 10 | 10 | 10 | 10 |
| 5.5, Distro Sync, and its two bounds for a wake |  | 21 | 28 | 28 | 28 | 28 |
| 6.1, when a node wakes a device |  |  | 28 | 29 | 29 | 29 |
| 6.2, the alias and the relays |  |  | 16 | 16 | 16 | 16 |
| 6.3, the wake |  |  | 18 | 18 | 18 | 18 |
| 6.4, the stand-in bridge speaking as a bridge would |  |  | 8 | 8 | 8 | 8 |
| 7, a home node and a backup node with node peer sync between them |  |  |  |  | 1 | 1 |
| 7.1, the registration's state, and a node that takes no backup registrations |  |  |  | 19 | 21 | 21 |
| 7.2, what a node does for a silent registration, and the hello with `since` |  |  |  | 35 | 37 | 37 |
| 7.3, the app's side, as the scripted device plays it |  |  |  | 8 | 9 | 9 |
| 8, the LXMF propagation node |  | 43 | 44 | 45 | 45 | 45 |
| 9, an item's way from a device at one node to a device at another |  |  |  |  | 8 | 8 |
| 9.1, the peers, the rounds and their waits |  |  |  |  | 23 | 23 |
| 9.2, the two requests, what a node wants, and the two limits |  |  |  |  | 27 | 31 |
| 9.3, taking items in |  |  |  |  | 13 | 14 |
| 10, lifetimes, limits, settings, the two tiers and the remembered ids | 25 | 45 | 55 | 85 | 87 | 104 |
| 11, old-version nodes |  |  |  |  | 37 | 44 |
| The program itself: it stops when it is told to, it closes its links, it wrote no error and broke the 5-second rule nowhere | 25 | 53 | 67 | 78 | 109 | 115 |
| All | 170 | 362 | 472 | 594 | 741 | 778 |

The folders of these runs are on the M5 under `tests/runs/`:
`rfed-20261120-113834`, `rfed-20261120-115218` and `rfed-20261120-120600`,
and `stock-20261120-121945`. Each holds `result.json` with every check, each
node's output and each node's stores. Nothing of this work is left running on
the M5, the old-version node included.

The checks are twenty-one runs, one after the other. Each has a node or more
of its own, the real program with its own settings. The last eight are stage
5's:

| Run | Its node | What it checks |
|---|---|---|
| `defaults` | no settings file; then the same node with a VIP device listed and nothing else set; then with the two costs set, 16 and 8; then with a cost of 2 | a node with nothing set asks no stamp: nil for the cost in its announce and in its old address's announce, a post with no stamp taken from a device and from a peer, a post wanted from a peer whatever it is worth, and 0 at position 6 of a VIP's hello; an operator's two costs, each with its tier's default flexibility; a cost at or below its flexibility, which is announced and asks nothing; LXMF's own defaults, as its announce says them; LXMF's announce 20 seconds after the node is up; a relay is taken, since `allow_notify_registration` is yes by default |
| `main` | cost 6, flexibility 2, a 3-second announce interval | most of sections 2, 3 and 4, and their lifetimes; a post the node remembers handed in again, 30 days after it arrived and an hour short of 180, and the same post taken as new an hour past the 180 |
| `no-cost` | `stamp_cost = 0` | nil cost in the announce, nil stamps, the default queue of 256 and page of 25, the whole queue of 4096 |
| `small` | a queue of 5, a page of 3, storage of 3000 bytes | the tier's settings, the storage limit, `failed`; a post the store dropped to make room is not taken again, from the device that hands it in or from a peer that offers it, and a device with a relay and the wake flag is woken for neither |
| `closed` | `allow_subscription = no`, `allow_notify_registration = no`, `backup = no` | `not_allowed`, for a subscription and for a relay; `no_backup` for a silent hello, and the announce's `backup` false |
| `settings` | fifteen wrong settings files, eleven of them wrong forms of `backup`, `[vip] subscribers` and `[policy.vip]`; and a store made by another build | the node does not start, and says why |
| `distros` | LXMF's cost 13 with a flexibility of 10, a 3-second announce interval | sections 5 and 8 through two devices under one Distro, a stock LXMF client and a third instance that listens; their lifetimes; a Distro Sync message the node remembers handed in again after its 30 days, and taken as new once its id is forgotten |
| `limits` | storage of 1500 bytes, a queue of 5, a page of 3, LXMF's limit of 2 kB a message | `too_large` and `failed` for Distro messages and uploads; the queue and page limits across posts and Distro messages; a Distro message the store dropped to make room, uploaded again, is answered `[true]` and handed to no one |
| `peers` | LXMF's cost 13 | a stock LXMF propagation node beside the node: the three cases of section 8 for messages that come from a peer, what a device uploads going out to the peer, a device with a relay woken for what the peer brought, and a device whose registration is silent getting nothing of it |
| `wakes` | no stamp for a post, LXMF's cost 13 with a flexibility of 13; the stand-in bridge beside the node | section 6 through devices that host their wake address, devices behind the bridge, and one with both: the relays and their limit; every row of the table of 6.1 in every state; both ways a wake travels, with the sizes; no path, and no key for a bridge; the replaced link of 3.2; a node that stops with pushes on their way; the relays' year |
| `bounds` | the same settings | the two bounds of section 5.5, each from one below it |
| `backup` | a home node and a backup node, both with no stamp for a post and LXMF's cost 13 with a flexibility of 13 | section 7: a silent registration takes every request; every row of the table of 6.1 for a silent device, with its link and without; the hello with `since`, by the clock; back to silent, with pushes on their way; two hellos on one link; the app of 7.3 through a home node that goes down and comes back; the state after a restart; a silent registration's lifetimes |
| `vip` | two nodes that list two VIP devices: one with the two tiers set apart, and one whose VIP tier asks no stamp, which is then started again with a VIP tier left at its defaults | section 10: each of the six settings for a VIP device and a default device side by side; position 6 as a number, as 0 and as nil; a cost set for the default tier alone asks the VIP devices none; the queue's limits at a hello with `since`; what the node stores for a VIP's post |
| `sync` | three nodes in a chain, a - b - c. No node runs Reticulum's transport, so a and c never hear each other. b lists a; c lists no one and no one lists c; b announces every 6 seconds; the stand-in bridge beside b | section 9 between real nodes: a listed peer that has never announced, and peers found by their announces; a post, a Distro message and a Distro Sync message made at a reaching the devices of b and then of c; what sync brings pushed, queued and woken for as section 6.1 says, straight and through the bridge, and kept for a silent device; a node that has just started refused as no peer; the peers and a running wait kept over a restart; nothing handed to a device twice; an item that a node let go of after its 30 days not coming back from the peer that still offers it, with no device handed it or woken (the return of point 95), and the same item taken again once its id is forgotten after 180 days; a round with a peer that has stopped |
| `forms` | one node (a post costs 6 less 2, LXMF asks 13 less 10, one VIP device), scripted peers, one of them listed, and a listed address nothing answers for | sections 9.1 to 9.3 request by request: who is answered; the forms of both requests and both answers; the empty list the node sends with its offer, and that nothing sent with an offer is read; what a node wants of an offer of 11 entries; an item that was never stored here, because no device was here for it, wanted once a device subscribes; what is taken in and fanned out; seven kinds of item that do not pass, each handed over between two that do; the 10 seconds, the doubling wait up to an hour, the announce that ends a wait and the one that does not; one round at a time; a round whose answer never comes and one whose link drops; an announce that answers a path request; forgetting a peer after 14 days |
| `costs` | three nodes that list each other and ask different costs: of a post 16 less 3, 8, and none; of a VIP's post 8 less 2 and none; LXMF 13 less 5, 13 less 10 and 13 less 13 | sections 9.2 and 9.3 between real nodes: each node wants and takes only what is worth its own cost; a VIP's post stops where more is asked; LXMF's cost decides for Distro messages; an item with no stamp passes only where the cost is 0; what each node keeps as an item's worth |
| `allowance` | a node that takes only its listed peers, whose answers carry 2000 bytes and 7000 in an hour; a node beside it; scripted peers | `from_static_only`; the two limits of 9.2: what does not fit is left out and comes later, the items after it are still looked at, an item larger than one answer is never handed over, one hour for all callers and for the old address with them, what the node says in its log, and a new hour after a restart |
| `backup-sync` | a home node and a backup node that list each other | section 7 with node peer sync: what is made at the home node arrives at the backup node for a silent registration and is kept; the hello with `since` after the home node stops; pushes and wakes for what sync brings once the registration is active; silent again |
| `old` | a node that lists a scripted old-version node and an address that is neither kind of node's; three more nodes of this standard beside it, one of which lists the node's old address; an old-version node that is not listed | section 11 against the stand-in: the old address and its announce; rounds with the listed old-version node and with no other; the two old requests in both directions, every byte string an array of integers; the ids, and what is named by which; an item from an old-version node worth 0 and passing on only to a node that asks no cost; `/rfed/backup/push`; a node of this standard listed by its old address; what the node has let go of not coming back from an old-version node, under the id that node gave or under one the node has never seen; the ids an old-version node gave forgotten with their items' own |
| `pieces` | no node: parts of the node's own code, called directly | the turn of the hour, which no check can wait for; the old form of a byte string for every kind of byte, and what is not read as one; the headers the node writes itself; an answer that ends in the middle of an item; the version an announce tells; the ids the node remembers, second by second at the store alone; what a node wants of 1,106 offered entries, 450 of which it remembers, looked up 400 at a time |
| `real` | two real old-version nodes, each with a device of the old protocol, and a node of this standard between them that lists the first | section 11 against the real program (below); rounds with it that send the empty list; an item the node has let go of not coming back from it |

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

- **The waits are checked by the clock where they are short, and by the
  store's clock where they are long.** The 10 seconds, the first 20 and 40,
  and Reticulum's own timeouts are waited for and measured. For the doubling
  up to an hour and the 14 days the node is stopped, its peers are made
  older in its store, and it is started again, as the lifetimes are checked:
  the real program, with no test switch in it. So the checks see the wait go
  20, 40, and on to 3600 twice, a peer kept 13.9 days after its announce and
  forgotten at 14.2, and another kept because a round with it worked 10 days
  later.
- **Every kind of item that does not pass is handed over between two posts
  that do.** The check sees that the bad one is not stored under any id and
  not fanned out, that the other two are, that the round counts as failed
  with the next one 20 seconds away, and that the peer's announce does not
  end that wait.
- **A stamp is made to be worth exactly what the check says.** So "one below
  the least" and "exactly the least" are tried on both sides of every cost:
  what a node asks for, and what it takes.
- **Items go through real nodes with real devices at the ends.** In the
  `sync` and `costs` runs a device makes the item at one node and a device
  at another node is pushed it, or woken for it and pulls it. Each device
  compares what it got with what was made, byte for byte.
- **The stores are read afterwards.** Each node is stopped and its store
  opened: the items, their ids, their stamps and what each is worth, the
  peers, and the ids old-version nodes gave.
- **The turn of an hour, and the old form of every byte,** are checked on
  the node's own code with no network (`pieces`).
- **The remembered ids are checked as the lifetimes are.** The node is
  stopped, what it stores is made 30 days old, or the ids it remembers 180
  days, and it is started again: the real program, with no test switch in
  it. A peer, a real node or a scripted one, goes on offering what the node
  has let go of, and the check reads in the node's own line for each round
  how many entries were offered, wanted, handed over and taken in. For the
  storage limit nothing is made older: the store holds 3000 bytes, and it
  drops two posts to make room for later ones. In both cases a device that
  holds no link and has a relay stands by: a wake would reach it, and the
  check counts the wakes that do. Each stopped node's store is then read:
  the items it holds, the ids it remembers, and the ids old-version nodes
  gave.

**Section 11, and which checks ran against which.** Of the 44 checks of
section 11, 21 ran against the scripted stand-in (the `old` run) and 19
against the real old-version node (the `real` run). Three ran on the node's
own code with no network (`pieces`): the old form of a byte string, and how
an answer of `/rfed/get` is read. One is the nil cost in the old address's
announce at a node with nothing set (`defaults`). One check of section 9.2
also goes to the old address, with a scripted caller: the hour's limit, in
the `allowance` run.

| What section 11 asks | The scripted stand-in (`old`) | The real old-version node (`real`) |
|---|---|---|
| `rfed.node` held and announced with the old app_data | the announce element by element, the nil cost, announced again with each of the node's announces | both real nodes take the node for a peer from that announce and ask it |
| `/rfed/offer` and `/rfed/get` answered in today's forms to any caller | every byte string as an array of integers, the list of ids not read, data that is no list of ids, the layout of `/rfed/get` | a real node, showing no identity, fetches the node's items with both requests, stores them and hands them to its device |
| `/rfed/backup/push` answered with the bare `true`, nothing kept | checked, whatever is sent | a real node that names the node as its secondary node sends its push, logs it as accepted and does not send it again; nothing of it is in the node's store |
| Rounds with the listed old-version nodes and no other | a listed one is synced with; one that only announces itself is left alone; an answer in `bin` fails the round | the node syncs with the real node it lists, in both directions, and runs no round with the real node it does not list |
| An item taken from an old-version node keeps that node's id | stored under this standard's id with the old id beside it; not asked for again; named by the old id at `rfed.node` and by this standard's id to peers | a post made at one real node reaches the other real node's device through the node, under the first node's id; nothing is asked for a second time in either direction |
| Such an item has no stamp and is worth 0 | told as 0 in `/node/offer`; taken only by a node that asks no cost | stored with no stamp and worth 0 (looked up in the store); that it stops at a node which asks a cost is not shown: it needs a second node of this standard |
| A Distro message and a Distro Sync message on the old paths | checked: the Distro Sync message leaves without its mark and is not taken twice | not shown: the real nodes had posts only |
| With its own `/rfed/offer` the node sends the empty list | the request's data is read: the empty list, also when the node holds items for its devices | every round that reached the real node worked with it, the ones in which the node held one, two and three items among them |
| What the node has let go of does not come back from an old-version node | made 30 days old, the node's items are offered again: a pair it once took is not wanted, and its own post, offered under an id it has never seen, is fetched once, not stored, and wanted in no later round. Made 180 days old, the ids are forgotten with the ids that were given, and the items are taken again | the real node offers the node's three posts in every round, two of them under ids of old-version nodes' making, and the node wants none; its device finds nothing waiting |

What a real old-version node would still have to show: Distro messages and
Distro Sync messages through it; an item that is worth 0 stopping at a node
of this standard that asks a cost; today's build of it, whose announce has
five elements and says 2 (the one on the M5 is older and says 1, with the
same sync code); and its announce ending a wait, which it did not do in the
rig (point 104).

**The checks were tried against a node broken on purpose.** For the three
changes at `161a818` the node's code was changed in nine ways, one at a
time, in a copy on the M5, and the runs concerned were run against each
copy. Every one of the nine was noticed:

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
copy on the M5, and the run concerned was run against each copy. (Two of
the 40 name the node as it was then: "a node asks for ids it holds" and "an
id an old-version node gave does not count as held" are now about the ids
it remembers.)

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
  request to a thread of its own. The standard now says so (`d80971b`).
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
  127.0.0.1. A round that takes longer than the 10 seconds between rounds
  was not tried (section 3, stage 5, point 3).
- **A node's own answer that breaks off part way.** That the asking program
  is told nothing is tried with stock RNS alone. That the node then closes
  the link is in the code (`send` in `rfed/peers.py`), and no check makes an
  answer break off.
- **A request too large for one packet that is never answered.** RNS reports
  it as failed by itself: read in RNS, not tried. The check of a round whose
  answer never comes sends a request of one packet.
- **A node stopped while a round's link is still coming up.** The node then
  leaves that link to Reticulum. Closing it at that moment made RNS write
  errors of its own in one run, which is how it was found. No check brings
  the moment about on purpose: the `forms` run stops and starts its node
  fifteen times with rounds due, and its last check reads the log for
  errors.
- **Node peer sync and LXMF's own sync between the same two nodes.** LXMF's
  peering is switched off in every run of stage 5 (point 97).
- **The 180 days by the clock.** They are checked by making the ids in the
  store older, to an hour short of the 180 days and an hour past them.
- **An item that comes back after 180 days through a row of nodes** (point
  108). Read, not tried.
- **The remembered ids at a store of real size, over Reticulum.** What
  working out what a node wants costs was measured at the store alone
  (section 3, "The changes at `161a818`", point 1). The largest offer in a
  check is of 1,106 entries, on the node's own code.
- **A full answer between two real nodes.** The 100 MB answer was measured
  with the rig asking. What the asking node's memory does with such an
  answer was not measured.
- **The 14 days and the hour by the clock.** Both are checked by making the
  store older, and the hour's turn on the node's code alone.
- **Many peers.** The most a node had in the checks is sixteen, almost
  all of them scripted. A node that is started again with more than about
  ten peers is not answered every path it asks for (point 115). One check
  waits for a round after such a start, and sends that peer's answer
  itself.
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

**1. Each place where sections 9 and 11 are silent, and what decided it.**
The brief names two things to go by. Where the standard says the sync runs
as today's does, today's node decides: its sync code (`rfed/src/sync.rs` at
`e20c938`, our own code) was read for how it behaves, and the Python was
written from that behaviour. Where the standard says "as a standard LXMF
propagation node does with its peers", LXMF 1.1.1 decides.

Taken from today's node:

- A listed peer's first round is due when the node starts.
- "The wait doubles from 10 seconds" means 20 seconds after the first round
  that fails, then 40, and so on up to 3600. A round that works puts it back
  to 10.
- The answering node does not read the list of ids that comes with the
  offer. It tells everything it stores.
- An id that is asked for and not held is left out of the answer without a
  word.
- The hour of the hourly limit is one count for all asking nodes together.
  It is kept in memory, and begins anew with the first request that comes
  3600 seconds or more after it began (point 4 below).
- The peers are kept over a restart.
- What an old-version node hands over is stored and fanned out as it comes.
  Nothing of it is checked, not even whether it was asked for (point 98).
- The forms at the old address were compared with the old node's own code
  that writes and reads them (`announce.rs`, `destinations.rs`): the
  announce's app_data, the pairs of `/rfed/offer`, the layout of
  `/rfed/get`, and every byte string as an array of integers. Why
  `/rfed/backup/push` must be answered `true` was read in `handoff.rs`: left
  unanswered or refused, an old-version node sends the same push again every
  30 seconds.

Where today's node does something else and the Python node does not follow
it, each with its reason:

- Today's node waits 5 seconds after a peer's announce before its round.
  Section 9.1 names no such wait, so here the round is due at once.
- Today's node stops filling an answer at the first item that does not fit a
  limit. Here that item is left out and the ones after it are still looked
  at. Otherwise one item larger than an answer may carry would hold back
  everything behind it for good, and 9.2 says "what does not fit is left out
  and comes in a later round".
- Today's node counts megabytes of 1,048,576 bytes, and only the items' own
  bytes. Here a megabyte is 1,000,000 bytes, as LXMF counts its limits, and
  the whole answer is counted (point 91).
- Today's node forgets an unlisted peer after 2 hours. Section 9.1 says 14
  days.
- Today's node answers the two requests to any caller. Section 9.2 answers a
  peer. At `rfed.node` any caller is still answered, as section 11 says.
- Today's node tells its items in no order. Here the oldest comes first
  (point 87).
- Today's node ends a round with timers of its own. Here Reticulum's own
  reports end it (point 5 below).

Taken from LXMF 1.1.1:

- An announce that answers a path request makes no new peer, and does not
  count as hearing one. LXMF skips such announces for the peers it finds by
  itself: the node asked for that announce, the peer did not send it of its
  own accord.
- A listed peer the node has never heard is asked for by its path.
- A node found by its announce is a peer at once.
- The 14 days run from the last time the peer was heard. Here "heard" is the
  peer's own announce or a round that worked, as 9.1 says.
- A megabyte is 1,000,000 bytes.

Not taken from LXMF, by the standard's own Appendix B: its two limits on the
peers it finds by itself (heard within 4 hops, 20 at most).

Decided by neither, and so read one way (section 6): that a path-request
answer still ends a wait (point 84), that the answering node closes the link
when its answer does not arrive (point 85), and what a listed address is
when it is neither kind of node's (point 82).

**2. What a node keeps about its peers and where, and what a restart
keeps.** One table of the node's store, `peers`, with one row for a peer:

| Column | What it holds |
|---|---|
| `address` | The peer's address: an `rfed.link` address, or the `rfed.node` address of a listed old-version node. |
| `old` | Which kind of node it is: 0 a node of this standard, 1 an old-version node, empty while the node does not yet know the identity behind a listed address. |
| `heard` | When the node last heard it: its own announce, or a round that worked. Empty for a listed peer never heard. |
| `wait` | The wait that is running, in seconds: 10 after a round that worked, 20 to 3600 after rounds that failed. |
| `due` | When the next round is due. |
| `failed` | 1 when the last round brought an item that did not pass, so that the peer's announce does not end this wait. |

Nothing else is kept about a peer. Which items a peer has is not kept: every
round asks afresh.

A restart keeps:

- the peers, listed and found by their announces, each with the time it was
  last heard (checked: a peer found by its announce is still a peer after
  the restart, and the 14 days go on counting);
- a wait that was running. Checked: a node refused by a peer and started
  again comes back to that peer when the 20 seconds are over, not at its
  start;
- the mark that the last round brought an item that did not pass.

A restart does not keep:

- the count of the hour (point 4 below): a node that starts again begins a
  new hour;
- a round that was open: the node's stop closes its link, when the link has
  come up, and notes nothing. The peer's next round is due as it was before
  that round began;
- Reticulum's paths, where the node's Reticulum does not keep them. Then the
  first round after a restart ends with a question to the network for the
  path, counts as failed, and the answer ends its wait: the round follows
  within a second or two (checked).

At a start the list in the settings is applied: a new listed address is a
peer with its round due at once; an old-version node that is no longer
listed is dropped; a node of this standard that is no longer listed stays
while its announce still counts, unless the node takes its listed peers
alone.

**3. What one round costs at a store of real size.** Measured on the M5 on
2026-11-20 with `tests/measure.py` (a measurement, not a check; 331 seconds
in all), after the three changes at `161a818`. The stores hold posts of 300
bytes with their stamps, spread over ten channels. Times are medians of
five. What stage 5 measured, when a node still sent the ids of what it held
with every offer, is told below the tables.

At the store alone, with the node's own code and no network:

| | 1,000 items | 10,000 items | 100,000 items |
|---|---|---|---|
| The store's file | 0.8 MB | 6.2 MB | 60.8 MB |
| `/node/offer`: reading the store | 0.2 ms | 3.2 ms | 33.5 ms |
| `/node/offer`: writing the answer | 0.1 ms | 0.8 ms | 7.5 ms |
| `/node/offer`: the answer (38 bytes an item) | 38.0 kB | 380.0 kB | 3,800.0 kB |
| The asking node: RNS reads the answer | 0.7 ms | 7.6 ms | 78.3 ms |
| The asking node: checking its form | 0.1 ms | 1.2 ms | 12.3 ms |
| The asking node: working out what it wants (nothing here: it remembers every id, and each is looked up in its store) | 0.7 ms | 7.5 ms | 103.6 ms |
| `/rfed/offer`: reading the store | 0.2 ms | 2.7 ms | 29.4 ms |
| `/rfed/offer`: writing the answer as arrays of integers | 1.0 ms | 9.8 ms | 96.8 ms |
| `/rfed/offer`: the answer (56 bytes an item) | 55.7 kB | 557.1 kB | 5,570.0 kB |
| A node of this standard reading such an answer | 6.7 ms | 68.4 ms | 718.9 ms |
| And turning its arrays of integers into byte strings | 0.2 ms | 2.1 ms | 22.1 ms |

Over Reticulum in the rig (TCP on 127.0.0.1), a scripted peer asking the
node:

| | 1,000 items | 10,000 items | 100,000 items |
|---|---|---|---|
| The node's start, until it answers | 0.05 s | 0.05 s | 0.05 s |
| `/node/offer` with the empty list | 0.003 s | 0.037 s | 0.165 s |
| The asking side sent, and received | 0.3 kB, 38.3 kB | 0.8 kB, 380.8 kB | 3.1 kB, 3,806.5 kB |
| `/rfed/offer` with the empty list | 0.010 s | 0.087 s | 0.893 s |
| The asking side received | 56.1 kB | 558.2 kB | 5,579.6 kB |
| The node's own round with a peer that offers nothing, when it holds every item for a device | 0.070 s | 0.069 s | 0.068 s |
| The data of the node's own `/node/offer` in that round | 1 byte | 1 byte | 1 byte |
| The node's memory at the end | 47 MB | 62 MB | 88 MB |

Two nodes of this standard that hold the same items for their devices,
watched for 60 seconds with nothing new to pass. Each ran five rounds with
the other, and every round said "offered, none wanted". Of the two nodes the
slower is told:

| | 1,000 items | 10,000 items | 100,000 items |
|---|---|---|---|
| One round, median (longest) | 0.023 s (0.025) | 0.076 s (0.079) | 0.393 s (0.420) |
| One node's processor time in the 60 seconds | 0.15 s | 0.36 s | 1.76 s |
| That is, of one core | 0.2 % | 0.6 % | 2.9 % |
| One node's memory | 48 MB | 60 MB | 126 MB |

A full answer of `/node/get`: 1,050 posts of 100 kB stored, and all asked
for at once. The node handed over 999 of them, 99,952,947 bytes, which is
what fits 100 MB. The answer arrived whole in 0.93 seconds. The node's
memory went from 45 MB to 281 MB at most and stayed there afterwards. The
asking program's went from 279 MB to 382 MB. Asked again, the answer took
0.86 seconds. Every node stopped cleanly and wrote no error.

Against stage 5, when a node sent the ids of everything it held for its
devices with every offer (18 bytes an id), at 100,000 items:

| | Stage 5 | Now |
|---|---|---|
| A round between two nodes in step | 0.683 s | 0.393 s |
| What one such round moves | 5.5 MB | 3.8 MB |
| One node's share of one core | 5.1 % | 2.9 % |
| The node's own round with a peer that offers nothing | 0.478 s | 0.068 s |
| Working out what it wants | 74 ms | 104 ms |

The node's own round no longer depends on what it holds, since it reads its
store for no list. Working out what it wants is the one step that became
slower: each offered id is looked up in the store now, where the ids of
what the node held were all loaded before (point 1 of "The changes at
`161a818`" below).

What follows, to know and not to fix:

- **A round's cost grows with what the peer stores, not with what is new.**
  Each round fetches the whole offer, every 10 seconds, also when nothing
  has changed.
- **One round moves about 39 kB at 1,000 items, 382 kB at 10,000 and 3.8 MB
  at 100,000.** Two nodes that sync with each other run two such rounds
  every 10 seconds. With nothing new to pass that is about 0.7 GB a day at
  1,000 items, 6.5 GB at 10,000 and 63 GB at 100,000.
- **On a slow link the rounds run without a pause.** A round of 3.8 MB does
  not end within 10 seconds on a link below about 3 Mbit/s. Rounds do not
  pile up, since a node runs one round at a time with a peer and the 10
  seconds count from the round's end. But such a link is never idle.
- **Memory.** The answering node builds its whole answer in memory once, and
  Reticulum hands the asking node the whole answer at once. Python does not
  give that memory back while the node runs. A node with the standard's 100
  MB limit needs about 250 MB for it.
- **The node's start does not depend on the size of its store.**

**4. How the hour of the hourly limit is counted.** As today's node counts
it:

- One count for all asking nodes together, and for the callers at the old
  address with them (section 11's `/rfed/get` draws on the same hour).
- The hour begins when the node starts. It begins anew with the first
  request that comes 3600 seconds or more after it began, at that request's
  time. So it is a fixed hour, not the last 60 minutes: around the turn of
  an hour, up to twice the limit can leave within a few minutes.
- It is kept in memory. A node that is started again begins a new hour.
- An answer counts when the node gathers it, with all its bytes. It still
  counts when the answer then does not arrive.
- What no longer fits the hour is left out of the answer, and the node says
  so in its log. When nothing fits, the answer is the empty byte string and
  the round still works: the asking node asks again in its next round.

Checked in the `allowance` run with limits of 2000 bytes an answer and 7000
an hour, and in `pieces` for the turn of the hour, which no check can wait
for.

**5. A round whose link drops midway, and one whose answer never comes.**
The node sets no timer for a round. Each of these ends by something
Reticulum itself reports:

| What happens | What ends the round | Seen in the checks |
|---|---|---|
| No path to the peer is known | Nothing is sent. The round is noted as failed, and the network is asked for the path. | "no path to it is known" |
| The peer has stopped, and the node still has its path | Reticulum gives up the link it tried to open, and reports it closed. | about 12 s after the round began: "the link: it timed out" |
| The peer closes its link in the middle | Reticulum reports the link closed. | at once: "the link: the peer closed it" |
| A request that left in one packet is never answered | The packet's own receipt times out at Reticulum's request timeout. The node then closes the link. | about 12 s after the request arrived |
| A request too large for one packet is never answered | RNS itself reports such a request as failed, at the same timeout. | read in RNS, not tried |
| The peer's answer, a Resource, breaks off on a link that stays up | Reticulum tells the asking program nothing: its request stays at "receiving". So the answering node closes the link when its answer does not arrive, and the asking node's round ends by that. | the first half tried with stock RNS alone (`tests/stock.py`); the node's own closing is in the code and no check makes an answer break off |

The last row is the one place where the round does not end by itself. A
peer that leaves the link up after its answer failed would leave the round
open, and with it every later round with that peer, since the node runs one
at a time. Point 85 puts that to the standard.

An answer that stands still is not ended by the node either. On a high-speed
link the node logs a silence of more than 5 seconds as a fault to be found,
as for a pulled page, and Reticulum's own conclusion decides.

**6. Whether anything of 9 or 11 cannot be met on stock RNS 1.5.2 and LXMF
1.1.1, or only through a call they do not document.** Everything can be met.
Three things need a call that is not documented (section 5):

- **What a propagation stamp is worth.** `LXStamper.validate_pn_stamp` says
  it as its third answer. For a message LXMF itself took in, the node keeps
  the `stamp_value` LXMF hands to its own `lxmf_propagation`. For a post it
  is `stamp_value`, as since stage 1.
- **An answer of any size as one Resource, and its outcome.** The two
  arguments `request_id` and `is_response` of `RNS.Resource`, as for a
  pulled page.
- **Ending a round whose one-packet request is never answered.**
  `RequestReceipt.packet_receipt`, as for a push.

Hearing the announces of `rfed.link` and `rfed.node`, and a link out with
`identify`, are documented calls. `Link.teardown_reason` is read only to
word a log line.

Two facts about stock RNS that the build met, both tried in
`tests/stock.py` with no RFed code in between:

- Reticulum sends bytes of a megabyte or more in parts of a megabyte, one
  Resource after another on the link, and tells both ends once, after the
  last. The asking program is handed the whole. So an answer of 100 MB is
  about a hundred Resources, and the node's code sees one.
- An answer that is back before `Link.request` has noted its request is
  dropped by the asking side (53 of 200 in the trial, with another thread at
  work). It was never seen between the nodes in the rig. The rig's scripted
  peers and devices wait 0.05 seconds before they answer.

**7. With the real old-version node.** The one built on the M5 (`rfed`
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
  all the way: the node of this standard names it by that id at `rfed.node`,
  and the second old-version node stores it under the same id. Two
  old-version nodes that also sync with each other do not come to hold it
  twice. That holds across one node of this standard, and not across two
  (point 101).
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

What it has not shown is in "What the checks do not cover" in section 2.

**8. A new-version node's `rfed.node` address listed in another new-version
node's `static_peers`.** It works, and it loses things. The listing node
finds from the identity that the address is an `rfed.node`, and syncs with
it as with an old-version node: no identity, the old paths, the old forms.
Every item arrives without its stamp and counts as worth 0 there, and a
Distro Sync message arrives without its mark, as an ordinary message. So the
listing node passes those items on only to nodes that ask no cost.

The listing node does not switch by itself. When it hears that node's link
announce, it writes a warning that names the address to list instead.
Checked in the `old` run (point 103).

**9. The list of ids a node sent with `/node/offer`.** At stage 5 section
9.2 had the asking node send the ids of everything it held for its devices,
and said no node reads it. It cost 18 bytes an id: at 100,000 held items 1.8
MB in every round, a third of the round, and the round took 0.40 seconds
with the list and 0.16 without. Point 88 put to the standard whether a node
should go on sending it. The standard at `161a818` has a node send the empty
list, and the node does (section 1, "After stage 5", C). Point 3 above has
the round as it is now.

That nothing sent with an offer is read is still checked: with nil, a
string, ids of the wrong length or 5,000 ids, the answer is the same, at
both addresses.

### The changes at `161a818`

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
  asks the network and drops the wake (section 6.3). Stage 5 adds nothing
  here: an item from a peer comes through the same place as any item, so a
  device is woken for it by the same table of 6.1 (checked in the `sync`
  run, straight to a wake address and through the stand-in bridge).
- **`tests/bridge.py` is section 6.4 as written, on stock RNS, without Apple
  or Google.** It holds one address, takes `/register` and `/unregister` on
  a link identified with the alias, refuses a link with no identity, files
  the token under the wake address, and writes one push for each wake packet
  whose wake address it has a token for. Its push is a line of JSON in a
  file. A real bridge can be compared against it request by request.
- **Left to a real bridge** (point 60): the token's year, a token that Apple
  or Google reports dead, the two services themselves, and what it answers
  to data of the wrong form. The stand-in answers `[false, "invalid"]`,
  which 6.4 does not name.
- **Old-version nodes.** While they run, they wake devices the old way,
  through today's bridges. The node of this standard does nothing of the old
  wake protocol (section 11 keeps four things, and a wake is none of them).
  So a bridge that serves both kinds of node keeps its old address beside
  `rfed.push` until the last old-version node is gone.
- **Not decided in these stages:** whether today's two bridges are changed
  to section 6.4 or written anew.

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
The three changes at `161a818` add no call into RNS or LXMF, documented or
not: the remembered ids are the node's own store, and the other two are a
default and the data of a request the node already made. So the table below
is as it was at stage 5.
Hearing announces (`RNS.Transport.register_announce_handler` with
`aspect_filter` and `receive_path_responses`), a link out with
`Link.identify`, `RNS.Link` with its two callbacks, and `Link.request` with
its callbacks are documented calls.
Every call `rfed/wakes.py` makes is one RNS documents (`RNS.Transport.has_path` and `request_path`,
`RNS.Identity.recall`, `Identity.encrypt`, `RNS.Identity.full_hash`,
`RNS.Destination` and its static `hash`, `RNS.Packet` with `create_receipt`,
and `Packet.send`).

| Call | Where | Why there is no documented way |
|---|---|---|
| `Link.link_id` (attribute) | `link.py`, `link_id()`, which `peers.py` and `old.py` use too | RNS hands a request handler the link's id and nothing else, and has no getter for a link's id. The node needs it to find the link a request came on. |
| `RNS.Resource(..., request_id=, is_response=)` (two arguments) | `link.py`, `Links.page`; `peers.py`, `send` | Section 3.5 wants a page sent as a Resource whatever its size, and its proof. RNS itself sends a small answer as a plain packet and reports no proof of it. With these two arguments the node's own Resource is the answer to the request, as RNS does for a large answer. Stage 5 sends the answers of the two sync requests, at both addresses, the same way: without compression, and so that the node learns whether its answer arrived (section 3, stage 5, point 5). |
| `RequestReceipt.packet_receipt` (attribute) | `link.py`, `Links._push`; `peers.py`, `Round.ask` | RNS 1.5.2 never reports "failed" for a request that left in one packet and is not answered. The packet's own receipt does time out, at Reticulum's request timeout, and setting its timeout callback is documented. This is how the node learns "no answer within Reticulum's own request timeout" (section 3.4), and how a round ends whose request is never answered (section 9.1). |
| `RequestReceipt.resource` (attribute) and `Resource.progress_callback()` (method) | `link.py`, `Links._push` | For a push too large for a packet. RNS documents no way to follow a request on its way out, and the 5-second rule needs to see that it keeps moving. |
| `Link.rtt` (attribute) | `link.py`, `Links.fast` | The 5-second rule does not hold on a low data rate link (round trip over 1 second). RNS has no getter for a link's round trip. |
| `LXStamper.stamp_workblock`, `LXStamper.stamp_value` | `channels.py`, `stamp_value` | LXMF documents no stamper calls at all. The standard names these two (section 4.2). |
| `LXMRouter.lxmf_propagation` (method: extended in a subclass, and called) | `propagation.py`, `Router` and `Propagation._upload` | The one place every message passes on its way into LXMF's store. LXMF has no callback there, and no entry that takes a message which arrived on another link (point 2 of section 3 above). Since stage 5 the node also keeps the `stamp_value` LXMF hands it there: what the stamp of a message LXMF took in is worth (section 9.2). |
| `LXStamper.validate_pn_stamp` | `propagation.py`, `Propagation._upload`; `distros.py`, `Distros._sync`; `peers.py`, `Peers.take` | LXMF documents no stamper calls. The standard names this one (sections 5.5 and 9.3). Its third answer is what the stamp is worth, which section 9.2 has a node tell its peers; LXMF has no other call that says it. |
| `Link.teardown_reason` (attribute) | `peers.py`, `Round._down` | RNS has no getter for why a link closed. The node reads it only to say in its log whether a round's link timed out or the peer closed it. The round ends the same either way. |
| `LXMRouter.message_get_request` (method) | `propagation.py`, `Propagation._lxmf_get` | LXMF's own handler for `/get`. There is no other way to give a device LXMF's `/get` on RFed's link without copying it. It also gives position 5 of the hello: the length of the list `/get` would give the caller. |
| `LXMRouter.client_propagation_messages_received` (attribute) | `propagation.py`, `Propagation._upload` | LXMF's own count of what clients uploaded, which its upload handler adds to. Kept right so that LXMF's statistics stay true. |
| `RNS.Transport.interfaces` (list), an interface's `OUT`, `online` and `mode`, and the arguments `packet_type`, `context_flag` and `attached_interface` of `RNS.Packet` | `distros.py`, `Distros.send_on` | Section 5.2 has the node send on an announce it did not sign. RNS documents one way to announce, `Destination.announce`, and it signs with the private key of an address the program answers at. The node holds no Distro's key. A plain announce packet is stopped inside RNS when the address is neither local nor known by a path; a packet with its interface named passes. So the node sends one on each interface RNS would announce a local address on. |
| `LXMRouter.propagation_destination` (attribute) | `propagation.py`, `Propagation.start` | Only to write the node's `lxmf.propagation` address in the log. |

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
- For stage 5, `tests/stock.py` also tries what a round leans on: an answer
  of 3 MB sent as a Resource, an answer whose Resource fails on a link that
  stays up, and a link to a host that no longer answers, with the reason
  Reticulum gives. What a stamp is worth is tried through the node by the
  `forms`, `costs` and `old` runs, where a scripted peer is told each item's
  value and the stamps are made to be worth exactly so much.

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
`Link.teardown_reason`. `tests/measure.py` reads an interface's `txb` and
`rxb`, the bytes it has sent and received. The rig also reads the store of a
stopped node with SQLite, and for the old-version node it starts the program
RFed-rust built. Everything else the checks do is a documented call.

The checks for the three changes at `161a818` use nothing further. One more
check of the `forms` run has a scripted peer send an announce with
`path_response` set, in place of waiting for Reticulum's answer to a path
request (section 3, "The changes at `161a818`", point 3).

## 6. Where the standard could not be met as written, or had to be read one way

Points 1 to 22 are stage 1's, 23 to 48 stage 2's, 49 to 62 stage 3's, 63 to
79 stage 4's, and 80 onward stage 5's. The standard has taken many of them
in, so they are its text now and no longer readings. Each of those is marked
below.

- At `d80971b`, of stage 1's: 1, 7, 8, 10, 12, 16, 17, and 19 (left as it
  is).
- At `cc29833`, of stage 2's: 25, 26, 27, 29, 31, 33, 34, the two cases
  under 37, 39, 40, 42, 43, 45, and 38 (left as it is). The same commit wrote
  the rule for a link that a new hello replaces (3.2, step 2) before stage 3
  was built; stage 3 builds it as written.
- At `90a1e2e`, of stage 3's: 49 to 56, each as it is built. Points 57 to 62
  were for the standard to know.
- At `1a43a8e`: the answer to the question stage 3 left for stage 4. A silent
  registration takes every request an active one takes (7.1).
- At `b420575`, of stage 4's: 65 is said and not changed. No node keeps the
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
    key for the bridge, it asks and drops the wake, as the standard says.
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
    each dropped wake asks once, and nothing spaces the asking.)*
54. **A node that runs no transport has no paths after a restart.**
    Reticulum 1.5.2 loads its path table at its start only in an instance
    that runs transport (read in its code). So at a node that runs none, the
    first wake for each relay after a restart is dropped and asks for the
    path, and the next one goes out (checked). This is what 6.3 says to do
    with no path. The standard may want to name it, since a device announces
    its wake address at most once a day (6.5): after a restart it is the
    node's path request that brings the path back, not the device's next
    announce. *(The standard now says this.)*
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
    stands. *At `161a818` the standard says it so (section 9.1).*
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
    list. *Decided at `161a818`: the empty list. Built (point 113), so this
    point tells how the node was at stage 5.*
89. **What a node wants of an offer.** As 9.2 says, and:
    - an id offered twice in one offer is asked for once;
    - an id that an old-version node gave to an item the node holds counts
      as held, whoever offers it (since `161a818`: to an item whose id the
      node remembers, points 110 and 112);
    - a silent registration counts like an active one, as the brief reads
      7.2 (checked in the `backup-sync` run);
    - the channels and Distros are taken as they stand when the offer is
      answered;
    - "holds" means in the store now, so an item that has expired here is
      wanted again (point 95). *That was stage 5. Since `161a818` the node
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
      `161a818` it says 1,000,000, as built.*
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
      fanned out a second time, and the round works. (Since `161a818`: an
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
    30 days from that. *Decided at `161a818` by the first way out: a node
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
    comes second finds it held (since `161a818`: finds its id remembered,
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
    for in that round. *At `161a818` it is left as built, and said in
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
    `161a818` it is left, and said in section 11.*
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
    `161a818` it says that an operator lists it by its link address, and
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

### Read one way: the changes at `161a818`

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
    `161a818`", point 1).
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
    changes at `161a818`", point 2). What a caller sends with either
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
    3, "The changes at `161a818`", point 3). So with more than about ten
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

### The standard at `161a818`, read against the node

The brief asked that sections 4.2, 5.3, 5.5, 8, 9, 10 and 11 be read, as
they stand at `161a818`, against the node as it stands, and that every place
be listed where the node does something the text does not say, or the text
says something the node does not do. Points 106 to 116 are such places too
and are only named here. Nothing in `RFed-spec-next` was edited. Sections
5.3 and 8 are as the node does: nothing was found there.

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

## 7. Left for later

- Nothing in stages 1 to 5, or in the three changes, is open in the node
  itself.
- **The decisions stage 5 asked of the standard are settled at `161a818`.**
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
    is for the session that writes the standard to change.
- Points 82 to 84, 86, 87, 89, 90, 93, 94, 96, 99, 100 and 102 are the
  readings of stage 5. The standard at `161a818` took readings in from this
  report; where its text and the node still part is in points 117 to 146.
  Points 92, 97, 104 and 105 are for it to know.
- What a round costs at a store of real size is in section 3 (stage 5,
  point 3), to know and not to fix: every round sends the whole offer, also
  when nothing is new.
- From stage 4, both settled at `b420575`: 65 is said in the standard now,
  and 74 is left as built.
- No real push bridge was touched, and no app. Whether the bridges are
  rebuilt in Python or changed in place is James's decision, and has not
  been put to him. Section 4 says what is left for a bridge and for the
  apps.
- Nothing has been deployed, and nothing of production was touched. The
  node has run only in the test rig on the M5.
- The folder name `RFed-python` and the default node folder `~/.rfed-python`
  are working names.
