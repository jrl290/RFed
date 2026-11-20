# Stages 1 to 4 of the RFed node in Python: report

Stage 1 was written on 2026-11-19, stages 2, 3 and 4 on 2026-11-20.

Built from the standard `RFed-spec-next/RFed.md`, branch `next-protocol`.
Stage 4 was built from commit `1a43a8e` ("RFed.md: a silent registration
takes every request"), which was still the newest commit when stage 4 ended.
Stage 1 was built from `b2dd1e5`, stage 2 from `d80971b` and stage 3 from
`cc29833`. What each later commit changed in the sections already built is
what the stage before it had built, so that code needed no change for it.

## 1. What is built

The node of sections 2 to 8 of the standard, with section 10: its limits,
lifetimes and settings, and its two tiers. It runs as `python -m rfed`, on RNS 1.5.2 and LXMF 1.1.1 as they are installed in the
workspace `.venv`. It imports both and changes or copies nothing of either.
Nothing was translated from `RFed-rust/` or from the Rust ports.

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
- **Not built, as the brief says:** node peer sync and old-version nodes
  (sections 9 and 11, stage 5), so a backup node holds only what arrived at
  it; the app's side (7.3), which the scripted device plays in the checks;
  and a push bridge, as before.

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

What node peer sync (stage 5) needs is in one place each, for a post and for
a Distro message:

| | A post (section 4.2) | A Distro message (sections 5.3 and 5.5) |
|---|---|---|
| What the node stores | the `items` table in `rfed/store.py` | the same table |
| | its id, its channel, the hash a wake names it by, when it arrived here, its stamp as it came, the post | its id, its Distro Address, whether it came with the mark (the row's `kind`), the hash a wake names it by, when it arrived here, its stamp as it came, the message without the mark and without the stamp |
| How its id is made | `post_id` in `rfed/channels.py` | `message_id` in `rfed/distros.py` |
| How its stamp is checked | `stamp_value` and `stamp_passes` in `rfed/channels.py` | LXMF's `LXStamper.validate_pn_stamp`, over the message, or over the mark and the message together |
| The hash a wake names it by | `post_hash` in `rfed/channels.py` | `message_hash` in `rfed/distros.py` |
| What a hello's `since` is measured against (section 7.2) | when the post arrived at this node | when the message arrived at this node |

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
- RFed runs no timer except the announce interval. What has outlived its
  time is forgotten at the start of each request and each time LXMF takes in
  a message, so nothing that has expired is ever acted on. LXMF runs its own
  schedule for its own store and its peers.
- Nothing is sent a second time, and nothing waits and tries again. A message
  the node already holds is answered `[true]` and handed on to no one again.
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

### The parts that belong to stage 5

| Place | Today | Waits for |
|---|---|---|
| An item at another RFed node | A post, a Distro message and a Distro Sync message stay at the node that took them: node peer sync is not built. So a backup node holds only what arrived at it, from a device or through LXMF's own sync | section 9 |
| The settings `[storage] channel_transfer_limit_mb` and `channel_sync_limit_mb`, and `[peering] static_peers` and `from_static_only` | taken as they are written; the node says at its start that it does not act on them yet | section 9 |
| Old-version nodes, and the address `rfed.node` | not there | section 11 |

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

For section 6 the scripted device has an alias. It can host its wake address
(section 6.5), and it can register a token at the stand-in bridge. It opens
each wake with its alias and compares the wake's `node`, `message` and
`channel` with what it then pulls or fetches: `message` must be the hash the
device works out by itself from the item.

For section 7 the scripted device plays the app of section 7.3 against two
nodes, a home node and a backup node. Each node is joined to the checks' own
Reticulum instance alone. The two do not hear each other, and nothing syncs
between them: node peer sync is stage 5. Where section 7.2 needs "what
arrived here", the check hands the same post or message to both nodes
itself.

How to run them (on the M5, from this folder on the M1):

    rsync -a --delete --exclude runs/ --exclude __pycache__/ --exclude .git/ ./ 192.168.2.120:/Users/james/Offline/Reticulum/RFed-python/
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/run.py'
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/stock.py'

Results on the M5 on 2026-11-20, with Python 3.13.16 and stock rns 1.5.2 and
lxmf 1.1.1, on the code of commit `00ab759`. Every check was run three times
in a row:

| | Passed | Failed | Time |
|---|---|---|---|
| `tests/run.py`, first run | 594 | 0 | 217.9 s |
| `tests/run.py`, second run | 594 | 0 | 217.9 s |
| `tests/run.py`, third run | 594 | 0 | 217.9 s |
| `tests/stock.py`, once | 23 | 0 | 35.7 s |

Stage 3 had 472 checks. 471 of them are still there and pass: 466 word for
word, and 5 with their words moved on to stage 4. The default announce now
says `backup` true. The settings a node takes without acting on them are
stage 5's alone. Two checks of the `peers` run count a fifth message, the
one for a device whose registration is silent. The last check counts more
answers. One check is gone from where it was: that every node refuses a
silent hello with `no_backup`. A node takes backup registrations now, and
the refusal is checked at a node with `backup = no`. The checks of stages 1
and 2 are among them, all but that one and the one stage 3 let go (point 3).

The checks, by the section each one proves:

| Section | Stage 1 | Stage 2 | Stage 3 | Now |
|---|---|---|---|---|
| 2, the address and the announce | 8 | 8 | 8 | 8 |
| 3.1, opening the link | 11 | 11 | 11 | 11 |
| 3.2, the hello | 16 | 27 | 34 | 46 |
| 3.3, requests | 8 | 8 | 7 | 7 |
| 3.4, live delivery | 13 | 17 | 17 | 18 |
| 3.5, pulling | 16 | 20 | 21 | 21 |
| 3.6, forget me | 11 | 17 | 18 | 18 |
| 4.1, subscribing | 8 | 9 | 9 | 9 |
| 4.2, posting | 22 | 24 | 24 | 25 |
| 4.3, Channel Fanout | 5 | 5 | 5 | 6 |
| 4.4, pulling a channel | 2 | 2 | 2 | 2 |
| 5.1, registering under a Distro |  | 11 | 11 | 11 |
| 5.2, the Distro's announce |  | 20 | 20 | 22 |
| 5.3, catching a message, and the Distro Fanout |  | 11 | 11 | 11 |
| 5.4, pulling Distro messages |  | 10 | 10 | 10 |
| 5.5, Distro Sync, and its two bounds for a wake |  | 21 | 28 | 28 |
| 6.1, when a node wakes a device |  |  | 28 | 29 |
| 6.2, the alias and the relays |  |  | 16 | 16 |
| 6.3, the wake |  |  | 18 | 18 |
| 6.4, the stand-in bridge speaking as a bridge would |  |  | 8 | 8 |
| 7.1, the registration's state, and a node that takes no backup registrations |  |  |  | 19 |
| 7.2, what a node does for a silent registration, and the hello with `since` |  |  |  | 35 |
| 7.3, the app's side, as the scripted device plays it |  |  |  | 8 |
| 8, the LXMF propagation node |  | 43 | 44 | 45 |
| 10, lifetimes, limits, settings and the two tiers | 25 | 45 | 55 | 85 |
| The program itself: it stops when it is told to, it closes its links, it wrote no error and broke the 5-second rule nowhere | 25 | 53 | 67 | 78 |
| All | 170 | 362 | 472 | 594 |

The folders of these runs are on the M5 under `tests/runs/`:
`rfed-20261120-041634`, `rfed-20261120-042012` and `rfed-20261120-042350`,
and `stock-20261120-042728`. Each holds `result.json` with every check, each
node's output and each node's stores. Nothing of this work is left running on
the M5.

The checks are thirteen runs, one after the other. Each has a node of its
own, the real program with its own settings; the last two have two nodes
each:

| Run | Its node | What it checks |
|---|---|---|
| `defaults` | no settings file | the default announce and stamp cost; LXMF's own defaults, as its announce says them; LXMF's announce 20 seconds after the node is up; a relay is taken, since `allow_notify_registration` is yes by default |
| `main` | cost 6, flexibility 2, a 3-second announce interval | most of sections 2, 3 and 4, and their lifetimes |
| `no-cost` | `stamp_cost = 0` | nil cost in the announce, nil stamps, the default queue of 256 and page of 25, the whole queue of 4096 |
| `small` | a queue of 5, a page of 3, storage of 3000 bytes | the tier's settings, the storage limit, `failed` |
| `closed` | `allow_subscription = no`, `allow_notify_registration = no`, `backup = no` | `not_allowed`, for a subscription and for a relay; `no_backup` for a silent hello, and the announce's `backup` false |
| `settings` | fifteen wrong settings files, eleven of them wrong forms of `backup`, `[vip] subscribers` and `[policy.vip]`; and a store made by another build | the node does not start, and says why |
| `distros` | LXMF's cost 13 with a flexibility of 10, a 3-second announce interval | sections 5 and 8 through two devices under one Distro, a stock LXMF client and a third instance that listens; their lifetimes |
| `limits` | storage of 1500 bytes, a queue of 5, a page of 3, LXMF's limit of 2 kB a message | `too_large` and `failed` for Distro messages and uploads; the queue and page limits across posts and Distro messages |
| `peers` | LXMF's cost 13 | a stock LXMF propagation node beside the node: the three cases of section 8 for messages that come from a peer, what a device uploads going out to the peer, a device with a relay woken for what the peer brought, and a device whose registration is silent getting nothing of it |
| `wakes` | no stamp for a post, LXMF's cost 13 with a flexibility of 13; the stand-in bridge beside the node | section 6 through devices that host their wake address, devices behind the bridge, and one with both: the relays and their limit; every row of the table of 6.1 in every state; both ways a wake travels, with the sizes; no path, and no key for a bridge; the replaced link of 3.2; a node that stops with pushes on their way; the relays' year |
| `bounds` | the same settings | the two bounds of section 5.5, each from one below it |
| `backup` | a home node and a backup node, both with no stamp for a post and LXMF's cost 13 with a flexibility of 13 | section 7: a silent registration takes every request; every row of the table of 6.1 for a silent device, with its link and without; the hello with `since`, by the clock; back to silent, with pushes on their way; two hellos on one link; the app of 7.3 through a home node that goes down and comes back; the state after a restart; a silent registration's lifetimes |
| `vip` | two nodes that list two VIP devices: one with the two tiers set apart, and one whose VIP tier asks no stamp, which is then started again with a VIP tier left at its defaults | section 10: each of the six settings for a VIP device and a default device side by side; position 6 as a number, as 0 and as nil; the queue's limits at a hello with `since`; what the node stores for a VIP's post |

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

**The checks were tried against a node broken on purpose.** The node's code
was changed in 21 ways, one at a time, in a copy on the M5, and the runs
concerned were run against each copy. Every one of the 21 was noticed:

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
- **Node peer sync bringing an item to a backup node.** It is stage 5. In
  the checks of section 7 the same post or message is handed to both nodes
  by the check itself. What LXMF's own sync brings from a stock LXMF node is
  checked, for an active device and for a silent one.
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

**5. What sections 7 and 10 need that stock RNS 1.5.2 and LXMF 1.1.1 cannot
give, or give only through an undocumented call.** Nothing. Stage 4 adds no
call into either: the state, the span and the tiers are the node's own store
and settings.

## 4. What stage 5 plugs into

**Node peer sync and old-version nodes (sections 9 and 11).**

- **An item from a peer comes through the one place every item comes
  through.**
  - Taking a post in (section 9.3) is the second half of
    `Channels._publish`: `post_hash(channel, post)` once, then
    `stamp_passes(hash, stamp, settings.default)`, `post_id(hash)`,
    `store.holds`, `store.put`, `Channels.fanout`.
  - Taking a Distro message in is `Distros.catch` for one without the mark,
    and the second half of `Distros._sync` for one with it:
    `LXStamper.validate_pn_stamp`, then `message_hash`, `message_id`,
    `store.holds`, `store.put`, `Distros.fanout`.
  - Both `fanout` calls come to `Links.hand`. That is where the table of
    section 6.1 wakes a device, and where a device whose registration is
    silent gets nothing. Stage 5 has nothing to add for wakes or for backup.
- **A peer's post is weighed at the default tier**, never at the VIP tier:
  `stamp_passes(hash, stamp, settings.default)`. `Settings.tier(device)` is
  for a device that posts on its own link.
- **`store.put(item, kind, hash, body, stamp, digest, now)`: `now` is when
  the item arrived at this node.** A hello's `since` is measured against it
  (section 7.2), and the item's 30 days count from it. An item from a peer
  gets the time this node took it in, not the time its first node did.
- **What a node offers and hands over is the `items` table:** id, kind,
  channel or Distro Address, the hash a wake names it by, arrival time,
  stamp, body. The body is the last column, and two indexes lead to an item
  without it: by arrival time, and by channel or Distro Address with arrival
  time. A post's worth is `stamp_value` over the hash and the stamp kept
  with it, so an offer can say it without reading the post.
- **Some of what a node holds is worth less than its own default tier
  asks:** a VIP's posts (point 78). A peer checks each at its own default
  tier's cost.
- **A device's own Distro Sync message can reach it through a peer** (point
  65): an item carries no sender.
- `/node/offer` and `/node/get` need no hello and have their own rule for the
  caller, so they get their own registration, not `Links.serve`.
- The settings `[storage] channel_transfer_limit_mb` and
  `channel_sync_limit_mb`, and `[peering] static_peers` and
  `from_static_only`, are taken as they are written: nothing reads their
  values yet. They are the four entries of `OF_A_LATER_STAGE` in
  `rfed/settings.py`, and the node says at its start that it does not act on
  them yet.
- `rfed.node`, kept for old-version nodes, is a second address in
  `rfed/node.py`.
- Between RFed nodes LXMF's own sync already runs, as between any two LXMF
  propagation nodes, for everything LXMF keeps. A message for a Distro that
  LXMF brings from a peer is taken by RFed (section 8, case 1; checked with
  a stock LXMF node), and a device that holds no link is woken for it. But a
  message RFed has taken is not in LXMF's store, so LXMF's sync does not
  carry it on: until node peer sync is built, a Distro message stays at the
  node that took it, and reaches only the Distro's devices registered there.
- So until node peer sync is built, a backup node has a device's LXMF
  messages when LXMF's own sync brought them, and has posts and Distro
  messages only when they were handed to it directly. The checks of section
  7 hand each item to both nodes themselves.

## 5. Calls into parts of RNS and LXMF that their documentation does not describe

Each is marked `UNDOCUMENTED` in the code, with its reason. Stage 1 has six,
stage 2 adds six, and stages 3 and 4 add none. Stage 4 adds no call into RNS
or LXMF at all: backup and the tiers are the node's own store and settings.
Every call `rfed/wakes.py` makes is one RNS documents (`RNS.Transport.has_path` and `request_path`,
`RNS.Identity.recall`, `Identity.encrypt`, `RNS.Identity.full_hash`,
`RNS.Destination` and its static `hash`, `RNS.Packet` with `create_receipt`,
and `Packet.send`).

| Call | Where | Why there is no documented way |
|---|---|---|
| `Link.link_id` (attribute) | `link.py`, `link_id()` | RNS hands a request handler the link's id and nothing else, and has no getter for a link's id. The node needs it to find the link a request came on. |
| `RNS.Resource(..., request_id=, is_response=)` (two arguments) | `link.py`, `Links.page` | Section 3.5 wants a page sent as a Resource whatever its size, and its proof. RNS itself sends a small answer as a plain packet and reports no proof of it. With these two arguments the node's own Resource is the answer to the request, as RNS does for a large answer. |
| `RequestReceipt.packet_receipt` (attribute) | `link.py`, `Links._push` | RNS 1.5.2 never reports "failed" for a request that left in one packet and is not answered. The packet's own receipt does time out, at Reticulum's request timeout, and setting its timeout callback is documented. This is how the node learns "no answer within Reticulum's own request timeout" (section 3.4). |
| `RequestReceipt.resource` (attribute) and `Resource.progress_callback()` (method) | `link.py`, `Links._push` | For a push too large for a packet. RNS documents no way to follow a request on its way out, and the 5-second rule needs to see that it keeps moving. |
| `Link.rtt` (attribute) | `link.py`, `Links.fast` | The 5-second rule does not hold on a low data rate link (round trip over 1 second). RNS has no getter for a link's round trip. |
| `LXStamper.stamp_workblock`, `LXStamper.stamp_value` | `channels.py`, `stamp_value` | LXMF documents no stamper calls at all. The standard names these two (section 4.2). |
| `LXMRouter.lxmf_propagation` (method: extended in a subclass, and called) | `propagation.py`, `Router` and `Propagation._upload` | The one place every message passes on its way into LXMF's store. LXMF has no callback there, and no entry that takes a message which arrived on another link (point 2 of section 3 above). |
| `LXStamper.validate_pn_stamp` | `propagation.py`, `Propagation._upload`; `distros.py`, `Distros._sync` | LXMF documents no stamper calls. The standard names this one (section 5.5). |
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

In the checks, the scripted device makes and weighs its stamps with the same
LXStamper calls, and `tests/peer.py` reads three attributes of LXMF's router
and peer records (`peers`, a peer's `outgoing`, `propagation_entries`) to see
what LXMF has done. For section 6 the scripted device and the stand-in bridge
read `Packet.raw`, for the size of a packet as it travelled. The wake checks
also wait on one line of Reticulum's own log, "Destination ... is now ...
hops away", which it writes at log level 7: that is how a check knows the
node has a path before it expects a wake to leave. Everything else the checks
do is a documented call.

## 6. Where the standard could not be met as written, or had to be read one way

Points 1 to 22 are stage 1's, 23 to 48 stage 2's, 49 to 62 stage 3's, and 63
onward stage 4's. The standard has taken many of them in, so they are its
text now and no longer readings. Each of those is marked below.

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

## 7. Left for later

- Nothing in stages 1 to 4 is open.
- The points of stage 4 that ask the standard for a decision:
  - 65: a device's own Distro Sync message comes back to it at a hello with
    `since`, and will through node peer sync;
  - 74: a setting left out of `[policy.vip]` has the VIP tier's own default,
    so lowering only the default tier leaves VIP devices paying more.
- Points 63, 64, 66 to 73 and 75 to 77 are readings for the standard to take
  or change. Points 78 and 79 are for it, and for stage 5, to know.
- Node peer sync is stage 5. Until it is built a backup node holds only what
  arrived at it: what a device handed it, and what LXMF's own sync brought.
- No real push bridge was touched. Whether the bridges are rebuilt in Python
  or changed in place is James's decision, and has not been put to him.
  `tests/bridge.py` shows what section 6.4 asks of one, and point 60 the two
  things it leaves to a real bridge.
- The folder name `RFed-python` and the default node folder `~/.rfed-python`
  are working names.
