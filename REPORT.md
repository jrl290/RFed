# Stages 1 to 3 of the RFed node in Python: report

Stage 1 was written on 2026-11-19, stages 2 and 3 on 2026-11-20.

Built from the standard `RFed-spec-next/RFed.md`, branch `next-protocol`.
Stage 3 was built from commit `cc29833` ("RFed.md: what building Distros and
LXMF propagation changed"), which was still the newest commit when stage 3
ended. Stage 1 was built from `b2dd1e5` and stage 2 from `d80971b`. What each
later commit changed in the sections already built is what the stage before
it had built, so that code needed no change for it.

## 1. What is built

The node of sections 2, 3, 4, 5, 6 and 8 of the standard, with the limits,
lifetimes and settings of section 10 that those sections use. It runs as
`python -m rfed`, on RNS 1.5.2 and LXMF 1.1.1 as they are installed in the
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
- **Section 6.1, when a node wakes a device.** The one hook `Links.queued`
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

### How the code is laid out

| File | The part of the standard |
|---|---|
| `rfed/settings.py` | Section 10: the settings, the tiers, the fixed limits and lifetimes |
| `rfed/store.py` | Everything RFed keeps, in one SQLite file, and every statement that touches it |
| `rfed/node.py` | Section 2: the address and the announce |
| `rfed/link.py` | Section 3, in the standard's own order: 3.1 to 3.6 |
| `rfed/channels.py` | Section 4, in the standard's own order: 4.1 to 4.4 |
| `rfed/distros.py` | Section 5, in the standard's own order: 5.1 to 5.5 |
| `rfed/wakes.py` | Section 6: the relays (6.2), the table of 6.1, and the wake (6.3) |
| `rfed/propagation.py` | Section 8: LXMF's router, the two requests on the device's link, and the three cases |

What node peer sync (stage 5) needs is in one place each, for a post as stage
1 had it, and now for a Distro message:

| | A post (section 4.2) | A Distro message (sections 5.3 and 5.5) |
|---|---|---|
| What the node stores | the `items` table in `rfed/store.py` | the same table |
| | its id, its channel, the post, its stamp as it came, when it arrived | its id, its Distro Address, the message without the mark and without the stamp, its stamp as it came, whether it came with the mark (the row's `kind`), when it arrived |
| How its id is made | `post_id` in `rfed/channels.py` | `message_id` in `rfed/distros.py` |
| How its stamp is checked | `stamp_value` and `stamp_passes` in `rfed/channels.py` | LXMF's `LXStamper.validate_pn_stamp`, over the message, or over the mark and the message together |
| The hash a wake names it by | `post_hash` in `rfed/channels.py` | `message_hash` in `rfed/distros.py` |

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

### The parts that belong to later stages

Where an answer has a part of a later stage, it has the empty or neutral
value, and the place in the code names the section it waits for:

| Place | Value today | Waits for |
|---|---|---|
| The announce's `backup` | false, whatever the settings say | section 7 (stage 4) |
| A silent hello | refused `no_backup`, as a node that takes no backup does | section 7.1 (stage 4) |
| The hello's `since` | checked for its form, then ignored | section 7.2 (stage 4) |
| The hello's position 6 (a VIP's own cost) | nil | section 10 (stage 4) |
| The VIP tier | every device is in the default tier | section 10 (stage 4) |
| A Distro message on its way to another RFed node | it does not travel yet: RFed takes it out of LXMF's hands, and node peer sync is not built | section 9 (stage 5) |
| The settings of later stages | taken, and the node says it does not act on them yet | sections 7, 9, 10 |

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

How to run them (on the M5, from this folder on the M1):

    rsync -a --delete --exclude runs/ --exclude __pycache__/ --exclude .git/ ./ 192.168.2.120:/Users/james/Offline/Reticulum/RFed-python/
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/run.py'
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/stock.py'

Results on the M5 on 2026-11-20, with Python 3.13.16 and stock rns 1.5.2 and
lxmf 1.1.1, on the code of commit `13de1c3`. Every check was run three times
in a row:

| | Passed | Failed | Time |
|---|---|---|---|
| `tests/run.py`, first run | 472 | 0 | 188.1 s |
| `tests/run.py`, second run | 472 | 0 | 188.9 s |
| `tests/run.py`, third run | 472 | 0 | 188.8 s |
| `tests/stock.py`, once | 23 | 0 | 35.8 s |

Stage 2 had 362 checks. 361 of them are still there and pass: 356 word for
word, and 5 with their words moved on to stage 3 (four that came to the place
where the node decides about a wake now say what it decides there; the last
check counts more answers). One is gone: the check that a request of a later
stage is refused `failed`, since every device request is served now (point
3). Stage 1's 170 checks are among them, all but that one.

The checks, by the section each one proves:

| Section | Stage 1 | Stage 2 | Now |
|---|---|---|---|
| 2, the address and the announce | 8 | 8 | 8 |
| 3.1, opening the link | 11 | 11 | 11 |
| 3.2, the hello | 16 | 27 | 34 |
| 3.3, requests | 8 | 8 | 7 |
| 3.4, live delivery | 13 | 17 | 17 |
| 3.5, pulling | 16 | 20 | 21 |
| 3.6, forget me | 11 | 17 | 18 |
| 4.1, subscribing | 8 | 9 | 9 |
| 4.2, posting | 22 | 24 | 24 |
| 4.3, Channel Fanout | 5 | 5 | 5 |
| 4.4, pulling a channel | 2 | 2 | 2 |
| 5.1, registering under a Distro | | 11 | 11 |
| 5.2, the Distro's announce | | 20 | 20 |
| 5.3, catching a message, and the Distro Fanout | | 11 | 11 |
| 5.4, pulling Distro messages | | 10 | 10 |
| 5.5, Distro Sync, and its two bounds for a wake | | 21 | 28 |
| 6.1, when a node wakes a device | | | 28 |
| 6.2, the alias and the relays | | | 16 |
| 6.3, the wake | | | 18 |
| 6.4, the stand-in bridge speaking as a bridge would | | | 8 |
| 8, the LXMF propagation node | | 43 | 44 |
| 10, lifetimes, limits and settings | 25 | 45 | 55 |
| The program itself: it stops when it is told to, it closes its links, it wrote no error and broke the 5-second rule nowhere | 25 | 53 | 67 |
| All | 170 | 362 | 472 |

The folders of these runs are on the M5 under `tests/runs/`:
`rfed-20261120-024353`, `rfed-20261120-024701` and `rfed-20261120-025010`,
and `stock-20261120-025319`. Each holds `result.json` with every check, each
node's output and each node's stores. Nothing of this work is left running on
the M5.

The checks run against eleven nodes, one after the other, each the real
program with its own settings:

| Run | Its node | What it checks |
|---|---|---|
| `defaults` | no settings file | the default announce and stamp cost; LXMF's own defaults, as its announce says them; LXMF's announce 20 seconds after the node is up; a relay is taken, since `allow_notify_registration` is yes by default |
| `main` | cost 6, flexibility 2, a 3-second announce interval | most of sections 2, 3 and 4, and their lifetimes |
| `no-cost` | `stamp_cost = 0` | nil cost in the announce, nil stamps, the default queue of 256 and page of 25, the whole queue of 4096 |
| `small` | a queue of 5, a page of 3, storage of 3000 bytes | the tier's settings, the storage limit, `failed` |
| `closed` | `allow_subscription = no`, `allow_notify_registration = no` | `not_allowed`, for a subscription and for a relay |
| `settings` | four wrong settings files, and a store made by another build | the node does not start, and says why |
| `distros` | LXMF's cost 13 with a flexibility of 10, a 3-second announce interval | sections 5 and 8 through two devices under one Distro, a stock LXMF client and a third instance that listens; their lifetimes |
| `limits` | storage of 1500 bytes, a queue of 5, a page of 3, LXMF's limit of 2 kB a message | `too_large` and `failed` for Distro messages and uploads; the queue and page limits across posts and Distro messages |
| `peers` | LXMF's cost 13 | a stock LXMF propagation node beside the node: the three cases of section 8 for messages that come from a peer, what a device uploads going out to the peer, and a device with a relay woken for what the peer brought |
| `wakes` | no stamp for a post, LXMF's cost 13 with a flexibility of 13; the stand-in bridge beside the node | section 6 through devices that host their wake address, devices behind the bridge, and one with both: the relays and their limit; every row of the table of 6.1 in every state; both ways a wake travels, with the sizes; no path, and no key for a bridge; the replaced link of 3.2; a node that stops with pushes on their way; the relays' year |
| `bounds` | the same settings | the two bounds of section 5.5, each from one below it |

The table of section 6.1 is checked row by row for one device with one
relay: an LXMF message for the Device Address, a message for the Distro, a
Distro Sync message, a post with the wake flag and a post without it. Each
row is run in four states of the device: it holds its link and confirms; it
holds no link; it holds its link and answers something other than `[true]`;
its link closes with the push on its way. The device was sent 10 wakes in
all: nine for the nine cases the table wakes for, and one for a message that
was then handed in a second time and woke no one again (section 8, case 3:
once).

The lifetimes are checked on the real program with no test switch in it. The
node is stopped, every time in its store is moved into the past, and the node
is started again. So the checks see a queue entry still there after 6 days
and 23 hours and gone after 7 days and 1 hour, the same for the 30-day
lifetimes, and a Distro registration still there after 364 days and 23 hours
and ended after 365 days and 1 hour. A relay is still there an hour short of
365 days and ended an hour past them, and a hello in between renews it.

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

## 4. What each later stage plugs into

**Stage 4: backup and the VIP tier (sections 7 and 10).**

- `Node.takes_backup` and the setting `[node] backup`.
- In `Links._hello`: the branch that refuses a silent hello, and step 4
  (`since`). The `devices` table gets the state, active or silent.
- In `Links.hand` and `Links.hand_lxmf`: a comment marks where a device whose
  registration is silent is sent and queued nothing. Both places come before
  the node decides about a wake, so such a device is not woken either.
- A device registers the same relays at its backup node with the same two
  requests. `rfed/wakes.py` needs nothing for it: every wake names the node
  that sends it (`Wakes.node`), and a relay belongs to the device's row at
  that node. What stage 4 has to settle is whether a device whose
  registration is silent may send `/notify/register`: today every request
  but `/hello` and `/forget` needs an active hello first.
- `Settings.tier(device)` is the one place that sorts a device into a tier.
  Every limit and cost of RFed's own is already taken from the caller's
  tier, and so is `allow_notify_registration`.
- The hello's position 6.

**Stage 5: node peer sync and old-version nodes (sections 9 and 11).**

- Taking a post in from a peer (section 9.3) is the second half of
  `Channels._publish`: `post_hash(channel, post)` once, then
  `stamp_passes(hash, stamp, settings.default)`, `post_id(hash)`,
  `store.holds`, `store.put`, `Channels.fanout`.
- Taking a Distro message in from a peer is `Distros.catch` for one without
  the mark, and the second half of `Distros._sync` for one with it:
  `LXStamper.validate_pn_stamp`, then `message_hash`, `message_id`,
  `store.holds`, `store.put`, `Distros.fanout`.
- An item that comes from a peer wakes as any other. Both `fanout` calls
  take the hash a wake names the item by, and come to `Links.hand` and so to
  the table of section 6.1.
- What a node offers and hands over is the `items` table: id, kind, channel
  or Distro Address, body, stamp, arrival time.
- `/node/offer` and `/node/get` need no hello and have their own rule for the
  caller, so they get their own registration, not `Links.serve`.
- The settings `[peering]`, `channel_transfer_limit_mb` and
  `channel_sync_limit_mb` are in `OF_A_LATER_STAGE`.
- `rfed.node`, kept for old-version nodes, is a second address in
  `rfed/node.py`.
- Between RFed nodes LXMF's own sync already runs, as between any two LXMF
  propagation nodes, for everything LXMF keeps. A message for a Distro that
  LXMF brings from a peer is taken by RFed (section 8, case 1; checked with
  a stock LXMF node), and a device that holds no link is woken for it. But a
  message RFed has taken is not in LXMF's store, so LXMF's sync does not
  carry it on: until node peer sync is built, a Distro message stays at the
  node that took it, and reaches only the Distro's devices registered there.

## 5. Calls into parts of RNS and LXMF that their documentation does not describe

Each is marked `UNDOCUMENTED` in the code, with its reason. Stage 1 has six,
stage 2 adds six, and stage 3 adds none: every call `rfed/wakes.py` makes is
one RNS documents (`RNS.Transport.has_path` and `request_path`,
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

Points 1 to 22 are stage 1's, 23 to 48 stage 2's, and 49 onward stage 3's.
The standard has taken many of them in, so they are its text now and no
longer readings. Each of those is marked below.

- At `d80971b`, of stage 1's: 1, 7, 8, 10, 12, 16, 17, and 19 (left as it
  is).
- At `cc29833`, of stage 2's: 25, 26, 27, 29, 31, 33, 34, the two cases
  under 37, 39, 40, 42, 43, 45, and 38 (left as it is). The same commit wrote
  the rule for a link that a new hello replaces (3.2, step 2) before stage 3
  was built; stage 3 builds it as written.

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
50. **One relay is a wake address with a bridge, or with none.** The same
    pair registered again is answered `[true]` and stays one relay, also
    when the device already has four. `/notify/unregister` for a pair the
    node does not keep is answered `[true]` and removes nothing. Relays under
    two aliases count together towards the four, as they do while a device
    replaces its alias. List 3 of the hello is in the order of the wake
    addresses, a relay with no bridge before one with a bridge.
51. **The node does not look at a relay's far end when the relay is
    registered.** Any 16 bytes are taken for a bridge: a node need not have
    heard a bridge's announce when a device names it. A relay with no bridge
    is taken from any device: the node cannot see whether the device hosts
    its wake address. The node looks when a wake is due. With no path, or no
    key for the bridge, it asks and drops the wake, as the standard says.
    Where the key it knows for the address does not make that address an
    `rfed.push` address, it sends nothing and says so in its log (checked
    with an address of another kind). Nothing tells the device that a relay
    leads nowhere: the relay stays, and no wake comes through it.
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
    key.
53. **Each dropped wake asks the network once, and nothing spaces the
    asking.** Reticulum 1.5.2 sends every path request a program makes, out
    of every interface. So a relay that cannot be reached costs one path
    request for each item that would have woken through it: a hundred posts
    in a flagged channel, for a device whose bridge is away, are a hundred
    path requests. The standard says to ask and to drop, and sets no bound on
    the asking. For the standard to decide whether that is wanted where a
    node has a slow interface.
54. **A node that runs no transport has no paths after a restart.**
    Reticulum 1.5.2 loads its path table at its start only in an instance
    that runs transport (read in its code). So at a node that runs none, the
    first wake for each relay after a restart is dropped and asks for the
    path, and the next one goes out (checked). This is what 6.3 says to do
    with no path. The standard may want to name it, since a device announces
    its wake address at most once a day (6.5): after a restart it is the
    node's path request that brings the path back, not the device's next
    announce.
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
    message.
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

## 7. Left for later

- Nothing in stages 1 to 3 is open.
- The points of stage 3 that ask the standard for a decision:
  - 52: which key the copy of a wake for a bridge is encrypted to;
  - 53: the asking for a path is not spaced;
  - 55: a node that stops, or starts, wakes no one for what was on its way;
  - 56: beyond a bound of section 5.5, each Distro Sync message wakes.
- Points 49, 50 and 51 are readings for the standard to take or change.
  Points 54, 57, 58, 59, 61 and 62 are for it to know.
- No real push bridge was touched. Whether the bridges are rebuilt in Python
  or changed in place is James's decision, and has not been put to him.
  `tests/bridge.py` shows what section 6.4 asks of one, and point 60 the two
  things it leaves to a real bridge.
- Stage 4 has one thing to settle that touches section 6: whether a device
  whose registration is silent may register relays (section 4 above).
- The folder name `RFed-python` and the default node folder `~/.rfed-python`
  are working names.
