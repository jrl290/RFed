# Stage 1 of the RFed node in Python: report

Written 2026-11-19.

Built from the standard `RFed-spec-next/RFed.md` at commit `b2dd1e5`
("RFed.md: a Distro Sync message carries a plain mark and LXMF's stamp"),
branch `next-protocol`. That was still the newest commit when the work ended.

## 1. What is built

The node of sections 2, 3 and 4 of the standard, with the limits, lifetimes
and settings of section 10 that those sections use. It runs as
`python -m rfed`, on RNS 1.5.2 and LXMF 1.1.1 as they are installed in the
workspace `.venv`. It imports both and changes or copies nothing of either.
Nothing was translated from the Rust ports or from `lxmf_propagation.rs`.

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
- **Section 10.** The three lifetimes (a subscription 30 days after the last
  hello, a stored post 30 days, a queue entry 7 days), the limits (the queue
  for one device and in all, a pull page, a post, the storage), and the
  settings of the default tier.

### How the code is laid out

| File | The part of the standard |
|---|---|
| `rfed/settings.py` | Section 10: the settings, the tiers, the fixed limits and lifetimes |
| `rfed/store.py` | Everything the node keeps, in one SQLite file, and every statement that touches it |
| `rfed/node.py` | Section 2: the address and the announce |
| `rfed/link.py` | Section 3, in the standard's own order: 3.1 to 3.6 |
| `rfed/channels.py` | Section 4, in the standard's own order: 4.1 to 4.4 |

What section 4.2 asks for is in these places:

- **What the node stores for a post:** the `items` table in `rfed/store.py`
  (the post's id, its channel, the post, its stamp as it was given, and when
  it arrived).
- **How a post's id is made:** the one function `post_id` in
  `rfed/channels.py`.
- **How a stamp is checked:** `stamp_value` and `stamp_passes`, next to it.

Node peer sync (stage 5) makes the same id and checks the same stamp again
with those functions.

### How the node keeps things

- One request is one database transaction. A post that is stored is, in the
  same transaction, noted for each of its subscribers.
- Nothing that waits for a device lives only in memory. A push that is on its
  way is written down before it leaves. If the node is killed at that moment,
  the item is found queued at the next start. This is checked by killing the
  node.
- There is no timer except the announce interval. What has outlived its time
  is forgotten at the start of each request, so nothing that has expired is
  ever acted on.
- Nothing is sent a second time, and nothing waits and tries again.

### The parts that belong to later stages

Where a stage 1 answer has a part of a later stage, it has the empty or
neutral value, and the place in the code names the section it waits for:

| Place | Stage 1 value | Waits for |
|---|---|---|
| The announce's `backup` | false, whatever the settings say | section 7 (stage 4) |
| A silent hello | refused `no_backup`, as a node that takes no backup does | section 7.1 (stage 4) |
| The hello's `since` | checked for its form, then ignored | section 7.2 (stage 4) |
| The hello's lists 2 and 3 (Distros, relays) | empty | sections 5 and 6.2 (stages 2, 3) |
| The hello's position 5 (LXMF messages held) | 0 | section 8 (stage 2) |
| The hello's position 6 (a VIP's own cost) | nil | section 10 (stage 4) |
| A wake after an item is queued | none: `Links.queued` is empty | section 6.1 (stage 3) |
| The refusal `is_distro` | never given: `store.is_distro` says no | section 5 (stage 2) |
| The VIP tier | every device is in the default tier | section 10 (stage 4) |
| The settings of later stages | taken, and the node says it does not act on them yet | sections 6, 7, 9, 10 |
| The 9 device requests of later stages | refused `failed` (see point 3 of section 5 below) | sections 5, 6, 8 |

## 2. The checks

`tests/device.py` is a scripted device on stock RNS. `tests/run.py` holds the
checks. They drive the real program over Reticulum links, and each check
names the section it proves. `tests/stock.py` tries, with no RFed code in
between, the stock RNS behaviour the node leans on.

How to run them (on the M5, from this folder on the M1):

    rsync -a --delete --exclude runs/ --exclude __pycache__/ --exclude .git/ ./ 192.168.2.120:/Users/james/Offline/Reticulum/RFed-python/
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/run.py'
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/stock.py'

Results on the M5 on 2026-11-19, with Python 3.13.16 and stock rns 1.5.2 and
lxmf 1.1.1, on the code of commit `a63f1ca`. Every check was run three times
in a row:

| | Passed | Failed | Time |
|---|---|---|---|
| `tests/run.py`, first run | 170 | 0 | 33.4 s |
| `tests/run.py`, second run | 170 | 0 | 30.3 s |
| `tests/run.py`, third run | 170 | 0 | 30.3 s |
| `tests/stock.py`, once | 10 | 0 | 35.7 s |

The 170 checks, by the section each one proves:

| Section | Checks |
|---|---|
| 2, the address and the announce | 8 |
| 3.1, opening the link | 11 |
| 3.2, the hello | 16 |
| 3.3, requests | 8 |
| 3.4, live delivery | 13 |
| 3.5, pulling | 16 |
| 3.6, forget me | 11 |
| 4.1, subscribing | 8 |
| 4.2, posting | 22 |
| 4.3, Channel Fanout | 5 |
| 4.4, pulling a channel | 2 |
| 10, lifetimes, limits and settings | 25 |
| The program itself: it stops when it is told to, it closes its links, it wrote no error and broke the 5-second rule nowhere | 25 |

The folders of these four runs are on the M5 under `tests/runs/`:
`stage1-20261119-223842`, `stage1-20261119-223916`, `stage1-20261119-223946`
and `stock-20261119-223806`. Each holds `result.json` with every check, each
node's output and each node's store. Nothing of this work is left running on
the M5.

The checks run against six nodes, one after the other, each the real program
with its own settings:

| Run | Its node | What it checks |
|---|---|---|
| `defaults` | no settings file | the default announce, and the default stamp cost: a stamp worth 13 passes, one worth 12 does not |
| `main` | cost 6, flexibility 2, a 3-second announce interval | most of sections 2, 3 and 4, and the lifetimes |
| `no-cost` | `stamp_cost = 0` | nil cost in the announce, nil stamps, the default queue of 256 and page of 25, the whole queue of 4096 |
| `small` | a queue of 5, a page of 3, storage of 3000 bytes | the tier's settings, the storage limit, `failed` |
| `closed` | `allow_subscription = no` | `not_allowed` |
| `settings` | three wrong settings files | the node does not start, and says why |

The lifetimes are checked on the real program with no test switch in it. The
node is stopped, every time in its store is moved into the past, and the node
is started again. So the checks see a queue entry still there after 6 days
and 23 hours and gone after 7 days and 1 hour, and the same for the two
30-day lifetimes.

What the checks do not cover:

- **`is_distro`** (sections 3.2, 4.1, 4.2). No Distro Address can be
  registered before stage 2.
- **Rule 4 of section 3.1 between two requests.** See point 1 of section 5.
- **A node killed while a pulled page is on its way.** The store puts such a
  page back in the queue at the next start, by the same statement that puts
  back a push in flight, and that one is checked.
- **The defaults that are too large to try:** storage of 2000 MB (checked at
  3000 bytes) and the 6-hour announce interval (checked at 3 seconds; with
  the default, exactly one announce is heard in a run).
- **Low data rate links.** The 5-second watch is off for a link whose round
  trip is over 1 second. No such link was tried.

## 3. What each later stage plugs into

**Stage 2: the LXMF propagation node and Distros (sections 5 and 8).**

- `Node.__init__` in `rfed/node.py` marks the place where the later parts
  are made: the LXMF propagation node and Distros there, and after them wakes
  (stage 3) and node peer sync (stage 5).
- Each new request is registered with `Links.serve(path, handler)`. The
  caller is established before the handler runs. Once a request has a
  handler, `Links.refuse_the_rest` stops refusing it by itself.
- `store.is_distro(address)` is already asked in the three places that
  refuse `is_distro`. It needs its table.
- `store.forget(device)` is the one place where `/forget` ends things. The
  registrations under Distros end there too.
- Distro Fanout is `Links.hand` for each device, then
  `Links.push(pushes, "/lxmf/delivery", message)`. The scripted device
  already answers `/lxmf/delivery`.
- `/distro/pull` is `Links.page`. The queue knows an entry by what it is
  queued under (`hash`), which is a channel hash today. `/distro/pull` names
  no address, so the queue needs one more column that tells a Distro message
  from a post.
- A Distro message can be larger than a page. The store already sends an
  item that is larger than a page alone. Its Resource then has more than one
  segment, which is untried.
- The hello's list 2 and position 5, and its list 4, which `store.waiting`
  already groups by what an entry is queued under.

**Stage 3: wakes and push bridges (section 6).**

- `Links.queued(store, device, hash, item)` is the one place where an item
  joins a queue: the device held no link, or it did not confirm the push. It
  is empty today. It is called inside the store's transaction, so a wake
  should be noted there and sent once the transaction is done, as `hand` and
  `push` do it for a push.
- The wake flag of a subscription is already stored and already told in the
  hello.
- `/notify/register` and `/notify/unregister` go through `Links.serve`. The
  relays end in `store.forget`, and fill the hello's list 3.
- `allow_notify_registration` moves from the table `OF_A_LATER_STAGE` to the
  table `READ` in `rfed/settings.py`.

**Stage 4: backup and the VIP tier (sections 7 and 10).**

- `Node.takes_backup` and the setting `[node] backup`.
- In `Links._hello`: the branch that refuses a silent hello, and step 4
  (`since`). The `devices` table gets the state, active or silent.
- In `Links.hand`: a comment marks where a device whose registration is
  silent is sent and queued nothing.
- `Settings.tier(device)` is the one place that sorts a device into a tier.
  Every limit and cost is already taken from the caller's tier.
- The hello's position 6.

**Stage 5: node peer sync and old-version nodes (sections 9 and 11).**

- Taking a post in from a peer (section 9.3) is the second half of
  `Channels._publish`: `stamp_passes(channel, post, stamp, settings.default)`,
  then `post_id`, `store.holds`, `store.put`, `Channels.fanout`.
- What a node offers and hands over is the `items` table: id, channel, post,
  stamp, arrival time.
- `/node/offer` and `/node/get` need no hello and have their own rule for the
  caller, so they get their own registration, not `Links.serve`.
- The settings `[peering]`, `channel_transfer_limit_mb` and
  `channel_sync_limit_mb` are in `OF_A_LATER_STAGE`.
- `rfed.node`, kept for old-version nodes, is a second address in
  `rfed/node.py`.

## 4. Calls into parts of RNS and LXMF that their documentation does not describe

Each is marked `UNDOCUMENTED` in the code, with its reason. There are six.

| Call | Where | Why there is no documented way |
|---|---|---|
| `Link.link_id` (attribute) | `link.py`, `link_id()` | RNS hands a request handler the link's id and nothing else, and has no getter for a link's id. The node needs it to find the link a request came on. |
| `RNS.Resource(..., request_id=, is_response=)` (two arguments) | `link.py`, `Links.page` | Section 3.5 wants a page sent as a Resource whatever its size, and its proof. RNS itself sends a small answer as a plain packet and reports no proof of it. With these two arguments the node's own Resource is the answer to the request, as RNS does for a large answer. |
| `RequestReceipt.packet_receipt` (attribute) | `link.py`, `Links._push` | RNS 1.5.2 never reports "failed" for a request that left in one packet and is not answered. The packet's own receipt does time out, at Reticulum's request timeout, and setting its timeout callback is documented. This is how the node learns "no answer within Reticulum's own request timeout" (section 3.4). |
| `RequestReceipt.resource` (attribute) and `Resource.progress_callback()` (method) | `link.py`, `Links._push` | For a push too large for a packet. RNS documents no way to follow a request on its way out, and the 5-second rule needs to see that it keeps moving. |
| `Link.rtt` (attribute) | `link.py`, `Links.fast` | The 5-second rule does not hold on a low data rate link (round trip over 1 second). RNS has no getter for a link's round trip. |
| `LXStamper.stamp_workblock`, `LXStamper.stamp_value` | `channels.py`, `stamp_value` | LXMF documents no stamper calls at all. The standard names these two (section 4.2). |

Used as RNS's own examples use them, though the reference does not list them:
`RNS.vendor.umsgpack`, `RNS.log` and its levels, `RNS.loglevel`,
`RNS.prettyhexrep`, a destination's `hash`, and a resource's `status` with
`RNS.Resource.COMPLETE`.

How an RNS or LXMF update that changes one of the six would show:

- `tests/stock.py` tries the first three with no RFed code in between: the
  link's id, a Resource as the answer to a request, and the packet receipt's
  timeout.
- The other three are tried through the node by `tests/run.py`: a post of
  1,000,000 bytes pushed live (the request's own Resource), every push and
  page (the link's round trip), and every stamp.

The scripted device makes and weighs its stamps with the same two LXStamper
calls. Everything else it does is a documented call.

## 5. Where the standard could not be met as written, or had to be read one way

### Could not be met as written on stock RNS

1. **Section 3.1, rule 4: "A node handles the packets of one link in the
   order they arrive."** RNS takes a link's packets in order, and it takes in
   an identify at once, so an identify always comes before the request sent
   behind it (checked on 20 links, and on 30 by `tests/stock.py`). But RNS
   hands each request to a thread of its own. Two requests that a device
   sends back to back can therefore be worked on in either order. The node
   handles each request as one transaction, so they never mix, but it cannot
   promise their order. On the M5 no request was overtaken (`tests/stock.py`
   sent 25 back to back, 20 times over), but nothing in RNS promises that. A
   device that needs an order waits for the first answer, as rule 1 already
   asks at the start. The standard should say which it means.

### Met, but only with a call RNS does not document

2. **Section 3.4, "no answer within Reticulum's own request timeout"**, and
   **section 3.5, "sent as a Reticulum Resource whatever its size"**. Both
   are met and checked. Each needs one of the calls of section 4 above.

### Read one way

3. **A device request whose stage is not built yet** (the 9 requests of
   sections 5, 6 and 8) is answered `no_identity` and `no_hello` like any
   other, and after the hello it is refused `[false, "failed"]`. Rule 2 of
   section 3.1 says a node never stays silent to a device request, and the
   standard has no reason for "not built". This ends as each stage is built.
   A path the standard does not have gets no answer at all: that is how
   Reticulum treats a path nobody serves.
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
   stored first, also when the new one is worth more. This matters for node
   peer sync: a post first handed in with a weak stamp goes no further than
   the nodes that ask no more, even if a better stamp for it arrives later.
   The standard should say whether a better stamp replaces a weaker one.
8. **What the 1,048,511 bytes of a page count.** Each item is counted as it
   is packed: its bytes and the few bytes msgpack puts before them (5 for an
   item of 64 kB or more). An item that does not fit ends the page. This is
   what today's node does. Checked to the byte.
9. **A pull that comes while an earlier page is still unproven** hands over
   the items after that page, not the same ones again. `more` counts what
   neither page took. Reticulum sends one Resource at a time on a link, so
   the pages still arrive in order.
10. **The store and the queue do not cut each other short.** Section 3.5 says
    an item leaves the queue only by a pull, by its own 7 days or by the
    queue's limits. So when the store lets go of a post (30 days, or the
    storage limit) that still waits for a device, the queue entry keeps the
    post's bytes. Those bytes are outside `limit_mb`. Today's node also keeps
    queued items apart from its store.
11. **`limit_mb`** counts megabytes of 1,000,000 bytes, as LXMF counts its
    own limit, and it counts the bytes of the stored posts, not the size of
    the database file. `failed` is given only for a post larger than all the
    storage. Any other post makes room by dropping the oldest.
12. **"30 days after the device's last hello" is taken literally**, also
    while the device holds its link. A device that keeps one link open for
    more than 30 days loses its subscriptions unless it says hello again,
    which it may do on the same link. A subscription it makes after the 30
    days without a new hello is answered `[true]` and ends at the node's next
    request.
13. **What has expired is forgotten when the next request arrives**, since
    the node runs no timer for it. A node that gets no request keeps expired
    things on disk until one comes. Nothing expired is ever handed over.
14. **A push that is on its way** is not counted in the hello's list 4 and
    cannot be pulled, until it is confirmed or not. The queue's limits count
    what waits, not what is on its way.
15. **The device's `[true]` counts whenever it comes.** If it arrives after
    the node gave the push up (the timeout passed, or the link closed first)
    the item is taken off the queue again. Only `[true]` itself counts: an
    answer of `[1]` does not.
16. **Live deliveries of two posts can reach a device in either order.** Each
    post's pushes leave on their own. Pulled pages are oldest first.
17. **A link's caller is the first identity proven on it.** A second identify
    on the same link changes nothing. (RNS would accept one.)
18. **`/forget` with data other than nil** is `invalid`.
19. **No limit is set on the size of a request.** A post of more than
    1,000,000 bytes is received whole and then refused `too_large`, as the
    standard says. RNS 1.5.2 can cap a request's size, but it then drops the
    request without an answer. The standard may want a hard cap above which
    a node may stay silent.
20. **The settings file.** The standard names the settings but not the file.
    The file is called `config` and has the form of Reticulum's own config,
    with the section names of today's node: `[node]`, `[storage]`,
    `[peering]`, `[policy.default]`, `[policy.vip]`, `[vip]`. A name the
    standard does not have stops the node at its start. The announce interval
    and `limit_mb` may be fractions (the checks use them).
21. **The node closes its devices' links when it is stopped**, so that no
    device waits for a node that is gone.
22. **The order inside the hello's lists** is not said. List 1 is in the
    order of the channel hashes, list 4 has the oldest waiting item first.

## 6. Left for later

- Nothing in stage 1 is open. The points of section 5 that ask the standard
  for a decision are 1, 7 and 19.
- The folder name `RFed-python` and the default node folder `~/.rfed-python`
  are working names.
