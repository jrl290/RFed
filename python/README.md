# RFed node and device client in Python

The node of the RFed standard
([spec/RFed.md](https://github.com/jrl290/RFed/blob/main/spec/RFed.md)),
written in Python on stock Reticulum (`RNS`) and LXMF. It imports both as they
are published and changes or copies nothing of either. The package also holds
a device's client for a node: [The device client](#the-device-client).

## Installing

    pip install rfed

installs the node and the client, with RNS and LXMF from PyPI. From a clone
of the repository, `pip install ./python` does the same. Both need Python 3.9
or later.

The node is then the program `rfed`, the same as `python -m rfed` ([Running a
node](#running-a-node)). The client is `rfed.client`, and the rules it keeps
for channels are in
[spec/Channel.md](https://github.com/jrl290/RFed/blob/main/spec/Channel.md).

## How it was built

It was built in five stages, and all five are here:

- **Stage 1:** the node's address and announce (section 2), the link and its
  hello (section 3), channels (section 4).
- **Stage 2:** Distros (section 5) and the LXMF propagation node (section 8).
- **Stage 3:** wakes (section 6): a device's alias and its relays, when a node
  wakes a device, and the wake itself, straight to the device or through a
  push bridge. Since the standard at `a63d7e7` every wake packet asks for
  Reticulum's proof, and a wake that is not proved has three tries (below).
- **Stage 4:** backup (section 7) and the VIP tier (section 10). A device's
  registration at a node is active or silent. For a silent one the node keeps
  everything and queues, pushes and wakes nothing; the hello that makes it
  active queues what arrived in the last `since` seconds. A VIP device has
  its own cost, queue and allowances.
- **Stage 5:** node peer sync (section 9) and old-version nodes (section 11).
  Nodes of this standard sync the way LXMF propagation nodes do. A node
  keeps, for each peer, what it has still to offer that peer. While there is
  something, it opens one link, offers it (`/node/offer`), hands over what
  the peer wants as one Reticulum Resource with no request, as LXMF hands
  its messages over, and closes the link. What it handed over is crossed off
  when Reticulum reports the Resource complete, so a peer is offered an item
  once. With nothing new, no link is opened and nothing passes between two
  nodes. Each node checks every item it is handed for itself; when one does
  not pass it keeps the others, closes the link and holds the peer off for
  180 seconds. Its peers are the nodes
  its settings list and the nodes whose announce it has heard. For
  old-version nodes it also holds the address `rfed.node`, answers their two
  sync requests there, and syncs with the ones its settings list in their
  way: every 10 seconds it asks for the whole list.

After stage 5 the node took three changes from the standard at `3af5bcd`:

- **No stamp is asked until the operator sets a cost.** `stamp_cost` is 0 by
  default in both tiers.
- **The node remembers the id of every item it has stored** for 180 days
  after the item arrived, also once the item itself is gone. An item whose id
  it remembers is not stored and not fanned out again, whichever way it
  comes: a device that hands it in is answered `[true]`, and it is wanted
  from no peer. So an item a node has dropped does not come back from a peer
  that still holds it.
- **Nothing is sent with an offer to an old-version node.** The data of the
  node's own `/rfed/offer` is the empty list. (Between nodes of this
  standard `/node/offer` carries the offer itself, since the standard at
  `82e83f6`.)

With the standard at `a63d7e7` the node took one more, on 2026-11-23:

- **Every wake is proved, and a wake that is not proved has three tries**
  (section 6.3). Every wake packet keeps Reticulum's receipt, and "proved"
  and "no proof" are Reticulum's two calls on it. When Reticulum reports no
  proof of the first try, the node drops the path to the relay. When the
  time Reticulum gave try 1 for its proof (T) has passed since that failure,
  the node asks the network for a path, and try 2 goes when one is known;
  try 3 goes when twice T has passed since the second failure. After the
  third the wake is given up. A wake with no path to its relay waits while
  the network is asked, for the time Reticulum itself gives a path request,
  and is then given up. The node sets no time of its own: T is 12 seconds to
  a relay one hop away, a path request has 15. The node asks only when the
  wait is over, and not at the failure: a Reticulum that the node shares
  with other programs would answer at once from the path it was just told
  to drop, and nobody would ask the network. Each try that is not proved
  and each wake given up is in the node's log with its relay, as a notice
  or a warning. A wake that is not finished is in memory only, and nothing
  else follows from one that is given up: the relay stays, and the item
  waits for the device. Wakes for a device are coalesced (6.1): one wake
  stands for every item that comes due before it leaves. A device has at
  most two on their way, one that has left and one waiting behind it,
  which every later item joins. A relay proves by setting its address to prove
  all: a push bridge its `rfed.push` (6.4), a device its own wake address
  (6.5).

With the standard at `30f8801` it took one more, on 2026-11-25:

- **`/backup`: the home node names a backup node** (section 7.2). A phone's
  Reticulum hears no announce it did not ask for, so a device asks its home
  node, with data `nil`. The node answers `[true, node]`: the link address of
  one of its peers whose newest announce, as Reticulum at the node holds it,
  says version 3 and backup, or `nil` when it has none. A peer the settings
  list comes before one the node has only heard, and of those the one with
  the fewest hops, as Reticulum knows them; a peer with no path comes last.
  The node never names itself and keeps no record of whom it named.

All of it comes with the limits, lifetimes and settings of section 10. That is
everything the standard asks of a node. A push bridge (section 6.4) is
another program and is not here: a node only sends it packets. Today's two
bridges, in `../rust/`, take section 6.4 on the branch `push-new-form`, and set their
`rfed.push` to prove all, and their old removal address too (section 11);
the checks for them are here (`tests/bridges.py`).
The apps are not here either. `REPORT.md` says what is built, how it was
checked, what is left for a bridge and for the apps, and where the standard
had to be read one way.

Our code here is MIT licensed (`LICENSE`). Reticulum and LXMF keep their own
licenses. The code was written with AI assistance. The image installs RNS and
LXMF from PyPI unmodified, at the versions `requirements.txt` pins, and carries
the license texts of what it installs in `/licenses` (`licenses/README.md`).

## The image and `deploy/`

- `requirements.txt` pins what the node needs: RNS 1.6.2, LXMF 1.3.2, and
  what those two need in turn.
- `Dockerfile` builds the image on `python:3.13-slim`: those packages from
  PyPI, and `rfed/`, `LICENSE` and this README. Its entrypoint is the node
  with its folder `/data`, Reticulum's folder `/data/reticulum` and its log
  `/data/rfed.log`; `/data` is a volume. It runs as root. The commit it is
  built from is in `RFED_PYTHON_COMMIT`, and the node names it in
  `status.json`.
- The repository's `.github/workflows/build-rfed-python.yml` builds the image on a push to
  `main` that touches the node, checks that it starts and imports the pinned
  RNS and LXMF, and pushes `ghcr.io/<owner>/rfed-python:latest` and
  `:<commit>`.
- `deploy/nas/` holds the two files of the NAS's data folder, the node's
  settings and Reticulum's config, and `deploy/NAS.md` the commands that put
  the node on the NAS beside today's node, and take it off again.

## Reading the code

Each part of the standard is in one place, and each rule names its section.

| File | What it holds |
|---|---|
| `rfed/settings.py` | Section 10: the settings, the tiers, the fixed limits and lifetimes |
| `rfed/store.py` | What a node keeps (one SQLite file), the ids it remembers among it, and every statement that touches it |
| `rfed/node.py` | Section 2: the node, its address and its announce |
| `rfed/link.py` | Section 3: the link, the hello, requests, live delivery, pulling, forget me. Section 7: the active and the silent registration |
| `rfed/channels.py` | Section 4: subscribing, posting and its stamp, Channel Fanout, pulling |
| `rfed/distros.py` | Section 5: registering, the Distro's announce, catching a message and the Distro Fanout, pulling, Distro Sync |
| `rfed/wakes.py` | Section 6: the alias and the relays, when a node wakes a device, and the wake with its proof and its three tries |
| `rfed/propagation.py` | Section 8: the LXMF propagation node, its two requests on the device's link, and what RFed does when LXMF takes in a message |
| `rfed/peers.py` | Section 9: the peers and what is still to offer each, the rounds and their waits, the offer and the hand-over with their limits, and taking items in. Section 7.2: `/backup`, the peer the node names as a device's backup node |
| `rfed/old.py` | Section 11: the address `rfed.node`, the two old requests in both directions, the round with an old-version node, and the ids old-version nodes give |
| `rfed/__main__.py` | The program: `python -m rfed` |

## The device client

`rfed/client.py` and the three modules beside it are a device's side of
sections 2 to 4 and 10: what an application uses to reach a node. They are a
port of our Rust device code (`src/rfed.rs` and `src/rfed_app.rs` in
app-links, `src/channel.rs` in LXMF-rust) to Python on stock RNS and LXMF,
written with AI assistance, and they import none of the node's modules.

| File | What it holds |
|---|---|
| `rfed/constants.py` | The standard's names and numbers that a device uses: the request paths, the refusals, the prelude of a post, the limits |
| `rfed/channel.py` | `../spec/Channel.md`: a channel's identity and hash from its name, LXMF posts and raw posts, the check that a post's key produces its source address, the Channel Display Name, and the post stamp of section 4.2 |
| `rfed/client.py` | `RFedClient`, one device's session with one node: the link and Reticulum's identify on it, the hello, subscribing, posting with the stamp the node asks, pulling, forget me, and what the node pushes on the link |
| `rfed/blob.py` | `wrap_raw_channel_message`: a raw post, under the name rfed 0.2.0 gave it |

```python
import RNS
from rfed.client import RFedClient

RNS.Reticulum()
client = RFedClient(RNS.Identity.from_file("device_identity"))
client.on_message = lambda post: print(post.display_name, post.message.content_as_string())
client.connect(bytes.fromhex("<the node's rfed.link address>"))
client.hello()
client.subscribe("team.news")
client.publish("team.news", "Hello", display_name="Ann")
page = client.pull("team.news")
```

Each call blocks its thread until Reticulum reports the answer, or reports
that none will come: the client sets no timer of its own and sends nothing a
second time. A refusal raises `NotAccepted` with the node's reason, and no
answer raises `NotAnswered`. `on_message` is handed each post the node
pushes on the link. When it returns False or raises, or when no handler is
set, the push is answered `[false, "failed"]` and the node keeps the post
queued for a pull. A post is stamped at the cost in the node's announce, or
at a VIP's own cost from the hello's answer.

The names rfed 0.2.0 used for some of these (`RFedRefused`, `PullPage` and
`Page.posts`, `MAGIC_RTID`, `node_hash`, `node_name()`, `node_backup()`,
`wrap_raw_channel_message`) still work, each with a DeprecationWarning, until
the next major version.

`tests/client.py` checks the client. Without a network: the derivations,
posts and their key binding, display names, stamps (weighed by the client,
by the node with LXMF's stamper, and from the definition), and the forms of
the node's answers. Then clients of the check's own process against the node
running on 127.0.0.1 with Reticulum 1.6, from the link and the hello to a
node that stops under a client.

    python tests/client.py [--base-port N] [--only units node]

## Running a node

    python -m rfed --config FOLDER [--rnsconfig FOLDER] [--logfile FILE] [-v] [-q]
                   [--no-stamp-announces | --unstamped-too] [--no-take-unstamped]
                   [--old-peering-keys]

Installed with pip, the same program is also `rfed`. `--config` is the node's own folder (default `~/.rfed-python`). The node keeps
four things in it: its settings (the file `config`), its identity
(`identity`), its store (`rfed.db`) and LXMF's own folder (`lxmf`), where LXMF
keeps its messages and its peers. At each start it also writes
`status.json` there: its name, its identity, its addresses `rfed.link`,
`lxmf.propagation` and `rfed.node`, what it was built from, when it started,
and the interfaces Reticulum brought up. `--rnsconfig` is Reticulum's config
folder; without it Reticulum uses its own. A folder named with `--rnsconfig`
must hold Reticulum's `config`: without one the node stops at its start, since
Reticulum would write its default config there, which has an AutoInterface.
With `--logfile` the node's log and Reticulum's go to that file, as Reticulum
writes its own log to a file: past 5 MB it is moved to `FILE.1`. The log level
is the one Reticulum's config sets, moved up by `-v` and down by `-q`.

Reticulum 1.6.2 stamps the announces, path requests and link requests it
sends, and drops those that come without a stamp. Apps on Reticulum 1.5, which
has no stamps, or on a port of it, send theirs without one, and read a stamped
announce's app_data with the stamp in it: 18 bytes after the one msgpack
value. Three options decide what the node's Reticulum does with them.

- `--unstamped-too`, for a node that those apps use: it announces
  `rfed.link` and `lxmf.propagation` with a stamp, and each again without one
  30 seconds later. Reticulum 1.6 passes on the first and drops the second.
  Reticulum 1.5 passes on both, and what stays in the end is the one made
  last, which those apps can read. The two stamps are made at the node's first
  start, in minutes of work, and until then the node is announced without one.
  The node answers a path request without a stamp.
- `--no-stamp-announces`: the node's announces carry no stamp at all, and
  nothing on Reticulum 1.6 hears them.
- `--no-take-unstamped`: the node drops what comes without a stamp, as
  Reticulum 1.6 does. By default it takes it in, so that those apps reach it.

The node's path requests and link requests are stamped in every case:
Reticulum 1.5 reads a path request up to the stamp and no further, and a link
request's stamp is its key.

The node sets these in Reticulum after Reticulum has read its config, whose
section `[stamps]` can only switch them on, and says at its start what they
are. They are class attributes of `RNS.Transport` that Reticulum does not
document, and the node stops at its start where one is missing. They hold in
the node's program alone. A shared instance (`rnsd`) checks each announce and
path request it passes on by its own settings, and `rnsd` on Reticulum 1.6.2,
whose config can only switch its checks on, drops those without a stamp, the
node's own announces too. So a node with `--no-stamp-announces` or
`--unstamped-too`, or one that must take in what comes without a stamp, runs a
Reticulum instance of its own rather than joining `rnsd`. Link requests to the node's addresses are the
node's to check, on a shared instance too.

LXMF 1.3 makes the peering key it offers another propagation node in a new
form, over the key material alone, and takes a key in either form. LXMF 1.1
and the old-version node check only the old form, over the key material
expanded to a workblock of 25 rounds, and refuse a key in the new one. With
`--old-peering-keys` the node's LXMF makes its keys in the old form, which all
three take; without it, the default, LXMF makes them in its own new form. LXMF
keeps the key it made with a peer and makes no other when the peer refuses
it, so a node turns this on before it first makes a key for such a peer. The
node sets it in LXMF (`LXMF.LXStamper`, also undocumented) as it sets
Reticulum's switches, and stops at its start where LXMF lacks it.

A key in the old form costs more to make. On one core of an M1, eight keys at
18, the old-version node's peering cost, took 1.3 to 23.3 s, 12.5 s on
average, and three at 23.2, LXMF 1.3's own, took 59, 88 and 303 s. Reticulum
1.6.2 makes a stamp on one core on macOS, and on all of them on Linux at a
cost of 14 or more. LXMF makes its key for a peer at the cost that peer
announces, as the old-version node does, and checks a key it is offered
against its own `peering_cost`. So a node whose LXMF peers with the
old-version node, or with a node that runs with `--old-peering-keys`, sets
`peering_cost` under `[propagation]` to 18, the old-version node's own; left
out, it is LXMF's.

LXMF 1.3 also takes another propagation node for its peer only from an
announce whose metadata names its implementation and its version. LXMF 1.1
puts neither there, so LXMF 1.3 offers it nothing whatever the key's form.
The old-version node puts both there in builds that have RFed's commit
`5448240`: its program's name, `rfed`, and its version. LXMF refuses an
announce without them ("Could not validate propagation node announce data:
Invalid announce data: No implementation name in metadata", at log level 6),
and never syncs with a node whose announce it has not taken, even one listed
in its `static_peers`. Offers still come the other way: LXMF takes an offer
from a node that is not its peer unless `from_static_only` is set.

LXMF 1.3.2 also never syncs with a node in its `static_peers` whose identity
Reticulum did not know when LXMF started, such as a node it had not heard
before: it makes the peering key, and from then on each sync stops at "Could
not request sync to peer … since its identity could not be recalled." It
still takes that node's offers. LXMF's autopeering (`autopeer`, on unless
set off) takes a node within `autopeer_maxdepth` hops for its peer when its
announce comes, with its identity, and syncs with it, but offers it only the
messages that come after: LXMF queues a message for the peers it has when the
message comes.

Every request a device makes is in the log (`rfed/requestlog.py`), with its
path, the device, the link, how long after it arrived it was answered, and the
size of the answer. A refusal is written with its reason, and a pulled page with
when its Resource was proven. Reticulum gives the time the device sent the
request, by the device's own clock, and the line says how long before it arrived
that was. At Notice, a node's usual level, the log has only the requests that
need a look: one answered more than a second after it arrived, a refusal, and
one never answered. That covers a link that had closed when the request arrived,
a link that closed before the answer left, and a page whose Resource failed.
Every other request is written at Info (`-v`). At most 30 of these Notice lines
are written in a minute. The first line after that minute says how many were
left out.

The settings file has the form of Reticulum's own config. Every setting may be
left out; these are the defaults:

    [node]
    name = rfed
    announce_interval_minutes = 65
    announce_at_start = yes
    backup = yes

    [storage]
    limit_mb = 2000
    channel_transfer_limit_mb = 100
    channel_sync_limit_mb = 1000

    [peering]
    static_peers =
    from_static_only = no

    [policy.default]
    stamp_cost = 0
    stamp_flexibility = 3
    deferred_queue_limit = 256
    deferred_pull_batch_limit = 25
    allow_subscription = yes
    allow_notify_registration = yes

    [policy.vip]
    stamp_cost = 0
    stamp_flexibility = 2
    deferred_queue_limit = 1024
    deferred_pull_batch_limit = 25
    allow_subscription = yes
    allow_notify_registration = yes

    [vip]
    subscribers =

`stamp_cost = 0` asks no stamp, and it is the default of both tiers: no post
needs a stamp until the node's operator sets a cost. The node then announces
no cost (nil), takes a post with no stamp from a device and from a peer, and
wants a post from a peer whatever its stamp is worth. LXMF's own cost for a
Distro message is LXMF's, and is not touched by this.

`[vip] subscribers` lists the Device Addresses of the VIP devices, each 32 hex
digits, with commas between them. A setting left out of `[policy.vip]` has the
VIP tier's own default above, whatever `[policy.default]` says. So an operator
who sets a cost for the default tier alone asks the VIP devices none. With
`backup = no` the node announces that it takes no backup registrations and
refuses a silent hello.

`[peering] static_peers` lists the node's peers, each as an address of 32 hex
digits, with commas between them: the `rfed.link` address of a node of this
standard, or the `rfed.node` address of an old-version node. The node finds
out which it is from the identity behind the address. A node of this
standard is listed by its link address: listed by its `rfed.node` address it
is synced with as an old-version node, and every stamp is lost on the way.
With `from_static_only = yes` only the listed nodes are peers; without it,
every node of this standard whose announce is heard is one too. One answer
to a peer carries up to `channel_transfer_limit_mb`, and all answers of an
hour together `channel_sync_limit_mb` (megabytes of 1,000,000 bytes).

LXMF's own settings stay LXMF's. They go in a section `[propagation]`, each
under the name LXMF's own daemon (`lxmd`) reads it by, and one that is left
out is left to LXMF, but for the store, 500 MB as `lxmd` has it, and the
stamp cost and its flexibility: left out, they are 16 and 8. LXMF 1.3 asks
22.5 with a flexibility of 3; 16 is what LXMF 1.1 asked. So LXMF takes a
stamp worth 8 or more, which is what Android versions up to 0.2.3 and iOS
versions up to 2.02 make. LXMF hands a peer only what that peer takes, so the
8 is what lets their chats go from one RFed node to the next. A device stamps
at 20 or more, which nodes on LXMF's own defaults take too (`RFed.md` section
8):

    [propagation]
    propagation_message_max_accepted_size = 256     # kilobytes
    propagation_sync_max_accepted_size = 10240      # kilobytes
    propagation_stamp_cost_target = 16
    propagation_stamp_cost_flexibility = 8
    peering_cost = 18
    remote_peering_cost_max = 26
    autopeer = yes
    autopeer_maxdepth = 4
    max_peers = 20
    static_peers =
    from_static_only = no
    message_storage_limit = 500                     # megabytes

A name the standard does not have stops the node at its start, and so does a
value that cannot be read. The `static_peers` and `from_static_only` under
`[propagation]` are LXMF's own, for its own sync; the two under `[peering]`
are RFed's.

## The checks

`tests/` holds a scripted device on stock RNS and stock LXMF (`device.py`) and
the checks that drive the running program through every rule of sections 2
to 11 (`run.py`). Each check names the section it proves. Five more
programs stand around the node as strangers would, with nothing of RFed's code
in them: a third Reticulum instance with a stock LXMF client (`outsider.py`),
a stock LXMF propagation node (`peer.py`), a stand-in for a push bridge that
speaks section 6.4 and sends nothing to Apple or Google (`bridge.py`), a stock
Reticulum that the node joins as a program in one run (`shared.py`), and the
stock RNS behaviour the node leans on, tried by itself (`stock.py`). The
stand-in proves every packet, as 6.4 has it, and a check can tell it to
prove none, or none of its next packets, to see what the node then does.
For node peer sync the scripted device's file also holds a scripted peer,
which answers the node's offers as a check sets it, takes or refuses the
Resources it is handed and hands items over itself, and a relay that counts
every byte between two nodes and can let the line go dead; the nodes of a run
are joined to each other. For section 11 one run starts the real old-version
node, the program RFed-rust builds, with its own data folder under the run's
folder and interfaces on 127.0.0.1 alone; where it is not built, that run's
first check fails and the rest of the run is left out.

    python tests/run.py          # every check, about twenty-five minutes
    python tests/run.py --only main small
    python tests/stock.py        # the stock RNS behaviour the node leans on
    python tests/bridges.py      # the two Rust push bridges, about four minutes (see below)
    python tests/measure.py      # not a check: the bytes between two nodes in step, how fast a node takes items in, a hand-over that is checked for long, the largest hand-over and what it costs both nodes in memory, and a large offer
    python tests/across.py       # one run across two computers, about a minute (see the end of this section)

All of them but the last start Reticulum instances that reach only 127.0.0.1,
and stop every one of them when they end. Here they run on a second Mac, the
M5, and never on the Mac the code is written on, the M1. `<host>` is the M5
as ssh reaches it, and `<folder>` the folder there that holds this folder's
copy, RFed-python, beside `.venv` (Python with RNS and LXMF) and RFed-rust:

    rsync -a --delete --exclude runs/ --exclude __pycache__/ --exclude .git/ ./ <host>:<folder>/RFed-python/
    ssh <host> 'cd <folder>/RFed-python && ../.venv/bin/python tests/run.py'

Each run writes a folder under `tests/runs/` with the result (`result.json`),
each node's output and each node's stores.

`python tests/run.py --only tries` is the run for a wake's proof and its three
tries (section 6.3): proved at once, a relay that proves nothing, a relay
that has gone, no path, a proof that is lost, one wake's failure among
others, and a node that stops with a wake unfinished. It takes 105
seconds, and nearly all of that is Reticulum's own times: nothing in it sets
the time of a receipt or a constant of Reticulum's. The cases that only wait
run side by side, each at a stand-in bridge of its own.

`python tests/run.py --only shared` is the one run in which the node has no
Reticulum of its own. A stock Reticulum in a process of the rig holds the
interfaces, with an instance name and two ports of the run's own, and the
node joins it as a program does on a computer where Reticulum already runs.
It checks a wake that is proved at once, a wake whose first proof is lost
(the path is dropped, the network is asked when the wait before try 2 is
over, and the second try is proved), and the first wake after the node
alone is started again.

`python tests/run.py --only backup-ask` is the run of `/backup` (section 7.2),
with five nodes and a stock Reticulum with its transport on (`tests/hub.py`)
that puts one of them two hops away. One node names the nearer of two peers
it has heard, another names the peer it lists although that one is farther,
a peer whose announce says backup false is never named, and each node named
takes the device's silent hello. It takes a few seconds.

`python tests/run.py --only chat` is the run of a chat between two nodes of
this standard with LXMF's settings as the node sets them, 16 less 8 (section
8). A device stamps a chat at 8, as apps before this rule do, at one node for
a device registered at the other; LXMF carries it there by its own sync, and
hands it to no node that sets LXMF's flexibility to LXMF's own 3, which then
asks 13. A chat stamped at 20 it hands to such a node too, and to one with the
cost and flexibility of LXMF 1.3.2's defaults, 22.5 and 3, where the cost is
rounded up to 23 because the setting is a whole number. It takes about six
minutes, nearly all of them LXMF's own rounds of 24 seconds.

`python tests/run.py --only both-forms` is the run of `--unstamped-too`: what
a Reticulum without stamps and a stock Reticulum 1.6.2 take in of the node's
announces. It takes two minutes.

`python tests/run.py --only three-nodes` is the run of the node's three other
options, with three nodes. One node of this standard runs with none of them:
it stamps its announces, and its LXMF makes peering keys in LXMF 1.3's form.
A second runs with `--no-stamp-announces` and `--old-peering-keys`, and lists
the first and the old-version node as its peers. Both set LXMF's
`peering_cost` to 18. The old-version node is the program `RFED_OLD_NODE`
names, with LXMF's settings as this repository's `rust/rfed-nas.config` has
them, and a stock LXMF client of Reticulum 1.5 and LXMF 1.1 joins it, on the
Python `RFED_OLD_PYTHON` names; where either is missing, the run's second
check fails and the rest of it is left out. The rig's own Reticulum stands for the
apps of Reticulum 1.5: it makes no stamp, checks none, and reads an
announce's app_data whole. To it each announce of the second node's
`rfed.link` and `lxmf.propagation` holds exactly one msgpack value, and each
of the first node's holds the stamp's 18 bytes after it. A stock Reticulum
1.6.2 with its checks on, joined to both nodes of this standard, gets a path
to the first node's two addresses and hears them announced, and takes in
none of the second node's announces or answers, which a tap sees pass on
their way to it. A message for a Distro and a chat cross each way between a
device at either node of this standard, and a chat crosses each way between
a device at the second node and the old-version node's client, by LXMF's
peering between the two nodes. The stock Reticulum's LXMF client, on LXMF
1.3.2, sends a chat through the first node with its stamp in LXMF 1.3's
newer form. It reaches the old-version node through the second node, the
old-version node takes it, and its client fetches it; no node holds a peer
off. A second stock client of Reticulum 1.6.2 and LXMF 1.3.2 joins the
old-version node and uses it as its propagation node. A stock Reticulum
1.6.2 drops that node's announces, which carry no stamp, so this client runs
with `--takes-unstamped` (`outsider.py`). Its chat, stamped in the newer
form, is taken there and reaches a device at the second node. The run also starts the node on a Reticulum
or an LXMF that lacks one of the attributes the node sets, and the node
stops. It takes about four and a half minutes on the M1.

`tests/bridges.py` holds the checks of today's two push bridges, the Rust
programs `apns-bridge` and `fcm-bridge` of RFed-rust, which take section 6.4
beside their old forms on that repo's branch `push-new-form`. It puts each
Rust bridge where the stand-in stands, between the Python node and the
scripted devices, and checks the old forms, the new form, both at one bridge
at once, the bridge's database, and the real old-version node's own wake.
Every bridge runs with its setting `write_pushes_to`, so each push is a line
in a file and nothing is sent to Apple or Google. It needs the programs
built on the machine it runs on, in `../push-build/`: the bridges with the
new form under `RFed-rust/target/release/`, and the bridges of `main` under
`unchanged/`. Two of its runs start the real old-version node as well. Where
a program is not built, that run's first check fails and the rest of the run
is left out. `REPORT.md`, section 8, tells what was built
and checked there.

`tests/across.py` is one run of the checks across two computers, and the one
test program given on the M1. It is given from this folder, with `.venv`
beside it:

    ../.venv/bin/python tests/across.py --here <address> --there <host> --there-repo <folder>/RFed-python [--bridge apple|google]

`<address>` is the M1's address in the house network, where the far node
listens; `<host>` and `<folder>` are the M5's, as above.

It starts one node on the computer it is given on (the far node), which
listens on that computer's address in the house network, and runs everything
else on the other computer over ssh (`tests/across_rig.py`): a second node,
the rig with its scripted devices, and one Rust push bridge, as
`tests/bridges.py` starts it. Those three each connect to the far node's
listener, and stay joined to each other on 127.0.0.1. The program copies this
checkout to the other computer first (the rsync above), and does not start
while a rig or a build runs there. The checks are ones the rig has, with the
far node where a near one stands: a device with the far node, node peer sync
each way with one hand-over of 2.97 MB, a wake through the bridge, and the
home node and the backup node waking for one message. Each pass also shows
from the far node's own sockets that it spoke with the other computer alone,
counts the answers of one packet that crossed the link, and says how long
each step took.

Most of a pass is one wait. Both nodes take the bridge's `rfed.push` from the
bridge's own announce, which leaves Apple's bridge 40 seconds after its start
and Google's after 30. They do not ask the network for it as the one node of
`tests/bridges.py` does: with two nodes that hear each other's questions,
stock Reticulum can mislead one of them about the way to the bridge
(`REPORT.md`, point 214).

The far node is the only thing of Reticulum's that runs on the M1. It is
started with `--config` and `--rnsconfig`, both naming folders of the run in
the system's folder for temporary files, and its Reticulum config has no
shared instance, no AutoInterface, no discovery and one interface, the
listener. `tests/across.py` itself imports neither RNS nor LXMF. However the
run ends, it stops the far node, deletes those folders, and looks on both
computers that nothing of the run still runs. If the program is killed
outright (SIGKILL) it can do none of that: `pkill -f rfed-across-` then stops
the far node, and its folder is the one named `rfed-across-...` in the folder
for temporary files. The next run does not start while such a node runs.

`--here`, `--there` and `--there-repo` have no defaults. The environment
variables `RFED_ACROSS_HERE`, `RFED_ACROSS_THERE` and `RFED_ACROSS_THERE_REPO`
can give them instead, and the program names what is missing before it starts
anything. The listener has no network name and no passphrase, because the
Rust bridge cannot join a listener that has them (`REPORT.md`, point 213).
`--access` puts them on, and the run then fails where the bridge is to be
reached.

    ssh <host> 'cd <folder>/RFed-python && ../.venv/bin/python tests/across_rig.py --near'

runs the same checks on one computer, with the far node on 127.0.0.1: the
times to set beside the ones across the link. With `--ask` as well, which
`tests/across.py` takes too, both nodes ask the network for the bridge, the
near node in the second after the far node, and the far node is misled about
the way to the bridge as point 214 tells. Its next wake through the bridge
is then not proved. The run shows the node drop the path, ask afresh when
the wait before try 2 is over, and reach the bridge with the wake's second
try, 18 seconds after the failure.
`REPORT.md`, section 9, tells what ran where, what each step took, and what
is not proven; section 10 tells the proof and the three tries.

### Today's apps beside the two kinds of node (`tests/side_by_side.py`)

A device test on one computer, on 127.0.0.1 only: today's apps join a stock
Reticulum hub with transport on (`tests/hub.py`), the hub joins today's node
(the Rust `rfed`), and the new node joins today's node beside it, with a
scripted device of the new protocol on the new node. `REPORT.md`, section
11, tells what it showed. It needs, on the test computer:

- today's node as built (`RFED_OLD_NODE`, or `--old-node`, names the
  program; production's set is the one to use);
- the iOS app built for the simulator in `$W/dd-ios`, and `seed-interfaces`
  in `$W/ios` (compiled as `tests/apps/SeedInterfaces.swift` says);
- the Android app's debug build in `$W/apps/Retichat-android`.

`W` is the working folder, `~/Offline/side-by-side-ws` by default. Then, in
this order (the apps are never started before they are pointed):

```
tests/apps/ios.sh make; tests/apps/android.sh make    # devices made for the test; the emulator's radios off
../.venv/bin/python -u tests/side_by_side.py serve --old-node <rfed> > $W/logs/rig.log &
tests/apps/ios.sh point <today's node's identity> 47305      # from the rig's first lines
tests/apps/android.sh point <today's node's identity> 47305
tests/apps/ios.sh start; tests/apps/ios.sh drive build; tests/apps/android.sh start
tests/side_by_side.py say join | device | subscribe name=… | post … | send … | distro | wait … | lines …
tests/side_by_side.py say stop; tests/apps/ios.sh remove; tests/apps/android.sh remove
```

`ios.sh drive '<json>'` presses and types in the iOS app
(`tests/apps/simdriver`); `android.sh do distro --es op …` uses the Android
app's own debug receiver (`channel_join`, `channel_post`, `send`, `import`).
A phone in use takes the emulator's place with `tests/apps/phone.sh`:
`before` backs up its app and data, `point` switches its radios off and
points it, `DEVICE=<serial> LOG=<file> android.sh start` runs it over the
USB cable, and `back` puts the package, the data and the radios back as
they were and compares every file. Read the store versions of the two
builds first, as `phone.sh` says.

### The released apps with the three nodes (`tests/apps/rig.sh`)

A run with real devices: apps that have not been updated, with the nodes on
Reticulum 1.6.2 and LXMF 1.3.2. `REPORT.md`, point 308, tells what it
showed. `tests/apps/rig.sh` starts the rig on one Mac as production has it:
Reticulum-rust's `rnsd` as the gateway, then the old-version node
(`OLD_NODE`), today's node with `--unstamped-too --old-peering-keys`,
the new node, and `push_stand_in.py` in a push bridge's place. The stand-in
holds no push keys and pushes nothing; it logs each token and each wake as a
bridge gets it. `stock_device.py` is a device on stock Reticulum and LXMF,
driven through a control port on 127.0.0.1. `lan_relay.py` lets a tablet on
the house network reach the gateway's listener for devices.

```
tests/apps/rig.sh start                                      # the gateway first; `rig.sh status` gives the nodes' addresses
tests/apps/phone.sh before; tests/apps/phone.sh point <today's node's identity> 47330
DEVICE=<serial> LOG=<file> tests/apps/android.sh start
IPAD=<id> tests/apps/ipad.sh before
IPAD=<id> tests/apps/ipad.sh point <the old-version node's identity> <this Mac's address> 47332
IPAD=<id> tests/apps/ipad.sh start
../.venv/bin/python tests/apps/stock_device.py serve --folder <F> --gateway 47330 --propagation-node <the new node's lxmf.propagation>
...
IPAD=<id> tests/apps/ipad.sh stop; IPAD=<id> tests/apps/ipad.sh back; tests/apps/phone.sh back
tests/apps/rig.sh stop
```

`IPAD` is devicectl's identifier for the iPad. `ipad.sh` reaches the app's
two folders only for a build installed by Xcode or devicectl, on an iPad
with no passcode. It puts files back by copying over what is there, never
with devicectl's `--remove-existing-content`, which empties the folder
that holds the destination; a file the app made during the run therefore
stays, and `back` lists it.

Android freezes an app that is in the background with the screen off. A
broadcast to the app's debug receiver thaws it, and the released app then
drops its TCP interface for 5 seconds (point 308). Before a send that
should go direct, send `--es op status`, wait for "transitioned online" in
the app's log, and then send.
