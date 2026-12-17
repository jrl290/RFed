"""Stages 1 to 5 of the RFed node, checked against RFed.md: sections 2 to 11.

    python tests/run.py [--base-port N] [--only RUN ...]

Each check names the section of the standard it proves. The checks drive the
real program (`python -m rfed`) over Reticulum links, as scripted devices and
scripted peers on stock RNS (tests/device.py). Thirty runs, each with a
node or more of its own:

    defaults   no settings file: the defaults of section 10, and LXMF's own.
               No stamp is asked until the operator sets a cost: a node with
               nothing set, with a VIP device listed and nothing else, and
               with a cost for each tier
    main       most of sections 2, 3 and 4, and the lifetimes of section 10:
               the 30 days of a post, and the 180 days its id is remembered
    no-cost    a node that asks no stamp; the default queue and page limits
    small      small limits: the tier's settings and the storage limit; what
               the store dropped to make room is taken from no one again, and
               an item larger than the whole storage that a peer hands over
    closed     a node whose settings take no subscriptions, no relays and no
               backup registrations
    settings   settings files, and a store, the node must not start with
    distros    sections 5 and 8: Distros and the LXMF propagation node, with a
               third Reticulum instance that listens and a stock LXMF client
    limits     the limits of section 10 as they meet Distro messages
    peers      section 8 between nodes: a stock LXMF propagation node beside
               the node, and LXMF's own sync between the two (about 100 s:
               LXMF's own schedule); what that sync brings for a device whose
               registration is silent
    chat       section 8 between two nodes of this standard with LXMF's
               settings as the node sets them, 16 less 8: a chat a device
               stamps at 8 goes from one to the other by LXMF's own sync, and
               LXMF hands it to no node whose flexibility is LXMF's own 3; a
               chat stamped at 20 goes to those too, and to a node with
               the cost (rounded up to 23) and flexibility of LXMF 1.3.2
    three-nodes  the node's three options for Reticulum's network stamps and
               LXMF's peering keys, between two nodes of this standard, one
               that stamps its announces and one that does not
               (--no-stamp-announces, --old-peering-keys), and an old-version
               node, the program RFed-rust builds (RFED_OLD_NODE). What the
               apps of Reticulum 1.5 read in the announces, what a stock
               Reticulum 1.6.2 with its checks on takes in, a message for a
               Distro and a chat each way between a device at either node of
               this standard, and a chat each way between the device at the
               unstamped node and a stock LXMF 1.1 client of the old-version
               node (RFED_OLD_PYTHON)
    both-forms  a node with --unstamped-too: what the apps of Reticulum 1.5
               and a stock Reticulum 1.6.2 with its checks on take in of its
               announces, at its first start and at the next
    wakes      section 6: relays, the table of 6.1 in every state, the wake
               straight to a device and through a stand-in for a push bridge
               (tests/bridge.py), no path, and a relay's year
    bounds     the two bounds at which Distro Sync wakes (section 5.5)
    tries      a wake's proof and its three tries (section 6.3), with
               Reticulum's own times: proved at once, a relay that proves
               nothing, a relay that has gone, no path, a proof that is lost,
               one wake's failure among others, a node that stops with a wake
               unfinished
    shared     the same proof and tries with the node as a program on a shared
               Reticulum instance (tests/shared.py): a wake proved at once,
               a wake whose first proof is lost, and the first wake after the
               node alone is started again
    two-wakes  section 6.1: coalescing, and at most two wakes on their way to a
               device. 30 messages one after another and 30 posts a peer hands
               over at once, each for a device whose wake address proves none,
               and 30 messages for one whose wake address proves all
    backup     section 7: a home node and a backup node. The silent
               registration in every row of the table of 6.1, the hello that
               makes it active with `since`, the hello that makes it silent
               again, the app of 7.3 with its home node going down and coming
               back, and a silent registration's lifetimes
    backup-ask section 7.2: /backup, the backup node a node names. First the
               store: each peer keeps how its last round went, also in a store
               made before that. Two nodes are asked: neither names a peer it
               has had no round with; one names the nearer of two peers whose
               round worked, and one names the peer it lists, though it is
               farther. A peer whose announce says backup false is never
               named, nor one that refuses the node's rounds, nor one whose
               last round failed. A stock Reticulum with its transport on
               (tests/hub.py) makes the second hop
    requests   the node's log of device requests (rfed/requestlog.py), not the
               standard's: the log by itself with a clock of its own, then a
               node at Reticulum's log level 4 where every request has its line
    vip        section 10: the VIP tier beside the default tier, each of the
               six settings, and position 6 of the hello's answer
    sync       section 9 between three nodes in a chain: a listed peer and
               peers found by their announces, items passed on from node to
               node and fanned out, wakes for them, restarts, a peer that has
               stopped, and what is still to offer it when it is back
    step       section 9.1 between two nodes in step, joined through a relay
               that counts every byte between them: one item in one round,
               and four minutes in which nothing passes
    forms      section 9 with one node and scripted peers: who is answered
               and whose Resource is accepted, the forms of the offer and of
               the hand-over, an item offered once, what a node wants, what
               it takes in, what does not pass and the 180 seconds a peer is
               held off for it (waited out), the rounds and their waits,
               forgetting a peer, and the ids a node remembers
    costs      sections 9.1 to 9.3 between three nodes in a triangle that ask
               different costs: each device gets each item once
    allowance  the two limits of section 9.2, the hour's turn (with the
               node's hour made 15 seconds long), and `from_static_only`
    handover   sections 9.1 to 9.3 where a hand-over is large, is slow to
               check, or breaks: a peer that says nothing to one (0.1 MB and
               3 MB); two nodes whose line goes dead in the middle of 2 MB;
               2,000 Distro messages, which the node offered checks for
               longer than Reticulum waits for an answer; and an item that
               does not pass, between two real nodes
    backup-sync  section 7 with node peer sync: what a backup node has of a
               device's channels and Distros
    old        section 11 with scripted stand-ins for old-version nodes, a
               listed address that is neither kind of node's, and the ids an
               old-version node gave after their items are gone
    pieces     parts of sections 9, 10 and 11 that need no network
    real       section 11 with two real old-version nodes (the built `rfed`
               of RFed-rust), each with a data folder of its own under the
               run's folder and interfaces on 127.0.0.1 alone, and a scripted
               peer of this standard beside them. Where that program is not
               built, the run's first check fails and the rest of it is left
               out

Run it on a machine where nothing else uses the ports (the base port and the
five after it). It starts Reticulum instances that reach only 127.0.0.1, and
stops every one of them at its end.

tests/measure.py is not a check: it measures what node peer sync costs. The
bytes between two nodes in step, how fast a node takes in what a peer hands
it, what the largest hand-over costs both nodes in time and in memory, and
what a large offer costs to build and to answer.
"""

import argparse
import base64
import contextlib
import io
import math
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(1, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))      # the node's own package, `rfed`
import LXMF
import RNS
from RNS.vendor import umsgpack

import harness
from device import (HAND_OVER, LOST, MARK, QUIET, Alias, Bridge, Device, Distro, Node, OldDevice, Outsider, Peer, RealOldNode, Rig,
                    ScriptedNode, Session, Tap, announces_in, asked_in, channel, is_integers, lxmf_app_data, message_id, old_record,
                    old_records, post_hash, post_id, pn_stamp, pn_stamp_value, proof_time, proofs_in, record, records, said, sent_to,
                    stamp, stamp_value, synced, took_path, transient_id, unpack, upload, upload_at_lxmf, wake_id, workblock, zeros)
from harness import NETWORK_BOUND, START_BOUND, TestFailure, same

HOUR = 3600
DAY = 24 * HOUR

HELLO = [True, None]            # an active hello
SILENT = [False, None]          # a silent hello: the backup registration (section 7.1)
NOTHING = [True, [], False]     # an empty page

ANY = channel("any channel")
# Every request a device can make of a node (the first table of section 3.3), each with data of the right form.
REQUESTS = {
    "/hello": HELLO,
    "/forget": None,
    "/channel/subscribe": [ANY, False],
    "/channel/unsubscribe": ANY,
    "/channel/publish": [ANY, b"a post", None],
    "/channel/pull": ANY,
    "/distro/register": [bytes(64), bytes(64)],
    "/distro/unregister": ANY,
    "/distro/announce": [b"an announce", False],
    "/distro/pull": None,
    "/distro/sync": b"a marked message and its stamp",
    "/notify/register": [bytes(64), None],
    "/notify/unregister": [ANY, None],
    "/propagation/upload": [0.0, [b"a message"]],
    "/propagation/get": [None, None],
    "/backup": None,
}


def all_are(answers, want):
    return all(same(answer, want) for answer in (answers.values() if isinstance(answers, dict) else answers))


def others(answers, want):
    """The answers that are not `want`, for a failed check's detail."""
    items = answers.items() if isinstance(answers, dict) else enumerate(answers)
    return {key: answer for key, answer in items if not same(answer, want)}


def publish(session, channel, post, need=0, bulk=False):
    """Hand in a post, with a stamp worth at least `need`; with none where the node asks none."""
    return session.ask("/channel/publish", [channel, post, stamp(channel, post, at_least=need) if need > 0 else None], bulk)


def subscribe(device, node, *channels, stay=False):
    """A new link and a hello, then a subscription to each channel. The link is closed unless `stay`."""
    session, _ = device.hello(node)
    for hash in channels:
        session.ask("/channel/subscribe", [hash, False])
    if not stay:
        session.close()
    return session


def register(device, node, *distros, stay=False):
    """A new link and a hello, then a registration under each Distro. The link is closed unless `stay`."""
    session, _ = device.hello(node)
    for distro in distros:
        answer = session.ask("/distro/register", distro.registration(device))
        if not same(answer, [True]):
            raise TestFailure(f"{device.name}: /distro/register under {distro.name} was answered {harness.brief(answer)}")
    if not stay:
        session.close()
    return session


def pretty(address):
    return RNS.prettyhexrep(address)


def logs(node, text, mark=0, bound=NETWORK_BOUND):
    """Whether the node writes a line that holds `text`, from its line `mark` on, within `bound` seconds."""
    try:
        node.wait_log(text, bound, mark)
        return True
    except TestFailure:
        return False


def not_given_live(device, what, under, outcome=None):
    """The line the node writes where section 6.1 decides a wake (Links.queued): what was not given
    live, and with `outcome` what came of it, a wake or the reason for none."""
    return f"Not given live to {pretty(device.address)}: {what} under {pretty(under)}" + (f"; {outcome}" if outcome else "")


def nothing_for(device, what, under):
    """The line the node writes when something arrives for a device whose registration is silent
    (Links.hand, Links.hand_lxmf): it is kept, and neither queued nor sent."""
    return f"Nothing for {pretty(device.address)}, whose registration is silent: {what} under {pretty(under)}"


def hosting(node, device, announce=True, ratchets=False):
    """Give the device an alias that hosts its wake address (section 6.5). With `announce` the address
    is announced, and the node's Reticulum has taken in the path when this returns: the node must
    run at Reticulum's log level 7, where it says so."""
    device.alias = Alias(node.rig, f"{device.name}'s alias").host(announce, ratchets)
    if announce:
        node.learns_path(device.alias.address)
    return device.alias


def relay(session, alias, bridge=None):
    """Register a relay (section 6.2): straight to the wake address, or through `bridge`."""
    answer = session.ask("/notify/register", [alias.key, bridge.address if bridge else None])
    if not same(answer, [True]):
        raise TestFailure(f"{session.device.name}: /notify/register was answered {harness.brief(answer)}")


def wake_of(alias, hash):
    """How the node's log names one wake (rfed/wakes.py): by the wake address and a short form of the
    hash of the item it is for."""
    return f"A wake for {pretty(alias.address)} (item {hash[:4].hex()})"


STORY = (("waits for a path to", "asked"), (" left, ", "try"), (" was proved, ", "proved"), (" was not proved, ", "unproved"),
         ("none of its 3 tries was proved", "not delivered"), ("was not delivered: no path to", "no path"),
         ("is not the rfed.push address", "no bridge"), ("Reticulum could not send it", "not sent"))


def story(node, alias, hash, mark=0, bridge=None, straight=False):
    """What the node wrote of one wake, from its line `mark` on, in order and each line in a word or
    two: "asked" (it waits for a path, and the network was asked), "try 2" (its second packet left),
    "proved 2" (Reticulum has that packet's proof), "unproved 1" (Reticulum reported none), "not
    delivered" (given up after its third try), "no path" (given up: no path came). A wake goes to
    each relay by itself: `bridge` or `straight` take the lines of one relay only."""
    relay = f"the bridge {pretty(bridge.address)}" if bridge else "the wake address" if straight else ""
    told = []
    for line in node.log_lines(wake_of(alias, hash), mark):
        for text, word in STORY:
            if text in line and (relay in line or word == "no bridge"):
                number = re.search(r": try (\d)", line)
                told.append(f"{word} {number.group(1)}" if number and word in ("try", "proved", "unproved") else word)
    return told


def ended(node, alias, hash, mark=0, bound=NETWORK_BOUND, bridge=None, straight=False, relays=1):
    """Wait until the node has done with one wake, proved or given up, at `relays` relays, and
    return its story."""
    about = wake_of(alias, hash)
    look = node._gather(mark, lambda line: about in line and (" was proved, " in line or " was not delivered" in line))
    with node.wrote:
        node.wrote.wait_for(lambda: len(look()) >= relays, bound)
    return story(node, alias, hash, mark, bridge, straight)


def in_turn(node, mark, *texts):
    """Whether the node wrote a line with each of `texts`, from its line `mark` on, the first of each
    in the order given."""
    with node.wrote:
        lines = node.lines[mark:]
    places = [next((at for at, line in enumerate(lines) if said(text)(line)), None) for text in texts]
    return None not in places and places == sorted(places)


def propagation_address(node):
    """The node's lxmf.propagation address: the same identity as its rfed.link."""
    return RNS.Destination.hash(RNS.Identity.recall(node.hash), "lxmf", "propagation")


def lxmf_says(address):
    """What a node's lxmf.propagation announce says, learned as an LXMF client learns it: Reticulum is
    asked for the path, and the node answers with the announce LXMF gave the address."""
    RNS.Transport.request_path(address)
    ends = time.time() + NETWORK_BOUND
    while RNS.Identity.recall_app_data(address) is None and time.time() < ends:
        time.sleep(0.05)
    said = RNS.Identity.recall_app_data(address)
    if said is None:
        raise TestFailure("the node did not answer for its lxmf.propagation address within 5 s")
    return unpack(said)


def the_end(node, c, session=None):
    """What every run ends with: the program stops when told to, and it wrote no error."""
    how = node.stop()
    c.check("node", f"{node.name}: the program stops when it is told to, with exit code 0", how.endswith("terminated (0)"), how)
    if session is not None:
        c.check("node", f"{node.name}: and it closes its devices' links as it stops, so that none waits for a node that is gone",
                session.wait_closed())
    no_error(node, c)


def no_error(node, c):
    wrong = [line.strip() for line in node.lines if "[Error]" in line or "[Critical]" in line or "Traceback" in line]
    c.check("node", f"{node.name}: it wrote no error, and no breach of the 5-second rule", not wrong, wrong[:5])


# ==============================================================================
# defaults: a node with no settings file
# ==============================================================================

def defaults(rig, c, cleanup):
    node = Node(rig, "defaults")
    cleanup(node.stop)
    first = node.start()
    _, address, identity, app_data = rig.heard[first]
    c.equal("2", "a node with no settings announces [\"rfed\", nil, 3, true]: the default name, no cost (no stamp is asked until "
                 "the operator sets a cost), version 3, and backup, which is on by default", unpack(app_data), [b"rfed", None, 3, True])
    c.equal("2", "the address it announces is rfed.link under its identity", address, RNS.Destination.hash(identity, "rfed", "link"))
    heard = rig.wait_other(node.old, 1, NETWORK_BOUND, "the node's announce of its old address")[0]
    c.equal("11", "and the announce of its old address tells nil for the cost too: [name, nil, 2, LXMF's cost, LXMF's limit in kB]",
            unpack(heard[3]), [b"rfed", None, 2, 16, 256])

    X = channel("defaults")
    poster = Device("poster")
    session, _ = poster.hello(node)

    def post(n):
        return f"a post at a node whose settings set its cost or leave it out, number {n}".encode()
    c.equal("4.2", "with no cost set no post needs a stamp: a post with no stamp is accepted, and so is one whose stamp is worth "
                   "exactly 1", [session.ask("/channel/publish", [X, post(1), None]),
                                 session.ask("/channel/publish", [X, post(2), stamp(X, post(2), exactly=1)])], [[True], [True]])
    c.equal("10", "allow_notify_registration is yes by default: a node with no settings takes a relay",
            [session.ask("/notify/register", [Alias(rig, "the poster's alias").key, None]), len(session.ask("/hello", HELLO)[3])], [[True], 1])
    quiet, answer = Device("backup by default").hello(node, active=False)
    c.equal("7.1", "backup is yes by default: a node with no settings takes a backup registration, and answers a device's first "
                   "hello, a silent one, [true, [], [], [], [], 0, nil]", answer, [True, [], [], [], [], 0, None])
    quiet.close()
    told = node.log_lines("Node peer sync:")
    c.check("10", "a node with no settings has 100 MB for one hand-over of node peer sync and 1000 MB for all hand-overs of an "
                  "hour, lists no peer, and takes the nodes it hears for its peers",
            len(told) == 1 and "0 peer(s) listed. One hand-over carries up to 100 MB, all hand-overs of an hour 1000 MB" in told[0], told)
    lxmf_defaults(node, c)
    mine = [entry for entry in rig.heard[first:] if entry[1] == node.hash]
    c.check("2", "the default announce interval is long: one announce of the node's rfed.link was heard in all that time", len(mine) == 1,
            f"{len(mine)} heard")

    # ---- with no cost set, what a peer offers and hands over
    reader = subscribe(Device("reader"), node, X, stay=True)
    peer = ScriptedNode(rig, "a peer of the node with no settings")
    bare, weak = b"a post a peer holds, with no stamp", b"a post a peer holds, its stamp worth exactly 1"
    mark = len(node.lines)
    peer.announce()
    node.wait_log(f"Node {pretty(peer.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    answers = peer.give(peer.link(node), [(X, None, bare, False), (X, stamp(X, weak, exactly=1), weak, False)])
    c.check("9.2", "with no cost set a post is wanted from a peer whatever it is worth: a peer offers two posts of a channel a device "
                   "subscribes to here, one worth 0 and one worth 1, and the node asks for both",
            same(answers[0], [True, [post_id(X, bare), post_id(X, weak)]]), harness.brief(answers[0]))
    pushed = reader.wait_pushes(2)
    c.check("9.3", "and a post with no stamp is taken from a peer: both are handed over as one Resource, which Reticulum reports "
                   "complete, and both are pushed to the device",
            answers[1] == "complete"
            and same(sorted(pushed), sorted([["/channel/delivery", [X, bare]], ["/channel/delivery", [X, weak]]])), [answers[1], pushed])
    reader.close()
    session.close()

    # ---- the same node, started again with a VIP device listed and nothing else set
    how = node.stop()
    vip = Device("a VIP device")
    node.write_settings(f"[vip]\nsubscribers = {vip.address.hex()}\n")
    first = node.start()
    v, vip_hello = vip.hello(node)
    session, plain_hello = poster.hello(node)
    c.equal("3.2", "with a VIP device listed and no cost set: the node announces no cost, position 6 of the VIP device's hello is 0, "
                   "not nil, and it is nil for a device of the default tier. Neither device's post needs a stamp",
            [how.endswith("terminated (0)"), unpack(rig.heard[first][3]), vip_hello[6], plain_hello[6],
             v.ask("/channel/publish", [X, post(3), None]), session.ask("/channel/publish", [X, post(4), None])],
            [True, [b"rfed", None, 3, True], 0, None, [True], [True]])
    v.close()
    session.close()

    # ---- and again, with a cost set for each tier and the flexibilities left out
    how = node.stop()
    node.write_settings(f"[policy.default]\nstamp_cost = 16\n\n[policy.vip]\nstamp_cost = 8\n\n[vip]\nsubscribers = {vip.address.hex()}\n")
    first = node.start()
    v, vip_hello = vip.hello(node)
    session, plain_hello = poster.hello(node)
    c.equal("10", "an operator sets the two costs, 16 for the default tier and 8 for the VIP tier: the node announces 16, and "
                  "position 6 tells the VIP device 8",
            [how.endswith("terminated (0)"), unpack(rig.heard[first][3]), vip_hello[6], plain_hello[6]], [True, [b"rfed", 16, 3, True], 8, None])
    c.equal("4.2", "default tier, cost 16, its flexibility left at the default of 3: a stamp worth exactly 13 is accepted",
            session.ask("/channel/publish", [X, post(5), stamp(X, post(5), exactly=13)]), [True])
    c.equal("4.2", "default tier: a stamp worth exactly 12 is refused [false, \"stamp_invalid\"]",
            session.ask("/channel/publish", [X, post(6), stamp(X, post(6), exactly=12)]), [False, "stamp_invalid"])
    c.equal("4.2", "default tier: a missing stamp is refused [false, \"stamp_invalid\"]",
            session.ask("/channel/publish", [X, post(7), None]), [False, "stamp_invalid"])
    c.equal("10", "VIP tier, cost 8, its flexibility left at the default of 2: the VIP device's post is accepted with a stamp worth "
                  "exactly 6, and refused with one worth exactly 5 or with none",
            [v.ask("/channel/publish", [X, post(8), stamp(X, post(8), exactly=6)]),
             v.ask("/channel/publish", [X, post(9), stamp(X, post(9), exactly=5)]), v.ask("/channel/publish", [X, post(10), None])],
            [[True], [False, "stamp_invalid"], [False, "stamp_invalid"]])
    v.close()
    session.close()

    # ---- and once more, with a cost that is not above its flexibility
    how = node.stop()
    node.write_settings("[policy.default]\nstamp_cost = 2\n")
    first = node.start()
    session, _ = poster.hello(node)
    c.equal("10", "a cost at or below its flexibility is announced and asks nothing (valid when value >= cost - flexibility): with "
                  "stamp_cost = 2 and the flexibility left at the default of 3 the node announces 2, and a post with no stamp is "
                  "accepted",
            [how.endswith("terminated (0)"), unpack(rig.heard[first][3]), session.ask("/channel/publish", [X, post(11), None])],
            [True, [b"rfed", 2, 3, True], [True]])
    the_end(node, c, session)


def lxmf_defaults(node, c):
    """A node with no settings: LXMF's own defaults, but for the flexibility, which the node sets (sections 8 and 10)."""
    said = lxmf_says(propagation_address(node))
    c.check("8", "with no settings LXMF's cost stands and the node sets LXMF's flexibility to 8: the node's lxmf.propagation "
                 "announce asks a stamp cost of 16 with a flexibility of 8, and takes 256 kB a message",
            said[3] == 256 and same(said[5][:2], [16, 8]), said)
    home = Distro(node.rig, "defaults")
    one, two = Device("member"), Device("second member")
    session = register(one, node, home, stay=True)
    other = register(two, node, home, stay=True)

    message = one.message_to(RNS.Identity(), "at the stamp a device of this standard makes")
    c.equal("8", "LXMF's cost 16 less the node's flexibility 8: an upload with a stamp worth exactly 8, the stamp a device of "
                 "this standard makes, is accepted",
            session.ask("/propagation/upload", upload(message, pn_stamp(message, exactly=8))), [True])
    message = one.message_to(RNS.Identity(), "one short of it")
    c.equal("8", "and one with a stamp worth exactly 7 is refused [false, \"stamp_invalid\"]",
            session.ask("/propagation/upload", upload(message, pn_stamp(message, exactly=7))), [False, "stamp_invalid"])

    # LXMF's limit for one message: 256 kB, counted as LXMF stores a message, with its stamp.
    def of_size(size):
        return home.address + os.urandom(size - 32 - 16)
    fits, over = of_size(256_000), of_size(256_001)
    c.equal("5.5", "a Distro Sync message may be as large as the node's LXMF limit: 256,000 bytes with its stamp is accepted",
            session.ask("/distro/sync", synced(fits, pn_stamp(MARK + fits, at_least=13)), bulk=True), [True])
    c.equal("5.5", "and reaches the Distro's other device whole", other.wait_pushes(1, bulk=True), [["/lxmf/delivery", fits]])
    c.equal("5.5", "one of 256,001 bytes is refused [false, \"too_large\"]",
            session.ask("/distro/sync", synced(over, bytes(32)), bulk=True), [False, "too_large"])
    fits, over = RNS.Identity().hash + os.urandom(256_000 - 32 - 16), RNS.Identity().hash + os.urandom(256_001 - 32 - 16)
    c.equal("8", "/propagation/upload has the same limit: a message of 256,000 bytes with its stamp is accepted",
            session.ask("/propagation/upload", upload(fits, pn_stamp(fits, at_least=13)), bulk=True), [True])
    c.equal("8", "and one of 256,001 bytes is refused [false, \"too_large\"]",
            session.ask("/propagation/upload", upload(over, bytes(32)), bulk=True), [False, "too_large"])
    session.close()
    other.close()
    heard = node.rig.wait_other(propagation_address(node), 1, 30.0, "LXMF's own announce of lxmf.propagation")
    c.check("8", "LXMF announces lxmf.propagation itself, 20 seconds after the node turned its propagation node on",
            17.0 <= heard[0][0] - node.up_at <= 23.0, f"{heard[0][0] - node.up_at:.1f} s after the node was up")


# ==============================================================================
# main: sections 2, 3 and 4, and the lifetimes of section 10
# ==============================================================================

MAIN = """
[node]
name = Näätä ✓
announce_interval_minutes = 0.05
backup = yes

[storage]
channel_transfer_limit_mb = 100
channel_sync_limit_mb = 1000

[policy.default]
stamp_cost = 6
stamp_flexibility = 2

[peering]
from_static_only = no

[vip]
subscribers =
"""


def main_run(rig, c, cleanup):
    node = Node(rig, "main", MAIN)
    cleanup(node.stop)
    first = node.start()
    need = 4                # cost 6 less flexibility 2
    later = {"stored": [], "confirmed": [], "unregistered": [], "registered": []}   # looked at in the store, once the node is stopped

    the_announce(rig, node, c, first)
    the_link(node, c)
    the_hello(node, c, need)
    the_requests(node, c)
    channels(node, c, need, later)
    stamps(node, c, need, later)
    sizes(node, c, need)
    live_delivery(node, c, need)
    pulling(node, c, need)
    forget(node, c, need, later)
    lifetimes(rig, node, c, need, later)


def the_announce(rig, node, c, first):
    at, address, identity, app_data = rig.heard[first]
    c.equal("2", "the node announces rfed.link, under its identity, at its start", address, RNS.Destination.hash(identity, "rfed", "link"))
    c.equal("2", "the app_data is [bin name in UTF-8, uint cost, uint version = 3, bool backup]",
            unpack(app_data), ["Näätä ✓".encode("utf-8"), 6, 3, True])
    again_at, again, _, again_data = rig.wait_announce(first + 1, NETWORK_BOUND, "the node's second announce")
    c.check("2", "it announces again at its announce interval (set to 3 seconds here), the same address and app_data",
            again == address and again_data == app_data and 2.5 <= again_at - at <= 4.0, f"{again_at - at:.2f} s after the first")
    told = node.log_lines("Node peer sync:")
    c.check("10", "the settings of node peer sync are read: the node says at its start that no peer is listed, and its two limits",
            len(told) == 1 and "0 peer(s) listed. One hand-over carries up to 100 MB, all hand-overs of an hour 1000 MB" in told[0], told)


def the_link(node, c):
    # ---- rule 2
    session = Device("stranger").link(node, identify=False)
    answers = {path: session.ask(path, data) for path, data in REQUESTS.items()}
    c.check("3.1", f"rule 2: on a link whose caller is not known, each of the {len(REQUESTS)} device requests of section 3.3 "
                   "is answered [false, \"no_identity\"]", all_are(answers, [False, "no_identity"]), others(answers, [False, "no_identity"]))
    c.check("3.1", "rule 2: at once", session.slowest < 1.0, f"the slowest answer took {session.slowest:.3f} s")
    session.close()

    known = Device("known")
    one, _ = known.hello(node)
    two = known.link(node, identify=False)
    c.equal("3.1", "every new link starts with no caller: a second link of a device that has identified on its first is answered no_identity",
            two.ask("/channel/pull", ANY), [False, "no_identity"])
    c.equal("3.1", "and the first link is served as before", one.ask("/channel/pull", ANY), NOTHING)
    two.close()
    one.close()

    # ---- rule 5
    session = Device("newcomer").link(node)
    answers = {path: session.ask(path, data) for path, data in REQUESTS.items() if path not in ("/hello", "/forget")}
    c.check("3.1", f"rule 5: before its hello a device is refused each of the other {len(answers)} requests with [false, \"no_hello\"]",
            all_are(answers, [False, "no_hello"]), others(answers, [False, "no_hello"]))
    answers = {path: session.ask(path, None) for path in REQUESTS if path not in ("/hello", "/forget")}
    c.check("3.1", "rule 5: whatever their data", all_are(answers, [False, "no_hello"]), others(answers, [False, "no_hello"]))
    c.equal("3.1", "rule 5: a hello that is refused opens nothing",
            [session.ask("/hello", [True]), session.ask("/channel/pull", ANY)], [[False, "invalid"], [False, "no_hello"]])
    c.equal("3.6", "a device may send /forget in place of its hello: it is answered [true]", session.ask("/forget"), [True])
    c.equal("3.1", "rule 5: and /forget is no hello: the next request is refused no_hello", session.ask("/channel/pull", ANY), [False, "no_hello"])
    c.equal("3.1", "rule 5: once its hello is answered true, the device is served",
            [session.ask("/hello", HELLO)[0], session.ask("/channel/pull", ANY)], [True, NOTHING])
    session.close()

    # ---- rules 1 and 4
    answers = []
    for n in range(20):
        session = Session(Device(f"quick {n}"), node)     # the identify, and the hello right behind it
        answers.append(session.ask("/hello", HELLO))
        session.close()
    c.check("3.1", "rules 1 and 4: a hello sent right behind the identify finds the caller known, on 20 links out of 20",
            all_are(answers, [True, [], [], [], [], 0, None]), others(answers, [True, [], [], [], [], 0, None]))
    c.note("3.1", "rule 4, between two requests", "not checked: stock RNS hands each request to a thread of its own; see REPORT.md")

    # ---- what proves the caller
    X = channel("the caller")
    owner, other = Device("owner"), Device("other")
    session, _ = owner.hello(node)
    session.ask("/channel/subscribe", [X, True])
    session.close()
    session, again = owner.hello(node)
    _, seen = other.hello(node)
    c.check("3.1", "the caller is the identity that identified: its subscription is found again on a new link of the same identity, "
                   "and a link of another identity sees none of it", same(again[1], [[X, True]]) and same(seen[1], []), [again, seen])


def the_hello(node, c, need):
    device = Device("hello")
    session = device.link(node)
    forms = [None, True, [], [True], [True, None, None], [1, None], ["yes", None], [None, None], [True, -1], [True, 1.5],
             [True, "0"], [True, True], {"active": True}, b"\x01", "hello", 0]
    answers = [session.ask("/hello", data) for data in forms]
    c.check("3.2", f"a hello that is not [bool active, uint since or nil] is refused [false, \"invalid\"] ({len(forms)} forms)",
            all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))
    c.equal("3.2", "a device's first hello is answered [true, [], [], [], [], 0, nil]", session.ask("/hello", HELLO), [True, [], [], [], [], 0, None])
    c.equal("3.2", "step 4: `since` is ignored at a hello that activates no backup registration",
            [session.ask("/hello", [True, 0]), session.ask("/hello", [True, 86400])], [[True, [], [], [], [], 0, None]] * 2)

    A, B = channel("hello/a"), channel("hello/b")
    session.ask("/channel/subscribe", [A, False])
    session.ask("/channel/subscribe", [B, True])
    c.equal("3.2", "list 1 names the device's channels here, each with its wake flag",
            sorted(session.ask("/hello", HELLO)[1]), sorted([[A, False], [B, True]]))
    c.equal("4.1", "subscribing to a channel again changes its wake flag",
            [session.ask("/channel/subscribe", [A, True]), sorted(session.ask("/hello", HELLO)[1])], [[True], sorted([[A, True], [B, True]])])
    c.check("3.2", "a second hello on the same link leaves the link as it is", not session.closed.is_set())

    # ---- step 2
    newer, _ = device.hello(node)
    c.check("3.2", "step 2: an earlier link of the same device is closed", session.wait_closed())
    poster, _ = Device("hello poster").hello(node)
    publish(poster, A, b"to the newer link", need)
    c.equal("3.2", "step 2: the new link is the device's link: a live delivery goes to it",
            newer.wait_pushes(1), [["/channel/delivery", [A, b"to the newer link"]]])
    c.check("3.2", "step 2: and none to the earlier one", same(session.pushes, []))
    newer.answer = None
    publish(poster, A, b"unanswered on the earlier link", need)
    newer.wait_pushes(2)
    newest, answer = device.hello(node)
    c.check("3.2", "step 2: a push still unanswered on the earlier link was not delivered: the new hello lists the post as waiting",
            same(answer[4], [[A, 1]]) and newer.wait_closed(), answer[4])
    c.equal("3.2", "step 2: and the device pulls it on the new link", newest.pull(A), ([True, [b"unanswered on the earlier link"], False], True))

    # ---- step 5, and list 4
    away = Device("away")
    subscribe(away, node, A, B)
    for post in (b"one", b"two"):
        publish(poster, A, post, need)
    publish(poster, B, b"three", need)
    session, answer = away.hello(node)
    c.equal("3.2", "list 4 names what waits: each channel, and how many items are queued for the device",
            sorted(answer[4]), sorted([[A, 2], [B, 1]]))
    c.check("3.2", "step 5: the hello starts no delivery", session.quiet(0))
    c.equal("3.2", "step 5: the device pulls what the answer lists",
            [session.pull(A), session.pull(B)], [([True, [b"one", b"two"], False], True), ([True, [b"three"], False], True)])


def the_requests(node, c):
    session, _ = Device("forms").hello(node)
    X = channel("forms")
    forms = {
        "/channel/subscribe": [None, X, [X], [X, 1], [X, None], [b"short", True], [X + b"\x00", True], [X.hex(), True], [X, True, True]],
        "/channel/unsubscribe": [None, b"short", [X], X.hex(), X + b"\x00", 1],
        "/channel/publish": [None, X, [X, b"post"], [X, b"post", None, None], [b"short", b"post", None], [X, "text", None],
                             [X, None, None], [X, b"post", b"a short stamp"], [X, b"post", bytes(33)], [X, b"post", "s" * 32], [X, b"post", 5]],
        "/channel/pull": [None, b"short", [X], X.hex(), X + b"\x00"],
        "/forget": [X, [], False, 0],
        "/backup": [X, [], False, 0, True],
    }
    for path, wrong in forms.items():
        answers = [session.ask(path, data) for data in wrong]
        c.check("3.3", f"{path}: data that is not what the standard describes is refused [false, \"invalid\"] ({len(wrong)} forms)",
                all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))
    c.equal("3.3", "none of them was acted on: the device has nothing registered", session.ask("/hello", HELLO), [True, [], [], [], [], 0, None])


def channels(node, c, need, later):
    X, Y = channel("fanout/x"), channel("fanout/y")
    alice, bob, carol, dave, erin = [Device(name) for name in ("alice", "bob", "carol", "dave", "erin")]
    a, b, cs, d, e = [device.hello(node)[0] for device in (alice, bob, carol, dave, erin)]
    answers = [session.ask("/channel/subscribe", [X, False]) for session in (a, b, cs)] + [e.ask("/channel/subscribe", [Y, False])]
    c.check("4.1", "/channel/subscribe [channel, wake] is answered [true]", all_are(answers, [True]), answers)
    cs.close()          # carol holds no link from here on

    first = b"the first post"
    first_stamp = stamp(X, first, at_least=need)
    c.equal("4.2", "a post with a stamp worth enough is answered [true]", a.ask("/channel/publish", [X, first, first_stamp]), [True])
    c.equal("4.3", "a subscriber that holds its link is pushed the post: /channel/delivery [channel, post]",
            b.wait_pushes(1), [["/channel/delivery", [X, first]]])
    c.equal("4.3", "the poster's own device included", a.wait_pushes(1), [["/channel/delivery", [X, first]]])
    c.check("4.3", "a device that is not subscribed to the channel is sent nothing", d.quiet(0) and e.quiet(0, 0))

    second = b"the second post"
    c.equal("4.2", "the caller need not be subscribed: its post is answered [true]", publish(d, X, second, need), [True])
    c.check("4.2", "and reaches the channel's subscribers, and not the poster",
            same(b.wait_pushes(2)[1], ["/channel/delivery", [X, second]]) and same(a.wait_pushes(2)[1], ["/channel/delivery", [X, second]])
            and d.quiet(0))

    c.equal("4.2", "a post the node already holds is answered [true]", d.ask("/channel/publish", [X, first, stamp(X, first, at_least=need)]), [True])
    c.check("4.2", "and is not fanned out again", b.quiet(2) and a.quiet(2, 0))
    c.equal("4.2", "the same bytes under another channel are another post", publish(a, Y, first, need), [True])
    c.equal("4.2", "which is fanned out there", e.wait_pushes(1), [["/channel/delivery", [Y, first]]])
    later["stored"] += [(X, first, first_stamp)]

    cs, answer = carol.hello(node)
    c.equal("4.3", "for a subscriber that holds no link, each post is queued under the channel", answer[4], [[X, 2]])
    page, as_resource = cs.pull(X)
    c.equal("4.4", "/channel/pull answers the caller's queued posts of the channel, oldest first: [true, [post, ...], more]",
            page, [True, [first, second], False])
    c.check("3.5", "a page that holds anything arrives as a Reticulum Resource, whatever its size", as_resource)
    c.equal("3.5", "its items leave the queue when the Resource is proven: the next pull is empty. An empty page is an ordinary answer",
            cs.pull(X), (NOTHING, False))
    c.equal("3.5", "and the next hello lists nothing waiting", cs.ask("/hello", HELLO)[4], [])

    c.equal("4.1", "/channel/unsubscribe is answered [true]", b.ask("/channel/unsubscribe", X), [True])
    third = b"the third post"
    publish(a, X, third, need)
    c.check("4.1", "a device that has unsubscribed is sent no more of the channel's posts; the others are",
            same(a.wait_pushes(3)[2], ["/channel/delivery", [X, third]]) and same(cs.wait_pushes(1), [["/channel/delivery", [X, third]]])
            and b.quiet(2))
    c.equal("4.1", "/channel/unsubscribe is answered [true] also when there was nothing to end",
            [b.ask("/channel/unsubscribe", X), b.ask("/channel/unsubscribe", channel("never subscribed"))], [[True], [True]])
    c.equal("4.1", "the hello's list 1 no longer names the channel", b.ask("/hello", HELLO)[1], [])
    c.equal("3.4", "a push answered [true] was delivered: nothing is queued for the device", [a.ask("/hello", HELLO)[4], b.ask("/hello", HELLO)[4]], [[], []])
    later["confirmed"] += [alice, bob]
    later["registered"] += [alice]


def stamps(node, c, need, later):
    X = channel("stamps")
    session, _ = Device("stamper").hello(node)

    def post(n):
        return f"stamped post {n}".encode()
    exact = stamp(X, post(1), exactly=4)
    c.equal("4.2", "cost 6, flexibility 2: a stamp worth exactly 4 is accepted", session.ask("/channel/publish", [X, post(1), exact]), [True])
    c.equal("4.2", "a stamp worth exactly 3 is refused [false, \"stamp_invalid\"]",
            session.ask("/channel/publish", [X, post(2), stamp(X, post(2), exactly=3)]), [False, "stamp_invalid"])
    c.equal("4.2", "a missing stamp is refused [false, \"stamp_invalid\"]", session.ask("/channel/publish", [X, post(3), None]), [False, "stamp_invalid"])
    elsewhere = channel("stamps/elsewhere")
    wrong = stamp(elsewhere, post(4), at_least=need)
    while stamp_value(X, post(4), wrong) >= need:
        wrong = stamp(elsewhere, post(4), at_least=need)
    c.equal("4.2", "the stamp is of the channel and the post together: one made for the same post under another channel is refused",
            session.ask("/channel/publish", [X, post(4), wrong]), [False, "stamp_invalid"])
    heavy = stamp(X, post(5), at_least=12)
    c.equal("4.2", "a stamp worth more than the node asks is accepted", session.ask("/channel/publish", [X, post(5), heavy]), [True])
    later["stored"] += [(X, post(1), exact), (X, post(5), heavy)]


def sizes(node, c, need):
    X = channel("sizes")
    poster, _ = Device("large poster").hello(node)
    there = subscribe(Device("large, there"), node, X, stay=True)
    away = Device("large, away")
    subscribe(away, node, X)

    largest = os.urandom(1_000_000)
    c.equal("4.2", "a post of 1,000,000 bytes is accepted", publish(poster, X, largest, need, bulk=True), [True])
    c.equal("4.3", "it reaches a subscriber that holds its link, whole", there.wait_pushes(1, bulk=True), [["/channel/delivery", [X, largest]]])
    session, _ = away.hello(node)
    c.equal("3.5", "and one that held none pulls it whole, in a page of its own", session.drain(X, bulk=True), [[[largest], False, True]])
    c.equal("4.2", "a post of 1,000,001 bytes is refused [false, \"too_large\"]", publish(poster, X, largest + b"!", need, bulk=True), [False, "too_large"])
    there.close()
    session.close()

    # A page holds 1,048,511 bytes: each post counts with the 5 bytes msgpack puts before a bin of its size.
    Z = channel("sizes/page")
    reader = Device("page reader")
    subscribe(reader, node, Z)
    fits = [os.urandom(524_250), os.urandom(524_251)]           # 524,255 + 524,256 = 1,048,511
    for post in fits:
        publish(poster, Z, post, need, bulk=True)
    session, _ = reader.hello(node)
    c.equal("3.5", "two posts that take 1,048,511 bytes together travel in one page", session.drain(Z, bulk=True), [[fits, False, True]])
    session.close()
    over = [os.urandom(524_251), os.urandom(524_251)]           # one byte more
    for post in over:
        publish(poster, Z, post, need, bulk=True)
    session, _ = reader.hello(node)
    c.equal("3.5", "two that take 1,048,512 bytes travel in two pages, and `more` says that something is left",
            session.drain(Z, bulk=True), [[over[:1], True, True], [over[1:], False, True]])
    session.close()


def live_delivery(node, c, need):
    X = channel("live")
    poster, _ = Device("live poster").hello(node)

    # ---- the device answers [false, ...]
    busy = Device("busy")
    session = subscribe(busy, node, X, stay=True)
    session.answer = [False, "busy"]
    mark = len(node.lines)
    publish(poster, X, b"refused by the device", need)
    session.wait_pushes(1)
    node.wait_log(f"A push to {pretty(busy.address)} was not confirmed (the device answered", NETWORK_BOUND, mark)
    c.equal("3.4", "a push the device answers [false, ...] was not delivered: the post is queued for the device",
            session.ask("/hello", HELLO)[4], [[X, 1]])
    c.check("3.4", "the push is not sent a second time on the link", session.quiet(1))
    c.equal("3.4", "the device pulls it instead", session.pull(X), ([True, [b"refused by the device"], False], True))
    session.answer = [1]
    mark = len(node.lines)
    publish(poster, X, b"answered [1]", need)
    session.wait_pushes(2)
    node.wait_log(f"A push to {pretty(busy.address)} was not confirmed (the device answered [1]", NETWORK_BOUND, mark)
    c.equal("3.4", "[true] alone is the proof: a push answered [1] was not delivered either", session.ask("/hello", HELLO)[4], [[X, 1]])
    session.ask("/channel/unsubscribe", X)
    session.close()

    # ---- the device does not answer
    mute = Device("mute")
    session = subscribe(mute, node, X, stay=True)
    session.answer = None
    mark = len(node.lines)
    publish(poster, X, b"never answered", need)
    session.wait_pushes(1)
    pushed = time.time()
    c.equal("3.4", "while a push waits for its answer the post is not queued", session.ask("/hello", HELLO)[4], [])
    node.wait_log(f"A push to {pretty(mute.address)} was not confirmed (no answer within", 20.0, mark)
    waited = time.time() - pushed
    c.check("3.4", "no answer within Reticulum's own request timeout (11.25 s and six round trips): the post is queued then",
            11.0 <= waited <= 14.0 and same(session.ask("/hello", HELLO)[4], [[X, 1]]), f"{waited:.1f} s after the push")
    c.check("3.4", "the push was sent once", len(session.pushes) == 1, session.pushes)
    session.ask("/channel/unsubscribe", X)
    session.close()

    # ---- the link closes first
    leaver = Device("leaver")
    session = subscribe(leaver, node, X, stay=True)
    session.answer = None
    mark = len(node.lines)
    publish(poster, X, b"the link closed first", need)
    session.wait_pushes(1)
    session.close()
    node.wait_log(f"A push to {pretty(leaver.address)} was not confirmed (its link is gone)", NETWORK_BOUND, mark)
    session, answer = leaver.hello(node)
    c.equal("3.4", "the link closing before the answer: the post is queued", answer[4], [[X, 1]])
    session.ask("/channel/unsubscribe", X)
    session.close()

    # ---- a device holds its link from its hello
    idler = Device("idler")
    subscribe(idler, node, X)
    session = idler.link(node)          # identified, and no hello yet
    publish(poster, X, b"no hello on this link", need)
    c.check("3.4", "a device holds its link from its hello: a link that has only identified is pushed nothing", session.quiet(0))
    c.equal("3.4", "the post is queued instead", session.ask("/hello", HELLO)[4], [[X, 1]])
    session.close()


def pulling(node, c, need):
    X = channel("pulling")
    poster, _ = Device("pull poster").hello(node)
    reader = Device("reader")
    subscribe(reader, node, X)
    posts = [f"queued post {n:02}".encode() for n in range(27)]
    for post in posts:
        publish(poster, X, post, need)
    session, answer = reader.hello(node)
    c.equal("3.2", "list 4 counts what waits: 27 posts", answer[4], [[X, 27]])
    c.equal("3.5", "pulled oldest first, in pages of at most 25 items, each a Resource; `more` is true while something is left",
            session.drain(X), [[posts[:25], True, True], [posts[25:], False, True]])
    c.equal("3.5", "after the last page the pull is empty, an ordinary answer", session.pull(X), (NOTHING, False))
    session.close()

    # ---- a page that is not proven
    unproven = [f"unproven {n}".encode() for n in range(3)]
    for post in unproven:
        publish(poster, X, post, need)
    session, _ = reader.hello(node)
    page = session.send("/channel/pull", X, on_resource=session.close)     # the device drops the link as the page begins to arrive
    c.check("3.5", "(a page began to arrive as a Resource, and the device closed the link before it was whole)",
            session.wait_closed() and page.as_resource and not page.done.is_set())
    publish(poster, X, b"posted after the unproven page", need)
    session, answer = reader.hello(node)
    c.equal("3.5", "a page whose Resource is not proven stays queued", answer[4], [[X, 4]])
    c.equal("3.5", "at the front: the next pull begins with the same items",
            session.drain(X), [[unproven + [b"posted after the unproven page"], False, True]])
    session.close()

    # ---- two pulls at once
    both = [f"pulled twice at once {n:02}".encode() for n in range(27)]
    for post in both:
        publish(poster, X, post, need)
    session, _ = reader.hello(node)
    pulls = [session.send("/channel/pull", X), session.send("/channel/pull", X)]
    pages = [pull.wait() for pull in pulls]
    c.check("3.5", "two pulls sent back to back hand each item over once: one takes a page of 25, the other the 2 that are left "
                   "(how this build reads a pull that comes while a page is still unproven)",
            all(type(page) is list and len(page) == 3 for page in pages) and sorted(len(page[1]) for page in pages) == [2, 25]
            and sorted(pages[0][1] + pages[1][1]) == both and sorted(page[2] for page in pages) == [False, True], pages)
    session.close()

    # ---- ending a subscription
    leaver = Device("unsubscriber")
    subscribe(leaver, node, X)
    kept = [b"queued before the unsubscribe", b"and one more"]
    for post in kept:
        publish(poster, X, post, need)
    session, answer = leaver.hello(node)
    session.ask("/channel/unsubscribe", X)
    c.equal("3.5", "ending a subscription deletes nothing that is queued", [answer[4], session.ask("/hello", HELLO)[4]], [[[X, 2]], [[X, 2]]])
    c.equal("4.4", "the caller need not be subscribed any longer: the pull hands it over", session.pull(X), ([True, kept, False], True))
    session.close()


def forget(node, c, need, later):
    X, Y = channel("forget/x"), channel("forget/y")
    poster, _ = Device("forget poster").hello(node)
    device = Device("forgetful")
    subscribe(device, node, X, Y)
    publish(poster, X, b"queued before the forget", need)
    session, answer = device.hello(node)
    c.equal("3.6", "(before: two subscriptions, and one post waiting)", [sorted(answer[1]), answer[4]], [sorted([[X, False], [Y, False]]), [[X, 1]]])
    c.equal("3.6", "/forget (data nil) is answered [true]", session.ask("/forget"), [True])
    answer = session.ask("/hello", HELLO)
    c.equal("3.6", "it ends everything the caller has registered", answer[1], [])
    c.equal("3.6", "nothing that waits for the device is deleted", answer[4], [[X, 1]])
    publish(poster, X, b"posted after the forget", need)
    c.check("3.6", "from then on the node pushes the device nothing new, and queues nothing new for it",
            session.quiet(0) and same(session.ask("/hello", HELLO)[4], [[X, 1]]))
    c.equal("3.6", "what was queued can still be pulled", session.pull(X), ([True, [b"queued before the forget"], False], True))
    c.equal("3.6", "/forget is answered [true] also when nothing was registered", session.ask("/forget"), [True])
    session.close()

    leaving = Device("leaving")
    subscribe(leaving, node, X)
    session = leaving.link(node)
    c.equal("3.6", "sent in place of the hello, it is answered [true]", session.ask("/forget"), [True])
    session.close()
    session, answer = leaving.hello(node)
    c.equal("3.6", "and has ended what the device had registered", answer[1], [])
    session.close()
    later["unregistered"] += [device, leaving]


def lifetimes(rig, node, c, need, later):
    Q, S, P, L = channel("life/queue"), channel("life/subscriptions"), channel("life/post"), channel("life/live")
    poster, ed, gus, hal, ian, sid = [Device(name) for name in ("life poster", "ed", "gus", "hal", "ian", "sid")]
    session, _ = poster.hello(node)
    for device, hash in ((ed, Q), (gus, S), (hal, S), (ian, P)):
        subscribe(device, node, hash)
    queued = [b"waits for ed", b"and so does this"]
    for post in queued:
        publish(session, Q, post, need)
    held = b"held for thirty days"
    held_stamp = stamp(P, held, at_least=need)
    session.ask("/channel/publish", [P, held, held_stamp])
    flying = subscribe(sid, node, L, stay=True)
    flying.answer = None
    publish(session, L, b"in flight when the node stopped", need)
    flying.wait_pushes(1)
    address = node.hash
    later["registered"] += [ed, gus, hal, ian, sid]

    # ---- the node is killed, with that push in flight. What it kept:
    no_error(node, c)
    node.kill()
    rows = {(hash, post): node.rows("SELECT hash, body, stamp FROM items WHERE id = ?", (RNS.Identity.full_hash(hash + post)[:16],))
            for hash, post, _ in later["stored"]}
    c.check("4.2", "an accepted post is stored with its stamp as it was given, under the post's id: the first 16 bytes of "
                   f"SHA-256(channel | post) ({len(rows)} posts looked up in the stopped node's store)",
            all(same(rows[(hash, post)], [(hash, post, given)]) for hash, post, given in later["stored"]))
    c.equal("3.4", "a device that answered its pushes [true] has nothing left in the queue",
            node.rows("SELECT COUNT(*) FROM queue WHERE device IN (?, ?)", [d.address for d in later["confirmed"]]), [(0,)])

    def recorded(devices):
        return [node.rows("SELECT COUNT(*) FROM devices WHERE address = ?", (d.address,))[0][0] for d in devices]
    c.check("3.6", "with nothing registered, a device's registration lasts no longer than its link: the node keeps no record of it; "
                   "of a device with a subscription it does",
            recorded(later["unregistered"]) == [0] * len(later["unregistered"]) and recorded(later["registered"]) == [1] * len(later["registered"]),
            [recorded(later["unregistered"]), recorded(later["registered"])])

    # ---- 6 days and 23 hours later
    node.age(6 * DAY + 23 * HOUR)
    node.start()
    c.equal("2", "started again, the node announces the same address: it keeps its identity", node.hash, address)
    session, answer = sid.hello(node)
    c.equal("3.4", "a push in flight when the node was killed was never confirmed: the post is found queued at the next start", answer[4], [[L, 1]])
    session, answer = ed.hello(node)
    c.equal("10", "a queue entry lives 7 days: after 6 days and 23 hours it still waits", answer[4], [[Q, 2]])
    the_end(node, c, session)

    # ---- 7 days and 1 hour
    node.age(2 * HOUR)
    node.start()
    session, answer = ed.hello(node)
    c.equal("10", "after 7 days and 1 hour it is gone", [answer[4], session.pull(Q)], [[], (NOTHING, False)])
    c.equal("10", "the device's subscription is as it was", answer[1], [[Q, False]])
    the_end(node, c, session)

    # ---- 29 days and 23 hours
    node.age(22 * DAY + 22 * HOUR)
    node.start()
    session, answer = hal.hello(node)       # hal says hello here; gus does not
    c.equal("10", "a channel subscription lives 30 days from the device's last hello: after 29 days and 23 hours it is there", answer[1], [[S, False]])
    session.close()
    watcher, _ = ian.hello(node)
    session, _ = poster.hello(node)
    c.equal("10", "a stored post lives 30 days: after 29 days and 23 hours the node still holds it, so it is answered [true]",
            session.ask("/channel/publish", [P, held, held_stamp]), [True])
    c.check("10", "and is not fanned out again", watcher.quiet(0))
    publish(session, S, b"posted before the subscriptions were 30 days old", need)
    the_end(node, c, watcher)

    # ---- 30 days and 1 hour
    node.age(2 * HOUR)
    node.start()
    watcher, _ = ian.hello(node)
    session, _ = poster.hello(node)
    c.equal("10", "after 30 days and 1 hour the node holds the post no longer, and it remembers the post's id: handed in again, the "
                  "post is answered [true]", session.ask("/channel/publish", [P, held, held_stamp]), [True])
    c.check("10", "and it is not stored or fanned out again", watcher.quiet(0))
    watcher.close()
    publish(session, S, b"posted after", need)
    session, answer = gus.hello(node)
    c.equal("10", "a subscription ends 30 days after the device's last hello", answer[1], [])
    c.equal("3.5", "ending by expiry deletes nothing that is queued, and nothing new is queued", answer[4], [[S, 1]])
    c.equal("3.5", "the device pulls what waited", session.pull(S), ([True, [b"posted before the subscriptions were 30 days old"], False], True))
    session, answer = hal.hello(node)
    c.equal("3.2", "step 3: a hello renews everything the device has registered: the device that said hello in between is still "
                   "subscribed, and both posts wait for it", [answer[1], answer[4]], [[[S, False]], [[S, 2]]])
    the_end(node, c, session)
    of_it = (post_id(P, held),)
    c.equal("10", "(in the stopped node's store) the store has let that post go, and its id is among the ids the node remembers",
            [node.rows("SELECT COUNT(*) FROM items WHERE id = ?", of_it), node.rows("SELECT COUNT(*) FROM remembered WHERE id = ?", of_it)],
            [[(0,)], [(1,)]])

    # ---- 179 days and 23 hours
    node.age(149 * DAY + 22 * HOUR)
    node.start()
    watcher = subscribe(ian, node, P, stay=True)        # his subscription ended months ago: he subscribes anew
    session, _ = poster.hello(node)
    c.equal("10", "the node remembers the id of a post it has stored for 180 days after the post arrived, over each restart: after "
                  "179 days and 23 hours the post, handed in again, is answered [true]",
            session.ask("/channel/publish", [P, held, held_stamp]), [True])
    c.check("10", "and it is not stored or fanned out", watcher.quiet(0))
    watcher.close()
    the_end(node, c, session)

    # ---- 180 days and 1 hour
    node.age(2 * HOUR)
    node.start()
    watcher = subscribe(ian, node, P, stay=True)
    session, _ = poster.hello(node)
    session.ask("/channel/publish", [P, held, held_stamp])
    c.equal("10", "after 180 days and 1 hour the id is forgotten. The 180 days count from the post's arrival: none of the four "
                  "times it was handed in since has renewed them. Handed in again, the post is taken as new and fanned out",
            watcher.wait_pushes(1), [["/channel/delivery", [P, held]]])
    watcher.close()
    the_end(node, c, session)


# ==============================================================================
# no-cost: a node that asks no stamp, with the default limits
# ==============================================================================

def no_cost(rig, c, cleanup):
    node = Node(rig, "no-cost", "[policy.default]\nstamp_cost = 0\n")
    cleanup(node.stop)
    first = node.start()
    c.equal("2", "a node that asks no stamp announces its cost as nil", unpack(rig.heard[first][3]), [b"rfed", None, 3, True])

    X = channel("no cost")
    poster, _ = Device("poster").hello(node)
    c.equal("4.2", "when the node asks no cost, the stamp may be nil", poster.ask("/channel/publish", [X, b"no stamp", None]), [True])
    weak = stamp(X, b"a weak stamp", exactly=0)
    c.equal("4.2", "and a stamp is accepted whatever it is worth", poster.ask("/channel/publish", [X, b"a weak stamp", weak]), [True])

    # ---- one device's queue, and a page
    Q = channel("no cost/queue")
    zed = Device("zed")
    subscribe(zed, node, Q)
    posts = [f"post {n:03}".encode() for n in range(257)]
    for post in posts:
        poster.ask("/channel/publish", [Q, post, None])
    session, answer = zed.hello(node)
    c.equal("10", "a device's queue holds 256 entries (default tier): of 257 posts, 256 wait", answer[4], [[Q, 256]])
    pages = session.drain(Q)
    c.check("10", "when a device's queue is full its oldest entry is dropped: the device pulls posts 2 to 257, in their order",
            [post for page in pages for post in page[0]] == posts[1:])
    c.check("10", "a pull page holds 25 items (default tier): ten pages of 25 and one of 6, each a Resource",
            [len(page[0]) for page in pages] == [25] * 10 + [6] and [page[1] for page in pages] == [True] * 10 + [False]
            and all(page[2] for page in pages), [[len(page[0]), page[1], page[2]] for page in pages])
    session.ask("/channel/unsubscribe", Q)
    session.close()

    # ---- the whole queue: 4096 entries
    A, B = channel("whole/a"), channel("whole/b")
    fullest = Device("the fullest")
    rest = [Device(f"one of forty, {n:02}") for n in range(40)]
    subscribe(fullest, node, A, B)
    for device in rest:
        subscribe(device, node, B)
    first_posts = [f"a {n:02}".encode() for n in range(96)]         # 96 entries, all of the fullest device
    for post in first_posts:
        poster.ask("/channel/publish", [A, post, None])
    for n in range(98):                                             # and 98 for each of the 41: 4114 in all
        poster.ask("/channel/publish", [B, f"b {n:02}".encode(), None])
    session, answer = fullest.hello(node)
    waiting = [answer[4]]
    for device in rest:
        other, answer = device.hello(node)
        waiting.append(answer[4])
        other.close()
    total = sum(count for lists in waiting for _, count in lists)
    c.check("10", "the whole queue holds 4096 entries: of 4114 queued, 4096 wait", total == 4096, f"{total} wait")
    c.check("10", "when the whole queue is full, the oldest entry of the device that holds the most is dropped: "
                  "all 18 went from the one device that held more than the others",
            same(sorted(waiting[0]), sorted([[A, 78], [B, 98]])) and all_are(waiting[1:], [[B, 98]]), waiting[:3])
    c.equal("10", "and they were its oldest: its first pull begins with its 19th post", session.pull(A)[0][1][0], first_posts[18])

    the_end(node, c, session)
    kept = node.rows("SELECT body, stamp FROM items WHERE hash = ? ORDER BY body", (X,))
    c.equal("4.2", "the node keeps whatever stamp it is given, and none where none was given (looked up in the stopped node's store)",
            kept, [(b"a weak stamp", weak), (b"no stamp", None)])


# ==============================================================================
# small: the tier's settings, and the storage limit
# ==============================================================================

SMALL = """
[node]
announce_at_start = no
announce_interval_minutes = 0.05

[storage]
limit_mb = 0.003

[policy.default]
stamp_cost = 0
deferred_queue_limit = 5
deferred_pull_batch_limit = 3
"""


def small(rig, c, cleanup):
    # Log level 7: Reticulum says when it takes in a path. The node listens, for the node that joins it at the end.
    node = Node(rig, "small", SMALL, loglevel=7, listens=0)
    cleanup(node.stop)
    before = node.start(announces=False)
    quiet = rig.silent(before, 2.0)
    heard_at, node.hash, _, _ = rig.wait_announce(before, NETWORK_BOUND, "the node's first announce, at its interval")
    c.check("10", "announce_at_start = no: the node announces nothing at its start, and first at its interval (3 seconds here)",
            quiet and 2.5 <= heard_at - node.up_at <= 4.5, f"{heard_at - node.up_at:.2f} s after it was up")

    poster, _ = Device("poster").hello(node)

    def post(session, hash, body):
        return session.ask("/channel/publish", [hash, body, None])

    # ---- the tier's queue and page
    Q = channel("small/queue")
    reader = Device("reader")
    subscribe(reader, node, Q)
    posts = [f"small {n}".encode() for n in range(7)]
    for body in posts:
        post(poster, Q, body)
    session, answer = reader.hello(node)
    c.equal("10", "deferred_queue_limit = 5: of 7 posts the 5 newest wait", answer[4], [[Q, 5]])
    c.equal("10", "deferred_pull_batch_limit = 3: they come in a page of 3 and a page of 2",
            session.drain(Q), [[posts[2:5], True, True], [posts[5:], False, True]])
    session.ask("/channel/unsubscribe", Q)
    session.close()

    # ---- storage: 3000 bytes
    S = channel("small/store")
    watcher = subscribe(Device("watcher"), node, S, stay=True)      # holds its link: it sees each fanout
    sleeper = Device("sleeper")                                     # holds none: the posts wait for it
    subscribe(sleeper, node, S)
    napper = Device("napper")                                       # holds none either, and is woken for each post that
    session, _ = napper.hello(node)                                 # waits for it: a relay, and the wake flag
    session.ask("/channel/subscribe", [S, True])
    relay(session, hosting(node, napper))
    session.close()
    whole = os.urandom(3000)
    c.equal("10", "limit_mb = 0.003: a post of 3000 bytes fits the store, the older posts making room", post(poster, S, whole), [True])
    c.equal("10", "a post larger than all the storage is refused [false, \"failed\"]", post(poster, S, os.urandom(3001)), [False, "failed"])
    a, b, d, e = [os.urandom(1000) for _ in range(4)]
    for body in (a, b, d, e):                                       # the fourth pushes the first out of the store
        post(poster, S, body)
    watcher.wait_pushes(5)
    napper.alias.wait_wakes(5)
    post(poster, S, e)
    c.check("10", "when the store is full the oldest items are dropped to make room: a post the node still holds is not fanned out again",
            watcher.quiet(5))
    c.check("10", "and neither is one the store has dropped to make room: the node remembers its id (section 10). Handed in again, "
                  "it is answered [true], and it is not stored or fanned out: no device is pushed it, and the one that holds no "
                  "link and has a relay and the wake flag is not woken for it",
            same(post(poster, S, a), [True]) and watcher.quiet(5) and napper.alias.quiet(5, 0))

    # ---- what the store has dropped for the storage limit, and a peer that still offers it
    peer = ScriptedNode(rig, "a peer of the small node")
    never_here = os.urandom(1000)
    mark = len(node.lines)
    peer.announce()
    node.wait_log(f"Node {pretty(peer.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    caller = peer.link(node)
    answers = peer.give(caller, [(S, None, whole, False), (S, None, a, False), (S, None, never_here, False)])
    pushed = watcher.wait_pushes(6)[5:]
    wakes = napper.alias.wait_wakes(6)[5:]
    c.check("9.2", "an item the node has dropped for the storage limit is wanted from no peer. A peer offers the two posts the store "
                   "let go of to make room, and one the node has never had: the node asks for that one alone, takes it in, and "
                   "hands its device nothing else",
            same(answers, [[True, [post_id(S, never_here)]], "complete"])
            and same(pushed, [["/channel/delivery", [S, never_here]]]) and watcher.quiet(6), [harness.brief(answers), len(pushed)])
    c.check("10", "and no device is woken for either of the two: the device that holds no link and has a relay and the wake flag "
                  "is sent one wake, for the post that is new here, and no other",
            same(wakes, [[node.hash, post_hash(S, never_here), S]]) and napper.alias.quiet(6, 0), wakes)
    session, answer = sleeper.hello(node)
    c.equal("3.5", "nothing that waits for a device is lost when the store lets go of it: the device pulls each post whole, the two "
                   "the store has dropped among them (its own queue of 5 dropped its oldest)",
            [answer[4], session.drain(S)], [[[S, 5]], [[[a, b, d], True, True], [[e, never_here], False, True]]])

    # ---- 9.3: an item larger than the node's whole storage, handed over by a peer
    too_big, behind = os.urandom(3001), os.urandom(100)
    mark = len(node.lines)
    answers = peer.give(caller, [(S, None, too_big, False), (S, None, behind, False)])
    pushed = watcher.wait_pushes(7)[6:]
    after = caller.ask("/node/offer", [])
    said = node.wait_lines(f"An item that peer {pretty(peer.address)} handed over under {pretty(S)} is left out", 1, mark)
    c.check("9.3", "an item larger than the node's whole storage passes and is left out, with no fault of the peer's. A peer offers "
                   "a post of 3001 bytes and one of 100, and the node asks for both. The first is handed over and is not stored; "
                   "the one behind it is taken and pushed. The node leaves the link up and does not hold the peer off: its next "
                   "offer, on that link, is answered", same(answers, [[True, [post_id(S, too_big), post_id(S, behind)]], "complete"])
            and same(after, [True, []]) and same(pushed, [["/channel/delivery", [S, behind]]]) and len(said) == 1
            and watcher.quiet(7), [harness.brief(answers), after, tails(said)])
    # The same between two nodes: one that asks no stamp and stores what this node cannot hold.
    giver = Node(rig, "small-giver", "[policy.default]\nstamp_cost = 0\n", joins=[node], loglevel=6)
    cleanup(giver.stop)
    mark = len(node.lines)
    giver.start()
    node.wait_log(f"Node {pretty(giver.hash)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    giver.wait_log(f"Node {pretty(node.hash)} announced itself (version 3): it is a peer now", 3.0 + NETWORK_BOUND)   # the small node announces every 3 seconds
    at_giver, _ = Device("a device at the node beside").hello(giver)
    big2, tail2 = os.urandom(3001), os.urandom(100)
    made = [post(at_giver, S, big2), post(at_giver, S, tail2)]
    pushed = watcher.wait_pushes(8)[7:]
    handed = wait_gave(giver, node.hash, 0, 2)[1:]
    said = node.wait_lines(f"An item that peer {pretty(giver.hash)} handed over under {pretty(S)} is left out", 1, mark)
    idle = no_round(giver, node.hash, len(giver.lines), 2.0)
    c.check("9.3", "and the node that handed it over does not offer it again. A node beside this one stores a post of 3001 bytes "
                   "and one of 100 that a device hands it, offers this node both, and hands both over. This node leaves the first "
                   "out and says so, and takes the second and pushes it. Reticulum reports the Resource complete: by its own log "
                   "the other node offered 2 items, 2 were wanted and 2 handed over; it crosses both off and begins no further "
                   "round",
            all_are(made, [True]) and handed == [2, 2, 2] and same(pushed, [["/channel/delivery", [S, tail2]]]) and len(said) == 1
            and idle and watcher.quiet(8, 0), [made, handed, tails(said), idle])
    at_giver.close()
    caller.close()
    the_end(node, c, session)
    the_end(giver, c)
    dropped = (post_id(S, whole), post_id(S, a))
    c.equal("10", "(in the stopped node's store) the store holds neither of the two posts it dropped, and the node remembers the id "
                  "of each",
            [node.rows("SELECT COUNT(*) FROM items WHERE id IN (?, ?)", dropped),
             node.rows("SELECT COUNT(*) FROM remembered WHERE id IN (?, ?)", dropped)], [[(0,)], [(2,)]])
    unheld = (post_id(S, too_big), post_id(S, big2))
    c.equal("9.3", "(the same) neither post that was larger than the storage is stored or remembered there, and at the node that "
                   "handed one over nothing is still to offer",
            [node.rows("SELECT COUNT(*) FROM items WHERE id IN (?, ?)", unheld),
             node.rows("SELECT COUNT(*) FROM remembered WHERE id IN (?, ?)", unheld), giver.rows("SELECT COUNT(*) FROM to_offer")],
            [[(0,)], [(0,)], [(0,)]])


# ==============================================================================
# closed: a node whose settings take no subscriptions, no relays and no backup registrations
# ==============================================================================

def closed(rig, c, cleanup):
    node = Node(rig, "closed", "[node]\nbackup = no\n\n"
                               "[policy.default]\nstamp_cost = 0\nallow_subscription = no\nallow_notify_registration = no\n")
    cleanup(node.stop)
    first = node.start()
    c.equal("7.1", "backup = no: the node announces `backup` false", unpack(rig.heard[first][3]), [b"rfed", None, 3, False])
    X = channel("closed")
    session, _ = Device("hopeful").hello(node)
    c.equal("4.1", "allow_subscription = no: /channel/subscribe is refused [false, \"not_allowed\"]",
            session.ask("/channel/subscribe", [X, False]), [False, "not_allowed"])
    c.equal("4.1", "and nothing is registered", session.ask("/hello", HELLO)[1], [])
    c.equal("4.2", "a post is taken all the same", session.ask("/channel/publish", [X, b"a post", None]), [True])
    alias = Alias(rig, "the hopeful's alias")
    c.equal("6.2", "allow_notify_registration = no: /notify/register is refused [false, \"not_allowed\"], straight and through a bridge",
            [session.ask("/notify/register", [alias.key, None]), session.ask("/notify/register", [alias.key, ANY])],
            [[False, "not_allowed"]] * 2)
    c.equal("6.2", "data of the wrong form is refused [false, \"invalid\"] there too: the form is looked at first",
            session.ask("/notify/register", [alias.key]), [False, "invalid"])
    c.equal("6.2", "nothing is registered, and /notify/unregister is answered [true] as at any node",
            [session.ask("/hello", HELLO)[3], session.ask("/notify/unregister", [alias.address, None])], [[], [True]])

    # ---- 7.1: a node that takes no backup registrations
    wary = Device("wary")
    second = wary.link(node)
    c.equal("7.1", "backup = no: a silent hello is refused [false, \"no_backup\"], whatever its `since`",
            [second.ask("/hello", SILENT), second.ask("/hello", [False, 60])], [[False, "no_backup"]] * 2)
    c.equal("3.2", "the refused hello opens nothing: the next request is refused no_hello", second.ask("/channel/pull", ANY), [False, "no_hello"])
    c.equal("7.3", "the app that gives such a node up says /forget also when its hello was refused: it is answered [true]",
            second.ask("/forget"), [True])
    c.equal("7.1", "an active hello is answered there as at any node", second.ask("/hello", HELLO), [True, [], [], [], [], 0, None])
    club = Distro(rig, "closed/club")
    c.equal("7.1", "a silent hello that follows it on the same link is refused as well, and changes nothing: the link stays open, and "
                   "the device is served on it as before",
            [second.ask("/hello", SILENT), second.ask("/distro/register", club.registration(wary)), second.closed.is_set()],
            [[False, "no_backup"], [True], False])
    second.close()
    the_end(node, c, session)
    c.equal("7.1", "(looked up in the stopped node's store) and the device's registration is active, as its last hello that was "
                   "answered true said", node.rows("SELECT active FROM devices WHERE address = ?", (wary.address,)), [(1,)])


# ==============================================================================
# settings: files the node must not start with
# ==============================================================================

def settings(rig, c, cleanup):
    files = (("a misspelt setting", "[node]\nnmae = rfed\n", "nmae"),
             ("a section the standard does not have", "[nodes]\nname = rfed\n", "[nodes] name"),
             ("a value that cannot be read", "[policy.default]\nstamp_cost = -1\n", "stamp_cost"),
             ("a setting LXMF does not have under [propagation]", "[propagation]\npropagation_stamp_cost = 13\n", "propagation_stamp_cost"),
             ("a `backup` that is neither yes nor no", "[node]\nbackup = perhaps\n", "backup"),
             ("a VIP device's address that is not 32 hex digits", "[vip]\nsubscribers = 00112233\n", "subscribers"),
             ("a VIP device's address that is not hex", f"[vip]\nsubscribers = {'zz' * 16}\n", "subscribers"),
             ("a list of VIP devices with no comma between two addresses", f"[vip]\nsubscribers = {'ab' * 16} {'cd' * 16}\n", "subscribers"),
             ("a misspelt setting under [vip]", f"[vip]\nsubscriber = {'ab' * 16}\n", "[vip] subscriber is not"),
             ("a [policy.vip] cost that is no number", "[policy.vip]\nstamp_cost = eight\n", "stamp_cost"),
             ("a [policy.vip] flexibility below 0", "[policy.vip]\nstamp_flexibility = -1\n", "stamp_flexibility"),
             ("a VIP queue of no entries", "[policy.vip]\ndeferred_queue_limit = 0\n", "deferred_queue_limit"),
             ("a VIP pull page of no items", "[policy.vip]\ndeferred_pull_batch_limit = 0\n", "deferred_pull_batch_limit"),
             ("a [policy.vip] yes-or-no that is neither", "[policy.vip]\nallow_subscription = sometimes\n", "allow_subscription"),
             ("a setting [policy.vip] does not have", "[policy.vip]\nname = vip\n", "[policy.vip] name"))
    for n, (what, text, names) in enumerate(files):
        node = Node(rig, f"settings-{n}", text)
        try:
            done = subprocess.run(node.command(), cwd=harness.REPO, capture_output=True, text=True, timeout=START_BOUND)
            c.check("10", f"{what} stops the node at its start, and the node says which",
                    done.returncode != 0 and names in done.stderr and "is up" not in done.stdout, [done.returncode, done.stderr.strip()])
        except subprocess.TimeoutExpired:
            c.check("10", f"{what} stops the node at its start, and the node says which", False, "the program kept running")

    node = Node(rig, "settings-store")
    db = sqlite3.connect(os.path.join(node.folder, "rfed.db"))
    db.execute("CREATE TABLE devices (address BLOB PRIMARY KEY, hello REAL NOT NULL)")
    db.commit()
    db.close()
    try:
        done = subprocess.run(node.command(), cwd=harness.REPO, capture_output=True, text=True, timeout=START_BOUND)
        c.check("node", "a store made by another build of the node stops the node at its start, and the node says so",
                done.returncode != 0 and "another build" in done.stderr and "is up" not in done.stdout, [done.returncode, done.stderr.strip()[-300:]])
    except subprocess.TimeoutExpired:
        c.check("node", "a store made by another build of the node stops the node at its start, and the node says so", False, "the program kept running")


# ==============================================================================
# distros: sections 5 and 8
# ==============================================================================

DISTROS = """
[node]
announce_interval_minutes = 0.05

[policy.default]
stamp_cost = 0

[propagation]
propagation_stamp_cost_target = 13
propagation_stamp_cost_flexibility = 10
propagation_message_max_accepted_size = 1300
"""
NEED = 3        # the least a propagation stamp may be worth at that node: LXMF's cost 13 less its flexibility 10


def stamped(sender, to, content):
    """(message, stamp): an LXMF message from a device for the lxmf.delivery address of the identity `to`,
    made by stock LXMF, and a propagation stamp for it that is worth enough at the `distros` node."""
    message = sender.message_to(to, content)
    return message, pn_stamp(message, at_least=NEED)


def send_up(session, sender, to, content):
    """Upload one such message on the device's link (section 8). Returns the message."""
    message, its_stamp = stamped(sender, to, content)
    answer = session.ask("/propagation/upload", upload(message, its_stamp))
    if not same(answer, [True]):
        raise TestFailure(f"{sender.name}: /propagation/upload was answered {harness.brief(answer)}")
    return message


def distros_run(rig, c, cleanup):
    node = Node(rig, "distros", DISTROS, outside=True)
    node.shortened = {"rfed.distros.REPEAT_AFTER": 2.0}     # so that the node repeats at its announce interval, 3 seconds
    cleanup(node.stop)
    node.start()
    outsider = Outsider(rig, node, "outsider")      # a third Reticulum instance: it hears the node, and holds a stock LXMF client
    cleanup(outsider.stop)
    # Looked at in the stopped node's store: what RFed stores, what LXMF took no copy of, what LXMF kept, the announces kept.
    later = {"items": [], "taken": [], "kept": [], "announces": []}

    the_lxmf_node(node, c)
    registering(node, c)
    the_distro_announce(node, c, outsider)
    catching(node, c, outsider, later)
    distro_pulling(node, c)
    distro_sync(node, c, later)
    large_messages(node, c)
    lxmf_on_the_link(node, c, outsider, later)
    forgetting_distros(node, c)
    how = outsider.stop()
    c.check("node", "the third instance stops when it is told to", how.endswith("exited"), how)
    distro_lifetimes(rig, node, c, later)


def the_lxmf_node(node, c):
    said = lxmf_says(propagation_address(node))
    c.check("8", "the node is an LXMF propagation node: it answers at lxmf.propagation under the node's own identity, and what that "
                 "address announces is what the node's [propagation] settings say (1300 kB a message, a stamp cost of 13 with a "
                 "flexibility of 10: an operator's own flexibility stands, not the node's 8 of section 8)",
            said[2] is True and said[3] == 1300 and same(said[5][:2], [13, 10]), said)


def registering(node, c):
    rig = node.rig
    home, work = Distro(rig, "home"), Distro(rig, "work")
    phone, tablet = Device("phone"), Device("tablet")
    session, _ = phone.hello(node)

    # ---- 5.1 /distro/register
    key, signature = home.registration(phone)
    forms = [None, key, [key], [key, signature, None], [key[:63], signature], [key + b"\x00", signature], [key, signature[:63]],
             [key, signature + b"\x00"], [key.hex(), signature], [key, None], {"key": key, "signature": signature}]
    answers = [session.ask("/distro/register", data) for data in forms]
    c.check("5.1", f"/distro/register: data that is not [bin(64) Distro public key, bin(64) signature] is refused "
                   f"[false, \"invalid\"] ({len(forms)} forms)", all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))
    own = phone.identity.get_public_key()
    c.equal("5.1", "a Distro's identity is never used as a device's: a device that names its own key as the Distro's is refused "
                   "[false, \"invalid\"]", session.ask("/distro/register", [own, phone.identity.sign(own)]), [False, "invalid"])
    wrong = {"the Distro's signature over another device's key": [key, home.signature(tablet)],
             "another identity's signature over the caller's key": [key, work.identity.sign(own)],
             "the device's own signature over its key": [key, phone.identity.sign(own)],
             "the Distro's signature over its own key": [key, home.identity.sign(key)],
             "64 bytes that are no signature": [key, bytes(64)],
             "64 bytes that are no key": [bytes(64), signature]}
    answers = {what: session.ask("/distro/register", data) for what, data in wrong.items()}
    c.check("5.1", f"the signature must be the Distro identity's, over the caller's own 64-byte public key: anything else is refused "
                   f"[false, \"bad_signature\"] ({len(wrong)} cases)",
            all_are(answers, [False, "bad_signature"]), others(answers, [False, "bad_signature"]))
    c.equal("5.1", "none of them registered anything", session.ask("/hello", HELLO)[2], [])

    c.equal("5.1", "/distro/register [Distro public key, the Distro identity's signature over the caller's public key] is answered [true]",
            session.ask("/distro/register", [key, signature]), [True])
    c.equal("3.2", "list 2 of the hello names the device's Distro Address here, with false while the node holds no announce of the Distro",
            session.ask("/hello", HELLO)[2], [[home.address, False]])
    c.equal("5.1", "registering again is answered [true], and changes nothing",
            [session.ask("/distro/register", [key, signature]), session.ask("/hello", HELLO)[2]], [[True], [[home.address, False]]])
    second = register(tablet, node, home, stay=True)
    session.ask("/distro/register", work.registration(phone))
    c.equal("5.1", "a Distro has as many devices as register under it, and a device may be under more than one Distro",
            [sorted(session.ask("/hello", HELLO)[2]), second.ask("/hello", HELLO)[2]],
            [sorted([[home.address, False], [work.address, False]]), [[home.address, False]]])

    # ---- the refusal is_distro (sections 3.2, 4.1 and 4.2)
    itself = Device("the Distro's own identity", identity=home.identity)
    wrong = itself.link(node)
    c.equal("3.2", "a hello whose caller's own LXMF address is a Distro Address registered here is refused [false, \"is_distro\"]",
            wrong.ask("/hello", HELLO), [False, "is_distro"])
    c.equal("3.2", "and it opens nothing", wrong.ask("/distro/pull"), [False, "no_hello"])
    wrong.close()
    c.equal("4.1", "/channel/subscribe to a hash that is a Distro Address registered here is refused [false, \"is_distro\"]",
            session.ask("/channel/subscribe", [home.address, False]), [False, "is_distro"])
    c.equal("4.2", "and so is a post under it", session.ask("/channel/publish", [home.address, b"a post", None]), [False, "is_distro"])

    # ---- 5.1 /distro/unregister
    forms = [None, b"short", [home.address], home.address.hex(), home.address + b"\x00", 1]
    answers = [session.ask("/distro/unregister", data) for data in forms]
    c.check("5.1", f"/distro/unregister: data that is not a Distro Address is refused [false, \"invalid\"] ({len(forms)} forms)",
            all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))
    c.equal("5.1", "/distro/unregister (Distro Address) is answered [true], and the hello's list 2 no longer names the Distro",
            [session.ask("/distro/unregister", work.address), session.ask("/hello", HELLO)[2]], [[True], [[home.address, False]]])
    c.equal("5.1", "it is answered [true] also when there was nothing to end",
            [session.ask("/distro/unregister", work.address), session.ask("/distro/unregister", channel("never a Distro"))], [[True], [True]])
    c.equal("5.1", "one device's unregistering leaves the Distro's other devices as they were: the address is still a Distro Address here",
            [session.ask("/distro/unregister", home.address), second.ask("/hello", HELLO)[2],
             session.ask("/channel/subscribe", [home.address, False])], [[True], [[home.address, False]], [False, "is_distro"]])
    second.ask("/distro/unregister", home.address)
    as_device, answer = itself.hello(node)
    c.equal("3.2", "once no device is registered under it, the address is a Distro Address here no longer: a channel may have that "
                   "hash, and its identity may say hello", [session.ask("/channel/subscribe", [home.address, False]), answer[0]], [[True], True])
    as_device.close()

    # At a node a hash is a channel or a Distro Address, never both. This one was a channel first.
    session.ask("/distro/register", home.registration(phone))
    c.equal("4.2", "(how this build reads a channel whose hash becomes a Distro Address: the subscription stays listed, and from then "
                   "on a post under the hash is refused is_distro)",
            [session.ask("/hello", HELLO)[1], session.ask("/channel/publish", [home.address, b"a post", None])],
            [[[home.address, False]], [False, "is_distro"]])
    session.ask("/forget")
    session.close()
    second.close()


def the_distro_announce(node, c, outsider):
    rig = node.rig
    club, plain, elsewhere = Distro(rig, "club"), Distro(rig, "plain", ratchets=False), Distro(rig, "elsewhere")
    member, guest = Device("member"), Device("guest")
    session = register(member, node, club, plain, stay=True)
    stranger, _ = guest.hello(node)
    said, plain_said = lxmf_app_data("The club"), lxmf_app_data("A Distro whose announce holds no ratchet")
    announce, ratchet = club.announce(said)
    plain_announce, plain_ratchet = plain.announce(plain_said)
    # Reticulum 1.6 adds the address's stamp to the end of the app_data it signs: 18 bytes. Reticulum 1.5 adds nothing.
    stamped = len(announce) - (64 + 10 + 10 + 32 + 64 + len(said))
    c.check("5.2", "(the announces are made and signed by stock RNS with the Distro's identity: public key, name hash, random hash, "
                   "a ratchet where the address has ratchets as an LXMF address does, signature, app_data, which ends with the "
                   "address's stamp where the device's Reticulum stamps its announces)",
            ratchet is True and announce[:64] == club.key and stamped in (0, 18)
            and plain_ratchet is False and len(plain_announce) == 64 + 10 + 10 + 64 + len(plain_said) + stamped,
            [ratchet, len(announce), len(plain_announce)])

    # ---- its form
    forms = [None, announce, [announce], [announce, 1], [announce, None], [announce.hex(), True], [announce, True, None],
             [announce[:179], True], [plain_announce[:147], False], [announce + bytes(300), True]]
    answers = [session.ask("/distro/announce", data) for data in forms]
    c.check("5.2", f"/distro/announce: data that is not [bin announce, bool ratchet], or an announce shorter than its layout or longer "
                   f"than a Reticulum packet carries, is refused [false, \"invalid\"] ({len(forms)} forms)",
            all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))

    # ---- who may hand it in
    tampered = announce[:-1] + bytes([announce[-1] ^ 1])
    answers = {"a device that is not registered under the Distro": stranger.ask("/distro/announce", [announce, ratchet]),
               "the same, with an announce that is not valid either": stranger.ask("/distro/announce", [tampered, ratchet]),
               "a registered device, with the announce of a Distro it is not registered under":
                   session.ask("/distro/announce", elsewhere.announce())}
    c.check("5.2", f"the caller must be registered here under the address the announce's public key gives: [false, \"not_registered\"] "
                   f"({len(answers)} cases)", all_are(answers, [False, "not_registered"]), others(answers, [False, "not_registered"]))

    # ---- what it must be
    other_address = RNS.Destination(club.identity, RNS.Destination.IN, RNS.Destination.SINGLE, "lxmf", "elsewhere").announce(send=False)
    answers = {"an announce whose app_data was changed after it was signed": session.ask("/distro/announce", [tampered, ratchet]),
               "a valid Reticulum announce of another address of the same identity":
                   session.ask("/distro/announce", [other_address.data, False]),
               "an announce with a ratchet, handed in as one without": session.ask("/distro/announce", [announce, False]),
               "an announce without a ratchet, handed in as one with": session.ask("/distro/announce", [plain_announce, True])}
    c.check("5.2", f"the name hash must be that of lxmf.delivery, and the signature valid as Reticulum checks an announce: "
                   f"[false, \"bad_signature\"] ({len(answers)} cases)",
            all_are(answers, [False, "bad_signature"]), others(answers, [False, "bad_signature"]))
    c.equal("5.2", "none of them was kept: the hello's list 2 says the node holds no announce",
            sorted(session.ask("/hello", HELLO)[2]), sorted([[club.address, False], [plain.address, False]]))

    # ---- accepted: kept, and sent into the network
    sent_line = f"Sent the announce of Distro {pretty(club.address)}"
    mark, asked = len(node.lines), time.time()
    c.equal("5.2", "/distro/announce [announce, ratchet] from a device registered under the Distro is answered [true]",
            session.ask("/distro/announce", [announce, ratchet]), [True])
    app_data, key, at = outsider.heard(club.address)
    c.check("5.2", "the node sends it into the network at once, unchanged: a third Reticulum instance, joined to the node alone, takes "
                   "it in as an announce of the Distro Address, with the Distro's key and its app_data",
            app_data == said and key == club.key and at - asked < 1.0 and logs(node, sent_line, mark),
            [app_data, f"{at - asked:.2f} s after the request"])
    c.equal("5.2", "so that instance now knows the Distro's key, as a sender must",
            outsider.ask("known_key", address=club.address.hex()), club.key.hex())
    c.equal("3.2", "and list 2 of the hello says the node holds this Distro's announce",
            sorted(session.ask("/hello", HELLO)[2]), sorted([[club.address, True], [plain.address, False]]))

    # ---- the repeats, and what Reticulum does with an announce it has heard before
    mark = len(node.lines)
    untouched = outsider.hears_none(club.address, 7.0)
    repeats = len(node.log_lines(sent_line, mark))
    c.check("5.2", "the node sends the announce again when its time has come (every 3 seconds here), and an instance that holds "
                   "a path to the address takes in none of the repeats", untouched and repeats in (2, 3), f"{repeats} repeats in 7 s")
    renamed = lxmf_app_data("The club, renamed")
    c.equal("5.2", "a new announce, made by a device, is accepted in place of the one before",
            session.ask("/distro/announce", club.announce(renamed)), [True])
    app_data, key, _ = outsider.heard(club.address)
    c.check("5.2", "only a new announce is taken in where the address is still known: the third instance takes it in at once",
            app_data == renamed and key == club.key, app_data)
    outsider.ask("drop_path", 20.0, address=club.address.hex())
    app_data, key, _ = outsider.heard(club.address, 8.0)
    c.check("5.2", "where the path to the address is no longer held, the node's next repeat is taken in again: the repeats bring a "
                   "Distro back where it has been forgotten. It is the last announce the node accepted: it keeps one for a Distro",
            app_data == renamed and key == club.key, app_data)
    c.check("5.2", "and once the address is known again, the repeats change nothing", outsider.hears_none(club.address, 4.0))

    # ---- a Distro whose announce holds no ratchet
    c.equal("5.2", "an announce without a ratchet, handed in as such, is accepted",
            session.ask("/distro/announce", [plain_announce, False]), [True])
    app_data, key, _ = outsider.heard(plain.address)
    c.check("5.2", "and taken in by the third instance as it is", app_data == plain_said and key == plain.key, app_data)

    # ---- for as long as a device is registered under the Distro
    session.ask("/distro/unregister", plain.address)
    session.ask("/distro/register", plain.registration(member))
    c.equal("5.2", "the node keeps a Distro's announce for as long as a device is registered under the Distro: when the last one "
                   "unregisters it lets go of the announce (a device that registers afterwards is told that the node holds none)",
            sorted(session.ask("/hello", HELLO)[2]), sorted([[club.address, True], [plain.address, False]]))
    mark = len(node.lines)
    c.check("5.2", "and sends it no more, while the other Distro's announce still goes out each time",
            not logs(node, f"Sent the announce of Distro {pretty(plain.address)}", mark, 4.0) and len(node.log_lines(sent_line, mark)) >= 1)
    session.ask("/forget")
    session.close()
    stranger.close()


def catching(node, c, outsider, later):
    rig = node.rig
    family = Distro(rig, "family")
    there, away = Device("there"), Device("away")
    live = register(there, node, family, stay=True)     # holds its link
    register(away, node, family)                        # holds none
    kept = family.announce(lxmf_app_data("Family"))
    live.ask("/distro/announce", kept)
    outsider.heard(family.address)
    later["announces"].append((family, kept))

    # ---- a stock LXMF client that knows the Distro by its announce alone
    outsider.ask("use_node", address=propagation_address(node).hex())
    mark = len(node.lines)
    number = outsider.send(family.address, "to the family, from a stock LXMF client")
    sent = outsider.wait_sent(number)
    pushes = live.wait_pushes(1)
    path, message = pushes[0]
    c.check("5.3", "a stock LXMF client sends a message for the Distro Address through the node's lxmf.propagation, and LXMF tells it "
                   "that the message is propagated. The node takes the message and hands it to a device registered under the Distro "
                   "that holds its link: /lxmf/delivery, one LXMF message, which starts with the Distro Address",
            path == "/lxmf/delivery" and type(message) is bytes and message[:16] == family.address, pushes)
    c.equal("5.3", "it is the message as LXMF uploaded it, without its stamp: its SHA-256 is the id LXMF knows it by at the client",
            transient_id(message), sent)
    title, content, by_ratchet = family.read(message)
    c.check("5.3", "a device reads it with the Distro's identity; the client had encrypted it to the ratchet of the announce the node sent on",
            content == "to the family, from a stock LXMF client" and by_ratchet, [title, content, by_ratchet])
    c.check("5.3", "for a device registered under the Distro that holds no link the message is queued, and the node comes to where it "
                   "decides about the wake (section 6.1). This device has no relay, so it is not woken",
            logs(node, not_given_live(away, "a Distro message", family.address, "no wake, the device has no relay"), mark))
    session, answer = away.hello(node)
    c.equal("3.2", "list 4 of that device's hello names the Distro Address, and how many messages wait under it", answer[4], [[family.address, 1]])
    c.equal("5.4", "and /distro/pull hands the message over, as a Resource", session.pull(), ([True, [message], False], True))
    later["items"].append(("the stock client's message for a Distro", message, 1, family.address, message, 13))
    later["taken"].append(sent)

    # ---- a message the node already holds
    c.equal("5.3", "the same message handed in again (here on a device's link, with another stamp) is answered [true]",
            live.ask("/propagation/upload", upload(message, pn_stamp(message, at_least=NEED))), [True])
    c.check("5.3", "a message the node already holds is not fanned out again", live.quiet(1) and session.quiet(0, 0))

    # ---- a device sends to the Distro, on its own link
    second = send_up(live, there, family.identity, "to the family, from one of its devices")
    c.check("5.3", "a message for the Distro that a device uploads on its link (/propagation/upload) is taken and fanned out the same "
                   "way: to every device registered under the Distro, the sender's own included",
            same(live.wait_pushes(2)[1], ["/lxmf/delivery", second]) and same(session.wait_pushes(1), [["/lxmf/delivery", second]]))
    c.equal("3.4", "a push answered [true] was delivered: nothing is queued",
            [live.ask("/hello", HELLO)[4], session.ask("/hello", HELLO)[4]], [[], []])

    # ---- a push that is not confirmed
    session.answer = [False, "busy"]
    mark = len(node.lines)
    third = send_up(live, there, family.identity, "refused by one device")
    session.wait_pushes(2)
    c.check("3.4", "a push of a Distro message that the device does not answer [true] was not delivered: the message is queued under "
                   "the Distro, and the node comes to where it wakes the device",
            logs(node, f"A push to {pretty(away.address)} was not confirmed (the device answered", mark)
            and logs(node, not_given_live(away, "a Distro message", family.address), mark)
            and same(session.ask("/hello", HELLO)[4], [[family.address, 1]]))
    c.equal("5.4", "the device pulls it instead", session.pull(), ([True, [third], False], True))
    later["items"].append(("a message a device uploaded for a Distro", third, 1, family.address, third, NEED))
    later["taken"].append(transient_id(third))
    session.close()
    live.close()


def distro_pulling(node, c):
    rig = node.rig
    red, blue = Distro(rig, "red"), Distro(rig, "blue")
    reader, sender = Device("distro reader"), Device("distro sender")
    X = channel("beside the Distros")
    session = register(reader, node, red, blue, stay=True)
    session.ask("/channel/subscribe", [X, False])
    session.close()
    poster, _ = sender.hello(node)

    forms = [X, red.address, [], [None], False, 0, b"", "all"]
    answers = [poster.ask("/distro/pull", data) for data in forms]
    c.check("5.4", f"/distro/pull: data that is not nil is refused [false, \"invalid\"] ({len(forms)} forms)",
            all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))
    c.equal("5.4", "with nothing queued its page is empty, an ordinary answer", poster.pull(), (NOTHING, False))

    sent = [send_up(poster, sender, distro.identity, text)
            for distro, text in ((red, "red, first"), (blue, "blue, first"), (red, "red, second"))]
    poster.ask("/channel/publish", [X, b"a post beside them", None])
    session, answer = reader.hello(node)
    c.equal("3.2", "list 4 names what waits under each Distro Address, as under each channel",
            sorted(answer[4]), sorted([[red.address, 2], [blue.address, 1], [X, 1]]))
    c.equal("5.4", "/distro/pull (data nil) answers the caller's queued Distro messages of every Distro at once, oldest first, as a "
                   "page: [true, [message, ...], more]", session.pull(), ([True, sent, False], True))
    c.equal("5.4", "each message starts with its Distro Address", [message[:16] for message in sent], [red.address, blue.address, red.address])
    c.equal("5.4", "it hands over no post, and /channel/pull no Distro message: a pull under the Distro's hash is empty, and the post "
                   "is still there", [session.pull(red.address), session.pull(X)], [(NOTHING, False), ([True, [b"a post beside them"], False], True)])
    c.equal("5.4", "once the page is proven the next /distro/pull is empty", session.pull(), (NOTHING, False))
    session.close()

    # ---- ending a registration
    last = send_up(poster, sender, red.identity, "red, queued before the unregister")
    session, answer = reader.hello(node)
    session.ask("/distro/unregister", red.address)
    c.equal("3.5", "ending a registration deletes nothing that is queued", [answer[4], session.ask("/hello", HELLO)[4]], [[[red.address, 1]]] * 2)
    c.equal("5.4", "the caller need not be registered any longer: the pull hands it over", session.pull(), ([True, [last], False], True))
    session.ask("/forget")
    session.close()
    poster.close()


def distro_sync(node, c, later):
    rig = node.rig
    mine, theirs = Distro(rig, "mine"), Distro(rig, "theirs")
    phone, laptop, watch, visitor = Device("my phone"), Device("my laptop"), Device("my watch"), Device("a visitor")
    p = register(phone, node, mine, stay=True)
    l = register(laptop, node, mine, stay=True)
    register(watch, node, mine)                 # holds no link
    v = register(visitor, node, theirs, stay=True)

    message = phone.message_to(mine.identity, "sent from my phone")
    marked = MARK + message
    good = pn_stamp(marked, exactly=NEED)

    # ---- its form
    forms = [None, b"", MARK, MARK + bytes(47), message + good, b"rfed.distro.synd" + message + good, (marked + good).hex(),
             [marked + good], [MARK, message, good]]
    answers = [p.ask("/distro/sync", data) for data in forms]
    c.check("5.5", f"/distro/sync: data that is not the 16 bytes \"rfed.distro.sync\", an LXMF message and a 32-byte stamp is refused "
                   f"[false, \"invalid\"] ({len(forms)} forms)", all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))

    # ---- who may send it
    foreign = phone.message_to(theirs.identity, "for a Distro that is not mine")
    answers = {"a device that is not registered under the Distro": v.ask("/distro/sync", synced(message, good)),
               "the same, with a stamp that is worth too little as well":
                   v.ask("/distro/sync", synced(message, pn_stamp(marked, exactly=NEED - 1))),
               "a device of one Distro, for a Distro it is not registered under":
                   p.ask("/distro/sync", synced(foreign, pn_stamp(MARK + foreign, at_least=NEED)))}
    c.check("5.5", f"the caller must be registered under the Distro at this node: [false, \"not_registered\"] ({len(answers)} cases)",
            all_are(answers, [False, "not_registered"]), others(answers, [False, "not_registered"]))

    # ---- the stamp
    unmarked = pn_stamp(message, at_least=NEED)
    while pn_stamp_value(marked, unmarked) >= NEED:
        unmarked = pn_stamp(message, at_least=NEED)
    answers = {"a stamp worth exactly 2": p.ask("/distro/sync", synced(message, pn_stamp(marked, exactly=NEED - 1))),
               "a stamp made for the message without the mark": p.ask("/distro/sync", synced(message, unmarked))}
    c.check("5.5", "the stamp is LXMF's propagation stamp over the mark and the message together, worth what the node's "
                   f"lxmf.propagation announce asks less LXMF's flexibility (13 less 10 here): [false, \"stamp_invalid\"] ({len(answers)} cases)",
            all_are(answers, [False, "stamp_invalid"]), others(answers, [False, "stamp_invalid"]))
    c.check("5.5", "nothing of all that was handed on", l.quiet(0) and p.quiet(0, 0) and v.quiet(0, 0))

    # ---- accepted
    mark = len(node.lines)
    c.equal("5.5", "a Distro Sync message with a stamp worth exactly 3 is answered [true]", p.ask("/distro/sync", synced(message, good)), [True])
    c.equal("5.5", "the node hands it to the Distro's other devices here without the mark: one that holds its link is pushed "
                   "/lxmf/delivery, an ordinary LXMF message for the Distro", l.wait_pushes(1), [["/lxmf/delivery", message]])
    c.check("5.5", "not to the caller", p.quiet(0))
    c.check("5.5", "for one that holds no link it is queued, and the node comes to where it decides about the wake, with the message "
                   "known as a Distro Sync message (the `bounds` run has the bounds; this device has no relay, and is not woken)",
            logs(node, not_given_live(watch, "a Distro Sync message", mine.address, "no wake, the device has no relay"), mark))
    c.equal("5.5", "a Distro Sync message the node already holds is answered [true]",
            p.ask("/distro/sync", synced(message, pn_stamp(marked, at_least=NEED))), [True])
    c.check("5.5", "and handed on to no one again", l.quiet(1) and p.quiet(0, 0))

    # ---- with the mark and without it: two messages
    plain = pn_stamp(message, at_least=NEED)
    c.equal("5.5", "the same message without the mark is another message, with another id: uploaded as LXMF uploads it, it is taken",
            v.ask("/propagation/upload", upload(message, plain)), [True])
    c.check("5.5", "and fanned out to every device of the Distro, the one that sent the marked message included",
            same(p.wait_pushes(1), [["/lxmf/delivery", message]]) and same(l.wait_pushes(2), [["/lxmf/delivery", message]] * 2))
    w, answer = watch.hello(node)
    c.equal("5.5", "the device that held no link finds both under the Distro and pulls them: the same bytes twice, neither with the mark",
            [answer[4], w.pull()], [[[mine.address, 2]], ([True, [message, message], False], True)])
    c.equal("5.5", "each is an ordinary LXMF message for the Distro, read with the Distro's identity",
            list(mine.read(message)[:2]), ["", "sent from my phone"])
    later["items"] += [("a Distro Sync message", marked, 2, mine.address, message, good),
                       ("the same message, uploaded without the mark", message, 1, mine.address, message, plain)]
    later["taken"].append(transient_id(message))
    for session in (p, l, w, v):
        session.close()


def large_messages(node, c):
    rig = node.rig
    album = Distro(rig, "album")
    sender, there, away = Device("large sender"), Device("large, there"), Device("large, away")
    s = register(sender, node, album, stay=True)
    t = register(there, node, album, stay=True)
    register(away, node, album)

    def sync(message, bulk=False):
        return s.ask("/distro/sync", synced(message, pn_stamp(MARK + message, at_least=NEED)), bulk)
    small = [sender.message_to(album.identity, f"a small one, number {n}") for n in (1, 2)]
    large = album.address + os.urandom(1_100_000 - 16)
    c.check("3.5", "(a message of 1,100,000 bytes is larger than a pull page of 1,048,511 bytes, and than one segment of a Reticulum "
                   "Resource)", len(large) > 1_048_511 and len(large) > RNS.Resource.MAX_EFFICIENT_SIZE, RNS.Resource.MAX_EFFICIENT_SIZE)
    c.equal("5.5", "a Distro Sync message of 1,100,000 bytes is accepted where the node's LXMF limit allows it (1300 kB here): the "
                   "request arrives as a Resource of more than one segment", [sync(small[0]), sync(large, bulk=True)], [[True]] * 2)
    c.equal("3.4", "it is pushed whole to a device that holds its link: /lxmf/delivery as a request of more than one segment",
            t.wait_pushes(2, bulk=True), [["/lxmf/delivery", message] for message in (small[0], large)])
    sync(small[1])
    t.wait_pushes(3)
    session, answer = away.hello(node)
    c.equal("3.5", "pulled by a device that held no link, the message larger than a page travels alone, in a page of its own (a "
                   "Resource of more than one segment), and nothing overtakes it", [answer[4], session.drain(bulk=True)],
            [[[album.address, 3]], [[[small[0]], True, True], [[large], True, True], [[small[1]], False, True]]])
    session.ask("/forget")
    for session in (s, t, session):
        session.close()


def lxmf_on_the_link(node, c, outsider, later):
    rig = node.rig
    ann, ben, cat = Device("ann"), Device("ben"), Device("cat")
    a, _ = ann.hello(node)
    b, _ = ben.hello(node)

    # ---- /propagation/upload: its form, and its stamp
    message, its_stamp = stamped(ann, ben.identity, "for ben, who holds his link")
    whole = message + its_stamp
    forms = [None, [], [0.0], whole, [0.0, whole], [0.0, []], [0.0, [whole, whole]], [0, [whole]], ["0.0", [whole]], [None, [whole]],
             [0.0, [whole.hex()]], [0.0, [whole], None], {"timebase": 0.0, "messages": [whole]}]
    answers = [a.ask("/propagation/upload", data) for data in forms]
    c.check("8", f"/propagation/upload: data that is not LXMF's upload value with one message, [float timebase, [bin message]], is "
                 f"refused [false, \"invalid\"] ({len(forms)} forms)", all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))
    weak = ann.message_to(ben.identity, "its stamp is worth too little")
    answers = {"a stamp worth exactly 2": a.ask("/propagation/upload", upload(weak, pn_stamp(weak, exactly=NEED - 1))),
               "bytes too few to be an LXMF message and its stamp": a.ask("/propagation/upload", [time.time(), [bytes(144)]])}
    c.check("8", "the message must be stamped at the cost the node's lxmf.propagation announce asks, less LXMF's flexibility "
                 f"(13 less 10 here): [false, \"stamp_invalid\"] ({len(answers)} cases)",
            all_are(answers, [False, "stamp_invalid"]), others(answers, [False, "stamp_invalid"]))
    c.check("8", "nothing of that was taken in", b.quiet(0) and same(b.ask("/propagation/get", [None, None]), []))

    # ---- case 2: the destination is the Device Address of a device that holds its link
    id = transient_id(message)
    c.equal("8", "/propagation/upload [timebase, [message, its propagation stamp at its end]] is answered [true]",
            a.ask("/propagation/upload", [time.time(), [whole]]), [True])
    c.equal("8", "case 2: the destination is the Device Address of a device that holds its link here: the node pushes the message, "
                 "/lxmf/delivery, without its stamp", b.wait_pushes(1), [["/lxmf/delivery", message]])
    c.equal("8", "the device reads it with its own identity", ben.read(message), "for ben, who holds his link")
    c.equal("8", "the message stays in LXMF's store either way: /propagation/get [nil, nil] lists it by LXMF's id, as LXMF's /get does",
            b.ask("/propagation/get", [None, None]), [id])
    c.equal("3.2", "and position 5 of the hello counts it: the LXMF messages held for the caller's Device Address", b.ask("/hello", HELLO)[5], 1)
    c.equal("8", "/propagation/get [[id], nil] hands the message over as LXMF's /get does, without its stamp",
            b.ask("/propagation/get", [[id], None]), [message])
    c.equal("8", "LXMF's third element, a transfer limit in kilobytes, is LXMF's as well: with a limit the message does not fit, "
                 "nothing is handed over", b.ask("/propagation/get", [[id], None, 0.01]), [])
    c.equal("8", "another device is told nothing of it, and can neither fetch nor delete it",
            [a.ask("/propagation/get", [None, None]), a.ask("/propagation/get", [[id], [id]]), b.ask("/propagation/get", [None, None])],
            [[], [], [id]])
    c.equal("8", "a message LXMF already holds is answered [true] as well",
            a.ask("/propagation/upload", upload(message, pn_stamp(message, at_least=NEED))), [True])
    c.check("8", "and the node pushes it no second time: it acts on a message once, when LXMF first stores it", b.quiet(1))
    c.equal("8", "the device's next /propagation/get reports it as had ([nil, [id]]), and LXMF deletes it",
            [b.ask("/propagation/get", [None, [id]]), b.ask("/propagation/get", [None, None]), b.ask("/hello", HELLO)[5]], [[], [], 0])

    # ---- case 3: the push is not confirmed
    b.answer = [False, "busy"]
    mark = len(node.lines)
    refused = send_up(a, ann, ben.identity, "refused by ben's device")
    b.wait_pushes(2)
    c.check("8", "case 3: when the push is not confirmed the node comes to where it wakes the device (the `wakes` run has the wake "
                 "itself; this device has no relay), with the message known as an LXMF message for its Device Address. The message "
                 "waits in LXMF's store, not in RFed's queue",
            logs(node, f"A push to {pretty(ben.address)} was not confirmed (the device answered", mark)
            and logs(node, not_given_live(ben, "an LXMF message", ben.address, "no wake, the device has no relay"), mark)
            and same(b.ask("/hello", HELLO)[4:6], [[], 1]))
    b.answer = None
    mark = len(node.lines)
    unanswered = send_up(a, ann, ben.identity, "ben's link closes before he answers")
    b.wait_pushes(3)
    b.close()
    c.check("8", "the same when the link closes before the device has answered",
            logs(node, f"A push to {pretty(ben.address)} was not confirmed (its link is gone); the message waits in LXMF's store", mark)
            and logs(node, not_given_live(ben, "an LXMF message", ben.address), mark))
    later["kept"] += [transient_id(refused), transient_id(unanswered)]

    # ---- case 3: the device holds no link
    subscribe(cat, node, channel("cat is registered here"))
    mark = len(node.lines)
    waiting = send_up(a, ann, cat.identity, "for cat, who holds no link")
    c.check("8", "case 3: for a device registered here that holds no link, the node comes to where it wakes the device",
            logs(node, not_given_live(cat, "an LXMF message", cat.address), mark))
    mark = len(node.lines)
    a.ask("/propagation/upload", upload(waiting, pn_stamp(waiting, at_least=NEED)))
    c.check("8", "it comes there for a message once, when LXMF first stores it: not when the message is handed in again",
            not logs(node, not_given_live(cat, "an LXMF message", cat.address), mark, 1.0))
    session, answer = cat.hello(node)
    c.equal("3.2", "the device's next hello counts the message at position 5, and not in list 4: LXMF holds it, not RFed's queue",
            answer[4:6], [[], 1])
    c.equal("8", "the device fetches it with /propagation/get, as from any LXMF propagation node",
            [session.ask("/propagation/get", [None, None]), session.ask("/propagation/get", [[transient_id(waiting)], None])],
            [[transient_id(waiting)], [waiting]])
    c.equal("8", "and reads it", cat.read(waiting), "for cat, who holds no link")
    session.ask("/forget")
    session.close()

    # ---- a destination that is no device of this node
    nobody = RNS.Identity()
    mark = len(node.lines)
    stored = send_up(a, ann, nobody, "for an address this node has no device for")
    c.check("8", "a message for any other address is LXMF's alone: stored as usual, and RFed neither pushes nor wakes for it",
            not logs(node, f"Not given live to {pretty(RNS.Destination.hash(nobody, 'lxmf', 'delivery'))}", mark, 1.0))
    later["kept"].append(transient_id(stored))

    # ---- /propagation/get: its form
    id = transient_id(stored)
    forms = [None, [], [None], [id, None], [None, id], [[id.hex()], None], [None, [1]], "get", {"want": None, "have": None}]
    answers = [a.ask("/propagation/get", data) for data in forms]
    c.check("8", f"/propagation/get: data LXMF's /get could not read is refused [false, \"invalid\"], where LXMF itself would leave the "
                 f"caller without an answer ({len(forms)} forms)", all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))

    # ---- LXMF serves any LXMF client, and RFed acts on what LXMF takes in from it
    b, _ = ben.hello(node)
    number = outsider.send(ben.address, "for ben, from a stock LXMF client", key=ben.identity.get_public_key())
    sent = outsider.wait_sent(number)
    pushes = b.wait_pushes(1)
    c.check("8", "a message that a stock LXMF client uploads at lxmf.propagation for the Device Address of a device that holds its link "
                 "is pushed to the device too: RFed acts on every message LXMF takes in, whatever link it came on",
            len(pushes) == 1 and pushes[0][0] == "/lxmf/delivery" and transient_id(pushes[0][1]) == sent
            and ben.read(pushes[0][1]) == "for ben, from a stock LXMF client", pushes)
    number = outsider.send(outsider.address, "to myself, through the node", key=outsider.key)
    outsider.wait_sent(number)
    c.equal("8", "LXMF serves any LXMF client untouched: the stock client sends itself a message through the node, and fetches it with "
                 "LXMF's own /get at lxmf.propagation", [outsider.fetch(), outsider.received("to myself, through the node")], [1, True])
    heard = rig.wait_other(propagation_address(node), 3, 30.0, "three announces of the node's lxmf.propagation")
    gaps = [round(after[0] - before[0], 2) for before, after in zip(heard, heard[1:])]
    c.check("8", "the node has LXMF announce lxmf.propagation each time it announces itself (every 3 seconds here; LXMF sends each "
                 "announce 20 seconds after it is asked to)", all(2.0 <= gap <= 4.5 for gap in gaps[:2]), gaps[:5])
    a.close()
    b.close()


def forgetting_distros(node, c):
    rig = node.rig
    shared = Distro(rig, "shared")
    device, other = Device("forgetful member"), Device("remaining member")
    X = channel("forgetful member")
    session = register(device, node, shared, stay=True)
    session.ask("/channel/subscribe", [X, False])
    session.close()
    o = register(other, node, shared, stay=True)
    before = send_up(o, other, shared.identity, "queued before the forget")
    session, answer = device.hello(node)
    c.equal("3.6", "(before: a subscription, a registration under a Distro, and one Distro message waiting)",
            [answer[1], answer[2], answer[4]], [[[X, False]], [[shared.address, False]], [[shared.address, 1]]])
    c.equal("3.6", "/forget is answered [true]", session.ask("/forget"), [True])
    answer = session.ask("/hello", HELLO)
    c.equal("3.6", "it ends everything the caller has registered: its registrations under Distros with its subscriptions",
            [answer[1], answer[2]], [[], []])
    c.equal("3.6", "nothing that waits for the device is deleted", answer[4], [[shared.address, 1]])
    send_up(o, other, shared.identity, "sent after the forget")
    c.check("3.6", "from then on the node pushes the device no Distro message, and queues none for it",
            session.quiet(0) and same(session.ask("/hello", HELLO)[4], [[shared.address, 1]]))
    c.equal("3.6", "what was queued can still be pulled", session.pull(), ([True, [before], False], True))
    late = device.message_to(shared.identity, "from a device that is registered no longer")
    c.equal("5.5", "and a Distro Sync message of its is refused now: [false, \"not_registered\"]",
            session.ask("/distro/sync", synced(late, pn_stamp(MARK + late, at_least=NEED))), [False, "not_registered"])
    o.ask("/forget")
    session.close()
    o.close()


def handed_in_often(node, c):
    """Section 5.2, at the node's own times: which of the announces that a Distro's devices hand in
    the node sends at once. Returns the Distro and its devices, the announce the node keeps of it at
    the end, and the line the node writes when it sends one."""
    crowd = Distro(node.rig, "crowd")
    devices = [Device(f"crowd {number}") for number in (1, 2, 3)]
    first, second, third = [register(device, node, crowd, stay=True) for device in devices]
    sent_line = f"Sent the announce of Distro {pretty(crowd.address)}"
    mark = len(node.lines)

    def hand_in(session, name, stamped=True):
        """Hand in a new announce with the Distro's name. Returns it, the answer, and how many the node has sent since `mark`."""
        switch = RNS.Transport.STAMP_DESTINATIONS       # UNDOCUMENTED: whether Reticulum stamps the announces it makes
        RNS.Transport.STAMP_DESTINATIONS = stamped
        try:
            announce, ratchet = crowd.announce(lxmf_app_data(name))
        finally:
            RNS.Transport.STAMP_DESTINATIONS = switch
        before = len(node.log_lines(sent_line, mark))
        answer = session.ask("/distro/announce", [announce, ratchet])
        return announce, answer, len(node.wait_lines(sent_line, before + 1, mark, 1.0))

    same_name = [hand_in(session, "A crowd") for session in (first, second, third)]
    c.equal("5.2", "each of a Distro's three devices hands in an announce that tells the same: the node answers each [true] and sends "
                   "the first at once, and the others wait for the repeat", [each[1:] for each in same_name], [([True], 1)] * 3)
    c.equal("5.2", "so does one that tells the same without a network stamp, as a device on Reticulum 1.5 makes it",
            hand_in(second, "A crowd", stamped=False)[1:], ([True], 1))
    renamed = [hand_in(first, f"A crowd of {number}") for number in range(2, 7)]
    c.equal("5.2", "one with another name goes out at once, up to the sixth announce of the Distro in a row",
            [each[1:] for each in renamed], [([True], number) for number in range(2, 7)])
    kept, *seventh = hand_in(first, "A crowd of 7")
    c.equal("5.2", "the seventh is accepted and waits for the repeat: Reticulum 1.6 would refuse it", seventh, [[True], 6])
    c.equal("5.2", "and one without a stamp that tells the same as the seventh is accepted too",
            hand_in(third, "A crowd of 7", stamped=False)[1:], ([True], 6))
    for session in (first, second, third):
        session.close()
    return crowd, devices, kept, sent_line


def distro_lifetimes(rig, node, c, later):
    Q, Y, Z, S, F = [Distro(rig, name) for name in ("life/queue", "life/year", "life/alone", "life/stored", "life/flight")]
    quin, yan, hal, zoe, sam, wim, fay = [Device(name) for name in ("quin", "yan", "hal", "zoe", "sam", "wim", "fay")]
    register(quin, node, Q)
    register(yan, node, Y)
    session = register(hal, node, Y, stay=True)
    kept = Y.announce(lxmf_app_data("Kept while a device is registered"))
    session.ask("/distro/announce", kept)
    session.close()
    later["announces"].append((Y, kept))
    session = register(zoe, node, Z, stay=True)
    kept = Z.announce(lxmf_app_data("Kept while its one device is registered"))
    session.ask("/distro/announce", kept)
    session.close()
    later["announces"].append((Z, kept))
    s = register(sam, node, S, stay=True)
    w = register(wim, node, S, stay=True)
    waits = send_up(s, sam, Q.identity, "waits for quin")
    held = sam.message_to(S.identity, "held for thirty days")
    held_stamp = pn_stamp(MARK + held, at_least=NEED)
    s.ask("/distro/sync", synced(held, held_stamp))
    w.wait_pushes(1)
    flying = register(fay, node, F, stay=True)
    flying.answer = None
    in_flight = send_up(s, sam, F.identity, "in flight when the node stopped")
    flying.wait_pushes(1)

    # ---- the node is killed, with that push in flight. What it kept:
    no_error(node, c)
    node.kill()
    wrong = {}
    for what, material, kind, hash, body, given in later["items"]:
        found = node.rows("SELECT kind, hash, body, stamp FROM items WHERE id = ?", (RNS.Identity.full_hash(material)[:16],))
        if not (len(found) == 1 and found[0][:3] == (kind, hash, body)
                and (found[0][3] == given if type(given) is bytes else pn_stamp_value(material, found[0][3]) >= given)):
            wrong[what] = found
    c.check("5.3", "what the node stores for a Distro message is in one place: the message without its stamp and without the mark, its "
                   "stamp as it came, whether it came with the mark, and when it arrived. Its id is the first 16 bytes of SHA-256 of "
                   "the message, or for a Distro Sync message (section 5.5) of the mark and the message together "
                   f"({len(later['items'])} messages looked up in the stopped node's store; the stock client's stamp is worth 13 or more)",
            not wrong, wrong)
    c.check("5.3", "LXMF does not keep a message RFed took: none of them is in LXMF's own message store, and the messages for other "
                   f"addresses are ({len(later['taken'])} and {len(later['kept'])} looked up by LXMF's id)",
            not any(node.lxmf_keeps(id) for id in later["taken"]) and all(node.lxmf_keeps(id) for id in later["kept"]),
            [[node.lxmf_keeps(id) for id in later["taken"]], [node.lxmf_keeps(id) for id in later["kept"]]])
    c.equal("5.2", "the node keeps one announce for a Distro, the last one accepted, with whether it holds a ratchet",
            node.rows("SELECT distro, announce, ratchet FROM announces ORDER BY distro"),
            sorted((distro.address, announce, int(ratchet)) for distro, (announce, ratchet) in later["announces"]))

    # ---- 6 days and 23 hours later
    node.age(6 * DAY + 23 * HOUR)
    node.shortened = {}
    mark = len(node.lines)
    node.start()
    sent = [f"Sent the announce of Distro {pretty(distro.address)}" for distro, _ in later["announces"]]
    c.check("5.2", "started again, the node sends each announce it keeps", all(logs(node, line, mark) for line in sent))
    own = len(node.wait_lines(f"Announced {pretty(node.hash)}", 3, mark, 3 * NETWORK_BOUND))
    c.check("5.2", "and not again with its own announces, of which it makes three meanwhile: a Distro's next is due 106 minutes "
                   "after its last", own >= 3 and all(len(node.log_lines(line, mark)) == 1 for line in sent), own)
    session, answer = fay.hello(node)
    c.equal("3.4", "a push of a Distro message in flight when the node was killed was never confirmed: the message is found queued at "
                   "the next start", [answer[4], session.pull()], [[[F.address, 1]], ([True, [in_flight], False], True)])
    crowd, its_devices, crowd_kept, crowd_sent = handed_in_often(node, c)
    session, answer = quin.hello(node)
    c.equal("10", "a queue entry lives 7 days: after 6 days and 23 hours the Distro message still waits", answer[4], [[Q.address, 1]])
    the_end(node, c, session)
    c.equal("5.2", "and of that Distro the node kept the stamped announce accepted last, not the one without a stamp that came after it "
                   "and told the same", node.rows("SELECT announce FROM announces WHERE distro = ?", (crowd.address,)), [(crowd_kept,)])

    # ---- 7 days and 1 hour
    node.age(2 * HOUR)
    mark = len(node.lines)
    node.start()
    c.check("5.2", "started again, the node sends the announce that had to wait", logs(node, crowd_sent, mark))
    for device in its_devices:      # the Distro has no part in what follows
        session, _ = device.hello(node)
        session.ask("/distro/unregister", crowd.address)
        session.close()
    session, answer = quin.hello(node)
    c.equal("10", "after 7 days and 1 hour it is gone, and the device's registration is as it was",
            [answer[4], session.pull(), answer[2]], [[], (NOTHING, False), [[Q.address, False]]])
    the_end(node, c, session)

    # ---- 29 days and 23 hours
    node.age(22 * DAY + 22 * HOUR)
    node.start()
    w, _ = wim.hello(node)
    s, _ = sam.hello(node)
    c.equal("10", "a stored Distro message lives 30 days: after 29 days and 23 hours the node still holds the Distro Sync message, "
                  "so it is answered [true]", s.ask("/distro/sync", synced(held, held_stamp)), [True])
    c.check("10", "and is handed on to no one again", w.quiet(0))
    session, _ = hal.hello(node)        # hal says hello here; yan and zoe say none after their first
    session.close()
    the_end(node, c, w)

    # ---- 30 days and 1 hour
    node.age(2 * HOUR)
    node.start()
    w, _ = wim.hello(node)
    s, _ = sam.hello(node)
    c.equal("10", "after 30 days and 1 hour the node holds it no longer, and it remembers the message's id: handed in again, the "
                  "Distro Sync message is answered [true]", s.ask("/distro/sync", synced(held, held_stamp)), [True])
    c.check("10", "and it is not stored or handed on again", w.quiet(0))
    the_end(node, c, w)

    # ---- 364 days and 23 hours
    node.age(334 * DAY + 22 * HOUR)
    mark = len(node.lines)
    node.start()
    s, _ = sam.hello(node)
    w, _ = wim.hello(node)
    s.ask("/distro/sync", synced(held, held_stamp))
    c.equal("10", "the id of a Distro message is forgotten 180 days after the message arrived: after 364 days and 23 hours the "
                  "Distro Sync message, handed in again, is taken as new and handed on", w.wait_pushes(1), [["/lxmf/delivery", held]])
    w.close()
    c.check("10", "a Distro registration lives one year from the device's last hello: after 364 days and 23 hours the address is still "
                  "a Distro Address here, and the node still sends the Distro's announce",
            same(s.ask("/channel/subscribe", [Z.address, False]), [False, "is_distro"])
            and logs(node, f"Sent the announce of Distro {pretty(Z.address)}", mark))
    before = send_up(s, sam, Y.identity, "sent after 364 days and 23 hours")
    c.check("10", "and a message for a Distro is still queued for a device that has said no hello since it registered",
            logs(node, not_given_live(yan, "a Distro message", Y.address), mark))
    the_end(node, c, s)

    # ---- 365 days and 1 hour
    node.age(2 * HOUR)
    mark = len(node.lines)
    node.start()
    s, _ = sam.hello(node)
    send_up(s, sam, Y.identity, "sent after 365 days and 1 hour")
    c.check("10", "after 365 days and 1 hour that device's registration has ended: a new message for the Distro is queued for the "
                  "device that said hello in between, and not for the other",
            logs(node, not_given_live(hal, "a Distro message", Y.address), mark)
            and not logs(node, not_given_live(yan, "a Distro message", Y.address), mark, QUIET))
    session, answer = yan.hello(node)
    c.equal("10", "its hello names no Distro; ending by expiry deleted nothing that waited for it",
            [answer[2], answer[4], session.pull()], [[], [[Y.address, 1]], ([True, [before], False], True)])
    session, answer = hal.hello(node)
    c.equal("3.2", "step 3: a hello renews everything the device has registered: the device that said hello in between is still "
                   "registered, the node still holds the Distro's announce, and both messages wait for it",
            [answer[2], answer[4]], [[[Y.address, True]], [[Y.address, 2]]])
    c.check("10", "a Distro's announce lives while a device is registered under the Distro: the Distro whose one registration has ended "
                  "is a Distro Address here no longer, and the node has sent its announce no more",
            same(s.ask("/channel/subscribe", [Z.address, False]), [True])
            and not node.log_lines(f"Sent the announce of Distro {pretty(Z.address)}", mark))
    the_end(node, c, session)
    c.equal("10", "(in the stopped node's store: of the announces it kept, the one whose Distro still has a device is left)",
            node.rows("SELECT distro FROM announces"), [(Y.address,)])


# ==============================================================================
# limits: the limits of section 10, where they meet Distro messages
# ==============================================================================

LIMITS = """
[storage]
limit_mb = 0.0015

[policy.default]
stamp_cost = 0
deferred_queue_limit = 5
deferred_pull_batch_limit = 3

[propagation]
propagation_stamp_cost_target = 13
propagation_stamp_cost_flexibility = 13
propagation_message_max_accepted_size = 2
"""


def limits(rig, c, cleanup):
    node = Node(rig, "limits", LIMITS)
    cleanup(node.stop)
    node.start()
    said = lxmf_says(propagation_address(node))
    c.check("8", "(this node's LXMF takes 2 kB a message, and its flexibility is as large as its cost: a stamp is worth enough "
                 "whatever it is worth)", said[3] == 2 and same(said[5][:2], [13, 13]), said)

    def of_size(to, size):
        """Bytes in the shape of an LXMF message for the address `to`, and 32 bytes for its stamp: `size` bytes in all."""
        message = to + os.urandom(size - 16 - 32)
        return message, message + os.urandom(32)

    def up(session, whole):
        return session.ask("/propagation/upload", [time.time(), [whole]])

    box, crate = Distro(rig, "box"), Distro(rig, "crate")
    member, watcher, sleeper, guest = Device("member"), Device("watcher"), Device("sleeper"), Device("guest")
    m = register(member, node, box, stay=True)
    w = register(watcher, node, box, stay=True)
    register(sleeper, node, box)
    g, _ = guest.hello(node)

    # ---- the size of a message: the node's LXMF limit
    nowhere = RNS.Destination.hash(RNS.Identity(), "lxmf", "delivery")
    c.equal("8", "/propagation/upload: a message as large as the node's LXMF limit with its stamp (2000 bytes here) is accepted, and "
                 "one byte more is refused [false, \"too_large\"]",
            [up(g, of_size(nowhere, 2000)[1]), up(g, of_size(nowhere, 2001)[1])], [[True], [False, "too_large"]])
    c.equal("5.5", "/distro/sync has the same limit: a Distro Sync message of 2001 bytes with its stamp is refused [false, \"too_large\"]",
            m.ask("/distro/sync", MARK + of_size(box.address, 2001)[1]), [False, "too_large"])
    c.equal("5.5", "(the size is looked at before who sends it: a device that is not registered under the Distro is told too_large as well)",
            g.ask("/distro/sync", MARK + of_size(box.address, 2001)[1]), [False, "too_large"])

    # ---- the node's storage: 1500 bytes
    c.equal("10", "limit_mb = 0.0015: a Distro message larger than all the node's storage is refused [false, \"failed\"], as a post is: "
                  "by /distro/sync, and by /propagation/upload",
            [m.ask("/distro/sync", MARK + of_size(box.address, 1600)[1]), up(g, of_size(box.address, 1600)[1])], [[False, "failed"]] * 2)
    c.check("10", "and none of it was handed on", w.quiet(0))
    mark = len(node.lines)
    received = upload_at_lxmf(propagation_address(node), of_size(box.address, 1600)[1])
    c.check("10", "at lxmf.propagation LXMF has no way to refuse a message, and its sender holds Reticulum's proof of the transfer "
                  "before the node looks at it. There the node drops such a message for a Distro, says so in its log, and hands "
                  "nothing on", received and logs(node, "A message for a Distro was dropped", mark) and w.quiet(0))
    for_guest = of_size(guest.address, 300)
    c.check("8", "and LXMF goes on as before: the next message that comes in the same way, for the Device Address of a device that "
                 "holds its link, is pushed to it",
            upload_at_lxmf(propagation_address(node), for_guest[1]) and same(g.wait_pushes(1), [["/lxmf/delivery", for_guest[0]]]))
    (a, a_whole), (b, b_whole), (d, d_whole) = [of_size(box.address, 632) for _ in range(3)]      # 600 bytes each in the store
    for whole in (a_whole, b_whole, d_whole):       # the third pushes the first out of the store
        up(g, whole)
    w.wait_pushes(3)
    up(g, d_whole)
    c.check("10", "when the store is full the oldest items are dropped to make room: a message the node still holds is not fanned out again",
            w.quiet(3))
    c.check("10", "and neither is one the store has dropped to make room: the node remembers its id (section 10). Handed in again "
                  "at /propagation/upload it is answered [true], as a message LXMF already has is, and it is not stored or fanned out",
            same(up(g, a_whole), [True]) and w.quiet(3))
    session, answer = sleeper.hello(node)
    c.equal("3.5", "nothing that waits for a device is lost when the store lets go of it: the device pulls each message whole, the "
                   "one the store has dropped among them", [answer[4], session.drain()], [[[box.address, 3]], [[[a, b, d], False, True]]])
    session.ask("/forget")
    session.close()

    # ---- one queue for a device, whatever waits in it
    X = channel("limits")
    both = Device("both")
    session = register(both, node, box, stay=True)
    session.ask("/channel/subscribe", [X, False])
    session.close()
    posts, messages = [f"post {n}".encode() for n in range(3)], [of_size(box.address, 200 + n) for n in range(4)]
    for n in range(4):
        if n < 3:
            g.ask("/channel/publish", [X, posts[n], None])
        up(g, messages[n][1])
    session, answer = both.hello(node)
    c.equal("10", "a device's queue limit (5 here) counts posts and Distro messages together: of 3 posts and 4 messages, queued in "
                  "turn, the 5 newest wait", answer[4], [[X, 2], [box.address, 3]])
    c.equal("10", "and each pull hands over its own kind", [session.drain(), session.drain(X)],
            [[[[message for message, _ in messages[1:]], False, True]], [[posts[1:], False, True]]])
    session.ask("/forget")
    session.close()

    # ---- a page of Distro messages
    reader = Device("reader")
    register(reader, node, box, crate)
    sent = [of_size(distro.address, 200 + n) for n, distro in enumerate((box, crate, box, crate, box))]
    for _, whole in sent:
        up(g, whole)
    session, answer = reader.hello(node)
    c.equal("10", "deferred_pull_batch_limit = 3 holds for /distro/pull: five messages of two Distros come in their order, in a page "
                  "of 3 and a page of 2", [sorted(answer[4]), session.drain()],
            [sorted([[box.address, 3], [crate.address, 2]]), [[[message for message, _ in sent[:3]], True, True],
                                                             [[message for message, _ in sent[3:]], False, True]]])
    the_end(node, c, session)


# ==============================================================================
# peers: section 8 between nodes. The node's LXMF beside a stock LXMF propagation node
# ==============================================================================

PEERS = """
[node]
announce_interval_minutes = 0.05

[policy.default]
stamp_cost = 0

[propagation]
propagation_stamp_cost_target = 13
"""


def peers_run(rig, c, cleanup):
    node = Node(rig, "peers", PEERS, outside=True, loglevel=7)     # log level 7: Reticulum says when it takes in a path
    cleanup(node.stop)
    node.start()
    peer = Peer(rig, node, "lxmf-node")                             # a stock LXMF propagation node, joined to the node
    cleanup(peer.stop)
    client = Outsider(rig, node, "lxmf-client", port=peer.port)     # a stock LXMF client, joined to that stock node alone
    cleanup(client.stop)
    need = 10       # the least a propagation stamp may be worth at both nodes: at the stock one LXMF's cost 13 less its own
                    # flexibility 3; at the node 13 less the node's 8 (section 8), 5

    family = Distro(rig, "family")
    there, away = Device("there"), Device("away")
    live = register(there, node, family, stay=True)     # holds its link
    hosting(node, away)                                 # holds none, and has a relay: it hosts its wake address
    session = register(away, node, family, stay=True)
    relay(session, away.alias)
    session.close()
    quiet = Device("quiet")                             # a third device of the Distro, whose registration here is silent
    hosting(node, quiet)                                # (section 7): it has a relay too, and holds its link
    still, _ = quiet.hello(node, active=False)
    answer = still.ask("/distro/register", family.registration(quiet))
    if not same(answer, [True]):
        raise TestFailure(f"quiet: /distro/register on a link whose hello was silent was answered {harness.brief(answer)}")
    relay(still, quiet.alias)

    # ---- the two find each other, as any two LXMF propagation nodes do
    c.check("8", "to other LXMF propagation nodes the node's LXMF is one of them: a stock one that hears the node's lxmf.propagation "
                 "announce makes the node its peer, and the node's LXMF makes that one its peer (LXMF's own autopeering, both ways)",
            peer.peered(propagation_address(node)) and logs(node, f"Peered with {pretty(peer.address)}", bound=Peer.LXMF_BOUND))

    # ---- a stock LXMF client hands the stock node five messages, and a device hands this node two on its link
    client.ask("use_node", address=peer.address.hex())
    mark = len(node.lines)
    texts = ["for the Distro, by way of another LXMF node", "for a device that holds its link, by way of another LXMF node",
             "for a device that holds no link, by way of another LXMF node", "for an address this node has no device for",
             "for a device whose registration is silent, by way of another LXMF node"]
    numbers = [client.send(to, text, key=key) for text, (to, key) in zip(texts, (
        (family.address, family.key), (there.address, there.identity.get_public_key()),
        (away.address, away.identity.get_public_key()), (client.address, client.key),
        (quiet.address, quiet.identity.get_public_key())))]
    stranger = RNS.Identity(create_keys=False)
    stranger.load_public_key(client.key)
    outward = there.message_to(stranger, "for the stock client, handed in on a device's link")
    inward = there.message_to(family.identity, "for the Distro, handed in on a device's link")
    for message in (outward, inward):
        answer = live.ask("/propagation/upload", upload(message, pn_stamp(message, at_least=need)))
        if not same(answer, [True]):
            raise TestFailure(f"/propagation/upload was answered {harness.brief(answer)}")
    live.wait_pushes(1)                                             # the device's own message for the Distro, fanned out at once
    sent = [client.wait_sent(number) for number in numbers]        # LXMF's ids of the five, as the stock node took them

    # ---- what LXMF's sync brings from the peer, RFed acts on as on any message LXMF takes in
    c.check("8", "LXMF at the stock node hands all five on to its peer, this node, by its own sync (an offer, then the messages "
                 "with their stamps, on LXMF's own schedule)", peer.handed(propagation_address(node), 5))
    pushes = live.wait_pushes(3)
    came = {transient_id(message): message for path, message in pushes if path == "/lxmf/delivery"}
    c.check("8", "case 1, from a peer: a message for a Distro Address that a stock LXMF client handed to another LXMF propagation node "
                 "comes to the node by LXMF's own sync between the two. The node takes it and hands it to the device registered under "
                 "the Distro that holds its link: /lxmf/delivery, the message as the client made it",
            sent[0] in came and family.read(came[sent[0]])[1] == texts[0], pushes)
    c.check("8", "case 2, from a peer: a message for the Device Address of a device that holds its link is pushed to it",
            sent[1] in came and there.read(came[sent[1]]) == texts[1], pushes)
    c.check("8", "case 3, from a peer: for a device registered here that holds no link, the node comes to where it wakes the device, "
                 "with the message known as an LXMF message for its Device Address",
            logs(node, not_given_live(away, "an LXMF message", away.address, "a wake is due for its 1 relay(s)"), mark))
    wakes = away.alias.wait_wakes(3)
    c.check("6.1", "and that device, which has a relay, is woken for each of the three that arrived while it held no link, whatever way "
                   "they came: the other device's message for the Distro, and from the peer a message for the Distro and one for its "
                   "Device Address. Each wake names this node and LXMF's id of its message",
            sorted(wake[1] for wake in wakes) == sorted([transient_id(inward), sent[0], sent[2]])
            and all(wake[0] == node.hash and wake[2] is None for wake in wakes) and away.alias.quiet(3), wakes)
    kept = [len(node.wait_lines(nothing_for(quiet, "a Distro message", family.address), 2, mark)),
            len(node.wait_lines(nothing_for(quiet, "an LXMF message", quiet.address), 1, mark))]
    unsent = still.quiet(0) and quiet.alias.quiet(0, 0)
    undecided = not node.log_lines(f"Not given live to {pretty(quiet.address)}", mark)
    answer = still.ask("/hello", SILENT)
    c.check("7.2", "what LXMF's own sync brings from another LXMF propagation node comes through the same place as what a device "
                   "hands in. For the Distro's third device, whose registration here is silent, which holds its link and has a "
                   "relay: both messages for the Distro, the other device's and the peer's, are kept and nothing more, and the "
                   "peer's message for its Device Address is held by LXMF and counted in position 5 of its hello. Nothing is "
                   "queued for it, nothing was pushed on its link, and it was not woken",
            kept == [2, 1] and unsent and undecided and same(answer[4:6], [[], 1]),
            [kept, unsent, undecided, answer[4:6], f"{len(still.pushes)} pushes, {len(quiet.alias.packets)} wakes"])
    session, answer = away.hello(node)
    c.equal("3.2", "that device's next hello: list 4 counts both messages for the Distro, the device's and the peer's, and position 5 "
                   "the LXMF message LXMF holds for its Device Address", answer[4:6], [[[family.address, 2]], 1])
    c.equal("5.4", "/distro/pull hands over both, oldest first", session.pull(), ([True, [inward, came.get(sent[0])], False], True))
    c.equal("8", "and /propagation/get the other, as LXMF's /get does",
            [session.ask("/propagation/get", [None, None]), away.read(session.ask("/propagation/get", [[sent[2]], None])[0])],
            [[sent[2]], texts[2]])
    session.close()

    # ---- and what a device hands this node, LXMF carries to its peers: all but what RFed took
    c.check("8", "a message that a device uploads on its link (/propagation/upload) for an address this node has no device for is "
                 "LXMF's like any other: LXMF syncs it to its peer, the stock LXMF node",
            peer.holds(transient_id(outward), within=Peer.LXMF_BOUND))
    fetched = client.fetch()
    client.received("for the stock client, handed in on a device's link")      # fails unless LXMF delivered it to the client
    c.equal("8", "where the stock client it is for fetches it with LXMF's own /get, together with the message it sent itself",
            [fetched, client.received(texts[3])], [2, True])
    c.check("5.3", "LXMF does not keep a message RFed took, so LXMF hands it to no peer: the stock node holds the device's message "
                   "for the stock client, and not its message for the Distro (handed in on the same link, a moment later)",
            not peer.holds(transient_id(inward)))
    c.equal("node", "the stock LXMF node and the stock LXMF client stop when they are told to", [client.stop()[-6:], peer.stop()[-6:]],
            ["exited", "exited"])
    the_end(node, c, live)

    # ---- in the stopped node's stores
    row = node.rows("SELECT kind, hash, body, stamp FROM items WHERE id = ?", (sent[0][:16],))
    c.check("5.3", "the Distro message that came from the peer is stored as any other, with the stamp LXMF's sync handed over with "
                   "it: the stock client's own, worth 13 or more",
            len(row) == 1 and row[0][:3] == (1, family.address, came.get(sent[0])) and pn_stamp_value(row[0][2], row[0][3]) >= 13, row)
    kept = [node.lxmf_keeps(id) for id in (sent[0], transient_id(inward), sent[1], sent[2], sent[4], sent[3], transient_id(outward))]
    c.equal("8", "LXMF's own store holds neither message for the Distro, and holds the other five: the three for this node's "
                 "devices (the one whose registration is silent among them), the one for an address it has no device for, and "
                 "the device's message for the stock client",
            kept, [False, False, True, True, True, True, True])


# ==============================================================================
# chat: section 8 between two nodes of this standard
# ==============================================================================

FLEXIBILITY_3 = """
[propagation]
propagation_stamp_cost_flexibility = 3
"""
# The stamp cost and its flexibility of LXMF 1.3.2, 22.5 and 3, the cost rounded up: a setting is a whole number.
LXMF_1_3 = """
[propagation]
propagation_stamp_cost_target = 23
propagation_stamp_cost_flexibility = 3
"""


def chat_run(rig, c, cleanup):
    """Section 8 between two nodes of this standard with LXMF's settings as the node sets them: each
    asks LXMF's cost of 16, with the node's flexibility of 8. A third node sets LXMF's flexibility to
    LXMF's own 3 in its [propagation] section, so that its LXMF asks 13, and a fourth has both as
    LXMF 1.3.2 has them, rounded up, so that it asks 20 (Appendix B, item 24). The other three join the first,
    whose LXMF makes them its peers by their announces:

        a device -- chat-a -- chat-b -- a device
                    |    |
               chat-c    chat-d

    A device at chat-a uploads a chat stamped at 8 for a device whose node is chat-b. LXMF at chat-a
    hands it to chat-b by its own sync, and the device there fetches it. LXMF hands it to chat-c and
    chat-d not. A chat stamped at 20, as a device of this standard stamps it, goes to all three.
    """
    a = Node(rig, "chat-a", listens=0, loglevel=6)      # log level 6: LXMF says what it hands a peer, and what it drops for one
    b = Node(rig, "chat-b", joins=[a], loglevel=5)      # log level 5: the node says what came for a device it could not give it to
    strict = Node(rig, "chat-c", FLEXIBILITY_3, joins=[a])
    newer = Node(rig, "chat-d", LXMF_1_3, joins=[a])
    for node in (a, b, strict, newer):
        cleanup(node.stop)
        node.start()
    to = {node: propagation_address(node) for node in (a, b, strict, newer)}
    said = [lxmf_says(to[node])[5][:2] for node in (a, b, strict, newer)]
    peered = [logs(a, f"Peered with {pretty(to[node])}", bound=Peer.LXMF_BOUND) for node in (b, strict, newer)]
    c.check("8", "two nodes with LXMF's settings as the node sets them each announce a stamp cost of 16 with a flexibility of 8 at "
                 "lxmf.propagation, a third whose [propagation] section sets LXMF's flexibility to 3 announces 16 with 3, and a "
                 "fourth on those of LXMF 1.3.2, rounded up to whole numbers, 23 with 3. LXMF at chat-a makes the "
                 "other three its peers by their announces, as any two LXMF propagation nodes do",
            same(said, [[16, 8], [16, 8], [16, 3], [23, 3]]) and all(peered), [said, peered])

    # ---- a chat stamped at 8, for a device whose node is chat-b
    sender, receiver = Device("a device at chat-a"), Device("a device whose node is chat-b")
    # Registered at chat-b by a subscription, so that it stays registered without its link (section 7.1);
    # it holds no link there from here on, and has no relay.
    subscribe(receiver, b, channel("chat/news"))
    up, _ = sender.hello(a)
    text = "a chat stamped at 8, for a device whose node is another"
    chat = sender.message_to(receiver.identity, text)
    id, marks = transient_id(chat), [len(a.lines), len(b.lines)]
    took = up.ask("/propagation/upload", upload(chat, pn_stamp(chat, exactly=8)))
    handed = logs(a, f"Syncing 1 messages to peer {pretty(to[b])} completed", marks[0], bound=Peer.LXMF_BOUND)
    came = logs(b, not_given_live(receiver, "an LXMF message", receiver.address, "no wake, the device has no relay"), marks[1])
    c.check("8", "a device uploads at chat-a, on its link, a chat for a device whose node is chat-b, with a stamp worth exactly 8, "
                 "and it is accepted. LXMF at chat-a hands it to chat-b by its own sync (an offer, then the message with its stamp, "
                 "on LXMF's own schedule), and LXMF at chat-b, asking 16 less 8, takes it: the device is registered at chat-b, "
                 "holds no link and has no relay, and chat-b says so", same(took, [True]) and handed and came, [took, handed, came])
    later, answer = receiver.hello(b)
    listed = later.ask("/propagation/get", [None, None])
    got = later.ask("/propagation/get", [[id], None])
    read = receiver.read(got[0]) if type(got) is list and got and type(got[0]) is bytes else harness.brief(got)
    c.check("8", "the device's next hello at chat-b counts in position 5 the one LXMF message LXMF there holds for its Device "
                 "Address, and /propagation/get lists it and hands it over, as LXMF's /get does: the chat as the other device made it",
            answer[5] == 1 and same(listed, [id]) and read == text, [answer[5], listed, read])
    later.close()
    dropped = [logs(a, f"Dropping unhandled message {pretty(id)} for peer {pretty(to[node])} since its stamp value is lower than "
                       f"peer requirement of {asks}", marks[0], bound=Peer.LXMF_BOUND) for node, asks in ((strict, 13), (newer, 20))]
    c.check("8", "to chat-c, whose LXMF asks 13 (16 less its flexibility of 3), and to chat-d, whose LXMF asks 20, LXMF at chat-a "
                 "does not hand the chat: it drops it from what it holds for that peer, and says so", all(dropped), dropped)

    # ---- a chat stamped at 20, for anyone on LXMF
    mark = len(a.lines)
    wide = sender.message_to(receiver.identity, "a chat stamped at 20, for a device at any propagation node")
    took = up.ask("/propagation/upload", upload(wide, pn_stamp(wide, at_least=20)))
    handed = [logs(a, f"Syncing 1 messages to peer {pretty(to[node])} completed", mark, bound=Peer.LXMF_BOUND) for node in (b, strict, newer)]
    c.check("8", "the same device uploads a chat with a stamp worth 20 or more, as a device of this standard makes it, and LXMF at "
                 "chat-a hands it to all three: chat-b, which asks 8, chat-c, which asks 13, and chat-d, which asks 20",
            same(took, [True]) and all(handed), [took, handed])

    # ---- the counts LXMF keeps, as LXMF at chat-a saved them when its program ended
    the_end(b, c)
    the_end(strict, c)
    the_end(newer, c)
    the_end(a, c, up)
    peers = a.lxmf_peers()
    counts = [[peer.get("offered"), peer.get("outgoing"), id in peer.get("handled_ids", []), id in peer.get("unhandled_ids", [])]
              for peer in (peers.get(to[node], {}) for node in (b, strict, newer))]
    kept = [[node.lxmf_keeps(of) for node in (b, strict, newer)] for of in (id, transient_id(wide))]
    c.check("8", "the counts LXMF keeps, as LXMF at chat-a saved them at its end: it offered chat-b 2 messages and handed it 2, the "
                 "first chat among those it counts chat-b has; it offered chat-c and chat-d 1 and handed it 1, the second chat, and "
                 "holds nothing more for them. LXMF's store at chat-b holds both chats, and chat-c's and chat-d's the second alone",
            counts == [[2, 2, True, False], [1, 1, False, False], [1, 1, False, False]] and kept == [[True, False, False], [True, True, True]],
            [counts, kept])


# ==============================================================================
# three-nodes: a node that stamps its announces, one that does not, and an
# old-version node
# ==============================================================================

# LXMF's peering cost is 18 at both nodes of this standard, as it is at the old-version node. At
# LXMF 1.3's own 23.2 a key in the old form took 59 to 303 s of one core of an M1 (REPORT.md point 307).
# LXMF takes each other propagation node for its peer from its announce, by its own autopeering, and
# no node is in `static_peers`: LXMF 1.3.2 never syncs with a node listed there whose identity
# Reticulum did not know when LXMF started (REPORT.md point 307).
THREE_NODES = """
[node]
name = {name}
announce_interval_minutes = 0.1

[propagation]
peering_cost = 18
{peering}"""

# Reticulum's switches for its network stamps (rfed/node.py, set_stamps). With all of them off the
# rig's Reticulum makes no stamp, checks none and hands an announce's app_data on whole, as the apps
# of Reticulum 1.5 do. UNDOCUMENTED: class attributes of RNS.Transport.
NO_STAMPS = ("STAMPS_ENABLED", "STAMPS_ENFORCED", "LR_STAMPS_ENFORCED", "STAMP_DESTINATIONS", "STAMP_PRS", "STAMP_LRS")



def take_unstamped(cleanup):
    """Until the run ends, the rig's Reticulum checks no network stamp: it would drop every announce of
    a program that makes none. It still stamps what it sends, and takes a stamp off an announce's
    app_data. UNDOCUMENTED: class attributes of RNS.Transport, which Reticulum 1.5 does not have."""
    checks = {name: getattr(RNS.Transport, name) for name in ("STAMPS_ENFORCED", "LR_STAMPS_ENFORCED")
              if hasattr(RNS.Transport, name)}

    def checks_as_saved():
        for name, value in checks.items():
            setattr(RNS.Transport, name, value)
    cleanup(checks_as_saved)
    for name in checks:
        setattr(RNS.Transport, name, False)


# A Python with Reticulum 1.5 and LXMF 1.1: the stock LXMF client of the old-version node runs on it.
OLD_PYTHON = os.environ.get("RFED_OLD_PYTHON")

# The old-version node's own settings for LXMF, as rust/rfed-nas.config has them: LXMF's propagation
# on, with autopeer; a peering cost of 18; the node of this standard as its LXMF peer; and its cost
# of 8 with a flexibility of 3, which LXMF's propagation stamps are asked at too.
OLD_NODE_LXMF = ("  lxmf_propagation = yes\n  lxmf_propagation_autopeer = yes\n",
                 "  peering_cost = 18\n  propagation_peers = {peer}\n",
                 "  stamp_cost = 8\n  stamp_flexibility = 3\n")


def one_value(data):
    """An announce's app_data read as the apps of Reticulum 1.5 read it, as one msgpack value: the
    value, and how many bytes follow it. Those apps read nothing from an app_data with any."""
    stream = io.BytesIO(data)
    value = umsgpack.unpack(stream)
    return value, len(data) - stream.tell()


def pushed(session, item, bound):
    """Whether the node pushes `item`, [path, data], on the device's link within `bound` seconds."""
    with session.pushed:
        return session.pushed.wait_for(lambda: item in session.pushes, bound)


def pushed_reading(session, device, text, bound):
    """Whether the node pushes on the device's link, within `bound` seconds, an LXMF message that the
    device reads as `text`."""
    def came():
        for path, data in list(session.pushes):
            try:
                if path == "/lxmf/delivery" and device.read(data) == text:
                    return True
            except Exception:       # a message for a Distro, which the device's own key does not open
                continue
        return False
    with session.pushed:
        return session.pushed.wait_for(came, bound)


def lxmf_address(node):
    """The lxmf.propagation address of a node given its identity before its start (Node.make_identity)."""
    return RNS.Destination.hash(RNS.Identity.from_file(os.path.join(node.folder, "identity")), "lxmf", "propagation")


def both_forms_run(rig, c, cleanup):
    """A node with --unstamped-too. The rig's own Reticulum stands for the apps of Reticulum 1.5, as in
    three-nodes: it makes no stamp and checks none, and reads an announce's app_data whole. A stock
    Reticulum 1.6.2 with its checks on (tests/outsider.py) joins the node as well."""
    saved = {name: getattr(RNS.Transport, name) for name in NO_STAMPS}
    for name in NO_STAMPS:
        setattr(RNS.Transport, name, False)
    cleanup(lambda: [setattr(RNS.Transport, name, value) for name, value in saved.items()])
    done = subprocess.run([sys.executable, "-m", "rfed", "--unstamped-too", "--no-stamp-announces"], cwd=harness.REPO,
                          capture_output=True, text=True, timeout=START_BOUND)
    c.check("node", "--unstamped-too with --no-stamp-announces is refused", done.returncode == 2 and "--unstamped-too" in done.stderr,
            [done.returncode, done.stderr.strip()[-200:]])

    node = Node(rig, "both-forms", listens=0, options=["--unstamped-too"]).make_identity()
    cleanup(node.stop)
    node.start()
    addresses = {"rfed.link": node.hash, "lxmf.propagation": propagation_address(node)}
    # LXMF announces 20 seconds after it is asked to, and the node asks it once its own second announce is out.
    bound = 30 + LXMF.LXMRouter.NODE_ANNOUNCE_DELAY + NETWORK_BOUND

    def left_over(name):
        """Of each announce of the address the rig has taken in, the bytes after its one msgpack value."""
        return [one_value(data)[1] for _, address, _, data in rig.heard + rig.heard_else if address == addresses[name]]

    def announced(count):
        """`left_over` of both addresses, once the rig has `count` announces of each."""
        rig.wait_other(addresses["lxmf.propagation"], count, bound, "the node's lxmf.propagation announce")
        return [left_over("rfed.link"), left_over("lxmf.propagation")]
    first = announced(3)
    # A stamp at 8 bits takes a millisecond, so the rfed.link's second announce comes within the same second as its
    # first, and Reticulum takes an announce in only if it was made in a later one.
    c.check("2", "at its first start the node has no stamps. It announces its rfed.link without one, and then, its stamps made, both its "
                 "addresses with 18 bytes after the msgpack value and once more without them. LXMF's own first announce, 20 seconds "
                 "after its start, has none either", first[0] in ([0, 18, 0], [0, 0]) and first[1] == [18, 0, 0], first)
    stock = Outsider(rig, None, "both-forms-stock", ports=[node.listens])
    cleanup(stock.stop)
    missed = [stock.finds(address) for address in addresses.values()]
    c.check("node", "a stock Reticulum 1.6.2 with its checks on that joins later, and asks for the paths, gets none: the node answers "
                    "without a stamp", not any(missed), missed)

    node.stop()
    node.write_settings("[node]\n  announce_interval_minutes = 0.5\n")
    node.start()
    heard = []
    for address in addresses.values():
        try:
            heard.append(bool(stock.heard(address, 60 + bound)))
        except TestFailure:
            heard.append(False)
    found = [stock.finds(address) for address in addresses.values()]
    c.check("node", "it hears the next announces of both addresses, and holds a path to each", all(heard) and all(found), [heard, found])
    then = [left[len(before):] for left, before in zip(announced(len(first[1]) + 2), first)]
    c.check("2", "the node's later starts find the stamps Reticulum kept: each announce with one comes first and one without it after",
            all(left[:2] == [18, 0] for left in then), then)


def three_nodes_run(rig, c, cleanup):
    """Two nodes of this standard on Reticulum 1.6.2 and an old-version node (section 11), and the
    node's three options for Reticulum's network stamps and the form of LXMF's peering keys.
    three-stamped runs with none of them: it stamps its announces, and its LXMF makes its peering
    keys in LXMF 1.3's form. three-unstamped runs with --no-stamp-announces, as a node for the apps
    of Reticulum 1.5 does, and with --old-peering-keys, as a node with an old-version node among its
    LXMF peers does. Both take in what comes without a stamp, the default. The rig's own Reticulum
    stands for the apps of Reticulum 1.5 here: it makes no stamp and checks none. A stock Reticulum
    1.6.2 with its checks on and a stock LXMF client (tests/outsider.py) joins both nodes of this
    standard, three-unstamped through a tap that keeps what passes. The old-version node is the
    program RFed-rust builds (RealOldNode), with LXMF's settings as rust/rfed-nas.config has them,
    and a stock LXMF client on Reticulum 1.5 and LXMF 1.1 joins it and sends and fetches through it.
    So does a stock LXMF client on Reticulum 1.6.2 and LXMF 1.3.2 whose Reticulum takes in announces
    without a stamp (tests/outsider.py, --takes-unstamped), which stamps in LXMF 1.3's newer form:

             the rig: a device at each node of this standard
                |                  |                  |
            three-old ---- three-unstamped ---- three-stamped
              |     \\              |                  |
       LXMF 1.1    LXMF 1.3.2      tap                 |
        client     client             \\               /
                                   stock Reticulum 1.6.2

    three-unstamped lists both other nodes as its peers. Its LXMF takes each for its peer from its
    lxmf.propagation announce, by LXMF's own autopeering. The old-version node lists
    three-unstamped's lxmf.propagation as its LXMF peer. The nodes of this standard and the stock
    Reticulum make and check their stamps at 8 bits, as every Reticulum of the checks does
    (tests/harness.py). The stock LXMF client of the stock Reticulum sends through three-stamped,
    whose LXMF has three-unstamped's alone for its peer, so its messages reach the old-version
    node through three-unstamped.
    """
    # ---- a Reticulum or an LXMF without one of the attributes the node sets
    lacking = Node(rig, "three-lacking")
    stopped = []
    for missing in ("RNS.Transport.LR_STAMPS_ENFORCED", "LXMF.LXStamper.WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY"):
        short = f"import RNS, LXMF, rfed.__main__; del {missing}; rfed.__main__.main()"
        try:
            done = subprocess.run([sys.executable, "-u", "-c", short, "--config", lacking.folder, "--rnsconfig", lacking.rnsconfig],
                                  cwd=harness.REPO, capture_output=True, text=True, timeout=START_BOUND)
            stopped.append([done.returncode != 0 and f"has no {missing}" in done.stderr and "is up" not in done.stdout,
                            done.returncode, done.stderr.strip()[-300:]])
        except subprocess.TimeoutExpired:
            stopped.append([False, "the program kept running"])
    c.check("node", "a Reticulum that has no RNS.Transport.LR_STAMPS_ENFORCED, one of the switches the node sets for its options, "
                    "stops the node at its start, as does an LXMF that has no LXMF.LXStamper.WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY, "
                    "which the node reads for --old-peering-keys. The node says which", all(each[0] for each in stopped), stopped)

    # ---- what the old-version node and its client need on this machine
    built = RealOldNode.built()
    c.check("11", f"the old-version node is built on this machine, at {RealOldNode.PROGRAM}, and RFED_OLD_PYTHON names the Python "
                  f"its client runs on", built is not None and OLD_PYTHON is not None, [built, OLD_PYTHON])
    if built is None or OLD_PYTHON is None:
        return

    # ---- the three nodes, with the rig's Reticulum as the apps of Reticulum 1.5
    saved = {name: getattr(RNS.Transport, name) for name in NO_STAMPS}

    def stamps_as_saved():
        for name, value in saved.items():
            setattr(RNS.Transport, name, value)
    cleanup(stamps_as_saved)
    for name in NO_STAMPS:
        setattr(RNS.Transport, name, False)
    # Log level 6: LXMF says what it hands a peer, and why it hands a peer nothing.
    stamped = Node(rig, "three-stamped", listens=0, loglevel=6).make_identity()
    old = RealOldNode(rig, "three-old", listens=3)
    unstamped = Node(rig, "three-unstamped", listens=1, joins=[stamped, old], loglevel=6,
                     options=["--no-stamp-announces", "--old-peering-keys"]).make_identity()
    node_lines, peering_lines, policy_lines = OLD_NODE_LXMF
    old.settings(node_lines, peering_lines.format(peer=lxmf_address(unstamped).hex()), policy_lines)
    cleanup(old.stop)
    old.start("--announce-interval", "0.1")        # it announces every 6 seconds
    to_old = RNS.Destination.hash(old.identity, "lxmf", "propagation")
    stamped.write_settings(THREE_NODES.format(name="stamped", peering=listing(unstamped.hash, only=True)))
    unstamped.write_settings(THREE_NODES.format(name="unstamped", peering=listing(stamped.hash, old.old, only=True)))
    for node in (stamped, unstamped):
        cleanup(node.stop)
        node.start()
    to = {node: propagation_address(node) for node in (stamped, unstamped)}
    said = [logs(node, f"Network stamps: the node's announces carry {carry}, and an announce, path request or link request "
                       f"without one is taken in") for node, carry in ((stamped, "one"), (unstamped, "none"))]
    said += [logs(node, f"LXMF's peering keys: made over a workblock of {rounds} rounds") for node, rounds in ((stamped, 0), (unstamped, 25))]
    c.check("node", "each node says at its start what its Reticulum does with network stamps, and how its LXMF makes peering keys: "
                    "three-stamped's announces carry a stamp and three-unstamped's none, both take in what comes without one, and "
                    "three-unstamped's LXMF makes its keys in the old form, over a workblock of 25 rounds", all(said), said)

    # ---- a device at each node of this standard, and the client of the old-version node
    club = Distro(rig, "three/club")
    ann, bea = Device("ann, at three-unstamped"), Device("bea, at three-stamped")
    sa, sb = register(ann, unstamped, club, stay=True), register(bea, stamped, club, stay=True)
    client = Outsider(rig, None, "three-old-client", port=old.listens, python=OLD_PYTHON)
    cleanup(client.stop)
    c.check("node", "the client of the old-version node is a stock LXMF client on Reticulum 1.5 and LXMF 1.1",
            client.versions[0].startswith("1.5.") and client.versions[1].startswith("1.1."), client.versions)
    client.ask("use_node", address=to_old.hex())
    for_ann = "a chat from the client of the old-version node, for ann at three-unstamped"
    number = client.send(ann.address, for_ann, key=ann.identity.get_public_key())

    # ---- their announces, as the apps of Reticulum 1.5 read them
    for node in (stamped, unstamped):
        rig.wait_other(to[node], 1, Outsider.STOCK_BOUND, f"{node.name}'s lxmf.propagation announce")

    def as_read(node):
        """Of each announce of the node's rfed.link and lxmf.propagation the rig took in, in order:
        [which address, the bytes after its one msgpack value, the first of them]."""
        found = []
        for _, address, _, data in rig.heard + rig.heard_else:
            if address in (node.hash, to[node]):
                _, left = one_value(data)
                found.append(["rfed.link" if address == node.hash else "lxmf.propagation", left, data[-left] if left else None])
        return found
    plain, stamped_read = as_read(unstamped), as_read(stamped)
    both = {"rfed.link", "lxmf.propagation"}
    c.check("2", f"each of the {len(plain)} announces of three-unstamped's rfed.link and lxmf.propagation that the rig took in, "
                 f"with its app_data whole as the apps of Reticulum 1.5 get it, holds exactly one msgpack value, which takes every byte",
            {kind for kind, _, _ in plain} == both and all(left == 0 for _, left, _ in plain), plain)
    c.check("2", f"each of the {len(stamped_read)} of three-stamped's holds 18 bytes after that value, the first 0xC1: the stamp "
                 f"Reticulum 1.6 adds, which those apps read as part of the app_data",
            {kind for kind, _, _ in stamped_read} == both and all(left == 18 and first == 0xC1 for _, left, first in stamped_read),
            stamped_read)

    # ---- a stock Reticulum 1.6.2 with its checks on
    tap = Tap(rig, unstamped, "three-unstamped-tap", keeps=True)
    cleanup(tap.stop)
    stock = Outsider(rig, None, "three-stock", ports=[tap.listens, stamped.listens])
    cleanup(stock.stop)

    def hears(address):
        try:
            stock.heard(address, Outsider.STOCK_BOUND)
            return True
        except TestFailure:
            return False
    found = [stock.finds(stamped.hash), stock.finds(to[stamped])]
    heard = [hears(stamped.hash), hears(to[stamped])]
    c.check("node", "a stock Reticulum 1.6.2 with its checks on, joined to both nodes of this standard, takes three-stamped's "
                    "announces in: asked for the path to its rfed.link and to its lxmf.propagation, it holds one to each, and it hears "
                    "both announced", all(found) and all(heard), [found, heard])
    missed = [stock.finds(unstamped.hash), stock.finds(to[unstamped])]
    quiet = [stock.hears_none(unstamped.hash, IDLE), stock.hears_none(to[unstamped], 0.1)]
    passed = [[address == unstamped.hash, response] for address, response, _, _ in announces_in(tap.packets(1))
              if address in (unstamped.hash, to[unstamped])]
    counts = [passed.count([link, response]) for link in (True, False) for response in (False, True)]
    c.check("node", f"and it takes none of three-unstamped's in. Asked for the same two paths, it holds neither, though the tap saw "
                    f"the node answer for each address ({counts[1]} and {counts[3]} answers). It hears neither address announced, "
                    f"though {counts[0]} announces of the rfed.link and {counts[2]} of the lxmf.propagation passed the tap toward it. "
                    f"Reticulum takes an answer to its own path request in however many announces have come before it, so the "
                    f"missing stamp is what keeps it out",
            not any(missed) and all(quiet) and min(counts) >= 1, [missed, quiet, counts])

    # ---- a Distro message and a chat each way, between a device at either node of this standard
    d1 = ann.message_to(club.identity, "a Distro message, made at the node whose announces carry no stamp")
    d2 = bea.message_to(club.identity, "a Distro message, made at the node whose announces carry one")
    took_both = [sa.ask("/propagation/upload", upload(d1, pn_stamp(d1, at_least=8))),
                 sb.ask("/propagation/upload", upload(d2, pn_stamp(d2, at_least=8)))]
    crossed = [pushed(sb, ["/lxmf/delivery", d1], NEXT_ROUND), pushed(sa, ["/lxmf/delivery", d2], NEXT_ROUND)]
    c.check("9", "a message for a Distro that a device uploads at either node reaches the device at the other by node peer sync, "
                 "each way, pushed on its link with /lxmf/delivery", all_are(took_both, [True]) and all(crossed), [took_both, crossed])
    c1 = ann.message_to(bea.identity, "a chat from ann at three-unstamped, for bea at three-stamped")
    c2 = bea.message_to(ann.identity, "a chat from bea at three-stamped, for ann at three-unstamped")
    took_both = [sa.ask("/propagation/upload", upload(c1, pn_stamp(c1, exactly=8))),
                 sb.ask("/propagation/upload", upload(c2, pn_stamp(c2, exactly=8)))]
    crossed = [pushed(sb, ["/lxmf/delivery", c1], Peer.LXMF_BOUND), pushed(sa, ["/lxmf/delivery", c2], Peer.LXMF_BOUND)]
    c.check("8", "a chat stamped at 8 that a device uploads at either node, for the device at the other, reaches it by LXMF's own "
                 "sync, each way, pushed on its link with /lxmf/delivery. three-unstamped's LXMF makes its peering key in the old "
                 "form, and three-stamped's LXMF takes it", all_are(took_both, [True]) and all(crossed), [took_both, crossed])

    # ---- 11: three-unstamped and the old-version node
    rounds = logs(unstamped, f"A round with old-version node {pretty(old.old)} worked", 0, NEXT_ROUND)
    taken = logs(old, f"[sync] new peer: {unstamped.old.hex()}", 0, NEXT_ROUND)
    c.check("11", "three-unstamped and the old-version node are peers in section 11: three-unstamped runs its rounds with the "
                  "rfed.node address it lists, and a round works, and the old-version node takes three-unstamped for a peer from "
                  "its rfed.node announce", rounds and taken, [rounds, taken])

    # ---- 8: LXMF's own sync each way between three-unstamped and the old-version node
    key_made = logs(old, f"[lxmf.prop] peering key generated for {lxmf_address(unstamped).hex()}", 0, Peer.LXMF_BOUND)
    updated = logs(unstamped, f"Peered with {RNS.prettyhexrep(to_old)}", 0, NETWORK_BOUND)
    refused = unstamped.log_lines("Could not validate propagation node announce data")
    c.check("8", "each node's LXMF takes the other for its peer from its lxmf.propagation announce. The old-version node reads "
                 "three-unstamped's, which LXMF 1.3.2 makes with 8 fields, and makes its peering key at 18. LXMF 1.3.2 at "
                 "three-unstamped takes the old-version node's, whose metadata must name the program and its version, and "
                 "refuses no announce", key_made and updated and not refused, [key_made, updated, tails(refused[-1:])])
    sent = client.wait_sent(number)
    reached = pushed_reading(sa, ann, for_ann, Peer.LXMF_BOUND)
    c.check("8", "a chat that the client of the old-version node stamps at that node's 8 and hands it, for ann at "
                 "three-unstamped, reaches her: the old-version node's LXMF hands it on to three-unstamped's, which pushes it on "
                 "her link with /lxmf/delivery", reached, [sent.hex(), len(sa.pushes)])
    # LXMF offers a peer only what comes after it became one: it queues a message for the peers it has
    # when the message comes (LXMRouter.flush_peer_distribution_queue). So ann's chat for the client
    # goes up once three-unstamped's LXMF has taken the old-version node for its peer.
    stranger = RNS.Identity(create_keys=False)
    stranger.load_public_key(client.key)
    from_ann = "a chat from ann at three-unstamped, for the client of the old-version node"
    for_client = ann.message_to(stranger, from_ann)
    at_unstamped, at_old = len(unstamped.lines), len(old.lines)
    took = sa.ask("/propagation/upload", upload(for_client, pn_stamp(for_client, exactly=8)))
    handed = logs(unstamped, f"messages to peer {RNS.prettyhexrep(to_old)} completed", at_unstamped, Peer.LXMF_BOUND)
    # The sync is complete at three-unstamped before the old-version node has weighed the messages'
    # stamps and stored them, and the client fetches once. The old-version node says when it has:
    # "[lxmf.prop] processed 2 msgs: 2 stored, 0 streamed, 0 notified, 0 bad-stamp, from peer <address>".
    stored = logs(old, f"bad-stamp, from peer {lxmf_address(unstamped).hex()}", at_old, NETWORK_BOUND)
    fetched = came = None
    try:
        fetched = client.fetch()
        client.received(from_ann)
        came = True
    except TestFailure as failure:
        came = str(failure)[:200]
    c.check("8", "a chat stamped at 8 that ann uploads at three-unstamped for the client of the old-version node reaches it: "
                 "three-unstamped's LXMF hands it on to the old-version node's, in a sync whose peering key is in the old form, "
                 "the old-version node stores it, and the client fetches it there",
            same(took, [True]) and handed and stored and came is True, [took, handed, stored, fetched, came])

    # ---- 8: LXMF 1.3's newer form of the propagation stamp at the old-version node
    # LXMF 1.3 stamps a message for a propagation node over the message's hash itself, and takes a stamp
    # in that form or in LXMF 1.1's form of 1000 rounds. The old-version node must take either too: a
    # peer that hands it a message whose stamp it refuses is held off for 180 seconds, and the message
    # is dropped, though the peer counts it as handed over.
    def kept_at_old(transient_id):
        """Of the message the old-version node stores under this transient id: [its stamp's worth in the
        newer form, its worth in the older form, the worth its file is named with]. None if none is stored."""
        store = os.path.join(old.folder, "lxmf_propagation", "messagestore")
        for name in os.listdir(store):
            if name.startswith(transient_id.hex() + "_"):
                with open(os.path.join(store, name), "rb") as file:
                    whole = file.read()
                hash, stamp = RNS.Identity.full_hash(whole[:-32]), whole[-32:]
                return [zeros(hash, stamp), zeros(workblock(hash, 1000), stamp), int(name.rsplit("_", 1)[1])]
        return None

    def fetched_by(outsider, content):
        """Whether the stock client fetches a message with this content: [how many came, True or why not]."""
        fetched = None
        try:
            fetched = outsider.fetch()
            outsider.received(content)
            return [fetched, True]
        except TestFailure as failure:
            return [fetched, str(failure)[:200]]

    # The stock client of Reticulum 1.6.2 sends through three-stamped. Its LXMF stamps the chat in the
    # newer form, at three-stamped's cost of 16. Three-stamped's LXMF hands it on to three-unstamped's,
    # three-unstamped's to the old-version node's, and the client of the old-version node fetches it.
    stock.ask("use_node", address=to[stamped].hex())
    probe = "a chat from the stock LXMF 1.3.2 client, through three-stamped and three-unstamped, for the client of the old-version node"
    at_stamped, at_unstamped, at_old = len(stamped.lines), len(unstamped.lines), len(old.lines)
    probe_id = stock.wait_sent(stock.send(client.address, probe, key=client.key))
    passed_on = [logs(stamped, f"messages to peer {RNS.prettyhexrep(to[unstamped])} completed", at_stamped, Peer.LXMF_BOUND),
                 logs(unstamped, f"messages to peer {RNS.prettyhexrep(to_old)} completed", at_unstamped, Peer.LXMF_BOUND)]
    stored = logs(old, f"0 bad-stamp, from peer {lxmf_address(unstamped).hex()}", at_old, NETWORK_BOUND)
    kept = kept_at_old(probe_id)
    came = fetched_by(client, probe)
    c.check("8", "a chat that a stock LXMF 1.3.2 client sends through three-stamped, its stamp in LXMF 1.3's newer form at "
                 "three-stamped's 16, reaches the old-version node through three-unstamped, by LXMF's own sync at each step. The "
                 "old-version node takes its stamp and stores it, under the more of the stamp's worth in its two forms, and the "
                 "client of the old-version node fetches it there",
            all(passed_on) and stored and kept is not None and kept[0] >= 16 and kept[2] == max(kept[:2]) and came[1] is True,
            [probe_id.hex(), passed_on, stored, kept, came])

    # A message the old-version node refused would hold off three-unstamped's next transfer to it: the
    # old-version node turns away its offers for 180 seconds, and three-unstamped's LXMF 1.3.2 then waits
    # 300 before it offers again. Both are longer than the bound here.
    again = "a second chat from ann at three-unstamped, for the client of the old-version node"
    for_client = ann.message_to(stranger, again)
    at_unstamped, at_old = len(unstamped.lines), len(old.lines)
    took = sa.ask("/propagation/upload", upload(for_client, pn_stamp(for_client, exactly=8)))
    handed = logs(unstamped, f"messages to peer {RNS.prettyhexrep(to_old)} completed", at_unstamped, Peer.LXMF_BOUND)
    stored = logs(old, f"0 bad-stamp, from peer {lxmf_address(unstamped).hex()}", at_old, NETWORK_BOUND)
    came = fetched_by(client, again)
    held_off = [line for node in (old, unstamped, stamped) for line in node.log_lines("throttled")]
    c.check("8", "and no peer is held off: the old-version node takes three-unstamped's next transfer, a chat ann uploads for "
                 "its client, at LXMF's next sync, and the client fetches it. No node logs a hold-off in the whole run",
            same(took, [True]) and handed and stored and came[1] is True and not held_off,
            [took, handed, stored, came, tails(held_off[-2:])])

    # A stock LXMF 1.3.2 client on Reticulum 1.6.2 can use the old-version node as its propagation node
    # only if its Reticulum takes in the node's announce, which carries no network stamp
    # (tests/outsider.py, --takes-unstamped). Its LXMF stamps in the newer form, at the node's 8, and
    # the old-version node hands the chat to three-unstamped's LXMF, which takes a stamp worth 8 or more.
    direct = Outsider(rig, None, "three-old-stock", port=old.listens, takes_unstamped=True)
    cleanup(direct.stop)
    c.check("node", "the second client of the old-version node is a stock LXMF client on Reticulum 1.6.2 and LXMF 1.3.2, whose "
                    "Reticulum takes in announces without a network stamp",
            direct.versions == ["1.6.2", "1.3.2"] and direct.takes_unstamped is True, [direct.versions, direct.takes_unstamped])
    heard_old = None
    try:
        heard_old = direct.heard(to_old, Outsider.STOCK_BOUND)[2]
    except TestFailure as failure:
        heard_old = str(failure)[:200]
    direct.ask("use_node", address=to_old.hex())
    for_ann = "a chat from the stock LXMF 1.3.2 client of the old-version node, for ann at three-unstamped"
    at_old = len(old.lines)
    direct_id = None
    try:
        direct_id = direct.wait_sent(direct.send(ann.address, for_ann, key=ann.identity.get_public_key()))
    except TestFailure as failure:
        direct_id = str(failure)[:200]
    logs(old, "bad-stamp, from", at_old, NETWORK_BOUND)
    taken = [line for line in old.log_lines("bad-stamp, from", at_old) if "1 stored" in line and "0 bad-stamp" in line]
    kept = kept_at_old(direct_id) if isinstance(direct_id, bytes) else None
    reached = pushed_reading(sa, ann, for_ann, Peer.LXMF_BOUND)
    c.check("8", "a stock LXMF 1.3.2 client that uses the old-version node as its propagation node, its stamp in LXMF 1.3's newer "
                 "form at the node's 8, has its chat taken there: LXMF says it was propagated, and the node stores it under the more "
                 "of the stamp's worth in its two forms. The node's LXMF hands it on to three-unstamped's, which takes a stamp worth "
                 "8 or more, and three-unstamped pushes it on ann's link with /lxmf/delivery",
            isinstance(direct_id, bytes) and len(taken) == 1 and kept is not None and kept[0] >= 8 and kept[2] == max(kept[:2])
            and reached,
            [heard_old, direct_id.hex() if isinstance(direct_id, bytes) else direct_id, tails(taken), kept, reached])
    the_end(unstamped, c, sa)
    the_end(stamped, c, sb)


# ==============================================================================
# wakes: section 6
# ==============================================================================

WAKES = """
[policy.default]
stamp_cost = 0

[propagation]
propagation_stamp_cost_target = 13
propagation_stamp_cost_flexibility = 13
"""


def hand_up(session, message):
    """Upload one message on the device's link. At the nodes of these runs LXMF's flexibility is as
    large as its cost, so a stamp is worth enough whatever it is worth. The stamp is still made to be
    worth 1 or more: LXMF 1.1.1 names the file of a message whose stamp is worth 0 without the worth,
    and at its next start it indexes only the files whose names have one, so such a message is in
    LXMF's folder and not in its store once the node has been started again. Returns the message."""
    answer = session.ask("/propagation/upload", upload(message, pn_stamp(message, at_least=1)))
    if not same(answer, [True]):
        raise TestFailure(f"{session.device.name}: /propagation/upload was answered {harness.brief(answer)}")
    return message


def fetch(session):
    """Fetch every message LXMF holds for the caller, as an LXMF client does it with LXMF's /get: ask
    what there is, ask for it, and say what it now has, so that LXMF deletes it."""
    ids = session.ask("/propagation/get", [None, None])
    if not ids:
        return []
    messages = session.ask("/propagation/get", [ids, None])
    session.ask("/propagation/get", [None, ids])
    return messages


def in_order(rows):
    """The rows of the hello's list 3, in one order: by wake address, the relay with no bridge first."""
    return sorted(rows, key=lambda row: (row[0], row[1] or b""))


def wakes_run(rig, c, cleanup):
    # Reticulum's log level 7 at this node: there it says when it takes in a path, which is what
    # the checks wait for before they expect a wake to leave.
    node = Node(rig, "wakes", WAKES, outside=True, loglevel=7)
    cleanup(node.stop)
    node.start()
    bridge = Bridge(rig, node, "bridge")        # a stand-in for a push bridge (tests/bridge.py)
    cleanup(bridge.stop)
    node.learns_path(bridge.address)

    relays(node, c, bridge)
    the_table(node, c)
    through_a_bridge(node, c, bridge)
    no_path(node, c, cleanup)
    replaced_link(node, c)
    how = bridge.stop()
    c.check("node", "the stand-in bridge stops when it is told to", how.endswith("exited"), how)
    relay_lifetimes(rig, node, c)


def relays(node, c, bridge):
    rig = node.rig
    device = Device("relays")
    alias, second, third = Alias(rig, "an alias"), Alias(rig, "a second alias"), Alias(rig, "a third alias")
    key, wake_address = alias.key, alias.address
    session, answer = device.hello(node)
    c.equal("3.2", "list 3 of the hello is empty for a device with no relay", answer[3], [])

    def listed():
        return in_order(session.ask("/hello", HELLO)[3])

    # ---- 6.2 /notify/register
    forms = [None, key, [key], [key, None, None], [key[:63], None], [key + b"\x00", None], [key.hex(), None], [None, None],
             [key, b"short"], [key, bridge.address + b"\x00"], [key, bridge.address.hex()], [key, False], {"alias": key, "bridge": None}]
    answers = [session.ask("/notify/register", data) for data in forms]
    c.check("6.2", f"/notify/register: data that is not [bin(64) alias public key, bin(16) bridge or nil] is refused "
                   f"[false, \"invalid\"] ({len(forms)} forms)", all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))
    c.equal("6.2", "the alias is never the device's own identity: a device that names its own key as its alias is refused "
                   "[false, \"invalid\"] (how this build reads it), straight and through a bridge",
            [session.ask("/notify/register", [device.identity.get_public_key(), None]),
             session.ask("/notify/register", [device.identity.get_public_key(), bridge.address])], [[False, "invalid"]] * 2)
    c.equal("6.2", "64 bytes that are no key, so that nothing can be encrypted to them, are refused [false, \"invalid\"] (how this "
                   "build reads it; 2 cases)",
            [session.ask("/notify/register", [bytes(64), None]), session.ask("/notify/register", [bytes(32) + key[32:], bridge.address])],
            [[False, "invalid"]] * 2)
    c.equal("6.2", "none of them registered anything", listed(), [])

    c.equal("6.2", "/notify/register [alias public key, nil] is answered [true]", session.ask("/notify/register", [key, None]), [True])
    c.equal("3.2", "list 3 of the hello names the relay as [wake address, nil]; the wake address is rfed.notify under the alias",
            listed(), [[RNS.Destination.hash(alias.identity, "rfed", "notify"), None]])
    c.equal("6.2", "a relay registered twice is answered [true], and stays one relay",
            [session.ask("/notify/register", [key, None]), listed()], [[True], [[wake_address, None]]])
    c.equal("6.2", "a device may register both: the same alias through a bridge is a second relay, [wake address, bridge]",
            [session.ask("/notify/register", [key, bridge.address]), listed()],
            [[True], [[wake_address, None], [wake_address, bridge.address]]])

    # ---- the limit
    four = in_order([[wake_address, None], [wake_address, bridge.address], [second.address, None], [second.address, bridge.address]])
    c.equal("10", "relays for one device: 4. A third and a fourth are taken",
            [session.ask("/notify/register", [second.key, None]), session.ask("/notify/register", [second.key, bridge.address]), listed()],
            [[True], [True], four])
    c.equal("10", "a fifth is refused [false, \"too_many\"]", session.ask("/notify/register", [third.key, None]), [False, "too_many"])
    c.equal("6.2", "with four kept, one of the four registered again is still answered [true], and nothing changes",
            [session.ask("/notify/register", [second.key, bridge.address]), listed()], [[True], four])

    # ---- 6.2 /notify/unregister
    forms = [None, wake_address, [wake_address], [wake_address, None, None], [wake_address[:15], None], [wake_address.hex(), None],
             [key, None], [None, None], [wake_address, b"short"], [wake_address, False], {"wake address": wake_address, "bridge": None}]
    answers = [session.ask("/notify/unregister", data) for data in forms]
    c.check("6.2", f"/notify/unregister: data that is not [bin(16) wake address, bin(16) bridge or nil] is refused "
                   f"[false, \"invalid\"] ({len(forms)} forms)", all_are(answers, [False, "invalid"]), others(answers, [False, "invalid"]))
    three = [row for row in four if row != [second.address, bridge.address]]
    c.equal("6.2", "/notify/unregister [wake address, bridge] is answered [true], and removes that one relay and no other",
            [session.ask("/notify/unregister", [second.address, bridge.address]), listed()], [[True], three])
    c.equal("6.2", "it is answered [true] also when there is no such relay, and then removes nothing (3 cases: one removed before, an "
                   "alias never registered, a bridge the relay does not go through)",
            [session.ask("/notify/unregister", [second.address, bridge.address]), session.ask("/notify/unregister", [third.address, None]),
             session.ask("/notify/unregister", [second.address, wake_address]), listed()], [[True], [True], [True], three])
    c.equal("10", "with one removed there is room for one again, and for no more",
            [session.ask("/notify/register", [third.key, None]), session.ask("/notify/register", [third.key, bridge.address]), len(listed())],
            [[True], [False, "too_many"], 4])

    # ---- 3.6 /forget
    c.equal("3.6", "/forget ends the device's relays: list 3 of its next hello is empty", [session.ask("/forget"), listed()], [[True], []])
    session.close()


def the_table(node, c):
    """Section 6.1: every row of the table in every state, for one device with one relay, straight to
    the wake address it hosts."""
    rig = node.rig
    flagged, unflagged = channel("wakes/flagged"), channel("wakes/unflagged")
    home = Distro(rig, "wakes/home")
    tab, mate = Device("tab"), Device("mate")
    hosting(node, tab)
    session = register(tab, node, home, stay=True)
    session.ask("/channel/subscribe", [flagged, True])
    session.ask("/channel/subscribe", [unflagged, False])
    relay(session, tab.alias)
    session.close()
    m = register(mate, node, home, stay=True)       # the Distro's other device: it sends, holds its link, and confirms
    number = iter(range(1, 1000))

    def post(hash):
        body = f"post {next(number)} for the table".encode()
        m.ask("/channel/publish", [hash, body, None])
        return body

    def for_distro():
        return hand_up(m, mate.message_to(home.identity, f"message {next(number)} for the Distro"))

    def distro_sync():
        message = mate.message_to(home.identity, f"Distro Sync message {next(number)}")
        m.ask("/distro/sync", synced(message, os.urandom(32)))
        return message

    def for_device():
        return hand_up(m, mate.message_to(tab.identity, f"message {next(number)} for the device"))

    def pull_distro(session):
        return session.pull()[0][1]

    # Each row of the table: what arrived, what the node's log calls it, what it is queued under, how it
    # arrives, how the device collects it, its hash as the device works it out from what it collected,
    # the wake's channel, and whether the table wakes for it (or why not).
    rows = [
        ("an LXMF message for its Device Address", "an LXMF message", tab.address, for_device, fetch, transient_id, None, True),
        ("a message for its Distro", "a Distro message", home.address, for_distro, pull_distro, transient_id, None, True),
        ("a Distro Sync message from another of the user's devices", "a Distro Sync message", home.address, distro_sync, pull_distro,
         transient_id, None, "no wake, Distro Sync is below its bounds"),
        ("a post in a channel it subscribes to with the wake flag", "a post", flagged, lambda: post(flagged),
         lambda session: session.pull(flagged)[0][1], lambda body: post_hash(flagged, body), flagged, True),
        ("a post in a channel it subscribes to without the wake flag", "a post", unflagged, lambda: post(unflagged),
         lambda session: session.pull(unflagged)[0][1], lambda body: post_hash(unflagged, body), None,
         "no wake, the subscription has no wake flag"),
    ]
    CONFIRMS, NO_LINK, REFUSES, CLOSES = ("holds its link and confirms", "holds no link", "holds its link and does not confirm",
                                          "holds a link that closes with the push on its way")
    woken = 0       # how many wakes the device has had
    for row, what, under, arrive, collect, hash_of, wake_channel, wakes in rows:
        for state in (CONFIRMS, NO_LINK, REFUSES, CLOSES):
            mark = len(node.lines)
            session = None
            if state != NO_LINK:
                session, _ = tab.hello(node)
                session.answer = {CONFIRMS: [True], REFUSES: [False, "busy"], CLOSES: None}[state]
            item = arrive()
            pushed = session is None or same(session.wait_pushes(1), [["/channel/delivery", [under, item]] if what == "a post"
                                                                      else ["/lxmf/delivery", item]])
            if state == CONFIRMS:
                nothing_more = not logs(node, f"Not given live to {pretty(tab.address)}", mark, QUIET) and tab.alias.quiet(woken, 0)
                collect(session)        # an LXMF message stays in LXMF's store until the device says it has it
                session.close()
                c.check("6.1", f"{row}; the device {state}: nothing more. The node comes to no wake", pushed and nothing_more)
                continue
            if state == CLOSES:
                session.close()
                session = None
            if wakes is True:
                wake = tab.alias.wait_wakes(woken + 1)[woken]
                woken += 1
            else:
                said = logs(node, not_given_live(tab, what, under, wakes), mark)
                silent = tab.alias.quiet(woken)
            # Woken or not, the device comes for it.
            if session is None:
                session, _ = tab.hello(node)
            else:
                session.answer = [True]
            items = collect(session)
            session.close()
            kept = "it stays in LXMF's store" if what == "an LXMF message" else "it is queued"
            if wakes is True:
                c.check("6.1", f"{row}; the device {state}: {kept}, and the device is woken. The wake names this node's link "
                               f"address, the hash the device works out from the item it then collects, and "
                               f"{'the channel' if wake_channel else 'no channel'}",
                        pushed and same(items, [item]) and same(wake, [node.hash, hash_of(items[0]), wake_channel]), [wake, items])
            else:
                c.check("6.1", f"{row}; the device {state}: {kept}, and the device is not woken ({wakes.partition(', ')[2]})",
                        pushed and said and silent and same(items, [item]), [said, silent, items])

    # ---- section 8, case 3: once
    mark = len(node.lines)
    message = for_device()
    wake = tab.alias.wait_wakes(woken + 1)[woken]
    woken += 1
    again = m.ask("/propagation/upload", upload(message, os.urandom(32)))
    c.check("8", "case 3 happens once, when LXMF first stores the message: handed in again (with another stamp) it is answered "
                 "[true], and the device is not woken a second time",
            same(wake, [node.hash, transient_id(message), None]) and same(again, [True]) and tab.alias.quiet(woken)
            and len(node.log_lines(f"Not given live to {pretty(tab.address)}", mark)) == 1, [wake, again])
    session, _ = tab.hello(node)
    fetch(session)
    session.close()
    m.close()

    sizes = sorted(set((len(data), size) for data, size in tab.alias.packets))
    c.check("6.1", f"in all the device was sent {woken} wakes: one for each case the table wakes for, and no other",
            woken == 10 and len(tab.alias.packets) == woken, f"{len(tab.alias.packets)} arrived")
    c.check("6.3", f"straight to the device, a wake is one packet: {sizes[0][0]} bytes packed, in a packet of {sizes[0][1]} bytes, and "
                   f"a post's {sizes[-1][0]} bytes in a packet of {sizes[-1][1]} (a Reticulum packet is at most {RNS.Reticulum.MTU} bytes)",
            len(sizes) == 2 and sizes[-1][1] <= RNS.Reticulum.MTU, sizes)


def through_a_bridge(node, c, bridge):
    """Sections 6.3 and 6.4: a wake through a push bridge, a device with two relays, and one with none.
    `bridge` is the stand-in, or one of the two Rust bridges in its place (tests/bridges.py)."""
    rig = node.rig
    club = Distro(rig, "wakes/club")
    news = channel("wakes/news")
    bob, both, none, ghost, member = [Device(name) for name in ("bob", "both", "none", "ghost", "member")]
    bob.alias = Alias(rig, "bob's alias")       # it hosts nothing and announces nothing: only the node and the bridge know its wake address
    hosting(node, both, ratchets=True)          # it hosts its wake address, which takes ratchets only, and has a relay through the bridge too
    ghost.alias = Alias(rig, "ghost's alias")   # it registers a relay through the bridge, and no token at the bridge

    # ---- 6.4: the bridge
    c.equal("6.4", f"({bridge.label}) a request on a link with no identity is refused [false, \"no_identity\"]",
            [bridge.ask("/register", ["a token", None]), bridge.ask("/unregister", None)], [[False, "no_identity"]] * 2)
    c.equal("6.4", f"({bridge.label}) a device registers its push token on a link identified with its alias: /register [token, "
                   f"environment or nil] is answered [true]",
            [bridge.register(bob.alias, "bob's token", "production"), bridge.register(both.alias, "both's token", bridge.other)],
            [[True], [True]])
    c.equal("6.4", f"({bridge.label}) the token is filed under the wake address of the link's identity",
            bridge.tokens(),
            {bob.alias.address.hex(): ["bob's token", bridge.files("production")],
             both.alias.address.hex(): ["both's token", bridge.files(bridge.other)]})

    for device in (bob, both, none, ghost):
        session = register(device, node, club, stay=True)
        session.ask("/channel/subscribe", [news, True])
        if device is not none:
            relay(session, device.alias, bridge)
        if device is both:
            relay(session, both.alias)
            c.equal("3.2", "list 3 of the hello for a device with both relays: [wake address, nil] and [wake address, bridge]",
                    in_order(session.ask("/hello", HELLO)[3]), [[both.alias.address, None], [both.alias.address, bridge.address]])
        session.close()
    m = register(member, node, club, stay=True)

    # ---- a message for the Distro
    mark = len(node.lines)
    message = hand_up(m, member.message_to(club.identity, "for the club"))
    hash = transient_id(message)
    push, data, size = bridge.wait_push("bob's token")
    carried = unpack(data)
    id = wake_id(bob.alias.address, hash)
    c.check("6.3", f"through a bridge: the node sends the bridge one packet [wake address, id, encrypted wake], and the bridge turns it "
                   f"into one push for the token filed under that wake address, with the encrypted wake as base64 {bridge.holds_wake}",
            type(carried) is list and len(carried) == 3 and carried[0] == bob.alias.address
            and same([push["token"], push["environment"]], ["bob's token", bridge.files("production")])
            and base64.b64decode(push["payload"]["rfed"]["wake"]) == carried[2], [carried, push])
    c.check("6.3", f"id is the first 16 bytes of SHA-256(wake address | message): the push carries it as 32 hex characters "
                   f"{bridge.holds_id}",
            carried[1] == id and push["payload"]["rfed"]["id"] == id.hex()
            and push["collapse_id"] == (id.hex() if bridge.collapses else None) and len(id.hex()) == 32, push)
    wake = bob.alias.open(push)
    c.equal("6.3", "the wake is encrypted to the alias: a device that hosts nothing and has never announced opens it with its alias "
                   "alone. It names this node's link address, the message's hash, and no channel", wake, [node.hash, hash, None])
    told = ended(node, bob.alias, hash, mark)
    proved = node.log_lines(f"{wake_of(bob.alias, hash)} was proved, through the bridge {pretty(bridge.address)}: try 1, its proof came after", mark)
    c.check("6.3", f"({bridge.label}) the node asked for Reticulum's proof of that packet, and the bridge's rfed.push proves all: stock "
                   f"RNS at the node took the bridge's proof, and the wake is done at its first try. The node says so from Reticulum's "
                   f"own call on the packet's receipt, which Reticulum makes once it has checked the proof's signature against the "
                   f"bridge's key", told == ["try 1", "proved 1"] and len(proved) == 1, [told, tails(proved)])
    c.check("6.4", "the bridge can read neither the device's address nor what the wake is for: what it is sent holds the wake address, "
                   "the id and the encrypted wake. The Device Address, the Distro Address and the message's hash are nowhere in it, "
                   "and an identity that is not the alias cannot open the wake",
            not any(secret in data for secret in (bob.address, club.address, hash)) and RNS.Identity().decrypt(carried[2]) is None, data)
    straight = both.alias.wait_wakes(1)
    other, other_data, other_size = bridge.wait_push("both's token")
    c.check("6.1", "a wake goes to each of the device's relays: a device with two, one straight and one through the bridge, gets both, "
                   "and both say the same",
            same(straight, [[node.hash, hash, None]]) and same(both.alias.open(other), [node.hash, hash, None])
            and bridge.id_of(other) == wake_id(both.alias.address, hash).hex(), [straight, other])
    c.check("6.3", "straight to a wake address that was announced with a ratchet and takes nothing else, the wake arrived: Reticulum "
                   "encrypted the packet to the ratchet. The wake through the bridge is encrypted to the alias's own key, and the "
                   "same device opened it with its alias alone", len(straight) == 1)
    c.check("6.1", "a device with no relay is not woken: the message is queued for it, and the node says why no wake is sent",
            logs(node, not_given_live(none, "a Distro message", club.address, "no wake, the device has no relay"), mark))
    c.check("6.4", f"({bridge.label}) a wake for an address it holds no token for is dropped",
            bridge.wait_dropped("no token for the wake address", address=ghost.alias.address.hex()) is not None)
    told = [ended(node, both.alias, hash, mark, relays=2), ended(node, ghost.alias, hash, mark)]
    c.check("6.3", f"({bridge.label}) each relay's packet is proved by itself: the device with two relays has a proof from its own "
                   f"wake address and one from the bridge. And the proof says that the packet reached the bridge, not that a push "
                   f"was sent: the wake the bridge dropped for want of a token is proved like any other, and the node does not send "
                   f"it again", sorted(told[0]) == ["proved 1", "proved 1", "try 1", "try 1"] and told[1] == ["try 1", "proved 1"], told)

    # ---- a post: the largest wake
    body = b"a post in the news"
    m.ask("/channel/publish", [news, body, None])
    push, post_data, post_size = bridge.wait_push("bob's token")
    wake = bob.alias.open(push)
    c.equal("6.3", "a post's wake names the channel too: [node, SHA-256(channel | post), channel]", wake, [node.hash, post_hash(news, body), news])
    c.check("6.3", f"through a bridge too every wake is one packet: {len(data)} bytes of data in a packet of {size} bytes, and the "
                   f"largest, a post's, {len(post_data)} bytes in a packet of {post_size} (Reticulum carries up to "
                   f"{RNS.Packet.ENCRYPTED_MDU} bytes of data in an encrypted packet of at most {RNS.Reticulum.MTU})",
            len(data) < len(post_data) <= RNS.Packet.ENCRYPTED_MDU and size < post_size <= RNS.Reticulum.MTU,
            [len(data), size, len(post_data), post_size])
    c.equal("6.3", "the device with two relays gets it both ways as well",
            [both.alias.wait_wakes(2)[1], both.alias.open(bridge.wait_push("both's token")[0])], [[node.hash, post_hash(news, body), news]] * 2)

    # ---- the devices come for what the wakes named
    session, answer = bob.hello(node)
    pulled = [session.pull()[0][1], session.pull(news)[0][1]]
    c.check("6.3", "the device links to the node the wake names, says hello and pulls what the answer lists: the hash each wake named "
                   "is the one the device works out from the item it pulls",
            same(sorted(answer[4]), sorted([[club.address, 1], [news, 1]])) and same(pulled, [[message], [body]])
            and transient_id(pulled[0][0]) == hash and post_hash(news, pulled[1][0]) == wake[1], [answer[4], pulled])
    session.close()

    # ---- a token that is taken back
    c.equal("6.4", f"({bridge.label}) /unregister nil, on a link identified with the alias, is answered [true]",
            bridge.ask("/unregister", None, bob.alias), [True])
    hand_up(m, member.message_to(club.identity, "for the club again"))
    c.check("6.4", f"({bridge.label}) and the next wake for that wake address is dropped, while the other device's is pushed",
            bridge.wait_dropped("no token for the wake address", address=bob.alias.address.hex()) is not None
            and bridge.wait_push("both's token") is not None and bridge.no_push("bob's token"))
    written = [push["token"] for push in bridge.written()]
    c.check("6.4", f"({bridge.label}) it sent each push once: its file holds two pushes for the first token and three for the other",
            written.count("bob's token") == 2 and written.count("both's token") == 3 and len(written) == 5, written)
    both.alias.wait_wakes(3)
    m.close()


def no_path(node, c, cleanup, late=None):
    """Section 6.3: a wake that comes due with no path to its relay, or with no key for a bridge yet,
    waits. The node asks the network, and the wake's first packet goes when the answer is in.
    `late` gives the bridge whose announce the node has not heard, started: the stand-in when it is None,
    or one of the two Rust bridges in its place (tests/bridges.py), which is then returned running."""
    rig = node.rig
    nat, lea, odd, sender = [Device(name) for name in ("nat", "lea", "odd", "no-path sender")]
    s, _ = sender.hello(node)

    def message_for(device, text):
        return hand_up(s, sender.message_to(device.identity, text))

    # ---- straight to a wake address the node has no path to
    nat.alias = Alias(rig, "nat's alias").host(announce=False)      # hosted in the rig, and never announced
    session, _ = nat.hello(node)
    relay(session, nat.alias)
    session.close()
    rig.pace()          # the rig's Reticulum will answer the node's path request with an announce
    mark = len(node.lines)
    first = message_for(nat, "its wake waits for the path")
    told = ended(node, nat.alias, transient_id(first), mark)
    wakes = nat.alias.wait_wakes(1)
    c.check("6.3", "with no path to the wake address as a wake comes due, the node hands Reticulum nothing and asks the network for "
                   "the path: the address's host answers, the node's Reticulum takes the path in, and only then the wake's first "
                   "packet leaves. The device hosts the address on the very connection the node has, where Reticulum itself would "
                   "have delivered a packet sent without a path (tests/stock.py)",
            told == ["asked", "try 1", "proved 1"]
            and in_turn(node, mark, "waits for a path to the wake address: the network was asked",
                        took_path(nat.alias.address), f"{wake_of(nat.alias, transient_id(first))} left, "), told)
    c.check("6.3", "that packet is the wake's try 1: one packet arrives, it names the message, and Reticulum at the node has its proof",
            same(wakes, [[node.hash, transient_id(first), None]]) and nat.alias.quiet(1), wakes)
    second = message_for(nat, "the next one finds the path")
    told = ended(node, nat.alias, transient_id(second), mark)
    wakes = nat.alias.wait_wakes(2)
    c.check("6.3", "the next wake finds the path and goes at once: two wakes in all, one for each message",
            told == ["try 1", "proved 1"] and same(wakes[1], [node.hash, transient_id(second), None]) and nat.alias.quiet(2), [told, wakes])
    session, answer = nat.hello(node)
    c.check("6.2", "a device that has only a relay registered stays registered while it holds no link: the node acted on both messages "
                   "for it, and it fetches both", answer[5] == 2 and same(sorted(fetch(session)), sorted([first, second])), answer)
    session.close()

    # ---- through a bridge whose announce the node has not heard
    given = late is not None
    if given:
        late = late()
    else:
        late = Bridge(rig, node, "late-bridge", announces=False)
        cleanup(late.stop)
    late.found_by_rig()         # the rig alone asks for it: the device has to reach its bridge
    lea.alias = Alias(rig, "lea's alias")
    late.register(lea.alias, "lea's token", late.other)
    session, _ = lea.hello(node)
    relay(session, lea.alias, late)
    session.close()
    mark = len(node.lines)
    first = message_for(lea, "waits: the node does not know the bridge")
    told = ended(node, lea.alias, transient_id(first), mark)
    push, _, _ = late.wait_push("lea's token")
    c.check("6.3", f"the same for a bridge whose announce the node has not heard ({late.label}): with no path to it and no key for it, "
                   f"the node sends nothing and asks the network. The bridge answers with its announce, which brings the path and "
                   f"the key together, and then the wake's first packet goes through the bridge and is proved",
            told == ["asked", "try 1", "proved 1"]
            and in_turn(node, mark, f"waits for a path to the bridge {pretty(late.address)} and for its key: the network was asked",
                        took_path(late.address), f"{wake_of(lea.alias, transient_id(first))} left, ")
            and same(lea.alias.open(push), [node.hash, transient_id(first), None]), told)
    second = message_for(lea, "the next one goes at once")
    told = ended(node, lea.alias, transient_id(second), mark)
    push, _, _ = late.wait_push("lea's token")
    c.check("6.3", "the next wake goes through the bridge at once: two pushes in all, one for each message",
            told == ["try 1", "proved 1"] and same(lea.alias.open(push), [node.hash, transient_id(second), None])
            and late.no_push("lea's token") and len(late.written()) == 2, [told, late.written()])

    # ---- a relay whose bridge address is no push bridge's
    odd.alias = Alias(rig, "odd's alias")
    session, _ = odd.hello(node)
    answer = session.ask("/notify/register", [odd.alias.key, nat.alias.address])      # an address the node knows, and no rfed.push
    session.close()
    mark = len(node.lines)
    its = message_for(odd, "its relay names no bridge")
    told = ended(node, odd.alias, transient_id(its), mark)
    c.check("6.3", "(how this build reads a relay whose bridge is an address the node knows that is no rfed.push address: the relay is "
                   "taken, since a bridge need not be known when it is registered, and) where the key the node knows for the address "
                   "does not make it an rfed.push address, the node sends nothing, gives the wake up, and says so in its log at a "
                   "level it shows by default",
            same(answer, [True]) and told == ["no bridge"]
            and logs(node, f"[Warning]  {wake_of(odd.alias, transient_id(its))} was not delivered: {pretty(nat.alias.address)} is not "
                           f"the rfed.push address of a push bridge. Nothing was sent", mark) and nat.alias.quiet(2), told)
    s.close()
    if given:
        return late
    how = late.stop()
    c.check("node", f"the second {late.label.removeprefix('the ')} stops when it is told to", late.stopped(how), how)


def replaced_link(node, c):
    """Section 3.2, step 2: a push still unconfirmed on a link that the same device's new hello replaces."""
    rig = node.rig
    pack = Distro(rig, "wakes/replaced")
    rex, friend = Device("rex"), Device("friend")
    hosting(node, rex)
    first = register(rex, node, pack, stay=True)
    relay(first, rex.alias)
    first.answer = None                 # the device holds its link, and leaves each push unanswered
    f = register(friend, node, pack, stay=True)
    mark = len(node.lines)
    for_pack = hand_up(f, friend.message_to(pack.identity, "in flight when the link is replaced"))
    for_rex = hand_up(f, friend.message_to(rex.identity, "in flight as well"))
    first.wait_pushes(2)
    second, answer = rex.hello(node)
    c.equal("3.2", "step 2: a push still unconfirmed on the earlier link counts as not delivered, and the new hello's answer counts "
                   "what waits: list 4 names the Distro with 1 message, and position 5 the 1 LXMF message", answer[4:6], [[[pack.address, 1]], 1])
    c.check("3.2", "the earlier link is closed", first.wait_closed())
    c.check("3.2", "and the device is not woken for either push, though it has a relay and the table of section 6.1 would wake for both: "
                   "the node says so, and no wake arrives",
            logs(node, not_given_live(rex, "a Distro message", pack.address, "no wake, its new hello counts what waits"), mark)
            and logs(node, not_given_live(rex, "an LXMF message", rex.address, "no wake, its new hello counts what waits"), mark)
            and rex.alias.quiet(0))
    c.equal("3.5", "the device pulls and fetches both on its new link", [second.pull(), fetch(second)], [([True, [for_pack], False], True), [for_rex]])

    # ---- a link that closes by itself is another matter: the table decides
    second.answer = None
    again = hand_up(f, friend.message_to(pack.identity, "in flight when the link closes"))
    second.wait_pushes(1)
    second.close()
    wakes = rex.alias.wait_wakes(1)
    c.check("6.1", "(the same device, a moment later: its link closes with a push on its way, and no new hello) then the table decides, "
                   "and the device is woken", same(wakes, [[node.hash, transient_id(again), None]]) and rex.alias.quiet(1), wakes)
    f.close()


def relay_lifetimes(rig, node, c):
    """Section 10: a relay ends one year after the device's last hello at the node. And what a node
    that stops, and starts again, does about wakes."""
    old, kim, ren, fly, sender = [Device(name) for name in ("old", "kim", "ren", "fly", "lifetimes sender")]
    K, F = channel("wakes/kim"), channel("wakes/fly")
    hosting(node, ren)
    hosting(node, fly)
    old.alias, kim.alias = Alias(rig, "old's alias"), Alias(rig, "kim's alias")     # they host nothing
    for device in (old, kim, ren):
        session, _ = device.hello(node)
        relay(session, device.alias)
        if device is kim:
            session.ask("/channel/subscribe", [K, True])
        session.close()
    s, _ = sender.hello(node)

    def message_for(device, text):
        return hand_up(s, sender.message_to(device.identity, text))

    before = message_for(ren, "before the node stops")
    c.equal("6.3", "(before the node stops) a device that hosts its wake address is woken through the path the node has to it",
            ren.alias.wait_wakes(1), [[node.hash, transient_id(before), None]])

    # ---- the node stops with two pushes on their way
    flying, _ = fly.hello(node)
    relay(flying, fly.alias)
    flying.ask("/channel/subscribe", [F, True])
    flying.answer = None                # the device holds its link, and leaves each push unanswered
    mark = len(node.lines)
    s.ask("/channel/publish", [F, b"on its way when the node stops", None])
    message_for(fly, "on its way as well")
    flying.wait_pushes(2)
    the_end(node, c, flying)
    c.check("6.1", "(how this build reads a node that stops with pushes on their way) the node closes its devices' links itself, and "
                   "wakes no one for what that leaves unconfirmed: the device sees its link close",
            len(node.log_lines(not_given_live(fly, "a post", F, "no wake, the node is stopping"), mark)) == 1
            and len(node.log_lines(not_given_live(fly, "an LXMF message", fly.address, "no wake, the node is stopping"), mark)) == 1
            and fly.alias.quiet(0))
    c.equal("6.2", "(looked up in the stopped node's store) a device with one relay and nothing else registered is still registered",
            node.rows("SELECT channels, distros, relays FROM devices WHERE address = ?", (old.address,)), [(0, 0, 1)])

    # ---- 365 days less an hour
    node.age(365 * DAY - HOUR)
    mark = len(node.lines)
    node.start()
    s, _ = sender.hello(node)
    c.check("6.1", "(the same reading) started again, the node wakes no one for what was on its way when it stopped",
            fly.alias.quiet(0) and not node.log_lines("A wake for", mark))
    message_for(old, "an hour short of a year")
    c.check("10", "a relay lives one year after the device's last hello at the node: an hour short of 365 days it is still there, and a "
                  "message for the device comes to a wake through it",
            logs(node, not_given_live(old, "an LXMF message", old.address, "a wake is due for its 1 relay(s)"), mark))
    rig.pace()          # the rig's Reticulum will answer the node's path request with an announce
    mark = len(node.lines)
    after = message_for(ren, "the first after the node's restart")
    told = ended(node, ren.alias, transient_id(after), mark)
    wakes = ren.alias.wait_wakes(2)
    c.check("6.3", "(how stock Reticulum has it: a node that is no transport node keeps no paths over a restart) the first wake for a "
                   "relay after the node's restart finds no path. The node hands Reticulum nothing and asks the network, the "
                   "device's wake address is announced in answer, and then the wake's first packet goes and is proved: one packet",
            told == ["asked", "try 1", "proved 1"]
            and in_turn(node, mark, "waits for a path to the wake address: the network was asked",
                        took_path(ren.alias.address), f"{wake_of(ren.alias, transient_id(after))} left, ")
            and same(wakes[1], [node.hash, transient_id(after), None]) and ren.alias.quiet(2), [told, wakes])
    session, answer = kim.hello(node)
    c.equal("10", "after those 365 days less an hour, a device's hello finds its channel subscription ended (30 days) and its relay kept",
            [answer[1], answer[3]], [[], [[kim.alias.address, None]]])
    session.close()
    session, answer = fly.hello(node)
    c.equal("3.2", "and the device whose pushes were on their way finds the LXMF message counted at position 5 (the post's queue entry "
                   "has outlived its 7 days)", answer[4:6], [[], 1])
    session.close()
    session, _ = ren.hello(node)        # a hello renews all the device has registered here
    session.close()
    the_end(node, c, s)

    # ---- 365 days and an hour
    node.age(2 * HOUR)
    node.start()
    s, _ = sender.hello(node)
    rig.pace()
    mark = len(node.lines)
    message_for(old, "an hour past a year")
    renewed = message_for(ren, "two hours after its hello")
    told = ended(node, ren.alias, transient_id(renewed), mark)
    c.check("10", "a hello renews the device's relays: the device that said hello two hours ago still comes to a wake, which waits "
                  "for the path after this restart too, and arrives",
            logs(node, not_given_live(ren, "an LXMF message", ren.address, "a wake is due for its 1 relay(s)"), mark)
            and told == ["asked", "try 1", "proved 1"] and same(ren.alias.wait_wakes(3)[2], [node.hash, transient_id(renewed), None]), told)
    c.check("10", "an hour past 365 days after its last hello a device's relay has ended: the node comes to no wake for it",
            not logs(node, f"Not given live to {pretty(old.address)}", mark, QUIET))
    the_end(node, c, s)
    c.equal("10", "(looked up in the stopped node's store) the relays of the three devices that said hello again are kept; the fourth "
                  "device's relay is gone, and with nothing registered that device is registered here no longer",
            [sorted(node.rows("SELECT device FROM relays")), node.rows("SELECT 1 FROM devices WHERE address = ?", (old.address,))],
            [sorted([(kim.address,), (ren.address,), (fly.address,)]), []])


# ==============================================================================
# bounds: the two bounds at which Distro Sync wakes (section 5.5)
# ==============================================================================

def bounds_run(rig, c, cleanup):
    node = Node(rig, "bounds", WAKES, loglevel=7)       # log level 7: Reticulum says when it takes in a path
    cleanup(node.stop)
    node.start()
    one, two = Distro(rig, "bounds/one"), Distro(rig, "bounds/two")
    early, late, zed, sender = [Device(name) for name in ("early sleeper", "late sleeper", "zed", "bounds sender")]
    for device in (early, late, zed):
        hosting(node, device)
    s = register(sender, node, one, two, stay=True)     # a device of both Distros: it sends, holds its link, and confirms
    below = "no wake, Distro Sync is below its bounds"

    def sleeps(device, distro):
        """A device of the Distro with a relay, which holds no link."""
        session = register(device, node, distro, stay=True)
        relay(session, device.alias)
        session.close()

    def sync(distro, n):
        message = sender.message_to(distro.identity, f"Distro Sync message {n}")
        answer = s.ask("/distro/sync", synced(message, os.urandom(32)))
        if not same(answer, [True]):
            raise TestFailure(f"/distro/sync was answered {harness.brief(answer)}")
        return message

    # ---- 64 messages of the Distro waiting for the device
    sleeps(early, one)
    ordinary = hand_up(s, sender.message_to(one.identity, "an ordinary message for the Distro"))
    c.equal("6.1", "an ordinary message for the Distro wakes the device that holds no link",
            early.alias.wait_wakes(1), [[node.hash, transient_id(ordinary), None]])
    sleeps(late, one)                   # registered one message later: one fewer waits for it
    mark = len(node.lines)
    sent = [sync(one, n) for n in range(1, 63)]
    said = node.wait_lines(below, 124, mark)
    c.check("5.5", "below the bound: with 63 messages of the Distro waiting for one device (the ordinary message and 62 Distro Sync "
                   "messages) and 62 for another, no Distro Sync message has woken either",
            len(said) == 124 and early.alias.quiet(1) and late.alias.quiet(0, 0), f"{len(said)} decisions against a wake")
    at_bound = sync(one, 63)
    wakes = early.alias.wait_wakes(2)
    c.check("5.5", "at the bound: the Distro Sync message that brings a device to 64 messages of this Distro waiting wakes it (the "
                   "ordinary message counts among them), and the device with 63 is not woken. The wake names the message's hash "
                   "without the mark", same(wakes[1], [node.hash, transient_id(at_bound), None]) and late.alias.quiet(0), wakes[1:])
    beyond = sync(one, 64)
    c.check("5.5", "beyond it: the next Distro Sync message wakes both devices, the first again, with 65 waiting, and the second at its 64th",
            same(early.alias.wait_wakes(3)[2], [node.hash, transient_id(beyond), None])
            and same(late.alias.wait_wakes(1), [[node.hash, transient_id(beyond), None]]))
    session, answer = early.hello(node)
    pulled = [message for page in session.drain(bulk=True) for message in page[0]]
    c.check("5.5", "the woken device says hello, finds 65 messages under the Distro and pulls them, none with the mark: the hashes its "
                   "wakes named are those it works out from the 1st, the 64th and the 65th",
            same(answer[4], [[one.address, 65]]) and same(pulled, [ordinary] + sent + [at_bound, beyond])
            and [transient_id(pulled[n]) for n in (0, 63, 64)] == [wake[1] for wake in early.alias.wait_wakes(3)], answer[4])
    session.close()
    session, answer = late.hello(node)
    c.check("5.5", "and the other its 64", same(answer[4], [[one.address, 64]])
            and sum(len(page[0]) for page in session.drain(bulk=True)) == 64, answer[4])
    session.close()

    # ---- three-quarters of all the entries the node's queue may hold
    crowd = [Device(f"one of twelve, {n:02}") for n in range(12)]
    busy = channel("bounds/crowd")
    for device in crowd:
        subscribe(device, node, busy)
    for n in range(255):                # 12 devices, 255 posts each: 3060 entries
        s.ask("/channel/publish", [busy, f"crowd {n:03}".encode(), None])
    sleeps(zed, two)
    mark = len(node.lines)
    for n in range(1, 12):              # and 11 for the Distro's device: 3071
        sync(two, n)
    said = node.wait_lines(below, 11, mark)
    c.check("5.5", "below the other bound: with 3071 entries in the node's whole queue, 11 of them this Distro's for its device, no "
                   "Distro Sync message has woken the device", len(said) == 11 and zed.alias.quiet(0), f"{len(said)} decisions against a wake")
    twelfth = sync(two, 12)
    c.equal("5.5", "at it: the Distro Sync message that brings the node's queue to 3072 entries, three-quarters of the 4096 it may hold, "
                   "wakes its device, which has 12 messages of the Distro waiting", zed.alias.wait_wakes(1), [[node.hash, transient_id(twelfth), None]])
    ended(node, zed.alias, transient_id(twelfth), mark)     # the node has done with that wake before it is stopped
    the_end(node, c, s)
    c.equal("10", "(looked up in the stopped node's store) the whole queue held 3072 entries then, 12 of them that device's",
            [node.rows("SELECT COUNT(*) FROM queue")[0][0], node.rows("SELECT COUNT(*) FROM queue WHERE device = ?", (zed.address,))[0][0]],
            [3072, 12])


# ==============================================================================
# tries: a wake's proof, and its three tries (section 6.3)
# ==============================================================================

def seconds_in(line, before):
    """The number of seconds a line of the node gives right behind the words `before`."""
    found = re.search(re.escape(before) + r" ([\d.]+) s", line)
    return float(found.group(1)) if found else None


def tries_run(rig, c, cleanup):
    # Every time in this run is Reticulum's own, as stock RNS 1.5.2 gives it: nothing here sets
    # the time of a receipt, or a constant of Reticulum's. To a relay one hop away a proof has
    # 12 s, so a wake that is never proved takes about 75 s. The cases that only wait for those
    # times run side by side, each at a relay of its own.
    node = Node(rig, "tries", WAKES, outside=True, loglevel=7)      # log level 7: Reticulum says when it takes in a path
    cleanup(node.stop)
    node.start()

    # Four stand-in bridges, each joined to the node through a line of the rig's that keeps every
    # packet that comes from either side. So what the node sent, and what came back, is read from
    # the line itself and not from what either end says of it.
    def stand_in(name, n):
        line = Tap(rig, node, f"{name}-line", target=node.outside, listens=rig.port + 5 + n, keeps=True)
        cleanup(line.stop)
        bridge = Bridge(rig, node, name, tap=line)
        cleanup(bridge.stop)
        node.learns_path(bridge.address)
        return bridge, line
    (steady, steady_line), (mute, mute_line), (second, second_line), (lost, lost_line) = [
        stand_in(name, n) for n, name in enumerate(("steady", "mute", "second", "lost"))]
    all_lines = (steady_line, mute_line, second_line, lost_line)

    def from_node(line, address):
        """Each data packet for `address` that came from the node on a line: (the hash a proof of it names, when)."""
        return sent_to(line.packets(1, times=True), address)

    def toward_node(line):
        """Each proof that came toward the node on a line: (the hash of the packet it proves, when)."""
        return proofs_in(line.packets(0, times=True))

    def person(name, bridge=None, hosts=False):
        """A device with one relay at the node: through `bridge`, where its token is filed, or
        straight to its wake address, which it hosts with `hosts`."""
        device = Device(name)
        if hosts:
            hosting(node, device)
        else:
            device.alias = Alias(rig, f"{name}'s alias")
        if bridge:
            bridge.register(device.alias, f"{name}'s token")
        session, _ = device.hello(node)
        relay(session, device.alias, bridge)
        session.close()
        return device
    ada, bea, cyd, dov = person("ada", hosts=True), person("bea", steady), person("cyd", mute), person("dov", lost)
    eli, fay, gus, hal = person("eli"), person("fay", second), person("gus", steady), person("hal", mute)
    # Devices that use gus's bridge too. Case 7's wakes for the same relay are theirs: a device has two
    # wakes on their way at most (section 6.1), and gus's own are checked for that.
    neighbours = [person(f"gus's neighbour {n}", steady) for n in range(1, 13)]
    sender = Device("tries sender")
    s, _ = sender.hello(node)

    def message_for(device, text):
        return hand_up(s, sender.message_to(device.identity, text))

    def lines_of(device, message, text, mark):
        """The node's lines about one wake that hold `text`, and when the rig read each."""
        about = f"{wake_of(device.alias, transient_id(message))}{text}"
        return node.log_lines(about, mark), node.when(about, mark)

    # What stock RNS gives a packet to an address one hop away for its proof, and a path request
    # for its answer: the rig's own Reticulum is asked, for its own path to a stand-in, which is
    # of the same kind as the node's.
    one_hop = proof_time(steady.address)
    for_a_path = max(RNS.Transport.PATH_REQUEST_TIMEOUT, RNS.Reticulum.get_instance().get_medium_path_timeout())
    c.note("6.3", "Reticulum's own two times here, as stock RNS gives them and with nothing set: seconds for the proof of a packet "
                  "to an address one hop away, and seconds for a path request", [round(one_hop, 4), round(for_a_path, 4)])

    # ---- 1. proved at once
    mark = len(node.lines)
    m1 = message_for(ada, "straight, and proved at once")
    told = ended(node, ada.alias, transient_id(m1), mark)
    wakes = ada.alias.wait_wakes(1)
    proved = lines_of(ada, m1, " was proved, straight to the wake address: try 1, its proof came after", mark)[0]
    c.check("6.3", "every wake packet asks for Reticulum's proof, and a device that hosts its wake address proves all (section 6.5): a "
                   "wake straight to it is one packet, stock RNS at the node takes its proof, and the wake is done. The node says so "
                   "from Reticulum's own call on the packet's receipt, which Reticulum makes once it has checked the proof's signature",
            told == ["try 1", "proved 1"] and len(proved) == 1 and same(wakes, [[node.hash, transient_id(m1), None]])
            and ada.alias.quiet(1), [told, tails(proved)])
    before = len(from_node(steady_line, steady.address)), len(toward_node(steady_line))
    m1b = message_for(bea, "through a bridge, and proved at once")
    told = ended(node, bea.alias, transient_id(m1b), mark)
    push, _, _ = steady.wait_push("bea's token")
    packets, proofs = from_node(steady_line, steady.address)[before[0]:], toward_node(steady_line)[before[1]:]
    c.check("6.3", "the same through a bridge, here the stand-in, which proves all as section 6.4 has it: one packet for its rfed.push "
                   "leaves the node, one proof comes back and names that packet's hash, and one push is written (the packet and "
                   "the proof are read from the line between the node and the bridge)",
            told == ["try 1", "proved 1"] and len(packets) == 1 and [hash for hash, _ in proofs] == [packets[0][0]]
            and proofs[0][1] >= packets[0][1] and same(bea.alias.open(push), [node.hash, transient_id(m1b), None])
            and steady.no_push("bea's token"), [told, len(packets), len(proofs)])

    # ---- the cases that wait for Reticulum's own times begin here, side by side
    mark = len(node.lines)
    counts = {line: (len(from_node(line, bridge.address)), len(toward_node(line)))
              for bridge, line in ((mute, mute_line), (second, second_line), (lost, lost_line))}
    mute.proves(-1)             # 2: a relay that takes the packets and proves none
    second.proves(1)            # 6: a relay whose first proof does not come
    lost_line.cut()             # 4: a relay that has gone: the line to it is dead, and the relay is stopped.
    gone = lost.stop()          #    Nothing tells the node's Reticulum, which still has its path
    began = time.time()
    m2 = message_for(cyd, "never proved")
    m4 = message_for(dov, "its relay has gone")
    m5 = message_for(eli, "its wake address is nowhere")
    m6 = message_for(fay, "arrives, and its proof does not")

    # ---- 7. one wake's failure and the others: wakes keep coming due for a relay that proves
    said = []
    first = message_for(gus, "the first of many")
    said.append(ended(node, gus.alias, transient_id(first), mark))
    steady.proves(1)
    unproved = message_for(gus, "the one whose proof does not come")
    node.wait_log(f"{wake_of(gus.alias, transient_id(unproved))} left, ", NETWORK_BOUND, mark)
    left = lines_of(gus, unproved, " left, ", mark)[1][0]
    behind = [message_for(gus, f"due for gus while its wake is unproved, {n}") for n in (1, 2, 3)]
    during, by = [], []
    while time.time() < left + one_hop - 3.0 and len(during) < len(neighbours) - 3:
        by.append(neighbours[len(during)])
        during.append(message_for(by[-1], f"due while one is unproved, {len(during) + 1}"))
        said.append(ended(node, by[-1].alias, transient_id(during[-1]), mark))
        time.sleep(1.2)
    c.check("6.3", f"(wakes keep coming due for one relay, a bridge that proves, while one wake for it is out unproved: the bridge "
                   f"was told to leave that one packet unproved) each of the {len(said)} others goes at once and is proved: a "
                   f"wake that waits for its proof holds up no wake of another device that uses the same bridge",
            len(said) >= 5 and all(each == ["try 1", "proved 1"] for each in said), said)
    # The line to the bridge goes dead a second before Reticulum's time for that proof is over, so
    # that the wakes that come due after the failure get no answer to their asking at once.
    time.sleep(max(0.0, left + one_hop - 1.0 - time.time()))
    quiet = len(from_node(steady_line, steady.address))
    steady_line.cut()
    node.wait_log(f"{wake_of(gus.alias, transient_id(unproved))} was not proved, ", NETWORK_BOUND, mark)
    failed, failed_at = lines_of(gus, unproved, " was not proved, ", mark)
    meanwhile_by = neighbours[len(during):len(during) + 2]
    meanwhile = [message_for(device, f"due while the relay has no path, {n}") for n, device in enumerate(meanwhile_by, 1)]
    waits = [logs(node, f"{wake_of(device.alias, transient_id(m))} waits for a path to the bridge {pretty(steady.address)}: the "
                        f"network was asked", mark) for m, device in zip(meanwhile, meanwhile_by)]
    time.sleep(QUIET)
    c.check("6.3", "Reticulum reports no proof of that one wake's first packet: the node says so in its log and drops the path to "
                   "the relay. A wake that comes due for the same relay now finds no path: the node hands Reticulum no packet for "
                   "it, asks the network, and the wake waits. Two came due, and no packet for the bridge left the node, on the "
                   "line to it or on any other (a packet with no path leaves on every interface: tests/stock.py)",
            len(failed) == 1 and "[Notice]" in failed[0] and "try 1 of 3" in failed[0] and all(waits)
            and len(from_node(steady_line, steady.address)) == quiet
            and not any(from_node(line, steady.address) for line in (mute_line, second_line, lost_line))
            and all(story(node, device.alias, transient_id(m), mark) == ["asked"] for m, device in zip(meanwhile, meanwhile_by)),
            tails(failed))
    steady_line.light()
    back_by = neighbours[len(during) + 2]
    back = message_for(back_by, "due when the line is back")
    after = [ended(node, device.alias, transient_id(m), mark) for m, device in zip(meanwhile + [back], meanwhile_by + [back_by])]
    answers = [when for packet, when in steady_line.packets(0, times=True)
               for address, answer, _, _ in announces_in([packet]) if bytes(address) == steady.address and answer and when > failed_at[0]]
    between = [when for _, when in from_node(steady_line, steady.address) if answers and failed_at[0] <= when <= answers[0]]
    c.check("6.3", "the line is back, and the next wake that comes due asks again: the bridge answers with its announce, the node's "
                   "Reticulum has the path, and the three wakes that waited go, each as its try 1, and are proved. Between the "
                   "drop and that answer no packet for the bridge came from the node",
            all(each == ["asked", "try 1", "proved 1"] for each in after) and len(answers) >= 1 and not between, [after, len(answers)])
    told = ended(node, gus.alias, transient_id(unproved), mark, bound=one_hop + 2 * NETWORK_BOUND)
    again = lines_of(gus, unproved, " left, ", mark)[0]
    waited = seconds_in(again[-1], "try 2,") if len(again) == 2 else None
    T = seconds_in(failed[0], "Reticulum gave") if failed else None
    queued = ended(node, gus.alias, transient_id(behind[0]), mark)
    every = ([(gus, first), (gus, unproved), (gus, behind[0])] + list(zip(by, during)) + list(zip(meanwhile_by, meanwhile))
             + [(back_by, back)])
    tokens = {f"{device.name}'s token" for device, _ in every}
    ids = [push["payload"]["rfed"]["id"] for push in steady.written() if push["token"] in tokens]
    want = sorted([wake_id(device.alias.address, transient_id(m)).hex() for device, m in every]
                  + [wake_id(gus.alias.address, transient_id(unproved)).hex()])
    c.check("6.3", f"and the wake whose proof did not come is sent again as its try 2, when T has passed since the failure (the node "
                   f"waited {waited} s; T, the time Reticulum gave its try 1, was {T} s). A path is known by then, the one the "
                   f"other wakes' asking brought, so it asks nothing itself, and it is proved. Every "
                   f"wake arrived: the bridge wrote a push for each of the {len(every)}, and two with one id for the one that was "
                   f"sent twice",
            told == ["try 1", "unproved 1", "try 2", "proved 2"] and T is not None and waited is not None
            and abs(T - one_hop) < 0.001 and T <= waited < T + 0.5 and sorted(ids) == want, [told, T, waited, len(ids)])

    def item(message):
        return transient_id(message)[:4].hex()
    waited_line = node.log_lines(f"A wake for {pretty(gus.address)} (item {item(behind[0])}) waits: the wake for item "
                                 f"{item(unproved)} has left and is being tried", mark)
    none_lines = [node.log_lines(f"Item {item(m)} for {pretty(gus.address)} joins the wake for item {item(behind[0])}, which "
                                 f"waits", mark) for m in behind[1:]]
    c.check("6.1", "section 6.1 for gus itself, which had three more messages while its wake was out unproved. The first brought a "
                   "wake that waited behind that one, and the other two joined it: one wake stood for the three. It left when "
                   "the one before it was proved, as its try 1, and was proved",
            queued == ["try 1", "proved 1"] and len(waited_line) == 1 and all(len(lines) == 1 for lines in none_lines)
            and all(story(node, gus.alias, transient_id(m), mark) == [] for m in behind[1:])
            and in_turn(node, mark, f"{wake_of(gus.alias, transient_id(unproved))} was proved",
                        f"{wake_of(gus.alias, transient_id(behind[0]))} left, "),
            [queued, tails(waited_line), [tails(lines) for lines in none_lines]])
    session, answer = gus.hello(node)
    got = fetch(session)
    session.close()
    c.check("6.1", "and every message still reaches gus: its next hello counts the 5 that LXMF holds for it, the two that brought "
                   "no wake among them, and it fetches all 5",
            answer[5] == 5 and sorted(got) == sorted([first, unproved] + behind), [answer[5], len(got)])
    asked = [len(asked_in(line.packets(1, times=True), steady.address)) for line in all_lines]
    c.note("6.3", "how often the node asked the network for that bridge's path in this case, as each of the four lines saw it: once "
                  "for each wake that came due and found none, since each wake tries for itself", asked)

    # ---- 5(b). no path as the wake comes due, and nobody answers
    told = ended(node, eli.alias, transient_id(m5), mark, bound=max(1.0, began + for_a_path + NETWORK_BOUND - time.time()))
    waits, gave_up = lines_of(eli, m5, " waits for a path to the wake address", mark), lines_of(eli, m5, " was not delivered: no path to", mark)
    took = gave_up[1][0] - waits[1][0] if gave_up[1] and waits[1] else None
    c.check("6.3", f"a wake that comes due with no path, for a wake address that nobody hosts: the node asks the network once, on "
                   f"each of its interfaces, and hands Reticulum no packet at all. When Reticulum's own time for a path request is "
                   f"over ({for_a_path:g} s; the node gave up after {took and round(took, 3)} s) the node gives the wake up and says "
                   f"\"not delivered: no path\" in its log, at a level it shows by default. No packet for that address came from "
                   f"the node on any of the four lines",
            told == ["asked", "no path"] and took is not None and for_a_path - 0.05 <= took < for_a_path + 0.5
            and len(gave_up[0]) == 1 and "[Warning]" in gave_up[0][0] and "(0 of its tries had left)" in gave_up[0][0]
            and not any(from_node(line, eli.alias.address) for line in all_lines)
            and [len(asked_in(line.packets(1, times=True), eli.alias.address)) for line in all_lines] == [1, 1, 1, 1],
            [told, took, tails(gave_up[0])])

    # ---- 6. the packet arrived and its proof did not
    told = ended(node, fay.alias, transient_id(m6), mark, bound=max(1.0, began + 2 * one_hop + 2 * NETWORK_BOUND - time.time()))
    pushes = second.wait_arrivals("fay's token", 2, NETWORK_BOUND)
    packets = from_node(second_line, second.address)[counts[second_line][0]:]
    proofs = toward_node(second_line)[counts[second_line][1]:]
    again = lines_of(fay, m6, " left, ", mark)[0]
    waited = seconds_in(again[-1], "try 2,") if len(again) == 2 else None
    c.check("6.3", f"a wake whose packet arrived and whose proof did not (the stand-in left its first packet unproved, and wrote its "
                   f"push): the node sends it again when T has passed since Reticulum reported no proof (it waited {waited} s) and "
                   f"a path is known, the second packet is proved, and the wake is done. Two packets left the node and one proof "
                   f"came back, for the second; the bridge wrote two pushes with one id",
            told == ["try 1", "unproved 1", "asked", "try 2", "proved 2"] and waited is not None and one_hop <= waited < one_hop + 0.5
            and len(packets) == 2 and [hash for hash, _ in proofs] == [packets[1][0]] and len(pushes) == 2
            and len({push["payload"]["rfed"]["id"] for _, push in pushes}) == 1
            and pushes[0][1]["payload"]["rfed"]["id"] == wake_id(fay.alias.address, transient_id(m6)).hex()
            and second.no_push("fay's token"), [told, waited, len(packets), len(proofs), len(pushes)])

    # ---- 4. a relay that has gone
    told = ended(node, dov.alias, transient_id(m4), mark,
                 bound=max(1.0, began + 2 * one_hop + for_a_path + 2 * NETWORK_BOUND - time.time()))
    failed, gave_up = lines_of(dov, m4, " was not proved, ", mark), lines_of(dov, m4, " was not delivered: no path to", mark)
    packets = from_node(lost_line, lost.address)[counts[lost_line][0]:]
    asks = [when for when in asked_in(lost_line.packets(1, times=True), lost.address)]
    took = gave_up[1][0] - failed[1][0] if gave_up[1] and failed[1] else None
    whole = gave_up[1][0] - packets[0][1] if gave_up[1] and packets else None
    c.check("6.3", f"a relay that has gone: the node has its path, the relay is stopped (the line to it went dead first, so "
                   f"nothing told the node's Reticulum), and nobody answers for it. One packet "
                   f"leaves the node. When Reticulum reports no proof the node drops the path. When T has passed it asks the "
                   f"network, once; no answer comes in Reticulum's own time for a path request ({for_a_path:g} s), and the node "
                   f"gives the wake up with \"not delivered: no path\": {took and round(took, 3)} s after the failure, which is T "
                   f"and that time, and {whole and round(whole, 3)} s after the packet. No second packet left it",
            told == ["try 1", "unproved 1", "asked", "no path"] and len(packets) == 1 and len(asks) == 1
            and failed[1] and asks[0] >= failed[1][0] + one_hop - 0.05 and took is not None
            and one_hop + for_a_path - 0.05 <= took < one_hop + for_a_path + 0.5
            and "[Warning]" in gave_up[0][0] and "(1 of its tries had left)" in gave_up[0][0]
            and not toward_node(lost_line)[counts[lost_line][1]:] and "exited" in gone, [told, len(packets), len(asks), took, gone])

    # ---- 2. a relay that takes the packets and proves none
    told = ended(node, cyd.alias, transient_id(m2), mark, bound=max(1.0, began + 6 * one_hop + 3 * NETWORK_BOUND - time.time()))
    left, left_at = lines_of(cyd, m2, " left, ", mark)
    failed, failed_at = lines_of(cyd, m2, " was not proved, ", mark)
    gave_up, gave_up_at = lines_of(cyd, m2, " was not delivered through the bridge", mark)
    packets = from_node(mute_line, mute.address)[counts[mute_line][0]:]
    pushes = mute.wait_arrivals("cyd's token", 3, NETWORK_BOUND)
    whole = len(left) == 3 and len(failed) == 2 and len(gave_up) == 1 and len(packets) == 3
    T = seconds_in(failed[0], "Reticulum gave") if failed else None
    waited = [seconds_in(left[1], "try 2,"), seconds_in(left[2], "try 3,")] if whole else [None, None]
    c.check("6.3", "a relay that takes every packet and proves none: the wake goes out three times and no fourth, each time as a new "
                   "packet, and after the third the node gives it up and says \"not delivered\". The path is dropped after "
                   "the first failure only, and the network is asked for another when the wait before try 2 is over",
            told == ["try 1", "unproved 1", "asked", "try 2", "unproved 2", "try 3", "not delivered"] and whole
            and len({hash for hash, _ in packets}) == 3 and not toward_node(mute_line)[counts[mute_line][1]:]
            and len(pushes) == 3 and len({push["payload"]["rfed"]["id"] for _, push in pushes}) == 1, [told, len(packets), len(pushes)])
    if whole:
        reported = [failed_at[0] - left_at[0], failed_at[1] - left_at[1], gave_up_at[0] - left_at[2]]
        measured = [left_at[1] - failed_at[0], left_at[2] - failed_at[1]]
        on_line = [when - packets[0][1] for _, when in packets]
        c.check("6.3", f"T is the time Reticulum gave try 1 for its proof: {T} s to this relay, one hop away, as stock RNS gives it. "
                       f"Try 2 went {waited[0]} s after Reticulum reported no proof of try 1, not before T; try 3 went {waited[1]} s "
                       f"after it reported none of try 2, not before twice T (the node's own count of each wait; as the rig read "
                       f"the node's lines they were {measured[0]:.3f} and {measured[1]:.3f} s). Neither wait has a random part: "
                       f"each ended within half a second of its length",
                T is not None and abs(T - one_hop) < 0.001 and T <= waited[0] < T + 0.5 and 2 * T <= waited[1] < 2 * T + 0.5
                and all(abs(got - want) < 0.25 for got, want in zip(measured, waited)), [T, waited, measured])
        c.check("6.3", f"Reticulum reported no proof {reported[0]:.3f}, {reported[1]:.3f} and {reported[2]:.3f} s after each packet "
                       f"left (as the rig read the node's lines, which is good to a few hundredths of a second): its {T} s, and up "
                       f"to a second and a quarter more, since it looks at its receipts once a second. The second and third packets "
                       f"passed the line {on_line[1]:.3f} and {on_line[2]:.3f} s after the first, and the wake was given up "
                       f"{gave_up_at[0] - left_at[0]:.3f} s after it came due",
                all(T - 0.05 <= each < T + 1.5 for each in reported)
                and all(abs((when - packets[0][1]) - (at - left_at[0])) < 0.25 for (_, when), at in zip(packets, left_at)),
                [reported, on_line])
        c.check("6.3", "the node says each try that was not proved, and the wake it gives up, in its log with the relay, at a level "
                       "it shows by default: the two tries as a notice, the wake given up as a warning",
                all("[Notice]" in line and f"through the bridge {pretty(mute.address)}" in line for line in failed)
                and "[Warning]" in gave_up[0] and f"through the bridge {pretty(mute.address)}" in gave_up[0], tails(failed + gave_up))
    time.sleep(2 * QUIET)
    session, answer = cyd.hello(node)
    session.close()
    c.check("6.3", "a wake that is given up is never sent later, and nothing else follows from it: no fourth packet came from the "
                   "node, the relay is still registered, and the message waits for the device, whose next hello counts it",
            len(from_node(mute_line, mute.address)) == counts[mute_line][0] + 3 and mute.no_push("cyd's token")
            and same([answer[3], answer[5]], [[[cyd.alias.address, mute.address]], 1]), [answer[3], answer[5]])

    # ---- 8. a node that stops with a wake unfinished
    mark = len(node.lines)
    held = len(from_node(mute_line, mute.address))
    m8 = message_for(hal, "its wake is unfinished when the node stops")
    node.wait_log(f"{wake_of(hal.alias, transient_id(m8))} left, ", NETWORK_BOUND, mark)
    left = lines_of(hal, m8, " left, ", mark)[1][0]
    arrived = mute.wait_arrivals("hal's token", 1, NETWORK_BOUND)
    how = node.stop()
    forgot = node.log_lines("wake(s) were not finished", mark)
    tables = [name for name, in node.rows("SELECT name FROM sqlite_master WHERE type = 'table'")]
    c.check("6.3", "a node keeps a wake it has not finished in memory only. Stopped with one wake out and unproved, the node says "
                   "that it forgets one wake, and its store has no table that could hold one",
            how.endswith("terminated (0)") and len(arrived) == 1 and len(forgot) == 1 and "1 wake(s) were not finished" in forgot[0]
            and tables and not any("wake" in name for name in tables), [how, tails(forgot), tables])
    mark = len(node.lines)
    node.start()
    s, _ = sender.hello(node)

    # ---- 5(a). no path as the wake comes due, and the relay can be reached: the first wake after a restart
    rig.pace()          # the rig's Reticulum will answer the node's path request with an announce
    m5a = message_for(ada, "the first wake after the node's restart")
    told = ended(node, ada.alias, transient_id(m5a), mark)
    wakes = ada.alias.wait_wakes(2)
    c.check("6.3", "a wake that comes due with no path, for a relay that can be reached. It is the first wake after the restart of a "
                   "node that runs no transport, whose Reticulum kept no path: the node asks the network, the wake's try 1 goes "
                   "when the answer is in and not before, and it is proved. One packet arrived",
            told == ["asked", "try 1", "proved 1"]
            and in_turn(node, mark, f"{wake_of(ada.alias, transient_id(m5a))} waits for a path to the wake address: the network was asked",
                        took_path(ada.alias.address), f"{wake_of(ada.alias, transient_id(m5a))} left, ")
            and same(wakes[1], [node.hash, transient_id(m5a), None]) and ada.alias.quiet(2), told)

    # ---- 8, further: the node that started again sends none of what it had not finished
    time.sleep(max(0.0, left + 2 * one_hop + 3.0 - time.time()))
    watched = time.time() - left
    session, answer = hal.hello(node)
    c.check("6.3", f"started again, the node sends nothing of the wake it had not finished: {watched:.0f} s after that wake's first "
                   f"packet, past the time its second would have gone, the node has written no line about a wake for that device, "
                   f"no further packet for the bridge came from it, and the bridge wrote no further push. The item is still there: "
                   f"the device's next hello counts it, and the device fetches it",
            not node.log_lines(f"A wake for {pretty(hal.alias.address)}", mark)
            and len(from_node(mute_line, mute.address)) == held + 1
            and len([push for push in mute.written() if push["token"] == "hal's token"]) == 1
            and answer[5] == 1 and same(fetch(session), [m8]), [watched, answer[5]])
    session.close()
    the_end(node, c, s)


# ==============================================================================
# shared: section 6.3, with the node as a program on a shared Reticulum instance
# ==============================================================================

def shared_run(rig, c, cleanup):
    # Every other run gives the node a Reticulum of its own. Here a stock Reticulum in a process of
    # the rig holds the interfaces (tests/shared.py), and the node joins it as a program does on a
    # computer where Reticulum already runs. The node then has a table of paths of its own beside
    # the instance's, and its packets leave through the instance. Reticulum's own times, as in `tries`.
    node = Node(rig, "shared", WAKES, outside=True, loglevel=7, shared=True)
    cleanup(node.stop)
    cleanup(node.stop_instance)
    node.start()
    line = Tap(rig, node, "shared-line", target=node.outside, listens=rig.port + 5, keeps=True)
    cleanup(line.stop)
    bridge = Bridge(rig, node, "shared-bridge", tap=line)
    cleanup(bridge.stop)
    node.learns_path(bridge.address)
    held = harness.sockets(node.proc.pid)
    c.check("6.3", "(the node as a program on a shared Reticulum instance) the node has no interface of its own: its process "
                   "listens nowhere, and every connection it holds is to the shared instance, which has the node's interfaces",
            held and not any("LISTEN" in each for each in held)
            and all(each.split("->")[-1].split()[0] in (f"127.0.0.1:{port}" for port in node.shared[1:]) for each in held)
            and logs(node, "Connected to locally available Reticulum instance", 0, QUIET), held)

    def from_node(address):
        """Each data packet for `address` that came from the node's side of the line: (the hash a proof of it names, when)."""
        return sent_to(line.packets(1, times=True), address)

    def toward_node():
        return proofs_in(line.packets(0, times=True))

    def asked():
        """When each path request for the bridge came from the node's side of the line."""
        return asked_in(line.packets(1, times=True), bridge.address)
    device = Device("ina")
    device.alias = Alias(rig, "ina's alias")
    bridge.register(device.alias, "ina's token")
    session, _ = device.hello(node)
    relay(session, device.alias, bridge)
    session.close()
    sender = Device("shared sender")
    s, _ = sender.hello(node)
    one_hop = proof_time(bridge.address)

    # ---- proved at once
    mark = len(node.lines)
    m1 = hand_up(s, sender.message_to(device.identity, "through the shared instance, and proved at once"))
    told = ended(node, device.alias, transient_id(m1), mark)
    push, _, _ = bridge.wait_push("ina's token")
    packets, proofs = from_node(bridge.address), toward_node()
    c.check("6.3", "a wake through a bridge leaves through the shared instance as one packet, the bridge's proof comes back "
                   "through it, and stock RNS in the node's own process takes it: the wake is done at its first try, with one push",
            told == ["try 1", "proved 1"] and len(packets) == 1 and [hash for hash, _ in proofs] == [packets[0][0]]
            and same(device.alias.open(push), [node.hash, transient_id(m1), None]) and bridge.no_push("ina's token"),
            [told, len(packets), len(proofs)])

    # ---- the packet arrived and its proof did not (case 6 of `tries`)
    mark = len(node.lines)
    before = len(packets), len(proofs), len(asked())
    bridge.proves(1)
    m2 = hand_up(s, sender.message_to(device.identity, "arrives, and its proof does not"))
    told = ended(node, device.alias, transient_id(m2), mark, bound=6 * one_hop + 3 * NETWORK_BOUND)
    about = wake_of(device.alias, transient_id(m2))
    failed, failed_at = node.log_lines(f"{about} was not proved, ", mark), node.when(f"{about} was not proved, ", mark)
    again = node.log_lines(f"{about} left, ", mark)
    packets, proofs, asks = from_node(bridge.address)[before[0]:], toward_node()[before[1]:], asked()[before[2]:]
    pushes = bridge.wait_arrivals("ina's token", 2, NETWORK_BOUND)
    T = seconds_in(failed[0], "Reticulum gave") if failed else None
    waited = seconds_in(again[1], "try 2,") if len(again) >= 2 else None
    after = [round(when - failed_at[0], 3) for when in asks] if failed_at else None
    c.note("6.3", "a wake whose first proof does not come, with the node on a shared instance, as it went: what the node wrote "
                  "of it; the packets for the bridge that left the shared instance; the proofs that came back; the path requests "
                  "for the bridge that left the shared instance, each in seconds after the node wrote that try 1 was not proved; "
                  "the pushes the bridge wrote; T; seconds from that report to try 2",
           [told, len(packets), len(proofs), after, len(pushes), T, waited])
    c.check("6.3", f"a wake whose packet arrived and whose proof did not (the stand-in left its first packet unproved, and wrote "
                   f"its push): the node drops the path, which drops it at the shared instance. When T has passed since the "
                   f"failure (T was {T} s) the node asks, and the shared instance, which has the path no longer, passes the "
                   f"question on to the network: one path request for the bridge left it, {after} s after the failure. The "
                   f"bridge answers, and the wake goes again ({waited} s after the failure) and is proved. Two packets left the "
                   f"shared instance and one proof came back, for the second; the bridge wrote two pushes with one id. (Asked at "
                   f"the failure itself, the shared instance answered from the path it had just been told to drop, the network "
                   f"was never asked, and tries 2 and 3 ended at the shared instance: seen in this run before the node asked "
                   f"only when the wait is over)",
            told == ["try 1", "unproved 1", "asked", "try 2", "proved 2"] and T is not None and waited is not None
            and T <= waited < T + 0.5 and len(asks) == 1 and T - 0.05 <= after[0] < T + 0.5
            and len(packets) == 2 and [hash for hash, _ in proofs] == [packets[1][0]]
            and len(pushes) == 2 and len({push["payload"]["rfed"]["id"] for _, push in pushes}) == 1
            and pushes[0][1]["payload"]["rfed"]["id"] == wake_id(device.alias.address, transient_id(m2)).hex()
            and bridge.no_push("ina's token"), [told, T, waited, after, len(packets), len(proofs), len(pushes)])

    # ---- no path as a wake comes due: the node is started again, and the shared instance has run on
    how = node.stop()
    mark = len(node.lines)
    node.start()
    s, _ = sender.hello(node)
    before = len(from_node(bridge.address)), len(asked())
    m3 = hand_up(s, sender.message_to(device.identity, "the first wake after the node's restart"))
    told = ended(node, device.alias, transient_id(m3), mark)
    push, _, _ = bridge.wait_push("ina's token")
    c.check("6.3", "the node is stopped and started again, and the shared instance has run on. The node's own Reticulum then has no "
                   "path to the bridge, and the shared instance has one. The wake waits and the node asks; the shared instance "
                   "answers from its own table, and asks the network nothing (no path request for the bridge left it); the "
                   "wake's try 1 goes when that answer is in, and is proved. One packet left the shared instance",
            how.endswith("terminated (0)") and told == ["asked", "try 1", "proved 1"]
            and len(from_node(bridge.address)) == before[0] + 1 and len(asked()) == before[1]
            and same(device.alias.open(push), [node.hash, transient_id(m3), None]) and bridge.no_push("ina's token"), [how, told])
    the_end(node, c, s)


# ==============================================================================
# two-wakes: section 6.1, at most two wakes on their way to a device
# ==============================================================================

def two_wakes_run(rig, c, cleanup):
    """Section 6.1: a node has at most two wakes on their way to a device, one that has left and one
    waiting behind it, and a wake stands for every item that came due before it left. 30 messages come
    for a device whose wake address takes every packet and proves none, one request after another; a
    peer hands over 30 posts for another such device at once; and 30 messages come for a device whose
    wake address proves every packet. Every time is Reticulum's own, as in `tries`: a wake that is
    never proved takes about six times the proof time of one hop."""
    node = Node(rig, "two-wakes", WAKES, outside=True, loglevel=7)      # log level 7: Reticulum says when it takes in a path
    cleanup(node.stop)
    node.start()
    sender = Device("two-wakes sender")
    s, _ = sender.hello(node)
    Y = channel("two-wakes")

    def person(name, wakes_for=None):
        """A device that hosts its wake address, announced, with one relay straight to it; with
        `wakes_for`, subscribed to that channel with the wake flag."""
        device = Device(name)
        hosting(node, device)
        session, _ = device.hello(node)
        relay(session, device.alias)
        if wakes_for is not None:
            session.ask("/channel/subscribe", [wakes_for, True])
        session.close()
        return device
    silent, together, awake = person("never proves"), person("never proves, posts", Y), person("proves all")
    silent.alias.proves(-1)
    together.alias.proves(-1)

    def item(message):
        return transient_id(message)[:4].hex()

    def places(device, mark):
        """The wakes for `device` in the node's lines from `mark` on, in the order the wake thread wrote
        them: the most that had left and were not done at once, the most waiting at once, the items
        whose wake left (in order), those whose wake waited, each item that joined a wake as (item, the
        wake's item, "has not left yet" or "waits"), and the items whose wake was proved."""
        wake_address, address = pretty(device.alias.address), pretty(device.address)
        out, waiting, most = set(), set(), [0, 0]
        left, waited, joined, proved = [], [], [], []
        with node.wrote:
            lines = node.lines[mark:]
        for line in lines:
            join = re.search(r"Item ([0-9a-f]{8}) for (<[0-9a-f]+>) joins the wake for item ([0-9a-f]{8}), which "
                             r"(has not left yet|waits)", line)
            if join and join.group(2) == address:
                joined.append((join.group(1), join.group(3), join.group(4)))
                continue
            found = re.search(r"A wake for (<[0-9a-f]+>) \(item ([0-9a-f]{8})\)(.*)", line)
            if not found:
                continue
            who, hash, rest = found.groups()
            if who == address and rest.startswith(" waits: "):
                waiting.add(hash)
                waited.append(hash)
            elif who == wake_address and re.match(r" left, .*?: try 1\b", rest):
                waiting.discard(hash)
                out.add(hash)
                left.append(hash)
            elif who == wake_address and (rest.startswith(" was proved") or rest.startswith(" was not delivered")):
                out.discard(hash)
                if rest.startswith(" was proved"):
                    proved.append(hash)
            most = [max(most[0], len(out)), max(most[1], len(waiting))]
        return most, left, waited, joined, proved

    def decided(device, mark, count, bound=NETWORK_BOUND):
        """Wait until the node has decided the wake of each of `count` items for the device: it left,
        waited, or joined a wake."""
        ends = time.time() + bound
        while time.time() < ends:
            _, left, waited, joined, _ = places(device, mark)
            if len(set(left) | set(waited)) + len(joined) >= count:
                return True
            time.sleep(0.1)
        return False

    # ---- 30 messages, one request after another, for a device whose wake address never proves
    mark = len(node.lines)
    sent = [hand_up(s, sender.message_to(silent.identity, f"for a device that never proves, {n:02}")) for n in range(30)]
    decided(silent, mark, 30)
    most, left, waited, joined, _ = places(silent, mark)
    c.check("6.1", "30 messages for a device whose wake address takes every packet and proves none, one request after another: the "
                   "first message's wake leaves at once, the second's waits behind it, and the other 28 join the one that waits. The "
                   "device has at most two wakes on their way at once",
            most == [1, 1] and left == [item(sent[0])] and waited == [item(sent[1])]
            and sorted(joined) == sorted((item(m), item(sent[1]), "waits") for m in sent[2:]), [most, left, waited, len(joined)])

    # ---- 30 posts a peer hands over at once, for another device whose wake address never proves
    peer = ScriptedNode(rig, "a peer that hands over 30 posts")
    peer.announce()
    node.wait_log(f"Node {pretty(peer.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    posts = [f"a post handed over with 29 others, {n:02}".encode() for n in range(30)]
    gave = peer.give(peer.link(node), [(Y, None, post, False) for post in posts])
    decided(together, mark, 30)
    most_t, left_t, waited_t, joined_t, _ = places(together, mark)
    c.check("6.1", "30 posts that a peer hands over at once, for a device that subscribes with the wake flag and whose wake address "
                   "proves none: they come due together, and one wake stands for all 30. The first post's wake takes in the other 29 "
                   "before it leaves, and no wake waits behind it",
            gave[0][0] is True and len(gave[0][1]) == 30 and len(left_t) == 1 and waited_t == [] and len(joined_t) == 29
            and all(into == left_t[0] and state == "has not left yet" for _, into, state in joined_t),
            [len(gave[0][1]) if type(gave[0]) is list and len(gave[0]) == 2 else gave[0], left_t, waited_t, len(joined_t)])

    # ---- the first wake of each is given up
    unproved = f"{wake_of(silent.alias, transient_id(sent[0]))} was not proved, "
    node.wait_log(unproved, 30.0 + NETWORK_BOUND, mark)
    T = seconds_in(node.log_lines(unproved, mark)[0], "Reticulum gave")      # the time Reticulum gave try 1 for its proof
    node.wait_log(f"{wake_of(silent.alias, transient_id(sent[0]))} was not delivered", 6 * T + 3 * NETWORK_BOUND, mark)
    node.wait_log(f"{wake_of(silent.alias, transient_id(sent[1]))} left, ", NETWORK_BOUND, mark)
    node.wait_log(f"A wake for {pretty(together.alias.address)} (item {left_t[0] if left_t else '?'}) was not delivered",
                  6 * T + 3 * NETWORK_BOUND, mark)
    time.sleep(QUIET)
    first = story(node, silent.alias, transient_id(sent[0]), mark)
    most, left, waited, joined, _ = places(silent, mark)
    most_t, left_t, waited_t, joined_t, _ = places(together, mark)
    c.check("6.1", "the first wake goes out three times, none is proved, and it is given up. Then the wake that waited leaves, and no "
                   "other: two wakes in all for the 30 messages, and at no moment were more than two on their way",
            first[0] == "try 1" and first[-1] == "not delivered" and left == [item(sent[0]), item(sent[1])] and most == [1, 1]
            and in_turn(node, mark, f"{wake_of(silent.alias, transient_id(sent[0]))} was not delivered",
                        f"{wake_of(silent.alias, transient_id(sent[1]))} left, "), [first, most, left])
    c.check("6.1", "and for the 30 posts handed over at once, exactly one wake: given up after its three tries, with nothing behind it",
            len(left_t) == 1 and waited_t == [] and most_t == [1, 0], [left_t, waited_t, most_t])
    session, answer = silent.hello(node)
    got = fetch(session)
    session.close()
    c.check("6.1", "the device collects all 30 messages at its next hello: the answer counts the 30 that LXMF holds for it, and it "
                   "fetches all 30", answer[5] == 30 and sorted(got) == sorted(sent), [answer[5], len(got)])
    session, answer = together.hello(node)
    pages = session.drain(Y)
    session.close()
    c.check("6.1", "and the other collects all 30 posts: the answer counts 30 waiting under the channel, and its pulls hand over all 30",
            same(answer[4], [[Y, 30]]) and sorted(post for page in pages for post in page[0]) == sorted(posts),
            [answer[4], sum(len(page[0]) for page in pages)])

    # ---- 30 messages for a device whose wake address proves every packet
    mark = len(node.lines)
    sent = [hand_up(s, sender.message_to(awake.identity, f"for a device that proves, {n:02}")) for n in range(30)]
    decided(awake, mark, 30)
    ends = time.time() + NETWORK_BOUND
    while time.time() < ends:
        most, left, waited, joined, proved = places(awake, mark)
        if sorted(proved) == sorted(left) and set(waited) <= set(left):
            break
        time.sleep(0.1)
    c.check("6.1", f"30 messages for a device whose wake address proves every packet: {len(left)} wakes left and each was proved, "
                   f"{len(joined)} messages joined a wake, and at no moment were more than two on their way",
            most[0] <= 1 and most[1] <= 1 and left and sorted(proved) == sorted(left) and set(waited) <= set(left)
            and len(left) + len(joined) == 30 and len(set(left)) == len(left), [most, len(left), len(waited), len(joined)])
    session, answer = awake.hello(node)
    got = fetch(session)
    session.close()
    last = hand_up(s, sender.message_to(awake.identity, "after the others"))
    told = ended(node, awake.alias, transient_id(last), mark)
    c.check("6.1", "every message still reaches the device: its next hello counts the 30 that LXMF holds for it, and it fetches "
                   "all 30. A message after that brings a wake of its own again, which leaves at once and is proved",
            answer[5] == 30 and sorted(got) == sorted(sent) and told == ["try 1", "proved 1"], [answer[5], len(got), told])
    the_end(node, c, s)


# ==============================================================================
# backup: section 7, with a home node and a backup node
# ==============================================================================

def backup_run(rig, c, cleanup):
    # Two nodes, each joined to the rig alone. No node hears the other, and nothing syncs between
    # them: node peer sync is section 9. Where section 7 needs "what arrived here", the checks hand
    # the same post or message to both nodes themselves.
    # Reticulum's log level 7 at both: there it says when it takes in a path, which is what the
    # checks wait for before they expect a wake to leave.
    home = Node(rig, "home", WAKES, loglevel=7)
    backup = Node(rig, "backup", WAKES, outside=True, loglevel=7)
    cleanup(home.stop)
    cleanup(backup.stop)
    first = home.start()
    second = backup.start()
    c.equal("7.1", "backup is on by default: two nodes whose settings do not name it both announce `backup` true",
            [unpack(rig.heard[first][3]), unpack(rig.heard[second][3])], [[b"rfed", None, 3, True]] * 2)
    outsider = Outsider(rig, backup, "listener")        # a third Reticulum instance, joined to the backup node alone
    cleanup(outsider.stop)

    a_silent_registration(backup, c, outsider)
    silent_rows(backup, c)
    activating(backup, c)
    back_to_silent(backup, c)
    two_hellos(backup, c)
    the_app(home, backup, c)
    how = outsider.stop()
    c.check("node", "the third instance stops when it is told to", how.endswith("exited"), how)
    silent_lifetimes(rig, backup, c)
    the_end(home, c)


def a_silent_registration(node, c, outsider):
    """Section 7.1: a silent registration takes every request an active one takes."""
    rig = node.rig
    X = channel("backup/x")
    club = Distro(rig, "backup/club")
    phone = Device("phone")
    alias = Alias(rig, "the phone's alias")
    session, answer = phone.hello(node, active=False)
    c.equal("7.1", "a node that takes backup registrations answers a silent hello as an active one: a device's first hello, silent, "
                   "is answered [true, [], [], [], [], 0, nil]", answer, [True, [], [], [], [], 0, None])
    asked = {"/channel/subscribe": session.ask("/channel/subscribe", [X, True]),
             "/distro/register": session.ask("/distro/register", club.registration(phone)),
             "/notify/register": session.ask("/notify/register", [alias.key, None]),
             "/channel/publish": session.ask("/channel/publish", [X, b"a post through the backup node", None])}
    said = lxmf_app_data("A Distro whose only device here is silent")
    announce = club.announce(said)
    mark, asked_at = len(node.lines), time.time()
    asked["/distro/announce"] = session.ask("/distro/announce", announce)
    app_data, key, heard_at = outsider.heard(club.address)
    sent = logs(node, f"Sent the announce of Distro {pretty(club.address)}", mark)
    message = phone.message_to(club.identity, "Distro Sync from a silent device")
    asked["/distro/sync"] = session.ask("/distro/sync", synced(message, os.urandom(32)))
    elsewhere = phone.message_to(RNS.Identity(), "an upload from a silent device")
    asked["/propagation/upload"] = session.ask("/propagation/upload", upload(elsewhere, pn_stamp(elsewhere, at_least=1)))
    c.check("7.1", f"a silent registration takes every request an active one takes: on a link whose hello was silent the device "
                   f"subscribes, registers under a Distro, registers a relay, posts, hands in the Distro's announce, sends a Distro "
                   f"Sync message and uploads an LXMF message, each answered [true] ({len(asked)} requests)",
            all_are(asked, [True]), others(asked, [True]))
    c.equal("7.1", "and it pulls and fetches there: with nothing waiting, each pull is an empty page and LXMF's /get an empty list. "
                   "Its own post, in a channel it subscribes to, was not queued for it either",
            [session.pull(X), session.pull(), fetch(session)], [(NOTHING, False), (NOTHING, False), []])
    c.equal("3.2", "the hello's lists 1 to 3 name what the device registered while silent, as they would at its home node: its channel "
                   "with its wake flag, its Distro with \"the node holds this Distro's announce\", its relay",
            session.ask("/hello", SILENT)[1:4], [[[X, True]], [[club.address, True]], [[alias.address, None]]])
    c.check("5.2", "a Distro whose only registration here is silent has its announce kept and sent as any Distro's: a third Reticulum "
                   "instance, joined to this node alone, took it in at once, with the Distro's key and its app_data",
            app_data == said and key == club.key and heard_at - asked_at < 1.0 and sent, [app_data, f"{heard_at - asked_at:.2f} s after the request"])
    answer = session.ask("/hello", [True, 60])
    c.equal("7.2", "(how this build reads it) the store keeps no sender with an item, so what a hello with `since` queues is "
                   "measured on the items alone: this device's own post of the span, which Channel Fanout hands a poster's own "
                   "device anyway (4.3), and also its own Distro Sync message, which the node did not hand back to it when it "
                   "was handed in (5.5). The device pulls both, and knows them by their hashes",
            [sorted(answer[4]), session.pull(X)[0][1], session.pull()[0][1]],
            [sorted([[X, 1], [club.address, 1]]), [b"a post through the backup node"], [message]])
    removed = [session.ask("/channel/unsubscribe", X), session.ask("/distro/unregister", club.address),
               session.ask("/notify/unregister", [alias.address, None])]
    c.equal("7.1", "and it removes each of them there as at its home node",
            [removed, session.ask("/hello", SILENT)[1:4]], [[[True]] * 3, [[], [], []]])
    session.close()


def silent_rows(node, c):
    """Sections 7.2 and 3.4: every row of the table of section 6.1 for a device whose registration is
    silent, holding its link and holding none. The device has a relay, straight to a wake address the
    node holds a path to, and one of its channels has the wake flag: were its registration active, it
    would be pushed to, or woken."""
    rig = node.rig
    flagged, unflagged = channel("silent/flagged"), channel("silent/unflagged")
    club = Distro(rig, "silent/club")
    tab, mate = Device("silent tab"), Device("silent mate")
    hosting(node, tab)
    session, _ = tab.hello(node, active=False)
    session.ask("/distro/register", club.registration(tab))
    session.ask("/channel/subscribe", [flagged, True])
    session.ask("/channel/subscribe", [unflagged, False])
    relay(session, tab.alias)
    session.close()
    m = register(mate, node, club, stay=True)       # the Distro's other device, active: it sends, holds its link, and confirms
    number = iter(range(1, 1000))

    def post(hash):
        body = f"post {next(number)} for a silent device".encode()
        m.ask("/channel/publish", [hash, body, None])
        return body

    def for_distro():
        return hand_up(m, mate.message_to(club.identity, f"message {next(number)} for the Distro"))

    def distro_sync():
        message = mate.message_to(club.identity, f"Distro Sync message {next(number)}")
        m.ask("/distro/sync", synced(message, os.urandom(32)))
        return message

    def for_device():
        return hand_up(m, mate.message_to(tab.identity, f"message {next(number)} for the device"))

    rows = [
        ("an LXMF message for its Device Address", "an LXMF message", tab.address, for_device),
        ("a message for its Distro", "a Distro message", club.address, for_distro),
        ("a Distro Sync message from another of the user's devices", "a Distro Sync message", club.address, distro_sync),
        ("a post in a channel it subscribes to with the wake flag", "a post", flagged, lambda: post(flagged)),
        ("a post in a channel it subscribes to without the wake flag", "a post", unflagged, lambda: post(unflagged)),
    ]
    HOLDS, NO_LINK = "holds its link", "holds no link"
    began = time.time()
    lxmf, kept, pushes = [], {club.address: [], flagged: [], unflagged: []}, 0
    for row, what, under, arrive in rows:
        for state in (HOLDS, NO_LINK):
            mark = len(node.lines)
            session = tab.hello(node, active=False)[0] if state == HOLDS else None
            item = arrive()
            said = logs(node, nothing_for(tab, what, under), mark)
            unsent = (session is None or session.quiet(0)) and tab.alias.quiet(0, 0 if session else QUIET)
            undecided = not node.log_lines(f"Not given live to {pretty(tab.address)}", mark)
            if session is None:
                session, answer = tab.hello(node, active=False)
            else:
                answer = session.ask("/hello", SILENT)
            pushes += len(session.pushes)
            if what == "an LXMF message":
                lxmf.append(item)
                c.check("7.2", f"{row}; its registration is silent and it {state}: LXMF holds the message, and position 5 of the "
                               f"hello counts it. It is not pushed, and the device is not woken though it has a relay",
                        said and unsent and undecided and same(answer[4:6], [[], len(lxmf)]), [said, unsent, undecided, answer[4:6]])
            else:
                kept[under].append(item)
                pulled = session.pull(under) if what == "a post" else session.pull()
                c.check("7.2", f"{row}; its registration is silent and it {state}: the node keeps it and nothing more. Nothing is "
                               f"queued (the hello lists nothing waiting, and a pull is an empty page), nothing is pushed, and "
                               f"the device is not woken though it has a relay",
                        said and unsent and undecided and same(answer[4], []) and same(pulled, (NOTHING, False)),
                        [said, unsent, undecided, answer[4], pulled])
            session.close()

    # ---- what was kept, and where
    since = int(time.time() - began) + 2
    session, answer = tab.hello(node, since=since)
    c.equal("7.2", "each of those items is in the store, with the time it arrived: when the device's hello makes its registration "
                   "active with a `since` that covers them, the answer lists all eight as waiting",
            sorted(answer[4]), sorted([[club.address, 4], [flagged, 2], [unflagged, 2]]))
    c.equal("7.2", "and the device pulls them, each as it was handed in, in the order they arrived",
            [session.pull()[0][1], session.pull(flagged)[0][1], session.pull(unflagged)[0][1]],
            [kept[club.address], kept[flagged], kept[unflagged]])
    c.equal("8", "LXMF's own /get is untouched by the registration's state: the two LXMF messages were in LXMF's store all along, "
                 "position 5 says 2, and the device fetches both with /propagation/get",
            [answer[5], sorted(fetch(session))], [2, sorted(lxmf)])
    c.check("3.4", "a device whose registration is silent is sent nothing: in all ten cases not one push reached it, on a link it "
                   "held, and not one wake", pushes == 0 and len(tab.alias.packets) == 0, f"{pushes} pushes, {len(tab.alias.packets)} wakes")
    session.close()
    body = post(flagged)
    c.equal("7.1", "from its active hello on the node serves the device as sections 4 to 6 say, wakes included: the next post in its "
                   "flagged channel, with no link held, is queued and wakes it, and the wake names this node. So the relay worked "
                   "all along: it was the silent registration that kept the device from being woken",
            tab.alias.wait_wakes(1), [[node.hash, post_hash(flagged, body), flagged]])
    session, answer = tab.hello(node)
    session.pull(flagged)
    session.ask("/forget")
    session.close()
    m.close()


def activating(node, c):
    """Sections 3.2 (step 4) and 7.2: the hello that makes a silent registration active, and its `since`."""
    rig = node.rig
    P = channel("since/posts")
    G = Distro(rig, "since/distro")
    sender = Device("since sender")
    s = register(sender, node, G, stay=True)        # an active device of the Distro: it sends, holds its link, and confirms
    number = iter(range(1, 1000))

    def post():
        body = f"post {next(number)} for a span".encode()
        s.ask("/channel/publish", [P, body, None])
        return body

    def silent(name, *distros):
        """A device with a silent registration here, subscribed to P and registered under `distros`. It holds no link."""
        device = Device(name)
        session, _ = device.hello(node, active=False)
        session.ask("/channel/subscribe", [P, False])
        for distro in distros:
            session.ask("/distro/register", distro.registration(device))
        session.close()
        return device

    span, nil, still, zero = silent("span", G), silent("nil"), silent("still"), silent("zero")
    half = Device("half")
    subscribe(half, node, P)                        # active, and holds no link: what arrives is queued for it
    joiner = Device("joiner")
    joiner.hello(node, active=False)[0].close()     # silent, with nothing registered yet (its registration ends with its link)
    late, _ = Device("late").hello(node)            # active, holds its link, subscribes only after the posts have arrived

    # ---- one post outside the span, and one post and two messages inside it
    outside = post()
    arrived = time.time()                           # the answer has come: the post arrived before this moment
    session, answer = half.hello(node, active=False)
    c.equal("7.2", "(a device that was active when the first post arrived has it queued, and keeps it queued when its hello makes "
                   "the registration silent)", answer[4], [[P, 1]])
    session.close()
    time.sleep(max(0.0, arrived + 2.0 - time.time()))
    inside = post()
    message = hand_up(s, sender.message_to(G.identity, "a message for the Distro, inside the span"))
    sync = sender.message_to(G.identity, "a Distro Sync message, inside the span")
    s.ask("/distro/sync", synced(sync, os.urandom(32)))
    session = span.link(node)                       # the link is up before the moment the hello is to be sent
    time.sleep(max(0.0, arrived + 4.0 - time.time()))
    answer = session.ask("/hello", [True, 3])
    c.equal("7.2", "a hello that makes a silent registration active, with `since` = 3, sent 4 seconds after one post arrived and 2 "
                   "seconds after another: the post that arrived one second inside the span is queued and the one that arrived "
                   "one second outside it is not. The answer's list 4 names what waits: that post, and the Distro's message and "
                   "Distro Sync message that arrived with it",
            sorted(answer[4]), sorted([[P, 1], [G.address, 2]]))
    c.equal("7.2", "the device pulls what the answer lists, and no push and no wake comes of the hello",
            [session.pull(P), session.pull(), session.quiet(0)], [([True, [inside], False], True), ([True, [message, sync], False], True), True])
    session.close()

    # ---- `since` nil, and a registration made active a second time
    session, answer = nil.hello(node)
    c.equal("3.2", "a hello that makes a silent registration active with `since` nil queues nothing", answer[4], [])
    answers = [session.ask("/hello", SILENT)[4], session.ask("/hello", [True, 3600])[4]]
    c.equal("7.2", "the registration can be made silent and active again: the hello that then gives a `since` queues what the span "
                   "covers, both posts here", answers, [[], [[P, 2]]])
    c.equal("7.2", "they are pulled in the order they arrived", session.pull(P), ([True, [outside, inside], False], True))
    answers = [session.ask("/hello", SILENT)[4], session.ask("/hello", [True, 3600])[4]]
    c.equal("7.2", "(how this build reads it) the node keeps no record of what a device has had: a later activation whose span "
                   "covers the same posts queues them again, and the device, which knows an item by its hash, has them twice",
            [answers, session.pull(P)], [[[], [[P, 2]]], ([True, [outside, inside], False], True)])
    session.close()

    # ---- a hello that changes nothing, and a device's first hello
    session, answer = still.hello(node, active=False, since=3600)
    c.equal("3.2", "`since` is ignored at a hello that changes nothing: silent to silent, nothing is queued, though the store holds "
                   "two posts of the device's channel", [answer[4], session.pull(P)], [[], (NOTHING, False)])
    session.close()
    late.ask("/channel/subscribe", [P, False])
    c.equal("3.2", "and active to active: a device that subscribed after the posts arrived is queued none of them by a hello with "
                   "`since`", late.ask("/hello", [True, 3600])[4], [])
    late.close()
    session, answer = Device("first").hello(node, since=3600)
    c.equal("3.2", "and it is ignored at a device's first hello here", answer, [True, [], [], [], [], 0, None])
    session.close()

    # ---- what "arrived here for the device" takes in
    session, _ = joiner.hello(node, active=False)
    session.ask("/channel/subscribe", [P, False])
    session.ask("/distro/register", G.registration(joiner))
    c.equal("7.2", "(how this build reads \"arrived here for the device\") the span is measured on the items alone: a silent device "
                   "that subscribes and registers after they arrived, and then says an active hello with `since`, is queued the "
                   "posts of that channel and the messages of that Distro that arrived in the span. The node keeps no time for a "
                   "subscription", sorted(session.ask("/hello", [True, 3600])[4]), sorted([[P, 2], [G.address, 2]]))
    session.ask("/forget")
    session.close()

    # ---- an item already queued
    session, answer = half.hello(node, since=3600)
    c.equal("7.2", "an item already queued for the device is not queued a second time: the device that had the first post queued "
                   "finds two posts waiting, not three, and pulls each once",
            [answer[4], session.pull(P)], [[[P, 2]], ([True, [outside, inside], False], True)])
    session.close()

    # ---- `since` 0
    session, answer = zero.hello(node, since=0)
    c.equal("3.2", "`since` 0 is a span of no seconds: nothing is queued", [answer[4], session.pull(P)], [[], (NOTHING, False)])
    session.close()

    # ---- when the device's registration here has ended
    gone = silent("gone")
    session, _ = gone.hello(node, active=False)
    session.ask("/forget")
    session.close()                                 # nothing registered and no link: the registration has ended (section 7.1)
    session, answer = gone.hello(node, since=3600)
    c.equal("7.1", "a registration lasts while the device holds its link here or has anything registered here. Once it has ended, "
                   "the device's next hello is a first hello: nothing says the registration was silent, and `since` is ignored",
            answer, [True, [], [], [], [], 0, None])
    session.close()
    s.close()


def back_to_silent(node, c):
    """Section 7.2: the hello that makes an active registration silent."""
    rig = node.rig
    P = channel("return/posts")
    ret, sender = Device("returner"), Device("return sender")
    hosting(node, ret)
    session, _ = ret.hello(node)
    session.ask("/channel/subscribe", [P, True])
    relay(session, ret.alias)
    session.close()
    s, _ = sender.hello(node)

    def post(text):
        body = text.encode()
        s.ask("/channel/publish", [P, body, None])
        return body

    one = post("while it is active and holds no link")
    c.equal("6.1", "(an active registration, for comparison: a post in the device's flagged channel, with no link held, is queued "
                   "and wakes it)", ret.alias.wait_wakes(1), [[node.hash, post_hash(P, one), P]])
    session, answer = ret.hello(node, active=False)
    c.equal("7.2", "a hello that makes an active registration silent: what is queued stays, and the answer lists it as waiting",
            answer[4], [[P, 1]])
    mark = len(node.lines)
    post("while it is silent")
    c.check("7.2", "nothing more is queued and nothing more is woken for: the next post is kept and nothing else, on the link the "
                   "device holds and at its relay",
            logs(node, nothing_for(ret, "a post", P), mark) and session.quiet(0) and ret.alias.quiet(1, 0)
            and same(session.ask("/hello", SILENT)[4], [[P, 1]]))
    c.equal("7.2", "what is queued can be pulled while the registration is silent", session.pull(P), ([True, [one], False], True))
    session.close()

    # ---- a push that was on its way when the hello made the registration silent
    session, answer = ret.hello(node)
    session.hold = threading.Event()                # the device leaves the next push unanswered for now
    mark = len(node.lines)
    three = post("on its way, and then not confirmed")
    arrived = session.wait_pushes(1)
    waiting = session.ask("/hello", SILENT)[4]      # the registration is silent now, and the push is still unanswered
    session.answer = [False, "busy"]
    session.hold.set()
    said = logs(node, not_given_live(ret, "a post", P, "no wake, its registration is silent"), mark)
    c.check("7.2", "a push that was on its way when the hello made the registration silent, and that the device then does not "
                   "confirm: its entry joins the queue and stays there, and the device is not woken for it though it has a relay "
                   "and the channel's wake flag",
            same(answer[4], []) and same(arrived, [["/channel/delivery", [P, three]]]) and same(waiting, []) and said
            and ret.alias.quiet(1) and same(session.ask("/hello", SILENT)[4], [[P, 1]]), [answer[4], arrived, waiting, said])
    c.equal("7.2", "and the device pulls it", session.pull(P), ([True, [three], False], True))
    session.close()

    session, _ = ret.hello(node)
    session.hold = threading.Event()
    four = post("on its way, and then confirmed")
    arrived = session.wait_pushes(1)
    session.ask("/hello", SILENT)
    session.answer = [True]
    session.hold.set()
    session.ask("/hello", SILENT)                   # a round trip, so that the node has had the device's [true]
    session.close()
    session, answer = ret.hello(node, active=False)
    c.check("7.2", "one that the device confirms after its silent hello is delivered: nothing of it is queued",
            same(arrived, [["/channel/delivery", [P, four]]]) and same(answer[4], []) and same(session.pull(P), (NOTHING, False)),
            [arrived, answer[4]])
    session.close()

    session, _ = ret.hello(node)
    session.hold = threading.Event()
    mark = len(node.lines)
    message = hand_up(s, sender.message_to(ret.identity, "an LXMF message on its way"))
    arrived = session.wait_pushes(1)
    session.ask("/hello", SILENT)
    session.answer = [False, "busy"]
    session.hold.set()
    said = logs(node, not_given_live(ret, "an LXMF message", ret.address, "no wake, its registration is silent"), mark)
    answer = session.ask("/hello", SILENT)
    c.check("7.2", "the same for an LXMF message for its Device Address that was on its way: not confirmed, it wakes no one. LXMF "
                   "holds it, position 5 of the hello counts it, and the device fetches it",
            same(arrived, [["/lxmf/delivery", message]]) and said and ret.alias.quiet(1) and answer[5] == 1
            and same(fetch(session), [message]), [arrived, said, answer[5]])
    session.ask("/forget")
    session.close()
    s.close()


def two_hellos(node, c):
    """Section 3.2, step 1: the last hello decides, also between two hellos on one link."""
    P = channel("two hellos")
    device, sender = Device("two hellos"), Device("two hellos sender")
    s, _ = sender.hello(node)

    def post(text):
        body = text.encode()
        s.ask("/channel/publish", [P, body, None])
        return body

    session, _ = device.hello(node)
    session.ask("/channel/subscribe", [P, False])
    a = post("a, while active")
    first = session.wait_pushes(1)
    answer = session.ask("/hello", SILENT)
    mark = len(node.lines)
    b = post("b, while silent")
    kept = logs(node, nothing_for(device, "a post", P), mark) and session.quiet(1)
    c.check("3.2", "two hellos on one link, active then silent: the last hello decides. The link stays the device's link and stays "
                   "open, the answer is the device's lists as ever, and the next post is not pushed on it",
            same(first, [["/channel/delivery", [P, a]]]) and same(answer, [True, [[P, False]], [], [], [], 0, None]) and kept
            and not session.closed.is_set(), [first, answer, kept])
    answer = session.ask("/hello", HELLO)
    third = post("c, while active again")
    c.check("3.2", "silent then active on the same link, with `since` nil: the hello queues nothing, and the next post is pushed "
                   "on the link again", same(answer[4], []) and same(session.wait_pushes(2)[1], ["/channel/delivery", [P, third]]), answer[4])
    session.ask("/hello", SILENT)
    mark = len(node.lines)
    d = post("d, while silent again")
    kept = logs(node, nothing_for(device, "a post", P), mark)
    answer = session.ask("/hello", [True, 600])
    c.check("3.2", "silent then active on the same link, with a `since` that covers all four posts: all four are listed as waiting "
                   "and pulled in the order they arrived, also the two the device was pushed while active (how this build reads "
                   "it: the node keeps no record of what a device has had). No push comes of the hello",
            kept and same(answer[4], [[P, 4]]) and session.quiet(2) and same(session.pull(P), ([True, [a, b, third, d], False], True)),
            [kept, answer[4]])
    session.ask("/forget")
    session.close()
    s.close()


def the_app(home, backup, c):
    """Section 7.3: the scripted device plays the app, against its home node and its backup node."""
    rig = home.rig
    news = channel("app/news")
    club = Distro(rig, "app/club")
    app, friend = Device("the app"), Device("a friend")
    hosting(home, app)                              # one alias and one wake address, and both nodes hold a path to it
    backup.learns_path(app.alias.address)
    announce = club.announce(lxmf_app_data("The app's Distro"))
    at = {home: friend.hello(home)[0], backup: friend.hello(backup)[0]}     # the friend's links: the way items arrive

    def registers(node, active):
        session, _ = app.hello(node, active=active)
        answers = [session.ask("/channel/subscribe", [news, True]), session.ask("/distro/register", club.registration(app)),
                   session.ask("/distro/announce", announce), session.ask("/notify/register", [app.alias.key, None])]
        lists = session.ask("/hello", [active, None])[1:4]
        session.close()
        return answers, lists

    def arrives(n, *nodes):
        """One post and one message for the Distro, handed to each of `nodes`: the same bytes at each."""
        body = f"news {n}".encode()
        message = friend.message_to(club.identity, f"for the club, {n}")
        its_stamp = pn_stamp(message, at_least=1)
        for node in nodes:
            for answer in (at[node].ask("/channel/publish", [news, body, None]), at[node].ask("/propagation/upload", upload(message, its_stamp))):
                if not same(answer, [True]):
                    raise TestFailure(f"an item was not taken at {node.name}: {harness.brief(answer)}")
        return body, message

    def collects(session):
        return session.pull(news)[0][1], session.pull()[0][1]

    def hashes(body, message):
        return sorted([post_hash(news, body), transient_id(message)])

    def named(wakes):
        """Which node each wake names, and the item hashes they name."""
        return [wake[0] for wake in wakes], sorted(wake[1] for wake in wakes)

    # ---- registered at both
    at_home, at_backup = registers(home, True), registers(backup, False)
    lists = [[[news, True]], [[club.address, True]], [[app.alias.address, None]]]
    c.check("7.3", "the app registers at its home node with an active hello and at its backup node with a silent one, and brings the "
                   "backup node's lists in step with its own: its channel, its Distro with the Distro's announce, and its relay "
                   "are registered at both, and the hello's lists 1 to 3 are the same at both",
            all_are(at_home[0] + at_backup[0], [True]) and same(at_home[1], lists) and same(at_backup[1], lists), [at_home, at_backup])

    # ---- the home node is up: it serves the device, and the backup node is silent
    mark = len(backup.lines)
    one = arrives(1, home, backup)
    handed = time.time()
    wakes = app.alias.wait_wakes(2)
    kept = logs(backup, nothing_for(app, "a post", news), mark) and logs(backup, nothing_for(app, "a Distro message", club.address), mark)
    session, answer = app.hello(home)               # woken: it links to the node the wake names
    got = collects(session)
    c.check("7.3", "with the home node up: a post and a message that reach both nodes while the app holds no link wake it once "
                   "each, both wakes naming the home node. The backup node keeps both and sends nothing. The app, woken, links to "
                   "the node the wake names, says an active hello and pulls",
            same(named(wakes), ([home.hash, home.hash], hashes(*one))) and kept and app.alias.quiet(2, 0)
            and same(sorted(answer[4]), sorted([[news, 1], [club.address, 1]])) and same(got, ([one[0]], [one[1]])), [wakes, kept, answer[4]])
    time.sleep(max(0.0, handed + 1.5 - time.time()))    # so that the first item is plainly older than the span the app will give
    session.ask("/hello", HELLO)
    heard = time.time()                             # when the app last heard from its home node
    session.close()

    # ---- the home node goes down with something queued for the device
    two = arrives(2, home, backup)
    wakes = app.alias.wait_wakes(4)[2:]
    how = home.stop()
    three = arrives(3, backup)                      # what arrives while the home node is down
    c.check("7.1", "from the moment the home node goes down until the app next finds it down, nothing wakes the device: the backup "
                   "node is not told, and keeps what arrives without a wake (the break the standard accepts)",
            how.endswith("terminated (0)") and same(named(wakes), ([home.hash, home.hash], hashes(*two))) and app.alias.quiet(4), [how, wakes])

    # ---- the app finds its home node down, and activates the backup registration
    began = time.time()
    try:
        Session(app, home).close()
        down = False
    except TestFailure:
        down = True
    took = time.time() - began
    since = math.ceil(time.time() - heard)
    session, answer = app.hello(backup, since=since)
    c.check("7.3", f"the app's link to its home node cannot be made (it gave up after {took:.1f} s), so it links to the backup node "
                   f"and says an active hello with `since` = the seconds since it last heard from its home node ({since} here). The "
                   f"answer lists what arrived at the backup node in that time: two posts and two messages. What arrived before "
                   f"it, which the app has from its home node, is not listed",
            down and same(sorted(answer[4]), sorted([[news, 2], [club.address, 2]])), [down, answer[4]])
    from_backup = collects(session)
    c.equal("7.1", "no message is lost in the break: the app pulls from the backup node what the home node had queued when it went "
                   "down, and what arrived while it was down", from_backup, ([two[0], three[0]], [two[1], three[1]]))
    own = b"posted through the backup node"
    c.equal("7.3", "the app posts through the node it is linked to, and the backup node hands the post to the app's own device "
                   "as a home node does", [session.ask("/channel/publish", [news, own, None]), session.wait_pushes(1)],
            [[True], [["/channel/delivery", [news, own]]]])
    session.close()

    # ---- the backup node serves the device as its home node did
    four = arrives(4, backup)
    wakes = app.alias.wait_wakes(6)[4:]
    session, answer = app.hello(backup)             # woken: it links to the node the wake names
    got = collects(session)
    five = arrives(5, backup)
    live = session.wait_pushes(2)
    c.check("7.1", "from then on the backup node serves the device as its home node did, wakes included: with no link held, a post "
                   "and a message wake the app, both wakes naming the backup node, and the app pulls them there; with its link "
                   "held, the next two are pushed on it",
            same(named(wakes), ([backup.hash, backup.hash], hashes(*four))) and same(got, ([four[0]], [four[1]]))
            and same(sorted(live), sorted([["/channel/delivery", [news, five[0]]], ["/lxmf/delivery", five[1]]])), [wakes, got, live])

    # ---- the home node is back
    home.start()
    mark = len(home.lines)
    rig.announce(app.alias.hosted)                  # a restarted node holds no paths: the device's wake address is announced again
    home.learns_path(app.alias.address, mark)
    at[home] = friend.hello(home)[0]
    h, answer = app.hello(home)
    from_home = collects(h)
    c.check("7.2", "what the home node had queued when it went down waits there until the device pulls it: the restarted home node "
                   "lists it at the app's first hello, and the app pulls it",
            same(sorted(answer[4]), sorted([[news, 1], [club.address, 1]])) and same(from_home, ([two[0]], [two[1]])), [answer[4]])
    c.check("7.2", "so the device has the same item from both nodes, and knows it by its hash: the post and the message it pulled "
                   "at the backup node and those it now pulls at home are the same bytes, with the same hash",
            from_home[0][0] == from_backup[0][0] and from_home[1][0] == from_backup[1][0]
            and hashes(from_home[0][0], from_home[1][0]) == hashes(from_backup[0][0], from_backup[1][0]))
    waiting = (session.pull(news), session.pull())
    answer = session.ask("/hello", SILENT)
    session.close()
    c.check("7.3", "at the first hello its home node answers, the app pulls what is waiting at the backup node (nothing here) and "
                   "makes the registration there silent again with a silent hello",
            same(waiting, ((NOTHING, False), (NOTHING, False))) and same(answer[1:5], lists + [[]]), [waiting, answer])
    mark = len(backup.lines)
    six = arrives(6, home, backup)
    live = h.wait_pushes(2)
    h.close()
    seven = arrives(7, home, backup)
    wakes = app.alias.wait_wakes(8)[6:]
    kept = len(backup.wait_lines(f"Nothing for {pretty(app.address)}, whose registration is silent", 4, mark))
    c.check("7.3", "the home node serves the device again and the backup node is silent again: of items that reach both, the home "
                   "node pushes two on the app's link and, once the link is closed, wakes the app for two more, both wakes naming "
                   "the home node. The backup node keeps all four and sends nothing",
            same(sorted(live), sorted([["/channel/delivery", [news, six[0]]], ["/lxmf/delivery", six[1]]]))
            and same(named(wakes), ([home.hash, home.hash], hashes(*seven))) and kept == 4 and app.alias.quiet(8), [live, wakes, kept])

    # ---- the app gives the backup node up
    session, answer = app.hello(backup, active=False)       # active or silent as it was there
    waiting = (session.pull(news), session.pull())
    forgot = session.ask("/forget")
    c.check("7.3", "the app gives a node up: it links to it, says the hello it had there (silent), pulls what is waiting (nothing: "
                   "nothing was queued while it was silent) and says /forget, which is answered [true]. Nothing is registered "
                   "there any more",
            same(answer[1:5], lists + [[]]) and same(waiting, ((NOTHING, False), (NOTHING, False))) and same(forgot, [True])
            and same(session.ask("/hello", SILENT), [True, [], [], [], [], 0, None]), [answer, waiting, forgot])
    session.close()
    h, _ = app.hello(home)
    collects(h)
    h.ask("/forget")
    h.close()
    for session in at.values():
        session.close()


def silent_lifetimes(rig, node, c):
    """Sections 7.1 and 10: a silent registration is renewed by a silent hello and expires as an active
    one does, and its state is kept across the node's restarts. Time is moved by ageing the stopped
    node's store."""
    L = channel("silent/lifetimes")
    quiet = Distro(rig, "silent/lifetimes")
    renewer, sleeper, awake, sender = [Device(name) for name in ("renewer", "sleeper", "awake", "lifetimes sender")]
    announce = quiet.announce(lxmf_app_data("A Distro of silent devices"))
    lists = {}          # what each silent device registered: lists 1 to 3 of its hello
    for device in (renewer, sleeper):
        session, _ = device.hello(node, active=False)
        alias = Alias(rig, f"{device.name}'s alias")
        session.ask("/channel/subscribe", [L, True])
        session.ask("/distro/register", quiet.registration(device))
        session.ask("/distro/announce", announce)
        session.ask("/notify/register", [alias.key, None])
        lists[device.name] = session.ask("/hello", SILENT)[1:4]
        if not same(lists[device.name], [[[L, True]], [[quiet.address, True]], [[alias.address, None]]]):
            raise TestFailure(f"{device.name} could not register while silent: {harness.brief(lists[device.name])}")
        session.close()
    session, _ = awake.hello(node)
    session.ask("/channel/subscribe", [L, True])
    session.ask("/notify/register", [Alias(rig, "awake's alias").key, None])
    session.close()

    def post(text):
        s, _ = sender.hello(node)
        s.ask("/channel/publish", [L, text.encode(), None])
        s.close()
        return text.encode()

    post("day 0")

    def later(days):
        """Stop the node, make everything it keeps `days` older, and start it again. Returns
        where the lines of its new start begin."""
        node.stop()
        node.age(days * DAY)
        mark = len(node.lines)
        node.start()
        return mark

    # ---- day 20: the state after a restart, and a silent hello that renews
    mark = later(20)
    day_20 = post("day 20")
    states = [logs(node, nothing_for(renewer, "a post", L), mark), logs(node, nothing_for(sleeper, "a post", L), mark),
              logs(node, not_given_live(awake, "a post", L, "a wake is due for its 1 relay(s)"), mark)]
    c.check("7.1", "the state is kept with the device's registration across the node's restart, for a device that holds no link: "
                   "after a restart a post is kept and nothing more for the two silent devices, and queued, with a wake due, for "
                   "the active one", all(states), states)
    c.check("5.2", "a Distro whose only registrations here are silent has its announce kept, and sent again when the node starts",
            logs(node, f"Sent the announce of Distro {pretty(quiet.address)}", mark))
    session, answer = renewer.hello(node, active=False)
    c.equal("7.1", "a silent hello on day 20 finds everything the device registered, and nothing waiting",
            [answer[1:4], answer[4]], [lists["renewer"], []])
    session.close()
    session, answer = awake.hello(node)
    c.equal("7.2", "(for comparison, the active device's hello lists that post as waiting)", answer[4], [[L, 1]])
    session.close()

    # ---- day 31: thirty days after the hello of day 0
    later(11)
    session, answer = sleeper.hello(node, active=False)
    c.equal("10", "a silent registration's subscription expires as an active one's does: 31 days after the device's last hello "
                  "here it is gone, while its Distro registration and its relay, which live a year, are still there",
            answer[1:4], [[], lists["sleeper"][1], lists["sleeper"][2]])
    session.close()
    session, answer = renewer.hello(node, since=40 * DAY)
    c.equal("10", "a silent hello renews everything the device has registered here, as an active one does: the device that said "
                  "one on day 20 still has its subscription on day 31", answer[1:4], lists["renewer"])
    c.equal("7.2", "`since` longer than the store's 30 days: the hello that makes the registration active queues what the store "
                   "still holds, the post of day 20, and not the post of day 0, which the store let go of after 30 days",
            answer[4], [[L, 1]])
    c.equal("10", "(how this build reads it) a queue entry's 7 days count from the hello that queued it: the post arrived 11 days "
                  "ago, and the device pulls it", session.pull(L), ([True, [day_20], False], True))
    session.close()

    # ---- a year after the hellos of day 31
    mark = later(366)
    answers = []
    for device in (sleeper, renewer):
        session, answer = device.hello(node, since=400 * DAY)
        answers.append(answer)
        session.close()
    c.check("10", "a silent registration's Distro registration and relay expire as an active one's do: 366 days after the last "
                  "hello nothing of either device is registered here, and its hello is a first hello, answered "
                  "[true, [], [], [], [], 0, nil], whatever `since` it gives",
            all_are(answers, [True, [], [], [], [], 0, None]), others(answers, [True, [], [], [], [], 0, None]))
    c.check("10", "and the Distro's announce went with its last registration: the node sends it no more",
            not node.log_lines(f"Sent the announce of Distro {pretty(quiet.address)}", mark))
    the_end(node, c)
    c.equal("7.1", "(looked up in the stopped node's store) no device is left registered here",
            node.rows("SELECT COUNT(*) FROM devices WHERE address IN (?, ?)", (sleeper.address, renewer.address)), [(0,)])


# ==============================================================================
# backup-ask: section 7.2, the backup node a node names (/backup)
# ==============================================================================

# Reticulum 1.5.2 holds back announces that come fast on a young interface, for at least 15 seconds:
# the bound for hearing a node started a moment after another.
HEARD_BOUND = 15 + NETWORK_BOUND


def hops_in(line):
    """How many hops away Reticulum's line "Destination <...> is now N hops away via ..." says."""
    found = re.search(r" is now (\d+) hops? away", line)
    return int(found.group(1)) if found else None


def the_last_round(rig, c):
    """Section 7.2 in the store, with no node: each peer keeps how its last round went, and only a
    peer whose last round worked may be named. A store made before that is given the column in
    place, and keeps its version, so that a build from before still opens the file."""
    from rfed.settings import Settings
    from rfed.store import VERSION, Store
    path = os.path.join(rig.log.rundir, "last-round.db")
    first, second, third = bytes([1]) * 16, bytes([2]) * 16, bytes([3]) * 16
    store = Store(path, Settings())
    for address in (first, second, third):
        store.add_peer(address, 0.0)
    c.equal("7.2", "(the store) a peer just heard has had no round, and may not be named", store.worked_peers(), set())
    store.round_over(first, True, 0, 1.0)
    store.round_over(second, False, 0, 1.0)
    c.equal("7.2", "(the store) of a peer whose round worked and one whose round failed, only the first may be named",
            store.worked_peers(), {first})
    store.round_over(first, False, 0, 2.0)
    store.round_over(second, True, 0, 2.0)
    c.equal("7.2", "(the store) the last round is the one that counts: a peer whose last round failed may not be named, though one "
                   "before it worked, and one whose last round worked may, though one before it failed", store.worked_peers(), {second})
    store.db.close()

    # The peers table as a build from before 2026-11-30 made it.
    db = sqlite3.connect(path)
    db.executescript("BEGIN; CREATE TABLE peers_before AS SELECT address, old, heard, wait, due FROM peers; DROP TABLE peers; "
                     "ALTER TABLE peers_before RENAME TO peers; COMMIT;")
    db.close()
    store = Store(path, Settings())
    columns = [row[1] for row in store.db.execute("PRAGMA table_info(peers)")]
    version = store.db.execute("PRAGMA user_version").fetchone()[0]
    c.check("7.2", "(the store) a store made before has the column added in place, with its version left at 7, and no peer in it may "
                   "be named until a round with it works",
            "worked" in columns and version == VERSION == 7 and store.worked_peers() == set(), [columns, version, store.worked_peers()])
    store.db.execute("INSERT INTO peers (address, old, heard, wait, due) VALUES (?, 0, 3.0, 10, 0)", (bytes([4]) * 16,))
    rows = store.db.execute("SELECT address, old, heard, wait, due FROM peers").fetchall()
    c.check("7.2", "(the store) and what a build from before reads and writes of its peers still works on the file: its statements "
                   "leave the column alone", len(rows) == 4 and store.worked_peers() == set(), rows)
    store.db.close()


def last_round(node, peer, mark, bound):
    """How the node's first round with `peer` to end after its line `mark` ended: "worked" or
    "failed"; None when none ended within `bound` seconds."""
    try:
        lines = node.wait_rounds(peer, 1, mark, bound)
    except TestFailure:
        return None
    return "worked" if " worked" in lines[0] else "failed" if " failed" in lines[0] else lines[0]


def backup_ask_run(rig, c, cleanup):
    """Section 7.2: /backup, and the peer a node names. First the store by itself. Then two nodes are
    asked, `ask` and `lists`; `lists` lists `far` in its settings. A stock Reticulum with its
    transport on (tests/hub.py) joins `ask` and is joined by `far` and `lists`, so that `far` is two
    hops from both:

        none --- ask --- near --- lists
                /  \\               |
           picky   hub --------------+
                    |
                   far

    `none` takes no backup registrations, and its announce says so. `picky` takes only its listed
    peers and lists none, so it refuses every round. A node names only a peer whose last round
    with it worked, and runs a round only when it has something to offer. So a post is made at
    `ask`, and later one at `lists`, and the nodes they hand it to list them: those nodes start
    after them and never hear their announces. `lists` does not announce at its start, so that the
    announces that come through the hub are one node's: Reticulum 1.5.2 holds back announces that
    come fast on a young interface. The rig finds `lists` by a path request. Every node joins the
    rig too, as every node of the rig does; the rig carries no announce from one node to another.
    """
    the_last_round(rig, c)
    ask = Node(rig, "backup-ask", listens=0, loglevel=7)       # log level 7: Reticulum says how many hops away a node is
    cleanup(ask.stop)
    ask.start()
    device = Device("a device that asks for a backup node")
    session, _ = device.hello(ask)
    c.equal("7.2", "/backup (data nil) at a node with no peers is answered [true, nil]: it has no node to name",
            session.ask("/backup", None), [True, None])

    # ---- a peer whose announce says backup false
    none = Node(rig, "backup-none", "[node]\nbackup = no\n" + listing(ask.hash), joins=[ask])
    cleanup(none.stop)
    before = none.start()
    said = unpack(rig.wait_announce(before, NETWORK_BOUND, of=none.hash)[3])
    heard = logs(ask, f"Node {pretty(none.hash)} announced itself", bound=HEARD_BOUND)
    c.check("7.2", "a peer whose announce says backup false (settings `backup = no`) is not named: the node took it for a peer from "
                   "its announce, and /backup is answered [true, nil] still",
            said[2:] == [3, False] and heard and same(session.ask("/backup", None), [True, None]), [said, heard])

    # ---- three that take backup, one hop and two hops away; and a node that lists the farther one
    port = rig.port + 5
    harness.check_ports_free([port])
    hub = harness.Child(rig.log, [sys.executable, "-u", os.path.join(harness.HERE, "hub.py"), "--config",
                                  os.path.join(rig.log.rundir, "hub", "rns"), "--apps", str(port), "--node", str(ask.listens)], "hub")
    cleanup(lambda: f"hub {hub.stop()}")
    hub.wait_event("ready", START_BOUND)

    class TheHub:       # what a node joins: a name, and the port where it listens
        name, listens = "hub", port
    far = Node(rig, "backup-far", joins=[TheHub]).make_identity()
    lists = Node(rig, "backup-lists", "[node]\nannounce_at_start = no\n" + listing(far.hash), listens=1, joins=[TheHub],
                 loglevel=7).make_identity()
    far.write_settings(listing(ask.hash, lists.hash))
    near = Node(rig, "backup-near", listing(ask.hash, lists.hash), joins=[ask, lists])
    picky = Node(rig, "backup-picky", listing(only=True), joins=[ask])
    marks = [len(ask.lines), 0]
    cleanup(lists.stop)
    lists.start(announces=False)
    for node in (far, near, picky):
        cleanup(node.stop)
        node.start()
    paths = {(asker.name, node.name): hops_in(asker.learns_path(node.hash, mark, bound=HEARD_BOUND))
             for asker, mark in ((ask, marks[0]), (lists, marks[1])) for node in (far, near)}
    peers = [logs(ask, f"Node {pretty(node.hash)} announced itself", marks[0], bound=HEARD_BOUND) for node in (far, near, picky)] + \
            [logs(lists, f"Listed peer {pretty(far.hash)} is a node of this standard", bound=HEARD_BOUND),
             logs(lists, f"Node {pretty(near.hash)} announced itself", bound=HEARD_BOUND)]
    named = session.ask("/backup", None)
    c.check("7.2", "while it has had no round with them the node names none of the peers it has heard, though three take backup: "
                   "backup-near and backup-picky one hop away, and backup-far two hops away through a transport node. It has stored "
                   "nothing since it heard them, so no round has run",
            all(peers) and paths[("backup-ask", "backup-near")] == 1 and paths[("backup-ask", "backup-far")] == 2
            and same(named, [True, None]), [named, paths, peers])

    # ---- a post at the node: a round with each peer
    mark = len(ask.lines)
    publish(session, channel("backup-ask"), b"a post for the peers of the node that is asked")
    rounds = {node.name: last_round(ask, node.hash, mark, HEARD_BOUND) for node in (none, near, far, picky)}
    named = session.ask("/backup", None)
    c.check("7.2", "once the node stores a post it runs a round with each peer. With backup-none, backup-near and backup-far the round "
                   "works; backup-picky, which takes only its listed peers, refuses it. Of the peers whose last round worked and that "
                   "take backup, the node names the nearer: backup-near, one hop away (backup-none, one hop away, takes no backup)",
            rounds == {"backup-none": "worked", "backup-near": "worked", "backup-far": "worked", "backup-picky": "failed"}
            and same(named, [True, near.hash]), [named, rounds])

    # ---- a node that lists the farther peer
    rig.finds(lists.hash, "backup-lists")
    other, _ = device.hello(lists)
    mark = len(lists.lines)
    publish(other, channel("backup-lists"), b"a post for the peers of the node that lists one")
    rounds = {node.name: last_round(lists, node.hash, mark, HEARD_BOUND) for node in (far, near)}
    listed = other.ask("/backup", None)
    c.check("7.2", "a peer its settings list comes before one it has only heard, also when it is the farther, once a round with each "
                   "has worked: backup-lists lists backup-far, two hops away, has heard backup-near, one hop away, and names backup-far",
            paths[("backup-lists", "backup-near")] == 1 and paths[("backup-lists", "backup-far")] == 2
            and rounds == {"backup-far": "worked", "backup-near": "worked"} and same(listed, [True, far.hash]), [listed, paths, rounds])

    # ---- the node named takes the device
    answers = []
    for node in (near, far):
        quiet, answer = device.hello(node, active=False)
        answers.append(answer[:1])
        quiet.close()
    c.check("7.1", "each node named takes the device: the device's silent hello at backup-near, and at backup-far, is answered true",
            answers == [[True], [True]], answers)
    other.close()

    # ---- a peer whose last round failed
    the_end(near, c)
    mark = len(ask.lines)
    publish(session, channel("backup-ask"), b"a post after backup-near has stopped")
    rounds = {node.name: last_round(ask, node.hash, mark, 30.0) for node in (near, far)}
    named = session.ask("/backup", None)
    c.check("7.2", "a peer whose last round failed is not named, though a round before it worked, and a peer that refuses the node "
                   "never is: with backup-near stopped its round fails, and of backup-far, two hops away, and backup-picky, one hop "
                   "away but refusing, the node names backup-far",
            rounds == {"backup-near": "failed", "backup-far": "worked"} and same(named, [True, far.hash]), [named, rounds])
    for node in (far, none, lists, picky):
        the_end(node, c)
    the_end(ask, c, session)


# ==============================================================================
# requests: the node's log of each device request (rfed/requestlog.py), which is
# the node's own and not the standard's
# ==============================================================================

def the_request_log(c):
    """The request log by itself, with a clock of its own, and Reticulum's log caught while it runs."""
    from rfed import requestlog
    caught, now = [], [1000.0]
    plain_log, plain_level = RNS.log, RNS.loglevel

    def catch(text, level=RNS.LOG_NOTICE, *rest, **more):
        if text.startswith("Request ") or "request line(s)" in text or text.startswith("The request log met an error"):
            caught.append((RNS.loglevelname(level).strip("[] "), text))

    class Link:
        def __init__(self, status):
            self.status = status

    class Held:
        def __init__(self, status=RNS.Link.ACTIVE):
            self.device, self.id, self.link = bytes(range(16)), bytes(range(16, 32)), Link(status)

    class Asked:        # what `page_ended` reads of a request
        def __init__(self, arrived):
            self.held, self.path, self.arrived = Held(), "/channel/pull", arrived

    def told(write, at):
        """What the log writes for one call made when the clock says `at`: [(level, line)]."""
        caught.clear()
        now[0] = at
        write()
        return list(caught)

    def one(lines, level, *texts):
        return len(lines) == 1 and lines[0][0] == level and all(text in lines[0][1] for text in texts)

    RNS.log, RNS.loglevel = catch, RNS.LOG_INFO
    try:
        log = requestlog.RequestLog(clock=lambda: now[0])
        held = Held()
        fast = told(lambda: log.answered("/backup", held, held.id, 999.95, 1000.0, [True, None]), 1000.2)
        c.check("log", "a request answered within a second has one line, at Info: the path, the device, the link, how long after it "
                       "arrived it was answered, the size of the answer, and how long before it arrived the device sent it",
                one(fast, "Info", f"Request /backup from {pretty(held.device)} on link {pretty(held.id)}: answered 0.200 s after it "
                                  "arrived, 3 B. It left the device 0.050 s before it arrived, by the device's clock"), fast)
        slow = told(lambda: log.answered("/channel/pull", held, held.id, None, 1000.0, [True, [], False]), 1001.5)
        c.check("log", "one answered more than a second after it arrived is a Notice", one(slow, "Notice", "answered 1.500 s after"), slow)
        refused = told(lambda: log.answered("/channel/subscribe", held, held.id, 1000.0, 1000.0, [False, "no_hello"]), 1000.01)
        c.check("log", "a refusal is a Notice, with its reason", one(refused, "Notice", ": refused (no_hello) 0.010 s after it arrived"),
                refused)
        own = told(lambda: log.answered("/channel/pull", held, held.id, 1000.0, 1000.0, None), 1000.01)
        c.check("log", "an answer the handler sends itself, a page, is said to go as a Resource, at Info",
                one(own, "Info", "its answer goes as a Resource of its own"), own)
        shut = told(lambda: log.answered("/backup", Held(RNS.Link.CLOSED), held.id, 1000.0, 1000.0, [True, None]), 1000.01)
        c.check("log", "an answer that cannot leave, its link having closed, is a Notice: the request is not answered",
                one(shut, "Notice", "not answered: its link closed before the answer could leave"), shut)
        gone = told(lambda: log.unanswered("/channel/pull", held.id, 1000.0, 1000.0, "its link had closed when it arrived"), 1000.0)
        c.check("log", "a request whose link had closed when it arrived is a Notice",
                one(gone, "Notice", "Request /channel/pull from a caller not yet known", "not answered: its link had closed when it arrived"),
                gone)
        proven = told(lambda: log.page_ended(Asked(1000.0), 2100, True), 1000.4)
        late = told(lambda: log.page_ended(Asked(1000.0), 2100, True), 1003.0)
        lost = told(lambda: log.page_ended(Asked(1000.0), 2100, False), 1012.0)
        c.check("log", "a page proven within a second of its request is at Info, one proven later is a Notice, and one whose Resource "
                       "failed is a Notice that says the request was not answered and its items stay queued",
                one(proven, "Info", "its page of 2.10 KB was proven 0.400 s after the request arrived")
                and one(late, "Notice", "was proven 3.000 s after")
                and one(lost, "Notice", "not answered: the Resource with its page of 2.10 KB failed, 12.000 s after the request arrived. "
                                        "Its items stay queued"), [proven, late, lost])

        class Broken(Held):
            @property
            def device(self):
                raise RuntimeError("a fault of the log's own")

            @device.setter
            def device(self, value):
                pass
        broke = told(lambda: log.answered("/backup", Broken(), held.id, 1000.0, 1000.0, [True, None]), 1000.1)
        c.check("log", "a fault of the log's own keeps no answer from a device: the call returns, and the fault is written as an error",
                one(broke, "Error", "The request log met an error of its own", "a fault of the log's own"), broke)

        RNS.loglevel = RNS.LOG_NOTICE
        measured = []
        plain_size = requestlog.size_of
        requestlog.size_of = lambda answer: measured.append(answer) or "?"
        try:
            quiet = told(lambda: log.answered("/backup", held, held.id, 1000.0, 1000.0, [True, None]), 1000.1)
        finally:
            requestlog.size_of = plain_size
        c.check("log", "at Notice, a node's usual level, a request answered within a second writes nothing, and its answer is not "
                       "packed to be measured", quiet == [] and measured == [], [quiet, measured])

        capped = requestlog.RequestLog(clock=lambda: now[0])
        written = []
        for n in range(35):
            written += told(lambda: capped.answered("/hello", held, held.id, 2000.0, 2000.0, [False, "no_identity"]), 2000.0 + n)
        after = told(lambda: capped.answered("/hello", held, held.id, 2061.0, 2061.0, [False, "no_identity"]), 2061.0)
        c.check("log", "at most 30 Notice lines a minute: of 35 refusals in one minute 30 are written, and the first line after the "
                       "minute says that 5 were left out, before its own",
                len(written) == 30 and len(after) == 2 and after[0][0] == "Notice"
                and "5 more request line(s) were left out in the minute before" in after[0][1] and "refused (no_identity)" in after[1][1],
                [len(written), after])
    finally:
        RNS.log, RNS.loglevel = plain_log, plain_level


def request_line(node, device, path, text, mark, bound=NETWORK_BOUND):
    """The node's line for a request of `path` from `device` that holds `text`, from its line `mark`
    on, once it has written it; None when it has not within `bound` seconds."""
    head = f"Request {path} from {pretty(device.address)} on link "
    look = node._gather(mark, lambda line: head in line and text in line)
    with node.wrote:
        node.wrote.wait_for(lambda: look(), bound)
        found = look()
    return found[0] if found else None


def requests_run(rig, c, cleanup):
    """The node's log of device requests. First the log by itself; then a node at Reticulum's log
    level 4 (Info), where every device request has its line, and a line that needs a look is a
    Notice."""
    the_request_log(c)
    node = Node(rig, "requests", loglevel=4)
    cleanup(node.stop)
    node.start()
    X = channel("requests")
    device, poster = Device("a device whose requests are logged"), Device("a poster")

    mark = len(node.lines)
    early = device.link(node)
    answer = early.ask("/backup", None)
    line = request_line(node, device, "/backup", "refused (no_hello)", mark)
    c.check("log", "a request before the hello is refused no_hello, and the node writes it as a Notice, with the reason",
            same(answer, [False, "no_hello"]) and line is not None and "[Notice]" in line, [answer, line])
    early.close()

    mark = len(node.lines)
    session, _ = device.hello(node)
    answer = session.ask("/backup", None)
    line = request_line(node, device, "/backup", "after it arrived, 3 B", mark)
    left = re.search(r"It left the device (-?\d+\.\d+) s before it arrived", line or "")
    c.check("log", "a routine request is written at Info: /backup, answered [true, nil], 3 bytes, with how long before it arrived "
                   "the device sent it (the rig's devices and nodes share one clock)",
            same(answer, [True, None]) and line is not None and "[Info]" in line and left is not None and 0 <= float(left.group(1)) < 5,
            line)
    c.check("log", "and so is the hello", request_line(node, device, "/hello", "after it arrived", mark) is not None)

    # A device that holds its link is given posts live (section 3.4): the posts to pull are made while it holds none.
    session.close()
    subscribe(device, node, X)
    poster_session, _ = poster.hello(node)
    for n in range(3):
        publish(poster_session, X, f"a post to pull {n}".encode())
    session, _ = device.hello(node)
    mark = len(node.lines)
    page, as_resource = session.pull(X)
    sent = request_line(node, device, "/channel/pull", "its answer goes as a Resource of its own", mark)
    proven = request_line(node, device, "/channel/pull", "was proven", mark)
    c.check("log", "a pull that finds posts is written twice at Info: as its page leaves as a Resource, and when the Resource is "
                   "proven, with the page's size",
            as_resource and len(page[1]) == 3 and sent is not None and "[Info]" in sent and proven is not None and "[Info]" in proven
            and re.search(r"its page of [\d.]+ [KM]?B was proven", proven) is not None, [page, sent, proven])

    session.close()
    for n in range(3):
        publish(poster_session, X, f"a post that is not proven {n}".encode())
    session, _ = device.hello(node)
    mark = len(node.lines)
    pull = session.send("/channel/pull", X, on_resource=session.close)     # the device drops the link as the page begins to arrive
    line = request_line(node, device, "/channel/pull", "failed", mark, bound=LINK_BOUND)
    c.check("log", "a page whose Resource fails, the device having closed its link, is a Notice: the request was not answered, and "
                   "its items stay queued",
            session.wait_closed() and pull.as_resource and line is not None and "[Notice]" in line and "not answered" in line
            and "Its items stay queued" in line, line)
    poster_session.close()
    the_end(node, c)


# ==============================================================================
# vip: section 10, the VIP tier beside the default tier
# ==============================================================================

VIP = """
[policy.default]
stamp_cost = 6
stamp_flexibility = 2
deferred_queue_limit = 3
deferred_pull_batch_limit = 2

[policy.vip]
stamp_cost = 3
stamp_flexibility = 1
deferred_queue_limit = 6
deferred_pull_batch_limit = 4

[vip]
subscribers = {}, {}
"""

# A default tier that asks a stamp and may neither subscribe nor register relays, beside a VIP tier
# that asks no stamp and may do both.
VIP_FREE = """
[policy.default]
stamp_cost = 5
stamp_flexibility = 0
allow_subscription = no
allow_notify_registration = no

[policy.vip]
stamp_cost = 0

[vip]
subscribers = {}
"""

# The other way round: a cost set for the default tier alone, and the VIP tier's cost, flexibility,
# queue and page left at their defaults. The second VIP device is the poster of the queue's check.
VIP_ALONE = """
[policy.default]
stamp_cost = 7
stamp_flexibility = 0

[policy.vip]
allow_subscription = no
allow_notify_registration = no

[vip]
subscribers = {}, {}
"""


def vip_run(rig, c, cleanup):
    vip, second, plain = Device("vip"), Device("second vip"), Device("plain")
    tiers(rig, c, cleanup, vip, second, plain)
    allowances(rig, c, cleanup, vip, plain)


def tiers(rig, c, cleanup, vip, second, plain):
    """One node, a VIP device and a default device side by side: the cost and the flexibility of a
    post, the queue and the pull page."""
    # The second address is written in capitals: an address is hex digits, in either case.
    node = Node(rig, "vip", VIP.format(vip.address.hex(), second.address.hex().upper()))
    cleanup(node.stop)
    first = node.start()
    c.equal("10", "the node announces the default tier's cost, whatever the VIP tier's is", unpack(rig.heard[first][3]), [b"rfed", 6, 3, True])
    v, vip_hello = vip.hello(node)
    w, second_hello = second.hello(node)
    p, plain_hello = plain.hello(node)
    c.equal("3.2", "position 6 of the hello's answer: for each device listed under [vip] subscribers the VIP tier's stamp cost of a "
                   "post, a uint (3 here), and nil for a device of the default tier",
            [vip_hello[6], second_hello[6], plain_hello[6]], [3, 3, None])
    w.close()

    # ---- stamp_cost and stamp_flexibility
    X = channel("vip/x")
    watcher = subscribe(Device("watcher"), node, X, stay=True)      # a default device that holds its link: it sees each fanout

    def post(n):
        return f"a post for the tiers, number {n}".encode()

    def hand_in(session, n, worth):
        return session.ask("/channel/publish", [X, post(n), stamp(X, post(n), exactly=worth) if worth is not None else None])
    c.equal("10", "stamp_cost and stamp_flexibility of the default tier (6 and 2): from a default device a stamp worth exactly 4 is "
                  "accepted, one worth exactly 3 is refused [false, \"stamp_invalid\"], and so is a missing stamp",
            [hand_in(p, 1, 4), hand_in(p, 2, 3), hand_in(p, 3, None)], [[True], [False, "stamp_invalid"], [False, "stamp_invalid"]])
    c.equal("10", "and of the VIP tier (3 and 1): from a VIP device a stamp worth exactly 2 is accepted, one worth exactly 1 is "
                  "refused [false, \"stamp_invalid\"], and so is a missing stamp",
            [hand_in(v, 4, 2), hand_in(v, 5, 1), hand_in(v, 6, None)], [[True], [False, "stamp_invalid"], [False, "stamp_invalid"]])
    weak = stamp(X, post(7), exactly=3)
    c.equal("10", "the same post with the same stamp, worth exactly 3, is refused from the default device and accepted from the VIP "
                  "device", [p.ask("/channel/publish", [X, post(7), weak]), v.ask("/channel/publish", [X, post(7), weak])],
            [[False, "stamp_invalid"], [True]])
    c.equal("4.3", "a VIP's post, stamped at its own tier's cost, is fanned out as any post: a default device subscribed to the "
                   "channel is pushed each post that was accepted, from either tier",
            watcher.wait_pushes(3), [["/channel/delivery", [X, post(n)]] for n in (1, 4, 7)])

    # ---- deferred_queue_limit and deferred_pull_batch_limit
    Q = channel("vip/queue")
    for session in (v, p):
        session.ask("/channel/subscribe", [Q, False])
        session.close()
    posts = [f"queued, number {n}".encode() for n in range(7)]
    for body in posts:
        publish(watcher, Q, body, 4)
    v, vip_hello = vip.hello(node)
    p, plain_hello = plain.hello(node)
    c.equal("10", "deferred_queue_limit, 6 for the VIP tier and 3 for the default tier: of 7 posts, 6 wait for the VIP device and 3 "
                  "for the default device", [vip_hello[4], plain_hello[4]], [[[Q, 6]], [[Q, 3]]])
    c.equal("10", "deferred_pull_batch_limit, 4 for the VIP tier and 2 for the default tier: the VIP device's posts come in a page of "
                  "4 and a page of 2, the default device's in a page of 2 and a page of 1",
            [v.drain(Q), p.drain(Q)],
            [[[posts[1:5], True, True], [posts[5:], False, True]], [[posts[4:6], True, True], [posts[6:], False, True]]])

    # ---- the queue's limits, and a hello with `since`
    R, R2 = channel("vip/span"), channel("vip/span, the other channel")
    for session in (v, p):
        session.ask("/channel/unsubscribe", Q)
        session.ask("/hello", SILENT)
        session.ask("/channel/subscribe", [R, False])
        session.ask("/channel/subscribe", [R2, False])
        session.close()
    more = [f"while silent, number {n}".encode() for n in range(7)]
    for n, body in enumerate(more):
        publish(watcher, R2 if n % 2 else R, body, 4)       # they arrive in turn in the two channels
    v, vip_hello = vip.hello(node, since=600)
    p, plain_hello = plain.hello(node, since=600)
    c.equal("7.2", "the queue's limits apply to what a hello with `since` queues: of 7 posts that arrived in turn in two channels "
                   "while both registrations were silent, more than either queue may hold, 6 are queued for the VIP device and 3 "
                   "for the default device", [sorted(vip_hello[4]), sorted(plain_hello[4])],
            [sorted([[R, 3], [R2, 3]]), sorted([[R, 2], [R2, 1]])])

    def pulled(session):
        return [[body for page in session.drain(hash) for body in page[0]] for hash in (R, R2)]

    c.equal("7.2", "they are the newest of the two channels together, and each channel's are pulled in the order they arrived",
            [pulled(v), pulled(p)], [[more[2::2], more[1::2]], [more[4::2], more[5::2]]])
    c.equal("3.2", "position 6 is told at every hello, silent or active", [v.ask("/hello", SILENT)[6], p.ask("/hello", SILENT)[6]], [3, None])
    v.close()
    p.close()
    the_end(node, c, watcher)
    kept = {body: stamp_value(X, body, its_stamp) for body, its_stamp in node.rows("SELECT body, stamp FROM items WHERE hash = ?", (X,))}
    c.equal("4.2", "(looked up in the stopped node's store) the node stores a VIP's post with the stamp it came with, as any post: "
                   "the three posts it holds have stamps worth 4, 2 and 3, two of them worth less than the default tier asks. "
                   "Nothing kept with a post says whose it was", kept, {post(1): 4, post(4): 2, post(7): 3})


def allowances(rig, c, cleanup, vip, plain):
    """A second node: whether a device may subscribe and may register relays, by its tier; a VIP tier
    that asks no stamp; and, with the node started again on other settings, the VIP tier's own defaults."""
    node = Node(rig, "vip-free", VIP_FREE.format(vip.address.hex()))
    cleanup(node.stop)
    first = node.start()
    S, T, U = channel("vip/allowed"), channel("vip/refused"), channel("vip/stamps")
    vip_alias, plain_alias = Alias(rig, "the vip's alias"), Alias(rig, "the plain device's alias")
    v, vip_hello = vip.hello(node)
    p, plain_hello = plain.hello(node)
    c.equal("3.2", "position 6 is 0, not nil, for a VIP device whose tier asks no stamp. The node announces the default tier's cost "
                   "of 5, and the default device's position 6 is nil",
            [unpack(rig.heard[first][3]), vip_hello[6], plain_hello[6]], [[b"rfed", 5, 3, True], 0, None])

    def post(n):
        return f"a post for the allowances, number {n}".encode()

    def hand_in(session, n, worth):
        return session.ask("/channel/publish", [U, post(n), stamp(U, post(n), exactly=worth) if worth is not None else None])
    c.equal("10", "[policy.vip] stamp_cost = 0 beside a default tier that asks 5 with no flexibility: the VIP device's post needs no "
                  "stamp, and the default device's is refused without one and with a stamp worth exactly 4, and accepted with one "
                  "worth exactly 5", [hand_in(v, 1, None), hand_in(p, 2, None), hand_in(p, 3, 4), hand_in(p, 4, 5)],
            [[True], [False, "stamp_invalid"], [False, "stamp_invalid"], [True]])
    c.equal("10", "allow_subscription and allow_notify_registration, no for the default tier and yes (the default) for the VIP "
                  "tier: the VIP device subscribes and registers a relay, and the default device is refused both "
                  "[false, \"not_allowed\"]",
            [v.ask("/channel/subscribe", [S, False]), v.ask("/notify/register", [vip_alias.key, None]),
             p.ask("/channel/subscribe", [S, False]), p.ask("/notify/register", [plain_alias.key, None])],
            [[True], [True], [False, "not_allowed"], [False, "not_allowed"]])
    v.close()
    p.close()

    # ---- the same node, started again on other settings
    how = node.stop()
    vip_poster = Device("vip poster")
    node.write_settings(VIP_ALONE.format(vip.address.hex(), vip_poster.address.hex()))
    first = node.start()
    v, vip_hello = vip.hello(node)
    p, plain_hello = plain.hello(node)
    c.equal("10", "a setting left out of [policy.vip] has the VIP tier's own default, whatever [policy.default] says. So a node whose "
                  "operator sets a cost for the default tier alone (7 here, with no flexibility) asks its VIP devices none: the "
                  "node announces 7, and position 6 tells the VIP device 0",
            [how.endswith("terminated (0)"), unpack(rig.heard[first][3]), vip_hello[6], plain_hello[6]], [True, [b"rfed", 7, 3, True], 0, None])
    c.equal("10", "the VIP device's post needs no stamp there, where the default device's is refused without one and with one worth "
                  "exactly 6, and accepted with one worth exactly 7",
            [hand_in(v, 5, None), hand_in(p, 6, None), hand_in(p, 7, 6), hand_in(p, 8, 7)],
            [[True], [False, "stamp_invalid"], [False, "stamp_invalid"], [True]])
    c.equal("10", "allow_subscription and allow_notify_registration, no for the VIP tier and yes (the default) for the default "
                  "tier: now the VIP device is refused both, and the default device subscribes and registers a relay",
            [v.ask("/channel/subscribe", [T, False]), v.ask("/notify/register", [Alias(rig, "another alias").key, None]),
             p.ask("/channel/subscribe", [S, False]), p.ask("/notify/register", [plain_alias.key, None])],
            [[False, "not_allowed"], [False, "not_allowed"], [True], [True]])
    c.equal("10", "(how this build reads it) the two settings refuse the request, and what a device registered while it was allowed "
                  "stays: the VIP device's subscription and relay of before are still listed",
            [vip_hello[1], vip_hello[3], v.ask("/hello", HELLO)[1:4]],
            [[[S, False]], [[vip_alias.address, None]], [[[S, False]], [], [[vip_alias.address, None]]]])
    v.close()
    p.close()

    # ---- the queues at their defaults
    posts = [f"default queues, number {n:04}".encode() for n in range(1030)]
    poster, _ = vip_poster.hello(node)      # a VIP device, which is asked no stamp here
    for body in posts:
        poster.ask("/channel/publish", [S, body, None])
    v, vip_hello = vip.hello(node)
    p, plain_hello = plain.hello(node)
    c.equal("10", "deferred_queue_limit at its defaults, 1024 for the VIP tier and 256 for the default tier: of 1030 posts, 1024 "
                  "wait for the VIP device and 256 for the default device", [vip_hello[4], plain_hello[4]], [[[S, 1024]], [[S, 256]]])
    c.equal("10", "each pulls its oldest first, in pages of 25 (deferred_pull_batch_limit at its default in both tiers): the VIP "
                  "device's first page begins with the 7th post, and the default device's with the 775th",
            [v.pull(S)[0][1], p.pull(S)[0][1]], [posts[6:31], posts[774:799]])
    poster.close()
    p.close()
    the_end(node, c, v)


# ==============================================================================
# sync: section 9 between three nodes in a chain
# ==============================================================================

# After a round with an old-version node that worked, the next one starts 10 seconds later
# (section 11). A check that waits for what such a round brings waits that long, and the 5
# seconds everything on the network has. Between nodes of this standard there is no such round:
# a round runs when something is to offer (section 9.1).
ROUND_WAIT = 10.0
NEXT_ROUND = ROUND_WAIT + NETWORK_BOUND
FAILED_WAIT = 20.0      # the wait after the first round with a peer that failed (section 9.1)
IDLE = ROUND_WAIT + 2.0     # how long a check watches to see that no round begins: longer than the 10 seconds of the old way

SYNC = """
[node]
name = {name}
{node}
[policy.default]
stamp_cost = 6
stamp_flexibility = 2

[propagation]
propagation_stamp_cost_target = 13
propagation_stamp_cost_flexibility = 10
autopeer = no
{more}
"""
# `autopeer = no`: LXMF at these nodes takes no other node for its own peer, so a Distro message
# reaches another node by node peer sync alone here. (Stage 2's `peers` run has LXMF's own sync.)


def listing(*addresses, only=False):
    """The `[peering]` section that lists these addresses."""
    return f"\n[peering]\nstatic_peers = {', '.join(address.hex() for address in addresses)}\nfrom_static_only = {'yes' if only else 'no'}\n"


def worked(line):
    """What the line of a round with an old-version node says it did (section 11):
    [offered, wanted, handed over, taken in]; None for a round that failed."""
    if " worked: " not in line:
        return None
    said = line.split(" worked: ")[1].split(". The next one")[0]
    if said.endswith("none wanted"):
        return [int(said.split(" offered")[0]), 0, 0, 0]
    return [int(part.split()[0]) for part in said.split(", ")]


def gave(line):
    """What the line of a round with a node of this standard says the node did in it:
    [offers, items offered, wanted, handed over]; None for a round that failed."""
    if " worked: " not in line:
        return None
    return [int(number) for number in re.findall(r"(\d+) (?:offer\(s\)|item\(s\)|wanted|handed over)", line.split(" worked: ")[1])]


def gave_in_all(node, peer, mark=0):
    """The same, summed over the node's rounds with `peer` that worked, from its line `mark` on."""
    sums = [0, 0, 0, 0]
    for line in node.round_lines(peer, mark):
        for at, number in enumerate(gave(line) or []):
            sums[at] += number
    return sums


def wait_gave(node, peer, mark, items, bound=NETWORK_BOUND):
    """`gave_in_all`, once the node's rounds with `peer` have offered `items` items; as it stands when `bound` has passed."""
    ends = time.time() + bound
    while True:
        said = gave_in_all(node, peer, mark)
        if said[1] >= items or time.time() > ends:
            return said
        time.sleep(0.05)


def no_round(node, peer, mark, within):
    """True when the node begins no round with the peer within `within` seconds, from its line `mark`
    on. A node says "A round with ... begins" before it opens a link, at Reticulum's log level 6."""
    return not logs(node, f"A round with peer {pretty(peer)} begins", mark, within)


def tails(lines):
    return [line.strip()[-150:] for line in lines]


def sync_run(rig, c, cleanup):
    """Three nodes of this standard in a chain: a - b - c. No node runs Reticulum's transport, so a
    and c never hear each other. b lists a. c lists no one, and no one lists c."""
    X, Y = channel("sync/x"), channel("sync/y")
    club = Distro(rig, "sync/club")
    # Log level 7: Reticulum says when it takes in a path, and a node says when a round begins.
    a = Node(rig, "sync-a", SYNC.format(name="a", node="", more=""), listens=0, loglevel=7)
    cleanup(a.stop)
    a.start()
    # b announces every 6 seconds, so that a node which starts later hears it soon.
    b = Node(rig, "sync-b", SYNC.format(name="b", node="announce_interval_minutes = 0.1\n", more=listing(a.hash)),
             outside=True, listens=1, joins=[a], loglevel=7)
    cleanup(b.stop)
    b.start()
    bridge = Bridge(rig, b, "sync-bridge")      # a stand-in for a push bridge (tests/bridge.py), which b alone reaches
    cleanup(bridge.stop)
    b.learns_path(bridge.address)

    # ---- 9.1: the two ways a node comes to a peer, and no round with nothing to offer
    asked = b.wait_rounds(a.hash, 1)
    known = logs(b, f"Listed peer {pretty(a.hash)} is a node of this standard: the address is its rfed.link")
    c.check("9.1", "a listed address needs no announce. b, which lists a and has never heard it, asks the network for the path to the "
                   "address, and does nothing else with it; the answer is a's announce, and by the identity behind it b knows the "
                   "address for the rfed.link of a node of this standard",
            "no path to it is known. The network is asked for one" in asked[0] and known, tails(asked))
    c.check("9.1", "a node whose version-3 announce is heard becomes a peer: a heard b's announce at b's start, and says so",
            logs(a, f"Node {pretty(b.hash)} announced itself (version 3): it is a peer now"))
    idle = no_round(b, a.hash, 0, IDLE) and no_round(a, b.hash, 0, 0)
    c.check("9.1", "with nothing to offer, no link is opened: in 12 seconds, more than the 10 after which today's nodes ask each "
                   "other again, neither a nor b begins a round with the other",
            idle and not gave_in_all(a, b.hash)[0] and not gave_in_all(b, a.hash)[0], [idle, tails(a.round_lines(b.hash) + b.round_lines(a.hash))])

    # ---- the devices
    ann = Device("ann, at a")
    sa = register(ann, a, club, stay=True)
    sa.ask("/channel/subscribe", [X, False])
    sa.ask("/channel/subscribe", [Y, False])
    held, away, quiet, bridged = Device("held, at b"), Device("away, at b"), Device("quiet, at b"), Device("bridged, at b")
    sh = register(held, b, club, stay=True)
    sh.ask("/channel/subscribe", [X, False])
    bridged.alias = Alias(rig, "bridged's alias")       # it hosts nothing: its relay goes through the push bridge
    if not same(bridge.register(bridged.alias, "bridged's token"), [True]):
        raise TestFailure("the push bridge did not take the token")
    for device, active in ((away, True), (quiet, False), (bridged, True)):
        if device is not bridged:
            hosting(b, device)
        session, _ = device.hello(b, active=active)
        answers = [session.ask("/distro/register", club.registration(device)), session.ask("/channel/subscribe", [X, True])]
        relay(session, device.alias, bridge if device is bridged else None)
        session.close()
        if not all_are(answers, [True]):
            raise TestFailure(f"{device.name} could not register at b: {answers}")

    # ---- 9: an item made at one node reaches the devices of another
    marks = {a: len(a.lines), b: len(b.lines)}
    p1, p2 = b"a post made at a", b"a post in a channel no device of b is here for"
    m1 = ann.message_to(club.identity, "a message for the Distro, made at a")
    s1 = ann.message_to(club.identity, "a Distro Sync message, made at a")
    made = [sa.ask("/channel/publish", [X, p1, stamp(X, p1, at_least=4)]),
            sa.ask("/propagation/upload", upload(m1, pn_stamp(m1, at_least=3))),
            sa.ask("/distro/sync", synced(s1, pn_stamp(MARK + s1, at_least=3))),
            sa.ask("/channel/publish", [Y, p2, stamp(Y, p2, at_least=4)])]
    if not all_are(made, [True]):
        raise TestFailure(f"the items were not taken at a: {made}")
    three = sorted([["/channel/delivery", [X, p1]], ["/lxmf/delivery", m1], ["/lxmf/delivery", s1]])
    pushed = sh.wait_pushes(3)
    c.equal("9", "a post, a message for a Distro and a Distro Sync message, made at a, reach a device of b that holds its link within "
                 "5 seconds: a offers b what is new, b asks for what its devices are here for, a hands it over, and b pushes each as "
                 "if a device had handed it in (the Distro Sync message without its mark)", sorted(pushed), three)
    said = wait_gave(a, b.hash, marks[a], 4)
    c.equal("9.2", "those rounds, as a's log has them: a offered b the 4 items it stored, each once; b wanted the 3 its devices are "
                   "here for, and was handed 3. The post in a channel none of b's devices subscribes to was offered and not asked for",
            said[1:], [4, 3, 3])
    wakes = away.alias.wait_wakes(2)
    below = logs(b, not_given_live(away, "a Distro Sync message", club.address, "no wake, Distro Sync is below its bounds"), marks[b])
    c.check("9", "for a device of b that holds no link they are queued, and the device is woken as section 6.1 says: once for the "
                 "post (its subscription has the wake flag) and once for the Distro message, each wake naming b and the item's "
                 "hash; and not for the Distro Sync message, which is below its bounds. An item from a peer wakes a device with a "
                 "relay as any other",
            same(sorted(wakes), sorted([[b.hash, post_hash(X, p1), X], [b.hash, transient_id(m1), None]])) and below
            and away.alias.quiet(2), [wakes, below])
    opened = sorted(bridged.alias.open(bridge.wait_push("bridged's token")[0]) for _ in range(2))
    c.check("9", "and a device of b whose relay goes through a push bridge is woken through the bridge in the same way: the bridge "
                 "writes two pushes for the device's token, one for the post and one for the Distro message, each a wake that "
                 "names b and the item's hash; and none for the Distro Sync message",
            same(opened, sorted([[b.hash, post_hash(X, p1), X], [b.hash, transient_id(m1), None]]))
            and bridge.no_push("bridged's token"), opened)
    kept = [logs(b, nothing_for(quiet, what, under), marks[b]) for what, under in
            (("a post", X), ("a Distro message", club.address), ("a Distro Sync message", club.address))]
    c.check("9", "for a device of b whose registration is silent they are kept: nothing is pushed, queued or sent (section 7.2), "
                 "though the device has a relay and the wake flag", all(kept) and quiet.alias.quiet(0, 0), kept)
    session, answer = away.hello(b)
    got = [session.pull(X)[0][1], session.pull()[0][1]]
    session.close()
    c.check("9", "the device that held no link finds them waiting at its next hello, and pulls them",
            same(sorted(answer[4]), sorted([[X, 1], [club.address, 2]])) and same(got, [[p1], [m1, s1]]), [answer[4], got])

    # ---- 9.1 and 9.2: an item is offered once, and not offered back
    mark = len(a.lines)
    idle = no_round(a, b.hash, mark, IDLE) and no_round(b, a.hash, 0, 0)
    c.check("9.1", "an item is offered to a peer once, and not offered back. In the next 12 seconds a begins no further round with b: "
                   "not for the three b took, and not for the one b did not want. And b has begun none with a at all: it does not "
                   "offer a what a handed it. No device was handed anything a second time, and none was woken again",
            idle and gave_in_all(b, a.hash) == [0, 0, 0, 0] and sh.quiet(3, 0) and away.alias.quiet(2, 0)
            and bridge.no_push("bridged's token", 0), [idle, gave_in_all(a, b.hash), gave_in_all(b, a.hash)])

    # ---- 9.1: what a node turned down does not come again
    late = Device("late, at b")
    sl = subscribe(late, b, Y, stay=True)
    nothing = sl.quiet(0, 2.0)
    p3 = b"a second post in that channel, made after a device of b subscribed to it"
    mark = len(a.lines)
    made = sa.ask("/channel/publish", [Y, p3, stamp(Y, p3, at_least=4)])
    pushed = sl.wait_pushes(1)
    said = wait_gave(a, b.hash, mark, 1)
    c.check("9.1", "a node gets a channel's posts from the time one of its own devices subscribes: what it turned down before does "
                   "not come again. A device of b subscribes to the channel whose first post b did not ask for, and nothing comes "
                   "to it. The next post made in that channel at a is offered, wanted and pushed to it; the first one is not "
                   "offered again",
            same(made, [True]) and nothing and same(pushed, [["/channel/delivery", [Y, p3]]]) and said[1:] == [1, 1, 1] and sl.quiet(1),
            [made, nothing, pushed, said])
    sl.close()

    # ---- 9.2: the kind an entry tells, between two nodes
    troupe, guild = Distro(rig, "sync/a Distro a device of b registers under"), Distro(rig, "sync/a Distro a device of a registers under")
    gil = Device("gil, at a")
    sg = register(gil, a, guild, stay=True)
    here = [sh.ask("/distro/register", troupe.registration(held)), sh.ask("/channel/subscribe", [guild.address, False])]
    p7 = b"a post made at a under a hash that is a Distro Address registered at b"
    m2 = gil.message_to(guild.identity, "a message for a Distro of a's whose address is only a channel subscription at b")
    marks = {a: len(a.lines), b: len(b.lines)}
    seen = len(sh.pushes)
    made = [sa.ask("/channel/publish", [troupe.address, p7, stamp(troupe.address, p7, at_least=4)]),
            sg.ask("/propagation/upload", upload(m2, pn_stamp(m2, at_least=3)))]
    said = wait_gave(a, b.hash, marks[a], 2)
    rounds = a.round_lines(b.hash, marks[a])
    held_off = b.log_lines("Its requests are refused", marks[b])
    c.check("9.2", "the kind an entry tells, between two nodes. A post is handed in at a under a hash that is a Distro Address "
                   "registered at b, and a message for a Distro of a's whose address is only a channel subscription at b. a offers "
                   "b both, each as its kind; b asks for neither, so nothing is handed over that b could not check, and b does not "
                   "hold a off: a's rounds with b worked, b notes no hold, and b's device is handed nothing",
            all_are(here + made, [True]) and said[1:] == [2, 0, 0] and all(gave(line) for line in rounds) and not held_off
            and sh.quiet(seen, 0), [here, made, said, tails(rounds), tails(held_off)])
    sg.close()

    # ---- 9.1: a new peer is offered nothing from before
    node_c = Node(rig, "sync-c", SYNC.format(name="c", node="", more=""), joins=[b], loglevel=7)
    cleanup(node_c.stop)
    mark = len(b.lines)
    node_c.start()
    far = Device("far, at c")
    sf = register(far, node_c, club, stay=True)
    sf.ask("/channel/subscribe", [X, False])
    took = logs(b, f"Node {pretty(node_c.hash)} announced itself (version 3): it is a peer now", mark)
    met = logs(node_c, f"Node {pretty(b.hash)} announced itself (version 3): it is a peer now", 0, 6.0 + NETWORK_BOUND)
    nothing = no_round(b, node_c.hash, mark, 2.0) and sf.quiet(0, 0)
    c.check("9.1", "a node becomes a peer, and nothing is to offer to it. b hears c's announce at c's start and takes c for a peer; c "
                   "takes b for one at b's next announce (b announces every 6 seconds here). b stores four items, three of them in "
                   "the channel and the Distro a device of c is here for: b opens no link to c, and c's device gets none of them",
            took and met and nothing, [took, met, nothing])

    # ---- 9: three nodes in a line
    marks = {node: len(node.lines) for node in (a, b, node_c)}
    seen = {session: len(session.pushes) for session in (sa, sh, sf)}
    p4, p5 = b"a post made at a, for the devices of all three", b"a post made at c, for the devices of all three"
    made = [sa.ask("/channel/publish", [X, p4, stamp(X, p4, at_least=4)]), sf.ask("/channel/publish", [X, p5, stamp(X, p5, at_least=4)])]
    got = {session.device.name: session.wait_pushes(seen[session] + 2)[seen[session]:] for session in (sa, sh, sf)}
    want = sorted([["/channel/delivery", [X, p4]], ["/channel/delivery", [X, p5]]])
    said = {f"{offers.name} to {peer.name}": wait_gave(offers, peer.hash, marks[offers], 1)[1:]
            for offers, peer in ((a, b), (b, node_c), (node_c, b), (b, a))}
    once = sa.quiet(seen[sa] + 2) and sh.quiet(seen[sh] + 2, 0) and sf.quiet(seen[sf] + 2, 0)
    c.check("9", "three nodes in a line. A post made at a and a post made at c each reach the devices of all three nodes, once: an "
                 "item goes on from a second node to a third. Each node offers each post to one peer, the one that did not hand it "
                 "over, and that peer takes it: one item offered, wanted and handed over on each of the four ways",
            all_are(made, [True]) and all(same(sorted(pushes), want) for pushes in got.values()) and once
            and all(numbers == [1, 1, 1] for numbers in said.values()), [made, {name: len(pushes) for name, pushes in got.items()}, said, once])

    # ---- 9.1: a round with a peer that has stopped; what is kept over a restart; the peer's announce
    sf.close()
    how = node_c.stop()
    mark = len(b.lines)
    p6 = b"a post made at b while c is stopped"
    made = sh.ask("/channel/publish", [X, p6, stamp(X, p6, at_least=4)])
    ended = b.wait_rounds(node_c.hash, 1, mark, 15.0 + NETWORK_BOUND)
    began, failed = (b.when(f"A round with peer {pretty(node_c.hash)} {word}", mark) for word in ("begins", "failed"))
    took = failed[0] - began[0] if began and failed else None
    c.check("9.1", "a round with a peer that has stopped. A post is made at b; b still knows the path to c, so its round opens a link "
                   "to c; nothing answers, and Reticulum gives the link up by its own timeout for a link that does not come up (6 "
                   "seconds for the first hop, and 6 for each hop of the path: 12 here). That report ends the round: it failed, and "
                   "the next one is 20 seconds away. The node runs no timer of its own for a round",
            how.endswith("terminated (0)") and same(made, [True]) and "failed: the link: it timed out. The next one in 20 s" in ended[0]
            and took is not None and 10.0 <= took <= 15.0,
            tails(ended[:1]) + [f"{took:.1f} s after the round began" if took is not None else "the round's lines were not found"])
    reached = sa.wait_pushes(seen[sa] + 3)[seen[sa] + 2:]
    c.check("9", "the same post went to a, which is up, in a round of its own: one peer that does not answer holds back nothing for "
                 "another", same(reached, [["/channel/delivery", [X, p6]]]) and wait_gave(b, a.hash, mark, 1)[1:] == [1, 1, 1], reached)
    sh.close()
    how = b.stop()
    peers = b.rows("SELECT address, old, wait FROM peers ORDER BY address")
    left = b.rows("SELECT peer, item FROM to_offer")
    c.check("9.1", "what a node knows of its peers is kept over a restart (looked up in b's store while b is stopped): the listed "
                   "peer a, and c, known by its announce, with the 20 seconds that are running; and what is still to offer each: "
                   "the post for c, and nothing for a",
            how.endswith("terminated (0)") and same(sorted(peers), sorted([(a.hash, 0, 10.0), (node_c.hash, 0, 20.0)]))
            and same(left, [(node_c.hash, post_id(X, p6))]), [how, peers, left])
    b.start()
    mark = len(b.lines)
    lines = b.wait_rounds(node_c.hash, 1, mark, FAILED_WAIT + NETWORK_BOUND)
    again = b.when(f"A round with peer {pretty(node_c.hash)} failed", mark)
    c.check("9.1", "the wait that was running is kept too: after its restart b comes back to c when the 20 seconds are over, not at "
                   "its start. A node that has been started again holds no paths, so that round ends with a question to the "
                   "network, and counts as failed: the next one is 40 seconds away",
            bool(again) and 19.0 <= again[0] - failed[0] <= FAILED_WAIT + NETWORK_BOUND
            and "no path to it is known. The network is asked for one. The next one in 40 s" in lines[0],
            [f"{again[0] - failed[0]:.1f} s after the round that failed" if again else "no round"] + tails(lines))
    node_c.start()
    over = logs(b, f"Peer {pretty(node_c.hash)} announced itself: the wait is over", mark)
    said = wait_gave(b, node_c.hash, mark, 1)
    sf, answer = far.hello(node_c)
    got = sf.pull(X)[0][1] if answer[4] else [push[1][1] for push in sf.wait_pushes(1)]
    c.check("9.1", "what was not crossed off is offered again, and the peer's announce ends the wait. c is started again; its announce "
                   "ends b's 40 seconds, and b's round with c follows within 5 seconds: the post is offered, wanted and handed over, "
                   "and c's device has it",
            over and said[1:] == [1, 1, 1] and same(got, [p6]), [over, said, got])
    sf.close()
    sa.close()
    for node in (a, b, node_c):
        the_end(node, c)
    held = [[X, p1], [None, m1], [None, MARK + s1], [Y, p2], [Y, p3], [X, p4], [X, p5], [X, p6], [troupe.address, p7], [None, m2]]
    ids = [post_id(hash, item) if hash else RNS.Identity.full_hash(item)[:16] for hash, item in held]
    names = dict(zip(ids, ("p1", "m1", "s1", "p2", "p3", "p4", "p5", "p6", "p7", "m2")))
    c.equal("9", "(looked up in the stopped nodes' stores) each node holds what it stored, once, with its stamp: a all ten items, "
                 "b all but the three it did not ask for, and c the three posts made since it became a peer",
            [sorted(names.get(id, id.hex()) for id, stamp_length in node.rows("SELECT id, length(stamp) FROM items") if stamp_length == 32)
             for node in (a, b, node_c)],
            [sorted(names.values()), sorted(name for name in names.values() if name not in ("p2", "p7", "m2")), ["p4", "p5", "p6"]])
    c.equal("9.1", "and nothing is still to offer any peer", [node.rows("SELECT COUNT(*) FROM to_offer") for node in (a, b, node_c)], [[(0,)]] * 3)


# ==============================================================================
# step: two nodes in step, and every byte between them counted (section 9.1)
# ==============================================================================

STEP_WATCH = 240.0      # how long two nodes in step are watched


def step_run(rig, c, cleanup):
    """Two nodes of this standard, each a listed peer of the other. One joins the other through a
    relay of the rig's that counts every byte between the two (tests/device.py, Tap):

        a device -- step-a -- the relay -- step-b -- a device

    A post goes each way first, so that each node has run a round with the other. Then nothing is
    stored for four minutes, and the relay shows what passes between two nodes in step.
    """
    X = channel("step/x")
    # Log level 6: a node says when a round begins.
    a = Node(rig, "step-a", listens=0, loglevel=6).make_identity()
    tap = Tap(rig, a)
    cleanup(tap.stop)
    b = Node(rig, "step-b", joins=[tap], loglevel=6).make_identity()
    a.write_settings(SYNC.format(name="step-a", node="", more=listing(b.hash)))
    b.write_settings(SYNC.format(name="step-b", node="", more=listing(a.hash)))
    for node in (a, b):
        cleanup(node.stop)
        node.start()
    for asks, asked in ((a, b), (b, a)):
        asks.wait_log(f"Listed peer {pretty(asked.hash)} is a node of this standard", NETWORK_BOUND)
    sa, sb = subscribe(Device("a device at step-a"), a, X, stay=True), subscribe(Device("a device at step-b"), b, X, stay=True)

    def crosses(session, other, node, peer, text, pushes):
        """A post made at `node`, which the device at `peer` is pushed as its push number `pushes`:
        whether it was, what the node's round did, and the bytes that passed between the two nodes
        for it, [toward step-a, toward step-b]."""
        before, mark, body = tap.settled(), len(node.lines), text.encode()
        if not same(publish(session, X, body, need=4), [True]):
            raise TestFailure(f"the post was not taken at {node.name}")
        pushed = other.wait_pushes(pushes)[pushes - 1:]
        line = node.wait_rounds(peer.hash, 1, mark)[0]
        after = tap.settled()
        return same(pushed, [["/channel/delivery", [X, body]]]), gave(line), [after[0] - before[0], after[1] - before[1]]

    first = crosses(sa, sb, a, b, "a post made at step-a", 1)
    second = crosses(sb, sa, b, a, "a post made at step-b", 2)
    opened = [len(a.log_lines(f"A round with peer {pretty(b.hash)} begins")), len(b.log_lines(f"A round with peer {pretty(a.hash)} begins"))]
    c.check("9.1", "one item, stored at a node, reaches a subscribed device at its peer in one round: one link, one /node/offer "
                   "with one entry, one hand-over, and the link closed. Once each way between two nodes that list each other, "
                   "and neither offers the other the post it was handed: each node has begun one round and no more. (The "
                   "detail gives the bytes that passed between the two nodes for each of the two rounds, toward the first node "
                   "and toward the second)", first[0] and second[0] and first[1] == second[1] == [1, 1, 1, 1] and opened == [1, 1],
            [first, second, opened])

    # Stock LXMF announces its propagation node 20 seconds after it is switched on, by a delay of
    # its own. That announce passes from each node to the other like any announce, and is no part
    # of node peer sync. The watch begins when both have gone.
    for node in (a, b):
        rig.wait_other(propagation_address(node), 1, 20.0 + NETWORK_BOUND, f"the announce of {node.name}'s lxmf.propagation address")
    marks = {node: len(node.lines) for node in (a, b)}
    before, began = tap.settled(), time.time()
    time.sleep(STEP_WATCH)
    after, pieces = tap.count(), tap.since(began)
    begun = [line for node, peer in ((a, b), (b, a)) for line in node.log_lines(f"A round with peer {pretty(peer.hash)}", marks[node])]
    c.check("9.1", "two nodes in step: with nothing new, no link is opened between them and nothing passes. Both nodes are up, "
                   f"each the other's peer, each with a device on its link, and nothing is stored for {STEP_WATCH:.0f} seconds. "
                   "Neither begins a round. Every byte from one node to the other must pass the rig's relay, and the relay "
                   "counts none in either direction in that time: no link, no request, and nothing of Reticulum's or LXMF's own. "
                   "(The watch begins once each node's LXMF has announced its propagation node, which stock LXMF does 20 "
                   "seconds after a start; a node's own announces are six hours apart)",
            not begun and after == before and not pieces, [tails(begun), before, after, pieces[:20]])
    third = crosses(sa, sb, a, b, "a post made after the watch", 3)
    c.check("9.1", "and the two are not cut off: the next post made at one of them is with the other's device in one round, as "
                   "the first was", third[0] and third[1] == [1, 1, 1, 1], third)
    for session in (sa, sb):
        session.close()
    the_end(a, c)
    the_end(b, c)
    c.equal("9.1", "(looked up in the stopped nodes' stores) nothing is still to offer at either node",
            [node.rows("SELECT COUNT(*) FROM to_offer") for node in (a, b)], [[(0,)], [(0,)]])


# ==============================================================================
# forms: section 9 against scripted peers
# ==============================================================================

FORMS = """
[node]
name = forms

[policy.default]
stamp_cost = 6
stamp_flexibility = 2

[policy.vip]
stamp_cost = 0

[vip]
subscribers = {vip}

[propagation]
propagation_stamp_cost_target = 13
propagation_stamp_cost_flexibility = 10
autopeer = no
{more}
"""
REFUSES = [False, "not_a_peer"]         # what a scripted peer answers when a check has the node's round with it fail
NOTHING_WANTED = [True, []]             # what a peer answers an offer of which it wants nothing
THROTTLED = [False, "throttled"]
HOLD_OFF = 180.0                        # how long a node refuses a peer whose item did not pass (section 9.3)


def wait_offered(peer, count, since=0, bound=NETWORK_BOUND, by=None):
    """What the scripted peer has been offered, from its request number `since` on, once that is
    `count` entries; as it stands when `bound` has passed. With `by`, what the node with that link
    address has offered it: every node of a run that hears the peer's announce takes it for a peer."""
    ends = time.time() + bound
    while len(peer.offered(since, by)) < count and time.time() < ends:
        time.sleep(0.05)
    return peer.offered(since, by)


def wait_handed(peer, count, since=0, bound=NETWORK_BOUND, by=None):
    """The same for what it has been handed: [hash, stamp or None, item] each."""
    ends = time.time() + bound
    while len(peer.handed(since, by)) < count and time.time() < ends:
        time.sleep(0.05)
    return peer.handed(since, by)


def forms_run(rig, c, cleanup):
    """One node, and scripted peers in the rig's own Reticulum (tests/device.py, ScriptedNode): who
    is answered and whose Resource is accepted, the forms of the offer and of the hand-over, what
    the node offers and what it wants, an item offered once, what it takes in and what does not
    pass, holding a peer off, the rounds and their waits, forgetting a peer, and the ids a node
    remembers."""
    X, X2, Q = channel("forms/x"), channel("forms/x2"), channel("forms/nobody is here for it")
    club, other = Distro(rig, "forms/club"), Distro(rig, "forms/a Distro no device is registered under")
    only_channel = Distro(rig, "forms/a Distro whose address is only a channel here")
    turning, leaving = Distro(rig, "forms/a Distro a device registers under later"), Distro(rig, "forms/a Distro the device leaves")
    dev, vip = Device("dev"), Device("a VIP device")
    listed, ghost = ScriptedNode(rig, "a listed peer"), os.urandom(16)      # `ghost`: a listed address that nothing answers for
    # Log level 7: Reticulum says when it takes in a path, and the node says when a round begins.
    node = Node(rig, "forms", FORMS.format(vip=vip.address.hex(), more=listing(listed.address, ghost)), loglevel=7)
    cleanup(node.stop)
    node.start()
    rig.pace()      # the node asks for the path to its listed peer at its start, and the rig's Reticulum answers with an announce
    sd = register(dev, node, club, leaving, stay=True)
    for hash in (X, X2, only_channel.address, turning.address):
        sd.ask("/channel/subscribe", [hash, False])
    sv, _ = vip.hello(node)

    def post_of(hash, text, worth):
        body = text.encode()
        return body, stamp(hash, body, exactly=worth)

    def message_of(distro, text, worth, marked=False):
        message = dev.message_to(distro.identity, text)
        return message, pn_stamp((MARK if marked else b"") + message, exactly=worth)

    def make(session, hash, post):
        """Hand a post in at the node."""
        answer = session.ask("/channel/publish", [hash, post[0], post[1]])
        if not same(answer, [True]):
            raise TestFailure(f"the post was not taken at the node: {answer}")

    def pushed_since(seen, count):
        return sd.wait_pushes(seen + count)[seen:]

    # ---- 9.2: who is answered, and whose Resource is accepted
    # A post the node would take from a peer it had asked for it: its channel has a device, and
    # its stamp is worth what the node asks. Here nobody is asked for it.
    unasked_for = post_of(X, "a post handed over where the node asked for nothing", 5)
    its_record = record(X, unasked_for[1], unasked_for[0])
    s = ScriptedNode(rig, "peer s")
    anonymous = s.link(node, identify=False)
    answers = [anonymous.ask("/node/offer", []), anonymous.hand(its_record)]
    anonymous.close()
    c.check("9.2", "a caller that has shown no identity on its link is refused its offer: [false, \"no_identity\"]. A Resource it "
                   "sends with no request is not accepted, and Reticulum tells the sender so",
            same(answers, [[False, "no_identity"], "rejected"]), answers)
    caller = s.link(node)
    stranger = Device("a device, no node").link(node)
    v2 = ScriptedNode(rig, "a node that announces version 2")
    v2.announce(version=2)
    gone = caller.send("/node/items", its_record)       # the request an earlier text of the standard had for a hand-over
    answers = [caller.ask("/node/offer", []), stranger.ask("/node/offer", []), v2.link(node).ask("/node/offer", [])]
    unaccepted = [caller.hand(its_record), stranger.hand(its_record)]
    c.check("9.2", "a caller whose identity gives no peer's address is refused [false, \"not_a_peer\"]: a node whose announce has not "
                   "been heard, a device, and a node whose rfed.link announce tells version 2 (an old-version node announces that "
                   "address too). A Resource with no request from the first two is not accepted",
            all_are(answers, REFUSES) and unaccepted == ["rejected"] * 2, [answers, unaccepted])
    stranger.close()

    # ---- 9.1: a listed peer, a new peer, and an announce that only answers a path request
    before = post_of(X, "a post made before peer s was a peer", 5)
    make(sd, X, before)
    first = listed.wait_asked(2)
    c.check("9.1", "a listed peer is a peer without an announce, from the node's start: the node asked the network for its path, and "
                   "offers it what it stores from then on. A post is made: the node links to the peer's rfed.link, shows its own "
                   "identity (the address that identity gives is the node's link address), offers the post, and when the peer "
                   "has answered that it wants it, hands it over as a Resource on that link",
            same([entry[1:3] for entry in first], [["/node/offer", [[X, post_id(X, before[0]), 5, False]]],
                                                   [HAND_OVER, record(X, before[1], before[0])]])
            and all(entry[3] == node.hash for entry in first), [entry[1:] for entry in first])
    mark = len(node.lines)
    s.announce()
    took = logs(node, f"Node {pretty(s.address)} announced itself (version 3): it is a peer now", mark)
    answers = [caller.ask("/node/offer", []), listed.link(node).ask("/node/offer", [])]
    unaccepted = caller.hand(its_record)
    after = caller.ask("/node/offer", [])
    c.check("9.2", "the same caller, on the same link, once its version-3 announce is heard: its offer is answered, and so is the "
                   "listed peer's, which has never announced itself. An offer of nothing is answered [true, []]. The node has "
                   "asked for nothing on that link, so a Resource the peer sends there is not accepted; and nobody is held off "
                   "for a Resource that was not accepted: the peer's next offer is answered",
            took and same(answers, [NOTHING_WANTED] * 2) and unaccepted == "rejected" and same(after, NOTHING_WANTED),
            [took, answers, unaccepted, after])
    unanswered = not gone.done.wait(max(0.0, gone.sent + NETWORK_BOUND - time.time())) or gone.failed
    still = sd.quiet(len(sd.pushes))
    c.check("9.2", "/node/items, the request an earlier text of the standard had for a hand-over, is no request of the node's: "
                   "sent by a peer, it has no answer after 5 seconds. And of the four Resources above that were not accepted, "
                   "each holding a post the node would take from a peer it had asked for it, nothing is stored or fanned out: "
                   "the device that subscribes to that channel is not pushed it",
            unanswered and still and all(push[1] != [X, unasked_for[0]] for push in sd.pushes), [unanswered, still])
    c.check("9.1", "a node becomes a peer, and nothing is to offer to it: the node holds a post, and opens no link to its new peer",
            s.quiet(0, 2.0) and not s.links, [len(s.requests()), len(s.links)])
    answering = ScriptedNode(rig, "a node heard only in answer to a path request")
    mark = len(node.lines)
    answering.announce(path_response=True)
    arrived = logs(node, took_path(answering.address), mark)
    answer = answering.link(node).ask("/node/offer", [])
    unknown = not node.log_lines(f"Node {pretty(answering.address)} announced itself", mark)
    c.check("9.1", "an announce that answers a path request makes no new peer, as LXMF has it for the peers it finds by itself. A "
                   "node whose version-3 announce reaches the node marked so (the node's Reticulum takes its path in) is no "
                   "peer: the node refuses it not_a_peer. (The announce of peer s above, which was not marked so, made s a peer "
                   "at once)", arrived and same(answer, REFUSES) and unknown, [arrived, answer, unknown])

    # ---- 9.2: the node's own offer and hand-over
    post = post_of(X, "a post with a stamp worth 5", 5)
    free = b"a VIP's post, with no stamp"
    message = message_of(club, "a message for the Distro, its stamp worth 4", 4)
    sync = message_of(club, "a Distro Sync message, its stamp worth 3", 3, marked=True)
    since = len(s.requests())
    made = [sd.ask("/channel/publish", [X, post[0], post[1]]), sd.ask("/propagation/upload", upload(*message)),
            sd.ask("/distro/sync", synced(*sync)), sv.ask("/channel/publish", [X, free, None])]
    if not all_are(made, [True]):
        raise TestFailure(f"the items were not taken at the node: {made}")
    ids = [post_id(X, post[0]), message_id(message[0]), message_id(sync[0], marked=True), post_id(X, free)]
    offer = [[X, ids[0], 5, False], [club.address, ids[1], 4, True], [club.address, ids[2], 3, True], [X, ids[3], 0, False]]
    handed = wait_handed(s, 4, since)
    c.equal("9.2", "the data of /node/offer is one entry [bin(16) hash, bin(16) id, uint value, bool distro] for each item offered, "
                   "the oldest first: a post under its channel with what its stamp is worth (5) and false; a Distro message under "
                   "the Distro Address with what LXMF's propagation stamp is worth (4) and true; a Distro Sync message under the "
                   "same address, with the id of the mark and the message together, what its stamp over both is worth (3) and "
                   "true; and a post that has no stamp with 0. The four were made one after another, and the node offered each once",
            s.offered(since), offer)
    kinds = [entry[1] for entry in s.requests()[since:]]
    c.check("9.2", "the hand-over is one Reticulum Resource on the link of the offer, with no request and no answer asked. Its "
                   "data is the wanted items one after another, with no msgpack around them, each as hash (16) | stamp length (1) "
                   "| stamp | item length (4, big-endian) | item. A post and a Distro message go with their 32-byte stamps, the "
                   "Distro Sync message with its mark in front, the post without a stamp with stamp length 0. Each offer is "
                   "followed by its hand-over, on a link identified with the node's identity",
            same(handed, [[X, post[1], post[0]], [club.address, message[1], message[0]], [club.address, sync[1], MARK + sync[0]],
                          [X, None, free]]) and all(entry[3] == node.hash for entry in s.requests())
            and len(kinds) % 2 == 0 and kinds[0::2] == ["/node/offer"] * (len(kinds) // 2) and kinds[1::2] == [HAND_OVER] * (len(kinds) // 2),
            [harness.brief(item) for item in handed] + [kinds])
    c.check("9.1", "the node that is no peer was offered none of this: it is asked nothing", answering.quiet(0, 0) and v2.quiet(0, 0))

    # ---- 9.1 and 9.2: an item is offered to a peer once
    unwanted, wanted_one = post_of(X, "a post peer s does not want", 5), post_of(X, "a post peer s wants", 5)
    since = len(s.requests())
    s.wants = NOTHING_WANTED
    make(sd, X, unwanted)
    wait_offered(s, 1, since)
    # The peer now asks for an id the offer does not hold, and for an item the node holds and did not offer.
    s.wants = lambda data: [True, [os.urandom(16), ids[0]] + [entry[1] for entry in data]]
    make(sd, X, wanted_one)
    handed = wait_handed(s, 1, since)
    alone = s.quiet(len(s.requests()), IDLE)
    c.check("9.2", "a peer is offered an item once. The peer answers an offer [true, []]: the node crosses the post off, and hands "
                   "nothing over. The next post is offered alone; the one the peer did not want is not offered again, in that "
                   "offer or in the 12 seconds after it",
            same(s.offered(since), [[X, post_id(X, unwanted[0]), 5, False], [X, post_id(X, wanted_one[0]), 5, False]]) and alone,
            [harness.brief(s.offered(since)), alone])
    c.check("9.2", "an id in the answer that the offer did not hold is passed over: the peer asks for an id nobody has, for an item "
                   "the node holds and did not offer, and for the post that was offered. It is handed the post, and nothing else",
            same(handed, [[X, wanted_one[1], wanted_one[0]]]) and same(s.handed(since), handed), [harness.brief(item) for item in handed])
    s.wants = s.all_of

    # ---- 9.2: what a node wants of an offer
    least, strong = post_of(X, "offered: worth exactly the least", 4), post_of(X, "offered: said to be worth 255", 6)
    low, nobody = post_of(X, "offered: worth one less than the least", 3), post_of(Q, "offered: in a channel nobody is here for", 8)
    m_least, m_low = message_of(club, "offered: worth exactly LXMF's least", 3), message_of(club, "offered: worth one less", 2)
    m_other, m_sync = message_of(other, "offered: for another Distro", 8), message_of(club, "offered: a Distro Sync message", 3, marked=True)
    as_distro = post_of(X, "offered: a post in a channel of the node's, said to be a Distro message", 8)
    as_post = message_of(club, "offered: a message for a Distro of the node's, said to be a post", 8)
    m_channel = message_of(only_channel, "offered: a message for a Distro whose address is only a channel here", 8)
    p_channel = post_of(only_channel.address, "offered: a post in the channel that has a Distro's address for its hash", 5)
    entries = [[X, post_id(X, least[0]), 4, False],                         # wanted: a channel a device subscribes to, worth the least (6 less 2)
               [X, post_id(X, low[0]), 3, False],                           # worth too little
               [Q, post_id(Q, nobody[0]), 8, False],                        # no device is here for the channel
               [X, ids[0], 5, False],                                       # held
               [club.address, message_id(m_least[0]), 3, True],            # wanted: a Distro a device is registered under, worth LXMF's least (13 less 10)
               [club.address, message_id(m_low[0]), 2, True],              # worth too little
               [club.address, ids[1], 4, True],                            # held
               [other.address, message_id(m_other[0]), 8, True],           # no device is registered under the Distro
               [X, post_id(X, strong[0]), 255, False],                      # wanted
               [X, post_id(X, least[0]), 4, False],                         # offered a second time
               [club.address, message_id(m_sync[0], marked=True), 3, True],             # wanted: a Distro Sync message
               [X, message_id(as_distro[0]), 8, True],                      # a channel here, and the entry says a Distro message
               [club.address, post_id(club.address, as_post[0]), 8, False],             # a Distro Address registered here, and the entry says a post
               [only_channel.address, message_id(m_channel[0]), 8, True],               # a Distro message, where the address is only a channel subscription
               [only_channel.address, post_id(only_channel.address, p_channel[0]), 5, False]]   # wanted: a post in that channel
    wanted = [entries[at][1] for at in (0, 4, 8, 10, 14)]
    stock = {entries[0][1]: record(X, least[1], least[0]), entries[4][1]: record(club.address, m_least[1], m_least[0]),
             entries[8][1]: record(X, strong[1], strong[0]), entries[10][1]: record(club.address, m_sync[1], MARK + m_sync[0]),
             entries[14][1]: record(only_channel.address, p_channel[1], p_channel[0]),
             entries[2][1]: record(Q, nobody[1], nobody[0])}
    c.equal("9.2", "what a node wants of an offer, and the form of its answer: [true, [bin(16) id, ...]], in the order offered. Of 15 "
                   "entries it wants 5: those said to be posts whose hash is a channel one of its devices subscribes to, and no "
                   "Distro Address registered here, and whose value is its cost less its flexibility or more; and those said to be "
                   "Distro messages whose hash is a Distro Address one of its devices is registered under and whose value is "
                   "LXMF's cost less LXMF's flexibility or more. Not: a value one below, a channel or a Distro no device is here "
                   "for, an id it remembers (it holds the item), an id offered a second time. And not where the kind does not fit "
                   "what the hash is here: a Distro message under a hash that is only a channel subscription here (twice), and a "
                   "post under a Distro Address registered here", caller.ask("/node/offer", entries), [True, wanted])
    seen, since = len(sd.pushes), len(listed.requests())
    told = caller.hand(b"".join(stock[id] for id in wanted))
    pushed = pushed_since(seen, 5)
    c.check("9.3", "the five are handed over as one Resource on the link they were asked for on, and pass. Reticulum tells the "
                   "peer that its Resource is complete, and the peer is told nothing else. They are fanned out: the device that "
                   "holds its link is pushed the three posts under their channels and the two messages, the Distro Sync message "
                   "without its mark. (One was offered as worth 255 and is worth 6: what the node asks is what counts)",
            told == "complete"
            and same(sorted(pushed), sorted([["/channel/delivery", [X, least[0]]], ["/lxmf/delivery", m_least[0]],
                                             ["/channel/delivery", [X, strong[0]]], ["/lxmf/delivery", m_sync[0]],
                                             ["/channel/delivery", [only_channel.address, p_channel[0]]]])), [told, pushed])
    again = caller.ask("/node/offer", entries)
    c.check("9.2", "offered the same 15 again, on the same link, which the node has left up, the node wants none: it remembers "
                   "the ids of the five now", same(again, NOTHING_WANTED) and sd.quiet(seen + 5), again)
    passed_on = wait_offered(listed, 5, since)
    c.check("9.1", "an item is still to offer to every peer but the one that handed it over: the node offers the five to its listed "
                   "peer, and none of them to peer s, which handed them over",
            sorted(entry[1] for entry in passed_on) == sorted(wanted) and not [entry for entry in s.offered() if entry[1] in wanted]
            and s.quiet(len(s.requests()), 0), [len(passed_on), len(s.offered())])
    # An item the node has never stored: no device was here for its channel when it was offered.
    sd.ask("/channel/subscribe", [Q, False])
    seen = len(sd.pushes)
    answers = [caller.ask("/node/offer", entries), caller.hand(stock[entries[2][1]])]
    pushed = pushed_since(seen, 1)
    c.check("9.2", "an item the node has never stored is remembered by no id, and is wanted as soon as a device is here for it. The "
                   "post in the channel nobody was here for has been offered twice and never asked for. The device subscribes to "
                   "that channel: offered the 15 once more, the node asks for that post alone, takes it in, and pushes it",
            same(answers, [[True, [entries[2][1]]], "complete"]) and same(pushed, [["/channel/delivery", [Q, nobody[0]]]]), [answers, pushed])

    # ---- 9.1 and 9.2: an item a peer offers, and the node holds
    u = ScriptedNode(rig, "peer u")
    u.wants = REFUSES
    mark = len(node.lines)
    u.announce()
    node.wait_log(f"Node {pretty(u.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    shared = post_of(X, "a post the node and peer u both have", 5)
    make(sd, X, shared)
    refused = node.wait_rounds(u.address, 1, mark)
    answer = u.link(node).ask("/node/offer", [[X, post_id(X, shared[0]), 5, False]])
    requests, links = len(u.requests()), len(u.links)
    u.wants = u.all_of
    u.announce()
    over = logs(node, f"Peer {pretty(u.address)} announced itself: the wait is over", mark)
    quiet = u.quiet(requests, 2.0) and len(u.links) == links
    c.check("9.2", "what a peer offers, the peer has: the node crosses off, from what it has still to offer that peer, every item of "
                   "the offer that it holds. So an item two nodes each got from a third is not offered by the one to the other "
                   "once the other has offered it. A post is made at the node while its round with a peer fails (the peer refuses "
                   "it), so the post is still to offer that peer. The peer then offers the node that very post: the node wants "
                   "nothing. The peer's announce ends the node's wait, and the node opens no link to it: nothing is to offer it",
            "/node/offer was refused: not_a_peer. The next one in 20 s" in refused[0] and same(answer, NOTHING_WANTED) and over and quiet,
            [tails(refused), answer, over, quiet])

    # ---- 9.2: data of another form
    wrong = {"nil": None, "a str": "what do you hold?", "entries of three, as today's nodes offer": [[X, os.urandom(16), 5]],
             "an id of 15 bytes": [[X, os.urandom(15), 5, False]], "a value that is no uint": [[X, os.urandom(16), -1, False]],
             "a kind that is no bool": [[X, os.urandom(16), 5, 0]], "one entry, not in a list": [X, os.urandom(16), 5, False]}
    answers = {f"/node/offer with {name}": caller.ask("/node/offer", data) for name, data in wrong.items()}
    after = caller.ask("/node/offer", [])
    c.check("9.2", f"an offer whose data has another form is refused [false, \"invalid\"]: /node/offer with {', '.join(wrong)}. No "
                   "item failed its check there, so the caller is not held off: its next offer is answered",
            all_are(answers, [False, "invalid"]) and same(after, NOTHING_WANTED), [others(answers, [False, "invalid"]), after])

    # ---- 9.3: what does not pass, and the peer that handed it over
    def off_the_mark():
        """A Distro Sync message whose stamp is made for the message without the mark."""
        message = dev.message_to(club.identity, "handed over: a Distro Sync message whose stamp does not cover the mark")
        its_stamp = pn_stamp(message, at_least=3)
        while pn_stamp_value(MARK + message, its_stamp) >= 3:
            its_stamp = pn_stamp(message, at_least=3)
        return message, its_stamp

    def under_another_hash():
        """A post made and stamped for one channel, handed over under another."""
        body, its_stamp = post_of(X, "handed over: a post under another channel's hash", 4)
        while stamp_value(X2, body, its_stamp) >= 4:
            its_stamp = stamp(X, body, exactly=4)
        return body, its_stamp

    extra, weak = post_of(X, "handed over: a post that was not asked for", 4), post_of(X, "handed over: a post whose stamp is worth 2", 2)
    moved, foreign = under_another_hash(), message_of(other, "handed over: a message for another Distro", 3)
    bare, unmarked = message_of(club, "handed over: a Distro message with no stamp", 3), off_the_mark()
    unasked = message_of(club, "handed over: a Distro message that was not asked for", 3)
    short = post_of(X, "handed over: a post with a stamp of 31 bytes", 4)
    elsewhere = post_of(X, "handed over: a post the node asked for on another link", 4)
    spare = post_of(X, "handed over where the node asked for it: by a peer that is held off, and again when the hold is over", 4)
    CUT, WRAPPED = object(), object()       # in place of an item: the hand-over ends in the middle of one; it is not laid out as one
    # Each: what the case is, the entry the peer offers for it (None: it offers none), the item as it is
    # handed over, the ids that must not be in the store afterwards, why the node says it does not
    # pass, and what the peer offers on another link of its own first, if anything.
    cases = [
        ("a post that was not asked for", None, record(X, extra[1], extra[0]), [post_id(X, extra[0])], "it was not asked for on this link"),
        ("a Distro message that was not asked for (for a Distro a device is registered under, its stamp worth what LXMF asks)",
         None, record(club.address, unasked[1], unasked[0]), [message_id(unasked[0])], "it was not asked for on this link"),
        ("a post whose stamp is worth less than its entry said and less than the node asks (worth 2, where the node asks 6 less 2; "
         "the peer offered it as worth 9)",
         [X, post_id(X, weak[0]), 9, False], record(X, weak[1], weak[0]), [post_id(X, weak[0])], "its stamp is worth 2, and a post needs 4 here"),
        ("a post with a stamp of another length (31 bytes)", [X, post_id(X, short[0]), 9, False],
         X + bytes([31]) + short[1][:31] + len(short[0]).to_bytes(4, "big") + short[0], [post_id(X, short[0])],
         "its stamp has 31 bytes: a stamp has 32, or there is none"),
        ("a post under another channel's hash: made and stamped for one channel, offered and handed over under another the node "
         "also wants, with the id that hash gives", [X2, post_id(X2, moved[0]), 9, False], record(X2, moved[1], moved[0]),
         [post_id(X2, moved[0]), post_id(X, moved[0])], f"its stamp is worth {stamp_value(X2, moved[0], moved[1])}, and a post needs 4 here"),
        ("a Distro message that does not begin with its address: a message for another Distro, under this one",
         [club.address, message_id(foreign[0]), 9, True], record(club.address, foreign[1], foreign[0]), [message_id(foreign[0])],
         "it does not begin with the Distro Address it came under"),
        ("a Distro message with no stamp, where LXMF's cost less its flexibility is 3", [club.address, message_id(bare[0]), 9, True],
         record(club.address, None, bare[0]), [message_id(bare[0])], "it has no stamp, and LXMF asks 3 here"),
        ("a Distro Sync message whose stamp does not cover the mark", [club.address, message_id(unmarked[0], marked=True), 9, True],
         record(club.address, unmarked[1], MARK + unmarked[0]), [message_id(unmarked[0], marked=True), message_id(unmarked[0])],
         "its stamp is not worth the 3 LXMF asks here"),
        ("a post the node asked for on another link of the same peer, which is still open: the peer offers it there, the node "
         "asks for it there, and it is handed over here", None, record(X, elsewhere[1], elsewhere[0]), [post_id(X, elsewhere[0])],
         "it was not asked for on this link", [X, post_id(X, elsewhere[0]), 4, False], [X, post_id(X, spare[0]), 4, False]),
        ("items that end in the middle of one: the last of two posts is three bytes short", None, CUT, [], None),
        ("a post it was asked for with msgpack around it, as a bin, and not laid out as a hand-over is: the node finds no "
         "whole item in it that it asked for", None, WRAPPED, [], None),
    ]
    absent, present, held_off = [post_id(X, unasked_for[0])], [], []
    for number, (what, entry, bad, bad_ids, why, *on_another_link) in enumerate(cases, 1):
        good = [post_of(X, f"handed over with case {number}: a good post, {place} it", 4) for place in ("before", "after")]
        peer = ScriptedNode(rig, f"the peer of case {number}")
        mark = len(node.lines)
        peer.announce()
        node.wait_log(f"Node {pretty(peer.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
        session = peer.link(node)
        offer = [[X, post_id(X, good[0][0]), 4, False]] + ([entry] if entry else []) + [[X, post_id(X, good[1][0]), 4, False]]
        # What the node asks for on one link of a peer may not be handed to it on another.
        other_link = peer.link(node) if on_another_link else None
        there = other_link is None or same(other_link.ask("/node/offer", on_another_link), [True, [made[1] for made in on_another_link]])
        asked = session.ask("/node/offer", offer)
        seen = len(sd.pushes)
        if bad is CUT:
            data, kept = record(X, good[0][1], good[0][0]) + record(X, good[1][1], good[1][0])[:-3], good[:1]
            bad_ids, where = [post_id(X, good[1][0])], ", after a post that passes"
        elif bad is WRAPPED:
            whole = record(X, good[0][1], good[0][0])
            data, kept = b"\xc4" + bytes([len(whole)]) + whole, []
            bad_ids, where = [post_id(X, post[0]) for post in good], ""
        else:
            data, kept, where = record(X, good[0][1], good[0][0]) + bad + record(X, good[1][1], good[1][0]), good, ", between two posts that pass"
        told = session.hand(data)
        summary = node.wait_lines(f"Peer {pretty(peer.address)} handed over ", 1, mark)
        closed = session.wait_closed()
        held_off.append([peer, time.time(), other_link])
        said = node.log_lines(f"An item that peer {pretty(peer.address)} handed over under", mark)
        pushed = pushed_since(seen, len(kept))
        again = peer.link(node)
        refused = again.ask("/node/offer", [])
        # No Resource of a peer that is held off is accepted: on a new link, where the node has asked for
        # nothing, and on the link where the node had asked that peer for an item before the hold.
        unaccepted = [again.hand(its_record)] + ([other_link.hand(record(X, spare[1], spare[0]))] if other_link else [])
        again.close()
        if why:
            reason = (len(said) == 1 and f"did not pass: {why}. It is not stored" in said[0] and len(summary) == 1
                      and "handed over 3 item(s): 2 taken in, 1 did not pass. The link is closed" in summary[0])
        elif bad is CUT:
            reason = not said and len(summary) == 1 and ("handed over 1 item(s): 1 taken in, and the data ended in the middle of an "
                                                         "item. The link is closed") in summary[0]
        else:
            reason = len(summary) == 1 and " 0 taken in, " in summary[0] and "The link is closed" in summary[0]
        # UNDOCUMENTED attribute `Link.teardown_reason`: RNS has no getter for which end closed a link.
        by_the_node = closed and session.link.teardown_reason == RNS.Link.DESTINATION_CLOSED
        outcome = "It is not stored and not fanned out; the posts that pass are, and are kept" if kept else "Nothing of it is stored or fanned out"
        c.check("9.3", f"a peer hands over{where}: {what}. {outcome}. Reticulum had told the peer that its Resource was complete, "
                       "before the node looked inside. The node "
                       "closes the link and holds the peer off: on a new link its offer is refused [false, \"throttled\"], and a "
                       "Resource it sends there is not accepted"
                       + (", and neither is one on the link where the node had asked it for an item before" if other_link else ""),
                same(asked, [True, [made[1] for made in offer]]) and there and told == "complete" and by_the_node and reason
                and same(sorted(pushed), sorted(["/channel/delivery", [X, post[0]]] for post in kept)) and sd.quiet(seen + len(kept))
                and same(refused, THROTTLED) and unaccepted == ["rejected"] * len(unaccepted),
                [asked, told, closed, tails(said + summary), len(pushed), refused, unaccepted])
        absent += bad_ids
        present += [post_id(X, post[0]) for post in kept]

    # ---- 9.3: two kinds of item pass and are left out, with no fault of the peer's
    turned = post_of(turning.address, "a post in a channel whose hash becomes a Distro Address here before it is handed over", 5)
    left = message_of(leaving, "a message for a Distro the last device leaves before it is handed over", 8)
    behind = [post_of(X, f"handed over behind an item that is left out ({number})", 4) for number in (1, 2)]
    offer = [[turning.address, post_id(turning.address, turned[0]), 5, False], [X, post_id(X, behind[0][0]), 4, False],
             [leaving.address, message_id(left[0]), 8, True], [X, post_id(X, behind[1][0]), 4, False]]
    mark, seen = len(node.lines), len(sd.pushes)
    asked = caller.ask("/node/offer", offer)
    changed = [sd.ask("/distro/register", turning.registration(dev)), sd.ask("/distro/unregister", leaving.address)]
    told = caller.hand(record(turning.address, turned[1], turned[0]) + record(X, behind[0][1], behind[0][0])
                       + record(leaving.address, left[1], left[0]) + record(X, behind[1][1], behind[1][0]))
    pushed = pushed_since(seen, 2)
    summary = node.wait_lines(f"Peer {pretty(s.address)} handed over 4 item(s): 2 taken in", 1, mark)
    after = caller.ask("/node/offer", [])
    said = node.log_lines("is left out: a device registered under that hash, or the last one left it, since the node asked", mark)
    c.check("9.3", "an item whose hash has changed its kind here since the node asked for it passes and is left out, with no fault of "
                   "the peer's. The node asks for a post in a channel that has a Distro's address for its hash, and for a message "
                   "for a Distro its device is registered under. Before they are handed over, the device registers under the first "
                   "Distro and leaves the second. Both items are left out; the posts handed over behind each are taken and pushed. "
                   "The node leaves the link up and does not hold the peer off: its next offer, on that link, is answered",
            same(asked, [True, [made[1] for made in offer]]) and all_are(changed, [True]) and told == "complete"
            and same(sorted(pushed), sorted(["/channel/delivery", [X, post[0]]] for post in behind)) and sd.quiet(seen + 2)
            and len(summary) == 1 and "The link is closed" not in summary[0] and same(after, NOTHING_WANTED) and len(said) == 2,
            [asked, changed, told, len(pushed), after, tails(said + summary)])
    absent += [post_id(turning.address, turned[0]), message_id(left[0])]
    present += [post_id(X, post[0]) for post in behind]

    # ---- 9.2: a hash that is both here: the device still subscribes to the channel, and is registered under the Distro now
    both_post = post_of(turning.address, "offered: a post under a hash that is a channel and a registered Distro Address here", 5)
    both_message = message_of(turning, "offered: a message for the Distro whose address is a channel here too", 3)
    c.equal("9.2", "a hash that is both at the node, a channel one of its devices subscribes to and a Distro Address one of its "
                   "devices is registered under, counts as the Distro Address. A post offered under it is not asked for, so the "
                   "peer that would hand it over is not held off for it; a Distro message offered under it is asked for",
            caller.ask("/node/offer", [[turning.address, post_id(turning.address, both_post[0]), 5, False],
                                       [turning.address, message_id(both_message[0]), 3, True]]),
            [True, [message_id(both_message[0])]])

    # ---- 9.1: rounds and waits
    never, drops, t, waker = (ScriptedNode(rig, f"peer {name}") for name in ("that never answers", "that drops its link", "t", "that wakes"))
    never.wants = None                  # the offer is left unanswered
    drops.on_hand_over = lambda link: link.teardown()       # it closes its link as the hand-over begins to arrive
    t.wants = REFUSES
    mark = len(node.lines)
    for peer in (never, drops, t):
        peer.announce()
        node.wait_log(f"Node {pretty(peer.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    one = post_of(X, "the first post of the part on rounds", 5)
    make(sd, X, one)
    its_entry = [X, post_id(X, one[0]), 5, False]
    dropped = node.wait_rounds(drops.address, 1, mark)[0]
    drops.on_hand_over = None           # from its next round on, this peer takes what it is handed
    lines = node.wait_rounds(t.address, 2, mark, FAILED_WAIT + NETWORK_BOUND)
    at = node.when(f"A round with peer {pretty(t.address)} failed", mark)
    c.check("9.1", "a round fails when a request is refused, and what was not crossed off is still to offer. After the round that "
                   "failed the next one with that peer starts 20 seconds later, with the same offer; when that one is refused too, "
                   "the one after it is 40 seconds away",
            "/node/offer was refused: not_a_peer. The next one in 20 s" in lines[0] and "The next one in 40 s" in lines[1]
            and 19.5 <= at[1] - at[0] <= 22.0 and same([entry[2] for entry in t.requests("/node/offer")], [[its_entry]] * 2),
            tails(lines) + [f"{at[1] - at[0]:.1f} s apart"])
    again = wait_handed(drops, 1)
    kinds = [entry[1] for entry in drops.requests()]
    c.check("9.1", "a round whose link closes in the middle of a hand-over (the peer closes it as the Resource begins to arrive) "
                   "is ended by Reticulum's report that the Resource did not arrive, and counts as failed. What it held was not "
                   "crossed off: 20 seconds later the node offers the post again, and hands it over whole. The peer has it once",
            "failed: the hand-over of 1 item(s) did not arrive whole. The next one in 20 s" in dropped
            and same(again, [[X, one[1], one[0]]]) and kinds == ["/node/offer", LOST, "/node/offer", HAND_OVER]
            and same(drops.offered(), [its_entry] * 2), tails([dropped]) + [kinds] + [harness.brief(item) for item in again])
    t.wants = t.all_of
    t.announce()
    lines = node.wait_rounds(t.address, 3, mark)
    over = logs(node, f"Peer {pretty(t.address)} announced itself: the wait is over", mark)
    c.check("9.1", "the peer's announce ends the wait: the node's round with it follows within 5 seconds, not after the 40. That "
                   "round works: the post is offered, wanted and handed over, and the link is closed",
            over and gave(lines[2]) == [1, 1, 1, 1] and same(t.handed(), [[X, one[1], one[0]]]), tails(lines[2:]))
    t.wants = REFUSES
    two = post_of(X, "the second post of the part on rounds", 5)
    make(sd, X, two)
    lines = node.wait_rounds(t.address, 4, mark)
    c.check("9.1", "a round that works ends the doubling: the next round with that peer that fails is followed by 20 seconds again",
            "The next one in 20 s" in lines[3], tails(lines[3:]))
    t.wants = t.all_of
    t.announce()
    node.wait_rounds(t.address, 5, mark)
    entered, release = threading.Event(), threading.Event()

    def held_back(data):
        entered.set()
        release.wait(NETWORK_BOUND)
        return t.all_of(data)
    t.wants = held_back
    links, requests = len(t.links), len(t.requests())
    three, four = post_of(X, "the third post of the part on rounds", 5), post_of(X, "a post made while a round runs", 5)
    make(sd, X, three)
    if not entered.wait(NETWORK_BOUND):
        raise TestFailure("the node did not offer the post to peer t within 5 s")
    make(sd, X, four)
    waker.announce()                    # the node looks at its peers again, and a round with peer t is running
    node.wait_log(f"Node {pretty(waker.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    alone = t.quiet(requests + 1, 1.0) and len(t.links) == links + 1
    t.wants = t.all_of
    release.set()
    lines = node.wait_rounds(t.address, 6, mark)
    c.check("9.1", "one round at a time with a peer, and what the node stores while a round runs goes with that round's next offer. "
                   "The peer holds its answer to the offer back for a while. A post is made meanwhile, and the node looks at its "
                   "peers again (another node announces itself): it opens no second link to the peer. When the answer has come "
                   "and the first post is handed over, the next offer on the same link holds the new post, and the round ends "
                   "when nothing is left: 2 offers with 2 items, on one link",
            alone and gave(lines[5]) == [2, 2, 2, 2] and len(t.links) == links + 1
            and same([entry[1:3] for entry in t.requests()[requests:]],
                     [["/node/offer", [[X, post_id(X, three[0]), 5, False]]], [HAND_OVER, record(X, three[1], three[0])],
                      ["/node/offer", [[X, post_id(X, four[0]), 5, False]]], [HAND_OVER, record(X, four[1], four[0])]]),
            [alone, tails(lines[5:])])
    line = node.wait_rounds(never.address, 1, mark, 20.0)[0]
    took = node.when(f"A round with peer {pretty(never.address)} failed", mark)[0] - never.requests()[0][0]
    ends = time.time() + NETWORK_BOUND
    while never.links[0].status != RNS.Link.CLOSED and time.time() < ends:
        time.sleep(0.05)
    c.check("9.1", "a round whose offer is never answered is ended by Reticulum's own request timeout, with no timer of the node's: "
                   f"the round counts as failed {took:.1f} s after the offer arrived, and the node closes the link",
            "/node/offer was not answered within Reticulum's request timeout. The next one in 20 s" in line and 10.0 <= took <= 14.0
            and never.links[0].status == RNS.Link.CLOSED, tails([line]) + [[link.status for link in never.links]])
    never.wants = NOTHING_WANTED

    # ---- 9.2: what Reticulum reports of a hand-over decides what becomes of what was sent
    judge = ScriptedNode(rig, "peer that does not take what it asks for")
    mark = len(node.lines)
    judge.announce()
    node.wait_log(f"Node {pretty(judge.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    judge.takes = False                 # it asks for the post, and does not accept the Resource
    put_off = post_of(X, "a post a peer asks for and does not take", 5)
    make(sd, X, put_off)
    lines = node.wait_rounds(judge.address, 1, mark)
    judge.takes = None                  # it asks for it again, and says nothing to the Resource
    judge.announce()                    # ends the wait that follows the round which failed
    lines = node.wait_rounds(judge.address, 2, mark, 3 * NETWORK_BOUND)     # Reticulum gives the Resource up by itself
    silent_for = node.when(f"A round with peer {pretty(judge.address)} failed", mark)[1] - judge.requests("/node/offer")[1][0]
    judge.takes = True                  # and the third time it accepts it
    judge.announce()
    lines = node.wait_rounds(judge.address, 3, mark)
    quiet = judge.quiet(len(judge.requests()), 2.0)
    c.check("9.2", "what Reticulum reports of a hand-over decides what becomes of what was sent. A peer asks for a post and does "
                   "not accept the Resource: Reticulum tells the node at once, the round counts as failed, and the post is still "
                   "to offer. At the peer's next announce the node offers it again; now the peer says nothing to the Resource, "
                   f"and Reticulum gives it up by itself: the round counts as failed {silent_for:.1f} s after the offer arrived, "
                   "with no timer of the node's, and the post is still to offer. The third time the peer accepts the Resource: "
                   "Reticulum reports it complete, the round has worked, and the post is crossed off, whatever the peer makes of "
                   "it. It is not offered again",
            "failed: the hand-over of 1 item(s) was not accepted by the peer. The next one in 20 s" in lines[0]
            and "failed: the hand-over of 1 item(s) did not arrive whole. The next one in 20 s" in lines[1]
            and 4.0 <= silent_for <= 9.0 and gave(lines[2]) == [1, 1, 1, 1] and quiet
            and same([entry[1:3] for entry in judge.requests()],
                     [["/node/offer", [[X, post_id(X, put_off[0]), 5, False]]]] * 3 + [[HAND_OVER, record(X, put_off[1], put_off[0])]]),
            tails(lines) + [round(silent_for, 1), harness.brief(judge.offered())])

    # ---- 9.3: the hold is 180 seconds
    first_held, last_held = held_off[0][1], held_off[-1][1]
    still = {peer.name: peer.link(node).ask("/node/offer", []) for peer, at, _ in held_off if time.time() < at + HOLD_OFF - 10.0}
    # The node's own rounds toward the peers it holds off: the first post of the part on rounds was made
    # at the node when each of them had just been held off, and each of them is up and takes what it is handed.
    meanwhile = {peer.name: [round(when - at, 1) for when, path, data, _ in peer.requests()
                             if path == HAND_OVER and record(X, one[1], one[0]) in data] for peer, at, _ in held_off}
    after = sorted(seconds for times in meanwhile.values() for seconds in times) or [0.0]
    c.check("9.3", "the hold stops the peer's offers and nothing else of the node's: its own rounds toward a peer it holds off go "
                   f"on. A post was made at the node while it held the {len(held_off)} peers above off. The node offered it to "
                   f"each of them on a link of its own and handed it to each, once, {after[0]:.0f} to {after[-1]:.0f} seconds after "
                   f"that peer's hold began; and the offer of each of the {len(still)} that were asked after that, with more than "
                   "10 seconds of their hold left, was still refused [false, \"throttled\"]",
            bool(still) and all_are(still, THROTTLED)
            and all(len(times) == 1 and 0.0 < times[0] < HOLD_OFF - 10.0 for times in meanwhile.values()),
            [meanwhile, others(still, THROTTLED)])
    time.sleep(max(0.0, last_held + HOLD_OFF + 1.0 - time.time()))
    free_again = {peer.name: peer.link(node).ask("/node/offer", []) for peer, _, _ in held_off}
    # The link on which the node asked a peer for a post before it held that peer off is still up.
    asked_on = next(link for _, _, link in held_off if link is not None)
    mark, seen = len(node.lines), len(sd.pushes)
    taken = asked_on.hand(record(X, spare[1], spare[0]))
    pushed = pushed_since(seen, 1)
    c.check("9.3", f"a peer is held off for 180 seconds, as LXMF holds off a peer whose messages fail their stamps. "
                   f"{time.time() - first_held:.0f} seconds after the first of the {len(held_off)} peers above was held off, and 181 "
                   f"after the last, the offer of each is answered again. ({len(still)} of them, asked again when less than 170 "
                   "seconds had passed, were still refused.) And a Resource is accepted again: the peer that was asked for a "
                   "post on a link of its own before the hold, and whose Resource on that link was not accepted when the hold "
                   "began, hands the post over there now, and the node takes it in and pushes it",
            all_are(free_again, NOTHING_WANTED) and all_are(still, THROTTLED) and taken == "complete"
            and same(pushed, [["/channel/delivery", [X, spare[0]]]]),
            [others(free_again, NOTHING_WANTED), still, taken, len(pushed)])
    present.append(post_id(X, spare[0]))
    # The post is new at the node, which offers it to its other peers: those rounds end before the next part begins.
    for peer in (u, s, listed, t):
        node.wait_rounds(peer.address, 1, mark)

    # ---- 9.1 and 9.3: a restart
    h = ScriptedNode(rig, "a peer held off when the node is stopped")
    mark = len(node.lines)
    h.announce()
    node.wait_log(f"Node {pretty(h.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    session = h.link(node)
    asked_for = post_of(X, "a post the node asks a peer for, which hands over another in its place", 4)
    asked = session.ask("/node/offer", [[X, post_id(X, asked_for[0]), 4, False]])
    told = session.hand(record(X, extra[1], extra[0]))
    session.wait_closed()
    refused = h.link(node).ask("/node/offer", [])
    kept_back = post_of(X, "a post that is still to offer a peer when the node is stopped", 5)
    u.wants = REFUSES
    mark = len(node.lines)
    make(sd, X, kept_back)
    for peer in (u, s, listed, t):
        node.wait_rounds(peer.address, 1, mark)
    for open_session in (sd, sv, caller):
        open_session.close()
    requests = {peer: len(peer.requests()) for peer in (s, listed, t)}
    how = node.stop()
    owed = {name: node.rows("SELECT item FROM to_offer WHERE peer = ?", (peer.address,)) for name, peer in (("s", s), ("the listed peer", listed), ("t", t), ("u", u))}
    mark = len(node.lines)
    node.start()
    answer = h.link(node).ask("/node/offer", [])
    c.check("9.3", "a restart ends the hold, as at an LXMF node: a peer that was asked for one post and handed over another, and "
                   "was refused [false, \"throttled\"] a moment before the node was stopped, is answered when the node is up again",
            same(asked, [True, [post_id(X, asked_for[0])]]) and told == "complete" and same(refused, THROTTLED)
            and how.endswith("terminated (0)") and same(answer, NOTHING_WANTED), [asked, told, refused, how, answer])
    again = wait_offered(u, 1, len(u.requests()), FAILED_WAIT + NETWORK_BOUND)
    idle = all(peer.quiet(count, 0) for peer, count in requests.items())
    c.check("9.1", "what is still to offer each peer is kept over a restart, and nothing else comes back (looked up in the node's "
                   "store while it is stopped): nothing for the peers that were offered everything, also what they did not want, "
                   "and the last post for the peer that refuses the node. Started again, the node offers that peer that post, and "
                   "offers the other peers nothing: an item is not offered a second time after a restart",
            same(owed, {"s": [], "the listed peer": [], "t": [], "u": [(post_id(X, kept_back[0]),)]})
            and same(again[:1], [[X, post_id(X, kept_back[0]), 5, False]]) and idle, [owed, harness.brief(again), idle])
    # The peer takes the offer now, so that nothing is still to offer anyone the rig answers for.
    # A node that is started again holds no paths, and asks the network for the path of each peer
    # it has something to offer. The rig's Reticulum answers such a question with an announce of
    # its own, which the rig cannot pace (Rig.pace): with it, the announces of the two new peers
    # below would come as more than 3 a second, and the node's Reticulum would hold them back.
    u.wants = NOTHING_WANTED
    mark = len(node.lines)
    # The rig's Reticulum has just announced this address by itself, in answer to the node's
    # question, and Reticulum takes a further announce as new only in a later second.
    time.sleep(1.1)
    u.announce()
    node.wait_log(f"A round with peer {pretty(u.address)} worked: ", NETWORK_BOUND, mark)

    # ---- 9.1: the doubling up to an hour, with the rig's clock
    waits = []
    while waits[-2:] != [3600.0, 3600.0] and len(waits) < 14:
        node.stop()
        waits.append(node.rows("SELECT wait FROM peers WHERE address = ?", (ghost,))[0][0])
        node.age(waits[-1], only="peers")       # the wait is over
        mark = len(node.lines)
        node.start()
        node.wait_log(f"A round with peer {pretty(ghost)} failed: no path to it is known", NETWORK_BOUND, mark)
    c.check("9.1", "the doubling goes up to an hour and stays there. A listed address that nothing answers for: until the node knows "
                   "whose it is, it asks the network for its path and does nothing else with it, and each such question counts as "
                   "a round that failed. The node is stopped, its peers are made as much older as the wait is long, and it is "
                   f"started again, until the wait has been an hour twice: {', '.join(f'{wait:g}' for wait in waits)} seconds",
            waits[0] >= 20.0 and all(after == min(before * 2, 3600.0) for before, after in zip(waits, waits[1:]))
            and waits[-2:] == [3600.0, 3600.0], waits)

    # ---- 9.1: forgetting a peer
    def later(days):
        """Make the stopped node's peers `days` older, start it, and wait until it has looked at its
        peers once. Returns its line count before the start."""
        node.age(days * DAY, only="peers")
        mark = len(node.lines)
        node.start()
        node.wait_log(f"A round with peer {pretty(ghost)} failed: no path to it is known", NETWORK_BOUND, mark)
        return mark

    def known():
        return [address in [row[0] for row in node.rows("SELECT address FROM peers")] for address in (early.address, late.address)]

    def owed_to(peer):
        return node.rows("SELECT COUNT(*) FROM to_offer WHERE peer = ?", (peer.address,))[0][0]
    early, late = ScriptedNode(rig, "a peer heard early"), ScriptedNode(rig, "a peer whose round worked later")
    early.wants = late.wants = REFUSES      # no round with either works for now: its announce is the last the node has of it
    # Nor does a round with any other peer that is known by its announce: each refuses the node
    # from here on, so the last the node has of it is behind it.
    for peer in [s, u, t, never, drops, waker, h] + [peer for peer, _, _ in held_off]:
        peer.wants = REFUSES
    mark = len(node.lines)
    for peer in (early, late):
        peer.announce()
        node.wait_log(f"Node {pretty(peer.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    sd, _ = dev.hello(node)
    make(sd, X, post_of(X, "a post that is still to offer two peers for days", 5))
    sd.close()
    for peer in (early, late):
        node.wait_rounds(peer.address, 1, mark)
    late.wants = late.all_of
    node.stop()
    mark = later(10)
    # Started again, the node holds no paths, and asks the network for the path of each peer it
    # has something to offer. The check sends this peer's answer itself as well: its announce,
    # marked as one that answers a path request. It ends the wait and does not count as hearing
    # the peer. (The rig's Reticulum drops some of several path requests that come at once, on
    # an interface under two hours old: stock RNS 1.5.2, its ingress limit. REPORT.md.)
    late.announce(path_response=True)
    node.wait_log(f"A round with peer {pretty(late.address)} worked: ", NETWORK_BOUND, mark)    # 10 days after its announce
    node.stop()
    mark = later(3.8)
    quiet = not node.log_lines("is forgotten", mark)
    node.stop()
    owed = [owed_to(early), owed_to(late)]
    c.check("9.1", "a peer that is not listed is kept while it was heard less than 14 days ago: 13.8 days after its announce the "
                   "node, started again, still has it, with the post that is still to offer it (looked up in the stopped node's "
                   "store)", quiet and known() == [True, True] and owed == [1, 0], [known(), owed])
    # The node is started a little before that peer's 14 days end, and the peer is held off in
    # them: the one moment in which a caller is held off and is no peer any more.
    short = 30.0
    now = time.time()
    node.age(node.rows("SELECT heard FROM peers WHERE address = ?", (early.address,))[0][0] + 14 * DAY - now - short, only="peers")
    mark = len(node.lines)
    node.start()
    caller = early.link(node)
    wanted_now = post_of(X, "a post the node asks a peer for in that peer's last seconds as a peer", 4)
    before = [caller.ask("/node/offer", [[X, post_id(X, wanted_now[0]), 4, False]]),
              caller.hand(record(X, wanted_now[1], wanted_now[0])[:-3])]        # it ends in the middle of the item
    caller.wait_closed()
    caller = early.link(node)
    before.append(caller.ask("/node/offer", []))
    left = now + short - time.time()
    time.sleep(max(left, 0.0) + 1.0)
    after = caller.ask("/node/offer", [])
    caller.close()
    gone = logs(node, f"Peer {pretty(early.address)} is forgotten: not heard for 14 days", mark)
    node.stop()
    c.check("9.1", "and it is forgotten when it has not been heard for 14 days. The node is started 30 seconds before that peer's 14 "
                   "days end, and says so when they have ended; what was still to offer the peer is forgotten with it. The other "
                   "peer announced itself at the same time, and a round with it worked 10 days later: it is kept, so the 14 days "
                   "count from the last announce or the last round that worked",
            gone and known() == [False, True] and owed_to(early) == 0, [gone, known(), owed_to(early)])
    c.check("9.2", "the order of two refusals: a caller is asked whether it is a peer before whether it is held off. In its last 30 "
                   "seconds as a peer that node is asked for a post and hands over data that ends in the middle of it: the node "
                   "closes the link, and its next offer is refused [false, \"throttled\"]. When its 14 days have ended, with over "
                   "two minutes of the hold left, its offer is refused [false, \"not_a_peer\"]",
            left > 0 and same(before, [[True, [post_id(X, wanted_now[0])]], "complete", THROTTLED]) and same(after, [False, "not_a_peer"]),
            [round(left, 1), before, after])
    mark = later(10.1)
    gone = logs(node, f"Peer {pretty(late.address)} is forgotten: not heard for 14 days", mark)
    node.stop()
    c.check("9.1", "that one is forgotten 14.1 days after its last round that worked, and every other peer that was known by its "
                   "announce alone has gone the same way. A listed peer is never forgotten: after 24 days the node has the two "
                   "addresses its settings list and no other, the one it has never heard among them",
            gone and sorted(row[0] for row in node.rows("SELECT address FROM peers")) == sorted([listed.address, ghost]),
            [gone, node.rows("SELECT hex(address), heard FROM peers")])
    stored, remembered = ([row[0] for row in node.rows(f"SELECT id FROM {table}")] for table in ("items", "remembered"))
    c.check("9.3", "(looked up in the stopped node's store) nothing that did not pass is stored, under any id: not the post under "
                   "either channel's id, not the Distro Sync message as the plain message either, and neither of the two items "
                   f"that were left out. The posts handed over beside them, {len(present)} in all, are. And the node remembers the "
                   "ids of what it has stored and no other: none of an item that did not pass",
            not [id for id in absent if id in stored] and all(id in stored for id in present) and sorted(remembered) == sorted(stored),
            [len(absent), len(present), len(stored), len(remembered)])

    # ---- 9.2 and 10: the ids a node remembers
    def again(seconds, tables):
        """Make what the stopped node keeps in `tables` older, start it, and open the device's link
        and the listed peer's anew."""
        for table in tables:
            node.age(seconds, only=table)
        node.start()
        return dev.hello(node)[0], listed.link(node)
    its_ids = wanted + [entries[2][1]]
    sd, caller = again(0, ())
    held = caller.ask("/node/offer", entries)
    for session in (sd, caller):
        session.close()
    node.stop()
    sd, caller = again(30 * DAY + 60, ("items", "remembered"))
    gone = caller.ask("/node/offer", entries)
    unpushed = sd.quiet(0, 1.0)
    for session in (sd, caller):
        session.close()
    node.stop()
    kept = [node.rows("SELECT COUNT(*) FROM items"), node.rows("SELECT COUNT(*) FROM to_offer"),
            node.rows("SELECT COUNT(*) FROM remembered WHERE id IN (" + ", ".join("?" * len(its_ids)) + ")", its_ids)]
    c.check("9.2", "an item a node has let go of after its 30 days is wanted from no peer: the node remembers its id (section 10). "
                   "The listed peer offers the 15 entries of before, six of which the node took in then: none is wanted. What the "
                   "node stores is made 30 days old, and the node is started again. It holds no item now; offered the same 15, it "
                   "wants none, and no device is handed anything. (Looked up in its store while it is stopped: no item, the six "
                   "ids remembered, and nothing still to offer any peer: an item the node drops is to offer to no one)",
            same(held, NOTHING_WANTED) and same(gone, NOTHING_WANTED) and unpushed and kept == [[(0,)], [(0,)], [(6,)]], [held, gone, kept])
    sd, caller = again(150 * DAY, ("remembered",))
    answers = [caller.ask("/node/offer", entries)]
    forgotten = [entries[at][1] for at in (0, 2, 3, 4, 6, 8, 10, 14)]
    answers.append(caller.hand(b"".join(stock[id] for id in forgotten if id in stock)) if same(answers[0], [True, forgotten]) else None)
    pushed = sd.wait_pushes(6) if answers[1] == "complete" else []
    c.check("10", "an id is forgotten 180 days after its item arrived, and the item is taken again then. The ids the node remembers "
                  "are made 180 days old, and it is started again: offered the 15, it wants eight, in the order offered: the six "
                  "it took from this peer before, and the two it held then, which a device had handed it. Handed the six the "
                  "peer has, it takes them in and pushes them",
            answers[1] == "complete" and len(pushed) == 6 and sd.quiet(6), [harness.brief(answers), len(pushed)])
    for session in (sd, caller):
        session.close()
    the_end(node, c)


# ==============================================================================
# costs: three nodes in a triangle that ask different costs (sections 9.1 to 9.3)
# ==============================================================================

COSTS = """
[node]
name = {name}
{node}
[policy.default]
stamp_cost = {cost}
stamp_flexibility = {flexibility}
{vip}
[propagation]
propagation_stamp_cost_target = 13
propagation_stamp_cost_flexibility = {lxmf}
autopeer = no
{more}
"""


def vip_tier(cost, flexibility, device):
    """The settings of a VIP tier with one VIP device."""
    return f"\n[policy.vip]\nstamp_cost = {cost}\nstamp_flexibility = {flexibility}\n\n[vip]\nsubscribers = {device.address.hex()}\n"


def offers_from(node, peer, mark=0):
    """What the node's log says its peer offered it, from its line `mark` on: [offers, items offered,
    wanted]. A node says so of every /node/offer it answers, at Reticulum's log level 6."""
    sums = [0, 0, 0]
    for line in node.log_lines(f"Peer {pretty(peer)} offers ", mark):
        offered, wanted = re.search(r"offers (\d+) item\(s\): (\d+) wanted", line).groups()
        sums = [sums[0] + 1, sums[1] + int(offered), sums[2] + int(wanted)]
    return sums


def taken_from(node, peer, mark=0):
    """How many items the node's log says it took in of what its peer handed it, from its line `mark`
    on. A node says so of every hand-over it has taken in, at Reticulum's log level 6."""
    return sum(int(re.search(r"(\d+) taken in", line).group(1)) for line in node.log_lines(f"Peer {pretty(peer)} handed over ", mark))


def at_rest(nodes, still=2.0, bound=30.0):
    """Wait until none of the nodes has begun or ended a round for `still` seconds. Returns each
    node's line count then."""
    ends = time.time() + bound
    while time.time() < ends:
        last = max([at for node in nodes for at in node.when("A round with ")] or [0])
        if time.time() - last >= still:
            break
        time.sleep(0.1)
    return {node: len(node.lines) for node in nodes}


def none_begins(pairs, marks, within):
    """True when none of the nodes begins a round with its peer within `within` seconds, each from
    its line in `marks` on. Returns also the lines of the rounds that did begin."""
    ends = time.time() + within
    begun = [line for asks, asked in pairs if not no_round(asks, asked.hash, marks[asks], max(0.0, ends - time.time()))
             for line in asks.log_lines(f"A round with peer {pretty(asked.hash)} begins", marks[asks])]
    return not begun, tails(begun)


def costs_run(rig, c, cleanup):
    """Three nodes of this standard in a triangle, each a listed peer of the other two, that ask
    different costs:

                 of a post              of a VIP's post        LXMF, of a Distro message
        dear     16, less 3: 13         8, less 2: 6           13, less 5: 8
        mid       8, less 0:  8         0                      13, less 10: 3
        free      0                     -                      13, less 13: 0
    """
    C = channel("costs/c")
    club = Distro(rig, "costs/club")
    vip_dear, vip_mid = Device("a VIP at dear"), Device("a VIP at mid")
    # Each node is given its identity before its first start, so that the other two can list it.
    # Log level 6: a node says when a round begins, and what a peer offers and hands it.
    dear = Node(rig, "costs-dear", listens=0, loglevel=6).make_identity()
    mid = Node(rig, "costs-mid", listens=1, joins=[dear], loglevel=6).make_identity()
    free = Node(rig, "costs-free", joins=[dear, mid], loglevel=6).make_identity()
    dear.write_settings(COSTS.format(name="dear", node="", cost=16, flexibility=3, vip=vip_tier(8, 2, vip_dear), lxmf=5,
                                     more=listing(mid.hash, free.hash)))
    mid.write_settings(COSTS.format(name="mid", node="", cost=8, flexibility=0, vip=vip_tier(0, 0, vip_mid), lxmf=10,
                                    more=listing(dear.hash, free.hash)))
    free.write_settings(COSTS.format(name="free", node="", cost=0, flexibility=0, vip="", lxmf=13, more=listing(dear.hash, mid.hash)))
    nodes = (dear, mid, free)
    pairs = [(asks, asked) for asks in nodes for asked in nodes if asks is not asked]
    for node in nodes:
        cleanup(node.stop)
        node.start()
    known = {f"{asks.name} of {asked.name}": logs(asks, f"Listed peer {pretty(asked.hash)} is a node of this standard")
             for asks, asked in pairs}
    idle, begun = none_begins(pairs, {node: 0 for node in nodes}, 2.0)
    c.check("9.1", "three nodes that list each other, started one after another, learn of each other with no announce asked of "
                   "anyone: a node whose listed peer is not up yet asks the network for its path and waits; the peer's announce at "
                   "its start, or its answer to that question, tells the node whose address it is. Each of the six knows the "
                   "other for a node of this standard, and with nothing to offer none of them opens a link to another",
            all(known.values()) and idle, [known, begun])

    at_dear, at_mid, at_free = Device("a device at dear"), Device("a device at mid"), Device("a device at free")
    sx, sy, sz = (register(device, node, club, stay=True) for device, node in ((at_dear, dear), (at_mid, mid), (at_free, free)))
    for session in (sx, sy, sz):
        session.ask("/channel/subscribe", [C, False])
    svx, svy = vip_dear.hello(dear)[0], vip_mid.hello(mid)[0]

    # ---- what is made where, and what each is worth
    p10, p13 = b"a post worth 10, made at mid", b"a post worth 13, made at mid"
    p7, p0, pz = b"a VIP's post worth 7, made at dear", b"a VIP's post with no stamp, made at mid", b"a post with no stamp, made at free"
    m4 = at_mid.message_to(club.identity, "a message for the Distro worth 4, made at mid")
    m8 = at_mid.message_to(club.identity, "a message for the Distro worth 8, made at mid")
    s4 = at_mid.message_to(club.identity, "a Distro Sync message worth 4, made at mid")
    stamps = {"p10": stamp(C, p10, exactly=10), "p13": stamp(C, p13, exactly=13), "p7": stamp(C, p7, exactly=7),
              "m4": pn_stamp(m4, exactly=4), "m8": pn_stamp(m8, exactly=8), "s4": pn_stamp(MARK + s4, exactly=4)}
    made = [sy.ask("/channel/publish", [C, p10, stamps["p10"]]), sy.ask("/channel/publish", [C, p13, stamps["p13"]]),
            svy.ask("/channel/publish", [C, p0, None]), sy.ask("/propagation/upload", upload(m4, stamps["m4"])),
            sy.ask("/propagation/upload", upload(m8, stamps["m8"])), sy.ask("/distro/sync", synced(s4, stamps["s4"])),
            svx.ask("/channel/publish", [C, p7, stamps["p7"]]), sz.ask("/channel/publish", [C, pz, None])]
    if not all_are(made, [True]):
        raise TestFailure(f"the items were not taken where they were made: {made}")

    def post(body):
        return ["/channel/delivery", [C, body]]

    def message(body):
        return ["/lxmf/delivery", body]
    want = {"dear": sorted([post(p7), post(p13), message(m8)]),
            "mid": sorted([post(p10), post(p13), post(p0), message(m4), message(m8)]),
            "free": sorted([post(pz), post(p10), post(p13), post(p0), post(p7), message(m4), message(m8), message(s4)])}
    got = {"free": sorted(sz.wait_pushes(8)), "dear": sorted(sx.wait_pushes(3)), "mid": sorted(sy.wait_pushes(5))}
    c.check("9.3", "a post stamped for a node that asks less stops at the nodes that ask more: one worth 10, made at a node that asks 8, "
                   "is not taken by the node that asks 16 less 3, and one worth 13 is. A VIP's post stops too: one worth 7, made at "
                   "its VIP's own cost of 8 less 2 at one node, is not taken by the node that asks 8 of every post another node "
                   "hands it; and a VIP's post with no stamp, made where the VIP is asked none, is taken by neither",
            same(got["dear"], want["dear"]) and same(got["mid"], want["mid"]), {name: len(got[name]) for name in got})
    c.equal("9.3", "a node that asks no cost takes any post: the one worth 10, the VIP's worth 7, the VIP's with no stamp. Its device "
                   "has every post made at the three nodes, once", [push for push in got["free"] if push[0] == "/channel/delivery"],
            [push for push in want["free"] if push[0] == "/channel/delivery"])
    c.check("9.3", "LXMF's costs decide for Distro messages in the same way: a message worth 4, taken where LXMF asks 13 less 10, is "
                   "not taken by the node whose LXMF asks 13 less 5, and one worth 8 is. A Distro Sync message worth 4 (its stamp "
                   "over the mark and the message) goes the same way. The node whose LXMF asks 13 less 13 takes all three",
            [push for push in got["dear"] if push[0] == "/lxmf/delivery"] == [message(m8)]
            and same([push for push in got["free"] if push[0] == "/lxmf/delivery"], sorted([message(m4), message(m8), message(s4)])),
            [len(got["dear"]), len(got["free"])])

    # ---- 9.1: who was offered what, and nothing more moves
    marks = at_rest(nodes)
    took = {node.name: sum(taken_from(node, peer.hash) for peer in nodes if peer is not node) for node in nodes}
    sent = {f"{asks.name[6:]} to {asked.name[6:]}": gave_in_all(asks, asked.hash)[1:] for asks, asked in pairs}
    # In a triangle two peers may offer a node the same item in the same moment. The node then asks
    # both for it, having it from neither yet, and stores it from whichever hands it over first.
    # So what a node took in is exact, and what it asked each peer for is not: the sums are.
    wants = {"dear": sent["mid to dear"][1] + sent["free to dear"][1], "free": sent["mid to free"][1] + sent["dear to free"][1]}
    c.check("9.2", "what a node wants: only a worth of its own cost less its flexibility, or more. By the nodes' own logs: mid, "
                   "which asks 8 of a post another node hands it, wanted nothing of what the other two offered it. dear, which "
                   "asks most, took in 2 items, the post worth 13 and the message worth 8, and asked for nothing else of mid's "
                   "six, from mid or from free. free, which asks none, took in 7: mid's six and the VIP's post. Each node was "
                   "handed what it asked for, and mid offered neither of the other two more than its six items. (An item that "
                   "two peers offer a node in the same moment is asked for from both and stored from whichever hands it over "
                   f"first: dear asked for {wants['dear']} entries in all for its 2 items, free for {wants['free']} for its 7.)",
            took == {"costs-dear": 2, "costs-mid": 0, "costs-free": 7}
            and all(wanted == handed for _, wanted, handed in sent.values())
            and sent["dear to mid"][1] == 0 and sent["free to mid"][1] == 0
            and 2 <= wants["dear"] <= 4 and sent["mid to dear"][1] <= 2 and sent["free to dear"][1] <= 2
            and 7 <= wants["free"] <= 9 and sent["mid to free"][1] <= 6 and 1 <= sent["dear to free"][1] <= 3
            and 4 <= sent["mid to dear"][0] <= 6 and 4 <= sent["mid to free"][0] <= 6, [took, sent])
    crossed = sent["dear to free"][0] - 1 + sent["free to dear"][0] - 5
    # dear and free are each handed two of mid's items by mid and offered them by the other in the
    # same moment, and each stores an item from whichever hand-over arrives first. One taken from
    # the other node first is still to offer to mid until mid's own hand-over of it arrives
    # (section 9.1, and so at an LXMF node): only that may come back to mid in an offer.
    first = {"dear": taken_from(dear, free.hash), "free": taken_from(free, dear.hash) - 1}
    back = {"dear": sent["dear to mid"][0] - 1, "free": sent["free to mid"][0] - 2}
    c.check("9.1", "three nodes in a triangle: each device has each item once (above), and no node offers a peer what that peer "
                   "has handed it. mid offered its six items to the other two. It was offered the VIP's post by dear and, by "
                   "free, free's own post and that VIP's post, and wanted none of them. Of its own six, "
                   f"{back['dear'] + back['free']} came back to it in an offer: that happens only to an item which dear or free "
                   "took from the other a moment before mid's own hand-over of it arrived, and which is still to offer to mid "
                   "until then. free offered dear its own post and the four of mid's items dear does not take; dear offered free "
                   "its VIP's post. The two of mid's items that both dear and free take were offered between those two "
                   f"{crossed} time(s) for the 2 of them: an item the other node has offered first is not offered to it, and "
                   "where the two offers cross on the way each node offers it once",
            sent["dear to mid"][1:] == [0, 0] and sent["free to mid"][1:] == [0, 0] and 2 <= crossed <= 4
            and all(0 <= back[name] <= first[name] for name in back)
            and offers_from(mid, dear.hash)[1:] == [sent["dear to mid"][0], 0]
            and offers_from(mid, free.hash)[1:] == [sent["free to mid"][0], 0], [sent, crossed, first, back])
    idle, begun = none_begins(pairs, marks, IDLE)
    c.check("9.1", "then nothing moves any more: in 12 seconds none of the three begins a round with another, though the two that ask "
                   "a cost hold fewer items than the third. An item is offered to a peer once",
            idle and sx.quiet(3, 0) and sy.quiet(5, 0) and sz.quiet(8, 0), begun)

    # ---- 9.3: an item with no stamp, handed over by a peer
    peer = ScriptedNode(rig, "a scripted peer of all three")
    bare = at_free.message_to(club.identity, "a Distro message with no stamp")
    plain = b"a post with no stamp, handed over by a peer"
    marks = {node: len(node.lines) for node in nodes}
    peer.announce()
    for node in nodes:
        node.wait_log(f"Node {pretty(peer.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, marks[node])
    answers = {node.name: peer.give(peer.link(node), [(club.address, None, bare, True), (C, None, plain, False)]) for node in nodes}
    pushed = sorted(sz.wait_pushes(10)[8:])
    passed_on = [wait_gave(free, other.hash, marks[free], 2)[1:] for other in (dear, mid)]
    c.check("9.3", "an item with no stamp passes only where the cost is 0. A peer offers all three nodes a Distro message and a post, "
                   "each with value 0, and hands them over with stamp length 0 where they are asked for. The node that asks no cost "
                   "of a post, and whose LXMF asks 13 less 13, wants both, takes them in and pushes them. The other two want "
                   "neither: not from that peer, and not from the third node, which offers them the two in its turn",
            same(answers, {"costs-dear": [NOTHING_WANTED, None], "costs-mid": [NOTHING_WANTED, None],
                           "costs-free": [[True, [message_id(bare), post_id(C, plain)]], "complete"]})
            and same(pushed, sorted([message(bare), post(plain)])) and sx.quiet(3, 0) and sy.quiet(5, 0)
            and passed_on == [[2, 0, 0]] * 2, [answers, pushed, passed_on])
    for session in (sx, sy, sz, svx, svy):
        session.close()
    for node in nodes:
        the_end(node, c)
    ids = {"p10": post_id(C, p10), "p13": post_id(C, p13), "p7": post_id(C, p7), "p0": post_id(C, p0), "pz": post_id(C, pz),
           "m4": message_id(m4), "m8": message_id(m8), "s4": message_id(s4, marked=True),
           "bare": message_id(bare), "plain": post_id(C, plain)}
    names = {id: name for name, id in ids.items()}
    c.equal("9.2", "(looked up in the stopped nodes' stores) each node keeps, with every item, what the item's stamp is worth as the "
                   "node worked it out itself when the item arrived; that is the value its /node/offer tells",
            [sorted((names.get(id, id.hex()), worth) for id, worth in node.rows("SELECT id, worth FROM items")) for node in nodes],
            [sorted([("p7", 7), ("p13", 13), ("m8", 8)]),
             sorted([("p10", 10), ("p13", 13), ("p0", 0), ("m4", 4), ("m8", 8), ("s4", 4)]),
             sorted([("pz", 0), ("p10", 10), ("p13", 13), ("p0", 0), ("p7", 7), ("m4", 4), ("m8", 8), ("s4", 4), ("bare", 0), ("plain", 0)])])
    c.equal("9.1", "and nothing is still to offer any peer, at any of the three: what a peer did not want is crossed off like what "
                   "it took", [node.rows("SELECT COUNT(*) FROM to_offer") for node in nodes], [[(0,)]] * 3)


# ==============================================================================
# allowance: the two limits of node peer sync, set small, and a node that takes
# only its listed peers (sections 9.1, 9.2 and 10)
# ==============================================================================

ONE_HAND_OVER, ONE_HOUR = 2000, 7100    # the two limits of this run's node, in bytes
ALLOWANCE = f"\n[storage]\nchannel_transfer_limit_mb = {ONE_HAND_OVER / 1e6:g}\nchannel_sync_limit_mb = {ONE_HOUR / 1e6:g}\n"
SHORT_HOUR = 15.0                       # how long the run's last part makes the node's hour, in seconds


def allowance_run(rig, c, cleanup):
    """A node whose hand-overs carry 2000 bytes each and 7100 bytes an hour, and that takes only its
    listed peers: a node of this standard beside it, and a scripted one. The other node listens,
    and this one joins it, so that this one's announce at a restart reaches the other."""
    A, B = channel("allowance/a"), channel("allowance/b")
    listed, unlisted = ScriptedNode(rig, "a listed scripted peer"), ScriptedNode(rig, "a node that is not listed")
    unlisted.wants = NOTHING_WANTED
    # Log level 6: a node says when a round begins.
    beside = Node(rig, "allowance-beside", listens=0, loglevel=6).make_identity()
    small = Node(rig, "allowance", joins=[beside], loglevel=6).make_identity()
    beside.write_settings(SYNC.format(name="beside", node="", more=listing(small.hash)))
    small.write_settings(SYNC.format(name="allowance", node="", more=ALLOWANCE + listing(beside.hash, listed.address, only=True)))
    for node in (beside, small):
        cleanup(node.stop)
        node.start()
    rig.pace()      # the node asks for the path to its listed scripted peer, and the rig's Reticulum answers with an announce
    for asks, asked in ((beside, small.hash), (small, beside.hash), (small, listed.address)):
        asks.wait_log(f"Listed peer {pretty(asked)} is a node of this standard", NETWORK_BOUND)

    # ---- 9.1 and 10: only the listed ones are peers
    said = small.log_lines("Node peer sync:")
    unlisted.announce()
    taken = logs(beside, f"Node {pretty(unlisted.address)} announced itself (version 3): it is a peer now")
    answers = [unlisted.link(small).ask("/node/offer", []), listed.link(small).ask("/node/offer", [])]
    c.check("9.1", "a node whose settings say from_static_only takes only the listed nodes for its peers. A node that is not listed "
                   "announces itself with version 3: the node beside this one, which heard the same announce, takes it for a peer; "
                   "this one does not, and refuses its request [false, \"not_a_peer\"]. Its listed peers it answers, one of them a "
                   "node that has never announced itself",
            taken and not small.log_lines("is a peer now") and same(answers, [REFUSES, NOTHING_WANTED]),
            [taken, answers, small.log_lines("is a peer now")])
    c.check("10", f"the node says at its start what its settings give it: 2 peers listed, and only they are peers; one hand-over "
                  f"carries {ONE_HAND_OVER} bytes, and all hand-overs of an hour {ONE_HOUR}",
            len(said) == 1 and "2 peer(s) listed, and only they are peers. One hand-over carries up to 0.002 MB, all hand-overs of "
                               "an hour 0.0071 MB" in said[0], tails(said))

    dev, reader = Device("a device at the node"), Device("a device at the node beside it")
    sd = subscribe(dev, small, A, B, stay=True)
    sr = subscribe(reader, beside, A, stay=True)
    used = 0            # the bytes this hour's hand-overs have carried, as the check counts them

    def post_of(hash, text, size):
        body = (text + " " * size)[:size].encode()
        return body, stamp(hash, body, at_least=4)

    def laid_out(hash, post):
        return record(hash, post[1], post[0])

    def entry_of(hash, post):
        return [hash, post_id(hash, post[0]), stamp_value(hash, post[0], post[1]), False]

    def publish_all(session, hash, posts):
        answers = [session.ask("/channel/publish", [hash, body, its_stamp]) for body, its_stamp in posts]
        if not all_are(answers, [True]):
            raise TestFailure(f"the posts were not taken: {answers}")

    entered, release = threading.Event(), threading.Event()

    def held_back(data):
        entered.set()
        release.wait(NETWORK_BOUND)
        return listed.all_of(data)

    def while_held(first, more):
        """Make the post `first`, and the posts `more` while the scripted peer holds back its answer
        to the offer of the first. Returns the line of the node's round with that peer, and what
        the peer was asked and handed in it."""
        entered.clear()
        release.clear()
        listed.wants = held_back
        since, mark = len(listed.requests()), len(small.lines)
        publish_all(sd, B, [first])
        if not entered.wait(NETWORK_BOUND):
            raise TestFailure("the node did not offer the post to its listed peer within 5 s")
        publish_all(sd, B, more)
        listed.wants = listed.all_of
        release.set()
        return small.wait_rounds(listed.address, 1, mark)[0], listed.requests()[since:]

    # ---- 9.2: an offer stops at one hand-over's limit, and the round goes on
    b = [post_of(B, f"post {number} of channel b", 800) for number in range(1, 5)]
    each = len(laid_out(B, b[0]))
    links = len(listed.links)
    line, asked = while_held(b[0], b[1:])
    used += 4 * each
    c.check("9.2", f"an offer holds no more than one hand-over may carry, and the round goes on in its next turn. Four posts of 800 "
                   f"bytes, {each} bytes each as a hand-over lays them out, at a node whose hand-overs carry {ONE_HAND_OVER}. The "
                   "peer holds its answer to the first offer back while the other three are made. When it has been handed the "
                   "first, the node's next offer on that link holds two of them, which go in one Resource, and the one after it "
                   "the fourth. 3 offers with 4 items, on one link, each made with the node's identity",
            gave(line) == [3, 4, 4, 4] and len(listed.links) == links + 1
            and same([entry[1:3] for entry in asked],
                     [["/node/offer", [entry_of(B, b[0])]], [HAND_OVER, laid_out(B, b[0])],
                      ["/node/offer", [entry_of(B, b[1]), entry_of(B, b[2])]], [HAND_OVER, laid_out(B, b[1]) + laid_out(B, b[2])],
                      ["/node/offer", [entry_of(B, b[3])]], [HAND_OVER, laid_out(B, b[3])]])
            and all(entry[3] == small.hash for entry in asked), tails([line]) + [[entry[1], len(entry[2])] for entry in asked])

    # ---- 9.2: an item that does not fit an offer, the ones after it, and one that would never go
    opener, tiny = post_of(B, "a small post of channel b", 300), post_of(B, "another small post of channel b", 300)
    b5, b6 = post_of(B, "the fifth post of channel b", 1200), post_of(B, "the sixth post of channel b", 1200)
    huge = post_of(B, "a post larger than one hand-over", 2500)
    mark = len(small.lines)
    line, asked = while_held(opener, [b5, b6, tiny, huge])
    used += sum(len(laid_out(B, post)) for post in (opener, b5, tiny, b6))
    never = small.wait_lines("are not offered to peer", 2, mark)
    c.check("9.2", f"an item that does not fit is passed over for this offer, and the ones after it are still looked at. Posts of "
                   f"{len(laid_out(B, b5))}, {len(laid_out(B, b6))}, {len(laid_out(B, tiny))} and {len(laid_out(B, huge))} bytes "
                   "wait for the peer together: the offer holds the first and the third, the second would take the hand-over past "
                   "its limit and comes in the next offer. The fourth is larger than one hand-over may carry: it is offered to "
                   "neither peer, now or later, and the node says so of each",
            gave(line) == [3, 4, 4, 4]
            and same([entry[2] for entry in asked if entry[1] == "/node/offer"],
                     [[entry_of(B, opener)], [entry_of(B, b5), entry_of(B, tiny)], [entry_of(B, b6)]])
            and len(never) == 2 and all(f"1 item(s) are not offered to peer" in said and
                                        f"each is larger than the {ONE_HAND_OVER} bytes one hand-over may carry" in said for said in never),
            tails([line] + never) + [[entry[1], len(entry[2])] for entry in asked])

    # ---- 9.2 and 11: the hour's limit, for all nodes together
    old_node = ScriptedNode(rig, "a caller at the old address", old=True)
    old_caller = old_node.link(small)
    tiny_id = post_id(B, tiny[0])
    before = ONE_HOUR - used
    answer = old_caller.ask("/rfed/get", [list(tiny_id)])
    old_size = len(old_record(B, tiny_id, tiny[0]))
    used += old_size
    left = ONE_HOUR - used
    listed.wants = NOTHING_WANTED       # from here on the scripted peer takes nothing, and so draws nothing on the hour
    a1 = post_of(A, "a post of channel a that the hour has no room for", 300)
    mark, requests = len(small.lines), len(listed.requests())
    publish_all(sd, A, [a1])
    waits = small.wait_lines("is offered nothing for now: 1 item(s) are still to offer it", 2, mark)
    idle = no_round(small, beside.hash, mark, 2.0) and no_round(small, listed.address, mark, 0) and listed.quiet(requests, 0)
    c.check("9.2", f"the limit of an hour is one for all nodes together, the callers at the old address among them (section 11). A "
                   f"caller there is handed an item of {old_size} bytes as /rfed/get lays it out. With it this hour's hand-overs "
                   f"have carried {used} of their {ONE_HOUR} bytes, and {left} are left. A post of {len(laid_out(A, a1))} bytes is "
                   f"made: it fits one hand-over, and would have fitted the hour without that caller ({before} were left). While "
                   "the limits allow none of what is still to offer a peer, the node runs no round with it: it opens no link to "
                   "either peer, and says of each that 1 item is still to offer and goes once the hour is over",
            is_integers(answer) and same(old_records(bytes(answer)), [[B, tiny_id, tiny[0]]])
            and left < len(laid_out(A, a1)) <= before and idle and sr.quiet(0, 0) and len(waits) == 2
            and all(f"this hour's {ONE_HOUR} bytes have {left} left. They go once the hour is over" in said for said in waits),
            [harness.brief(answer), used, left, idle, tails(waits)])
    little = post_of(A, "a little post", 20)
    mark, requests = len(small.lines), len(listed.requests())
    publish_all(sd, A, [little])
    pushed = sr.wait_pushes(1)
    line = small.wait_rounds(beside.hash, 1, mark)[0]
    offered = wait_offered(listed, 1, requests)
    waits = small.wait_lines("is offered nothing for now: 1 item(s) are still to offer it", 2, mark)
    used += len(laid_out(A, little))
    left = ONE_HOUR - used
    c.check("9.2", f"an item that fits what the hour has left still goes, and the older one waits on. A post of "
                   f"{len(laid_out(A, little))} bytes is made: each peer is offered it alone, in a round that begins at once, and "
                   "the post that does not fit is passed over. The node beside this one takes it, and its device has it. Then "
                   f"each peer waits for the hour again, with 1 item still to offer and {left} bytes left",
            same(pushed, [["/channel/delivery", [A, little[0]]]]) and gave(line) == [1, 1, 1, 1]
            and same(offered, [entry_of(A, little)]) and len(waits) == 2
            and [f"bytes have {left} left" in said for said in waits if pretty(beside.hash) in said] == [True] and sr.quiet(1, 0),
            [len(pushed), tails([line] + waits)])
    mark = len(small.lines)
    answer = old_caller.ask("/rfed/get", [list(tiny_id)])
    said = small.wait_lines("left out of the hand-over", 1, mark)
    c.check("11", f"and a caller at the old address is held to the same hour: asked for the item of {old_size} bytes again, with "
                  f"{left} bytes left, the node hands it nothing (the empty list), and says what it left out and why",
            same(answer, []) and len(said) == 1 and f"which may carry {left} bytes" in said[0], [harness.brief(answer), tails(said)])

    # ---- 9.2: a restart begins a new hour
    for session in (old_caller, sd):
        session.close()
    how = small.stop()
    kept = small.rows("SELECT hex(peer), COUNT(*) FROM to_offer GROUP BY peer")
    mark, requests = len(small.lines), len(listed.requests())
    small.start()
    pushed = sr.wait_pushes(2)[1:]
    worked_again = logs(small, f"A round with peer {pretty(beside.hash)} worked: 1 offer(s) with 1 item(s), 1 wanted, 1 handed over", mark)
    offered = wait_offered(listed, 1, requests)
    c.check("9.2", "how the hour is counted: it begins at the node's start, and is kept in memory, so a node that is started again "
                   "begins a new one. What the last hour did not allow was kept as still to offer (looked up in the stopped "
                   "node's store: 1 item for each of the two peers). After its restart the node offers that post to both, and "
                   "the device at the node beside it has it",
            how.endswith("terminated (0)") and sorted(count for _, count in kept) == [1, 1] and worked_again
            and same(pushed, [["/channel/delivery", [A, a1[0]]]]) and same(offered, [entry_of(A, a1)]), [how, kept, len(pushed)])

    # ---- 11: one answer at the old address carries no more than one hand-over may
    posts = {"b5": b5, "b6": b6, "tiny": tiny, "huge": huge}
    ids = {name: post_id(B, post[0]) for name, post in posts.items()}
    size = {name: len(old_record(B, ids[name], post[0])) for name, post in posts.items()}
    turns = [(("b5", "b6", "tiny"), ("b5", "tiny")), (("b6",), ("b6",)), (("huge",), ()), (("huge", "tiny"), ("tiny",))]
    old_caller = old_node.link(small)
    mark = len(small.lines)
    answers = [old_caller.ask("/rfed/get", [list(ids[name]) for name in asked]) for asked, _ in turns]
    said = small.wait_lines("left out of the hand-over", 3, mark)
    old_caller.close()
    c.check("11", "one answer at the old address carries no more than one hand-over may, and an item that does not fit is left out "
                  f"while the ones after it are still looked at. A caller there asks /rfed/get for posts of {size['b5']}, "
                  f"{size['b6']} and {size['tiny']} bytes as /rfed/get lays them out, at a node whose hand-overs carry "
                  f"{ONE_HAND_OVER}: it is handed the first and the third, and the second when it asks for it again. A post of "
                  f"{size['huge']} bytes, larger than one answer may carry, is never handed over: asked for alone, the answer is "
                  "the empty list; asked for with another, the other comes. The hour had room for each of them: the node says "
                  f"three times that 1 item is left out of an answer that may carry {ONE_HAND_OVER} bytes",
            all(is_integers(answer) and same(old_records(bytes(answer)), [[B, ids[name], posts[name][0]] for name in handed])
                for answer, (_, handed) in zip(answers, turns))
            and size["b5"] + size["b6"] > ONE_HAND_OVER >= size["b5"] + size["tiny"] and size["huge"] > ONE_HAND_OVER
            and len(said) == 3 and all("1 item(s) that were asked for are left out of the hand-over, which may carry "
                                       f"{ONE_HAND_OVER} bytes: one carries up to {ONE_HAND_OVER}" in line for line in said),
            [[harness.brief(answer) for answer in answers], size, tails(said)])

    # ---- 9.2: what the hour did not allow goes once that hour is over
    nine = [post_of(A, f"post {number} of the short hour", 800) for number in range(1, 10)]
    fit = ONE_HOUR // each
    small.stop()
    small.shortened = {"rfed.peers.HOUR": SHORT_HOUR}
    mark, requests = len(small.lines), len(listed.requests())
    small.start()
    sd = dev.hello(small)[0]
    publish_all(sd, A, nine)
    first = sr.wait_pushes(2 + fit)[2:]
    waits = small.wait_lines(f"Peer {pretty(beside.hash)} is offered nothing for now: 1 item(s) are still to offer it", 1, mark)
    told = float(re.search(r"in (\d+) s", waits[0]).group(1)) if waits else None
    at_wait = (small.when(f"Peer {pretty(beside.hash)} is offered nothing for now", mark) or [0])[0]
    last = sr.wait_pushes(3 + fit, bound=SHORT_HOUR + NETWORK_BOUND)[2 + fit:]
    began = small.when("Node peer sync:", mark)[0]
    rounds = [at for at in small.when(f"A round with peer {pretty(beside.hash)} begins", mark) if at > at_wait]
    after_wait, after_start = (rounds[0] - at_wait, rounds[0] - began) if rounds else (None, None)
    wait_offered(listed, 9, requests)       # so that the scripted peer has declined the last post before the node is stopped
    c.check("9.2", f"what the hour did not allow goes once that hour is over: the node waits for that moment and for nothing else. "
                   f"Here the node runs with its hour made {SHORT_HOUR:g} seconds long (the rig sets that one number as it starts "
                   f"the program; the program is the same). Nine posts of {each} bytes are made, of which the hour's {ONE_HOUR} "
                   f"bytes allow {fit}: the device at the node beside it has {fit}, and the node says the ninth goes once the hour "
                   f"is over, in {told:g} s. It begins no round with that peer until then. "
                   f"{'%.1f' % after_wait if after_wait is not None else '?'} s later, "
                   f"{'%.1f' % after_start if after_start is not None else '?'} s after its start, it offers the ninth and hands it "
                   "over, in one round",
            same(sorted(first), sorted(["/channel/delivery", [A, post[0]]] for post in nine[:fit]))
            and same(last, [["/channel/delivery", [A, nine[fit][0]]]]) and told is not None and len(rounds) == 1
            and abs(after_wait - told) <= 1.5 and SHORT_HOUR - 0.5 <= after_start <= SHORT_HOUR + 2.0 and sr.quiet(3 + fit, 0),
            [len(first), len(last), told, after_wait, after_start, tails(waits)])
    at_rest((small, beside), 1.0)
    sd.close()
    sr.close()
    c.check("9.1", "the node that is not listed was offered nothing by the node that takes only its listed peers, whatever that "
                   "node stored. The node beside it, which took it for a peer, offered it what it stored from then on",
            not [entry for entry in unlisted.requests() if entry[3] == small.hash]
            and len([entry for entry in unlisted.offered()]) == 2 + 9 and all(entry[3] == beside.hash for entry in unlisted.requests()),
            [len(unlisted.requests()), len(unlisted.offered())])
    for node in (small, beside):
        the_end(node, c)
    c.equal("9.1", "(looked up in the stopped nodes' stores) nothing is still to offer any peer: what a peer did not want is "
                   "crossed off like what it took, and so is the post that would never go",
            [node.rows("SELECT COUNT(*) FROM to_offer") for node in (small, beside)], [[(0,)]] * 2)


# ==============================================================================
# handover: a hand-over that is large, that is slow to check, or that breaks
# (sections 9.1 to 9.3)
# ==============================================================================

MANY = 2000             # the posts of the hand-over that breaks: 2.1 MB, which Reticulum sends in three pieces
SLOW = 2400             # the Distro messages of the hand-over that is slow to check: under a megabyte
ANSWER_BOUND = 11.5     # stock Reticulum gives a request up when it has had no answer for 11.3 s (tests/stock.py)
LINK_BOUND = 60.0       # how long a check gives Reticulum to give up a link whose line is dead
# How long a check gives the node offered to check the stamps of the slow hand-over: its own work,
# 2,401 workblocks of 1000 rounds from LXMF's stamper. On the M1, whose Python runs under Rosetta,
# it took 62.7 and 67.3 s with LXMF 1.3.2 and 76.5 s with LXMF 1.1.1 (REPORT.md point 304).
CHECK_BOUND = 120.0


def handover_run(rig, c, cleanup):
    """Two nodes of this standard and a scripted peer:

        a scripted peer -- the giver -- the relay -- the taker

    The giver lists the taker and the scripted peer, the taker lists the giver, and each takes
    only its listed peers. The taker listens, and the giver joins it through a relay of the rig's
    (tests/device.py, Tap), which can have the line between the two go dead. What the giver is to
    hand over in bulk is put into its store while it is stopped, through the store's own `put`:
    it is then all still to offer when the giver starts, and goes in one hand-over.
    """
    sys.path.insert(0, harness.REPO)
    from rfed import store as stores
    from rfed.settings import Settings
    M, P, E = channel("handover/m"), channel("handover/p"), channel("handover/e")
    club, leaving = Distro(rig, "handover/club"), Distro(rig, "handover/a Distro its device leaves")
    mute = ScriptedNode(rig, "a scripted peer that says nothing to a hand-over")
    mute.takes = None
    # Log level 6: a node says when a round begins, and what it is offered and handed.
    taker = Node(rig, "handover-taker", listens=0, loglevel=6).make_identity()
    tap = Tap(rig, taker)
    cleanup(tap.stop)
    giver = Node(rig, "handover-giver", joins=[tap], loglevel=6).make_identity()
    taker.write_settings(SYNC.format(name="taker", node="", more=listing(giver.hash, only=True)))
    giver.write_settings(SYNC.format(name="giver", node="", more=listing(taker.hash, mute.address, only=True)))
    for node in (taker, giver):
        cleanup(node.stop)
        node.start()
    rig.pace()      # the giver asks for the path to its listed scripted peer, and the rig's Reticulum answers with an announce
    for asks, asked in ((taker, giver.hash), (giver, taker.hash), (giver, mute.address)):
        asks.wait_log(f"Listed peer {pretty(asked)} is a node of this standard", NETWORK_BOUND)
    writer, reader, leaver = Device("a device at the giver"), Device("a device at the taker"), Device("a device that leaves its Distro")
    subscribe(reader, taker, P, E)
    register(reader, taker, club)
    register(leaver, taker, leaving)
    with_taker, with_mute = f"A round with peer {pretty(taker.hash)} ", f"A round with peer {pretty(mute.address)} "
    handed_over = f"Peer {pretty(giver.hash)} handed over "

    def hand_in(session, hash, post):
        if not same(publish(session, hash, post, need=4, bulk=True), [True]):
            raise TestFailure(f"a post of {len(post)} bytes was not taken at the giver")

    def stock_up(items):
        """Put `items` into the stopped giver's store through the store's own `put`, in this order,
        each as (kind, hash, item, stamp, what the store is told the stamp is worth, the item's
        digest). Each is then still to offer to both of the giver's peers."""
        store, now = stores.Store(os.path.join(giver.folder, "rfed.db"), Settings()), time.time()
        with store:
            for kind, hash, item, its_stamp, worth, digest in items:
                store.put(digest[:16], kind, hash, item, its_stamp, worth, digest, now)
        store.db.close()

    # ---- 9.2: a peer that asks for items and then says nothing to the Resource
    sw = subscribe(writer, giver, stay=True)
    small, large = os.urandom(100_000), [os.urandom(990_000) for _ in range(3)]
    ids = [post_id(M, post) for post in [small] + large]
    sizes = [len(record(M, bytes(32), post)) for post in [small] + large]
    mark = len(giver.lines)
    hand_in(sw, M, small)
    giver.wait_rounds(mute.address, 1, mark, 3 * NETWORK_BOUND)
    for post in large:
        hand_in(sw, M, post)
    lines = giver.wait_rounds(mute.address, 2, mark, FAILED_WAIT + 3 * NETWORK_BOUND)
    failed, offers = giver.when(with_mute + "failed", mark), mute.requests("/node/offer")
    silent = [gave_up - offer[0] for gave_up, offer in zip(failed, offers)]
    waited = offers[1][0] - failed[0] if len(offers) > 1 and failed else 0.0
    unaccepted = len(mute.begun)
    mute.takes = True
    mute.announce()     # ends the wait that follows the second round which failed
    lines = giver.wait_rounds(mute.address, 3, mark, 2 * NETWORK_BOUND)
    handed, pieces = mute.handed(), len(mute.begun)
    c.check("9.2", "a peer that asks for items and then says nothing to the Resource (a scripted peer whose link accepts none, "
                   "which is Reticulum's own setting for a link). Reticulum alone ends the hand-over, with no timer of the "
                   f"node's, and the round counts as failed: {', '.join(f'{took:.1f} s' for took in silent)} after the offer arrived, "
                   f"for a hand-over of {sizes[0] / 1e6:.1f} MB and for one of {sum(sizes) / 1e6:.1f} MB, which Reticulum sends in "
                   "three pieces. What was sent stays to offer: after the first the node waits 20 seconds and offers the post "
                   "again, with three that were made meanwhile; after the second the peer announces itself, and takes what it is "
                   "handed now. The four posts arrive in one hand-over of three pieces, each byte as it was made, with a stamp "
                   "worth what the node asks",
            len(silent) == 2 and "failed: the hand-over of 1 item(s) did not arrive whole. The next one in 20 s" in lines[0]
            and "failed: the hand-over of 4 item(s) did not arrive whole. The next one in 40 s" in lines[1]
            and gave(lines[2]) == [1, 4, 4, 4] and all(4.0 <= took <= 9.0 for took in silent) and 19.5 <= waited <= 22.0
            and [[entry[1] for entry in offer[2]] for offer in mute.requests("/node/offer")] == [ids[:1], ids, ids]
            and unaccepted == 0 and pieces == 3 and [[hash, item] for hash, _, item in handed] == [[M, post] for post in [small] + large]
            and all(its_stamp is not None and stamp_value(M, item, its_stamp) >= 4 for _, its_stamp, item in handed),
            tails(lines) + [silent, waited, sizes, unaccepted, pieces])
    mute.wants = NOTHING_WANTED     # from here on the scripted peer takes nothing
    sw.close()

    # ---- 9.1 and 9.2: a hand-over of 2.1 MB between two nodes, and the line goes dead in the middle of it
    at_rest((giver, taker), 1.0)
    giver.stop()
    many = []
    for number in range(MANY):
        body = (f"post {number} of {MANY} ".encode() + os.urandom(1000))[:1000]
        its_stamp = stamp(P, body, at_least=4)
        many.append((stores.POST, P, body, its_stamp, stamp_value(P, body, its_stamp), RNS.Identity.full_hash(P + body)))
    stock_up(many)
    size = sum(len(record(hash, its_stamp, item)) for _, hash, item, its_stamp, _, _ in many)
    before = tap.settled()
    went = tap.goes_dark(0, 1_500_000)
    mark, taker_mark = len(giver.lines), len(taker.lines)
    giver.start()
    if not went.wait(2 * NETWORK_BOUND):
        raise TestFailure(f"1.5 MB had not passed toward the taker 10 s after the giver's start: {tap.count()[0] - before[0]} bytes had")
    passed = tap.count()[0] - before[0]
    lines = giver.wait_rounds(taker.hash, 2, mark, LINK_BOUND)
    lost = taker.wait_lines(f"A hand-over of peer {pretty(giver.hash)} did not arrive whole. Nothing of it is taken", 1, taker_mark, LINK_BOUND)
    gave_up = [(giver.when(with_taker + "failed: the hand-over", mark) or [0.0])[0] - tap.dark_at,
               (taker.when("did not arrive whole", taker_mark) or [0.0])[0] - tap.dark_at]
    nothing_taken = not taker.log_lines(handed_over, taker_mark)
    tap.light()
    again = giver.wait_rounds(taker.hash, 3, mark, FAILED_WAIT + 2 * NETWORK_BOUND)[2]
    taken = taker.wait_lines(handed_over, 1, taker_mark, 2 * NETWORK_BOUND)
    begins = giver.when(with_taker + "begins", mark)
    waited = begins[1] - tap.dark_at - gave_up[0] if len(begins) > 1 else 0.0
    c.check("9.1", f"a hand-over that breaks is offered again after the wait, and is taken in once. {MANY} posts of 1,000 bytes are "
                   "still to offer when a node starts: one offer, all of it wanted, and one hand-over of "
                   f"{size / 1e6:.1f} MB, which Reticulum sends in three pieces. The line between the two nodes goes dead when "
                   f"{passed / 1e6:.2f} MB have passed toward the node offered, in the second piece: the rig's relay passes "
                   "nothing more in either direction, and tells neither node. Reticulum gives the link up by itself at both "
                   f"ends: the offering node's round counts as failed {gave_up[0]:.1f} s after the line died, and the node "
                   f"offered says {gave_up[1]:.1f} s after it that the hand-over did not arrive, and takes nothing of it, the "
                   f"piece that had arrived included. The line comes back. {waited:.1f} s after its round failed, the offering "
                   f"node offers the {MANY} again and hands them over, in one round, and the node offered takes in {MANY}",
            "failed: no path to it is known" in lines[0]
            and f"failed: the hand-over of {MANY} item(s) did not arrive whole. The next one in 20 s" in lines[1]
            and len(lost) == 1 and nothing_taken and 1_400_000 <= passed <= 1_600_000 and all(0 < took < LINK_BOUND for took in gave_up)
            and gave(again) == [1, MANY, MANY, MANY] and 19.5 <= waited <= 22.0
            and len(taken) == 1 and f"handed over {MANY} item(s): {MANY} taken in" in taken[0]
            and offers_from(taker, giver.hash, taker_mark) == [2, 2 * MANY, 2 * MANY],
            tails(lines + [again] + lost + taken) + [passed, gave_up, waited])

    # ---- 9.2 and 9.3: a hand-over the node offered checks for longer than Reticulum waits for an answer
    def message_for(distro, text):
        """A message for the Distro with a propagation stamp worth 3 or more, as `stock_up` takes it."""
        message = writer.message_to(distro.identity, text)
        its_stamp = pn_stamp(message, at_least=3)
        return stores.MESSAGE, distro.address, message, its_stamp, pn_stamp_value(message, its_stamp), RNS.Identity.full_hash(message)

    at_rest((giver, taker), 1.0)
    giver.stop()
    slow = [message_for(club, f"message {number} for the Distro") for number in range(SLOW)]
    left_out = message_for(leaving, "a message for a Distro whose one device leaves it while the hand-over is checked")
    stock_up(slow[:-1] + [left_out] + slow[-1:])        # the message that will be left out has one behind it
    size = sum(len(record(hash, its_stamp, item)) for _, hash, item, its_stamp, _, _ in slow + [left_out])
    mark, taker_mark = len(giver.lines), len(taker.lines)
    giver.start()
    lines = giver.wait_rounds(taker.hash, 2, mark, 2 * NETWORK_BOUND)
    worked_at = giver.when(with_taker + "worked: ", mark)
    # The node offered is checking what it was handed. The one device registered under the second Distro leaves it now.
    sl = leaver.hello(taker)[0]
    left = sl.ask("/distro/unregister", leaving.address)
    sl.close()
    taken = taker.wait_lines(handed_over, 1, taker_mark, CHECK_BOUND)      # the node's own work, and no wait for the network
    taken_at = taker.when(handed_over, taker_mark)
    checked_for = taken_at[0] - worked_at[0] if taken_at and worked_at else 0.0
    begun = giver.log_lines(with_taker + "begins", mark)
    c.check("9.2", "a hand-over that the node offered checks for longer than Reticulum waits for an answer is a round that works. "
                   f"{SLOW} messages for a Distro and one for a second Distro, {size / 1e6:.2f} MB as a hand-over lays them out, "
                   "are still to offer when a node starts: one offer, all of it wanted, and one Resource of one piece. Reticulum "
                   "reports it complete: the round has worked, and every item is crossed off. The node offered then checks "
                   f"{SLOW + 1} propagation stamps, and says {checked_for:.1f} s later what it took in. (Reticulum gives a "
                   "request up when it has had no answer for 11.3 s: tests/stock.py.) The offering node begins no other round "
                   "with it meanwhile, and nothing is offered twice",
            "failed: no path to it is known" in lines[0] and gave(lines[1]) == [1, SLOW + 1, SLOW + 1, SLOW + 1] and size < 1_000_000
            and checked_for > ANSWER_BOUND and len(taken) == 1 and len(begun) == 1
            and offers_from(taker, giver.hash, taker_mark) == [1, SLOW + 1, SLOW + 1],
            tails(lines + taken) + [size, checked_for, len(begun)])
    out = taker.log_lines(f"An item under {pretty(leaving.address)} is left out", taker_mark)
    c.check("9.3", "an item left out with no fault of the peer's, between two nodes. While the node offered checks that "
                   "hand-over, the one device registered under the second Distro leaves it. The message for that Distro, the "
                   f"last but one of the hand-over, passes and is left out; the one behind it is taken in: {SLOW} of the "
                   f"{SLOW + 1}. The link is not closed for it and the offering node is not held off (its next offer, below, "
                   "is answered)",
            same(left, [True]) and len(out) == 1 and len(taken) == 1
            and f"handed over {SLOW + 1} item(s): {SLOW} taken in" in taken[0] and "The link is closed" not in taken[0],
            [left, tails(out + taken)])

    # ---- 9.3: an item that does not pass, between two nodes
    at_rest((giver, taker), 1.0)
    giver.stop()
    weak, good = b"a post whose stamp is worth 2, in a store that says it is worth 5", b"a post made after the one that did not pass"
    weak_stamp = stamp(E, weak, exactly=2)
    stock_up([(stores.POST, E, weak, weak_stamp, 5, RNS.Identity.full_hash(E + weak))])
    mark, taker_mark = len(giver.lines), len(taker.lines)
    giver.start()
    lines = giver.wait_rounds(taker.hash, 2, mark, 2 * NETWORK_BOUND)
    said = taker.wait_lines(f"An item that peer {pretty(giver.hash)} handed over under {pretty(E)} did not pass", 1, taker_mark)
    summary = taker.wait_lines(handed_over, 1, taker_mark)
    first = offers_from(taker, giver.hash, taker_mark)
    sw = subscribe(writer, giver, stay=True)
    mark = len(giver.lines)
    hand_in(sw, E, good)
    refused = giver.wait_rounds(taker.hash, 1, mark)
    held = taker.wait_lines(f"/node/offer of peer {pretty(giver.hash)} is refused: it is held off", 1, taker_mark)
    c.check("9.3", "an item that does not pass, between two nodes. A post whose stamp is worth 2 is in a node's store as worth 5 "
                   "(the check put it there while the node was stopped). The node offers it as worth 5, its peer asks for it, "
                   "and it is handed over: one item is in that offer, so the message left out above is not offered again. "
                   "Reticulum reports the Resource complete: the offering node's round has worked, and the post is crossed "
                   "off. Its peer finds the stamp worth 2 where a post needs 4, does not store the post, and holds the "
                   "offering node off. A post made at the offering node next is refused [false, \"throttled\"], and that "
                   "round fails",
            "failed: no path to it is known" in lines[0] and gave(lines[1]) == [1, 1, 1, 1] and first == [1, 1, 1]
            and len(said) == 1 and "did not pass: its stamp is worth 2, and a post needs 4 here. It is not stored" in said[0]
            and len(summary) == 1 and ("handed over 1 item(s): 0 taken in, 1 did not pass. The link is closed, and for 180 s its "
                                       "offers are refused and no Resource of its is accepted") in summary[0]
            and "/node/offer was refused: throttled. The next one in 20 s" in refused[0] and len(held) == 1,
            tails(lines + said + summary + refused) + [first])
    sw.close()
    tap.settled()       # nothing is on its way between the two nodes when the one that listens goes down
    mark, taker_mark = len(giver.lines), len(taker.lines)
    how = taker.stop()
    taker.start()
    # The stop cut the line between the two, and Reticulum at the offering node joins it again
    # within seconds. A round that node tries before then fails like any other and is followed by
    # its wait, so the rounds are read up to the first that worked. (In the rig one such round is
    # tried each time: the restarted node's announce reaches the offering node through the rig's
    # own Reticulum, which passes it on as the answer to a path request of two seconds before,
    # and a link asked for by that way does not come up, since the rig's Reticulum carries none.)
    giver.wait_log(f"A round with peer {pretty(taker.hash)} worked: ", 3 * FAILED_WAIT, mark)
    again = giver.round_lines(taker.hash, mark)
    tried = next(n for n, line in enumerate(again) if " worked: " in line)
    taken = taker.wait_lines(handed_over, 1, taker_mark)
    offers = taker.log_lines(f"Peer {pretty(giver.hash)} offers ", taker_mark)
    c.check("9.3", "a restart of the node that holds a peer off ends the hold, and what was crossed off is not offered again. "
                   "The node offered is stopped and started. The offering node's next offer that reaches it is answered, "
                   f"not refused ({tried} round(s) it tried first failed with no offer made: the link did not come up): "
                   "one item, the post made last, which its peer asks for and takes in. The post that did "
                   "not pass is not in that offer: it was crossed off when Reticulum reported its Resource complete",
            how.endswith("terminated (0)") and gave(again[tried]) == [1, 1, 1, 1]
            and all(" failed: " in line and "/node/offer" not in line for line in again[:tried]) and len(offers) == 1
            and "offers 1 item(s): 1 wanted" in offers[0] and len(taken) == 1 and "handed over 1 item(s): 1 taken in" in taken[0],
            [how] + tails(again + offers + taken))
    at_rest((giver, taker), 1.0)
    # Everything the node offered wrote of hand-overs in the whole run, over its two starts.
    whole = [line.split(" handed over ", 1)[1].split(". The link")[0].strip() for line in taker.log_lines(handed_over)]
    broken = taker.log_lines(f"A hand-over of peer {pretty(giver.hash)} did not arrive whole")
    c.check("9.3", "one hand-over is taken in once, however many pieces Reticulum sends it in. In the whole run the node "
                   "offered was handed four hand-overs whole, the first of them in three pieces, and wrote once for each "
                   f"what it took in: {MANY} of {MANY}, {SLOW} of {SLOW + 1}, none of 1 and 1 of 1. Of the one that broke it "
                   "wrote once that it did not arrive",
            whole == [f"{MANY} item(s): {MANY} taken in", f"{SLOW + 1} item(s): {SLOW} taken in",
                      "1 item(s): 0 taken in, 1 did not pass", "1 item(s): 1 taken in"] and len(broken) == 1,
            whole + tails(broken))
    for node in (giver, taker):
        the_end(node, c)
    here = {name: taker.rows("SELECT COUNT(*) FROM items WHERE hash = ?", (hash,))[0][0]
            for name, hash in (("m", M), ("p", P), ("club", club.address), ("leaving", leaving.address), ("e", E))}
    c.check("9.3", "(looked up in the stopped nodes' stores) the node offered holds each item once and whole: the "
                   f"{MANY} posts of the hand-over that broke, under the ids their bytes give; {SLOW} messages for the first "
                   "Distro, and not the one that was left out; of the last channel the post that passed and not the one that "
                   "did not; and none of the posts no device of its was here for. Nothing is still to offer at the offering node",
            here == {"m": 0, "p": MANY, "club": SLOW, "leaving": 0, "e": 1}
            and sorted(row[0] for row in taker.rows("SELECT id FROM items WHERE hash = ?", (P,))) == sorted(item[5][:16] for item in many)
            and taker.rows("SELECT id FROM items WHERE hash = ?", (E,)) == [(post_id(E, good),)]
            and not taker.rows("SELECT 1 FROM remembered WHERE id = ?", (post_id(E, weak),))
            and giver.rows("SELECT COUNT(*) FROM to_offer") == [(0,)], [here, giver.rows("SELECT COUNT(*) FROM to_offer")])


# ==============================================================================
# backup-sync: a home node and a backup node that are peers (sections 7 and 9)
# ==============================================================================

def backup_sync_run(rig, c, cleanup):
    """A device with a home node and a backup node that are peers, each listing the other. What is
    made at the home node reaches the backup node by node peer sync alone: nothing here hands an
    item to both. The backup node listens and the home node joins it, so that the home node's
    announce at its restart reaches the backup node."""
    news = channel("backup-sync/news")
    club = Distro(rig, "backup-sync/club")
    backup = Node(rig, "bsync-backup", listens=0, loglevel=7).make_identity()
    home = Node(rig, "bsync-home", joins=[backup]).make_identity()
    backup.write_settings(SYNC.format(name="backup", node="", more=listing(home.hash)))
    home.write_settings(SYNC.format(name="home", node="", more=listing(backup.hash)))
    for node in (backup, home):
        cleanup(node.stop)
        node.start()
    for asks, asked in ((backup, home), (home, backup)):
        asks.wait_log(f"Listed peer {pretty(asked.hash)} is a node of this standard", NETWORK_BOUND)
    app, friend = Device("the app"), Device("the user's other device")

    def at_home():
        """Both devices say hello at the home node, registered and subscribed there, and keep their links."""
        sessions = [register(device, home, club, stay=True) for device in (app, friend)]
        for session in sessions:
            session.ask("/channel/subscribe", [news, True])
        return sessions

    def makes(number, own=False):
        """The user's other device makes a post, a message for the Distro and a Distro Sync message at
        the home node; with `own`, the app makes a Distro Sync message of its own there too."""
        post = f"news {number}".encode()
        message = friend.message_to(club.identity, f"message {number}")
        sync = friend.message_to(club.identity, f"a Distro Sync message {number}, from the user's other device")
        mine = app.message_to(club.identity, f"a Distro Sync message {number}, from the app itself")
        answers = [sf.ask("/channel/publish", [news, post, stamp(news, post, at_least=4)]),
                   sf.ask("/propagation/upload", upload(message, pn_stamp(message, at_least=3))),
                   sf.ask("/distro/sync", synced(sync, pn_stamp(MARK + sync, at_least=3)))]
        if own:
            answers.append(sh.ask("/distro/sync", synced(mine, pn_stamp(MARK + mine, at_least=3))))
        if not all_are(answers, [True]):
            raise TestFailure(f"the items were not taken at the home node: {answers}")
        return [post, message, sync] + ([mine] if own else [])

    def deliveries(post, *messages):
        return sorted([["/channel/delivery", [news, post]]] + [["/lxmf/delivery", message] for message in messages])

    sh, sf = at_home()
    hosting(backup, app)
    session, _ = app.hello(backup, active=False)
    answers = [session.ask("/distro/register", club.registration(app)), session.ask("/channel/subscribe", [news, True])]
    relay(session, app.alias)
    session.close()
    if not all_are(answers, [True]):
        raise TestFailure(f"the app could not register at the backup node: {answers}")

    # ---- 7.2: what sync brings for a silent registration
    mark, at_home_mark = len(backup.lines), len(home.lines)
    one = makes(1, own=True)
    kept = backup.wait_lines(f"Nothing for {pretty(app.address)}, whose registration is silent", 4, mark)
    handed = wait_gave(home, backup.hash, at_home_mark, 4)[1:]
    c.check("7.2", "what is made at the home node while the device's registration at the backup node is silent arrives there by node "
                   "peer sync and is kept. The backup node wants it for the device's channel and Distro, as for those of an active "
                   "registration: the home node offers it a post, a Distro message and two Distro Sync messages, one of them the "
                   "device's own, as each is made, and hands over all four. For each the backup node says that it is kept: "
                   "nothing is queued, pushed or sent, and the device is not woken",
            handed == [4, 4, 4] and len(kept) == 4 and app.alias.quiet(0), [handed, tails(kept)])

    # ---- 7.2 and 7.3: the home node goes down
    how = home.stop()
    session, answer = app.hello(backup, since=HOUR)
    got = [session.pull(news)[0][1], session.pull()[0][1]]
    c.check("7.2", "the home node stops, and the app's active hello at the backup node, with `since`, lists what arrived there as "
                   "waiting: one post under the channel and three messages under the Distro. The app pulls them. Its own Distro "
                   "Sync message is among them (section 5.5): no node keeps the sender with a message, and the device knows its "
                   "own message by its hash",
            how.endswith("terminated (0)") and same(sorted(answer[4]), sorted([[news, 1], [club.address, 3]]))
            and same(got[0], [one[0]]) and same(sorted(got[1]), sorted(one[1:])), [how, answer[4], [len(part) for part in got]])

    # ---- 7.1: while the backup is activated
    home.start()
    sh, sf = at_home()                      # the first hello the home node answers; the app has not yet made the backup silent again
    mark = len(backup.lines)
    two = makes(2, own=True)
    live = session.wait_pushes(4)
    c.check("7.1", "while the backup is activated, what node peer sync brings is pushed to the device on the link it holds at the "
                   "backup node. The home node is back; four items are made there, and it hands each to the backup node at once, "
                   "which pushes the post, the Distro message and both Distro Sync messages, the device's own among them (section "
                   "5.5). The device has three of them from its home node as well, and knows each by its hash",
            same(sorted(live), deliveries(*two)) and same(sorted(sh.wait_pushes(3)), deliveries(*two[:3])), [len(live), len(sh.pushes)])
    # The backup node knows that the link is gone before the next items reach it: they are a
    # stamp's making and a round of the home node away, the link's last packet a moment.
    session.close()
    mark = len(backup.lines)
    three = makes(3)
    wakes = app.alias.wait_wakes(2)
    below = logs(backup, not_given_live(app, "a Distro Sync message", club.address, "no wake, Distro Sync is below its bounds"), mark)
    session, answer = app.hello(backup)
    got = [session.pull(news)[0][1], session.pull()[0][1]]
    c.check("7.1", "and with no link held at the backup node, what sync brings is queued and the device is woken as section 6.1 says: "
                   "once for the post and once for the Distro message, each wake naming the backup node and the item's hash, and "
                   "not for the Distro Sync message, which is below its bounds. The app says hello at the backup node, finds the "
                   "three waiting, and pulls them",
            same(sorted(wakes), sorted([[backup.hash, post_hash(news, three[0]), news], [backup.hash, transient_id(three[1]), None]]))
            and below and app.alias.quiet(2) and same(sorted(answer[4]), sorted([[news, 1], [club.address, 2]]))
            and same(got, [[three[0]], three[1:]]), [wakes, below, answer[4]])

    # ---- 7.3: silent again
    answer = session.ask("/hello", SILENT)
    session.close()
    mark = len(backup.lines)
    four = makes(4)
    kept = backup.wait_lines(f"Nothing for {pretty(app.address)}, whose registration is silent", 3, mark)
    c.check("7.3", "the app makes the registration at the backup node silent again, and what sync brings from then on is kept and "
                   "nothing more: three further items arrive, and the device is neither pushed nor woken",
            same(answer[:1], [True]) and len(kept) == 3 and app.alias.quiet(2), [answer, tails(kept)])
    for held in (sh, sf):
        held.close()
    for node in (home, backup):
        the_end(node, c)
    made = one + two + three + four
    ids = sorted([post_id(news, item) if item in (one[0], two[0], three[0], four[0]) else
                  message_id(item, marked=item in (one[2], one[3], two[2], two[3], three[2], four[2])) for item in made])
    c.check("7", "(looked up in the stopped nodes' stores) both nodes hold the same 14 items under the same ids, each with its "
                 "stamp. Nothing passed between the two nodes but by node peer sync",
            [sorted(node.rows("SELECT id, length(stamp) FROM items")) for node in (home, backup)] == [[(id, 32) for id in ids]] * 2,
            [len(node.rows("SELECT id FROM items")) for node in (home, backup)])


# ==============================================================================
# old: section 11 against a scripted stand-in for an old-version node
# ==============================================================================

def pairs_of(answer):
    """The pairs of a /rfed/offer answer as [hash, id] in bytes; None unless every part is an array of 16 integers."""
    if not (type(answer) is list and all(type(pair) is list and len(pair) == 2 and all(is_integers(part, 16) for part in pair)
                                         for pair in answer)):
        return None
    return [[bytes(hash), bytes(id)] for hash, id in answer]


def old_run(rig, c, cleanup):
    """A node of this standard between an old-version node and three nodes of this standard.

    `oldie` and `stray` are scripted stand-ins for old-version nodes (tests/device.py,
    ScriptedNode with `old`): they host `rfed.node`, and speak the old forms. The node under test
    lists `oldie`. Beside it: `free`, which asks no cost; `dear`, which asks the same cost as the
    node; and `lister`, which lists the node's old address in place of its link address and takes
    only its listed peers.
    """
    X, Q = channel("old/x"), channel("old/a channel nobody is here for")
    club = Distro(rig, "old/club")
    oldie, stray = ScriptedNode(rig, "oldie", old=True), ScriptedNode(rig, "an old-version node that is not listed", old=True)
    lister = Node(rig, "old-lister", listens=1).make_identity()
    node = Node(rig, "old-node", listens=0, joins=[lister], loglevel=7).make_identity()
    # A second listed address, which is neither kind of node's: the `rfed.push` address of an
    # identity, as a push bridge has one. Nothing answers for it yet.
    neither = RNS.Identity()
    misplaced = RNS.Destination.hash(neither, "rfed", "push")
    lister.write_settings(COSTS.format(name="lister", node="", cost=6, flexibility=2, vip="", lxmf=10, more=listing(node.old, only=True)))
    node.write_settings(COSTS.format(name="between", node="", cost=6, flexibility=2, vip="", lxmf=10,
                                     more=listing(oldie.address, misplaced)))
    for started in (lister, node):
        cleanup(started.stop)
        started.start()
    rig.pace()      # the node asks for the path to the listed old-version node, and the rig's Reticulum answers with an announce

    # ---- 11, point 1: the old address and its announce
    heard = rig.wait_other(node.old, 1, NETWORK_BOUND, "the node's announce of its old address")[0]
    said, lxmf = unpack(heard[3]), lxmf_says(propagation_address(node))
    c.check("11", "the node holds rfed.node under its own identity and announces it at its start, with the app_data of an "
                  "old-version node: [name, channel stamp cost, 2, LXMF stamp cost, LXMF limit in kB]. The last two are what its "
                  "lxmf.propagation announce tells",
            RNS.Destination.hash(heard[2], "rfed", "link") == node.hash and RNS.Destination.hash(heard[2], "rfed", "node") == node.old
            and same(said, [b"between", 6, 2, lxmf[5][0], int(lxmf[3])]) and lxmf[5][0] == 13, [said, lxmf[3], lxmf[5]])

    # ---- 11, point 3: rounds with the listed old-version node, and with no other
    first = node.wait_rounds(oldie.address, 1, 0, NETWORK_BOUND, old=True)[0]
    asked = oldie.wait_asked(1, "/rfed/offer")[0]
    is_old = logs(node, f"Listed peer {pretty(oldie.address)} is an old-version node: the address is its rfed.node")
    c.check("11", "the node runs its rounds with the old-version node its settings list: it asks the network for the path to the "
                  "listed address, learns from the identity that the address is an rfed.node, links to it, shows no identity, and "
                  "sends /rfed/offer with the empty list. An old-version node that holds nothing answers with the empty list, "
                  "and the round works",
            is_old and worked(first) == [0, 0, 0, 0] and same(asked[2], []) and asked[3] is None, [is_old, tails([first]), asked[1:]])
    mark = len(node.lines)
    stray.announce(version=2)
    took_in = logs(node, took_path(stray.address), mark)
    c.check("11", "an old-version node that announces itself and is not listed is left alone: the node's Reticulum takes its "
                  "announce in, and the node opens no link to it and asks it nothing",
            took_in and stray.quiet(0, 2.0) and not stray.links, [took_in, len(stray.links)])
    # From now on something answers for the listed address that is neither kind of node's, and announces it.
    hosted, linked = RNS.Destination(neither, RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "push"), []
    hosted.set_link_established_callback(linked.append)
    mark = len(node.lines)
    rig.announce(hosted)
    known = logs(node, took_path(misplaced), mark)

    # ---- three peers of this standard, each known to the node before it stores anything: a peer
    # is offered what the node stores from then on (section 9.1), and its devices are here for it
    free = Node(rig, "old-free", COSTS.format(name="free", node="announce_interval_minutes = 0.1\n", cost=0, flexibility=0, vip="",
                                              lxmf=13, more=listing(node.hash)), joins=[node])
    dear = Node(rig, "old-dear", COSTS.format(name="dear", node="", cost=6, flexibility=2, vip="", lxmf=10, more=listing(node.hash)),
                joins=[node])
    at_free, at_dear, at_lister = Device("a device at free"), Device("a device at dear"), Device("a device at lister")
    sessions = {}
    for started, device in ((free, at_free), (dear, at_dear)):
        cleanup(started.stop)
        mark = len(node.lines)
        started.start()
        node.wait_log(f"Node {pretty(started.hash)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
        sessions[started] = register(device, started, club, stay=True)
        sessions[started].ask("/channel/subscribe", [X, False])
    probe = ScriptedNode(rig, "a peer that wants nothing")
    probe.wants = NOTHING_WANTED
    mark = len(node.lines)
    probe.announce()
    node.wait_log(f"Node {pretty(probe.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)

    # ---- the node's own items
    dev = Device("a device at the node")
    sd = register(dev, node, club, stay=True)
    sd.ask("/channel/subscribe", [X, False])
    mine = b"a post made at the node"
    dm = dev.message_to(club.identity, "a message for the Distro, made at the node")
    ds = dev.message_to(club.identity, "a Distro Sync message, made at the node")
    made = [sd.ask("/channel/publish", [X, mine, stamp(X, mine, exactly=5)]), sd.ask("/propagation/upload", upload(dm, pn_stamp(dm, exactly=4))),
            sd.ask("/distro/sync", synced(ds, pn_stamp(MARK + ds, exactly=3)))]
    if not all_are(made, [True]):
        raise TestFailure(f"the items were not taken at the node: {made}")
    own = [[X, post_id(X, mine)], [club.address, message_id(dm)], [club.address, message_id(ds, marked=True)]]

    # ---- 11: an item taken from an old-version node
    R, R2 = os.urandom(16), os.urandom(16)      # the random ids an old-version node gave two posts
    theirs, elsewhere = b"a post an old-version node holds", b"a post in a channel nobody is here for"
    their_message = dev.message_to(club.identity, "a message for the Distro that an old-version node holds")
    stock = {R: old_record(X, R, theirs), R2: old_record(Q, R2, elsewhere),
             message_id(their_message): old_record(club.address, message_id(their_message), their_message)}
    offered = [[X, R], [Q, R2], [club.address, message_id(their_message)], own[0]]
    in_integers = [[list(hash), list(id)] for hash, id in offered]
    mark, gets = after_a_round_old(node, oldie.address), len(oldie.requests("/rfed/get"))
    oldie.items = lambda ids: list(b"".join(stock[bytes(id)] for id in ids))
    oldie.offer = in_integers
    get = oldie.wait_asked(gets + 1, "/rfed/get", NEXT_ROUND)[-1]
    offer = oldie.requests("/rfed/offer")[-1]
    line = node.wait_rounds(oldie.address, 1, mark, NETWORK_BOUND, old=True)[0]
    pushed = sd.wait_pushes(4)[2:]              # its own post and its own Distro message were pushed to it when they were made
    c.check("11", "the two requests as the node sends them to an old-version node. The data of /rfed/offer is the empty list, "
                  "though the node holds three items for its devices: nothing is sent with an offer. /rfed/get carries the ids "
                  "the node wants, each a msgpack array of 16 integers, not a bin. No identity is shown",
            type(offer[2]) is list and offer[2] == [] and type(get[2]) is list and all(is_integers(id, 16) for id in get[2])
            and [bytes(id) for id in get[2]] == [R, message_id(their_message)] and offer[3] is None and get[3] is None,
            [harness.brief(offer[2]), harness.brief(get[2])])
    c.check("11", "what the node wants of an old-version node's pairs: a hash that is a channel one of its devices subscribes to, or "
                  "a Distro Address one is registered under, and an id it does not remember. No value is told, and none is asked. "
                  "Of four pairs it asks for two, not for the channel nobody is here for and not for the post it holds. It stores "
                  "what it gets and fans it out as today's node does: the post by the Channel Fanout, the message by the Distro "
                  "Fanout, pushed to the device that holds its link",
            worked(line) == [4, 2, 2, 2]
            and same(sorted(pushed), sorted([["/channel/delivery", [X, theirs]], ["/lxmf/delivery", their_message]])), [tails([line]), pushed])
    line = node.wait_rounds(oldie.address, 2, mark, NEXT_ROUND, old=True)[1]
    at = node.when(f"A round with old-version node {pretty(oldie.address)} worked: ", mark)
    c.check("11", "after a round with an old-version node that worked, the next one starts 10 seconds after its end, as today's "
                  f"nodes ask each other: {at[1] - at[0]:.1f} s lie between the ends of these two. And the node does not ask for "
                  "that id again: in that next round the old-version node offers the same four pairs, the post under its random "
                  "id among them, and the node wants none",
            worked(line) == [4, 0, 0, 0] and sd.quiet(4, 0) and 10.0 <= at[1] - at[0] <= 12.0, tails([line]))

    # ---- 11, points 2 and 4: the old requests, answered to any caller
    caller = stray.link(node)                   # a link to the node's rfed.node, with no identity shown
    named = own + [[X, R], [club.address, message_id(their_message)]]
    pending = caller.send("/rfed/offer", [])
    answer = pending.wait()
    c.check("11", "/rfed/offer at rfed.node, to a caller that shows no identity: one pair [hash, id] for every item the node "
                  "stores, oldest first, each hash and each id an array of 16 integers. The item taken from the old-version node is "
                  "named by the id that node gave it; every other item by the id this standard gives it",
            same(pairs_of(answer), named), harness.brief(answer))
    unread = {"nil": None, "ids as bin": [R], "a str": "what do you hold?"}
    answers = {name: caller.ask("/rfed/offer", data) for name, data in unread.items()}
    with_identity = Session(stray, node, True, old=True)
    c.check("11", "what is sent with /rfed/offer is not read there either, and a caller that does show an identity is answered "
                  "the same", all(same(pairs_of(got), named) for got in answers.values())
            and same(pairs_of(with_identity.ask("/rfed/offer", [])), named), {name: harness.brief(got) for name, got in answers.items()})
    with_identity.close()
    answer = caller.ask("/rfed/get", [list(id) for _, id in named] + [list(os.urandom(16))])
    c.check("11", "/rfed/get at rfed.node: the whole answer is one array of integers, the items one after another as hash (16) | id "
                  "(16) | length (4, big-endian) | item, each under the id it was asked for by. No stamp travels. The Distro Sync "
                  "message leaves without its mark, as the plain message. An id the node does not hold is left out",
            is_integers(answer) and same(old_records(bytes(answer)), [[X, own[0][1], mine], [club.address, own[1][1], dm],
                                                                      [club.address, own[2][1], ds], [X, R, theirs],
                                                                      [club.address, message_id(their_message), their_message]]),
            harness.brief(answer))
    wrong = {"ids as bin": [R], "nil": None, "an id of 15 integers": [list(R[:15])], "a str": "everything"}
    answers = {name: caller.ask("/rfed/get", data) for name, data in wrong.items()}
    c.check("11", f"/rfed/get with data that is no list of ids, each an array of 16 integers ({', '.join(wrong)}), is answered with "
                  "the empty list, as an old-version node answers what it cannot read; so is one that asks only for ids the node "
                  "does not hold", all_are(answers, []) and same(caller.ask("/rfed/get", [list(os.urandom(16))]), []), others(answers, []))
    pushes = {"what an old-version node sends": os.urandom(200), "nil": None, "a list": [1, 2, 3]}
    answers = {name: caller.ask("/rfed/backup/push", data) for name, data in pushes.items()}
    unanswered = {path: caller.send(path, data) for path, data in (("/rfed/subscribe", [list(X)]), ("/node/offer", []), ("/hello", HELLO))}
    time.sleep(QUIET)
    c.check("11", "/rfed/backup/push at rfed.node is answered with the bare msgpack value true, whatever is sent, and nothing of it "
                  "is kept. Nothing else is answered there: another request of the old protocol, and the requests of this "
                  "standard, get no answer at the old address",
            all(got is True for got in answers.values()) and not any(pending.done.is_set() for pending in unanswered.values()),
            [answers, {path: pending.done.is_set() for path, pending in unanswered.items()}])
    caller.close()

    # ---- 11: an answer the node cannot read, and the old-version node's announce
    mark = after_a_round_old(node, oldie.address)
    oldie.offer = [[X, R]]                      # hash and id as bin, as a node of this standard writes them
    line = node.wait_rounds(oldie.address, 1, mark, NEXT_ROUND, old=True)[0]
    oldie.offer = in_integers
    oldie.announce(version=2)
    over = logs(node, f"Peer {pretty(oldie.address)} announced itself: the wait is over", mark)
    again = node.wait_rounds(oldie.address, 2, mark, NETWORK_BOUND, old=True)[1]
    c.check("11", "an answer to /rfed/offer whose hashes and ids are bin is not one an old-version node gives: the round fails, "
                  "and the next is 20 seconds away. The waits are those of section 9.1: the listed old-version node's announce "
                  "ends the wait, and the round that follows works",
            "failed: the answer to /rfed/offer was not a list of what the peer stores. The next one in 20 s" in line and over
            and worked(again) == [4, 0, 0, 0], tails([line, again]))

    # ---- 11: what an item without a stamp is worth to nodes of this standard
    def post(body):
        return ["/channel/delivery", [X, body]]

    def message(body):
        return ["/lxmf/delivery", body]
    everything = sorted([post(mine), message(dm), message(ds), post(theirs), message(their_message)])
    got = {"free": sorted(sessions[free].wait_pushes(5)), "dear": sorted(sessions[dear].wait_pushes(3))}
    # The two nodes beside the node hear the scripted peer's announce too, and offer it what they take.
    c.equal("11", "an item taken from an old-version node is still to offer to the node's peers like any other, and it has no "
                  "stamp: it is worth 0 to the nodes of this standard. The node offered a peer its own three items with what "
                  "their stamps are worth, as they were made, and then the post and the Distro message it took from the "
                  "old-version node with value 0, under this standard's ids, each as its kind",
            wait_offered(probe, 5, by=node.hash), [own[0] + [5, False], own[1] + [4, True], own[2] + [3, True],
                                                   [X, post_id(X, theirs), 0, False], [club.address, message_id(their_message), 0, True]])
    handed = [gave_in_all(node, free.hash)[1:], gave_in_all(node, dear.hash)[1:]]
    c.check("11", "so it passes on only to a node that asks no cost. Two nodes of this standard are peers of the node. The one that "
                  "asks no cost of a post, and whose LXMF asks 13 less 13, wanted all five items and handed them to its device. "
                  "The one that asks 6 less 2, and whose LXMF asks 13 less 10, wanted the three that have stamps, and its device "
                  "has those alone. The old-version node was offered nothing: the node asks it, and it asks for itself",
            handed == [[5, 5, 5], [5, 3, 3]] and same(got["free"], everything)
            and same(got["dear"], sorted([post(mine), message(dm), message(ds)])) and sessions[dear].quiet(3, 0)
            and {entry[1] for entry in oldie.requests()} == {"/rfed/offer", "/rfed/get"}, [handed, len(got["free"]), len(got["dear"])])
    sessions[lister] = register(at_lister, lister, club, stay=True)
    sessions[lister].ask("/channel/subscribe", [X, False])
    heard = rig.wait_other(free.old, 2, 6.0 + NETWORK_BOUND, "the second announce of an old address")
    caller = stray.link(free)
    answer = caller.ask("/rfed/offer", [])
    caller.close()
    c.check("11", "a node that asks no cost says nil for it in the announce of its old address, and announces that address again "
                  "with each of its own announces (every 6 seconds here). And the id an old-version node gave stays with the node "
                  "that took the item from it: the next node names the same post by this standard's id at its own rfed.node "
                  "(reported as a point: an old-version node that syncs with both can come to hold the post twice)",
            all(same(unpack(entry[3])[:4], [b"free", None, 2, 13]) for entry in heard[:2])
            and same(sorted(pairs_of(answer) or []), sorted(own + [[X, post_id(X, theirs)], [club.address, message_id(their_message)]])),
            [unpack(heard[0][3]), harness.brief(answer)])

    # ---- 11: this standard's node, listed by its old address
    line = lister.wait_log("5 taken in", NEXT_ROUND)
    pushed = sorted(sessions[lister].wait_pushes(5))
    warned = lister.log_lines(f"The settings list {pretty(node.old)}, the old address of a node of this standard")
    c.check("11", "a node of this standard whose rfed.node address another node lists is synced with as an old-version node "
                  "(reported as a point). The listing node, which takes only its listed peers, fetches all five items at the old "
                  "address, where no stamp travels, and hands them to its device, the Distro Sync message as an ordinary message. "
                  "It says so in its log when it hears that node's link announce, and names the address to list instead",
            f"A round with old-version node {pretty(node.old)} worked: 5 offered, 5 wanted, 5 handed over, 5 taken in" in line
            and same(pushed, everything) and len(warned) >= 1 and pretty(node.hash) in warned[0], [tails([line]), tails(warned[:1])])
    said = logs(node, f"A round with peer {pretty(misplaced)} failed: the address is listed as a peer's, and it is the address of "
                      f"something else", 0, 45.0)
    c.check("9.1", "a listed address that is neither a link address nor an old address (here the rfed.push address of an identity, "
                   "as a push bridge has one) is no peer of either kind. Until the node knows the identity behind it, it asks "
                   "the network for the path and nothing more. Once it knows it, each round with that address ends at once and "
                   "says why, and no link is ever opened to it", known and said and not linked, [known, said, len(linked)])
    for session in list(sessions.values()) + [sd]:
        session.close()
    for stopped in (free, dear):
        the_end(stopped, c)
    node.stop()
    lister.stop()
    c.check("11", "(looked up in the stopped node's store) the item taken from the old-version node is stored under the id this "
                  "standard gives it, with no stamp and worth 0, and the id the old-version node gave is kept beside it. The Distro "
                  "message has the same id at both kinds of node, and needs none kept. The node's peers: the listed old-version "
                  "node, the nodes of this standard whose link announce it heard, and the listed address that is neither kind "
                  "of node's, with no kind noted; not the old-version node that only announced itself. And of the five items the "
                  "node stores, none is noted as still to offer to the old-version node: it is offered nothing",
            sorted(node.rows("SELECT id, stamp IS NULL, worth FROM items WHERE stamp IS NULL"))
            == sorted([(post_id(X, theirs), 1, 0), (message_id(their_message), 1, 0)])
            and node.rows("SELECT given, item FROM given_ids") == [(R, post_id(X, theirs))]
            and sorted(node.rows("SELECT address, old FROM peers")) == sorted([(oldie.address, 1), (free.hash, 0), (dear.hash, 0),
                                                                               (probe.address, 0), (misplaced, None)])
            and node.rows("SELECT COUNT(*) FROM items") == [(5,)]
            and node.rows("SELECT COUNT(*) FROM to_offer WHERE peer = ?", (oldie.address,)) == [(0,)],
            [node.rows("SELECT hex(given), hex(item) FROM given_ids"), node.rows("SELECT hex(address), old FROM peers"),
             node.rows("SELECT hex(peer), COUNT(*) FROM to_offer GROUP BY peer")])
    c.check("11", "(the same, at the node that listed the old address) all five items are there without a stamp and worth 0, the "
                  "Distro Sync message as a plain message under the plain message's id; the ids they were named by at the old "
                  "address are kept: the old-version node's random id of the post, and the marked id of the Distro Sync message. "
                  "Nothing is noted there as still to offer: its one peer is the old address",
            sorted(lister.rows("SELECT id, kind, stamp IS NULL, worth FROM items"))
            == sorted([(post_id(X, mine), 0, 1, 0), (message_id(dm), 1, 1, 0), (message_id(ds), 1, 1, 0), (post_id(X, theirs), 0, 1, 0),
                       (message_id(their_message), 1, 1, 0)])
            and sorted(lister.rows("SELECT given, item FROM given_ids"))
            == sorted([(R, post_id(X, theirs)), (message_id(ds, marked=True), message_id(ds))])
            and lister.rows("SELECT address, old FROM peers") == [(node.old, 1)] and lister.rows("SELECT COUNT(*) FROM to_offer") == [(0,)],
            [lister.rows("SELECT hex(id), kind, stamp IS NULL, worth FROM items"), lister.rows("SELECT hex(given), hex(item) FROM given_ids")])

    # ---- 10 and 11: what the node has let go of, and an old-version node that still offers it
    lister.start()              # the node joins it, so it is up again before the node is started
    R3 = os.urandom(16)         # a third random id: the old-version node holds the node's own post under an id of its own
    stock[R3], stock[own[0][1]] = old_record(X, R3, mine), old_record(X, own[0][1], mine)
    oldie.offer = in_integers + [[list(X), list(R3)]]
    its_rounds = f"A round with old-version node {pretty(oldie.address)} worked: "

    def again(seconds, tables):
        """Make what the stopped node keeps in `tables` older, and start it. Returns its line count before the start."""
        for table in tables:
            node.age(seconds, only=table)
        mark = len(node.lines)
        node.start()
        rig.pace()      # the node asks for the path to the listed old-version node anew, and the rig's Reticulum answers
        return mark

    def given_ids():
        return sorted(node.rows("SELECT given, item FROM given_ids"))
    both = sorted([(R, post_id(X, theirs)), (R3, post_id(X, mine))])
    mark = again(30 * DAY + 60, ("items", "remembered"))
    lines = node.wait_lines(its_rounds, 2, mark, 2 * NEXT_ROUND)
    session, answer = dev.hello(node)
    session.close()
    c.check("11", "an item the node has let go of after its 30 days is wanted from no old-version node either: the node remembers "
                  "the item's own id and the id an old-version node gave it, after the item itself is gone. What the node stores "
                  "is made 30 days old, and the node is started again: it holds none of its five items. The old-version node "
                  "offers its four pairs, and the node's own post under a random id the node has never seen. In the first round "
                  "the node asks for that one alone; it is handed a post whose own id it remembers, stores nothing, and records "
                  "the id it was given. In the second round it wants none. Its device finds nothing waiting",
            [worked(line) for line in lines] == [[5, 1, 1, 0], [5, 0, 0, 0]] and same(answer[4], []), [tails(lines), answer[4]])
    node.stop()
    c.check("11", "(looked up in the stopped node's store) the node stores no item. It remembers the ids of the five it has "
                  "stored, and beside them two ids an old-version node gave: the one that came with an item it took, and the one "
                  "it was offered for an item it no longer holds",
            node.rows("SELECT COUNT(*) FROM items") == [(0,)] and node.rows("SELECT COUNT(*) FROM remembered") == [(5,)]
            and given_ids() == both, [node.rows("SELECT COUNT(*) FROM items"), node.rows("SELECT COUNT(*) FROM remembered"), len(given_ids())])
    mark = again(150 * DAY, ("remembered",))
    line = node.wait_log(its_rounds, NEXT_ROUND, mark)
    session, answer = dev.hello(node)
    got = [sorted(session.pull(X)[0][1]), session.pull()[0][1]]
    session.close()
    c.check("10", "an id an old-version node gave is forgotten with its item's own id, 180 days after the item arrived. The ids the "
                  "node remembers are made 180 days old, and it is started again. Of the five pairs it wants four (not the one in "
                  "the channel nobody is here for) and is handed four items. It takes three in: its own post comes twice, under "
                  "its own id and under the old-version node's, and is stored once. Its device finds the two posts and the Distro "
                  "message waiting",
            worked(line) == [5, 4, 4, 3] and same(sorted(answer[4]), sorted([[X, 2], [club.address, 1]]))
            and same(got, [sorted([theirs, mine]), [their_message]]), [tails([line]), answer[4]])
    session, _ = dev.hello(node)
    mark = len(node.lines)
    session.ask("/channel/subscribe", [Q, False])
    pushed = session.wait_pushes(1, bound=NEXT_ROUND)
    line = node.wait_log("5 offered, 1 wanted, 1 handed over, 1 taken in", NETWORK_BOUND, mark)
    session.close()
    c.check("11", "from a listed old-version node a channel's earlier posts still come, where a peer of this standard offers an "
                  "item once: an old-version node tells everything it holds in every round. The device subscribes to the channel "
                  "nobody was here for. In its next round the node asks for the post it has been offered and has passed over "
                  "since the start, and pushes it to the device",
            same(pushed, [["/channel/delivery", [Q, elsewhere]]]) and its_rounds in line, tails([line]))
    the_end(node, c)
    the_end(lister, c)
    four = sorted([post_id(X, theirs), message_id(their_message), post_id(X, mine), post_id(Q, elsewhere)])
    c.check("11", "(looked up in the stopped node's store) the four items are stored once each, the ids the node remembers are "
                  "theirs, and each of the three ids the old-version node gave is kept beside the item it names",
            sorted(node.rows("SELECT id, stamp IS NULL, worth FROM items")) == [(id, 1, 0) for id in four]
            and sorted(node.rows("SELECT id FROM remembered")) == [(id,) for id in four]
            and given_ids() == sorted(both + [(R2, post_id(Q, elsewhere))]),
            [len(node.rows("SELECT id FROM items")), len(node.rows("SELECT id FROM remembered")), len(given_ids())])


def after_a_round_old(node, peer):
    """Wait for the node's next round with the old-version node to be over, and return the place in
    the node's log after it: what is done from there on meets that node's following round whole."""
    node.wait_rounds(peer, 1, len(node.lines), NEXT_ROUND, old=True)
    return len(node.lines)


# ==============================================================================
# pieces: parts of sections 9 and 11 that need no network
# ==============================================================================

def pieces_run(rig, c, cleanup):
    """Parts of the node's own code, called directly: what a stamp is worth, how the hour of the
    hourly limit is counted, the old form of a byte string, how data that ends in the middle of an
    item is read, what a node wants of a long offer, and the ids the node remembers, at its store
    alone."""
    import types
    sys.path.insert(0, harness.REPO)
    from RNS.vendor import umsgpack
    from rfed import old, peers, stamps
    from rfed import store as stores
    from rfed.settings import Settings, Tier

    # Stamps that LXMF itself made or weighed, for inputs made here as they were made then: posts and
    # propagation stamps in the form today's devices make, weighed by LXMF 1.1.1, and one propagation
    # stamp made by LXMF 1.3.2 in its own form. LXMF 1.3.2 gives worth in 256ths of a bit; the node
    # counts whole bits.
    def made(label, size):
        out, n = b"", 0
        while len(out) < size:
            out += RNS.Identity.full_hash(f"rfed stamps {label} {n}".encode())
            n += 1
        return out[:size]
    known = ["579b2b82eafba45e41f85956f8aa54d2cf0c040717a6f1b61b436bc8831c91ac",
             "733915faaac0e3e1861d158291f9d8db348e7cbd7126c42c189e8afbecf114a6",
             "6f1ec88d745122e77c1be40d5280a95e2d555c9cf7b1f90dc4d94bd34a8ee08a"]
    worths = [stamps.post_worth(RNS.Identity.full_hash(made(f"channel {n}", 16) + made(f"post {n}", 40)), bytes.fromhex(s))
              for n, s in enumerate(known)]
    c.equal("4.2", "what a post's stamp is worth: the node gives three stamps the worth LXMF 1.1.1 gave them (0, 7 and 14), "
                   "the whole part of what LXMF 1.3.2 gives (0.14, 7.14 and 14.96)", worths + [stamps.post_worth(b"", None)], [0, 7, 14, 0])
    known = ["5e01d2fec69050fa277f398572bd44c045430bac9c0cf5f6fa06f94412382d28",
             "9471c090e5eda600b24dae2f1f542db192a88ef7bc7a83dc0fa830e617457007",
             "96b490823fa9a44499cc5004eb15cf99f33b85749eccaeb2d7b7f3bbf31a1818"]
    worths = [stamps.propagation_worth(made(f"message {n}", 150), bytes.fromhex(s)) for n, s in enumerate(known)]
    c.equal("8", "what a propagation stamp is worth, in either form: two that today's devices make, worth 5 and 10 to LXMF "
                 "1.1.1 (LXMF 1.3.2 asked at a cost of 0 says 0.20 and 0.50, the worth of its own form, which it tries first), "
                 "and one LXMF 1.3.2 made in its own form, worth 15.28 to it. A message of 112 bytes or less has no worth, "
                 "as in LXMF", worths + [stamps.propagation_worth(made("short", 112), made("short stamp", 32))], [5, 10, 15, None])

    hour = peers.Allowance(1000, 5000.0)        # 1000 bytes an hour, begun at second 5000 of a clock of the check's own
    steps = [hour.left(5000.0)]
    hour.used += 400
    steps += [hour.left(5000.0 + 3599.9), hour.would_leave(5000.0 + 3599.9), hour.over()]
    steps += [hour.would_leave(5000.0 + 3600.0), hour.began]        # an offer begins no hour
    steps += [hour.left(5000.0 + 3600.0), hour.began]
    hour.used += 1000
    steps += [hour.left(8600.0 + 3599.9), hour.would_leave(8600.0 + 3599.9), hour.over(), hour.left(8600.0 + 9000.0), hour.began]
    c.equal("9.2", "how the hour of the hourly limit is counted: it begins when the node starts; what its hand-overs carry is "
                   "counted until a hand-over is made 3600 seconds or more after it began, and with that hand-over a new hour "
                   "begins. An offer hands nothing over and begins no hour: it holds what a hand-over made at that moment could "
                   "carry. (1000 bytes an hour: 400 are used, and 600 are left 3599.9 seconds in, for a hand-over and for an "
                   "offer, the hour being over at second 8600; at 3600 seconds an offer may hold all 1000 while the hour still "
                   "stands as begun at 5000, and the hand-over made then begins the new one at 8600; used up, nothing is left for "
                   "either until second 12200, and a hand-over long after that begins its hour where it is made)",
            steps, [1000, 600, 600, 8600.0, 1000, 5000.0, 1000, 8600.0, 0, 0, 12200.0, 1000, 17600.0])

    every_byte = bytes(range(256))
    turns = bytes([0xC3]) * 3 + bytes([0x7F, 0x80, 0xBF, 0xC0, 0xC2, 0xC3, 0xFF, 0x00])
    samples = {"nothing": b"", "one byte below 128": b"\x7f", "one byte of 128": b"\x80", "the byte 0xc3": b"\xc3",
               "every byte": every_byte, "15 bytes": every_byte[:15], "16 bytes": every_byte[100:116],
               "65535 bytes": os.urandom(65535), "65536 bytes": os.urandom(65536),
               "bytes around the megabyte it turns at once": os.urandom(old.AT_ONCE - 3) + turns + os.urandom(1000)}
    wrong = [name for name, data in samples.items() if old.integers(data) != umsgpack.packb(list(data))
             or old.as_bytes(umsgpack.unpackb(old.integers(data))) != data]
    c.check("11", "the old form of a byte string, written by the node: a msgpack array with one integer for each byte. For every "
                  f"sample ({', '.join(samples)}) the node writes the same bytes as msgpack does for the list of integers, and "
                  "reads its own writing back", not wrong, wrong)
    not_bytes = {"a bin": b"\x01\x02", "a str": "12", "an integer of 256": [1, 256], "a negative integer": [-1], "a list in it": [[1]],
                 "nil": None, "one byte too few": list(range(15))}
    read = {name: old.as_bytes(value, 16) for name, value in not_bytes.items()}
    c.check("11", f"and what is no array of 16 integers 0 to 255 is not read as an id ({', '.join(not_bytes)})",
            all(got is None for got in read.values()) and old.as_bytes(list(range(16)), 16) == bytes(range(16)), read)
    sizes = [0, 1, 15, 16, 255, 256, 65535, 65536, 100000]
    c.check("9.2", "the node writes the header of the array in its answer to /node/offer itself, since it sends that answer in "
                   f"pieces: for each length ({', '.join(map(str, sizes))}) the header is the one msgpack writes",
            all(peers.array_header(size) == umsgpack.packb([None] * size)[:-size or None] for size in sizes))

    stamp_of, body = os.urandom(32), os.urandom(300)
    one = record(os.urandom(16), stamp_of, body)
    two = record(os.urandom(16), None, b"x")

    def read(data):
        """What the node reads out of a hand-over: (its whole items, whether the data ended with one)."""
        found = list(peers.items_in(io.BytesIO(data)))
        return [item for item in found if item is not None], None not in found
    whole = read(one + two)
    parts = {"in the second item's hash": read((one + two)[:len(one) + 10]),
             "after its stamp length": read((one + two)[:len(one) + 17]),
             "in its length": read((one + two)[:len(one) + 19]),
             "in the first item": read(one[:-1]),
             "in the first item's stamp": read(one[:30])}
    c.check("9.3", "how the data of a hand-over is read out of the file Reticulum hands the node: item by item, with no more than "
                   "one item in memory, and data that ends in the middle of an item gives the whole items before the cut and "
                   "says that it was cut (the hand-over then counts as one with an item that did not pass, and the whole items "
                   "are kept). No data gives no item, and is whole",
            whole == ([(one[:16], stamp_of, body), (two[:16], b"", b"x")], True)
            and parts == {"in the second item's hash": ([(one[:16], stamp_of, body)], False),
                          "after its stamp length": ([(one[:16], stamp_of, body)], False),
                          "in its length": ([(one[:16], stamp_of, body)], False),
                          "in the first item": ([], False), "in the first item's stamp": ([], False)}
            and read(b"") == ([], True), {name: (len(found[0]), found[1]) for name, found in parts.items()})
    import tempfile
    import tracemalloc
    with tempfile.TemporaryFile() as lying:
        lying.write(one + two[:17] + b"\xff\xff\xff\xff" + b"x")
        lying.flush()
        tracemalloc.start()
        found = list(peers.items_in(lying))
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
    c.check("9.3", "an item's length is a peer's word. A hand-over whose second item says it is 4 GB long, with one byte behind "
                   "that, gives the first item and says that the data was cut; the node reads nothing the file does not hold, and "
                   "takes less than a megabyte of memory for it",
            found == [(one[:16], stamp_of, body), None] and peak < 1_000_000, [len(found), peak])
    forms = {"an entry": [[one[:16], two[:16], 0, False]], "no entry": [], "a value of 255 and a Distro message": [[one[:16], two[:16], 255, True]]}
    not_forms = {"nil": None, "three fields": [[one[:16], two[:16], 0]], "five fields": [[one[:16], two[:16], 0, False, 1]],
                 "a hash of 15 bytes": [[one[:15], two[:16], 0, False]], "an id as a str": [[one[:16], "an id", 0, False]],
                 "a negative value": [[one[:16], two[:16], -1, False]], "a value that is a bool": [[one[:16], two[:16], True, False]],
                 "a kind of 1": [[one[:16], two[:16], 0, 1]], "an entry that is a bin": [one[:16] + two[:16]]}
    read = {name: peers.offered(data) for name, data in not_forms.items()}
    c.check("9.2", f"what comes with /node/offer is read as entries only in its own form ({', '.join(forms)}); anything else is "
                   f"data of another form ({', '.join(not_forms)})",
            all(peers.offered(data) == [tuple(entry) for entry in data] for data in forms.values())
            and all(got is None for got in read.values()), {name: got for name, got in read.items() if got is not None})
    given = os.urandom(16)
    old_one = old_record(os.urandom(16), given, body)
    c.check("11", "and an answer of /rfed/get in the same way: one array of integers, hash (16) | id (16) | length (4) | item; cut "
                  "in the middle of an item it gives the whole items before the cut; a bin is not read",
            old.OldRound.items(None, list(old_one + old_one)) == ([(old_one[:16], given, body)] * 2, True)
            and old.OldRound.items(None, list(old_one + old_one[:40])) == ([(old_one[:16], given, body)], False)
            and old.OldRound.items(None, old_one) is None and old.OldRound.items(None, []) == ([], True))
    versions = {"a node of this standard": ([b"n", 16, 3, True], 3), "an old-version node": ([b"n", 16, 2], 2),
                "an older one, with two elements": ([b"n", 16], None), "no app_data": (None, None), "a str at its place": ([b"n", 16, "3"], None)}
    c.check("9.1", "the version a link announce tells is position 2 of its app_data, an integer; anything else tells none, and "
                   f"makes no peer ({', '.join(versions)})",
            all(peers.version_of(umsgpack.packb(said) if said is not None else None) == want for said, want in versions.values()))

    # ---- 10: the ids the node remembers, at its store alone, with a clock of the check's own
    def nobody(device):
        return False
    kept = stores.Store(os.path.join(rig.log.rundir, "pieces-clock.db"), Settings())
    channel_hash, held, given, never = (os.urandom(16) for _ in range(4))
    at = 1000000.0              # the second the item arrives in

    def looks(now):
        """The store at second `now`, after what has outlived its time is forgotten: whether it holds
        the item, whether it remembers the item's id, which of three ids it remembers either way,
        and the item an old-version node's id names."""
        with kept as store:
            store.expire(now, nobody)
            return [store.item(held) is not None, store.remembers(held), sorted(store.remembered_of([held, given, never])) ==
                    sorted([held, given]), store.named(given) == held]
    with kept as store:
        store.put(held, stores.POST, channel_hash, b"a post", None, 0, os.urandom(32), at)
        store.give_id(given, held)
    steps = [looks(at + 30 * DAY - 1), looks(at + 30 * DAY), looks(at + 180 * DAY - 1), looks(at + 180 * DAY)]
    with kept as store:
        store.put(held, stores.POST, channel_hash, b"a post", None, 0, os.urandom(32), at + 180 * DAY)
        again = [store.item(held) is not None, store.remembers(held), sorted(store.remembered_of([held, given, never])) == [held]]
    c.check("10", "the store's own rule, second by second: one second before its 30 days an item is held, and its id and the id an "
                  "old-version node gave it are remembered; at 30 days the item is gone and both ids are still remembered, the "
                  "given one still naming the item's own; so it is one second before 180 days; at 180 days both are forgotten. "
                  "The item can then be stored again, and its own id is remembered anew, without the id that was given",
            steps == [[True, True, True, True], [False, True, True, True], [False, True, True, True], [False, False, False, False]]
            and again == [True, True, True], [steps, again])

    # ---- 9.2: what the node wants of a long offer, with many remembered ids
    settings = Settings(default=Tier(stamp_cost=6, stamp_flexibility=2))
    kept = stores.Store(os.path.join(rig.log.rundir, "pieces-wanted.db"), settings)
    device, here, elsewhere, club_address = (os.urandom(16) for _ in range(4))
    own_ids, given_ids, new_ids = ([os.urandom(16) for _ in range(count)] for count in (300, 150, 560))
    now = time.time()
    with kept as store:
        store.hello(device, now, True)
        store.subscribe(device, here, False)
        store.register(device, club_address)
        for id in own_ids:
            store.put(id, stores.POST, here, b"x", None, 0, id, now)
        for id, item in zip(given_ids, own_ids):
            store.give_id(id, item)
    # 1,000 entries under the device's channel, worth the least a post may be here (6 less 2): the
    # 450 ids the node remembers, either way, scattered among 550 it has never seen.
    mixed = own_ids + given_ids + new_ids[:550]
    mixed = [mixed[(at * 7) % 1000] for at in range(1000)]
    entries = ([(here, id, 4, False) for id in mixed]
               + [(here, id, 4, False) for id in mixed[:100]]                               # offered a second time
               + [(here, new_ids[550], 3, False), (elsewhere, new_ids[551], 9, False)]      # worth too little; a channel nobody is here for
               + [(club_address, new_ids[552], 3, True), (club_address, new_ids[553], 2, True)]     # a Distro message worth LXMF's least, and one below
               + [(here, new_ids[556], 9, True), (club_address, new_ids[557], 9, False)]    # the kind does not fit what the hash is here
               + [(here, new_ids[554], None, None), (elsewhere, new_ids[555], None, None)])         # an old-version node's pairs: neither value nor kind is told
    looked_up = []
    lookup = kept.remembered_of

    def counted(ids):
        looked_up.append(len(ids))
        return lookup(ids)
    kept.remembered_of = counted
    node = types.SimpleNamespace(store=kept, settings=settings,
                                 links=types.SimpleNamespace(holds_link=nobody, together=contextlib.nullcontext),
                                 propagation=types.SimpleNamespace(asks=lambda: (3, 256000)))
    wanted = peers.Peers.wanted(node, entries)
    want = [(here, id, False) for id in mixed if id in new_ids] + [(club_address, new_ids[552], True), (here, new_ids[554], False)]
    c.check("9.2", "what the node wants of a long offer, worked out at its store alone (no network): of 1,108 entries it wants "
                   "the 552 whose ids it does not remember and that its devices are here for at a value that is enough, each as "
                   "the kind its entry gave, in the order they were offered and each once. An entry whose kind does not fit what "
                   "its hash is here is not wanted, and one of an old-version node, which tells no kind, is taken as what its "
                   "hash is here. The 450 ids it remembers are left out, 300 as an item's own id and 150 as an id an old-version "
                   "node gave. It never loads the ids it remembers: it looks the offered ids up, at most "
                   f"{stores.LOOKED_UP_AT_ONCE} in one transaction ({', '.join(map(str, looked_up))} here)",
            wanted == want and len(want) == 552 and len(looked_up) == 3 and max(looked_up) == stores.LOOKED_UP_AT_ONCE
            and sum(looked_up) == 1002, [len(wanted), len(want), looked_up])

    # ---- 9.3: an error of the node's own while it takes a hand-over in, at its store alone
    posts = [f"post {number} of a hand-over the node meets an error in".encode() for number in (1, 2, 3)]
    stamps = [stamp(here, post, at_least=4) for post in posts]
    post_ids = [post_id(here, post) for post in posts]
    fanned, closed, said = [], [], []

    def fanout(store, hash, id, digest, now):
        fanned.append(id)
        if len(fanned) == 2:
            raise OSError("the check has the node's fan-out fail for the second item")
        return []
    held = types.SimpleNamespace(id=b"the link", peer=elsewhere, asked={id: (here, False) for id in post_ids},
                                 link=types.SimpleNamespace(teardown=lambda: closed.append(True)))
    node.channels = types.SimpleNamespace(fanout=fanout)
    node.links.push, node.links.links, node.held_off = (lambda pushes, path, data: None), {held.id: held}, {}
    node.take = lambda *args: peers.Peers.take(node, *args)
    node.keep = lambda *args, **more: peers.Peers.keep(node, *args, **more)
    node.take_in = lambda *args: peers.Peers.take_in(node, *args)
    whole = types.SimpleNamespace(status=RNS.Resource.COMPLETE,
                                  data=io.BytesIO(b"".join(record(here, its_stamp, post) for its_stamp, post in zip(stamps, posts))))
    write = RNS.log
    RNS.log = lambda message, level=RNS.LOG_NOTICE, *more, **named: said.append((level, str(message)))
    try:
        peers.Peers._arrived(node, held, whole)
    finally:
        RNS.log = write
    errors = [message for level, message in said if level == RNS.LOG_ERROR]
    with kept as store:
        stored, remembered = [store.item(id) is not None for id in post_ids], [store.remembers(id) for id in post_ids]
    c.check("9.3", "an error of the node's own while it takes a hand-over in, worked out at its store alone: three posts it "
                   "asked for arrive in one hand-over, and the check has the node's fan-out fail for the second. Reticulum "
                   "has told the peer by then that its Resource arrived, so nothing can be answered any more. The node "
                   "writes its error, with the trace. The post it had stored stays stored; the one it failed on is not "
                   "stored or remembered, and the one behind it is not looked at: those two are lost to the node from that "
                   "peer, which has crossed them off. The peer is not held off and its link is not closed: the fault is not "
                   "the peer's",
            len(errors) == 1 and "The node met an error of its own while it took in what peer" in errors[0]
            and "does not offer it again" in errors[0] and "Traceback" in errors[0] and "the node's fan-out fail" in errors[0]
            and stored == [True, False, False] and remembered == [True, False, False] and fanned == post_ids[:2]
            and not node.held_off and not closed, [[error[:160] for error in errors], stored, remembered, len(fanned), closed])

    # ---- 9.2: which Resources that come with no request the node accepts, at its store alone
    partner, began = os.urandom(16), time.time()
    with kept as store:
        store.add_peer(partner, began)
    node.blocked = {}
    node._forget = lambda store, now: peers.Peers._forget(node, store, now)
    node._is = lambda store, address, old: peers.Peers._is(node, store, address, old)
    node.knows = lambda address: peers.Peers.knows(node, address)
    node.holds_off = lambda address: peers.Peers.holds_off(node, address)
    advertisement = types.SimpleNamespace(get_data_size=lambda: 1234)

    def asked_on(peer):
        """What the node answers Reticulum for a Resource on a link where it last asked `peer` for items, and what it writes of it."""
        del said[:]
        RNS.log = lambda message, level=RNS.LOG_NOTICE, *more, **named: said.append((level, str(message)))
        try:
            accepted = peers.Peers._accepts(node, types.SimpleNamespace(peer=peer, link="a link of the check's"), advertisement)
        finally:
            RNS.log = write
        return [accepted] + [("error: " if level == RNS.LOG_ERROR else "") + message.split(" is not accepted: ")[1]
                             for level, message in said if " is not accepted: " in message]
    nothing_asked = asked_on(None)
    a_peer = asked_on(partner)
    node.held_off[partner] = time.time() + 60.0
    while_held = asked_on(partner)
    node.held_off[partner] = time.time() - 1.0
    hold_over = asked_on(partner)
    with kept as store:
        store.db.execute("UPDATE peers SET heard = ? WHERE address = ?", (began - 15 * 86400.0, partner))
    forgotten, held_off = asked_on(partner), dict(node.held_off)
    node.knows = lambda address: 1 / 0
    own_error = asked_on(partner)
    c.check("9.2", "which Resources that come with no request the node accepts, worked out at its store alone (Reticulum asks it "
                   "for each piece): none on a link where it has asked for nothing; one on a link where it answered a peer's "
                   "offer with ids; none while that peer is held off, and one again when the hold is over; none once that peer "
                   "is no peer any more (not heard for 14 days with the link held open all that time, which no check over the "
                   "network can wait for); and none when the node meets an error of its own while it is asked, which it "
                   "writes. Each time the node says why, and nobody is held off for a Resource that is not accepted",
            nothing_asked == [False, "the node has asked for nothing on this link"] and a_peer == [True]
            and while_held == [False, f"peer {pretty(partner)} is held off"] and hold_over == [True]
            and forgotten == [False, f"{pretty(partner)}, whose offer the node answered there, is no peer any more"]
            and not held_off and len(own_error) == 2 and own_error[0] is False
            and own_error[1].startswith("error: the node met an error of its own:") and "ZeroDivisionError" in own_error[1],
            [nothing_asked, a_peer, while_held, hold_over, forgotten, held_off, [str(part)[:60] for part in own_error]])


# ==============================================================================
# real: section 11 against a real old-version node
# ==============================================================================

def real_run(rig, c, cleanup):
    """Section 11 against real old-version nodes: the program RFed-rust builds, as it was built on
    this machine, started twice (tests/device.py, RealOldNode).

        an old device -- real-1 --+
                                  +-- fresh, a node of this standard, which lists real-1 -- a scripted peer of this standard
        an old device -- real-2 --+

    No node runs Reticulum's transport, so the two real nodes never hear each other. Each takes
    `fresh` for a peer from the rfed.node announce it hears. The devices of the old protocol are
    scripted from the old node's own test clients (OldDevice). real-1 names `fresh` as its
    secondary node, which is where an old-version node sends /rfed/backup/push. The scripted peer
    of this standard (ScriptedNode) shows what `fresh` offers a node of this standard of the items
    it took from the real node, and hands it one that the real nodes then fetch.
    """
    built = RealOldNode.built()
    c.check("11", f"the old-version node is built on this machine, at {RealOldNode.PROGRAM}", built is not None, built)
    if built is None:
        return
    # The real nodes make no network stamp, as the old-version node in production makes none, and the
    # node of this standard takes in what has none (--take-unstamped, its default), as production's
    # nodes do. So in this run the rig's Reticulum checks no stamp either.
    take_unstamped(cleanup)
    X = channel("real/x")
    real, real2 = RealOldNode(rig, "real-old-1", listens=0), RealOldNode(rig, "real-old-2", listens=1)
    fresh = Node(rig, "real-fresh", joins=[real, real2], loglevel=7).make_identity()
    real.settings(peering=f"  secondary_nodes = {fresh.old.hex()}\n")
    for node in (real, real2):
        cleanup(node.stop)
        node.start("--announce-interval", "0.1")        # it announces every 6 seconds
    # A third Reticulum instance joins real-1 and hears what it announces, unstamped as it is: to one
    # that has just joined, a real node sends the announce of each of its addresses again, one a second.
    listener = Outsider(rig, None, "a listener at real-1", port=real.listens, takes_unstamped=True)
    cleanup(listener.stop)
    fresh.write_settings(SYNC.format(name="fresh", node="", more=listing(real.old)))
    cleanup(fresh.stop)
    fresh.start()

    # ---- the real nodes, and how they are run
    line = fresh.wait_log(f"A round with old-version node {pretty(real.old)} worked", NEXT_ROUND)
    sockets = {node.name: node.sockets() for node in (real, real2)}
    local = all(part.startswith("127.0.0.1:") for held in sockets.values() for socket in held for part in socket.split(" ")[0].split("->"))
    in_folder = all(node.command()[1:] == ["--config", node.folder] and node.folder.startswith(rig.log.rundir + os.sep)
                    for node in (real, real2))
    c.check("11", f"the real old-version nodes of this run are the program as RFed-rust built it on this machine ({built}), started "
                  "twice. Each has a folder of its own under the run's folder, named on its command line, and holds no socket but "
                  "on 127.0.0.1: its listener, the connection of this run's node to it, and its own connection to the rig",
            in_folder and local and all(len(held) >= 3 for held in sockets.values()), sockets)

    # ---- 11: rounds with the listed real node, and with no other
    is_old = logs(fresh, f"Listed peer {pretty(real.old)} is an old-version node: the address is its rfed.node")
    asked = real.wait_lines("[REQ] resolved path='/rfed/offer'", 1)
    c.check("11", "a node of this standard that lists a real node's rfed.node address runs its rounds with it: it asks the network "
                  "for the path, learns from the identity that the address is an rfed.node, links to it, shows no identity, and "
                  "sends /rfed/offer. The real node, which holds nothing yet, answers with the empty list, and the round works. "
                  "(The real node's own log names the request, and that the caller showed no identity)",
            is_old and worked(line) == [0, 0, 0, 0] and len(asked) == 1 and "remote_identity=none" in asked[0], [tails([line]), tails(asked)])
    taken = {node.name: logs(node, f"[sync] new peer: {fresh.old.hex()}") for node in (real, real2)}
    c.check("11", "a real node takes the node of this standard for a peer from its rfed.node announce: each of the two heard that "
                  "announce at the node's start, and says so in its own words (\"[sync] new peer\", with the node's old address)",
            all(taken.values()), taken)

    # ---- the devices of the old protocol, and /rfed/backup/push
    od1, od2 = OldDevice(rig, "an old device at real-1"), OldDevice(rig, "an old device at real-2")
    for device in (od1, od2):
        rig.announce(device.delivery)
    answers = [od1.subscribe(real, X), od2.subscribe(real2, X)]
    c.check("11", "(the old protocol, for what follows) a device of the old protocol subscribes to the channel at each real node: "
                  "/rfed/subscribe, on an identified link to the node's rfed.channel.subscribe, is answered [true, nil]",
            same(answers, [[True, None]] * 2), answers)
    accepted = logs(real, "[backup] backup push accepted by peer", 0, 35.0)
    handed = fresh.when("A caller at the old address hands over what it keeps for its devices")
    c.check("11", "/rfed/backup/push from a real node. real-1 names the node of this standard as its secondary node, and hands it "
                  "its device's subscription on a link to the node's rfed.node. The node answers with the bare true; the real node "
                  "reads that as accepted, and says so", accepted and len(handed) >= 1, [accepted, len(handed)])
    try:
        told = unpack(listener.heard(real.old, 25.0)[0])
    except TestFailure:
        told = None
    listener.stop()
    c.check("11", "a real node announces rfed.node with the app_data [name, channel stamp cost or nil, version]. This build, of "
                  "10-18, says version 1 in three elements; today's node says version 2 in five (section 11). A node of this "
                  "standard reads none of it: it knows an old-version node by its identity, which makes the listed address an "
                  "rfed.node. (Heard by a third Reticulum instance that joined the real node)",
            type(told) is list and len(told) in (3, 5) and told[0] == b"real-old-1" and told[2] in (1, 2)
            and RNS.Destination.hash(real.identity, "rfed", "node") == real.old, told)

    # ---- 11: a real node fetches an item from the node of this standard
    nd = Device("a device of this standard, at fresh")
    sn = subscribe(nd, fresh, X, stay=True)
    marks = {node: len(node.lines) for node in (real, real2, fresh)}
    p1 = b"a post made at the node of this standard"
    p1_id = post_id(X, p1)
    if not same(sn.ask("/channel/publish", [X, p1, stamp(X, p1, at_least=4)]), [True]):
        raise TestFailure("the post was not taken at the node of this standard")
    got = [od1.wait_got(1, NEXT_ROUND), od2.wait_got(1, NEXT_ROUND)]
    fetched = {node.name: [logs(node, f"[sync] {word} 1 blob(s) from {fresh.old.hex()}", marks[node]) for word in ("requesting", "ingested")]
               for node in (real, real2)}
    told = fresh.wait_lines("A caller at the old address asks what the node stores: 1 item(s) are told", 2, marks[fresh])
    gave = fresh.wait_lines("A caller at the old address asks for 1 item(s), and is handed", 2, marks[fresh])
    size = len(old_record(X, p1_id, p1))
    c.check("11", "a real node fetches an item from the node of this standard. A device of this standard publishes a post there. "
                  "Each real node, in its next round, sends /rfed/offer and /rfed/get to the node's rfed.node, on a link with no "
                  f"identity: the node tells its one item and hands it over ({size} bytes: hash, id, length and the post, with no "
                  "stamp). The real node says it requested one item and took one in, and sends it to its own device, in one "
                  "packet to the device's rfed.delivery: the channel hash and the post",
            same(got, [[X + p1]] * 2) and all(all(lines) for lines in fetched.values()) and len(told) == 2 and len(gave) == 2
            and all(f"is handed {size} bytes" in said for said in gave) and same(sn.wait_pushes(1), [["/channel/delivery", [X, p1]]]),
            [[harness.brief(part) for part in each] for each in got] + [fetched, tails(gave)])
    probe = ScriptedNode(rig, "a caller with no identity", old=True)
    sp1, sp2 = probe.link(real), probe.link(real2)
    offers = [session.ask("/rfed/offer", []) for session in (sp1, sp2)]
    gets = [session.ask("/rfed/get", [list(p1_id)]) for session in (sp1, sp2)]
    c.check("11", "what a real node answers is what the node of this standard answers at its old address (the `old` run), byte "
                  "strings as arrays of integers: /rfed/offer one pair [hash, id] for each item, and /rfed/get one array of "
                  "integers, hash (16) | id (16) | length (4) | item. Both real nodes hold the post under the id they were "
                  "handed, which is this standard's id",
            all(pairs_of(offer) == [[X, p1_id]] for offer in offers)
            and all(is_integers(given) and same(old_records(bytes(given)), [[X, p1_id, p1]]) for given in gets),
            [harness.brief(offers[0]), harness.brief(gets[0])])

    # ---- 9.1 and 11: old and new together. A peer of this standard, known from here on
    newer = ScriptedNode(rig, "a scripted peer of this standard")
    mark = len(fresh.lines)
    newer.announce()
    fresh.wait_log(f"Node {pretty(newer.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)

    # ---- 11: the node of this standard fetches an item from the real node it lists
    mark = after_a_round_old(fresh, real.old)
    marks = {node: len(node.lines) for node in (real, real2, fresh)}
    p2 = b"a post made at a real old-version node"
    if not od1.publish(real, X, p2):
        raise TestFailure("the packet with the post could not leave")
    pushed = sn.wait_pushes(2, bound=NEXT_ROUND)[1:]
    took = [said for said in map(worked, fresh.round_lines(real.old, mark, old=True)) if said and said[1]]
    theirs = pairs_of(sp1.ask("/rfed/offer", []))
    r2 = [id for hash, id in theirs if id != p1_id]
    c.check("11", "a node of this standard that lists a real node fetches an item from it. A device of the old protocol publishes "
                  "a post at real-1, in one packet to the node's rfed.channel.publish, and the real node files it under an id of "
                  "its own. In the node's next round the real node offers its 2 items; the node wants the 1 whose id it does not "
                  "remember, is handed it, takes it in, and pushes it to its device",
            took[:1] == [[2, 1, 1, 1]] and same(pushed, [["/channel/delivery", [X, p2]]]) and len(theirs) == 2 and len(r2) == 1
            and r2[0] != post_id(X, p2), [took, [pair[1].hex() for pair in theirs], post_id(X, p2).hex()])
    r2 = r2[0] if r2 else None
    offered, handed = wait_offered(newer, 1), wait_handed(newer, 1)
    c.check("9.1", "old and new together: an item taken from a real old-version node is to offer to every peer of this standard. "
                   "A scripted peer of this standard announced itself before that post was made at real-1. The node offers it "
                   "the post in one entry, [hash, this standard's id, 0, false]: an item from an old-version node has no stamp "
                   "and is worth 0. The peer wants it and is handed it, with no stamp. The node's own post, stored before the "
                   "peer was known, is not offered", same(offered, [[X, post_id(X, p2), 0, False]]) and same(handed, [[X, None, p2]]),
            [harness.brief(offered), harness.brief(handed)])

    # ---- 11: old to new to old
    got2 = od2.wait_got(2, NEXT_ROUND)[1:]
    again = fresh.wait_lines("A caller at the old address asks for 1 item(s), and is handed", 1, marks[fresh])
    theirs2 = pairs_of(sp2.ask("/rfed/offer", []))
    c.check("11", "an item that travels old to new to old keeps its id. real-2, which hears nothing of real-1, fetches the post from "
                  "the node of this standard, which names it at its old address by the id real-1 gave it. Both real nodes then "
                  "hold the post under that one id, and real-2 sends it to its own device",
            same(got2, [X + p2]) and len(again) == 1 and r2 is not None and sorted(theirs2) == sorted(theirs) == sorted([[X, p1_id], [X, r2]]),
            [[harness.brief(part) for part in got2], [pair[1].hex() for pair in theirs2 or []]])

    # ---- 11: what a real node itself sends
    standin = ScriptedNode(rig, "a scripted old-version node", old=True)
    s3, p3 = os.urandom(16), b"a post held by a scripted old-version node"
    standin.offer = [[list(X), list(s3)]]
    standin.items = list(old_record(X, s3, p3))
    counts = [len(od1.got), len(od2.got)]
    mark = len(fresh.lines)
    standin.announce(version=2)
    offered, wanted = standin.wait_asked(2, "/rfed/offer", NEXT_ROUND)[:2], standin.wait_asked(2, "/rfed/get", NEXT_ROUND)[:2]
    forms = all(type(entry[2]) is list and all(is_integers(id, 16) for id in entry[2]) and entry[3] is None for entry in offered + wanted)
    arrived = [od1.wait_got(counts[0] + 1, NEXT_ROUND)[counts[0]:], od2.wait_got(counts[1] + 1, NEXT_ROUND)[counts[1]:]]
    c.check("11", "what a real node itself sends, seen by a scripted old-version node that both real nodes take for a peer from its "
                  "rfed.node announce: on a link with no identity, /rfed/offer with the ids it holds for its devices' channels, "
                  "each an array of 16 integers, and /rfed/get with the ids it wants, in the same form. Each takes the scripted "
                  "node's answers, which are in the forms the node of this standard answers in, files the post under the id it "
                  "was given, and sends it to its device",
            forms and all(sorted(bytes(id) for id in entry[2]) == sorted([p1_id, r2]) for entry in offered)
            and all(same(entry[2], [list(s3)]) for entry in wanted) and same(arrived, [[X + p3]] * 2),
            [harness.brief(offered[0][2]), harness.brief(wanted[0][2]), [len(each) for each in arrived]])
    third = sn.wait_pushes(3, bound=NEXT_ROUND)[2:]
    took = [said for said in map(worked, fresh.round_lines(real.old, mark, old=True)) if said and said[1]]
    c.check("11", "and that post goes on to the node of this standard through the real node it lists: 3 offered, 1 wanted, 1 handed "
                  "over, 1 taken in, and pushed to its device. The scripted old-version node, which only announced itself, is "
                  "left alone by the node, as real-2 is",
            took[:1] == [[3, 1, 1, 1]] and same(third, [["/channel/delivery", [X, p3]]])
            and not fresh.round_lines(standin.address, 0, old=True) and not fresh.round_lines(real2.old, 0, old=True), took)

    # ---- 9 and 11: an item taken from a peer of this standard shows in the answer to /rfed/offer
    offered, handed = wait_offered(newer, 2), wait_handed(newer, 2)
    p4 = b"a post handed over by a peer of this standard"
    counts = [len(od1.got), len(od2.got)]
    mark = len(fresh.lines)
    caller = newer.link(fresh)
    answers = newer.give(caller, [(X, stamp(X, p4, at_least=4), p4, False)])
    caller.close()
    fourth = sn.wait_pushes(4)[3:]
    arrived = [od1.wait_got(counts[0] + 1, NEXT_ROUND)[counts[0]:], od2.wait_got(counts[1] + 1, NEXT_ROUND)[counts[1]:]]
    sp0 = probe.link(fresh)
    told = pairs_of(sp0.ask("/rfed/offer", []))
    sp0.close()
    c.check("11", "old and new together, the other way: an item taken from a peer of this standard shows in the answer to "
                  "/rfed/offer, and the old-version nodes fetch it. The scripted peer offers the node a stamped post and hands "
                  "it over. The node takes it in and pushes it to its device. A caller at its old address is told four items: "
                  "its own two by this standard's ids, and the two it took from the real node by the ids the old-version nodes "
                  "gave. Each real node, in its next round, requests the new one and sends it to its own device",
            same(answers, [[True, [post_id(X, p4)]], "complete"]) and same(fourth, [["/channel/delivery", [X, p4]]])
            and same(arrived, [[X + p4]] * 2) and sorted(told) == sorted([[X, p1_id], [X, r2], [X, s3], [X, post_id(X, p4)]]),
            [harness.brief(answers), len(fourth), [len(each) for each in arrived], [pair[1].hex() for pair in told or []]])
    c.check("9.1", "and the post that came from the scripted old-version node by way of real-1 was offered to the peer of this "
                   "standard as the first was: in the whole run so far the peer was offered the two posts that came from "
                   "old-version nodes, each worth 0 and with no stamp, and was handed both",
            same(offered, [[X, post_id(X, p2), 0, False], [X, post_id(X, p3), 0, False]]) and same(handed, [[X, None, p2], [X, None, p3]]),
            [harness.brief(offered), harness.brief(handed)])
    # The real node offers its four items from here on: the round in which it does so the first time is awaited.
    fresh.wait_log(f"A round with old-version node {pretty(real.old)} worked: 4 offered", NEXT_ROUND + NETWORK_BOUND, mark)

    # ---- 11: nothing is asked for again
    marks = {node: len(node.lines) for node in (real, real2, fresh)}
    counts = [len(od1.got), len(od2.got)]
    later = [worked(said) for said in fresh.wait_rounds(real.old, 2, marks[fresh], 2 * ROUND_WAIT + NETWORK_BOUND, old=True)][:2]
    handed = fresh.when("A caller at the old address hands over what it keeps for its devices")
    time.sleep(max(0.0, handed[-1] + 32.0 - time.time()) if handed else 0.0)    # a refused backup push is sent again after 30 seconds
    requested = {node.name: len(node.log_lines("[sync] requesting")) for node in (real, real2)}
    not_back = len(newer.offered()) == 2 and len(newer.handed()) == 2
    c.check("11", "nothing is asked for a second time, in either direction: in its next two rounds the node is offered the real "
                  "node's 4 items and wants none (it knows two of them by the ids the old-version nodes gave), and the real nodes, "
                  "offered the same four at the node's old address under the ids they hold them by, request nothing more. Over "
                  "the whole run real-1 requested three times (two items of the node's, one of the scripted old-version node's) "
                  "and real-2 four times. No device was sent anything twice. The peer of this standard was offered nothing "
                  "more: not the post it handed over itself (section 9.1). And the backup push, which the real node sent within "
                  "a few seconds of each other (once or twice, by its own doing), is not sent again in the 30 seconds after "
                  "which a real node repeats a push that was refused or not answered",
            later == [[4, 0, 0, 0]] * 2 and requested == {"real-old-1": 3, "real-old-2": 4} and [len(od1.got), len(od2.got)] == counts
            and sn.quiet(4, 0) and not_back and fresh.when("A caller at the old address hands over what it keeps for its devices") == handed
            and handed[-1] - handed[0] < 10.0, [later, requested, counts, len(handed), not_back])

    # ---- 11: nothing is sent with an offer
    lines = fresh.round_lines(real.old, 0, old=True)
    did = [worked(said) for said in lines]
    other = [said for said in lines if worked(said) is None and "no path to it is known" not in said]
    named = real.log_lines("[REQ] resolved path='/rfed/offer'")
    c.check("11", "a round with a real old-version node works with the empty list for the data of /rfed/offer. The node sends "
                  "nothing else with an offer: the `old` run reads the request at a stand-in, which the same code asks. Every "
                  "round of the node with the real node that reached it has worked in this run, the ones in which the node held "
                  "one, two, three and four items for its device's channel among them. And the real node's own log names each "
                  "/rfed/offer it was sent, each from a caller that showed no identity",
            not other and [2, 1, 1, 1] in did and [3, 1, 1, 1] in did and did.count([4, 0, 0, 0]) >= 2
            and len(named) >= len([said for said in did if said]) and all("remote_identity=none" in said for said in named),
            [tails(other), [said for said in did if said and said[0]], len(named)])

    # ---- an observation: the real node's own rfed.link
    try:
        link_address = RNS.Destination.hash(real.identity, "rfed", "link")
        rig.finds(link_address, "real-1's rfed.link")
        real.hash = link_address
        caller = ScriptedNode(rig, "a caller of this standard").link(real)
        answer = caller.ask("/node/offer", [])
        caller.close()
        c.note("11", "the real node's own rfed.link, asked /node/offer by a caller that shows an identity (this build has that "
                     "address and that path; no check of the standard, an observation for the report)", harness.brief(answer))
    except TestFailure as e:
        c.note("11", "the real node's own rfed.link could not be asked /node/offer", e)
    real.hash = real.old

    for session in (sp1, sp2, sn):
        session.close()
    fresh.stop()
    c.check("11", "(looked up in the stopped node's store) the node of this standard holds its own post and the one the peer of "
                  "this standard handed it, each with its stamp, and the two posts it took from the real node with no stamp and "
                  "worth 0, each under the id this standard gives it and with the id the old-version node gave kept beside it. "
                  "Its peers are the real node it lists and the scripted peer of this standard, and nothing is still to offer. "
                  "Nothing of the backup push is kept: the one subscription in its store is its own device's",
            sorted(fresh.rows("SELECT id, stamp IS NULL, worth > 0 FROM items"))
            == sorted([(p1_id, 0, 1), (post_id(X, p2), 1, 0), (post_id(X, p3), 1, 0), (post_id(X, p4), 0, 1)])
            and sorted(fresh.rows("SELECT given, item FROM given_ids")) == sorted([(r2, post_id(X, p2)), (s3, post_id(X, p3))])
            and sorted(fresh.rows("SELECT address, old FROM peers")) == sorted([(real.old, 1), (newer.address, 0)])
            and fresh.rows("SELECT COUNT(*) FROM to_offer") == [(0,)]
            and fresh.rows("SELECT count(*) FROM subscriptions") == [(1,)] and fresh.rows("SELECT count(*) FROM devices") == [(1,)],
            [fresh.rows("SELECT hex(id), stamp IS NULL, worth FROM items"), fresh.rows("SELECT hex(given) FROM given_ids"),
             fresh.rows("SELECT hex(address), old FROM peers")])

    # ---- 10 and 11: what the node has let go of, and a real node that still offers it
    for table in ("items", "remembered"):
        fresh.age(30 * DAY + 60, only=table)
    counts, requested = [len(od1.got), len(od2.got)], {node.name: len(node.log_lines("[sync] requesting")) for node in (real, real2)}
    mark = len(fresh.lines)
    fresh.start()
    lines = fresh.wait_lines(f"A round with old-version node {pretty(real.old)} worked: ", 2, mark, 2 * NEXT_ROUND)
    session, answer = nd.hello(fresh)
    session.close()
    asked = fresh.wait_lines("A caller at the old address asks what the node stores: 0 item(s) are told", 1, mark, NEXT_ROUND)
    c.check("11", "an item the node has let go of after its 30 days is not taken again from a real old-version node. What the node "
                  "stores is made 30 days old, and the node is started again: it holds none of its four posts. The real node "
                  "still offers the four, two of them under ids of old-version nodes' making, and in its next two rounds the "
                  "node wants none: it remembers the ids of the two it stored under this standard's id and the two ids it was "
                  "given. Its device finds nothing waiting. The real nodes, which ask the node at its old address, are told of "
                  "no item and request nothing; their devices are sent nothing more. And no round with the peer of this "
                  "standard begins: nothing is to offer it",
            [worked(line) for line in lines] == [[4, 0, 0, 0]] * 2 and same(answer[4], []) and len(asked) >= 1
            and not fresh.log_lines(f"A round with peer {pretty(newer.address)} begins", mark)
            and [len(od1.got), len(od2.got)] == counts
            and {node.name: len(node.log_lines("[sync] requesting")) for node in (real, real2)} == requested,
            [tails(lines), answer[4], len(asked)])
    the_end(fresh, c)
    hows = [node.stop() for node in (real, real2)]
    c.check("11", "the real nodes stop when the rig tells them to, with exit code 0, and neither wrote a panic",
            all(how.endswith("terminated (0)") for how in hows)
            and not [said for node in (real, real2) for said in node.lines if "PANIC" in said or "panicked" in said], hows)
    c.check("11", "(looked up in the stopped node's store) the node stores no item; it remembers the ids of the four posts, and "
                  "the two ids the old-version nodes gave are kept, each beside the id of the post it names",
            fresh.rows("SELECT COUNT(*) FROM items") == [(0,)]
            and sorted(fresh.rows("SELECT id FROM remembered")) == sorted([(p1_id,), (post_id(X, p2),), (post_id(X, p3),), (post_id(X, p4),)])
            and sorted(fresh.rows("SELECT given, item FROM given_ids")) == sorted([(r2, post_id(X, p2)), (s3, post_id(X, p3))]),
            [fresh.rows("SELECT COUNT(*) FROM items"), fresh.rows("SELECT COUNT(*) FROM remembered"), fresh.rows("SELECT hex(given) FROM given_ids")])


RUNS = {"defaults": defaults, "main": main_run, "no-cost": no_cost, "small": small, "closed": closed, "settings": settings,
        "distros": distros_run, "limits": limits, "peers": peers_run, "chat": chat_run, "three-nodes": three_nodes_run, "both-forms": both_forms_run, "wakes": wakes_run, "bounds": bounds_run, "tries": tries_run, "shared": shared_run,
        "two-wakes": two_wakes_run,
        "backup": backup_run, "backup-ask": backup_ask_run, "requests": requests_run, "vip": vip_run, "sync": sync_run, "step": step_run, "forms": forms_run, "costs": costs_run, "allowance": allowance_run, "handover": handover_run,
        "backup-sync": backup_sync_run, "old": old_run, "pieces": pieces_run, "real": real_run}


def body(args):
    def run_body(log, c, cleanup):
        rig = Rig(log, args.base_port)
        stops = []      # how to stop each node that was started

        def stop_all():
            return [stop() for stop in stops]
        cleanup(stop_all)
        for name in args.only or RUNS:
            log.note(f"---- {name}")
            try:
                RUNS[name](rig, c, stops.append)
            except TestFailure as failure:
                c.check("-", f"{name}: the run reached its end", False, str(failure))
            finally:
                stop_all()      # a run that failed half way leaves no node behind for the next

        def well_formed(answer):
            return (type(answer) is list and len(answer) >= 1 and type(answer[0]) is bool
                    and (answer[0] or (len(answer) == 2 and type(answer[1]) is str)))

        def lxmf_own(answer):
            """An answer of LXMF's /get: a list of ids or of messages, or one of LXMF's error numbers."""
            return type(answer) is int or (type(answer) is list and all(type(part) is bytes for part in answer))
        wrong = [[path, answer] for path, answer in rig.answers
                 if not (well_formed(answer) or (path == "/propagation/get" and lxmf_own(answer)))]
        lxmf = sum(1 for path, answer in rig.answers if path == "/propagation/get" and not well_formed(answer))
        c.check("3.3", f"every answer a device was given is an array that starts with a bool, and every refusal is "
                       f"[false, reason] with the reason a str ({len(rig.answers)} answers; {lxmf} of them are LXMF's own, "
                       f"to /propagation/get: section 8)", not wrong, wrong[:5])
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Stages 1 to 5 of the RFed node, checked against RFed.md.")
    p.add_argument("--base-port", type=int, default=47160,
                   help="the 127.0.0.1 port the rig listens on; a node's own outside interface takes the next one, a stock "
                        "LXMF node the one after, and nodes that join each other the two after that (default %(default)s)")
    p.add_argument("--only", nargs="+", choices=list(RUNS), metavar="RUN", help="run only these: " + ", ".join(RUNS))
    code = harness.run("rfed", body(p.parse_args()))
    os._exit(code)
