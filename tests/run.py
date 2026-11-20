"""Stages 1 to 5 of the RFed node, checked against RFed.md: sections 2 to 11.

    python tests/run.py [--base-port N] [--only RUN ...]

Each check names the section of the standard it proves. The checks drive the
real program (`python -m rfed`) over Reticulum links, as scripted devices and
scripted peers on stock RNS (tests/device.py). Twenty-one runs, each with a
node or more of its own:

    defaults   no settings file: the defaults of section 10, and LXMF's own.
               No stamp is asked until the operator sets a cost: a node with
               nothing set, with a VIP device listed and nothing else, and
               with a cost for each tier
    main       most of sections 2, 3 and 4, and the lifetimes of section 10:
               the 30 days of a post, and the 180 days its id is remembered
    no-cost    a node that asks no stamp; the default queue and page limits
    small      small limits: the tier's settings and the storage limit; what
               the store dropped to make room is taken from no one again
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
    wakes      section 6: relays, the table of 6.1 in every state, the wake
               straight to a device and through a stand-in for a push bridge
               (tests/bridge.py), no path, and a relay's year
    bounds     the two bounds at which Distro Sync wakes (section 5.5)
    backup     section 7: a home node and a backup node. The silent
               registration in every row of the table of 6.1, the hello that
               makes it active with `since`, the hello that makes it silent
               again, the app of 7.3 with its home node going down and coming
               back, and a silent registration's lifetimes
    vip        section 10: the VIP tier beside the default tier, each of the
               six settings, and position 6 of the hello's answer
    sync       section 9 between three nodes in a chain: a listed peer and
               peers found by their announces, items passed on from node to
               node and fanned out, wakes for them, restarts, an item one
               node has let go of and a peer still offers, a peer that has
               stopped
    forms      section 9 with one node and scripted peers: who is answered,
               the forms of the two requests, what a node wants, what it
               takes in and what does not pass, the rounds and their waits,
               and forgetting a peer
    costs      sections 9.2 and 9.3 between three nodes that ask different
               costs
    allowance  the two limits of section 9.2, and `from_static_only`
    backup-sync  section 7 with node peer sync: what a backup node has of a
               device's channels and Distros
    old        section 11 with scripted stand-ins for old-version nodes, a
               listed address that is neither kind of node's, and the ids an
               old-version node gave after their items are gone
    pieces     parts of sections 9, 10 and 11 that need no network
    real       section 11 with two real old-version nodes (the built `rfed`
               of RFed-rust), each with a data folder of its own under the
               run's folder and interfaces on 127.0.0.1 alone. Where that
               program is not built, the run's first check fails and the
               rest of it is left out

Run it on a machine where nothing else uses the ports (the base port and the
four after it). It starts Reticulum instances that reach only 127.0.0.1, and
stops every one of them at its end.

tests/measure.py is not a check: it measures what a round of node peer sync
costs at stores of 1,000, 10,000 and 100,000 items, and what working out what
a node wants costs against 600,000 remembered ids.
"""

import argparse
import base64
import math
import os
import sqlite3
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import RNS

import harness
from device import (MARK, QUIET, Alias, Bridge, Device, Distro, Node, OldDevice, Outsider, Peer, RealOldNode, Rig, ScriptedNode, Session,
                    channel, is_integers,
                    lxmf_app_data, message_id, old_record, old_records, post_hash, post_id, pn_stamp, pn_stamp_value, record, records,
                    stamp, stamp_value, synced, transient_id, unpack, upload, upload_at_lxmf, wake_id)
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
    c.check("10", "a node with no settings has 100 MB for one answer of node peer sync and 1000 MB for all answers of an hour, "
                  "lists no peer, and takes the nodes it hears for its peers",
            len(told) == 1 and "0 peer(s) listed. One answer carries up to 100 MB, all answers of an hour 1000 MB" in told[0], told)
    lxmf_defaults(node, c)
    mine = [entry for entry in rig.heard[first:] if entry[1] == node.hash]
    c.check("2", "the default announce interval is long: one announce of the node's rfed.link was heard in all that time", len(mine) == 1,
            f"{len(mine)} heard")

    # ---- with no cost set, what a peer offers and hands over
    reader = subscribe(Device("reader"), node, X, stay=True)
    peer = ScriptedNode(rig, "a peer of the node with no settings")
    bare, weak = b"a post a peer holds, with no stamp", b"a post a peer holds, its stamp worth exactly 1"
    stock = {post_id(X, bare): record(X, None, bare), post_id(X, weak): record(X, stamp(X, weak, exactly=1), weak)}
    peer.offer = [[X, post_id(X, bare), 0], [X, post_id(X, weak), 1]]
    peer.items = lambda ids: b"".join(stock[id] for id in ids)
    mark = len(node.lines)
    peer.announce()
    line = node.wait_rounds(peer.address, 1, mark)[0]
    get = peer.wait_asked(1, "/node/get")[0]
    c.check("9.2", "with no cost set a post is wanted from a peer whatever it is worth: a peer offers two posts of a channel a device "
                   "subscribes to here, one worth 0 and one worth 1, and the node asks for both",
            same(get[2], [post_id(X, bare), post_id(X, weak)]), harness.brief(get[2]))
    pushed = reader.wait_pushes(2)
    c.check("9.3", "and a post with no stamp is taken from a peer: both are taken in, and pushed to the device",
            worked(line) == [2, 2, 2, 2]
            and same(sorted(pushed), sorted([["/channel/delivery", [X, bare]], ["/channel/delivery", [X, weak]]])), [tails([line]), pushed])
    peer.offer = REFUSES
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
    """A node with no settings: LXMF's own defaults, which no RFed setting touches (sections 8 and 10)."""
    said = lxmf_says(propagation_address(node))
    c.check("8", "with no settings LXMF's own defaults stand: the node's lxmf.propagation announce asks a stamp cost of 16 with a "
                 "flexibility of 3, and takes 256 kB a message", said[3] == 256 and same(said[5][:2], [16, 3]), said)
    home = Distro(node.rig, "defaults")
    one, two = Device("member"), Device("second member")
    session = register(one, node, home, stay=True)
    other = register(two, node, home, stay=True)

    message = one.message_to(RNS.Identity(), "at LXMF's default cost")
    c.equal("8", "LXMF's default cost 16, flexibility 3: an upload with a stamp worth 13 or more is accepted",
            session.ask("/propagation/upload", upload(message, pn_stamp(message, at_least=13))), [True])
    message = one.message_to(RNS.Identity(), "one short of it")
    c.equal("8", "and one with a stamp worth exactly 12 is refused [false, \"stamp_invalid\"]",
            session.ask("/propagation/upload", upload(message, pn_stamp(message, exactly=12))), [False, "stamp_invalid"])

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
            len(told) == 1 and "0 peer(s) listed. One answer carries up to 100 MB, all answers of an hour 1000 MB" in told[0], told)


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
    node = Node(rig, "small", SMALL, loglevel=7)        # log level 7: Reticulum says when it takes in a path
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
    bodies = {post_id(S, body): body for body in (whole, a, never_here)}
    peer.offer = [[S, post_id(S, whole), 0], [S, post_id(S, a), 0], [S, post_id(S, never_here), 0]]
    peer.items = lambda ids: b"".join(record(S, None, bodies[id]) for id in ids)
    mark = len(node.lines)
    peer.announce()
    line = node.wait_rounds(peer.address, 1, mark)[0]
    get = peer.wait_asked(1, "/node/get")[0]
    pushed = watcher.wait_pushes(6)[5:]
    wakes = napper.alias.wait_wakes(6)[5:]
    c.check("9.2", "an item the node has dropped for the storage limit is wanted from no peer. A peer offers the two posts the store "
                   "let go of to make room, and one the node has never had: the node asks for that one alone, takes it in, and "
                   "hands its device nothing else",
            same(get[2], [post_id(S, never_here)]) and worked(line) == [3, 1, 1, 1]
            and same(pushed, [["/channel/delivery", [S, never_here]]]) and watcher.quiet(6), [harness.brief(get[2]), tails([line]), len(pushed)])
    c.check("10", "and no device is woken for either of the two: the device that holds no link and has a relay and the wake flag "
                  "is sent one wake, for the post that is new here, and no other",
            same(wakes, [[node.hash, post_hash(S, never_here), S]]) and napper.alias.quiet(6, 0), wakes)
    peer.offer = REFUSES
    session, answer = sleeper.hello(node)
    c.equal("3.5", "nothing that waits for a device is lost when the store lets go of it: the device pulls each post whole, the two "
                   "the store has dropped among them (its own queue of 5 dropped its oldest)",
            [answer[4], session.drain(S)], [[[S, 5]], [[[a, b, d], True, True], [[e, never_here], False, True]]])
    the_end(node, c, session)
    dropped = (post_id(S, whole), post_id(S, a))
    c.equal("10", "(in the stopped node's store) the store holds neither of the two posts it dropped, and the node remembers the id "
                  "of each",
            [node.rows("SELECT COUNT(*) FROM items WHERE id IN (?, ?)", dropped),
             node.rows("SELECT COUNT(*) FROM remembered WHERE id IN (?, ?)", dropped)], [[(0,)], [(2,)]])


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
                 "flexibility of 10)", said[2] is True and said[3] == 1300 and same(said[5][:2], [13, 10]), said)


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
    c.check("5.2", "(the announces are made and signed by stock RNS with the Distro's identity: public key, name hash, random hash, "
                   "a ratchet where the address has ratchets as an LXMF address does, signature, app_data)",
            ratchet is True and announce[:64] == club.key and len(announce) == 64 + 10 + 10 + 32 + 64 + len(said)
            and plain_ratchet is False and len(plain_announce) == 64 + 10 + 10 + 64 + len(plain_said), [ratchet, len(announce), len(plain_announce)])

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
    c.check("5.2", "the node sends the announce again each time it announces itself (every 3 seconds here), and an instance that holds "
                   "a path to the address takes in none of the repeats", untouched and repeats >= 2, f"{repeats} repeats in 7 s")
    c.equal("5.2", "(Reticulum holds a path for a week)", RNS.Transport.PATHFINDER_E, 7 * DAY)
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
    mark = len(node.lines)
    node.start()
    c.check("5.2", "started again, the node sends each announce it keeps as it announces itself",
            all(logs(node, f"Sent the announce of Distro {pretty(distro.address)}", mark) for distro, _ in later["announces"]))
    session, answer = fay.hello(node)
    c.equal("3.4", "a push of a Distro message in flight when the node was killed was never confirmed: the message is found queued at "
                   "the next start", [answer[4], session.pull()], [[[F.address, 1]], ([True, [in_flight], False], True)])
    session, answer = quin.hello(node)
    c.equal("10", "a queue entry lives 7 days: after 6 days and 23 hours the Distro message still waits", answer[4], [[Q.address, 1]])
    the_end(node, c, session)

    # ---- 7 days and 1 hour
    node.age(2 * HOUR)
    node.start()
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
    need = 10       # the least a propagation stamp may be worth at either node: LXMF's cost 13 less its default flexibility 3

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
            logs(node, not_given_live(away, "an LXMF message", away.address, "a wake goes to its 1 relay(s)"), mark))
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
    """Sections 6.3 and 6.4: a wake through a push bridge, a device with two relays, and one with none."""
    rig = node.rig
    club = Distro(rig, "wakes/club")
    news = channel("wakes/news")
    bob, both, none, ghost, member = [Device(name) for name in ("bob", "both", "none", "ghost", "member")]
    bob.alias = Alias(rig, "bob's alias")       # it hosts nothing and announces nothing: only the node and the bridge know its wake address
    hosting(node, both, ratchets=True)          # it hosts its wake address, which takes ratchets only, and has a relay through the bridge too
    ghost.alias = Alias(rig, "ghost's alias")   # it registers a relay through the bridge, and no token at the bridge

    # ---- 6.4: the stand-in
    c.equal("6.4", "(the stand-in bridge) a request on a link with no identity is refused [false, \"no_identity\"]",
            [bridge.ask("/register", ["a token", None]), bridge.ask("/unregister", None)], [[False, "no_identity"]] * 2)
    c.equal("6.4", "(the stand-in bridge) a device registers its push token on a link identified with its alias: /register [token, "
                   "environment or nil] is answered [true]",
            [bridge.register(bob.alias, "bob's token", "production"), bridge.register(both.alias, "both's token")], [[True], [True]])
    c.equal("6.4", "(the stand-in bridge) the token is filed under the wake address of the link's identity",
            bridge.child.request("tokens"),
            {bob.alias.address.hex(): ["bob's token", "production"], both.alias.address.hex(): ["both's token", None]})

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
    c.check("6.3", "through a bridge: the node sends the bridge one packet [wake address, id, encrypted wake], and the bridge turns it "
                   "into one push for the token filed under that wake address, with the encrypted wake as base64 under the key rfed",
            type(carried) is list and len(carried) == 3 and carried[0] == bob.alias.address
            and same([push["token"], push["environment"]], ["bob's token", "production"])
            and base64.b64decode(push["payload"]["rfed"]["wake"]) == carried[2], [carried, push])
    c.check("6.3", "id is the first 16 bytes of SHA-256(wake address | message): the push carries it as 32 hex characters under the "
                   "key rfed, and as its collapse id",
            carried[1] == id and push["payload"]["rfed"]["id"] == id.hex() and push["collapse_id"] == id.hex() and len(id.hex()) == 32, push)
    wake = bob.alias.open(push)
    c.equal("6.3", "the wake is encrypted to the alias: a device that hosts nothing and has never announced opens it with its alias "
                   "alone. It names this node's link address, the message's hash, and no channel", wake, [node.hash, hash, None])
    c.check("6.4", "the bridge can read neither the device's address nor what the wake is for: what it is sent holds the wake address, "
                   "the id and the encrypted wake. The Device Address, the Distro Address and the message's hash are nowhere in it, "
                   "and an identity that is not the alias cannot open the wake",
            not any(secret in data for secret in (bob.address, club.address, hash)) and RNS.Identity().decrypt(carried[2]) is None, data)
    straight = both.alias.wait_wakes(1)
    other, other_data, other_size = bridge.wait_push("both's token")
    c.check("6.1", "a wake goes to each of the device's relays: a device with two, one straight and one through the bridge, gets both, "
                   "and both say the same",
            same(straight, [[node.hash, hash, None]]) and same(both.alias.open(other), [node.hash, hash, None])
            and other["collapse_id"] == wake_id(both.alias.address, hash).hex(), [straight, other])
    c.check("6.3", "straight to a wake address that was announced with a ratchet and takes nothing else, the wake arrived: Reticulum "
                   "encrypted the packet to the ratchet. The wake through the bridge is encrypted to the alias's own key, and the "
                   "same device opened it with its alias alone", len(straight) == 1)
    c.check("6.1", "a device with no relay is not woken: the message is queued for it, and the node says why no wake is sent",
            logs(node, not_given_live(none, "a Distro message", club.address, "no wake, the device has no relay"), mark))
    c.check("6.4", "(the stand-in bridge) a wake for an address it holds no token for is dropped",
            bridge.wait_dropped("no token for the wake address", address=ghost.alias.address.hex()) is not None)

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
    c.equal("6.4", "(the stand-in bridge) /unregister nil, on a link identified with the alias, is answered [true]",
            bridge.ask("/unregister", None, bob.alias), [True])
    hand_up(m, member.message_to(club.identity, "for the club again"))
    c.check("6.4", "(the stand-in bridge) and the next wake for that wake address is dropped, while the other device's is pushed",
            bridge.wait_dropped("no token for the wake address", address=bob.alias.address.hex()) is not None
            and bridge.wait_push("both's token") is not None and bridge.no_push("bob's token"))
    written = [push["token"] for push in bridge.written()]
    c.check("6.4", "(the stand-in bridge) it sent each push once: its file holds two pushes for the first token and three for the other",
            written.count("bob's token") == 2 and written.count("both's token") == 3 and len(written) == 5, written)
    both.alias.wait_wakes(3)
    m.close()


def no_path(node, c, cleanup):
    """Section 6.3: with no path, or no key for a bridge yet, the node asks the network and drops the wake."""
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
    first = message_for(nat, "the wake for this one is dropped")
    dropped = logs(node, f"A wake for {pretty(nat.alias.address)} was dropped: no path to the wake address. The network was asked for it", mark)
    learned = logs(node, f"Destination {pretty(nat.alias.address)} is now", mark)
    c.check("6.3", "with no path to the wake address the node sends nothing and drops the wake. The device hosts the address on the very "
                   "connection the node has, where Reticulum itself would have delivered a packet sent without a path (tests/stock.py): "
                   "nothing arrives", dropped and nat.alias.quiet(0))
    c.check("6.3", "the node asks the network for the path: the address's host answers, and the node's Reticulum takes the path in", learned)
    second = message_for(nat, "the wake for this one arrives")
    wakes = nat.alias.wait_wakes(1)
    c.check("6.3", "the next wake goes out, and the dropped one never arrives later: one wake in all, and it names the second message",
            same(wakes, [[node.hash, transient_id(second), None]]) and nat.alias.quiet(1), wakes)
    session, answer = nat.hello(node)
    c.check("6.2", "a device that has only a relay registered stays registered while it holds no link: the node acted on both messages "
                   "for it, and it fetches both", answer[5] == 2 and same(sorted(fetch(session)), sorted([first, second])), answer)
    session.close()

    # ---- through a bridge whose announce the node has not heard
    late = Bridge(rig, node, "late-bridge", announces=False)
    cleanup(late.stop)
    late.found_by_rig()         # the rig alone asks for it: the device has to reach its bridge
    lea.alias = Alias(rig, "lea's alias")
    late.register(lea.alias, "lea's token")
    session, _ = lea.hello(node)
    relay(session, lea.alias, late)
    session.close()
    mark = len(node.lines)
    first = message_for(lea, "dropped: the node does not know the bridge")
    dropped = logs(node, f"A wake for {pretty(lea.alias.address)} was dropped: no path to the bridge {pretty(late.address)}, "
                         f"or no key for it yet. The network was asked", mark)
    learned = logs(node, f"Destination {pretty(late.address)} is now", mark)
    c.check("6.3", "the same for a bridge whose announce the node has not heard: with no path to it and no key for it, the node sends "
                   "nothing and drops the wake", dropped and late.no_push("lea's token"))
    c.check("6.3", "asked, the network gives both: the bridge answers with its announce, which holds its key", learned)
    second = message_for(lea, "arrives through the bridge")
    push, _, _ = late.wait_push("lea's token")
    c.check("6.3", "the next wake goes through the bridge, and the dropped one never arrives later: one push in all, for the second message",
            same(lea.alias.open(push), [node.hash, transient_id(second), None]) and late.no_push("lea's token") and len(late.written()) == 1,
            late.written())

    # ---- a relay whose bridge address is no push bridge's
    odd.alias = Alias(rig, "odd's alias")
    session, _ = odd.hello(node)
    answer = session.ask("/notify/register", [odd.alias.key, nat.alias.address])      # an address the node knows, and no rfed.push
    session.close()
    mark = len(node.lines)
    message_for(odd, "its relay names no bridge")
    c.check("6.3", "(how this build reads a relay whose bridge is an address the node knows that is no rfed.push address: the relay is "
                   "taken, since a bridge need not be known when it is registered, and) the node sends that address nothing",
            same(answer, [True])
            and logs(node, f"A wake for {pretty(odd.alias.address)} was dropped: {pretty(nat.alias.address)} is not the rfed.push "
                           f"address of a push bridge", mark) and nat.alias.quiet(1))
    s.close()
    how = late.stop()
    c.check("node", "the second stand-in bridge stops when it is told to", how.endswith("exited"), how)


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
            logs(node, not_given_live(old, "an LXMF message", old.address, "a wake goes to its 1 relay(s)"), mark))
    rig.pace()          # the rig's Reticulum will answer the node's path request with an announce
    mark = len(node.lines)
    message_for(ren, "the first after the node's restart")
    dropped = logs(node, f"A wake for {pretty(ren.alias.address)} was dropped: no path to the wake address", mark)
    learned = logs(node, f"Destination {pretty(ren.alias.address)} is now", mark)
    second = message_for(ren, "the second after the node's restart")
    wakes = ren.alias.wait_wakes(2)
    c.check("6.3", "(how stock Reticulum has it: a node that is no transport node keeps no paths over a restart) the first wake for a "
                   "relay after the node's restart is dropped and asks the network for the path, and the next one arrives",
            dropped and learned and same(wakes[1], [node.hash, transient_id(second), None]) and ren.alias.quiet(2), wakes)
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
    message_for(ren, "two hours after its hello")
    c.check("10", "a hello renews the device's relays: the device that said hello two hours ago still comes to a wake",
            logs(node, not_given_live(ren, "an LXMF message", ren.address, "a wake goes to its 1 relay(s)"), mark)
            and logs(node, f"A wake for {pretty(ren.alias.address)} was dropped: no path to the wake address", mark))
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
    logs(node, f"A wake for {pretty(zed.alias.address)} left", mark)       # the node has done with that wake before it is stopped
    the_end(node, c, s)
    c.equal("10", "(looked up in the stopped node's store) the whole queue held 3072 entries then, 12 of them that device's",
            [node.rows("SELECT COUNT(*) FROM queue")[0][0], node.rows("SELECT COUNT(*) FROM queue WHERE device = ?", (zed.address,))[0][0]],
            [3072, 12])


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
              logs(node, not_given_live(awake, "a post", L, "a wake goes to its 1 relay(s)"), mark)]
    c.check("7.1", "the state is kept with the device's registration across the node's restart, for a device that holds no link: "
                   "after a restart a post is kept and nothing more for the two silent devices, and queued, with a wake due, for "
                   "the active one", all(states), states)
    c.check("5.2", "a Distro whose only registrations here are silent has its announce kept, and sent again each time the node "
                   "announces itself: the restarted node sent it with its announce at its start",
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

# After a round that worked, the next one starts 10 seconds later (section 9.1). A check that
# waits for what a round brings waits that long, and the 5 seconds everything on the network has.
ROUND_WAIT = 10.0
NEXT_ROUND = ROUND_WAIT + NETWORK_BOUND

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
    """What a round's line says it did: [offered, wanted, handed over, taken in]; None for a round that failed."""
    if " worked: " not in line:
        return None
    said = line.split(" worked: ")[1].split(". The next one")[0]
    if said.endswith("none wanted"):
        return [int(said.split(" offered")[0]), 0, 0, 0]
    return [int(part.split()[0]) for part in said.split(", ")]


def tails(lines):
    return [line.strip()[-150:] for line in lines]


def sync_run(rig, c, cleanup):
    """Three nodes of this standard in a chain: a - b - c. No node runs Reticulum's transport, so a
    and c never hear each other. b lists a. c lists no one, and no one lists c."""
    X, Y = channel("sync/x"), channel("sync/y")
    club = Distro(rig, "sync/club")
    # Log level 7 (a and b): Reticulum says when it takes in a path.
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

    # ---- 9.1: the two ways a node comes to a peer
    lines = b.wait_rounds(a.hash, 2)
    c.check("9.1", "a listed peer needs no announce. b, which lists a and has never heard it, asks the network for the path to a's "
                   "address; the answer is a's announce, and b's round with a follows it at once",
            "no path to it is known" in lines[0] and worked(lines[1]) == [0, 0, 0, 0], tails(lines))
    c.check("9.1", "a node whose version-3 announce is heard becomes a peer: a heard b's announce at b's start, and says so",
            logs(a, f"Node {pretty(b.hash)} announced itself (version 3): it is a peer now"))
    lines = a.wait_rounds(b.hash, 1)
    c.check("9.1", "and a runs its own round with b: a link to b's rfed.link, /node/offer, nothing wanted, closed. It worked",
            worked(lines[0]) == [0, 0, 0, 0], tails(lines))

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
    mark = len(b.lines)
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
    pushed = sh.wait_pushes(3, bound=NEXT_ROUND)
    c.equal("9", "a post, a message for a Distro and a Distro Sync message, made at a, reach a device of b that holds its link: b's "
                 "next round with a brings them, and b pushes each as if a device had handed it in (the Distro Sync message "
                 "without its mark)", sorted(pushed), three)
    b.wait_rounds(a.hash, 1, mark, NEXT_ROUND)
    c.equal("9.2", "that round, as b's log has it: a offered the 4 items it stores, b wanted the 3 its devices are here for, 3 were "
                   "handed over and 3 taken in. The post in a channel none of b's devices subscribes to was not asked for",
            [worked(line) for line in b.round_lines(a.hash, mark) if worked(line) != [0, 0, 0, 0]][:1], [[4, 3, 3, 3]])
    wakes = away.alias.wait_wakes(2)
    below = logs(b, not_given_live(away, "a Distro Sync message", club.address, "no wake, Distro Sync is below its bounds"), mark)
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
    kept = [logs(b, nothing_for(quiet, what, under), mark) for what, under in
            (("a post", X), ("a Distro message", club.address), ("a Distro Sync message", club.address))]
    c.check("9", "for a device of b whose registration is silent they are kept: nothing is pushed, queued or sent (section 7.2), "
                 "though the device has a relay and the wake flag", all(kept) and quiet.alias.quiet(0, 0), kept)
    session, answer = away.hello(b)
    got = [session.pull(X)[0][1], session.pull()[0][1]]
    session.close()
    c.check("9", "the device that held no link finds them waiting at its next hello, and pulls them",
            same(sorted(answer[4]), sorted([[X, 1], [club.address, 2]])) and same(got, [[p1], [m1, s1]]), [answer[4], got])

    # ---- 9.2: a node that has just started
    node_c = Node(rig, "sync-c", SYNC.format(name="c", node="", more=""), joins=[b])
    cleanup(node_c.stop)
    mark = len(b.lines)
    node_c.start()
    far = Device("far, at c")
    sf = register(far, node_c, club, stay=True)
    sf.ask("/channel/subscribe", [X, False])
    refused = b.wait_rounds(node_c.hash, 1, mark)[0]
    refused_at = b.when(f"A round with peer {pretty(node_c.hash)} failed", mark)[0]
    c.check("9.2", "a node that has just started refuses a node whose announce has not reached it. b hears c's first announce, takes c "
                   "for a peer and asks it; c, which has heard nothing of b, answers [false, \"not_a_peer\"]. For b the round was "
                   "refused, and its next one with c is 20 seconds away",
            "/node/offer was refused: not_a_peer. The next one in 20 s" in refused and not node_c.log_lines("is a peer now"),
            tails([refused]))

    # ---- 9.1: a restart
    how = b.stop()
    peers = b.rows("SELECT address, old, wait, failed FROM peers ORDER BY address")
    c.check("9.1", "what a node knows of its peers is kept over a restart (looked up in b's store while b is stopped): the listed "
                   "peer a, with the 10 seconds after a round that worked, and c, known by its announce, with the 20 seconds "
                   "that are running",
            how.endswith("terminated (0)") and same(sorted(peers), sorted([(a.hash, 0, 10.0, 0), (node_c.hash, 0, 20.0, 0)])), [how, peers])
    b.start()
    mark = len(b.lines)
    lines = node_c.wait_rounds(b.hash, 1, 0, NEXT_ROUND)
    c.check("9.2", "b's next announce reaches c (c joins b again within 5 seconds of b's start, and b announces every 6 here), and c "
                   "takes b for a peer. c asks b at once and is answered: b knows c from the one announce of c's, heard before b "
                   "was stopped. c wants the three items its device is here for, and takes them in. So an item goes on from a "
                   "second node to a third",
            logs(node_c, f"Node {pretty(b.hash)} announced itself (version 3): it is a peer now") and worked(lines[0]) == [3, 3, 3, 3],
            tails(lines))
    c.equal("9", "and c pushes them to its device", sorted(sf.wait_pushes(3)), three)
    lines = b.wait_rounds(node_c.hash, 2, mark, 20.0 + NETWORK_BOUND)
    began = b.when(f"A round with peer {pretty(node_c.hash)} failed", mark)[0]
    c.check("9.1", "the wait that was running is kept too: after its restart b comes back to c when the 20 seconds are over, not at its "
                   "start. A node that has been started again holds no paths, so that round ends with a question to the network; "
                   "c's answer ends the wait, and the round after it works",
            19.0 <= began - refused_at <= 20.0 + NETWORK_BOUND and "no path to it is known" in lines[0] and worked(lines[1]) == [3, 0, 0, 0],
            [f"{began - refused_at:.1f} s after the refusal"] + tails(lines))

    # ---- 9.2: it comes back to no node that holds it
    marks = {node: len(node.lines) for node in (a, b, node_c)}
    pairs = [(a, b, 3), (b, a, 4), (b, node_c, 3), (node_c, b, 3)]      # who asks whom, and how many items it is offered
    said = {f"{asks.name} asks {asked.name}": [worked(line) for line in
                                                asks.wait_rounds(asked.hash, 2, marks[asks], 2 * ROUND_WAIT + NETWORK_BOUND)][:2]
            for asks, asked, _ in pairs}
    want = {f"{asks.name} asks {asked.name}": [[offered, 0, 0, 0]] * 2 for asks, asked, offered in pairs}
    c.check("9.2", "an item comes back to no node that holds it: in the next two rounds of each node with each of its peers every item "
                   "is offered again, and none is wanted", said == want, said)
    c.check("9", "no device was handed anything a second time, and none was woken again",
            sh.quiet(3) and sf.quiet(3, 0) and away.alias.quiet(2, 0) and bridge.no_push("bridged's token", 0))

    # ---- 9.2 and 10: an item the node has let go of after its 30 days, and that a peer still offers
    def a_again(seconds, tables):
        """Stop a, make what it keeps in `tables` older, and start it. A node that has been started
        again holds no paths, so the wake address of a's device is announced to it anew. Returns a's
        line count before the start."""
        a.stop()
        for table in tables:
            a.age(seconds, only=table)
        mark = len(a.lines)
        a.start()
        rig.announce(ann.alias.hosted)
        a.learns_path(ann.alias.address, mark)
        return mark

    its_rounds = f"A round with peer {pretty(b.hash)} worked: "
    hosting(a, ann)                 # ann gets a relay at a, straight to its wake address: a wake would reach it
    relay(sa, ann.alias)
    sa.close()
    mark = a_again(30 * DAY + 60, ("items", "remembered"))
    lines = a.wait_lines(its_rounds, 2, mark, 2 * NEXT_ROUND)
    c.check("9.2", "an item a node has let go of after its 30 days is wanted from no peer: the node remembers its id (section 10). "
                   "What a stores is made 30 days old, and a is started again. It holds none of its four items now; b still "
                   "offers the three it took from a, and in a's next two rounds with b none is wanted",
            [worked(line) for line in lines] == [[3, 0, 0, 0]] * 2, tails(lines))
    unwoken = ann.alias.quiet(0, 0)
    session, answer = ann.hello(a)
    session.close()
    c.check("10", "and no device is handed one of them again, or woken for it: a's device, which holds no link and has a relay, is "
                  "sent no wake, and finds nothing waiting at its next hello", unwoken and same(answer[4], []), [unwoken, answer[4]])
    a.stop()
    kept = [a.rows("SELECT COUNT(*) FROM items"), a.rows("SELECT COUNT(*) FROM remembered")]
    c.equal("10", "(looked up in a's store while a is stopped) a stores no item, and remembers the ids of the four it has stored", kept, [[(0,)], [(4,)]])
    mark = a_again(150 * DAY, ("remembered",))
    line = a.wait_log(its_rounds, NEXT_ROUND, mark)
    wakes = ann.alias.wait_wakes(1)
    session, answer = ann.hello(a)
    session.close()
    c.check("10", "an id is forgotten 180 days after its item arrived, and the item is taken again then. The ids a remembers are made "
                  "180 days old, and a is started again: in its next round with b it wants the three that b offers and takes them "
                  "in. Its device is woken once, for the Distro message, and finds the three waiting",
            worked(line) == [3, 3, 3, 3] and same(wakes, [[a.hash, transient_id(m1), None]]) and ann.alias.quiet(1)
            and same(sorted(answer[4]), sorted([[X, 1], [club.address, 2]])), [tails([line]), wakes, answer[4]])
    sh.close()
    sf.close()

    # ---- 9.1: a round with a peer that has stopped
    mark = after_a_round(b, a.hash)
    how = a.stop()
    ended = b.wait_rounds(a.hash, 1, mark, ROUND_WAIT + 15.0 + NETWORK_BOUND)
    began, failed = (b.when(f"A round with peer {pretty(a.hash)} {word}", mark) for word in ("begins", "failed"))
    took = failed[0] - began[0] if began and failed else None
    c.check("9.1", "a round with a peer that has stopped. b still knows the path to a, so its next round opens a link to a; nothing "
                   "answers, and Reticulum gives the link up by its own timeout for a link that does not come up (6 seconds for the "
                   "first hop, and 6 for each hop of the path: 12 here). That report ends the round: it failed, and the next one is "
                   "20 seconds away. The node runs no timer of its own for a round",
            how.endswith("terminated (0)") and "failed: the link: it timed out. The next one in 20 s" in ended[0]
            and took is not None and 10.0 <= took <= 15.0,
            tails(ended[:1]) + [f"{took:.1f} s after the round began" if took is not None else "the round's lines were not found"])
    no_error(a, c)
    for node in (b, node_c):
        the_end(node, c)
    c.equal("9", "(looked up in the stopped nodes' stores) each node holds the three items once, under the same ids, with their stamps",
            [sorted(node.rows("SELECT id, length(stamp) FROM items")) for node in (a, b, node_c)],
            [sorted([(post_id(X, p1), 32), (message_id(m1), 32), (message_id(s1, marked=True), 32)])] * 3)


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
REFUSES = [False, "not_a_peer"]         # what a scripted peer answers when the check is done with it: the node's rounds with it go quiet


def forms_run(rig, c, cleanup):
    """One node, and scripted peers in the rig's own Reticulum (tests/device.py, ScriptedNode): the
    forms of the two requests and their answers, who is answered, what the node wants, what it
    takes in, and its rounds and waits."""
    X, X2, Q = channel("forms/x"), channel("forms/x2"), channel("forms/nobody is here for it")
    club, other = Distro(rig, "forms/club"), Distro(rig, "forms/a Distro no device is registered under")
    dev, vip = Device("dev"), Device("a VIP device")
    listed, ghost = ScriptedNode(rig, "a listed peer"), os.urandom(16)      # `ghost`: a listed address that nothing answers for
    # Log level 7: Reticulum says when it takes in a path.
    node = Node(rig, "forms", FORMS.format(vip=vip.address.hex(), more=listing(listed.address, ghost)), loglevel=7)
    cleanup(node.stop)
    node.start()
    rig.pace()      # the node asks for the path to its listed peer at its start, and the rig's Reticulum answers with an announce
    sd = register(dev, node, club, stay=True)
    for hash in (X, X2):
        sd.ask("/channel/subscribe", [hash, False])
    sv, _ = vip.hello(node)

    def post_of(hash, text, worth):
        body = text.encode()
        return body, stamp(hash, body, exactly=worth)

    def message_of(distro, text, worth, marked=False):
        message = dev.message_to(distro.identity, text)
        return message, pn_stamp((MARK if marked else b"") + message, exactly=worth)

    # ---- 9.2: who is answered
    s = ScriptedNode(rig, "peer s")
    anonymous = s.link(node, identify=False)
    answers = [anonymous.ask("/node/offer", []), anonymous.ask("/node/get", [])]
    anonymous.close()
    c.check("9.2", "a caller that has shown no identity on its link is refused both requests: [false, \"no_identity\"]",
            all_are(answers, [False, "no_identity"]), answers)
    caller = s.link(node)
    stranger = Device("a device, no node").link(node)
    v2 = ScriptedNode(rig, "a node that announces version 2")
    v2.announce(version=2)
    answers = [caller.ask("/node/offer", []), caller.ask("/node/get", []), stranger.ask("/node/offer", []),
               v2.link(node).ask("/node/offer", [])]
    c.check("9.2", "a caller whose identity gives no peer's address is refused [false, \"not_a_peer\"]: a node whose announce has not "
                   "been heard (both requests), a device, and a node whose rfed.link announce tells version 2 (an old-version node "
                   "announces that address too). The node asks none of them anything",
            all_are(answers, REFUSES) and s.quiet(0) and v2.quiet(0, 0), answers)
    stranger.close()
    mark = len(node.lines)
    s.announce()
    took = logs(node, f"Node {pretty(s.address)} announced itself (version 3): it is a peer now", mark)
    first = s.wait_asked(1, "/node/offer")[0]
    answers = [caller.ask("/node/offer", []), caller.ask("/node/get", [])]
    c.check("9.2", "the same caller, on the same link, once its version-3 announce is heard: both requests are answered. A node that "
                   "stores nothing answers /node/offer with the empty list, and /node/get with the empty byte string",
            took and same(answers, [[], b""]), [took, answers])
    c.check("9.1", "and the node runs its first round with the new peer at once: it links to the peer's rfed.link, shows its own "
                   "identity (the address that identity gives is the node's link address), and sends /node/offer with the empty "
                   "list", same(first[2], []) and first[3] == node.hash, first[1:])
    answer = listed.link(node).ask("/node/offer", [])
    asked = listed.wait_asked(1, "/node/offer")
    c.check("9.1", "a listed peer is a peer without an announce: the node asked the network for its path, runs its rounds with it, "
                   "and answers it", same(answer, []) and asked[0][3] == node.hash, [answer, asked[0][1:]])

    # ---- 9.1: an announce that only answers a path request
    answering = ScriptedNode(rig, "a node heard only in answer to a path request")
    mark = len(node.lines)
    answering.announce(path_response=True)
    arrived = logs(node, f"Destination {pretty(answering.address)} is now", mark)
    answer = answering.link(node).ask("/node/offer", [])
    unknown = answering.quiet(0, 2.0) and not node.log_lines(f"Node {pretty(answering.address)} announced itself", mark)
    c.check("9.1", "an announce that answers a path request makes no new peer, as LXMF has it for the peers it finds by itself. A "
                   "node whose version-3 announce reaches the node marked so (the node's Reticulum takes its path in) is no "
                   "peer: the node asks it nothing, and refuses it not_a_peer. (The announce of peer s above, which was not "
                   "marked so, made s a peer at once)", arrived and same(answer, REFUSES) and unknown, [arrived, answer, unknown])

    # ---- 9.2: the forms of the two answers
    post, post_stamp = post_of(X, "a post with a stamp worth 5", 5)
    free = b"a VIP's post, with no stamp"
    message, message_stamp = message_of(club, "a message for the Distro, its stamp worth 4", 4)
    sync, sync_stamp = message_of(club, "a Distro Sync message, its stamp worth 3", 3, marked=True)
    made = [sd.ask("/channel/publish", [X, post, post_stamp]), sd.ask("/propagation/upload", upload(message, message_stamp)),
            sd.ask("/distro/sync", synced(sync, sync_stamp)), sv.ask("/channel/publish", [X, free, None])]
    if not all_are(made, [True]):
        raise TestFailure(f"the items were not taken at the node: {made}")
    ids = [post_id(X, post), message_id(message), message_id(sync, marked=True), post_id(X, free)]
    offer = [[X, ids[0], 5], [club.address, ids[1], 4], [club.address, ids[2], 3], [X, ids[3], 0]]
    pending = caller.send("/node/offer", [])
    c.equal("9.2", "/node/offer is answered with one entry [bin(16) hash, bin(16) id, uint value] for every item the node stores, "
                   "oldest first: a post under its channel with what its stamp is worth (5), a Distro message under the Distro "
                   "Address with what LXMF's propagation stamp is worth (4), a Distro Sync message under the same address with "
                   "the id of the mark and the message together and what its stamp over both is worth (3), and a post that has no "
                   "stamp with 0", pending.wait(), offer)
    unread = {"nil": None, "a str": "what do you hold?", "ids of the wrong length": [b"short"], "5000 ids": [os.urandom(16) for _ in range(5000)]}
    answers = {name: caller.ask("/node/offer", data, bulk=True) for name, data in unread.items()}
    c.check("9.2", "the node reads nothing of what is sent with /node/offer: whatever is sent, the answer is the same "
                   f"({', '.join(unread)}). And the node sends every answer that holds something as a Reticulum Resource",
            all_are(answers, offer) and pending.as_resource, others(answers, offer))
    pending = caller.send("/node/get", [ids[0], os.urandom(16), ids[1], ids[2], ids[3], ids[0]])
    answer = pending.wait()
    c.check("9.2", "/node/get is answered with one bin: the items asked for, one after another, each as hash (16) | stamp length (1) "
                   "| stamp | item length (4, big-endian) | item. A post and a Distro message come with their 32-byte stamps, the "
                   "Distro Sync message with its mark in front, the post without a stamp with stamp length 0. An id the node does "
                   "not hold is left out, and an id asked for twice is handed over once",
            type(answer) is bytes and pending.as_resource
            and same(records(answer), [[X, post_stamp, post], [club.address, message_stamp, message],
                                       [club.address, sync_stamp, MARK + sync], [X, None, free]]), brief_records(answer))
    wrong = {"nil": None, "a str": "everything", "one id, not in a list": ids[0], "an id of 15 bytes": [ids[0][:15]], "a number": [7]}
    answers = {name: caller.ask("/node/get", data) for name, data in wrong.items()}
    c.check("9.2", f"/node/get with data that is no list of 16-byte ids is refused [false, \"invalid\"] ({', '.join(wrong)}); "
                   "and with ids the node does not hold it is answered with the empty byte string",
            all_are(answers, [False, "invalid"]) and same(caller.ask("/node/get", [os.urandom(16)]), b""), others(answers, [False, "invalid"]))

    # ---- 9.2: the node's own two requests, and what it wants
    asked = s.wait_asked(len(s.requests("/node/offer")) + 1, "/node/offer", NEXT_ROUND)[-1]
    c.check("9.2", "the data of the node's own /node/offer is the empty list, also now that it holds four items for its devices' "
                   "channels and Distros: nothing is sent with an offer",
            type(asked[2]) is list and asked[2] == [] and asked[3] == node.hash, asked[1:])
    least, strong = post_of(X, "offered: worth exactly the least", 4), post_of(X, "offered: said to be worth 255", 6)
    low, nobody = post_of(X, "offered: worth one less than the least", 3), post_of(Q, "offered: in a channel nobody is here for", 8)
    m_least, m_low = message_of(club, "offered: worth exactly LXMF's least", 3), message_of(club, "offered: worth one less", 2)
    m_other, m_sync = message_of(other, "offered: for another Distro", 8), message_of(club, "offered: a Distro Sync message", 3, marked=True)
    stock = {post_id(X, least[0]): record(X, least[1], least[0]), post_id(X, strong[0]): record(X, strong[1], strong[0]),
             message_id(m_least[0]): record(club.address, m_least[1], m_least[0]),
             message_id(m_sync[0], marked=True): record(club.address, m_sync[1], MARK + m_sync[0])}
    entries = [[X, post_id(X, least[0]), 4],                    # wanted: a channel a device subscribes to, worth the least (6 less 2)
               [X, post_id(X, low[0]), 3],                      # worth too little
               [Q, post_id(Q, nobody[0]), 8],                   # no device is here for the channel
               [X, ids[0], 5],                                  # held
               [club.address, message_id(m_least[0]), 3],       # wanted: a Distro a device is registered under, worth LXMF's least (13 less 10)
               [club.address, message_id(m_low[0]), 2],         # worth too little
               [club.address, ids[1], 4],                       # held
               [other.address, message_id(m_other[0]), 8],      # no device is registered under the Distro
               [X, post_id(X, strong[0]), 255],                 # wanted
               [X, post_id(X, least[0]), 4],                    # offered a second time
               [club.address, message_id(m_sync[0], marked=True), 3]]       # wanted: a Distro Sync message
    wanted = [entries[0][1], entries[4][1], entries[8][1], entries[10][1]]
    mark, gets = len(node.lines), len(s.requests("/node/get"))
    s.items = lambda ids: b"".join(stock[id] for id in ids)
    s.offer = entries
    get = s.wait_asked(gets + 1, "/node/get", NEXT_ROUND)[-1]
    c.equal("9.2", "what a node wants of an offer, and the form of its /node/get. Of 11 entries it asks for 4, as [bin(16) id, ...] in "
                   "the order they were offered: the entries whose hash is a channel one of its devices subscribes to and whose "
                   "value is its cost less its flexibility or more, and those whose hash is a Distro Address one of its devices is "
                   "registered under and whose value is LXMF's cost less LXMF's flexibility or more. Not: a value one below, a "
                   "channel or a Distro no device is here for, an id it remembers (it holds the item), and an id offered a second "
                   "time", get[2], wanted)
    pushed = sd.wait_pushes(7)[3:]      # its own post, its Distro message and the VIP's post were pushed to it when they were made
    line = node.wait_rounds(s.address, 1, mark)[-1]
    c.check("9.3", "the four are taken in and fanned out: the device that holds its link is pushed the two posts under their channel "
                   "and the two messages, the Distro Sync message without its mark",
            worked(line) == [11, 4, 4, 4]
            and same(sorted(pushed), sorted([["/channel/delivery", [X, least[0]]], ["/lxmf/delivery", m_least[0]],
                                             ["/channel/delivery", [X, strong[0]]], ["/lxmf/delivery", m_sync[0]]])), [tails([line]), pushed])
    line = node.wait_rounds(s.address, 2, mark, NEXT_ROUND)[-1]
    c.check("9.2", "in the next round the peer offers the same 11 again, and the node wants none: it remembers the ids of the four "
                   "now", worked(line) == [11, 0, 0, 0] and sd.quiet(7), tails([line]))
    # An item the node has never stored: no device was here for its channel when it was offered.
    stock[post_id(Q, nobody[0])] = record(Q, nobody[1], nobody[0])
    mark, gets = len(node.lines), len(s.requests("/node/get"))
    sd.ask("/channel/subscribe", [Q, False])
    get = s.wait_asked(gets + 1, "/node/get", NEXT_ROUND)[-1]
    pushed = sd.wait_pushes(8)[7:]
    line = node.wait_rounds(s.address, 1, mark)[-1]
    c.check("9.2", "an item the node has never stored is remembered by no id, and is wanted as soon as a device is here for it. The "
                   "post in the channel nobody was here for has been offered in two rounds and never asked for. The device "
                   "subscribes to that channel: in the next round the node asks for that post alone, takes it in, and pushes it",
            same(get[2], [post_id(Q, nobody[0])]) and worked(line) == [11, 1, 1, 1]
            and same(pushed, [["/channel/delivery", [Q, nobody[0]]]]), [harness.brief(get[2]), tails([line]), pushed])
    s.offer = REFUSES

    # ---- 9.3: what does not pass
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
    # Each: what the case is, the entry the peer offers for it (None: it offers none), the item as it is
    # handed over, the ids that must not be in the store afterwards, and why the node says it does not pass.
    cases = [
        ("a post that was not asked for", None, record(X, extra[1], extra[0]), [post_id(X, extra[0])], "it was not asked for"),
        ("a Distro message that was not asked for (for a Distro a device is registered under, its stamp worth what LXMF asks)",
         None, record(club.address, unasked[1], unasked[0]), [message_id(unasked[0])], "it was not asked for"),
        ("a post whose stamp does not pass (worth 2, where the node asks 6 less 2; the peer offered it as worth 9)",
         [X, post_id(X, weak[0]), 9], record(X, weak[1], weak[0]), [post_id(X, weak[0])], "its stamp is worth 2, and a post needs 4 here"),
        ("a post under another channel's hash: made and stamped for one channel, offered and handed over under another the node "
         "also wants, with the id that hash gives", [X2, post_id(X2, moved[0]), 9], record(X2, moved[1], moved[0]),
         [post_id(X2, moved[0]), post_id(X, moved[0])], f"its stamp is worth {stamp_value(X2, moved[0], moved[1])}, and a post needs 4 here"),
        ("a Distro item that does not begin with the address: a message for another Distro, under this one",
         [club.address, message_id(foreign[0]), 9], record(club.address, foreign[1], foreign[0]), [message_id(foreign[0])],
         "it does not begin with the Distro Address it came under"),
        ("a Distro item with no stamp, where LXMF's cost less its flexibility is 3", [club.address, message_id(bare[0]), 9],
         record(club.address, None, bare[0]), [message_id(bare[0])], "it has no stamp, and LXMF asks 3 here"),
        ("a Distro Sync message whose stamp does not cover the mark", [club.address, message_id(unmarked[0], marked=True), 9],
         record(club.address, unmarked[1], MARK + unmarked[0]), [message_id(unmarked[0], marked=True), message_id(unmarked[0])],
         "its stamp is not worth the 3 LXMF asks here"),
    ]
    absent, present, pushes = [], [], 8
    for number, (what, entry, bad, bad_ids, why) in enumerate(cases, 1):
        good = [post_of(X, f"handed over with case {number}: a good post, {place} it", 4) for place in ("before", "after")]
        peer = ScriptedNode(rig, f"the peer of case {number}")
        peer.offer = [[X, post_id(X, good[0][0]), 4]] + ([entry] if entry else []) + [[X, post_id(X, good[1][0]), 4]]
        peer.items = record(X, good[0][1], good[0][0]) + bad + record(X, good[1][1], good[1][0])
        mark = len(node.lines)
        peer.announce()
        line = node.wait_rounds(peer.address, 1, mark)[0]
        said = node.log_lines(f"An item that peer {pretty(peer.address)} handed over under", mark)
        pushed = sd.wait_pushes(pushes + 2)[pushes:]
        pushes += 2
        requests = len(peer.requests())
        peer.announce()
        goes_on = logs(node, f"Peer {pretty(peer.address)} announced itself. Its last round brought an item that did not pass, so the "
                             f"wait goes on", mark)
        c.check("9.3", f"a peer hands over, between two posts that pass: {what}. It is not fanned out; the other two are, and are "
                       f"kept. The round counts as failed (the next one in 20 seconds), and the peer's announce does not end the wait",
                f"failed: 1 of the 3 item(s) handed over did not pass, 2 taken in. The next one in 20 s" in line
                and len(said) == 1 and f"did not pass: {why}. It is not stored" in said[0]
                and same(sorted(pushed), sorted([["/channel/delivery", [X, good[0][0]]], ["/channel/delivery", [X, good[1][0]]]]))
                and sd.quiet(pushes) and goes_on and peer.quiet(requests, 0), tails([line] + said) + [goes_on])
        peer.offer = REFUSES
        absent += bad_ids
        present += [post_id(X, good[0][0]), post_id(X, good[1][0])]

    # ---- 9.1: rounds and waits
    never, drops, t, waker = (ScriptedNode(rig, f"peer {name}") for name in ("that never answers", "that drops its link", "t", "that wakes"))
    never.offer = None                  # the request is left unanswered
    offered = post_of(X, "offered by the peer that drops its link", 4)
    drops.offer, drops.items = [[X, post_id(X, offered[0]), 4]], None
    drops.on_request = lambda path, link: link.teardown() if path == "/node/get" else None
    t.offer = REFUSES
    mark = len(node.lines)
    for peer in (never, drops, t):
        peer.announce()
    lines = node.wait_rounds(t.address, 2, mark, 20.0 + NETWORK_BOUND)
    at = node.when(f"A round with peer {pretty(t.address)} failed", mark)
    c.check("9.1", "after a round that was refused the wait doubles: the next round with that peer starts 20 seconds later, and when "
                   "that one is refused too, the one after it is 40 seconds away",
            "The next one in 20 s" in lines[0] and "The next one in 40 s" in lines[1] and 19.5 <= at[1] - at[0] <= 22.0,
            tails(lines) + [f"{at[1] - at[0]:.1f} s apart"])
    t.offer = []
    t.announce()
    lines = node.wait_rounds(t.address, 3, mark)
    over = logs(node, f"Peer {pretty(t.address)} announced itself: the wait is over", mark)
    c.check("9.1", "the peer's announce ends the wait: the node's round with it follows within 5 seconds, not after the 40. That "
                   "round works, and a round that works ends the doubling: the next one is 10 seconds away again",
            over and worked(lines[2]) == [0, 0, 0, 0] and "The next one in 10 s" in lines[2], tails(lines[2:]))
    entered, release = threading.Event(), threading.Event()

    def held_back(data):
        entered.set()
        release.wait(NETWORK_BOUND)
        return []
    t.offer = held_back
    if not entered.wait(NEXT_ROUND):
        raise TestFailure("the node's next round with peer t did not come within 15 s")
    ended = node.when(f"A round with peer {pretty(t.address)} worked", mark)[0]
    gap = t.requests("/node/offer")[-1][0] - ended
    c.check("9.1", "after a round that worked, the next one starts 10 seconds later",
            ROUND_WAIT - 0.2 <= gap <= ROUND_WAIT + 1.5, f"its /node/offer arrived {gap:.2f} s after the last round was over")
    links, requests = len(t.links), len(t.requests())
    waker.offer = REFUSES
    waker.announce()                    # the node looks at its peers again: peer t is due, and a round with it is running
    node.wait_rounds(waker.address, 1, mark)
    alone = t.quiet(requests, 1.0) and len(t.links) == links
    release.set()
    lines = node.wait_rounds(t.address, 4, mark)
    c.check("9.1", "one round at a time with a peer: while a round with a peer is open (the peer holds its answer back for a while), "
                   "the node, looking at its peers again, opens no second link to it. The round then ends as usual",
            alone and worked(lines[3]) == [0, 0, 0, 0], [alone, tails(lines[3:])])
    t.offer = REFUSES
    line = node.wait_rounds(never.address, 1, mark, 20.0)[0]
    took = node.when(f"A round with peer {pretty(never.address)} failed", mark)[0] - never.requests()[0][0]
    ends = time.time() + NETWORK_BOUND
    while never.links[0].status != RNS.Link.CLOSED and time.time() < ends:
        time.sleep(0.05)
    c.check("9.1", "a round whose answer never comes is ended by Reticulum's own request timeout, with no timer of the node's: the "
                   f"round counts as failed {took:.1f} s after the request arrived, and the node closes the link",
            "/node/offer was not answered within Reticulum's request timeout. The next one in 20 s" in line and 10.0 <= took <= 14.0
            and never.links[0].status == RNS.Link.CLOSED, tails([line]) + [[link.status for link in never.links]])
    line = node.wait_rounds(drops.address, 1, mark)[0]
    c.check("9.1", "a round whose link drops midway (the peer closes it in place of answering /node/get) is ended by Reticulum's "
                   "report that the link closed, and counts as failed", "failed: the link: the peer closed it. The next one in 20 s" in line,
            tails([line]))
    never.offer = drops.offer = REFUSES
    # Two peers for the last part, heard now: an announce the node has not asked for is held back
    # by its Reticulum for a while after the node has been started again and has asked for many paths.
    early, late = ScriptedNode(rig, "a peer heard early"), ScriptedNode(rig, "a peer whose round worked later")
    mark = len(node.lines)
    early.announce()
    late.announce()
    node.wait_rounds(early.address, 1, mark)
    early.offer = REFUSES               # from now on no round with it works: its announce is the last the node has of it
    node.wait_rounds(late.address, 1, mark)

    # ---- 9.1: the doubling up to an hour, with the rig's clock
    for session in (sd, sv, caller):
        session.close()
    waits = []
    while waits[-2:] != [3600.0, 3600.0] and len(waits) < 14:
        node.stop()
        waits.append(node.rows("SELECT wait FROM peers WHERE address = ?", (ghost,))[0][0])
        node.age(waits[-1], only="peers")       # the wait is over
        mark = len(node.lines)
        node.start()
        node.wait_log(f"A round with peer {pretty(ghost)} failed: no path to it is known", NETWORK_BOUND, mark)
    c.check("9.1", "the doubling goes up to an hour and stays there. A listed address that nothing answers for: each round with it "
                   "ends with a question to the network for its path, and counts as failed. The node is stopped, its peers are "
                   "made as much older as the wait is long, and it is started again, until the wait has been an hour twice: "
                   f"{', '.join(f'{wait:g}' for wait in waits)} seconds",
            waits[0] >= 20.0 and all(after == min(before * 2, 3600.0) for before, after in zip(waits, waits[1:]))
            and waits[-2:] == [3600.0, 3600.0], waits)

    # ---- 9.1: forgetting a peer
    def later(days):
        """Stop the node, make its peers `days` older, start it. Returns its line count before the start."""
        node.stop()
        node.age(days * DAY, only="peers")
        mark = len(node.lines)
        node.start()
        return mark

    def known():
        return [address in [row[0] for row in node.rows("SELECT address FROM peers")] for address in (early.address, late.address)]
    mark = later(10)
    # Started again, the node holds no paths and asks the network for every peer's at once. The
    # rig's Reticulum takes more than three such questions a second, on an interface under two
    # hours old, for a burst. Of the later ones it holds eight at most and drops the rest, and
    # for 45 seconds it drops a further question for an address whose question it dropped (stock
    # RNS 1.5.2, its ingress limit for path requests: REPORT.md). So the check sends this peer's
    # answer itself: its announce, marked as one that answers a path request. It ends the wait
    # and does not count as hearing the peer.
    late.announce(path_response=True)
    node.wait_log(f"A round with peer {pretty(late.address)} worked: ", NETWORK_BOUND, mark)    # 10 days after its announce
    late.offer = REFUSES
    mark = later(3.8)
    node.wait_rounds(listed.address, 1, mark)
    quiet = not node.log_lines("is forgotten", mark)
    node.stop()
    c.check("9.1", "a peer that is not listed is kept while it was heard less than 14 days ago: 13.9 days after its announce the "
                   "node, started again, still has it (looked up in the stopped node's store)", quiet and known() == [True, True], known())
    node.start()
    mark = later(0.3)
    gone = logs(node, f"Peer {pretty(early.address)} is forgotten: not heard for 14 days", mark)
    node.wait_rounds(listed.address, 1, mark)
    node.stop()
    c.check("9.1", "and it is forgotten when it has not been heard for 14 days: 14.2 days after its announce the node says so. The "
                   "other peer announced itself at the same time, and a round with it worked 10 days later: it is kept, so the 14 "
                   "days count from the last announce or the last round that worked", gone and known() == [False, True], [gone, known()])
    node.start()
    mark = later(10)
    gone = logs(node, f"Peer {pretty(late.address)} is forgotten: not heard for 14 days", mark)
    node.wait_rounds(listed.address, 1, mark)
    the_end(node, c)
    c.check("9.1", "that one is forgotten 14.1 days after its last round that worked. A listed peer is never forgotten: after 34 days "
                   "the node has the two addresses its settings list and no other, the one it has never heard among them",
            gone and sorted(row[0] for row in node.rows("SELECT address FROM peers")) == sorted([listed.address, ghost]),
            [gone, node.rows("SELECT hex(address), heard FROM peers")])
    stored, remembered = ([row[0] for row in node.rows(f"SELECT id FROM {table}")] for table in ("items", "remembered"))
    c.check("9.3", "(looked up in the stopped node's store) nothing that did not pass is stored, under any id: not the post under "
                   "either channel's id, and not the Distro Sync message as the plain message either. The posts handed over "
                   f"beside them, {len(present)} in all, are. And the node remembers the ids of what it has stored and no other: "
                   "none of an item that did not pass",
            not [id for id in absent if id in stored] and all(id in stored for id in present) and sorted(remembered) == sorted(stored),
            [len(absent), len(present), len(stored), len(remembered)])


def brief_records(answer):
    try:
        return [harness.brief(part) for part in records(answer)]
    except Exception as error:
        return f"{harness.brief(answer)}: {error}"


# ==============================================================================
# costs: nodes that ask different costs, side by side (sections 9.2 and 9.3)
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


def in_step(pairs, bound=NETWORK_BOUND):
    """Wait until each node of `pairs` has had a round with its peer that worked."""
    for asks, asked in pairs:
        asks.wait_log(f"A round with peer {pretty(asked.hash)} worked", bound)


def taken_in(node, peers, mark):
    """How many items the node's log says it took in, in all its rounds with `peers` from line `mark` on."""
    return sum((worked(line) or [0, 0, 0, 0])[3] for peer in peers for line in node.round_lines(peer.hash, mark))


def costs_run(rig, c, cleanup):
    """Three nodes of this standard, each a listed peer of the other two, that ask different costs:

                 of a post              of a VIP's post        LXMF, of a Distro message
        dear     16, less 3: 13         8, less 2: 6           13, less 5: 8
        mid       8, less 0:  8         0                      13, less 10: 3
        free      0                     -                      13, less 13: 0
    """
    C = channel("costs/c")
    club = Distro(rig, "costs/club")
    vip_dear, vip_mid = Device("a VIP at dear"), Device("a VIP at mid")
    # Each node is given its identity before its first start, so that the other two can list it.
    dear = Node(rig, "costs-dear", listens=0).make_identity()
    mid = Node(rig, "costs-mid", listens=1, joins=[dear]).make_identity()
    free = Node(rig, "costs-free", joins=[dear, mid]).make_identity()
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
    in_step(pairs)
    first = {f"{asks.name} with {asked.name}": tails(asks.round_lines(asked.hash))[:3] for asks, asked in pairs}
    c.check("9.1", "three nodes that list each other, started one after another, come into step with no announce asked of anyone: a "
                   "node whose listed peer is not up yet asks the network for its path and waits; the peer's announce at its start, "
                   "or its answer to that question, ends the wait, and each of the six rounds works",
            all(any(worked(line) for line in asks.round_lines(asked.hash)) for asks, asked in pairs), first)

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
    marks = {node: len(node.lines) for node in nodes}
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
    got = {"free": sorted(sz.wait_pushes(8, bound=NEXT_ROUND)), "dear": sorted(sx.wait_pushes(3, bound=NEXT_ROUND)),
           "mid": sorted(sy.wait_pushes(5))}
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

    # ---- nothing more moves
    took = {node.name: taken_in(node, [peer for peer in nodes if peer is not node], marks[node]) for node in nodes}
    marks = {node: len(node.lines) for node in nodes}
    said = {f"{asks.name} asks {asked.name}": [worked(line) for line in
                                                asks.wait_rounds(asked.hash, 2, marks[asks], 2 * ROUND_WAIT + NETWORK_BOUND)][:2]
            for asks, asked in pairs}
    stores = {dear: 3, mid: 6, free: 8}     # how many items each node stores, and so offers
    c.check("9.2", "what a node wants: only a worth of its own cost less its flexibility, or more. By their own logs the node that "
                   "asks most took in 2 items, the middle one none, and the one that asks none 7. Then nothing moves any more: in "
                   "the next two rounds of each node with each of its peers everything is offered (3, 6 and 8 items) and nothing is "
                   "wanted, though the two that ask a cost are offered, round after round, items their devices are here for",
            took == {"costs-dear": 2, "costs-mid": 0, "costs-free": 7}
            and said == {f"{asks.name} asks {asked.name}": [[stores[asked], 0, 0, 0]] * 2 for asks, asked in pairs}
            and sx.quiet(3, 0) and sy.quiet(5, 0) and sz.quiet(8, 0), [took, said])

    # ---- 9.3: an item with no stamp, handed over by a peer
    peer = ScriptedNode(rig, "a scripted peer of all three")
    bare = at_free.message_to(club.identity, "a Distro message with no stamp")
    plain = b"a post with no stamp, handed over by a peer"
    peer.offer = [[club.address, message_id(bare), 0], [C, post_id(C, plain), 0]]
    peer.items = record(club.address, None, bare) + record(C, None, plain)
    marks = {node: len(node.lines) for node in nodes}
    peer.announce()
    lines = {node.name: node.wait_rounds(peer.address, 1, marks[node])[0] for node in nodes}
    pushed = sorted(sz.wait_pushes(10)[8:])
    c.check("9.3", "an item with no stamp passes only where the cost is 0. A peer offers all three nodes a Distro message and a post, "
                   "each with value 0, and hands them over with stamp length 0 where they are asked for. The node that asks no cost "
                   "of a post, and whose LXMF asks 13 less 13, wants both, takes them in and pushes them. The other two want neither",
            {name: worked(line) for name, line in lines.items()} == {"costs-dear": [2, 0, 0, 0], "costs-mid": [2, 0, 0, 0],
                                                                    "costs-free": [2, 2, 2, 2]}
            and same(pushed, sorted([message(bare), post(plain)])) and sx.quiet(3, 0) and sy.quiet(5, 0),
            [tails(lines.values()), pushed])
    peer.offer = REFUSES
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


# ==============================================================================
# allowance: the two limits of node peer sync, set small, and a node that takes
# only its listed peers (sections 9.1, 9.2 and 10)
# ==============================================================================

ONE_ANSWER, ONE_HOUR = 2000, 7000       # the two limits of this run's node, in bytes
ALLOWANCE = f"\n[storage]\nchannel_transfer_limit_mb = {ONE_ANSWER / 1e6:g}\nchannel_sync_limit_mb = {ONE_HOUR / 1e6:g}\n"


def fetching(node, peer, count, mark, bound):
    """What the node's log says of its first `count` rounds with `peer`, from line `mark` on, in which
    it wanted something: each as [offered, wanted, handed over, taken in]. Fewer when `bound` has passed."""
    ends = time.time() + bound
    while True:
        found = [said for said in map(worked, node.round_lines(peer, mark)) if said and said[1] > 0]
        if len(found) >= count or time.time() > ends:
            return found[:count]
        time.sleep(0.1)


def after_a_round(node, peer):
    """Wait for the node's next round with `peer` to be over. What a check then does falls into the
    10 seconds before the round after it. Returns the node's line count."""
    node.wait_rounds(peer, 1, len(node.lines), NEXT_ROUND)
    return len(node.lines)


def allowance_run(rig, c, cleanup):
    """A node whose answers carry 2000 bytes each and 7000 bytes an hour, and that takes only its
    listed peers: a node of this standard beside it, and a scripted one. The other node listens,
    and this one joins it, so that this one's announce at a restart reaches the other."""
    A, B = channel("allowance/a"), channel("allowance/b")
    listed, unlisted = ScriptedNode(rig, "a listed scripted peer"), ScriptedNode(rig, "a node that is not listed")
    asker = Node(rig, "allowance-asker", listens=0).make_identity()
    small = Node(rig, "allowance", joins=[asker]).make_identity()
    asker.write_settings(SYNC.format(name="asker", node="", more=listing(small.hash)))
    small.write_settings(SYNC.format(name="allowance", node="", more=ALLOWANCE + listing(asker.hash, listed.address, only=True)))
    for node in (asker, small):
        cleanup(node.stop)
        node.start()
    rig.pace()      # the node asks for the path to its listed scripted peer, and the rig's Reticulum answers with an announce
    in_step([(asker, small), (small, asker)])

    # ---- 9.1 and 10: only the listed ones are peers
    said = small.log_lines("Node peer sync:")
    mark = len(small.lines)
    unlisted.announce()
    taken = logs(asker, f"Node {pretty(unlisted.address)} announced itself (version 3): it is a peer now")
    asked = listed.wait_asked(1, "/node/offer")
    answers = [unlisted.link(small).ask("/node/offer", []), listed.link(small).ask("/node/offer", [])]
    c.check("9.1", "a node whose settings say from_static_only takes only the listed nodes for its peers. A node that is not listed "
                   "announces itself with version 3: the node beside this one, which heard the same announce, takes it for a peer; "
                   "this one does not, asks it nothing, and refuses its request [false, \"not_a_peer\"]. Its listed peers it asks "
                   "and answers, one of them a node that has never announced itself",
            taken and not small.log_lines("is a peer now") and unlisted.wait_asked(1, "/node/offer")[0][3] == asker.hash
            and not [entry for entry in unlisted.requests() if entry[3] == small.hash]
            and same(answers, [REFUSES, []]) and asked[0][3] == small.hash, [taken, answers, small.log_lines("is a peer now")])
    c.check("10", "the node says at its start what its settings give it: 2 peers listed, and only they are peers; one answer "
                  f"carries {ONE_ANSWER} bytes, and all answers of an hour {ONE_HOUR}",
            len(said) == 1 and "2 peer(s) listed, and only they are peers. One answer carries up to 0.002 MB, all answers of an "
                               "hour 0.007 MB" in said[0], tails(said))
    unlisted.offer = REFUSES

    # ---- 9.2: what does not fit one answer
    dev, reader = Device("a device at the node"), Device("a device at the node beside it")
    sd = subscribe(dev, small, A, B, stay=True)
    sr = subscribe(reader, asker, A, stay=True)
    used = 0            # the bytes this hour's answers have carried, as the check counts them

    def post_of(hash, text, size):
        body = (text + " " * size)[:size].encode()
        return body, stamp(hash, body, at_least=4)

    def laid_out(hash, post):
        return record(hash, post[1], post[0])

    def publish_all(hash, posts):
        answers = [sd.ask("/channel/publish", [hash, body, its_stamp]) for body, its_stamp in posts]
        if not all_are(answers, [True]):
            raise TestFailure(f"the posts were not taken: {answers}")

    a = [post_of(A, f"post {number} of channel a", 800) for number in range(1, 6)]
    each = len(laid_out(A, a[0]))
    mark = after_a_round(asker, small.hash)
    publish_all(A, a[:3])
    rounds = fetching(asker, small.hash, 2, mark, 2 * ROUND_WAIT + NETWORK_BOUND)
    pushed = sr.wait_pushes(3)
    used += 3 * each
    c.check("9.2", f"what does not fit one answer is left out, and comes in a later round. Three posts of 800 bytes, {each} bytes each "
                   f"as /node/get lays them out, at a node whose answers carry {ONE_ANSWER}: the node beside it wants the three, is "
                   "handed the two oldest, and gets the third in its next round, 10 seconds later",
            rounds == [[3, 3, 2, 2], [3, 1, 1, 1]]
            and same(sorted(pushed[:2]), sorted([["/channel/delivery", [A, a[0][0]]], ["/channel/delivery", [A, a[1][0]]]]))
            and same(pushed[2], ["/channel/delivery", [A, a[2][0]]]), [rounds, len(pushed)])

    # ---- 9.2: an item that does not fit, and the ones after it
    b1, b2 = post_of(B, "the first post of channel b", 1200), post_of(B, "the second post of channel b", 1200)
    tiny, huge = post_of(B, "a small post of channel b", 300), post_of(B, "a post larger than one answer", 2500)
    publish_all(B, [b1, b2, tiny, huge])
    ids = {name: post_id(B, post[0]) for name, post in (("b1", b1), ("b2", b2), ("tiny", tiny), ("huge", huge))}
    caller = listed.link(small)
    answer = caller.ask("/node/get", [ids["b1"], ids["b2"], ids["tiny"]])
    used += len(laid_out(B, b1)) + len(laid_out(B, tiny))
    c.check("9.2", f"an item that does not fit is left out, and the ones after it are still looked at. Asked for items of "
                   f"{len(laid_out(B, b1))}, {len(laid_out(B, b2))} and {len(laid_out(B, tiny))} bytes, the node hands over the first "
                   "and the third: the second would take the answer past its limit, the third does not",
            type(answer) is bytes and same(records(answer), [[B, b1[1], b1[0]], [B, tiny[1], tiny[0]]]), brief_records(answer))
    answers = [caller.ask("/node/get", [ids["huge"]]), caller.ask("/node/get", [ids["huge"], ids["b2"]])]
    used += len(laid_out(B, b2))
    c.check("9.2", f"an item larger than one answer may carry is never handed over ({len(laid_out(B, huge))} bytes, with "
                   f"{ONE_ANSWER} an answer): asked for alone it is answered with the empty byte string; asked for with another, "
                   "the other is handed over", same(answers[0], b"") and same(records(answers[1]), [[B, b2[1], b2[0]]]),
            [harness.brief(answers[0]), brief_records(answers[1])])

    # ---- 9.2 and 11: the hour's limit, for every caller together
    old_caller = ScriptedNode(rig, "a caller at the old address", old=True).link(small)
    answer = old_caller.ask("/rfed/get", [list(ids["tiny"])])
    old_size = len(old_record(B, ids["tiny"], tiny[0]))
    used += old_size
    left = ONE_HOUR - used
    refused = caller.ask("/node/get", [ids["b1"]])
    c.check("9.2", f"the limit of an hour is one for every caller together, the callers at the old address among them (section 11). "
                   f"A caller there is handed an item of {old_size} bytes as /rfed/get lays it out. With it the answers of this hour "
                   f"have carried {used} of their {ONE_HOUR} bytes, and {left} are left: an item of {len(laid_out(B, b1))} bytes "
                   f"is now left out for a peer, though it fits one answer and would have fitted the hour without that caller",
            is_integers(answer) and same(old_records(bytes(answer)), [[B, ids["tiny"], tiny[0]]]) and same(refused, b"")
            and left < len(laid_out(B, b1)) <= left + old_size, [harness.brief(answer), harness.brief(refused), used, left])
    answer = caller.ask("/node/get", [ids["tiny"]])
    used += len(laid_out(B, tiny))
    left = ONE_HOUR - used
    mark = after_a_round(asker, small.hash)
    publish_all(A, a[3:])
    rounds = fetching(asker, small.hash, 2, mark, 2 * ROUND_WAIT + NETWORK_BOUND)
    pushed = sr.wait_pushes(4)[3:]
    over = caller.ask("/node/get", [ids["tiny"]])
    c.check("9.2", f"all peers draw on the one hour. The scripted peer takes a small item more, and {left} bytes are left. Two more "
                   f"posts of {each} bytes are made: the node beside this one wants both and is handed one, the other no longer "
                   f"fits the hour. In its next round it wants that one and is handed nothing; the round works all the same. And "
                   f"the scripted peer, asking for the small item again, is handed nothing either",
            same(records(answer), [[B, tiny[1], tiny[0]]]) and each <= left < 2 * each and rounds == [[9, 2, 1, 1], [9, 1, 0, 0]]
            and same(pushed, [["/channel/delivery", [A, a[3][0]]]]) and same(over, b"") and sr.quiet(4, 0),
            [brief_records(answer), left, rounds, harness.brief(over)])
    said = small.log_lines("left out of the answer")
    c.check("9.2", "the node says each time what it leaves out, and why", len(said) >= 5, tails(said[-3:]))

    # ---- 9.2: a restart begins a new hour
    caller.close()
    old_caller.close()
    sd.close()
    mark = after_a_round(asker, small.hash)     # so that no round falls into the moment the node is away
    how = small.stop()
    small.start()
    rounds = fetching(asker, small.hash, 1, mark, NEXT_ROUND)
    pushed = sr.wait_pushes(5, bound=NEXT_ROUND)[4:]
    c.check("9.2", "how the hour is counted: it begins at the node's start, and is kept in memory, so a node that is started again "
                   "begins a new one. After its restart the node hands over the post that did not fit the last hour, in the next "
                   "round the node beside it runs",
            how.endswith("terminated (0)") and rounds == [[9, 1, 1, 1]] and same(pushed, [["/channel/delivery", [A, a[4][0]]]]),
            [how, rounds])
    sr.close()
    for node in (small, asker):
        the_end(node, c)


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
    in_step([(backup, home), (home, backup)])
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
    mark = after_a_round(backup, home.hash)
    one = makes(1, own=True)
    kept = backup.wait_lines(f"Nothing for {pretty(app.address)}, whose registration is silent", 4, mark, NEXT_ROUND)
    rounds = fetching(backup, home.hash, 1, mark, NEXT_ROUND)
    c.check("7.2", "what is made at the home node while the device's registration at the backup node is silent arrives there by node "
                   "peer sync and is kept. The backup node wants it for the device's channel and Distro, as for those of an active "
                   "registration: in its next round it takes in a post, a Distro message and two Distro Sync messages, one of them "
                   "the device's own. For each it says that it is kept: nothing is queued, pushed or sent, and the device is not woken",
            rounds == [[4, 4, 4, 4]] and len(kept) == 4 and app.alias.quiet(0), [rounds, tails(kept)])

    # ---- 7.2 and 7.3: the home node goes down
    after_a_round(backup, home.hash)        # so that no round of the backup node falls into the moment the home node is away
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
    live = session.wait_pushes(4, bound=NEXT_ROUND)
    c.check("7.1", "while the backup is activated, what node peer sync brings is pushed to the device on the link it holds at the "
                   "backup node. The home node is back; four items are made there, and the backup node's next round brings them: "
                   "it pushes the post, the Distro message and both Distro Sync messages, the device's own among them (section "
                   "5.5). The device has three of them from its home node as well, and knows each by its hash",
            same(sorted(live), deliveries(*two)) and same(sorted(sh.wait_pushes(3)), deliveries(*two[:3])), [len(live), len(sh.pushes)])
    session.close()                         # the backup node's next round is seconds away: it knows by then that the link is gone
    mark = len(backup.lines)
    three = makes(3)
    wakes = app.alias.wait_wakes(2, bound=NEXT_ROUND)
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
    kept = backup.wait_lines(f"Nothing for {pretty(app.address)}, whose registration is silent", 3, mark, NEXT_ROUND)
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
    took_in = logs(node, f"Destination {pretty(stray.address)} is now", mark)
    c.check("11", "an old-version node that announces itself and is not listed is left alone: the node's Reticulum takes its "
                  "announce in, and the node opens no link to it and asks it nothing",
            took_in and stray.quiet(0, 2.0) and not stray.links, [took_in, len(stray.links)])
    # From now on something answers for the listed address that is neither kind of node's, and announces it.
    hosted, linked = RNS.Destination(neither, RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "push"), []
    hosted.set_link_established_callback(linked.append)
    mark = len(node.lines)
    rig.announce(hosted)
    known = logs(node, f"Destination {pretty(misplaced)} is now", mark)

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
    c.check("11", "it does not ask for that id again: in the next round the old-version node offers the same four pairs, the post "
                  "under its random id among them, and the node wants none", worked(line) == [4, 0, 0, 0] and sd.quiet(4, 0), tails([line]))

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
    free = Node(rig, "old-free", COSTS.format(name="free", node="announce_interval_minutes = 0.1\n", cost=0, flexibility=0, vip="",
                                              lxmf=13, more=listing(node.hash)), joins=[node])
    dear = Node(rig, "old-dear", COSTS.format(name="dear", node="", cost=6, flexibility=2, vip="", lxmf=10, more=listing(node.hash)),
                joins=[node])
    at_free, at_dear, at_lister = Device("a device at free"), Device("a device at dear"), Device("a device at lister")
    sessions = {}
    for started, device in ((free, at_free), (dear, at_dear), (lister, at_lister)):
        if started is not lister:
            cleanup(started.stop)
            started.start()
        sessions[started] = register(device, started, club, stay=True)
        sessions[started].ask("/channel/subscribe", [X, False])

    def post(body):
        return ["/channel/delivery", [X, body]]

    def message(body):
        return ["/lxmf/delivery", body]
    everything = sorted([post(mine), message(dm), message(ds), post(theirs), message(their_message)])
    got = {"free": sorted(sessions[free].wait_pushes(5, bound=NEXT_ROUND)), "dear": sorted(sessions[dear].wait_pushes(3, bound=NEXT_ROUND))}
    probe = ScriptedNode(rig, "a peer that asks")
    probe.announce()
    if not logs(node, f"Node {pretty(probe.address)} announced itself (version 3): it is a peer now"):
        raise TestFailure("the node did not take the scripted peer's announce in")
    answer = probe.link(node).ask("/node/offer", [])
    probe.offer = REFUSES
    c.equal("11", "an item taken from an old-version node has no stamp, and is worth 0 to the nodes of this standard: the node's "
                  "/node/offer, to a peer, tells the post and the Distro message it took from the old-version node with value 0 "
                  "and under this standard's ids, beside its own items with what their stamps are worth",
            answer, [own[0] + [5], own[1] + [4], own[2] + [3], [X, post_id(X, theirs), 0], [club.address, message_id(their_message), 0]])
    rounds = [fetching(free, node.hash, 1, 0, NEXT_ROUND), fetching(dear, node.hash, 1, 0, NEXT_ROUND)]
    c.check("11", "so it passes on only to a node that asks no cost. Two nodes of this standard list the node. The one that asks no "
                  "cost of a post, and whose LXMF asks 13 less 13, wants all five items and hands them to its device. The one that "
                  "asks 6 less 2, and whose LXMF asks 13 less 10, wants the three that have stamps, and its device gets those alone",
            rounds == [[[5, 5, 5, 5]], [[5, 3, 3, 3]]] and same(got["free"], everything)
            and same(got["dear"], sorted([post(mine), message(dm), message(ds)])) and sessions[dear].quiet(3, 0),
            [rounds, len(got["free"]), len(got["dear"])])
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
                  "of node's, with no kind noted; not the old-version node that only announced itself",
            sorted(node.rows("SELECT id, stamp IS NULL, worth FROM items WHERE stamp IS NULL"))
            == sorted([(post_id(X, theirs), 1, 0), (message_id(their_message), 1, 0)])
            and node.rows("SELECT given, item FROM given_ids") == [(R, post_id(X, theirs))]
            and sorted(node.rows("SELECT address, old FROM peers")) == sorted([(oldie.address, 1), (free.hash, 0), (dear.hash, 0),
                                                                               (probe.address, 0), (misplaced, None)]),
            [node.rows("SELECT hex(given), hex(item) FROM given_ids"), node.rows("SELECT hex(address), old FROM peers")])
    c.check("11", "(the same, at the node that listed the old address) all five items are there without a stamp and worth 0, the "
                  "Distro Sync message as a plain message under the plain message's id; the ids they were named by at the old "
                  "address are kept: the old-version node's random id of the post, and the marked id of the Distro Sync message",
            sorted(lister.rows("SELECT id, kind, stamp IS NULL, worth FROM items"))
            == sorted([(post_id(X, mine), 0, 1, 0), (message_id(dm), 1, 1, 0), (message_id(ds), 1, 1, 0), (post_id(X, theirs), 0, 1, 0),
                       (message_id(their_message), 1, 1, 0)])
            and sorted(lister.rows("SELECT given, item FROM given_ids"))
            == sorted([(R, post_id(X, theirs)), (message_id(ds, marked=True), message_id(ds))]),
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
    the_end(node, c)
    the_end(lister, c)
    three = sorted([post_id(X, theirs), message_id(their_message), post_id(X, mine)])
    c.check("11", "(looked up in the stopped node's store) the three items are stored once each, the ids the node remembers are "
                  "theirs, and each of the two ids the old-version node gave is kept beside the item it names",
            sorted(node.rows("SELECT id, stamp IS NULL, worth FROM items")) == [(id, 1, 0) for id in three]
            and sorted(node.rows("SELECT id FROM remembered")) == [(id,) for id in three] and given_ids() == both,
            [len(node.rows("SELECT id FROM items")), len(node.rows("SELECT id FROM remembered")), len(given_ids())])


def after_a_round_old(node, peer):
    """`after_a_round`, for the rounds with an old-version node."""
    node.wait_rounds(peer, 1, len(node.lines), NEXT_ROUND, old=True)
    return len(node.lines)


# ==============================================================================
# pieces: parts of sections 9 and 11 that need no network
# ==============================================================================

def pieces_run(rig, c, cleanup):
    """Parts of the node's own code, called directly: how the hour of the hourly limit is counted,
    the old form of a byte string, how an answer that ends in the middle of an item is read, and
    the ids the node remembers, at its store alone."""
    import types
    sys.path.insert(0, harness.REPO)
    from RNS.vendor import umsgpack
    from rfed import old, peers
    from rfed import store as stores
    from rfed.settings import Settings, Tier

    hour = peers.Allowance(1000, 5000.0)        # 1000 bytes an hour, begun at second 5000 of a clock of the check's own
    steps = [hour.left(5000.0)]
    hour.used += 400
    steps += [hour.left(5000.0 + 3599.9)]
    steps += [hour.left(5000.0 + 3600.0), hour.began]
    hour.used += 1000
    steps += [hour.left(8600.0 + 3599.9), hour.left(8600.0 + 9000.0), hour.began]
    c.equal("9.2", "how the hour of the hourly limit is counted: it begins when the node starts; what its answers carry is counted "
                   "until an answer is asked for 3600 seconds or more after it began, and with that answer a new hour begins. "
                   "(1000 bytes an hour: 400 are used, and 600 are left 3599.9 seconds in; at 3600 seconds all 1000 are left and "
                   "the hour begins there; used up, nothing is left until 3600 seconds after that)",
            steps, [1000, 600, 1000, 8600.0, 0, 1000, 17600.0])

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
    c.check("9.2", "the node writes the headers of its answers itself, since it sends them in pieces: for each length "
                   f"({', '.join(map(str, sizes))}) the header of an array and of a bin is the one msgpack writes",
            all(peers.array_header(size) == umsgpack.packb([None] * size)[:-size or None]
                and peers.bin_header(size) == umsgpack.packb(bytes(size))[:-size or None] for size in sizes))

    stamp_of, body = os.urandom(32), os.urandom(300)
    one = record(os.urandom(16), stamp_of, body)
    two = record(os.urandom(16), None, b"x")
    whole = peers.Round.items(None, one + two)
    parts = {"in the second item's hash": peers.Round.items(None, (one + two)[:len(one) + 10]),
             "after its stamp length": peers.Round.items(None, (one + two)[:len(one) + 17]),
             "in the first item": peers.Round.items(None, one[:-1]),
             "in the first item's stamp": peers.Round.items(None, one[:30])}
    c.check("9.2", "how an answer of /node/get is read: item by item, and one that ends in the middle of an item gives the whole "
                   "items before the cut and says that it was cut (the round then counts as failed, and the whole items are "
                   "kept). What is no bin is not read at all",
            whole == ([(one[:16], stamp_of, body), (two[:16], b"", b"x")], True)
            and parts == {"in the second item's hash": ([(one[:16], stamp_of, body)], False),
                          "after its stamp length": ([(one[:16], stamp_of, body)], False),
                          "in the first item": ([], False), "in the first item's stamp": ([], False)}
            and peers.Round.items(None, [1, 2]) is None and peers.Round.items(None, b"") == ([], True),
            {name: (len(found[0]), found[1]) for name, found in parts.items()})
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
    entries = ([(here, id, 4) for id in mixed]
               + [(here, id, 4) for id in mixed[:100]]                         # offered a second time
               + [(here, new_ids[550], 3), (elsewhere, new_ids[551], 9)]       # worth too little; a channel nobody is here for
               + [(club_address, new_ids[552], 3), (club_address, new_ids[553], 2)]    # a Distro message worth LXMF's least, and one below
               + [(here, new_ids[554], None), (elsewhere, new_ids[555], None)])        # an old-version node's pairs: no value is told
    looked_up = []
    lookup = kept.remembered_of

    def counted(ids):
        looked_up.append(len(ids))
        return lookup(ids)
    kept.remembered_of = counted
    node = types.SimpleNamespace(store=kept, settings=settings, links=types.SimpleNamespace(holds_link=nobody),
                                 propagation=types.SimpleNamespace(asks=lambda: (3, 256000)))
    wanted = peers.Peers.wanted(node, entries)
    want = [id for id in mixed if id in new_ids] + [new_ids[552], new_ids[554]]
    c.check("9.2", "what the node wants of a long offer, worked out at its store alone (no network): of 1,106 entries it wants "
                   "the 552 whose ids it does not remember and that its devices are here for at a value that is enough, in the "
                   "order they were offered and each once. The 450 ids it remembers are left out, 300 as an item's own id and "
                   "150 as an id an old-version node gave. It never loads the ids it remembers: it looks the offered ids up, at "
                   f"most {stores.LOOKED_UP_AT_ONCE} in one transaction ({', '.join(map(str, looked_up))} here)",
            wanted == want and len(want) == 552 and len(looked_up) == 3 and max(looked_up) == stores.LOOKED_UP_AT_ONCE
            and sum(looked_up) == 1002, [len(wanted), len(want), looked_up])


# ==============================================================================
# real: section 11 against a real old-version node
# ==============================================================================

def real_run(rig, c, cleanup):
    """Section 11 against real old-version nodes: the program RFed-rust builds, as it was built on
    this machine, started twice (tests/device.py, RealOldNode).

        an old device -- real-1 --+
                                  +-- fresh, a node of this standard, which lists real-1
        an old device -- real-2 --+

    No node runs Reticulum's transport, so the two real nodes never hear each other. Each takes
    `fresh` for a peer from the rfed.node announce it hears. The devices of the old protocol are
    scripted from the old node's own test clients (OldDevice). real-1 names `fresh` as its
    secondary node, which is where an old-version node sends /rfed/backup/push.
    """
    built = RealOldNode.built()
    c.check("11", f"the old-version node is built on this machine, at {RealOldNode.PROGRAM}", built is not None, built)
    if built is None:
        return
    X = channel("real/x")
    real, real2 = RealOldNode(rig, "real-old-1", listens=0), RealOldNode(rig, "real-old-2", listens=1)
    fresh = Node(rig, "real-fresh", joins=[real, real2], loglevel=7).make_identity()
    real.settings(peering=f"  secondary_nodes = {fresh.old.hex()}\n")
    for node in (real, real2):
        cleanup(node.stop)
        node.start("--announce-interval", "0.1")        # it announces every 6 seconds
    # A third Reticulum instance joins real-1 and hears what it announces: to one that has just
    # joined, a real node sends the announce of each of its addresses again, one a second.
    listener = Outsider(rig, None, "a listener at real-1", port=real.listens)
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

    # ---- 11: nothing is asked for again
    marks = {node: len(node.lines) for node in (real, real2, fresh)}
    counts = [len(od1.got), len(od2.got)]
    later = [worked(said) for said in fresh.wait_rounds(real.old, 2, marks[fresh], 2 * ROUND_WAIT + NETWORK_BOUND, old=True)][:2]
    handed = fresh.when("A caller at the old address hands over what it keeps for its devices")
    time.sleep(max(0.0, handed[-1] + 32.0 - time.time()) if handed else 0.0)    # a refused backup push is sent again after 30 seconds
    requested = {node.name: len(node.log_lines("[sync] requesting")) for node in (real, real2)}
    c.check("11", "nothing is asked for a second time, in either direction: in its next two rounds the node is offered the real "
                  "node's 3 items and wants none (it knows two of them by the ids the old-version nodes gave), and the real nodes, "
                  "offered the same three at the node's old address under the ids they hold them by, request nothing more. Over "
                  "the whole run real-1 requested twice (one item of the node's, one of the scripted node's) and real-2 three "
                  "times. No device was sent anything twice. And the backup push, which the real node sent within a few seconds "
                  "of each other (once or twice, by its own doing), is not sent again in the 30 seconds after which a real node "
                  "repeats a push that was refused or not answered",
            later == [[3, 0, 0, 0]] * 2 and requested == {"real-old-1": 2, "real-old-2": 3} and [len(od1.got), len(od2.got)] == counts
            and sn.quiet(3, 0) and fresh.when("A caller at the old address hands over what it keeps for its devices") == handed
            and handed[-1] - handed[0] < 10.0, [later, requested, counts, len(handed)])

    # ---- 11: nothing is sent with an offer
    lines = fresh.round_lines(real.old, 0, old=True)
    did = [worked(said) for said in lines]
    other = [said for said in lines if worked(said) is None and "no path to it is known" not in said]
    named = real.log_lines("[REQ] resolved path='/rfed/offer'")
    c.check("11", "a round with a real old-version node works with the empty list for the data of /rfed/offer. The node sends "
                  "nothing else with an offer: the `old` run reads the request at a stand-in, which the same code asks. Every "
                  "round of the node with the real node that reached it has worked in this run, the ones in which the node held "
                  "one, two and three items for its device's channel among them. And the real node's own log names each "
                  "/rfed/offer it was sent, each from a caller that showed no identity",
            not other and [2, 1, 1, 1] in did and [3, 1, 1, 1] in did and did.count([3, 0, 0, 0]) >= 2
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
    c.check("11", "(looked up in the stopped node's store) the node of this standard holds its own post with its stamp, and the "
                  "two posts it took from the real node with no stamp and worth 0, each under the id this standard gives it and "
                  "with the id the old-version node gave kept beside it. Its one peer is the real node it lists; nothing of the "
                  "backup push is kept: the one subscription in its store is its own device's",
            sorted(fresh.rows("SELECT id, stamp IS NULL, worth > 0 FROM items"))
            == sorted([(p1_id, 0, 1), (post_id(X, p2), 1, 0), (post_id(X, p3), 1, 0)])
            and sorted(fresh.rows("SELECT given, item FROM given_ids")) == sorted([(r2, post_id(X, p2)), (s3, post_id(X, p3))])
            and fresh.rows("SELECT address, old FROM peers") == [(real.old, 1)]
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
                  "stores is made 30 days old, and the node is started again: it holds none of its three posts. The real node "
                  "still offers the three, two of them under ids of old-version nodes' making, and in its next two rounds the "
                  "node wants none: it remembers its own post's id and the two ids it was given. Its device finds nothing "
                  "waiting. The real nodes, which ask the node at its old address, are told of no item and request nothing; "
                  "their devices are sent nothing more",
            [worked(line) for line in lines] == [[3, 0, 0, 0]] * 2 and same(answer[4], []) and len(asked) >= 1
            and [len(od1.got), len(od2.got)] == counts
            and {node.name: len(node.log_lines("[sync] requesting")) for node in (real, real2)} == requested,
            [tails(lines), answer[4], len(asked)])
    the_end(fresh, c)
    hows = [node.stop() for node in (real, real2)]
    c.check("11", "the real nodes stop when the rig tells them to, with exit code 0, and neither wrote a panic",
            all(how.endswith("terminated (0)") for how in hows)
            and not [said for node in (real, real2) for said in node.lines if "PANIC" in said or "panicked" in said], hows)
    c.check("11", "(looked up in the stopped node's store) the node stores no item; it remembers the ids of the three posts, and "
                  "the two ids the old-version nodes gave are kept, each beside the id of the post it names",
            fresh.rows("SELECT COUNT(*) FROM items") == [(0,)]
            and sorted(fresh.rows("SELECT id FROM remembered")) == sorted([(p1_id,), (post_id(X, p2),), (post_id(X, p3),)])
            and sorted(fresh.rows("SELECT given, item FROM given_ids")) == sorted([(r2, post_id(X, p2)), (s3, post_id(X, p3))]),
            [fresh.rows("SELECT COUNT(*) FROM items"), fresh.rows("SELECT COUNT(*) FROM remembered"), fresh.rows("SELECT hex(given) FROM given_ids")])


RUNS = {"defaults": defaults, "main": main_run, "no-cost": no_cost, "small": small, "closed": closed, "settings": settings,
        "distros": distros_run, "limits": limits, "peers": peers_run, "wakes": wakes_run, "bounds": bounds_run,
        "backup": backup_run, "vip": vip_run, "sync": sync_run, "forms": forms_run, "costs": costs_run, "allowance": allowance_run, "backup-sync": backup_sync_run, "old": old_run, "pieces": pieces_run, "real": real_run}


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
