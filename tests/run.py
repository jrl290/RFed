"""Stages 1 to 4 of the RFed node, checked against RFed.md: sections 2 to 8
and section 10.

    python tests/run.py [--base-port N] [--only RUN ...]

Each check names the section of the standard it proves. The checks drive the
real program (`python -m rfed`) over Reticulum links, as scripted devices on
stock RNS (tests/device.py). Thirteen runs, each with a node of its own (two
of them with two):

    defaults   no settings file: the defaults of section 10, and LXMF's own
    main       most of sections 2, 3 and 4, and the lifetimes of section 10
    no-cost    a node that asks no stamp; the default queue and page limits
    small      small limits: the tier's settings and the storage limit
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

Run it on a machine where nothing else uses the ports (the base port and the
two after it). It starts Reticulum instances that reach only 127.0.0.1, and
stops every one of them at its end.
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
from device import (MARK, QUIET, Alias, Bridge, Device, Distro, Node, Outsider, Peer, Rig, Session, channel, lxmf_app_data, post_hash,
                    pn_stamp, pn_stamp_value, stamp, stamp_value, synced, transient_id, unpack, upload, upload_at_lxmf, wake_id)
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
    c.equal("2", "a node with no settings announces [\"rfed\", 16, 3, true]: the default name, the default cost, version 3, and "
                 "backup, which is on by default", unpack(app_data), [b"rfed", 16, 3, True])
    c.equal("2", "the address it announces is rfed.link under its identity", address, RNS.Destination.hash(identity, "rfed", "link"))

    X = channel("defaults")
    session, _ = Device("poster").hello(node)

    def post(n):
        return f"a post at the default cost, number {n}".encode()
    c.equal("4.2", "default tier (cost 16, flexibility 3): a stamp worth exactly 13 is accepted",
            session.ask("/channel/publish", [X, post(1), stamp(X, post(1), exactly=13)]), [True])
    c.equal("4.2", "default tier: a stamp worth exactly 12 is refused [false, \"stamp_invalid\"]",
            session.ask("/channel/publish", [X, post(2), stamp(X, post(2), exactly=12)]), [False, "stamp_invalid"])
    c.equal("4.2", "default tier: a missing stamp is refused [false, \"stamp_invalid\"]",
            session.ask("/channel/publish", [X, post(3), None]), [False, "stamp_invalid"])
    c.equal("10", "allow_notify_registration is yes by default: a node with no settings takes a relay",
            [session.ask("/notify/register", [Alias(rig, "the poster's alias").key, None]), len(session.ask("/hello", HELLO)[3])], [[True], 1])
    quiet, answer = Device("backup by default").hello(node, active=False)
    c.equal("7.1", "backup is yes by default: a node with no settings takes a backup registration, and answers a device's first "
                   "hello, a silent one, [true, [], [], [], [], 0, nil]", answer, [True, [], [], [], [], 0, None])
    quiet.close()
    lxmf_defaults(node, c)
    c.check("2", "the default announce interval is long: one announce of rfed.link was heard in the whole run", len(rig.heard) == first + 1,
            f"{len(rig.heard) - first} heard")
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
    told = node.log_lines("is not acted on yet")
    c.check("10", "settings of a later stage (node peer sync: the two sync limits and from_static_only) are taken, and the node "
                  "says it does not act on them yet", len(told) == 3, told)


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
    session.ask("/channel/publish", [P, held, held_stamp])
    c.equal("10", "after 30 days and 1 hour the node holds the post no longer: handed in again, it is taken as new and fanned out",
            watcher.wait_pushes(1), [["/channel/delivery", [P, held]]])
    publish(session, S, b"posted after", need)
    session, answer = gus.hello(node)
    c.equal("10", "a subscription ends 30 days after the device's last hello", answer[1], [])
    c.equal("3.5", "ending by expiry deletes nothing that is queued, and nothing new is queued", answer[4], [[S, 1]])
    c.equal("3.5", "the device pulls what waited", session.pull(S), ([True, [b"posted before the subscriptions were 30 days old"], False], True))
    session, answer = hal.hello(node)
    c.equal("3.2", "step 3: a hello renews everything the device has registered: the device that said hello in between is still "
                   "subscribed, and both posts wait for it", [answer[1], answer[4]], [[[S, False]], [[S, 2]]])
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
    node = Node(rig, "small", SMALL)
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
    whole = os.urandom(3000)
    c.equal("10", "limit_mb = 0.003: a post of 3000 bytes fits the store, the older posts making room", post(poster, S, whole), [True])
    c.equal("10", "a post larger than all the storage is refused [false, \"failed\"]", post(poster, S, os.urandom(3001)), [False, "failed"])
    a, b, d, e = [os.urandom(1000) for _ in range(4)]
    for body in (a, b, d, e):                                       # the fourth pushes the first out of the store
        post(poster, S, body)
    watcher.wait_pushes(5)
    post(poster, S, e)
    c.check("10", "when the store is full the oldest items are dropped to make room: a post the node still holds is not fanned out again",
            watcher.quiet(5))
    post(poster, S, a)
    c.equal("10", "and one it has dropped is taken as new when it is handed in again",
            watcher.wait_pushes(6)[5], ["/channel/delivery", [S, a]])
    session, answer = sleeper.hello(node)
    c.equal("3.5", "nothing that waits for a device is lost when the store lets go of it: the device pulls each post whole "
                   "(its own queue of 5 dropped its oldest)", [answer[4], session.drain(S)], [[[S, 5]], [[[a, b, d], True, True], [[e, a], False, True]]])
    the_end(node, c, session)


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
    s.ask("/distro/sync", synced(held, held_stamp))
    c.equal("10", "after 30 days and 1 hour the node holds it no longer: handed in again, it is taken as new and handed on",
            w.wait_pushes(1), [["/lxmf/delivery", held]])
    the_end(node, c, w)

    # ---- 364 days and 23 hours
    node.age(334 * DAY + 22 * HOUR)
    mark = len(node.lines)
    node.start()
    s, _ = sam.hello(node)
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
    up(g, a_whole)
    c.equal("10", "and one it has dropped is taken as new when it is handed in again", w.wait_pushes(4)[3], ["/lxmf/delivery", a])
    session, answer = sleeper.hello(node)
    c.equal("3.5", "nothing that waits for a device is lost when the store lets go of it: the device pulls each message whole, in "
                   "pages of 3 (deferred_pull_batch_limit)", [answer[4], session.drain()],
            [[[box.address, 4]], [[[a, b, d], True, True], [[a], False, True]]])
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

# The other way round, with the VIP tier's cost, flexibility, queue and page left at their defaults.
VIP_ALONE = """
[policy.default]
stamp_cost = 0

[policy.vip]
allow_subscription = no
allow_notify_registration = no

[vip]
subscribers = {}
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
    node.write_settings(VIP_ALONE.format(vip.address.hex()))
    first = node.start()
    v, vip_hello = vip.hello(node)
    p, plain_hello = plain.hello(node)
    c.equal("10", "a setting left out of [policy.vip] has the VIP tier's own default, whatever [policy.default] says: at a node whose "
                  "settings list a VIP device and set only the default tier's cost, to 0, the node announces no cost, and position "
                  "6 tells the VIP device 8",
            [how.endswith("terminated (0)"), unpack(rig.heard[first][3]), vip_hello[6], plain_hello[6]], [True, [b"rfed", None, 3, True], 8, None])
    c.equal("10", "the VIP tier at its defaults (cost 8, flexibility 2): the VIP device's post is accepted with a stamp worth "
                  "exactly 6 and refused with one worth exactly 5 or with none, where the default device's needs none",
            [hand_in(v, 5, 6), hand_in(v, 6, 5), hand_in(v, 7, None), hand_in(p, 8, None)],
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
    poster, _ = Device("vip poster").hello(node)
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


RUNS = {"defaults": defaults, "main": main_run, "no-cost": no_cost, "small": small, "closed": closed, "settings": settings,
        "distros": distros_run, "limits": limits, "peers": peers_run, "wakes": wakes_run, "bounds": bounds_run,
        "backup": backup_run, "vip": vip_run}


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
    p = argparse.ArgumentParser(description="Stages 1 to 4 of the RFed node, checked against RFed.md.")
    p.add_argument("--base-port", type=int, default=47160,
                   help="the 127.0.0.1 port the rig listens on; a node's own outside interface takes the next one, and a stock "
                        "LXMF node the one after (default %(default)s)")
    p.add_argument("--only", nargs="+", choices=list(RUNS), metavar="RUN", help="run only these: " + ", ".join(RUNS))
    code = harness.run("rfed", body(p.parse_args()))
    os._exit(code)
