"""Stages 1 to 3 of the RFed node, checked against RFed.md: sections 2, 3, 4,
5, 6 and 8, and the parts of section 10 they use.

    python tests/run.py [--base-port N] [--only RUN ...]

Each check names the section of the standard it proves. The checks drive the
real program (`python -m rfed`) over Reticulum links, as scripted devices on
stock RNS (tests/device.py). Eleven runs, each with a node of its own:

    defaults   no settings file: the defaults of section 10, and LXMF's own
    main       most of sections 2, 3 and 4, and the lifetimes of section 10
    no-cost    a node that asks no stamp; the default queue and page limits
    small      small limits: the tier's settings and the storage limit
    closed     a node whose settings take no subscriptions and no relays
    settings   settings files, and a store, the node must not start with
    distros    sections 5 and 8: Distros and the LXMF propagation node, with a
               third Reticulum instance that listens and a stock LXMF client
    limits     the limits of section 10 as they meet Distro messages
    peers      section 8 between nodes: a stock LXMF propagation node beside
               the node, and LXMF's own sync between the two (about 100 s:
               LXMF's own schedule)
    wakes      section 6: relays, the table of 6.1 in every state, the wake
               straight to a device and through a stand-in for a push bridge
               (tests/bridge.py), no path, and a relay's year
    bounds     the two bounds at which Distro Sync wakes (section 5.5)

Run it on a machine where nothing else uses the ports (the base port and the
two after it). It starts Reticulum instances that reach only 127.0.0.1, and
stops every one of them at its end.
"""

import argparse
import base64
import os
import sqlite3
import subprocess
import sys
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
    c.equal("2", "a node with no settings announces [\"rfed\", 16, 3, false]: the default name, the default cost, version 3",
            unpack(app_data), [b"rfed", 16, 3, False])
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

[policy.default]
stamp_cost = 6
stamp_flexibility = 2

[policy.vip]
stamp_cost = 8

[vip]
subscribers = 000102030405060708090a0b0c0d0e0f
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
            unpack(app_data), ["Näätä ✓".encode("utf-8"), 6, 3, False])
    again_at, again, _, again_data = rig.wait_announce(first + 1, NETWORK_BOUND, "the node's second announce")
    c.check("2", "it announces again at its announce interval (set to 3 seconds here), the same address and app_data",
            again == address and again_data == app_data and 2.5 <= again_at - at <= 4.0, f"{again_at - at:.2f} s after the first")
    told = node.log_lines("is not acted on yet")
    c.check("10", "settings of later stages (backup, the VIP tier) are taken, and the node says it does not act on them yet",
            len(told) == 3, told)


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
    c.equal("3.2", "a silent hello is refused [false, \"no_backup\"] by a node that announces backup false (before stage 4: every node)",
            session.ask("/hello", [False, None]), [False, "no_backup"])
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
    c.equal("2", "a node that asks no stamp announces its cost as nil", unpack(rig.heard[first][3]), [b"rfed", None, 3, False])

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
# closed: a node whose settings take no subscriptions and no relays
# ==============================================================================

def closed(rig, c, cleanup):
    node = Node(rig, "closed", "[policy.default]\nstamp_cost = 0\nallow_subscription = no\nallow_notify_registration = no\n")
    cleanup(node.stop)
    node.start()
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
    the_end(node, c, session)


# ==============================================================================
# settings: files the node must not start with
# ==============================================================================

def settings(rig, c, cleanup):
    files = (("a misspelt setting", "[node]\nnmae = rfed\n", "nmae"),
             ("a section the standard does not have", "[nodes]\nname = rfed\n", "[nodes] name"),
             ("a value that cannot be read", "[policy.default]\nstamp_cost = -1\n", "stamp_cost"),
             ("a setting LXMF does not have under [propagation]", "[propagation]\npropagation_stamp_cost = 13\n", "propagation_stamp_cost"))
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

    # ---- the two find each other, as any two LXMF propagation nodes do
    c.check("8", "to other LXMF propagation nodes the node's LXMF is one of them: a stock one that hears the node's lxmf.propagation "
                 "announce makes the node its peer, and the node's LXMF makes that one its peer (LXMF's own autopeering, both ways)",
            peer.peered(propagation_address(node)) and logs(node, f"Peered with {pretty(peer.address)}", bound=Peer.LXMF_BOUND))

    # ---- a stock LXMF client hands the stock node four messages, and a device hands this node two on its link
    client.ask("use_node", address=peer.address.hex())
    mark = len(node.lines)
    texts = ["for the Distro, by way of another LXMF node", "for a device that holds its link, by way of another LXMF node",
             "for a device that holds no link, by way of another LXMF node", "for an address this node has no device for"]
    numbers = [client.send(to, text, key=key) for text, (to, key) in zip(texts, (
        (family.address, family.key), (there.address, there.identity.get_public_key()),
        (away.address, away.identity.get_public_key()), (client.address, client.key)))]
    stranger = RNS.Identity(create_keys=False)
    stranger.load_public_key(client.key)
    outward = there.message_to(stranger, "for the stock client, handed in on a device's link")
    inward = there.message_to(family.identity, "for the Distro, handed in on a device's link")
    for message in (outward, inward):
        answer = live.ask("/propagation/upload", upload(message, pn_stamp(message, at_least=need)))
        if not same(answer, [True]):
            raise TestFailure(f"/propagation/upload was answered {harness.brief(answer)}")
    live.wait_pushes(1)                                             # the device's own message for the Distro, fanned out at once
    sent = [client.wait_sent(number) for number in numbers]        # LXMF's ids of the four, as the stock node took them

    # ---- what LXMF's sync brings from the peer, RFed acts on as on any message LXMF takes in
    c.check("8", "LXMF at the stock node hands all four on to its peer, this node, by its own sync (an offer, then the messages "
                 "with their stamps, on LXMF's own schedule)", peer.handed(propagation_address(node), 4))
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
    kept = [node.lxmf_keeps(id) for id in (sent[0], transient_id(inward), sent[1], sent[2], sent[3], transient_id(outward))]
    c.equal("8", "LXMF's own store holds neither message for the Distro, and holds the other four: the two for this node's devices, "
                 "the one for an address it has no device for, and the device's message for the stock client",
            kept, [False, False, True, True, True, True])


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


RUNS = {"defaults": defaults, "main": main_run, "no-cost": no_cost, "small": small, "closed": closed, "settings": settings,
        "distros": distros_run, "limits": limits, "peers": peers_run, "wakes": wakes_run, "bounds": bounds_run}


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
    p = argparse.ArgumentParser(description="Stages 1 to 3 of the RFed node, checked against RFed.md.")
    p.add_argument("--base-port", type=int, default=47160,
                   help="the 127.0.0.1 port the rig listens on; a node's own outside interface takes the next one, and a stock "
                        "LXMF node the one after (default %(default)s)")
    p.add_argument("--only", nargs="+", choices=list(RUNS), metavar="RUN", help="run only these: " + ", ".join(RUNS))
    code = harness.run("rfed", body(p.parse_args()))
    os._exit(code)
