"""Stage 1 of the RFed node, checked against RFed.md: sections 2, 3 and 4, and
the parts of section 10 they use.

    python tests/run.py [--base-port N] [--only RUN ...]

Each check names the section of the standard it proves. The checks drive the
real program (`python -m rfed`) over Reticulum links, as scripted devices on
stock RNS (tests/device.py). Six runs, each with a node of its own:

    defaults   no settings file: the defaults of section 10
    main       most of sections 2, 3 and 4, and the lifetimes of section 10
    no-cost    a node that asks no stamp; the default queue and page limits
    small      small limits: the tier's settings and the storage limit
    closed     a node whose settings take no subscriptions
    settings   settings files the node must not start with

Run it on a machine where nothing else uses the ports. It starts Reticulum
instances that reach only 127.0.0.1, and stops every one of them at its end.
"""

import argparse
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import RNS

import harness
from device import Device, Node, Rig, Session, channel, stamp, stamp_value, unpack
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
BUILT = ("/hello", "/forget", "/channel/subscribe", "/channel/unsubscribe", "/channel/publish", "/channel/pull")
OF_A_LATER_STAGE = [path for path in REQUESTS if path not in BUILT]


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


def pretty(address):
    return RNS.prettyhexrep(address)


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
    c.check("2", "the default announce interval is long: one announce was heard in the whole run", len(rig.heard) == first + 1,
            f"{len(rig.heard) - first} heard")
    the_end(node, c, session)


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
    answers = {path: session.ask(path, None) for path in BUILT if path not in ("/hello", "/forget")}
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
    c.equal("3.2", "a silent hello is refused [false, \"no_backup\"] by a node that announces backup false (stage 1: every node)",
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
    c.note("3.2", "the refusal is_distro, here and in sections 4.1 and 4.2",
           "not checked: no Distro Address can be registered before stage 2 (section 5)")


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
    answers = {path: session.ask(path, REQUESTS[path]) for path in OF_A_LATER_STAGE}
    c.check("3.3", f"a request of a later stage is answered, never left silent: until its stage is built it is refused "
                   f"[false, \"failed\"] ({len(answers)} requests)", all_are(answers, [False, "failed"]), others(answers, [False, "failed"]))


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
# closed: a node whose settings take no subscriptions
# ==============================================================================

def closed(rig, c, cleanup):
    node = Node(rig, "closed", "[policy.default]\nstamp_cost = 0\nallow_subscription = no\n")
    cleanup(node.stop)
    node.start()
    X = channel("closed")
    session, _ = Device("hopeful").hello(node)
    c.equal("4.1", "allow_subscription = no: /channel/subscribe is refused [false, \"not_allowed\"]",
            session.ask("/channel/subscribe", [X, False]), [False, "not_allowed"])
    c.equal("4.1", "and nothing is registered", session.ask("/hello", HELLO)[1], [])
    c.equal("4.2", "a post is taken all the same", session.ask("/channel/publish", [X, b"a post", None]), [True])
    the_end(node, c, session)


# ==============================================================================
# settings: files the node must not start with
# ==============================================================================

def settings(rig, c, cleanup):
    files = (("a misspelt setting", "[node]\nnmae = rfed\n", "nmae"),
             ("a section the standard does not have", "[nodes]\nname = rfed\n", "[nodes] name"),
             ("a value that cannot be read", "[policy.default]\nstamp_cost = -1\n", "stamp_cost"))
    for n, (what, text, names) in enumerate(files):
        node = Node(rig, f"settings-{n}", text)
        try:
            done = subprocess.run(node.command(), cwd=harness.REPO, capture_output=True, text=True, timeout=START_BOUND)
            c.check("10", f"{what} stops the node at its start, and the node says which",
                    done.returncode != 0 and names in done.stderr and "is up" not in done.stdout, [done.returncode, done.stderr.strip()])
        except subprocess.TimeoutExpired:
            c.check("10", f"{what} stops the node at its start, and the node says which", False, "the program kept running")


RUNS = {"defaults": defaults, "main": main_run, "no-cost": no_cost, "small": small, "closed": closed, "settings": settings}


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
        wrong = [[path, answer] for path, answer in rig.answers if not well_formed(answer)]
        c.check("3.3", f"every answer a device was given is an array that starts with a bool, and every refusal is "
                       f"[false, reason] with the reason a str ({len(rig.answers)} answers)", not wrong, wrong[:5])
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Stage 1 of the RFed node, checked against RFed.md.")
    p.add_argument("--base-port", type=int, default=47160, help="the 127.0.0.1 port the rig listens on (default %(default)s)")
    p.add_argument("--only", nargs="+", choices=list(RUNS), metavar="RUN", help="run only these: " + ", ".join(RUNS))
    code = harness.run("stage1", body(p.parse_args()))
    os._exit(code)
