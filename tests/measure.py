"""What node peer sync costs (REPORT.md, the points of stage 5 as rebuilt).

    python tests/measure.py [--base-port N] [--only PART ...] [--source DIR] [--seconds S] [--stored N]
                            [--items N ...] [--messages N ...] [--late N] [--late-messages N]
                            [--largest MB ...] [--entries N ...]

A measurement, to know and not to fix. It is no part of tests/run.py and it
decides nothing: each number is printed, and written as an observation into
the run's folder. Like everything that starts a Reticulum instance it runs on
the test Mac only.

  between   Two nodes that list each other, joined through a relay of the
            rig's that counts every byte between them (tests/device.py, Tap).
            `--stored` posts are made at one and go over to the other; then
            nothing is stored for `--seconds`, and the bytes and the rounds
            of that time are told. With `--source DIR` the program is run
            from that folder: an earlier state of the node, to compare with.
  taking    How fast a node takes in what a peer hands it. Each node has one
            listed peer, a scripted one, and takes no other (so nothing it
            takes in is offered on to anyone). The peer offers the node N
            items and hands them over as one Resource: posts without a
            stamp, stamped posts, messages for a Distro. The offer is timed
            until its answer is whole; the hand-over until Reticulum tells
            the peer that its Resource is complete, and from there until the
            node says what it took in.
  late      Two nodes, one with `--late` posts still to offer the other, or
            with `--late-messages` messages for a Distro: a hand-over the
            other needs a long time to check. What each of the two writes,
            and when, and what is still to offer afterwards.
  largest   The largest hand-over a node makes with its settings as they
            come, and a smaller one to set beside it: for each size in
            `--largest`, that many MB of posts of 990,000 bytes (100 is what
            channel_transfer_limit_mb is when nothing sets it), and two
            posts more, still to offer its peer when it starts. How long the
            round takes and how long the peer takes it in, and the memory of
            each node's process: what macOS counts as the process's own
            (`vmmap --summary`: its footprint now, and the most it has
            been), at rest before and after the round; and its resident set
            as `ps` tells it, looked at twenty times a second meanwhile.
  offer     A large offer. At the store alone: what building it costs the
            node that offers, and what working out what it wants costs the
            node offered. Over Reticulum: one /node/offer of N entries, sent
            by a scripted peer to a node.
  remembered  At the store alone: working out what it wants at a node that
            is offered 100,000 entries and remembers 600,000 ids (section
            10), 100,000 of items it holds and 500,000 of items it has let go
            of.
"""

import argparse
import os
import statistics
import subprocess
import sys
import threading
import time
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import RNS
from LXMF import LXStamper
from RNS.vendor import umsgpack

import harness
from device import Device, Distro, Node, Rig, ScriptedNode, Tap, channel, record
from harness import NETWORK_BOUND, TestFailure

sys.path.insert(0, harness.REPO)
from rfed import peers                      # noqa: E402    the node's own code, for what is measured at the store alone
from rfed.settings import DAY, Settings     # noqa: E402
from rfed.store import LOOKED_UP_AT_ONCE, MESSAGE, POST, Store   # noqa: E402


CHANNELS = 10           # the channels the posts are spread over
BODY = 300              # the bytes of one post
PARTS = ("between", "taking", "late", "largest", "offer", "remembered")

SETTINGS = """
[node]
name = {name}

[policy.default]
stamp_cost = {cost}
stamp_flexibility = {flexibility}

[propagation]
propagation_stamp_cost_target = 13
propagation_stamp_cost_flexibility = 10
autopeer = no
{more}
"""
LISTED = """
[peering]
static_peers = {listed}
from_static_only = yes
"""


def pretty(address):
    return RNS.prettyhexrep(address)


def ms(seconds):
    return f"{seconds * 1000:.1f} ms"


def said(node, text, mark=0):
    """The last line the node wrote that holds `text`, without its date."""
    lines = node.log_lines(text, mark)
    return lines[-1].split("] ")[-1].strip() if lines else "(no such line)"


def errors(nodes):
    return [line.strip()[:200] for node in nodes for line in node.lines if "[Error]" in line or "[Critical]" in line or "Traceback" in line]


def stopped(c, name, *nodes):
    wrong = errors(nodes)
    hows = [node.stop() for node in nodes]
    c.note("measure", f"{name}: the node(s) stopped, and what was written of errors", f"{hows}; {wrong or 'none'}")


def timed(act, times=5):
    """(the median of the seconds `act` took in `times` calls, after one call that is not counted; what it returned)"""
    result = act()
    took = []
    for _ in range(times):
        began = time.perf_counter()
        result = act()
        took.append(time.perf_counter() - began)
    return statistics.median(took), result


def request(session, path, data, give_up=1800.0):
    """One request on the session's link, as a node makes it: with the time Reticulum itself gives
    a request. Timed in three parts: until Reticulum says the request's data is delivered, from
    there until the answer begins to arrive, and from there until it is whole. Returns (the answer,
    or None when the request failed; the three times; whether it failed)."""
    at, done = {}, threading.Event()

    def progress(receipt):
        if receipt.get_status() == RNS.RequestReceipt.RECEIVING:
            at.setdefault("receiving", time.time())

    def answered(receipt):
        at["end"], at["answer"] = time.time(), receipt.get_response()
        done.set()

    def failed(receipt):
        at["end"], at["failed"] = time.time(), True
        done.set()
    sent = time.time()
    receipt = session.link.request(path, data, response_callback=answered, failed_callback=failed, progress_callback=progress)
    if receipt is False:
        raise TestFailure(f"{path} could not be sent")
    while not done.wait(0.005):
        if "delivered" not in at and receipt.get_status() not in (RNS.RequestReceipt.SENT, RNS.RequestReceipt.FAILED):
            at["delivered"] = time.time()
        if time.time() - sent > give_up:
            raise TestFailure(f"{path} was neither answered nor given up within {give_up:.0f} s")
    delivered = at.get("delivered", at["end"])
    receiving = max(delivered, at.get("receiving", at["end"]))
    return at.get("answer"), [delivered - sent, receiving - delivered, at["end"] - receiving], at.get("failed", False)


def parts(times):
    return f"{times[0]:.2f} s until its data was delivered, {times[1]:.2f} s until the answer began, {times[2]:.2f} s until it was whole"


def a_node(rig, name, cost=0, flexibility=0, listed=None, **more):
    node = Node(rig, name, **more)
    if listed is None:
        node.write_settings(SETTINGS.format(name=name, cost=cost, flexibility=flexibility, more=""))
    return node


def listing(node, cost, flexibility, *listed):
    node.write_settings(SETTINGS.format(name=node.name, cost=cost, flexibility=flexibility,
                                        more=LISTED.format(listed=", ".join(address.hex() for address in listed))))


def subscribed(node, hashes, name, distro=None):
    """A device says hello at the node, subscribes to every channel, registers under the Distro if
    there is one, and closes its link: what arrives for it afterwards waits in its queue."""
    device = Device(name)
    session, answer = device.hello(node)
    answers = [session.ask("/channel/subscribe", [hash, False]) for hash in hashes]
    if distro is not None:
        answers.append(session.ask("/distro/register", distro.registration(device)))
    session.close()
    if answer[0] is not True or not all(type(given) is list and given[0] is True for given in answers):
        raise TestFailure(f"{name} could not subscribe at {node.name}: {harness.brief([answer] + answers)}")
    return device


# ==============================================================================
# between: two nodes in step, and the bytes between them
# ==============================================================================

def between(rig, c, cleanup, seconds, source, stored):
    """Two nodes in step that both hold `stored` posts. `source` is the folder the program is run
    from, or None for this checkout."""
    name = f"two nodes in step with {stored} post(s) each, the program run from {source or 'this checkout'}"
    X = channel("measure/between")
    Node.source = source or harness.REPO
    a = Node(rig, "between-a", listens=0, loglevel=6).make_identity()
    tap = Tap(rig, a)
    cleanup(tap.stop)
    b = Node(rig, "between-b", joins=[tap], loglevel=6).make_identity()
    listing(a, 0, 0, b.hash)
    listing(b, 0, 0, a.hash)
    for node in (a, b):
        cleanup(node.stop)
        node.start()
    # The posts are made at the first node. A device at the second subscribes to their channel and
    # closes its link, so the second node wants them and keeps them for it.
    subscribed(b, [X], "a device at the second node")
    poster, _ = Device("a device that posts at the first node").hello(a)
    for n in range(stored):
        if poster.ask("/channel/publish", [X, os.urandom(BODY), None]) != [True]:
            raise TestFailure("a post was not taken")
    poster.close()
    time.sleep(40.0)        # the program before this stage brings them over in its next rounds, one every 10 seconds
    crossed = tap.settled(2.0, 30.0)
    c.note("measure", f"{name}: until both were up, knew each other, and the posts had gone over",
           f"{crossed[0]} bytes toward the first node, {crossed[1]} toward the second")
    marks = {node: len(node.lines) for node in (a, b)}
    before, began = tap.count(), time.time()
    time.sleep(seconds)
    after, pieces = tap.count(), tap.since(began)
    passed = [after[0] - before[0], after[1] - before[1]]
    rounds = {node.name: len([line for line in node.lines[marks[node]:] if "A round with peer" in line and
                              (" worked" in line or " failed" in line)]) for node in (a, b)}
    c.note("measure", f"{name}: what passed between them in {seconds:.0f} s with nothing new",
           f"{passed[0]} bytes toward the first node and {passed[1]} toward the second, {sum(passed)} in all, in {len(pieces)} "
           f"piece(s); that is {sum(passed) * 3600 / seconds / 1e6:.2f} MB an hour and {sum(passed) * 86400 / seconds / 1e6:.1f} MB "
           f"a day. Rounds that ended in that time, by each node's own log: {rounds}")
    stopped(c, name, a, b)
    tap.stop()
    c.note("measure", f"{name}: what the two stopped stores hold",
           f"{a.rows('SELECT COUNT(*) FROM items')[0][0]} items at the first node, {b.rows('SELECT COUNT(*) FROM items')[0][0]} at the second")
    Node.source = harness.REPO


# ==============================================================================
# taking: how fast a node takes in what a peer hands it
# ==============================================================================

def posts(count, stamped):
    """`count` posts of 300 bytes over ten channels, each as (hash, stamp or None, post, False,
    what the stamp is worth). A stamp is worth 4 or more: the least the measured node takes."""
    hashes = [channel(f"measure/{n}") for n in range(CHANNELS)]
    made = []
    for n in range(count):
        hash, body, stamp, worth = hashes[n % CHANNELS], os.urandom(BODY), None, 0
        if stamped:
            workblock = LXStamper.stamp_workblock(RNS.Identity.full_hash(hash + body), expand_rounds=16)
            while worth < 4:
                stamp = os.urandom(32)
                worth = LXStamper.stamp_value(workblock, stamp)
        made.append((hash, stamp, body, False, worth))
    return hashes, made


def messages(count, sender, distro):
    """`count` LXMF messages for the Distro, each with a propagation stamp worth 3 or more (the least
    the measured node takes), as (the Distro Address, stamp, message, True, what the stamp is worth)."""
    made = []
    for n in range(count):
        message = sender.message_to(distro.identity, f"message {n} " + "x" * 200)
        workblock = LXStamper.stamp_workblock(RNS.Identity.full_hash(message), expand_rounds=LXStamper.WORKBLOCK_EXPAND_ROUNDS_PN)
        worth = 0
        while worth < 3:
            stamp = os.urandom(32)
            worth = LXStamper.stamp_value(workblock, stamp)
        made.append((distro.address, stamp, message, True, worth))
    return made


def entry_of(hash, stamp, item, distro, worth):
    return [hash, RNS.Identity.full_hash(item if distro else hash + item)[:16], worth, distro]


def handed(c, node, peer, what, items):
    """The node's one peer, a scripted one, offers it `items` and hands them all over as one Resource."""
    name = f"{len(items)} {what}"
    session = peer.link(node)
    entries = [entry_of(*item) for item in items]
    wanted, times, failed = request(session, "/node/offer", entries)
    if failed or type(wanted) is not list or wanted[0] is not True:
        c.note("measure", f"{name}: the offer was not answered as expected", f"{harness.brief(wanted)}; failed: {failed}; {parts(times)}")
        session.close()
        return None
    c.note("measure", f"{name}: the offer of {len(entries)} entries ({len(umsgpack.packb(entries)) / 1e3:.0f} kB), all wanted",
           f"{parts(times)}; {len(wanted[1])} ids wanted")
    data = b"".join(record(hash, stamp, item) for hash, stamp, item, _, _ in items)
    mark, sent = len(node.lines), time.time()
    told = session.hand(data, bulk=True)
    # The node says what it took in when it has checked every item. Reticulum has told the peer long before.
    try:
        node.wait_log(f"Peer {pretty(peer.address)} handed over {len(items)} item(s)", 1800.0, mark)
    except TestFailure:
        pass
    wrote = node.when(f"Peer {pretty(peer.address)} handed over {len(items)} item(s)", mark)
    checked = wrote[-1] - sent - session.handing if wrote else None
    c.note("measure", f"{name}: the hand-over, one Resource of {len(data) / 1e6:.2f} MB",
           f"Reticulum told the peer \"{told}\" after {session.handing:.2f} s. The node said: {said(node, 'handed over', mark)}"
           + (f", {checked:.2f} s after that: {len(items) / checked:.0f} items a second, "
              f"{checked * 1000 / len(items):.2f} ms an item" if checked and checked > 0 else ""))
    session.close()
    return len(items) / checked if checked and checked > 0 else None


def taking(rig, c, cleanup, counts, message_counts):
    """Returns the posts without a stamp a node took in a second, at the largest count tried."""
    club = Distro(rig, "measure/club")
    free = Node(rig, "taking-free", loglevel=6)
    asks = Node(rig, "taking-asks", loglevel=6)
    # Each node has one peer, a scripted one, and takes no other. What it is handed is then to offer
    # to nobody (an item is not offered to the peer it came from), and nothing else passes while a
    # hand-over is timed.
    peer = {free: ScriptedNode(rig, "the scripted peer of the node that asks no stamp"),
            asks: ScriptedNode(rig, "the scripted peer of the node that asks stamps")}
    listing(free, 0, 0, peer[free].address)
    listing(asks, 6, 2, peer[asks].address)
    rate = None
    for node in (free, asks):
        cleanup(node.stop)
        node.start()
        peer[node].announce()
        node.wait_log(f"Listed peer {pretty(peer[node].address)} is a node of this standard", NETWORK_BOUND)
    hashes, _ = posts(0, False)
    subscribed(free, hashes, "a device at the node that asks no stamp")
    sender = subscribed(asks, hashes, "a device at the node that asks stamps", club)
    for count in counts:
        began = time.time()
        _, plain = posts(count, False)
        _, stamped = posts(count, True)
        c.note("measure", f"{count} posts made in the rig, and {count} with a stamp each", f"{time.time() - began:.1f} s")
        rate = handed(c, free, peer[free], "posts of 300 bytes without a stamp, at a node that asks none", plain) or rate
        handed(c, asks, peer[asks], "posts of 300 bytes with a stamp each, at a node that asks 6 less 2", stamped)
    for count in message_counts:
        began = time.time()
        made = messages(count, sender, club)
        c.note("measure", f"{count} messages for a Distro made in the rig, with a propagation stamp each", f"{time.time() - began:.1f} s")
        handed(c, asks, peer[asks], "messages for a Distro with a propagation stamp each, at a node where LXMF asks 13 less 10", made)
    stopped(c, "taking", free, asks)
    return rate


# ==============================================================================
# late: more in one hand-over than the peer checks quickly
# ==============================================================================

def late(rig, c, cleanup, count, message_count):
    """A round between two real nodes with more in one hand-over than the peer checks quickly:
    `count` posts, or with `message_count` that many messages for a Distro, whose stamps cost far
    more to check. The offering node's store is filled before it starts."""
    hashes = [channel(f"measure/{n}") for n in range(CHANNELS)]
    club = Distro(rig, "measure/late-club")
    taker = Node(rig, "late-taker", listens=0, loglevel=6).make_identity()
    giver = Node(rig, "late-giver", joins=[taker], loglevel=6).make_identity()
    listing(giver, 0, 0, taker.hash)
    listing(taker, 0, 0, giver.hash)
    if message_count:
        name = f"{message_count} messages for a Distro still to offer one peer"
        made = messages(message_count, Device("a device that sends to the Distro"), club)
    else:
        name = f"{count} posts still to offer one peer"
    # Both nodes are started, so that each knows the other for its peer and the node that takes has
    # its device: what is offered a node with no device for it is not wanted. The offering node is
    # then stopped, its store is filled, and its round begins by itself when it is started again.
    for node in (taker, giver):
        cleanup(node.stop)
        node.start()
    subscribed(taker, hashes, "a device at the node that takes", club)
    giver.stop()
    began = now = time.time()
    store = Store(os.path.join(giver.folder, "rfed.db"), Settings())
    with store:
        if message_count:
            for address, stamp, message, _, worth in made:
                digest = RNS.Identity.full_hash(message)
                store.put(digest[:16], MESSAGE, address, message, stamp, worth, digest, now)
        else:
            for n in range(count):
                hash, body = hashes[n % CHANNELS], os.urandom(BODY)
                digest = RNS.Identity.full_hash(hash + body)
                store.put(digest[:16], POST, hash, body, None, 0, digest, now)
    store.db.close()
    c.note("measure", f"{name}: the offering node's store is filled through its own `put`, while that node is stopped",
           f"{time.time() - began:.1f} s")
    mark, taker_mark = len(giver.lines), len(taker.lines)
    giver.start()
    # The node with something to offer runs its rounds by itself, and its own log tells them. A
    # round that works crosses off all it offered, so the first one that does is the end of it.
    about, from_giver = f"A round with peer {pretty(taker.hash)} ", f"Peer {pretty(giver.hash)} "
    try:
        giver.wait_log(about + "worked: ", 1800.0, mark)
    except TestFailure:
        c.note("measure", f"{name}: no round worked within half an hour", "")
    try:                    # the node offered says what it took in when it has checked the last item
        taker.wait_log(from_giver + "handed over", 1800.0, taker_mark)
    except TestFailure:
        c.note("measure", f"{name}: the node offered did not say within half an hour what it took in", "")
    first = giver.up_at     # the times are counted from the moment the offering node was up again
    for line, at in zip(giver.log_lines(about, mark), giver.when(about, mark)):
        c.note("measure", f"{name}: the offering node, {at - first:7.1f} s", line.split("] ")[-1].strip()[:260])
    for line, at in zip(taker.log_lines(from_giver, taker_mark), taker.when(from_giver, taker_mark)):
        c.note("measure", f"{name}: the node offered, {at - first:7.1f} s", line.split("] ")[-1].strip()[:260])
    breaches = [line.split("] ")[-1].strip()[:200] for node in (giver, taker) for line in node.lines if "5-second" in line or "5 s" in line and "rule" in line]
    c.note("measure", f"{name}: what either node wrote of the 5-second rule", breaches or "nothing")
    stopped(c, name, giver, taker)
    c.note("measure", f"{name}: afterwards, in the stopped stores",
           f"{giver.rows('SELECT COUNT(*) FROM to_offer')[0][0]} still to offer at the offering node; "
           f"{taker.rows('SELECT COUNT(*) FROM items')[0][0]} items at the node offered")


# ==============================================================================
# largest: the largest hand-over, and what it costs both nodes
# ==============================================================================

POST_BYTES = 990_000    # the bytes of one post of the largest hand-over


def resident(node):
    """The memory the node's process holds resident, in MB, as `ps` tells it; None when it is not running."""
    told = subprocess.run(["ps", "-o", "rss=", "-p", str(node.proc.pid)], capture_output=True, text=True).stdout.strip()
    return round(int(told) / 1024) if told else None


def footprint(node):
    """What macOS counts as the memory of the node's process itself, in MB: [now, the most it has been]."""
    return harness.own_memory(node.proc.pid)


def largest(rig, c, cleanup, megabytes):
    """Two real nodes, one with `megabytes` of posts and two posts more still to offer the other
    when it starts. Each node's settings are as they come but for its peer and its costs."""
    hash = channel("measure/largest")
    each = len(record(hash, None, bytes(POST_BYTES)))
    count = megabytes * 1_000_000 // each + 2
    name = f"{count} posts of {POST_BYTES} bytes still to offer one peer ({count * each / 1e6:.0f} MB as a hand-over lays them out)"
    taker = Node(rig, f"largest-{megabytes}-taker", listens=0, loglevel=6).make_identity()
    giver = Node(rig, f"largest-{megabytes}-giver", joins=[taker], loglevel=6).make_identity()
    listing(giver, 0, 0, taker.hash)
    listing(taker, 0, 0, giver.hash)
    for node in (taker, giver):
        cleanup(node.stop)
        node.start()
    subscribed(taker, [hash], "a device at the node that takes")
    time.sleep(25.0)        # LXMF at each node announces its propagation node 20 seconds after a start
    at_rest = {node.name: footprint(node) + [resident(node)] for node in (giver, taker)}
    giver.stop()
    began = now = time.time()
    store = Store(os.path.join(giver.folder, "rfed.db"), Settings())
    for n in range(count):
        body = os.urandom(POST_BYTES)
        digest = RNS.Identity.full_hash(hash + body)
        with store:
            store.put(digest[:16], POST, hash, body, None, 0, digest, now)
    store.db.close()
    c.note("measure", f"{name}: the store is filled through its own `put`", f"{time.time() - began:.1f} s")
    seen, watching = [], threading.Event()

    def watch():
        while not watching.wait(0.05):
            if giver.proc is not None and giver.proc.poll() is None:
                seen.append((time.time(), resident(giver), resident(taker)))
    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    mark, taker_mark = len(giver.lines), len(taker.lines)
    giver.start()
    about = f"A round with peer {pretty(taker.hash)} "
    try:
        giver.wait_log(about + "worked: ", 1800.0, mark)
        # With the settings as they come one hand-over carries 100 MB: the two posts more than that go in a second.
        taker.wait_lines(f"Peer {pretty(giver.hash)} handed over", 1 if count * each <= 100_000_000 else 2, taker_mark, 1800.0)
    except TestFailure:
        c.note("measure", f"{name}: no round worked within half an hour", "")
    ended = time.time()
    time.sleep(10.0)        # what each process holds once the hand-over is behind it
    watching.set()
    watcher.join(NETWORK_BOUND)
    begun = giver.when(about + "begins", mark)
    first = begun[0] if begun else ended
    for node, text in ((giver, about), (taker, f"Peer {pretty(giver.hash)} ")):
        for line, at in zip(node.log_lines(text, mark if node is giver else taker_mark), node.when(text, mark if node is giver else taker_mark)):
            c.note("measure", f"{name}: {node.name}, {at - first:7.2f} s after the round began", line.split("] ")[-1].strip()[:260])
    during = [(g, t) for at, g, t in seen if first <= at <= ended and g is not None and t is not None]
    after = {node.name: footprint(node) + [resident(node)] for node in (giver, taker)}
    c.note("measure", f"{name}: the memory of each node's process, in MB, as [its own now, the most its own has been, resident]",
           f"at rest before the round, with an empty store: {at_rest}. Ten seconds after it: {after} (the offering node was started "
           f"anew for the round, so the most its own has been is of the round alone). The most resident while the round ran and the "
           f"peer took in ({len(during)} looks): {giver.name} {max((g for g, _ in during), default=0)}, "
           f"{taker.name} {max((t for _, t in during), default=0)}")
    breaches = [line.split("] ")[-1].strip()[:200] for node in (giver, taker) for line in node.lines if "stood still" in line]
    c.note("measure", f"{name}: what either node wrote of the 5-second rule", breaches or "nothing")
    stopped(c, name, giver, taker)
    c.note("measure", f"{name}: afterwards, in the stopped stores",
           f"{giver.rows('SELECT COUNT(*) FROM to_offer')[0][0]} still to offer at the offering node; "
           f"{taker.rows('SELECT COUNT(*), SUM(length(body)) FROM items')[0]} items and bytes at the node offered")


# ==============================================================================
# offer: a large offer
# ==============================================================================

def fill(path, count, peer=None):
    """A store with `count` posts of 300 bytes over ten channels, each with a stamp of 32 bytes that
    is worth 16; with `peer` in it first, so that every post is still to offer it. Returns (the
    channels, the ids, the seconds it took)."""
    hashes = [channel(f"measure/{n}") for n in range(CHANNELS)]
    ids = [os.urandom(16) for _ in range(count)]
    began = now = time.time()
    store = Store(path, Settings())
    with store:
        if peer is not None:
            store.add_peer(peer, now)
        for n, id in enumerate(ids):
            store.put(id, POST, hashes[n % CHANNELS], os.urandom(BODY), os.urandom(32), 16, os.urandom(32), now)
    store.db.close()
    return hashes, ids, time.time() - began


def offer_alone(c, rundir, count):
    """At the store alone, with no network: the node that offers `count` items, and the node offered them."""
    name = f"an offer of {count} entries, at the store alone"
    peer, now = os.urandom(16), time.time()
    path = os.path.join(rundir, f"store-offer-{count}.db")
    hashes, ids, took = fill(path, count, peer)
    c.note("measure", f"{name}: a store with {count} posts, each still to offer one peer, filled through its own `put`",
           f"{took:.1f} s; {os.path.getsize(path) / 1e6:.0f} MB")
    store = Store(path, Settings())
    settings = Settings()
    node = types.SimpleNamespace(store=store, settings=settings, blocked={}, hour=peers.Allowance(settings.sync_limit_bytes, now))

    def build():
        with store:
            return peers.Peers.offer(node, store, peer, time.time())
    took, entries = timed(build)
    c.note("measure", f"{name}: the offering node builds the offer (it holds the store's lock for that long)",
           f"{ms(took)}; {len(entries)} entries: one hand-over's {settings.transfer_limit_bytes / 1e6:.0f} MB bounds it")
    took, data = timed(lambda: umsgpack.packb(entries))
    c.note("measure", f"{name}: the offer packed as the request's data", f"{ms(took)}; {len(data) / 1e6:.2f} MB")
    took, read = timed(lambda: peers.offered(umsgpack.unpackb(data)))
    c.note("measure", f"{name}: the node offered reads it", f"{ms(took)}; {len(read or [])} entries")
    store.db.close()

    # The node offered: one that holds none of the items, with a device subscribed to every channel,
    # and one that holds all of them.
    for what, holds in (("holds none of them and wants all", False), ("holds all of them and wants none", True)):
        other = os.path.join(rundir, f"store-offered-{count}-{int(holds)}.db")
        if holds:
            fill_with(other, hashes, ids)
        taker = Store(other, Settings())
        device = os.urandom(16)
        with taker:
            taker.hello(device, time.time(), True)
            for hash in hashes:
                taker.subscribe(device, hash, False)
        stand_in = types.SimpleNamespace(store=taker, settings=Settings(), links=types.SimpleNamespace(holds_link=lambda device: False),
                                         propagation=types.SimpleNamespace(asks=lambda: (0, 0)))
        took, wanted = timed(lambda: peers.Peers.wanted(stand_in, read))
        c.note("measure", f"{name}: the node offered works out what it wants; it {what}", f"{ms(took)}; {len(wanted)} wanted")
        took, packed = timed(lambda: umsgpack.packb([True, [id for _, id, _ in wanted]]))
        c.note("measure", f"{name}: and packs its answer", f"{ms(took)}; {len(packed) / 1e6:.2f} MB")
        taker.db.close()


def fill_with(path, hashes, ids):
    now = time.time()
    store = Store(path, Settings())
    with store:
        for n, id in enumerate(ids):
            store.put(id, POST, hashes[n % CHANNELS], os.urandom(BODY), os.urandom(32), 16, os.urandom(32), now)
    store.db.close()


def offer_wire(rig, c, node, count):
    """Over Reticulum: a scripted peer sends the node one /node/offer of `count` entries it holds none of."""
    name = f"an offer of {count} entries, over Reticulum"
    hashes = [channel(f"measure/{n}") for n in range(CHANNELS)]
    entries = [[hashes[n % CHANNELS], os.urandom(16), 16, False] for n in range(count)]
    peer = ScriptedNode(rig, f"a scripted peer ({count} entries)")
    mark = len(node.lines)
    peer.announce()
    node.wait_log(f"Node {pretty(peer.address)} announced itself (version 3): it is a peer now", NETWORK_BOUND, mark)
    session = peer.link(node)
    answer, times, failed = request(session, "/node/offer", entries)
    wanted = len(answer[1]) if type(answer) is list and len(answer) == 2 and type(answer[1]) is list else None
    c.note("measure", f"{name}: {len(umsgpack.packb(entries)) / 1e6:.2f} MB of request",
           f"{parts(times)}; {wanted} ids wanted" + ("; THE REQUEST FAILED: Reticulum gave it up" if failed else "")
           + f". The node said: {said(node, 'offers', mark)}")
    session.close()


def offer(rig, c, cleanup, counts):
    for count in counts:
        offer_alone(c, rig.log.rundir, count)
    node = a_node(rig, "offer-node", loglevel=6)
    cleanup(node.stop)
    node.start()
    subscribed(node, [channel(f"measure/{n}") for n in range(CHANNELS)], "a device at the node")
    for count in counts:
        offer_wire(rig, c, node, count)
    stopped(c, "offer", node)


# ==============================================================================
# remembered: a node that remembers many ids
# ==============================================================================

def remembering(c, rundir, offered, remembered):
    """What working out what it wants costs a node that remembers many ids (sections 9.2 and 10), at
    the store alone. The store holds `offered` posts, put there through its own `put`, and remembers
    `remembered` ids in all: the ones of those posts, and the rest as of items it let go of 40 days
    ago, written straight into its table. One device subscribes to every channel."""
    name = f"{offered} entries offered, {remembered} ids remembered"
    path = os.path.join(rundir, "store-remembered.db")
    hashes, ids, took = fill(path, offered)
    before = os.path.getsize(path)
    store = Store(path, Settings())
    gone = [os.urandom(16) for _ in range(remembered - offered)]
    device, now = os.urandom(16), time.time()
    began = time.perf_counter()
    with store:
        store.db.executemany("INSERT INTO remembered (id, arrived) VALUES (?, ?)", ((id, now - 40 * DAY) for id in gone))
        store.hello(device, now, True)
        for hash in hashes:
            store.subscribe(device, hash, False)
    wrote = time.perf_counter() - began
    store.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    c.note("measure", f"{name}: the store's file",
           f"{before / 1e6:.1f} MB with the {offered} posts and their ids; {os.path.getsize(path) / 1e6:.1f} MB with the "
           f"{len(gone)} further ids ({(os.path.getsize(path) - before) / len(gone):.0f} bytes an id; written in {wrote:.1f} s)")

    # Every time the store's lock is held, as the node's own code takes it: from `with store` to its end.
    held = []
    enter, leave = Store.__enter__, Store.__exit__

    def entered(self):
        found = enter(self)
        self.since = time.perf_counter()
        return found

    def left(self, *args):
        try:
            return leave(self, *args)
        finally:
            held.append(time.perf_counter() - self.since)
    Store.__enter__, Store.__exit__ = entered, left
    node = types.SimpleNamespace(store=store, settings=Settings(), links=types.SimpleNamespace(holds_link=lambda device: False),
                                 propagation=types.SimpleNamespace(asks=lambda: (0, 0)))

    def expire():
        with store:
            store.expire(time.time(), lambda device: False)
    took, _ = timed(expire)
    c.note("measure", f"{name}: the node forgets what has outlived its time (done before every offer it answers)", ms(took))
    cases = (("every id is of an item the node holds", ids),
             ("every id is of an item the node has let go of, and a peer still offers", gone[:offered]),
             ("the node remembers none of the ids", [os.urandom(16) for _ in range(offered)]))
    for what, some in cases:
        entries = [(hashes[n % len(hashes)], id, 16, False) for n, id in enumerate(some)]
        peers.Peers.wanted(node, entries)       # one call that is not counted
        took = []
        for _ in range(5):
            del held[:]
            began = time.perf_counter()
            wanted = peers.Peers.wanted(node, entries)
            took.append(time.perf_counter() - began)
        c.note("measure", f"{name}: the node works out what it wants; {what}",
               f"{ms(statistics.median(took))} (the median of 5), {len(wanted)} wanted; the last call took the store's lock "
               f"{len(held)} times ({LOOKED_UP_AT_ONCE} ids looked up in one), the longest for {ms(max(held))}, the median "
               f"{ms(statistics.median(held))}")
    Store.__enter__, Store.__exit__ = enter, leave
    store.db.close()


def body(args):
    def run_body(log, c, cleanup):
        rig = Rig(log, args.base_port)
        rate = None
        if "between" in args.only:
            between(rig, c, cleanup, args.seconds, args.source, args.stored)
        if "taking" in args.only:
            rate = taking(rig, c, cleanup, args.items, args.messages)
        if "late" in args.only:
            # With no number given: what the node took in a second, for 16 seconds.
            late(rig, c, cleanup, args.late or int((rate or 2500) * 16), args.late_messages)
        if "largest" in args.only:
            for megabytes in args.largest:
                largest(rig, c, cleanup, megabytes)
        if "offer" in args.only:
            offer(rig, c, cleanup, args.entries)
        if "remembered" in args.only:
            remembering(c, log.rundir, 100000, 600000)
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="What node peer sync costs. A measurement, not a check.")
    p.add_argument("--base-port", type=int, default=47160, help="the 127.0.0.1 port the rig listens on (default %(default)s)")
    p.add_argument("--only", nargs="*", default=list(PARTS), choices=PARTS, help="the parts to measure (default: all)")
    p.add_argument("--source", default=None, help="between: the folder the program is run from (default: this checkout)")
    p.add_argument("--seconds", type=float, default=240.0, help="between: how long two nodes in step are watched (default %(default)s)")
    p.add_argument("--stored", type=int, default=2, help="between: the posts both nodes hold (default %(default)s)")
    p.add_argument("--items", type=int, nargs="*", default=[1000, 10000], help="taking: the posts of one hand-over (default %(default)s)")
    p.add_argument("--messages", type=int, nargs="*", default=[200, 1000], help="taking: the Distro messages of one hand-over "
                                                                                "(default %(default)s)")
    p.add_argument("--late", type=int, default=0, help="late: the posts still to offer (default: 16 seconds' worth, by what "
                                                       "`taking` measured)")
    p.add_argument("--late-messages", type=int, default=0, help="late: messages for a Distro in place of the posts (default: posts)")
    p.add_argument("--largest", type=int, nargs="*", default=[30, 100], help="largest: the megabytes of posts in each hand-over "
                                                                             "(default %(default)s)")
    p.add_argument("--entries", type=int, nargs="*", default=[10000, 100000, 300000], help="offer: the entries of one offer "
                                                                                          "(default %(default)s)")
    code = harness.run("measure", body(p.parse_args()))
    os._exit(code)
