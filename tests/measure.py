"""What one round of node peer sync costs at a store of real size (REPORT.md, the points of stage 5).

    python tests/measure.py [--base-port N] [--sizes N ...] [--window S] [--get-mb N] [--offered N] [--remembered N]

A measurement, to know and not to fix. It is no part of tests/run.py and it
decides nothing: each number is printed, and written as an observation into
the run's folder. Like everything that starts a Reticulum instance it runs on
the test Mac only.

For each size it makes a store with that many posts of 300 bytes, spread over
ten channels and put there through the store's own `put`, and measures

  1. at the store alone, with no network: what the node reads and writes to
     answer /node/offer and /rfed/offer, and what the asking node does with
     the answer;
  2. over Reticulum, a scripted peer and the node itself: one /node/offer,
     one /rfed/offer, and the node's own round with the scripted peer;
  3. over Reticulum, two nodes of this standard in step that hold the same
     items for their devices: how long one of their rounds takes, and what a
     minute of such rounds costs each of the two programs.

Then one answer of /node/get that fills the limit of one answer (100 MB).
Last, at the store alone: what working out what it wants costs a node that is
offered 100,000 entries and remembers 600,000 ids (section 10), 100,000 of
items it holds and 500,000 of items it has let go of.
"""

import argparse
import os
import resource
import shutil
import statistics
import subprocess
import sys
import threading
import time
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import RNS
from RNS.vendor import umsgpack

import harness
from device import Device, Node, Rig, ScriptedNode, channel
from harness import NETWORK_BOUND, TestFailure

sys.path.insert(0, harness.REPO)
from rfed import old, peers                 # noqa: E402    the node's own code, for what is measured at the store alone
from rfed.settings import DAY, Settings     # noqa: E402
from rfed.store import LOOKED_UP_AT_ONCE, POST, Store   # noqa: E402

CHANNELS = 10           # the channels the posts are spread over
BODY = 300              # the bytes of one post
ROUND_WAIT = 10.0       # the standard's wait between two rounds (section 9.1)

SETTINGS = """
[node]
name = {name}

[policy.default]
stamp_cost = 16
stamp_flexibility = 3

[propagation]
autopeer = no

[peering]
static_peers = {listed}
from_static_only = yes
"""


def pretty(address):
    return RNS.prettyhexrep(address)


def ms(seconds):
    return f"{seconds * 1000:.1f} ms"


def kb(count):
    return f"{count / 1000:.1f} kB"


def fill(path, count, body=BODY, channels=CHANNELS):
    """Make a store with `count` posts of `body` bytes, spread over `channels` channels, each with a
    stamp of 32 bytes that is worth 16. Returns (the channels, the ids, the seconds it took)."""
    hashes = [channel(f"measure/{n}") for n in range(channels)]
    ids = [os.urandom(16) for _ in range(count)]
    began = now = time.time()
    store = Store(path, Settings())
    with store:
        for n, id in enumerate(ids):
            store.put(id, POST, hashes[n % channels], os.urandom(body), os.urandom(32), 16, os.urandom(32), now)
    store.db.close()
    return hashes, ids, time.time() - began


def timed(act, times=5):
    """(the median of the seconds `act` took in `times` calls, after one call that is not counted; what it returned)"""
    result = act()
    took = []
    for _ in range(times):
        began = time.perf_counter()
        result = act()
        took.append(time.perf_counter() - began)
    return statistics.median(took), result


# ==============================================================================
# 1. at the store alone
# ==============================================================================

def alone(c, path, count, hashes):
    """The node's own code, called directly on a copy of the store, in which one device subscribes
    to every channel: the node then holds every item for a device of its own."""
    name = f"{count} items, the store alone"
    copy = path + ".alone"
    shutil.copy(path, copy)
    store = Store(copy, Settings())
    device = os.urandom(16)
    with store:
        store.hello(device, time.time(), True)
        for hash in hashes:
            store.subscribe(device, hash, False)
    # What Peers.wanted reads of the node: its store, whether a device holds a link, what LXMF asks, the settings.
    node = types.SimpleNamespace(store=store, settings=Settings(), links=types.SimpleNamespace(holds_link=lambda device: False),
                                 propagation=types.SimpleNamespace(asks=lambda: (0, 0)))

    def expire():
        with store:
            store.expire(time.time(), lambda device: False)

    def offer():
        with store:
            return store.offer()

    def write(offered):
        # As Peers._offer writes the answer (rfed/peers.py).
        return b"".join([peers.array_header(len(offered))]
                        + [b"\x93\xc4\x10" + hash + b"\xc4\x10" + id + peers.UINT[worth] for hash, id, worth in offered])

    def named():
        with store:
            return store.offer_named()

    def write_old(pairs):
        # As the old address writes its answer (rfed/old.py).
        return b"".join([peers.array_header(len(pairs))] + [b"\x92" + old.integers(hash) + old.integers(id) for hash, id in pairs])

    c.note("measure", f"{name}: the file", f"{os.path.getsize(copy) / 1e6:.1f} MB")
    c.note("measure", f"{name}: the node forgets what has outlived its time (done before every offer, asked or answered)",
           ms(timed(expire)[0]))
    took, offered = timed(offer)
    c.note("measure", f"{name}: /node/offer, reading the store", f"{ms(took)} for {len(offered)} entries")
    took, answer = timed(lambda: write(offered))
    c.note("measure", f"{name}: /node/offer, writing the answer", f"{ms(took)}, {kb(len(answer))}")
    took, read = timed(lambda: umsgpack.unpackb(answer))
    c.note("measure", f"{name}: the asking node reads that answer (RNS does, with its own msgpack)", ms(took))
    took, entries = timed(lambda: peers.Round.entries(None, read))
    c.note("measure", f"{name}: the asking node looks whether it is a list of entries", ms(took))
    took, wanted = timed(lambda: peers.Peers.wanted(node, entries))
    c.note("measure", f"{name}: the asking node works out what it wants of it (it remembers every id: each is looked up in the "
                      "store)", f"{ms(took)}, {len(wanted)} wanted")
    took, pairs = timed(named)
    c.note("measure", f"{name}: /rfed/offer, reading the store", f"{ms(took)} for {len(pairs)} pairs")
    took, answer = timed(lambda: write_old(pairs))
    c.note("measure", f"{name}: /rfed/offer, writing the answer as arrays of integers", f"{ms(took)}, {kb(len(answer))}")
    took, read = timed(lambda: umsgpack.unpackb(answer), times=1)
    c.note("measure", f"{name}: a node of this standard reads such an answer (RNS does, with its own msgpack)", ms(took))
    took, entries = timed(lambda: old.OldRound.entries(None, read), times=1)
    c.note("measure", f"{name}: and turns the arrays of integers into byte strings", ms(took))
    store.db.close()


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
    c.note("measure", f"{name}: the node forgets what has outlived its time (done before every offer, asked or answered)", ms(took))
    cases = (("every id is of an item the node holds (two nodes in step)", ids),
             ("every id is of an item the node has let go of, and a peer still offers", gone[:offered]),
             ("the node remembers none of the ids", [os.urandom(16) for _ in range(offered)]))
    for what, some in cases:
        entries = [(hashes[n % len(hashes)], id, 16) for n, id in enumerate(some)]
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
    with store:
        began = time.perf_counter()
        store.db.execute("UPDATE remembered SET arrived = arrived - ? WHERE arrived < ?", (150 * DAY, now - DAY))
        aged = time.perf_counter() - began
    began = time.perf_counter()
    expire()
    took = time.perf_counter() - began
    with store:
        left_over = store._one("SELECT COUNT(*) FROM remembered")
    c.note("measure", f"{name}: the {len(gone)} ids of the items it let go of are made 190 days old, and the node forgets them in "
                      "one go, in the transaction of one request",
           f"{took:.2f} s; {left_over} ids are remembered afterwards (making them old took {aged:.2f} s, and is no part of the node)")
    store.db.close()


# ==============================================================================
# 2 and 3. over Reticulum
# ==============================================================================

def wire():
    """(bytes sent, bytes received) by the rig's own Reticulum on its connections to the nodes.

    UNDOCUMENTED attributes `Interface.txb` and `Interface.rxb`: RNS documents
    no call for an interface's byte counts. Used by this measurement alone.
    """
    links = [interface for interface in RNS.Transport.interfaces if type(interface).__name__ == "TCPClientInterface"]
    return sum(interface.txb for interface in links), sum(interface.rxb for interface in links)


def of_process(pid, what):
    return subprocess.run(["ps", "-o", f"{what}=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()


def cpu_seconds(pid):
    """The processor time a program has used so far, as `ps` tells it: [[days-]hours:]minutes:seconds."""
    days, _, rest = of_process(pid, "time").rpartition("-")
    seconds = 0.0
    for part in rest.split(":"):
        seconds = seconds * 60 + float(part)
    return seconds + (int(days) * 86400 if days else 0)


def memory_mb(pid):
    """The memory a program holds now, as `ps` tells it (its resident set, which `ps` gives in units of 1024 bytes)."""
    said = of_process(pid, "rss")
    return int(said) * 1024 / 1e6 if said else 0.0


def node_on(rig, name, source, **more):
    """A node of this standard with a copy of the store `source` in its folder, and an identity. Not started."""
    node = Node(rig, name, loglevel=7, **more).make_identity()
    shutil.copy(source, os.path.join(node.folder, "rfed.db"))
    return node


def started(node, listed):
    """Start the node with these peers listed, and no other taken. Returns the seconds until it said it was up."""
    node.write_settings(SETTINGS.format(name=node.name, listed=", ".join(address.hex() for address in listed)))
    began = time.time()
    node.start()
    return node.up_at - began


def subscribes(node, hashes, name):
    """A device says hello at the node and subscribes to every channel. The node then holds every item for a device."""
    session, answer = Device(name).hello(node)
    answers = [session.ask("/channel/subscribe", [hash, False]) for hash in hashes]
    session.close()
    if answer[0] is not True or not all(type(given) is list and given[0] is True for given in answers):
        raise TestFailure(f"{name} could not subscribe at {node.name}: {harness.brief([answer] + answers)}")


def asks(session, path, data):
    """One request: (the seconds to its answer, the answer, the bytes the rig sent and received meanwhile)."""
    sent, received = wire()
    pending = session.send(path, data)
    answer = pending.wait(bulk=True)
    now = wire()
    return pending.seconds, answer, now[0] - sent, now[1] - received


def rounds(node, peer, mark):
    """How long each of the node's rounds with `peer` took, from line `mark` on, that began and ended there:
    from the line that says it begins to the line that says how it went, as the rig read them."""
    about = f"A round with peer {pretty(peer)} "
    took, begun = [], None
    with node.wrote:
        for line, at in zip(node.lines[mark:], node.times[mark:]):
            if about + "begins" in line:
                begun = at
            elif about + "worked: " in line and begun is not None:
                took.append(at - begun)
                begun = None
            elif about + "failed: " in line:
                begun = None
    return took


def after_a_round(node, peer):
    """Wait until a round of the node with `peer` is over: the next is then 10 seconds away."""
    node.wait_rounds(peer, 1, len(node.lines), ROUND_WAIT + 3 * NETWORK_BOUND)
    return len(node.lines)


def errors(nodes):
    return [line.strip()[:200] for node in nodes for line in node.lines if "[Error]" in line or "[Critical]" in line or "Traceback" in line]


def asked(rig, c, cleanup, path, count, hashes):
    """2. A node on the store, and a scripted peer it lists: the peer asks, and the node asks the peer."""
    name = f"{count} items, a scripted peer"
    asker = ScriptedNode(rig, f"a scripted peer ({count})")
    node = node_on(rig, f"measure-asked-{count}", path)
    cleanup(node.stop)
    c.note("measure", f"{name}: the node's start on that store, until it says it is up", f"{started(node, [asker.address]):.2f} s")
    rig.pace()          # the node asks for the path to its listed peer, and the rig's Reticulum answers with an announce
    node.wait_log(f"A round with peer {pretty(asker.address)} worked", ROUND_WAIT + 3 * NETWORK_BOUND)
    mark = len(node.lines)
    session = asker.link(node)

    def median(path, data, times=3):
        """The request, `times` times. No device subscribes yet, so the node's own rounds with the
        scripted peer carry next to nothing meanwhile."""
        found = [asks(session, path, data) for _ in range(times)]
        return (statistics.median(took for took, _, _, _ in found), found[-1][1],
                statistics.median(out for _, _, out, _ in found), statistics.median(back for _, _, _, back in found))

    took, answer, out, back = median("/node/offer", [])
    c.note("measure", f"{name}: /node/offer with the empty list, from the request leaving to the answer read",
           f"{took:.3f} s for {len(answer)} entries; the rig sent {kb(out)} and received {kb(back)}")
    old_caller = ScriptedNode(rig, f"an old-version caller ({count})", old=True).link(node)
    found = [asks(old_caller, "/rfed/offer", []) for _ in range(3)]
    c.note("measure", f"{name}: /rfed/offer with an empty list, the answer read as arrays of integers",
           f"{statistics.median(took for took, _, _, _ in found):.3f} s for {len(found[-1][1])} pairs; the rig received "
           f"{kb(statistics.median(back for _, _, _, back in found))}")
    old_caller.close()
    session.close()

    subscribes(node, hashes, f"a device at {node.name}")
    mark = after_a_round(node, asker.address)
    node.wait_rounds(asker.address, 3, mark, 3 * ROUND_WAIT + 4 * NETWORK_BOUND)
    took = rounds(node, asker.address, mark)
    carried = {len(umsgpack.packb(data)) for _, path, data, _ in asker.requests("/node/offer")}
    c.note("measure", f"{name}: the node's own round with the scripted peer, which offers nothing, while a device of the node "
                      f"subscribes to every channel (it holds all {count} items for that device)",
           f"{statistics.median(took):.3f} s (the median of {len(took)}); the data of its /node/offer was {sorted(carried)} byte(s)")
    c.note("measure", f"{name}: the node's memory at the end", f"{memory_mb(node.proc.pid):.0f} MB")
    wrong = errors([node])
    how = node.stop()
    c.note("measure", f"{name}: the node stopped, and what it wrote of errors", f"{how}; {wrong or 'none'}")


def in_step(rig, c, cleanup, path, count, hashes, window):
    """3. Two nodes on the same store, each listing the other, each with a device that subscribes to every channel."""
    name = f"{count} items, two nodes in step"
    one = node_on(rig, f"measure-one-{count}", path, listens=0)
    two = node_on(rig, f"measure-two-{count}", path, joins=[one])
    for node, other in ((one, two), (two, one)):
        cleanup(node.stop)
        started(node, [other.hash])
    for node in (one, two):
        subscribes(node, hashes, f"a device at {node.name}")
    marks = {node: after_a_round(node, other.hash) for node, other in ((one, two), (two, one))}
    cpu = {node: cpu_seconds(node.proc.pid) for node in (one, two)}
    began = time.time()
    time.sleep(window)
    watched = time.time() - began
    for node, other in ((one, two), (two, one)):
        took = rounds(node, other.hash, marks[node])
        said = node.round_lines(other.hash, marks[node])
        used = cpu_seconds(node.proc.pid) - cpu[node]
        c.note("measure", f"{name}: {node.name}, watched for {watched:.0f} s",
               f"{len(took)} round(s), the median {statistics.median(took):.3f} s and the longest {max(took):.3f} s; "
               f"the program used {used:.2f} s of processor time, {100 * used / watched:.1f} % of one core; it holds "
               f"{memory_mb(node.proc.pid):.0f} MB; its last round: {said[-1].split('] ')[-1].strip() if said else 'none'}")
    wrong = errors([one, two])
    hows = [node.stop() for node in (two, one)]
    c.note("measure", f"{name}: the nodes stopped, and what they wrote of errors", f"{hows}; {wrong or 'none'}")


def full_answer(rig, c, cleanup, megabytes, item=100_000):
    """One answer of /node/get that fills the limit of one answer: a store with `megabytes` MB of
    posts of 100 kB under one channel, and a scripted peer that asks for all of them at once."""
    count = megabytes * 1_000_000 // item
    name = f"a full answer of /node/get ({count} posts of {item // 1000} kB stored)"
    path = os.path.join(rig.log.rundir, "store-full.db")
    hashes, ids, took = fill(path, count, body=item, channels=1)
    asker = ScriptedNode(rig, "a scripted peer (full answer)")
    node = node_on(rig, "measure-full", path)
    cleanup(node.stop)
    started(node, [asker.address])
    rig.pace()
    node.wait_log(f"A round with peer {pretty(asker.address)} worked", ROUND_WAIT + 3 * NETWORK_BOUND)
    session = asker.link(node)
    at_rest, peak, watching = memory_mb(node.proc.pid), [0.0], threading.Event()

    def watch():
        while not watching.wait(0.05):
            peak[0] = max(peak[0], memory_mb(node.proc.pid))
    threading.Thread(target=watch, daemon=True).start()
    advertised = []
    own = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    sent, received = wire()
    pending = session.send("/node/get", ids, on_resource=lambda: advertised.append(time.time()))
    answer = pending.wait(bulk=True)
    now = wire()
    watching.set()
    told = node.wait_lines("and is handed", 1, 0, NETWORK_BOUND)
    c.note("measure", f"{name}: asked for all {count} at once",
           f"{len(answer) / 1e6:.1f} MB arrived in {pending.seconds:.2f} s; the answer's Resource was advertised "
           f"{advertised[0] - pending.sent:.2f} s after the request left; the rig received {(now[1] - received) / 1e6:.1f} MB; "
           f"the node said: {told[-1].split('] ')[-1].strip() if told else '?'}")
    c.note("measure", f"{name}: the node's memory", f"{at_rest:.0f} MB before, {peak[0]:.0f} MB at the most while it answered, "
           f"{memory_mb(node.proc.pid):.0f} MB after")
    c.note("measure", f"{name}: the asking program's memory (the rig's own, the most it ever held)",
           f"{own / 1e6:.0f} MB before, {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6:.0f} MB after")
    del answer
    took, answer, _, back = asks(session, "/node/get", ids)
    c.note("measure", f"{name}: asked for all of them again", f"{len(answer) / 1e6:.1f} MB arrived in {took:.2f} s")
    session.close()
    wrong = errors([node])
    how = node.stop()
    c.note("measure", f"{name}: the node stopped, and what it wrote of errors", f"{how}; {wrong or 'none'}")


def body(args):
    def run_body(log, c, cleanup):
        rig = Rig(log, args.base_port)
        for count in args.sizes:
            path = os.path.join(log.rundir, f"store-{count}.db")
            hashes, ids, took = fill(path, count)
            c.note("measure", f"{count} items: the store is filled through its own `put`, in one transaction", f"{took:.1f} s")
            alone(c, path, count, hashes)
            asked(rig, c, cleanup, path, count, hashes)
            in_step(rig, c, cleanup, path, count, hashes, args.window)
        if args.get_mb:
            full_answer(rig, c, cleanup, args.get_mb)
        if args.remembered:
            remembering(c, log.rundir, args.offered, args.remembered)
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="What one round of node peer sync costs at a store of real size. A measurement, not a check.")
    p.add_argument("--base-port", type=int, default=47160, help="the 127.0.0.1 port the rig listens on (default %(default)s)")
    p.add_argument("--sizes", type=int, nargs="*", default=[1000, 10000, 100000], help="the stored items (default %(default)s)")
    p.add_argument("--window", type=float, default=60.0, help="the seconds two nodes in step are watched (default %(default)s)")
    p.add_argument("--get-mb", type=int, default=105, help="the megabytes stored for the one full answer of /node/get; 0 leaves it out "
                                                           "(default %(default)s)")
    p.add_argument("--offered", type=int, default=100000, help="the entries offered to a node that remembers many ids (default %(default)s)")
    p.add_argument("--remembered", type=int, default=600000, help="the ids that node remembers; 0 leaves the measurement out "
                                                                  "(default %(default)s)")
    code = harness.run("measure", body(p.parse_args()))
    os._exit(code)
