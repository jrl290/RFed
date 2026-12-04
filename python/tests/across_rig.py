"""The other computer's part of the run across two computers (tests/across.py): the rig and the checks.

It is a rig like tests/run.py: the orchestrator with its scripted devices, a node it starts itself
(the near node), and one of the two Rust push bridges, started as tests/bridges.py starts it. The
far node is not its to start. tests/across.py starts that one on the first computer and tells this
program, on its first line of input, where it listens; from then on every line the far node
writes arrives on this program's input as the node writes it. So a check waits for a line of the
far node as it waits for a line of a node the rig started. What only the far node's own computer
can do, this program asks of tests/across.py with a line of its output: a look at the far node's
sockets and at what it costs its computer, and stopping it.

The rig's Reticulum, the near node and the bridge each join the far node's listener, and are
joined to each other on 127.0.0.1 as in every other run. No program runs Reticulum's transport.

    python tests/across_rig.py --near

runs all of it on one computer: the far node is then started here too, listening on 127.0.0.1,
and everything else is the same. That run gives the times to set beside the ones across the link.

The checks are the ones tests/run.py and tests/bridges.py have, with the far node where a near
one stands there. They check no new behaviour. What this run adds is how long each step takes,
the far node's own sockets, and a count of the answers of one packet that crossed the link.

One thing is not as in tests/bridges.py. There the one node learns the bridge's rfed.push by
asking the network. Here both nodes wait for the bridge's own announce of it, which leaves the
bridge 30 or 40 seconds after its start: most of this run's time is that wait. Each node hears
what the other asks, and stock Reticulum, with its transport off, can then answer one node's
question at the other and name itself as the way to the bridge, a way on which it carries nothing
(REPORT.md, point 214).

    python tests/across_rig.py --near --ask

runs that way on purpose: the far node is then misled about the way to the bridge, and its next
wake through the bridge is lost. The run shows what section 6.3 has a node do about it: the wake
is not proved, the node drops the path, asks afresh when Reticulum's time for the proof has
passed once more, and the wake's second try goes on the way the answer brings (tests/across.py
--ask does the same across the two computers).
"""

import argparse
import contextlib
import json
import os
import platform
import queue
import re
import signal
import subprocess
import sys
import threading
import time

import RNS

import bridges
import harness
from across import ASK, LOOK_BOUND, MEMORY_LIMIT, SETTINGS, access, write_far
from device import (QUIET, Alias, Device, Distro, Node, Rig, RustBridge, channel, pn_stamp, post_hash, proof_time, stamp, stamp_value,
                    transient_id, unpack, upload, wake_id)
from harness import NETWORK_BOUND, START_BOUND, TestFailure, same
from run import (HELLO, at_rest, ended, fetch, gave, gave_in_all, hosting, listing, logs, not_given_live, pretty, register, relay,
                 seconds_in, subscribe, tails, the_end, wake_of)

NEED = 4                # what a post's stamp must be worth at these nodes: their cost 6 less their flexibility 2
LARGE = 990_000         # bytes of each of the three posts of the large hand-over
# How long the near node's two rounds at the start that hands the megabytes over may take, the
# one that asks for the path and the one that offers and hands over: what tests/run.py gives such
# a start on 127.0.0.1.
BULK_BOUND = 2 * NETWORK_BOUND
# How long the two nodes may wait for the bridge's own announce of its rfed.push. It is no wait
# for the network: the port of Reticulum under a bridge sends the bridge's own announces one at
# a time, 10 seconds apart, and rfed.push is the last of them, 40 seconds after the start of
# Apple's bridge and 30 after the start of Google's.
ANNOUNCES_BOUND = 60.0


class Elsewhere:
    """What a `Node` asks of its process, for a program that runs on another computer."""
    returncode = None

    def poll(self):
        return self.returncode


class Far(Node):
    """The far node: the program `python -m rfed` behind the listener that everything else joins.
    The rig has its address and every line it writes, as of any `Node`. It does not start it as
    one: the far node joins nothing, and the rig joins it."""

    name = "far"

    def __init__(self, at):
        self.at = at                # where it listens: {"host", "port", "name", "passphrase"}
        self.rig = None             # set once the rig's Reticulum runs
        self.hash = None
        self.ended = None
        self.lines, self.times = [], []
        self.wrote = threading.Condition()

    def up(self):
        """Wait until the program has said that it is up. The line names its address."""
        said = self.wait_log("is up", START_BOUND)
        self.hash = bytes.fromhex(said.split("RFed node <")[1].split(">")[0])

    def accepted(self):
        """Where each connection came from that the far node's listener accepted, over the whole
        run: Reticulum writes each in the node's log, as "host:port"."""
        return [line.split("/")[-1].split("]")[0] for line in self.log_lines("Spawned new TCPClient Interface: ")]


class FarHere(Far):
    """With --near: the far node on this computer, started here, listening on 127.0.0.1."""

    def __init__(self, log, at):
        super().__init__(at)
        self.folder = os.path.join(log.rundir, "far")
        self.proc = subprocess.Popen(write_far(self.folder, at), cwd=harness.REPO, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True, encoding="utf-8")
        self.reader = threading.Thread(target=self._read, args=(self.proc, os.path.join(self.folder, "output-1.log")), daemon=True)
        self.reader.start()

    def sockets(self):
        return harness.sockets(self.proc.pid)

    def load(self):
        return {"footprint": harness.own_memory(self.proc.pid), "most": None, "limit": MEMORY_LIMIT, "cpu": None, "load": None}


class FarThere(Far):
    """The far node on the other computer, where tests/across.py started it and will stop it."""

    folder = "far.log, in the run's folder on the far node's computer"

    def __init__(self, at, driver):
        super().__init__(at)
        self.driver = driver
        self.proc = Elsewhere()

    def took(self, line):
        """One line the far node wrote has arrived."""
        with self.wrote:
            self.lines.append(line)
            self.times.append(time.time())
            self.wrote.notify_all()

    def is_over(self, code):
        """The far node has ended, and every line it wrote has arrived."""
        with self.wrote:
            self.proc.returncode = code
            self.wrote.notify_all()

    def sockets(self):
        return self.driver.ask("sockets")

    def load(self):
        return self.driver.ask("load")

    def stop(self):
        if self.proc.returncode is not None:
            return f"{self.name} had exited ({self.proc.returncode})"
        if self.driver.gone:
            return f"{self.name} is left to tests/across.py, which is gone and stops it as it goes"
        told = self.driver.ask("stop")      # every line the node wrote arrives before this answer does
        self.ended = time.time()
        return f"{self.name} {told['how']} ({told['code']})"


class Driver:
    """tests/across.py on the far node's computer, as this program has it: its lines arrive on the
    input, and what is asked of it leaves on the output."""

    def __init__(self):
        sys.stdin.reconfigure(encoding="utf-8", errors="replace")
        self.told = json.loads(sys.stdin.readline()[1:])
        self.answers = queue.Queue()
        self.gone = False           # the input has closed
        self.done = False           # the run is over: the input may close

    def serve(self, far):
        threading.Thread(target=self._read, args=(far,), daemon=True).start()

    def _read(self, far):
        for line in sys.stdin:
            if line[:1] == "L":
                far.took(line[1:])
            elif line[:1] == "X":
                far.is_over(int(line[1:]))
            elif line[:1] == "R":
                self.answers.put(json.loads(line[1:]))
        self.gone = True
        if not self.done:
            # tests/across.py is gone, or the connection to it. Nothing here outlives it: the
            # run ends as if it had been told to stop, and stops everything it started.
            os.kill(os.getpid(), signal.SIGTERM)

    def ask(self, what):
        if self.gone:
            raise TestFailure(f"tests/across.py is gone: \"{what}\" cannot be asked of it")
        print(ASK + json.dumps({"ask": what}), flush=True)
        try:
            return self.answers.get(timeout=LOOK_BOUND)["answer"]
        except queue.Empty:
            raise TestFailure(f"tests/across.py did not answer \"{what}\" within {LOOK_BOUND:g} s")


# ==============================================================================
# The checks
# ==============================================================================

def a_device(node, c, where, clock, since):
    """Part 1: what a device does with a node, each step timed. The same steps run at the far node,
    across the link, and at the near node, on 127.0.0.1. Returns the device that was sent a push,
    and how many it was sent."""
    first = channel(f"across/first, at the {where} node")
    ann, bob, carol = [Device(f"{name}, at the {where} node") for name in ("ann", "bob", "carol")]
    at = f"(the {where} node) "

    with clock(f"{where}: a link is opened and identified, and its hello is answered"):
        sa, answer = ann.hello(node)
    c.equal("3.2", at + "a device opens a link to the node's rfed.link, identifies, and its first hello is answered "
                        "[true, [], [], [], [], 0, nil]", answer, [True, [], [], [], [], 0, None])
    with clock(f"{where}: one request and its answer (/channel/subscribe)"):
        answer = sa.ask("/channel/subscribe", [first, False])
    c.equal("4.1", at + "a request and its answer: /channel/subscribe [channel, false] is answered [true], and list 1 of the "
                        "next hello names the channel", [answer, sa.ask("/hello", HELLO)[1]], [[True], [[first, False]]])

    sb, _ = bob.hello(node)
    post = f"a post handed in at the {where} node".encode()
    its_stamp = stamp(first, post, at_least=NEED)
    began = time.time()
    answer = sb.ask("/channel/publish", [first, post, its_stamp])
    pushed = sa.wait_pushes(1)
    since(f"{where}: a post is handed in, and is on a second device's link (the scripted device takes a push in after 0.05 s)", began)
    c.equal("3.4", at + "a post that one device hands in is answered [true], and pushed to a second device that holds a link "
                        "and is subscribed to the channel", [answer, pushed], [[True], [["/channel/delivery", [first, post]]]])

    sc, _ = carol.hello(node)
    hosting(node, carol)        # carol hosts her wake address and announces it; the node's Reticulum has taken in the path
    with clock(f"{where}: a relay is registered (/notify/register)"):
        relay(sc, carol.alias)
    listed = sc.ask("/hello", HELLO)[3]
    sc.close()
    c.equal("6.2", at + "a device registers for wakes: the node heard the announce of its wake address, /notify/register "
                        "[the alias's public key, nil] is answered [true], and list 3 of the next hello names the relay "
                        "[wake address, nil]", listed, [[carol.alias.address, None]])

    text = f"left at the {where} node for carol"
    message = bob.message_to(carol.identity, text)
    its_stamp = pn_stamp(message, at_least=1)
    mark = len(node.lines)
    began = time.time()
    answer = sb.ask("/propagation/upload", upload(message, its_stamp))
    wakes = carol.alias.wait_wakes(1)
    since(f"{where}: a message is left for a device that holds no link, and its wake is at the device's wake address", began)
    c.check("6.3", at + "a message is left at the node for a device that holds no link: /propagation/upload is answered [true], "
                        "and the node wakes the device with one packet straight to its wake address, which names the node's "
                        "link address and the message's hash",
            same(answer, [True]) and same(wakes, [[node.hash, transient_id(message), None]])
            and logs(node, not_given_live(carol, "an LXMF message", carol.address, "a wake is due for its 1 relay(s)"), mark), [answer, wakes])
    told, after = ended(node, carol.alias, transient_id(message), mark), proof_ms(node, carol.alias, transient_id(message), mark)
    c.check("6.3", at + f"the node asked for Reticulum's proof of that packet, and the device's wake address proves all (section "
                        f"6.5): the node's Reticulum took the proof, {after} ms after the packet left as it counts them, and the "
                        f"wake is done at its first try", told == ["try 1", "proved 1"] and after is not None, told)
    sc, hello = carol.hello(node)
    with clock(f"{where}: the device fetches the message (LXMF's /get, three requests)"):
        got = fetch(sc)
    c.check("8", at + "and the device, woken, links to the node, is told by its hello that one message waits, fetches it with "
                      "LXMF's /get on its link, and reads it",
            hello[5] == 1 and same(got, [message]) and carol.read(got[0]) == text, [hello, len(got)])
    for session in (sa, sb, sc):
        session.close()
    return ann, len(pushed)


def proof_ms(node, alias, hash, mark):
    """After how many ms Reticulum's proof of a wake came, as the node's own line about it says."""
    lines = node.log_lines(f"{wake_of(alias, hash)} was proved, ", mark)
    found = re.search(r"its proof came after (\d+) ms", lines[-1]) if lines else None
    return int(found.group(1)) if found else None


def fresh_way(c, far, bridge, alias, hash, mark, told, two_hops):
    """With the far node misled about the way to the bridge (REPORT.md, point 214): what section 6.3
    has it do when its wake is then not proved. `told` is the story of that wake as the far node
    wrote it, from its line `mark` on; `two_hops` what Reticulum gives a packet two hops away."""
    about = wake_of(alias, hash)
    left, failed = far.log_lines(about + " left, ", mark), far.log_lines(about + " was not proved, ", mark)
    left_at, done_at = far.when(about + " left, ", mark), far.when(about + " was proved, ", mark) + far.when(about + " was not delivered", mark)
    ways = far.log_lines(f"Destination {pretty(bridge.address)} is now", mark)
    T = seconds_in(failed[0], "Reticulum gave") if failed else None
    waited = seconds_in(left[1], "try 2,") if len(left) >= 2 else None
    took = round(done_at[0] - left_at[0], 1) if done_at and left_at else None
    c.check("6.3", f"(the way that fails, on purpose) the far node's next wake through the bridge leaves on that way as its try 1, "
                   f"and ends at the near node. Reticulum reports no proof when the {T} s it gives a packet two hops away are "
                   f"over. The far node drops the path, and when that time has passed once more it asks the network afresh; the "
                   f"bridge answers, and the far node's way is the one hop over the bridge's own connection again. Try 2 goes "
                   f"{waited} s after the failure, reaches the bridge and is proved: the wake is done {took} s after its first "
                   f"packet left",
            told == ["try 1", "unproved 1", "asked", "try 2", "proved 2"] and T is not None and abs(T - two_hops) < 0.001
            and waited is not None and T <= waited < T + 0.5 and bool(ways) and all("is now 1 hops away" in line for line in ways),
            [told, T, waited, took, tails(ways)])


def joined(c, far, near, bridge, source, when):
    """The far node's own sockets, and those of the three programs that joined it."""
    theirs = far.sockets()
    listener, to_far = f"{far.at['host']}:{far.at['port']} (LISTEN)", f"->{far.at['host']}:{far.at['port']} "
    peers = sorted(each.split("->")[1].split(" ")[0] for each in theirs if "->" in each)
    c.check("link", f"({when}) the far node's own sockets, as lsof names them on the far node's computer: one listener, on "
                    f"{far.at['host']}:{far.at['port']}, and three connections to it, each from {source}. It holds no other "
                    f"socket: it spoke with {source} alone",
            theirs.count(listener) == 1 and len(theirs) == 4 and len(peers) == 3
            and all(peer.rsplit(":", 1)[0] == source for peer in peers), theirs)
    mine = {"the rig": harness.sockets(os.getpid()), "the near node": harness.sockets(near.proc.pid), "the bridge": bridge.sockets()}
    # (lsof names a socket once for each file descriptor a program holds on it, and the bridge holds two on each.)
    reach = {name: sorted({each.split("->")[0] for each in held if to_far in each}) for name, held in mine.items()}
    others = {name: [each for each in held if to_far not in each and "127.0.0.1:" not in each] for name, held in mine.items()}
    c.check("link", f"({when}) the rig, the near node and the bridge each hold one connection to the far node's listener, and "
                    f"the three are the far node's three, with the same ports at both ends: each reached the far node across "
                    f"the link. Every other socket the three hold is on 127.0.0.1",
            all(len(ends) == 1 for ends in reach.values()) and sorted(ends[0] for ends in reach.values() if ends) == peers
            and not any(others.values()), [reach, peers, others])


def checks(rig, c, cleanup, far, kind, source, computer, times, ask=False):
    """All the checks. `times` takes how long each step took, by the step's name."""
    @contextlib.contextmanager
    def clock(step):
        began = time.time()
        yield
        times[step] = round(time.time() - began, 3)

    def since(step, began):
        times[step] = round(time.time() - began, 3)

    built = RustBridge.built(kind)
    c.check("6.4", f"{RustBridge.LABELS[kind]} is built on this machine, at {RustBridge.program(kind)}", built is not None, built)
    if built is None:
        return
    c.note("6.4", f"{RustBridge.LABELS[kind]} was built from", built)
    c.note("link", "the far node runs on", f"Python {computer[0]} for {computer[1]}" + (", translated by Rosetta" if computer[2] else "")
           + f"; it listens on {far.at['host']}:{far.at['port']}"
           + (", with a network name and a passphrase made for this run" if far.at.get("name") else
              ", with no network name and no passphrase: the port of Reticulum under the bridge cannot use them"))

    # ---- the two computers are joined
    with clock("the rig asks the network for the far node, and has its answer"):
        rig.finds(far.hash, "the far node")
    c.check("2", "the far node announced itself at its start, when nothing had joined its listener yet. Asked for the path to "
                 "its rfed.link, it answers with its announce, and the rig knows it", RNS.Identity.recall(far.hash) is not None)
    near = Node(rig, "near", SETTINGS.format(name="near", more=listing(far.hash)), outside=True, loglevel=7)
    cleanup(near.stop)
    near.start()
    c.check("9.1", "the near node joins the far node's listener and announces itself at its start. The far node hears the "
                   "announce across the link, and takes the near node for a peer",
            logs(far, f"Node {pretty(near.hash)} announced itself (version 3): it is a peer now"))
    first = near.wait_rounds(far.hash, 1)
    listed = logs(near, f"Listed peer {pretty(far.hash)} is a node of this standard: the address is its rfed.link")
    asked, answered = near.when("no path to it is known. The network is asked for one"), near.when(f"Listed peer {pretty(far.hash)} is a node")
    if asked and answered:
        times["the near node asks the network for the node it lists, and knows it by the answer"] = round(answered[0] - asked[0], 3)
    c.check("9.1", "a listed address needs no announce: the near node lists the far node and has never heard it. It asks the "
                   "network for the path, the far node's answer crosses the link, and by the identity behind it the near node "
                   "knows the address for the rfed.link of a node of this standard. Each node is now the other's peer",
            "no path to it is known. The network is asked for one" in first[0] and listed, tails(first))

    failure = None
    try:
        the_parts(rig, c, cleanup, far, near, kind, source, clock, since, times, ask)
    except TestFailure as e:
        failure = str(e)
        raise
    finally:
        counted(rig, c, far, near, failure)
        for step, seconds in times.items():
            c.note("time", step, f"{seconds:.3f} s")


def the_parts(rig, c, cleanup, far, near, kind, source, clock, since, times, ask):
    # ---- part 1: a device with the far node, and the same with the near node
    ann, pushes = a_device(far, c, "far", clock, since)
    a_device(near, c, "near", clock, since)

    # ---- part 2: node peer sync. First a hand-over of megabytes, from the near node to the far node.
    # A post has at most a megabyte, so megabytes in one hand-over are several posts in one offer.
    # They are put into the near node's store while it is stopped, through the store's own `put`,
    # as tests/run.py does for its hand-overs of megabytes: all of them are then still to offer
    # when the node starts, and go in one hand-over.
    big = channel("across/large posts")
    reader = Device("a reader at the far node")
    subscribe(reader, far, big)
    at_rest((far, near), 1.0)
    near.stop()
    large = [os.urandom(LARGE) for _ in range(3)]
    stock_up(near, big, large)
    size = 3 * LARGE / 1e6
    marks = {far: len(far.lines), near: len(near.lines)}
    near.start()
    with_far = f"A round with peer {pretty(far.hash)} "
    rounds = near.wait_rounds(far.hash, 2, marks[near], BULK_BOUND)
    taken = far.wait_lines(f"Peer {pretty(near.hash)} handed over ", 1, marks[far])
    began, worked = near.when(with_far + "begins", marks[near]), near.when(with_far + "worked: ", marks[near])
    took = worked[0] - max([at for at in began if at <= worked[0]] or [worked[0]]) if worked else 0.0
    times[f"a hand-over of {size:.2f} MB from the near node to the far node, from the round's beginning to its end"] = round(took, 3)
    c.check("9.2", f"the offer and the hand-over, from the near node to the far node: three posts of {LARGE} bytes are still to "
                   f"offer when the near node starts. Its first round finds no path to the node it lists and asks the network, "
                   f"as at every start. With the far node's answer the next round runs: one offer of three posts crosses the "
                   f"link, the far node wants all three, which its device is subscribed for, and the near node hands them over "
                   f"as one Resource of {size:.2f} MB, in {took:.1f} s from the round's beginning to Reticulum's word that the "
                   f"Resource is complete. The far node takes in all three",
            "no path to it is known. The network is asked for one" in rounds[0] and gave(rounds[1]) == [1, 3, 3, 3]
            and len(taken) == 1 and "handed over 3 item(s): 3 taken in" in taken[0] and 0.0 < took < BULK_BOUND, tails(rounds + taken))
    with clock("far: a link is opened and identified, and the hello lists what waits"):
        sr, hello = reader.hello(far)
    with clock(f"far: the device pulls the {size:.2f} MB that wait for it"):
        pages = sr.drain(big, bulk=True)
    sr.close()
    got = [post for page in pages for post in page[0]]
    c.check("9.3", f"each byte arrives as it was made: the far node's device is told by its hello that three posts wait, pulls "
                   f"them across the link in {len(pages)} page(s), and has the three posts that were put into the near node's store",
            same(hello[4], [[big, 3]]) and sorted(got) == sorted(large), [hello[4], [len(post) for post in got]])

    # ---- the bridge joins: the rig, the near node, and the far node's listener
    bridge_marks = {far: len(far.lines), near: len(near.lines)}
    bridge = RustBridge(rig, near, kind, "bridge")
    cleanup(bridge.stop)
    bridge.start()
    if ask:
        # The way that fails (REPORT.md, point 214): each node learns the bridge by asking the
        # network, as tests/bridges.py has its one node do it, the near node in the second after
        # the far node. Stock Reticulum at the near node then answers the far node's request with
        # itself as the way, and carries nothing that is sent that way.
        bridges.introduce(far, c, bridge, bridge_marks[far])
        time.sleep(1.0 - time.time() % 1.0)
        bridges.introduce(near, c, bridge, bridge_marks[near])
        time.sleep(QUIET)       # what the near node's Reticulum sent on to the far node has arrived by now
        ways = far.log_lines(f"Destination {pretty(bridge.address)} is now", bridge_marks[far])
        sent_on = near.log_lines("answering waiting discovery path request", bridge_marks[near])
        c.check("6.3", "(the way that fails, on purpose: REPORT.md, point 214) each node learnt the bridge's rfed.push by asking the "
                       "network, the near node in the second after the far node. The near node's Reticulum, with its transport "
                       "off, sent the bridge's answer on to the far node as an answer of its own, and the far node's Reticulum "
                       "took it: its way to the bridge is now 2 hops, through the near node, which carries nothing sent that way",
                bool(ways) and "is now 2 hops away via" in ways[-1] and bool(sent_on), tails(ways + sent_on))
    else:
        # Both nodes take the bridge's rfed.push from the bridge's own announce, and neither asks
        # the network for it.
        learnt = [node.learns_path(bridge.address, bridge_marks[node], ANNOUNCES_BOUND) for node in (far, near)]
        times["both nodes have the bridge's rfed.push from its own announce, counted from the bridge's start"] = round(time.time() - bridge.started, 3)
        c.check("6.3", f"({bridge.label}) the port of Reticulum under the bridge sends the bridge's own announces one at a time, "
                       f"some seconds apart, and rfed.push is the last of its {len(bridge.addresses)}. Each node's Reticulum takes "
                       f"it in from that announce, {time.time() - bridge.started:.0f} s after the bridge's start, and has the way "
                       f"to the bridge and its key: one hop, over the bridge's own connection to the node. Neither node asks the "
                       f"network for it (REPORT.md, point 214)",
                all("is now 1 hops away" in line for line in learnt), tails(learnt))
    joined(c, far, near, bridge, source, "with everything joined")

    # ---- part 2, the small hand-overs: an item made at one node reaches a device of the other
    x = channel("across/x")
    club = Distro(rig, "across/club")
    abe, ben, amy, bea = [Device(name) for name in ("abe, who holds a link at the far node", "ben, who holds a link at the near node",
                                                    "amy, who hands in at the far node", "bea, who hands in at the near node")]
    held = {}
    for device, node in ((abe, far), (ben, near)):
        held[device] = register(device, node, club, stay=True)
        held[device].ask("/channel/subscribe", [x, False])
    (sa, _), (sb, _) = amy.hello(far), bea.hello(near)
    marks = {far: len(far.lines), near: len(near.lines)}
    p1, p2 = b"a post made at the far node", b"a post made at the near node"
    m1 = amy.message_to(club.identity, "a message for the Distro, made at the far node")
    stamps = [stamp(x, p1, at_least=NEED), pn_stamp(m1, at_least=1), stamp(x, p2, at_least=NEED)]
    began = time.time()
    answers = [sa.ask("/channel/publish", [x, p1, stamps[0]])]
    first = held[ben].wait_pushes(1)
    since("a post made at the far node is on the link of a device of the near node", began)
    began = time.time()
    answers.append(sa.ask("/propagation/upload", upload(m1, stamps[1])))
    second = held[ben].wait_pushes(2)
    since("a message for a Distro made at the far node is on the link of a device of the near node", began)
    handed = wait_handed(far, near.hash, marks[far], 2)
    c.check("9", "a post and a message for a Distro, made at the far node, reach a device of the near node that holds its link "
                 "there, each within 5 seconds: the far node offers the near node what is new, the near node asks for what "
                 "its device is here for, the far node hands it over as a Resource, and the near node pushes it as if a "
                 "device had handed it in",
            all(same(answer, [True]) for answer in answers) and same(first, [["/channel/delivery", [x, p1]]])
            and same(second[1:], [["/lxmf/delivery", m1]]) and handed[1:] == [2, 2, 2], [answers, handed, tails(far.round_lines(near.hash, marks[far]))])
    began = time.time()
    answer = sb.ask("/channel/publish", [x, p2, stamps[2]])
    third = held[abe].wait_pushes(3)
    since("a post made at the near node is on the link of a device of the far node", began)
    handed = wait_handed(near, far.hash, marks[near], 1)
    c.check("9", "and the other way: a post made at the near node reaches a device of the far node that holds its link there "
                 "within 5 seconds, by one offer and one hand-over across the link",
            same(answer, [True]) and same(sorted(third[:2]), sorted([["/channel/delivery", [x, p1]], ["/lxmf/delivery", m1]]))
            and same(third[2:], [["/channel/delivery", [x, p2]]]) and handed == [1, 1, 1, 1], [answer, handed, tails(near.round_lines(far.hash, marks[near]))])
    for session in (sa, sb, held[abe], held[ben]):
        session.close()
    pushed_to, pushes = [ann, abe], pushes + len(third)

    # ---- part 3: a wake from the far node through the bridge
    bob, friend = Device("bob, whose home node is the far node"), Device("bob's friend")
    bob.alias = Alias(rig, "bob's alias")       # it hosts nothing and announces nothing: only the far node and the bridge know its wake address
    token = bridge.register(bob.alias, "bob's token", "production")
    session, _ = bob.hello(far)
    relay(session, bob.alias, bridge)
    session.close()
    sf, _ = friend.hello(far)
    message = friend.message_to(bob.identity, "for bob, who holds no link")
    its_stamp = pn_stamp(message, at_least=1)
    mark = len(far.lines)
    began = time.time()
    answer = sf.ask("/propagation/upload", upload(message, its_stamp))
    if ask:
        two_hops = proof_time(bridge.address, more=1)       # what Reticulum gives a packet for its proof on a way one hop longer than the rig's own
        told = ended(far, bob.alias, transient_id(message), mark, bound=6 * two_hops + 3 * NETWORK_BOUND)
        fresh_way(c, far, bridge, bob.alias, transient_id(message), mark, told, two_hops)
    push, data, packet = bridge.wait_push("bob's token")
    since("a message is left at the far node for a device that holds no link, and its push is in the bridge's file"
          + (", after the wake's second try (the way that fails, on purpose)" if ask else ""), began)
    if not ask:
        told, after = ended(far, bob.alias, transient_id(message), mark), proof_ms(far, bob.alias, transient_id(message), mark)
        c.check("6.3", f"({bridge.label}) the far node asked for Reticulum's proof of that packet, and the bridge's rfed.push proves "
                       f"all: the far node's Reticulum took the proof the port of Reticulum under the bridge made, {after} ms "
                       f"after the packet left as it counts them, and the wake is done at its first try",
                told == ["try 1", "proved 1"] and after is not None, told)
    carried, id = unpack(data), wake_id(bob.alias.address, transient_id(message))
    c.check("6.3", f"({bridge.label}) a wake from the far node through the bridge: the device registers its token at the bridge "
                   f"and a relay through the bridge at its home node, the far node. A message is left there while the device "
                   f"holds no link, and the far node sends the bridge one packet [wake address, id, encrypted wake] across the "
                   f"link ({len(data)} bytes of data in a packet of {packet}). The bridge writes one push for the token filed "
                   f"under that wake address, with the id, the first 16 bytes of SHA-256(wake address | message), as 32 hex "
                   f"characters",
            same(token, [True]) and same(answer, [True]) and type(carried) is list and len(carried) == 3
            and carried[0] == bob.alias.address and carried[1] == id and push["payload"]["rfed"]["id"] == id.hex()
            and push["collapse_id"] == (id.hex() if bridge.collapses else None) and bridge.no_push("bob's token"), [carried, push])
    c.equal("6.3", "and the wake in the push opens with the device's alias alone: it names the far node's link address and the "
                   "message's hash", bob.alias.open(push), [far.hash, transient_id(message), None])
    sf.close()

    # ---- part 4: the home node and the backup node wake for one message
    news = channel("across/news")
    app, poster = Device("the app, whose home node is the far node and whose backup node is the near node"), Device("a friend of the app's user")
    app.alias = Alias(rig, "the app's alias")
    token = bridge.register(app.alias, "the app's token", "production")
    answers = []
    for node, hello in ((far, [True, None]), (near, [False, None])):
        session = app.link(node)
        answers += [session.ask("/hello", hello)[:1], session.ask("/channel/subscribe", [news, True])]
        relay(session, app.alias, bridge)
        session.close()
    # The app activates its backup registration, as it does when it finds its home node down (section 7.3).
    session, hello = app.hello(near, since=0)
    session.close()
    sp, _ = poster.hello(far)
    post = b"news for the app, made at its home node"
    its_stamp, hash = stamp(news, post, at_least=NEED), post_hash(news, post)
    marks = {far: len(far.lines), near: len(near.lines)}
    began = time.time()
    answer = sp.ask("/channel/publish", [news, post, its_stamp])
    one = bridge.wait_push("the app's token")[0]
    since("a post is made at the home node (far), and the push of one node's wake for it is in the bridge's file", began)
    two = bridge.wait_push("the app's token")[0]
    since("and the push of the other node's wake for it, after node peer sync brought the post to the backup node (near)", began)
    sp.close()
    told = [ended(node, app.alias, hash, marks[node]) for node in (far, near)]
    c.check("6.3", f"({bridge.label}) each node's wake is proved by itself: the far node's Reticulum and the near node's each took "
                   f"the bridge's proof of its own packet, and each wake is done at its first try",
            told == [["try 1", "proved 1"]] * 2, told)
    wakes, id = [app.alias.open(push) for push in (one, two)], wake_id(app.alias.address, hash)
    c.check("6.4", f"({bridge.label}) a message woken for by both the home node and the backup node has one id. The app is "
                   f"registered at its home node, the far node, and has activated its registration at its backup node, the "
                   f"near node; its relay at both goes through the bridge. A post made at the home node while the app holds "
                   f"no link wakes it there, reaches the backup node by node peer sync across the link, and wakes it there "
                   f"too. The bridge writes two pushes for the app's token, and both carry the same id"
                   + (", which is their collapse id as well: Apple shows one notification" if bridge.collapses else
                      ": the app shows one notification for one id"),
            same(token, [True]) and all(same(each, [True]) for each in answers + [answer])
            and [push["payload"]["rfed"]["id"] for push in (one, two)] == [id.hex()] * 2
            and [push["collapse_id"] for push in (one, two)] == [id.hex() if bridge.collapses else None] * 2
            and bridge.no_push("the app's token"), [answers, one, two])
    c.check("6.3", "the two wakes say where the post waits: one names the home node's link address and the other the backup "
                   "node's, and both name the same post and its channel",
            sorted(wake[0] for wake in wakes) == sorted([far.hash, near.hash]) and all(same(wake[1:], [hash, news]) for wake in wakes), wakes)
    pulled = []
    for node in (far, near):
        session, hello = app.hello(node)
        pulled.append([hello[4], session.pull(news)[0][1]])
        session.close()
    c.equal("7.2", "and the device has the same post from both nodes, and knows it by its hash: each hello lists one post "
                   "waiting, and the post it pulls at the home node and the one it pulls at the backup node are the same bytes",
            pulled, [[[[news, 1]], [post]]] * 2)

    # ---- the far node's sockets once more, and what it cost its computer
    joined(c, far, near, bridge, source, "at the end")
    accepted = far.accepted()
    c.check("link", f"over the whole run the far node's listener accepted four connections, as Reticulum wrote each in the "
                    f"node's log, and every one came from {source}: the rig's, the near node's at each of its two starts, and "
                    f"the bridge's", len(accepted) == 4 and all(each.rsplit(":", 1)[0] == source for each in accepted), accepted)
    load = far.load()
    held = [each for each in load["footprint"] + [load["most"]] if each is not None]
    c.check("load", f"what the far node cost its computer: it holds {load['footprint'][0]} MB as macOS counts a process's own "
                    f"memory (the most it held: {load['footprint'][1]} MB"
                    + (f"; the most `ps` showed of it: {load['most']} MB" if load["most"] is not None else "") + ")"
                    + (f", it used {load['cpu']} of processor time, and the computer's load averages are {load['load']}" if load["cpu"] else "")
                    + f". The run would have stopped it at {load['limit']} MB", held and max(held) < load["limit"], load)
    ways = {node: node.log_lines(f"Destination {pretty(bridge.address)} is now", bridge_marks[node]) for node in (far, near)}
    onward = [line for node in (far, near) for line in node.log_lines("answering waiting discovery path request")]
    if ask:
        c.check("6.3", f"(the way that fails, on purpose) at the end the far node's way to the bridge's rfed.push is the one hop over "
                       f"the bridge's own connection again, and the near node's was that one hop throughout. Over the run the two "
                       f"nodes' Reticulum sent {len(onward)} announce(s) on as an answer to a path request of the other's",
                bool(ways[far]) and "is now 1 hops away" in ways[far][-1] and bool(ways[near])
                and all("is now 1 hops away" in line for line in ways[near]), tails(ways[far] + ways[near] + onward))
    else:
        c.check("6.3", "to the end each node's way to the bridge's rfed.push is the one hop over the bridge's own connection, and "
                       "over the whole run neither node's Reticulum answered a path request of the other's with an announce it had "
                       "taken in, which would name itself as the way (REPORT.md, point 214)",
                all(ways.values()) and all("is now 1 hops away" in line for each in ways.values() for line in each) and not onward,
                tails(ways[far] + ways[near] + onward))
    sockets = bridge.sockets()
    panics = [line for line in bridge.lines if "panicked" in line or "PANIC" in line]
    c.check("6.4", f"({bridge.label}) every network socket the bridge holds is on 127.0.0.1 or its one connection to the far "
                   f"node: it contacted neither Apple nor Google. It wrote no panic",
            sockets and all("127.0.0.1:" in each or f"->{far.at['host']}:{far.at['port']} " in each for each in sockets) and not panics,
            [sockets, panics[:3]])

    # ---- every push the far node sent was answered, and the answer arrived
    waiting = []
    for device in pushed_to:
        session, hello = device.hello(far)
        waiting.append(hello[4:6])
        session.close()
    c.equal("3.4", f"the far node sent its devices {pushes} pushes, each a request across the link that the device answered "
                   f"with one packet. Every answer arrived at the far node: nothing waits there for the two devices it pushed "
                   f"to", waiting, [[[], 0]] * 2)

    # ---- the end
    last, _ = Device("a device that holds its link as the far node stops").hello(far)
    how = bridge.stop()
    c.check("node", f"{bridge.label} stops when it is told to", bridge.stopped(how), how)
    the_end(near, c)
    the_end(far, c, last)


def stock_up(node, hash, posts):
    """Put posts of one channel into a stopped node's store through the store's own `put`, each
    with a stamp worth what the nodes ask. Each is then still to offer to the node's peer."""
    sys.path.insert(0, harness.REPO)
    from rfed import store as stores
    from rfed.settings import Settings
    store, now = stores.Store(os.path.join(node.folder, "rfed.db"), Settings()), time.time()
    with store:
        for post in posts:
            its_stamp, digest = stamp(hash, post, at_least=NEED), post_hash(hash, post)
            store.put(digest[:16], stores.POST, hash, post, its_stamp, stamp_value(hash, post, its_stamp), digest, now)
    store.db.close()


def wait_handed(node, peer, mark, items, bound=NETWORK_BOUND):
    """What the node's rounds with `peer` that worked did, from its line `mark` on, summed: [offers,
    items offered, wanted, handed over], once `items` items were handed over; as it stands when
    `bound` has passed. (A node writes a round's line when the round is over, which is after its
    hand-over arrived.)"""
    ends = time.time() + bound
    while True:
        said = gave_in_all(node, peer, mark)
        if said[3] >= items or time.time() > ends:
            return said
        time.sleep(0.05)


def counted(rig, c, far, near, failure):
    """REPORT.md's point 171: stock Reticulum drops an answer of one packet that is back before it
    has noted the request. Count the answers of one packet that crossed the link, and say whether
    any was lost. It is looked at whatever came of the run: `failure` is what stopped the run, if
    anything did."""
    to_devices = [seconds for address, _, as_resource, seconds in rig.asked if address == far.hash and not as_resource]
    span = f" (the quickest was back after {min(to_devices) * 1000:.1f} ms, the slowest after {max(to_devices) * 1000:.0f} ms)" if to_devices else ""
    offers = {"far": gave_in_all(far, near.hash)[0], "near": gave_in_all(near, far.hash)[0]}
    failed = [line.strip()[-160:] for node, peer in ((far, near), (near, far)) for line in node.round_lines(peer.hash)
              if " failed: " in line and "no path to it is known. The network is asked for one" not in line]
    lost = failure if failure and ("was not answered within 5 s" in failure or " failed after " in failure) else None
    c.check("link", f"answers of one packet that crossed the link, and none of them lost (REPORT.md, point 171): "
                    f"{len(to_devices)} from the far node to a device's request{span}, {offers['near']} from the far node to an offer "
                    f"of the near node's, and {offers['far']} from the near node to an offer of the far node's. No request of a "
                    f"device went unanswered, and no round between the two nodes failed but the near node's first at each of "
                    f"its starts, which finds no path and asks for one",
            not failed and not lost and to_devices and offers["near"] and offers["far"], [failed, lost])


# ==============================================================================
# The run
# ==============================================================================

def scrub(c, rundir, at):
    """Take the run's passphrase out of the configs the rig wrote, now that nothing uses them, and
    see that no file of the run's folder holds it."""
    secret, holds = at["passphrase"].encode(), []
    for folder, _, names in os.walk(rundir):
        for name in names:
            path = os.path.join(folder, name)
            with open(path, "rb") as f:
                text = f.read()
            if secret in text and name in ("config", "bridge.conf"):
                with open(path, "wb") as f:
                    f.write(text.replace(secret, b"(taken out when the run ended)"))
            elif secret in text:
                holds.append(path)
    c.check("link", "the run's passphrase is in no file the run leaves on this computer: it is taken out of the configs the "
                    "rig wrote, and nothing logged it", not holds, holds)
    return "the passphrase is taken out of the run's configs"


def body(args, driver, kept):
    def run_body(log, c, cleanup):
        kept["rundir"] = log.rundir
        if driver:
            at, source, computer = driver.told["far"], driver.told["there"], driver.told["computer"]
            far = FarThere(at, driver)
            driver.serve(far)
        else:
            at, source = {"host": "127.0.0.1", "port": args.base_port + 9, "name": None, "passphrase": None}, "127.0.0.1"
            if args.access:
                at.update(access())
            computer = [sys.version.split()[0], platform.machine(), False]
            harness.check_ports_free([at["port"]])
            far = FarHere(log, at)
        if at.get("passphrase"):
            cleanup(lambda: scrub(c, log.rundir, at))
        cleanup(far.stop)
        far.up()
        rig = Rig(log, args.base_port, far=at)
        far.rig = rig
        try:
            checks(rig, c, cleanup, far, args.bridge, source, computer, kept["times"], args.ask)
        finally:
            with open(os.path.join(log.rundir, "times.json"), "w") as f:
                json.dump(kept["times"], f, indent=2)
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="The other computer's part of the run across two computers; with --near, the whole run on one.")
    p.add_argument("--near", action="store_true", help="start the far node here too, on 127.0.0.1: the same checks on one computer")
    p.add_argument("--bridge", choices=["apple", "google"], default="apple", help="which Rust push bridge is started (default %(default)s)")
    p.add_argument("--access", action="store_true",
                   help="with --near: give the far node's listener, and the three ends that join it, a network name and a "
                        "passphrase. The Rust bridge cannot use them: the run fails where the bridge is to be reached")
    p.add_argument("--ask", action="store_true",
                   help="have both nodes learn the bridge's rfed.push by asking the network, the near node in the second after "
                        "the far node. Stock Reticulum at the near node then answers the far node with itself as the way "
                        "(REPORT.md, point 214): the far node's next wake through the bridge is not proved, and the run shows "
                        "its second try on a way asked afresh (section 6.3)")
    p.add_argument("--base-port", type=int, default=47360,
                   help="the 127.0.0.1 port the rig listens on; the near node's outside interface takes the next one, and with "
                        "--near the far node listens nine above it (default %(default)s)")
    args = p.parse_args()
    if not args.near and sys.stdin.isatty():
        sys.exit("This part is started by tests/across.py, on the far node's computer. By itself it runs with --near.")
    driver, kept = (None if args.near else Driver()), {"times": {}}
    code = harness.run("across", body(args, driver, kept))
    if driver:
        driver.done = True
        with open(os.path.join(kept["rundir"], "result.json")) as f:
            print(ASK + json.dumps({"result": json.load(f), "times": kept["times"], "rundir": kept["rundir"]}), flush=True)
    os._exit(code)
