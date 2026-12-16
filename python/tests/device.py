"""The test rig: scripted devices on stock RNS, and the node under test.

The orchestrator process holds one Reticulum instance, and every scripted
device lives in it: a device is an identity, and each link it opens to the
node is a `Session`. The node under test is the real program, `python -m
rfed`, started as a child process with a Reticulum instance of its own; the
two are joined by one TCP connection on 127.0.0.1. A run may start more than
one node (a home node and a backup node, section 7): each is joined to the
rig, and the rig runs no transport, so no node hears another through it. Nodes
that are to be peers (section 9) are joined to each other besides, by a
connection of their own: `listens` and `joins` of `Node`. No node runs
transport either, so in a chain of three the first and the last never hear
each other.

A `ScriptedNode` is as much of a node as node peer sync sees of one, in the
rig's own Reticulum: it announces a link address, answers `/node/offer` with
whatever the script says, accepts the Resources it is sent, refuses them or
says nothing to them, and calls the node under test as a peer would.
With `old` it stands in for an old-version node, at `rfed.node` (section 11).

A device here does what RFed.md asks of a device, with stock RNS calls only:
it opens a link to the node's `rfed.link`, identifies, sends requests, and
answers the node's pushes on the same link. What it sends as LXMF is made by
stock LXMF (`LXMF.LXMessage`), and a Distro's announce by stock RNS.

An `Outsider` is a third Reticulum instance, in a process of its own
(tests/outsider.py), joined to the node alone. It hears what the node sends
into the network, and it runs a stock LXMF client. A `Peer` is a stock LXMF
propagation node, in a process of its own too (tests/peer.py). A `Bridge` is
a stand-in for a push bridge, in a process of its own (tests/bridge.py).

A `Tap` is a relay of the rig's between two nodes, which counts every byte
that passes between them and reads none of it.

A device is woken through its `Alias` (section 6): the alias hosts the
device's wake address in the rig's Reticulum, where a wake arrives as one
packet, and it opens the wakes that come as pushes through a bridge.

Time is moved by ageing: with the node stopped, `Node.age` moves every time in
its store into the past. So the lifetimes of RFed.md section 10 are checked on
the real program, across real restarts, with no test switch in the node.
"""

import base64
import hashlib
import hmac
import json
import os
import re
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time

import LXMF
import RNS
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from RNS.vendor import umsgpack

import harness
from harness import NETWORK_BOUND, START_BOUND, TestFailure

QUIET = 0.5     # how long a check waits to see that nothing arrives
# How far away a scripted device or node is: it takes in what the node sends it this much later
# than Reticulum hands it over. Stock RNS drops an answer that is back before the sender has
# noted its request (Link.request sends first; tests/stock.py shows it), which only something
# with no distance at all can bring about. Nothing real is that near.
DISTANCE = 0.05


def said(text):
    """What a wait on a program's lines looks for: a line that holds `text`, or one that `text`
    says yes to when it is a test of a line, as `took_path` gives."""
    return text if callable(text) else (lambda line: text in line)


def took_path(address):
    """Reticulum's own line when it takes in a path to `address`, at its log level 7. Reticulum 1.5
    writes "Destination <address> is now N hops away via ..."; Reticulum 1.6 writes what the
    announce's stamp is worth after the address, as in "Destination <address> (v:25) is now". So a
    line is taken when it names the address so and says "is now" after it."""
    head = f"Destination {RNS.prettyhexrep(address)}"

    def took(line):
        at = line.find(head)
        return at >= 0 and " is now " in line[at + len(head):]
    return took


class Rig:
    """The orchestrator's own Reticulum instance, and what it hears announced."""

    def __init__(self, log, port, node_loglevel=5, far=None):
        """`far` is given in the run across two computers alone (tests/across.py): the far node's
        listener, which the rig's Reticulum, every node the rig starts and a Rust bridge then join too."""
        self.log = log
        self.port = port
        self.node_loglevel = node_loglevel
        self.far = far
        self.answers = []                   # (path, answer): every answer a device was given
        # Every request that was answered: (the address asked, path, whether the answer came as a Resource, seconds until it was there)
        self.asked = []
        harness.check_ports_free([port, port + 1, port + 2])
        configdir = os.path.join(log.rundir, "devices", "rns")
        # Its own log shows warnings and errors only; they go to this program's output.
        harness.write_rns_config(configdir, servers=[("devices", port)], loglevel=2, far=far)
        RNS.Reticulum(configdir=configdir)
        # Reticulum took SIGINT and SIGTERM for itself. Take them back, so
        # that a run that is stopped still stops its node.
        for number in (signal.SIGINT, signal.SIGTERM):
            signal.signal(number, self._interrupted)
        self.heard = []                     # [time, destination hash, identity, app_data] of every announce of an rfed.link
        self.heard_else = []                # the same, of every other address (a node's lxmf.propagation)
        self.heard_more = threading.Condition()
        RNS.Transport.register_announce_handler(self)
        self.pacing = threading.Lock()
        self.announced = 0.0                # when the rig last announced an address of its own

    @staticmethod
    def _interrupted(number, frame):
        raise KeyboardInterrupt()

    aspect_filter = None                    # every announce, whatever its address

    def received_announce(self, destination_hash, announced_identity, app_data):
        link_address = destination_hash == RNS.Destination.hash(announced_identity, "rfed", "link")
        with self.heard_more:
            (self.heard if link_address else self.heard_else).append([time.time(), destination_hash, announced_identity, app_data])
            self.heard_more.notify_all()

    def wait_other(self, address, count, bound, what):
        """The announces heard of another address than an rfed.link, once there are `count` of them."""
        def of_it():
            return [entry for entry in self.heard_else if entry[1] == address]
        with self.heard_more:
            if not self.heard_more.wait_for(lambda: len(of_it()) >= count, bound):
                raise TestFailure(f"{what} was not heard within {bound:.1f} s")
            return of_it()

    def wait_announce(self, after, bound, what="an announce", of=None):
        """The first announce heard beyond the first `after` ones; with `of`, the first of that address."""
        def found():
            return [entry for entry in self.heard[after:] if of is None or entry[1] == of]
        with self.heard_more:
            if not self.heard_more.wait_for(found, bound):
                raise TestFailure(f"{what} was not heard within {bound:.1f} s")
            return found()[0]

    def silent(self, after, within):
        """True when no announce beyond the first `after` is heard within `within` seconds."""
        with self.heard_more:
            return not self.heard_more.wait_for(lambda: len(self.heard) > after, within)

    def pace(self):
        """Let enough time pass since the rig's last announce of an address of its own.

        Reticulum counts the announces that arrive on an interface. On one
        that is less than two hours old, more than 3 a second make it hold
        back every announce of an address it does not know, for half a minute
        or more. The scripted devices all announce through the one interface
        the node has to the rig, so their announces are kept apart. Call it
        too before something that makes the rig's Reticulum announce by itself
        (it answers a path request for an address it hosts).
        """
        with self.pacing:
            time.sleep(max(0.0, self.announced + 0.75 - time.time()))
            self.announced = time.time()

    def announce(self, destination):
        """Announce an address the rig hosts (a device's wake address)."""
        self.pace()
        destination.announce()

    def finds(self, address, what):
        """Let the rig's own Reticulum learn the way to an address: it asks the network for the path,
        and waits for the answer. (Reticulum takes in the announce of an address it has asked for,
        whatever else arrives on the interface at that moment.)"""
        if not RNS.Transport.has_path(address):
            RNS.Transport.request_path(address)
        ends = time.time() + NETWORK_BOUND
        while not RNS.Transport.has_path(address) and time.time() < ends:
            time.sleep(0.05)
        if not RNS.Transport.has_path(address):
            raise TestFailure(f"no path to {what} was learnt within 5 s")
        return RNS.Identity.recall(address)


class Node:
    """The node under test: the real program, in a folder of its own."""

    def __init__(self, rig, name, settings=None, outside=False, loglevel=None, listens=None, joins=(), shared=False,
                 options=()):
        """`listens` is a number, 0 or more: the node then listens for other nodes, each of which
        joins it by naming it in its own `joins`. Start a node before the ones that join it.
        With `shared` the node has no Reticulum of its own: a stock instance in a process of the
        rig holds the interfaces (tests/shared.py), and the node joins it as a program does.
        `options` go to the program after its folders (`--no-stamp-announces`)."""
        self.rig = rig
        self.name = name
        self.options = list(options)
        # With `shared`: the instance's name and its two ports, and the instance once it runs.
        self.shared = (f"rfed-check-{rig.port}", rig.port + 3, rig.port + 4) if shared else None
        self.instance = None
        if shared:
            harness.check_ports_free(self.shared[1:])
        self.outside = rig.port + 1 if outside else None    # where an Outsider joins the node
        self.listens = rig.port + 3 + listens if listens is not None else None      # where other nodes join it
        if self.listens:
            harness.check_ports_free([self.listens])
        self.folder = os.path.join(rig.log.rundir, name)
        self.rnsconfig = os.path.join(self.folder, "rns")
        self.proc = None
        self.ended = None                   # when the program was last seen to have ended
        self.hash = None
        self.starts = 0
        self.lines = []                     # everything the program has written, over all its starts
        self.times = []                     # when each of those lines was read
        self.wrote = threading.Condition()
        os.makedirs(self.folder)
        harness.write_rns_config(self.rnsconfig,
                                 servers=([("outside", self.outside)] if outside else [])
                                 + ([("nodes", self.listens)] if self.listens else []),
                                 clients=[("to_devices", rig.port)] + [(f"to_{node.name}", node.listens) for node in joins],
                                 loglevel=loglevel or rig.node_loglevel, far=rig.far, shared=self.shared)
        if settings is not None:            # with none, the node has no settings file and runs on its defaults
            self.write_settings(settings)

    def make_identity(self):
        """Give the node its identity before its first start, as an operator can who copies one in:
        the node's address is then known before the node runs, so that another node's settings can
        list it. (Left alone, the node makes its identity at its first start.)"""
        identity = RNS.Identity()
        identity.to_file(os.path.join(self.folder, "identity"))
        self.hash = RNS.Destination.hash(identity, "rfed", "link")
        self.old = RNS.Destination.hash(identity, "rfed", "node")
        return self

    def write_settings(self, settings):
        """Write the node's settings file. The program reads it at its start."""
        with open(os.path.join(self.folder, "config"), "w", encoding="utf-8") as f:
            f.write(settings)

    # Times of the program that a run shortens, in seconds, by their names: {"rfed.peers.HOUR": 15.0}.
    # No check can wait a real hour for one to be over. The rig sets these numbers in the program's
    # memory as it starts it, and changes nothing else: the files of the program are the same.
    shortened = {}
    # Where the program is run from: this checkout. tests/measure.py sets another folder here to
    # measure an earlier state of the program beside this one.
    source = harness.REPO

    def command(self):
        arguments = ["--config", self.folder, "--rnsconfig", self.rnsconfig] + self.options
        if not self.shortened:
            return [sys.executable, "-u", "-m", "rfed"] + arguments
        short = "".join(f"{name} = {seconds}; " for name, seconds in self.shortened.items())
        return [sys.executable, "-u", "-c", f"import rfed.__main__; {short}rfed.__main__.main()"] + arguments

    def start(self, announces=True):
        """Start the program and wait until it says it is up and, with `announces`, until its
        announce is heard. Returns how many announces had been heard before."""
        if self.proc is not None:
            # Reticulum takes an announce as new only when its time, which it keeps in whole
            # seconds, is later than that of the last one it took in. A node that is started again
            # within the second of its last announce is therefore heard at its next announce only.
            # The checks wait for the announce at the start, so they let that second pass.
            time.sleep(max(0.0, int(self.ended or time.time()) + 1 - time.time()))
        before = len(self.rig.heard)
        mark = len(self.lines)
        self.starts += 1
        if self.shared and self.instance is None:
            # The shared instance first: the node's Reticulum joins the one it finds running.
            self.instance = harness.Child(self.rig.log, [sys.executable, "-u", os.path.join(harness.HERE, "shared.py"),
                                                         "--name", f"{self.name}-instance", "--config", self.rnsconfig],
                                          f"{self.name}-instance")
            self.instance.wait_event("ready", START_BOUND)
        self.proc = subprocess.Popen(self.command(), cwd=self.source, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     text=True, encoding="utf-8")
        self.ended = None
        self.reader = threading.Thread(target=self._read, args=(self.proc, os.path.join(self.folder, f"output-{self.starts}.log")),
                                       daemon=True)
        self.reader.start()
        # The node names its own address as it comes up: "RFed node <address> is up".
        up = self.wait_log("is up", START_BOUND, mark)
        self.up_at = time.time()
        self.hash = bytes.fromhex(up.split("RFed node <")[1].split(">")[0])
        if announces:
            heard = self.rig.wait_announce(before, NETWORK_BOUND, f"{self.name}'s announce at its start", of=self.hash)
            self.old = RNS.Destination.hash(heard[2], "rfed", "node")       # its old address, `rfed.node` (section 11)
        return before

    def _gather(self, mark, wanted):
        """A look at the program's lines from line `mark` on, for a wait: each call looks at the lines
        written since the call before, once, and gives every line so far that `wanted` says yes to.
        (A wait that read all of them again at every new line held the reader up while a node wrote
        thousands of lines, and the node, which then waits for its own output to be read, with it.)
        Called with `self.wrote` held."""
        found, seen = [], [mark]

        def look():
            new = self.lines[seen[0]:]
            seen[0] += len(new)
            found.extend(line for line in new if wanted(line))
            return found
        return look

    @staticmethod
    def _of_round(peer, old):
        about = f"A round with {'old-version node' if old else 'peer'} {RNS.prettyhexrep(peer)} "
        return lambda line: about + "worked: " in line or about + "failed: " in line

    def round_lines(self, peer, mark=0, old=False):
        """The lines the node has written, from line `mark` on, about the rounds with one peer that are over."""
        with self.wrote:
            return list(self._gather(mark, self._of_round(peer, old))())

    def wait_rounds(self, peer, count, mark=0, bound=NETWORK_BOUND, old=False):
        """The same, once there are `count` of them. `bound` is given by the wait the standard sets
        between two rounds (section 9.1), which the check names."""
        look = self._gather(mark, self._of_round(peer, old))
        with self.wrote:
            self.wrote.wait_for(lambda: len(look()) >= count, bound)
            lines = list(look())
        if len(lines) < count:
            raise TestFailure(f"{self.name}: {len(lines)} round(s) with {RNS.prettyhexrep(peer)} were over within {bound:.1f} s, "
                              f"{count} were expected: {[line.strip()[-120:] for line in lines]}")
        return lines

    def _read(self, proc, path):
        with open(path, "w", encoding="utf-8") as out:
            for line in proc.stdout:
                out.write(line)
                out.flush()
                with self.wrote:
                    self.lines.append(line)
                    self.times.append(time.time())
                    self.wrote.notify_all()
        proc.wait()
        with self.wrote:
            self.wrote.notify_all()

    def wait_log(self, text, bound, mark=0):
        """The first line the program writes, from line `mark` on, that holds `text` (see `said`)."""
        return self.wait_line(said(text), bound, mark, f"\"{text}\"" if type(text) is str else "the line that was waited for")

    def wait_line(self, wanted, bound, mark=0, what="the line that was waited for"):
        """The first line the program writes, from line `mark` on, that `wanted` says yes to."""
        look = self._gather(mark, wanted)
        with self.wrote:
            self.wrote.wait_for(lambda: look() or self.proc.poll() is not None, bound)
            found = list(look())
        if not found:
            ended = f"it exited with {self.proc.returncode}" if self.proc.poll() is not None else "it is still running"
            raise TestFailure(f"{self.name} did not write {what} within {bound:.1f} s ({ended}); see {self.folder}")
        return found[0]

    def log_lines(self, text, mark=0):
        wanted = said(text)
        with self.wrote:
            return [line for line in self.lines[mark:] if wanted(line)]

    def when(self, text, mark=0):
        """When the program wrote each line that holds `text`, from line `mark` on."""
        with self.wrote:
            return [at for line, at in zip(self.lines[mark:], self.times[mark:]) if text in line]

    def wait_lines(self, text, count, mark=0, bound=NETWORK_BOUND):
        """The lines the program has written, from line `mark` on, that hold `text`, once there are
        `count` of them; fewer when `bound` has passed first."""
        look = self._gather(mark, lambda line: text in line)
        with self.wrote:
            self.wrote.wait_for(lambda: len(look()) >= count, bound)
            return list(look())

    def learns_path(self, address, mark=0, bound=NETWORK_BOUND):
        """Wait until the node's Reticulum has taken in a path to `address`, from its line `mark` on.
        Reticulum says so in its own log, at its log level 7 (`loglevel` of this node)."""
        return self.wait_log(took_path(address), bound, mark)

    def stop(self):
        """Tell the program to stop (SIGTERM). Returns how it went, in words."""
        if self.proc is None:
            return f"{self.name} was never started"
        if self.proc.poll() is not None:
            self.ended = self.ended or time.time()
            return f"{self.name} had exited ({self.proc.returncode})"
        how = harness.stop_process(self.proc)
        self.ended = time.time()
        self.reader.join(NETWORK_BOUND)     # so that `lines` holds everything the program wrote, to its last line
        return f"{self.name} {how} ({self.proc.returncode})"

    def stop_instance(self):
        """Stop the shared instance the node was a program on."""
        return f"{self.name}-instance {self.instance.stop() if self.instance else 'was never started'}"

    def kill(self):
        """End the program at once (SIGKILL), as a crash or a power cut would."""
        self.proc.kill()
        self.proc.wait()
        self.ended = time.time()
        self.reader.join(NETWORK_BOUND)

    # ---- the node's store, looked at only while the node is stopped ----------

    def _db(self):
        if self.proc is not None and self.proc.poll() is None:
            raise TestFailure("the node's store is looked at only while the node is stopped")
        return sqlite3.connect(os.path.join(self.folder, "rfed.db"))

    def age(self, seconds, only=None):
        """Make everything the node keeps `seconds` older; with `only`, what one table keeps."""
        db = self._db()
        with db:
            for table, sql in (("devices", "UPDATE devices SET hello = hello - ?"),
                               ("items", "UPDATE items SET arrived = arrived - ?"),
                               ("remembered", "UPDATE remembered SET arrived = arrived - ?"),
                               ("queue", "UPDATE queue SET arrived = arrived - ?"),
                               ("peers", "UPDATE peers SET heard = heard - ?1, due = due - ?1")):
                if only in (None, table):
                    db.execute(sql, (seconds,))
        db.close()

    def rows(self, sql, args=()):
        db = self._db()
        rows = db.execute(sql, args).fetchall()
        db.close()
        return rows

    def lxmf_keeps(self, transient_id):
        """Whether LXMF's own store holds the message: LXMF names each file after the message's id."""
        self._db().close()
        return any(name.startswith(transient_id.hex()) for name in os.listdir(os.path.join(self.folder, "lxmf", "messagestore")))

    def lxmf_peers(self):
        """The counts LXMF keeps of its peers, as it saved them when the stopped program ended, by each
        peer's lxmf.propagation address: of the messages it offered the peer (`offered`), handed it
        (`outgoing`) and took from it (`incoming`), with the ids of those the peer has
        (`handled_ids`) and of those still to offer it (`unhandled_ids`). The same counts that
        tests/peer.py reads in a running stock LXMF node."""
        # UNDOCUMENTED: LXMF's file `peers`, and what LXMPeer.to_bytes writes in it, are LXMF's own and
        # not documented. They are read here, never written.
        with open(os.path.join(self.folder, "lxmf", "peers"), "rb") as f:
            saved = umsgpack.unpackb(f.read())
        peers = {}
        for packed in saved:
            peer = umsgpack.unpackb(packed)
            peers[peer["destination_hash"]] = peer
        return peers


class Device:
    """A scripted device: one identity. Its Device Address is the `lxmf.delivery` address of that identity."""

    def __init__(self, name, identity=None):
        self.name = name
        self.identity = identity or RNS.Identity()
        self.address = RNS.Destination.hash(self.identity, "lxmf", "delivery")
        self.alias = None       # its `Alias`, once it has one (section 6.2)

    def link(self, node, identify=True):
        return Session(self, node, identify)

    def hello(self, node, active=True, since=None):
        """A new link, identified, with a hello: an active one, or with `active` False a silent one
        (section 7.1). Returns (session, the hello's answer)."""
        session = Session(self, node, True)
        return session, session.ask("/hello", [active, since])

    def message_to(self, identity, content, title=""):
        """One LXMF message from this device to the `lxmf.delivery` address of `identity`, addressed and
        encrypted as LXMF would upload it, made by stock LXMF. Without a propagation stamp."""
        to = RNS.Destination(identity, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
        sender = RNS.Destination(self.identity, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
        message = LXMF.LXMessage(to, sender, content, title, desired_method=LXMF.LXMessage.PROPAGATED)
        message.pack()
        return umsgpack.unpackb(message.propagation_packed)[1][0]      # LXMF's upload value is [timebase, [message]]

    def read(self, message):
        """The content of an LXMF message for this device's own address, read with its identity."""
        plain = self.identity.decrypt(message[16:])
        if plain is None:
            raise TestFailure(f"{self.name}: a message for its address could not be decrypted with its identity")
        return LXMF.LXMessage.unpack_from_bytes(message[:16] + plain).content.decode("utf-8")


class Alias:
    """A device's alias: the one identity it makes for wakes alone, and keeps (section 6.2).
    The device's wake address is `rfed.notify` under the alias."""

    def __init__(self, rig, name):
        self.rig = rig
        self.name = name
        self.identity = RNS.Identity()
        self.key = self.identity.get_public_key()
        self.address = RNS.Destination.hash(self.identity, "rfed", "notify")
        self.hosted = None          # the wake address as the device hosts it (section 6.5), once it does
        self.packets = []           # (data, size of the whole packet) of every packet that arrived at the wake address
        self.arrived = []           # when each of them arrived
        self.skip = 0               # for the checks: how many of the next packets it leaves unproved; -1 for all
        self.woken = threading.Condition()

    def host(self, announce=True, ratchets=False):
        """Host the wake address in the rig's Reticulum, so that a wake reaches the device as one
        packet (section 6.5), and with `announce` announce it. With `ratchets` the address takes
        only packets encrypted to its ratchet, never ones encrypted to the alias's own key."""
        self.hosted = RNS.Destination(self.identity, RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "notify")
        if ratchets:
            self.hosted.enable_ratchets(os.path.join(self.rig.log.rundir, "devices", f"{self.identity.hexhash}.ratchets"))
            self.hosted.enforce_ratchets()
        self.hosted.set_packet_callback(self._arrived)
        # Section 6.5: the device sets its wake address to prove all. Reticulum then proves every
        # packet that reaches the address, and the node that sent a wake learns that it arrived.
        self.hosted.set_proof_strategy(RNS.Destination.PROVE_ALL)
        self.hosted.set_proof_requested_callback(self._proof_asked)
        if announce:
            self.rig.announce(self.hosted)
        return self

    def _arrived(self, data, packet):
        # Reticulum has decrypted the packet for the wake address: `data` is what the node packed.
        with self.woken:
            self.packets.append((data, len(packet.raw)))
            self.arrived.append(time.time())
            self.woken.notify_all()

    def proves(self, skip):
        """For the checks of a wake's proof (section 6.3), as no device does: leave the next `skip`
        packets that reach the wake address unproved, with -1 all of them; with 0 prove all again."""
        self.skip = skip
        self.hosted.set_proof_strategy(RNS.Destination.PROVE_APP if skip else RNS.Destination.PROVE_ALL)

    def _proof_asked(self, packet):
        # Reticulum asks whether to prove a packet, once the address has been told to leave some unproved.
        if self.skip == 0:
            return True
        self.skip -= 1 if self.skip > 0 else 0
        return False

    def gone(self):
        """The device has gone: the rig's Reticulum hosts its wake address no longer. A packet for it
        ends at the rig, and nobody answers a path request for it. A node that had the path keeps it."""
        RNS.Transport.deregister_destination(self.hosted)
        self.hosted = None

    def wait_wakes(self, count, bound=NETWORK_BOUND):
        """The wakes that arrived straight at the wake address, each as [node, message, channel],
        once there are `count` of them."""
        with self.woken:
            if not self.woken.wait_for(lambda: len(self.packets) >= count, bound):
                raise TestFailure(f"{self.name}: {len(self.packets)} wakes arrived at its wake address, {count} were expected")
            return [umsgpack.unpackb(data) for data, _ in self.packets]

    def quiet(self, count, within=QUIET):
        """True when no wake beyond the first `count` arrives at the wake address within `within` seconds."""
        with self.woken:
            return not self.woken.wait_for(lambda: len(self.packets) > count, within)

    def open(self, push):
        """Open a wake that came as a push through a bridge, with the alias alone: [node, message, channel]."""
        plain = self.identity.decrypt(base64.b64decode(push["payload"]["rfed"]["wake"]))
        if plain is None:
            raise TestFailure(f"{self.name}: a pushed wake could not be decrypted with the alias")
        return umsgpack.unpackb(plain)


class Distro:
    """A Distro, as the user's devices hold it: one LXMF identity they share (section 5).
    Its Distro Address is the `lxmf.delivery` address of that identity."""

    def __init__(self, rig, name, ratchets=True):
        self.name = name
        self.identity = RNS.Identity()
        self.key = self.identity.get_public_key()
        # What a device makes the Distro's announces with, and reads its messages with. Nothing
        # announces it here: an announce is only made (`announce`), and the node sends it on.
        self.destination = RNS.Destination(self.identity, RNS.Destination.IN, RNS.Destination.SINGLE, "lxmf", "delivery")
        if ratchets:        # as an LXMF address has them
            self.destination.enable_ratchets(os.path.join(rig.log.rundir, "devices", f"{self.identity.hexhash}.ratchets"))
        self.address = self.destination.hash
        self.announced = 0      # the second, in whole seconds, in which its last announce was made

    def signature(self, device):
        """The Distro identity's signature over a device's own 64-byte public key (section 5.1)."""
        return self.identity.sign(device.identity.get_public_key())

    def registration(self, device):
        """The data of /distro/register for a device."""
        return [self.key, self.signature(device)]

    def announce(self, app_data=None):
        """A new announce of the Distro Address, made and signed by stock RNS, as the data of
        /distro/announce: [announce, whether it holds a ratchet] (section 5.2)."""
        # An announce carries the time it was made, in whole seconds, and Reticulum takes one in as new
        # only when that time is later than the last one's. So no two are made within one second here.
        while int(time.time()) <= self.announced:
            time.sleep(0.05)
        self.announced = int(time.time())
        packet = self.destination.announce(app_data=app_data, send=False)
        return [packet.data, packet.context_flag == RNS.Packet.FLAG_SET]

    def read(self, message):
        """Read a message for the Distro as one of its devices would: (title, content, whether a ratchet opened it)."""
        plain = self.destination.decrypt(message[16:])
        if plain is None:
            raise TestFailure(f"a message for {self.name} could not be decrypted with the Distro's identity")
        read = LXMF.LXMessage.unpack_from_bytes(message[:16] + plain)
        return read.title.decode("utf-8"), read.content.decode("utf-8"), self.destination.latest_ratchet_id is not None


class Pending:
    """A request that was sent, and its answer."""

    def __init__(self, session, path, on_resource=None):
        self.session, self.path, self.on_resource = session, path, on_resource
        self.sent = time.time()
        self.done = threading.Event()
        self.answer = None
        self.failed = False
        self.seconds = None
        self.as_resource = False        # whether the answer arrived as a Reticulum Resource

    def _progress(self, receipt):
        # Reticulum reports progress before an answer is ready only when the answer
        # arrives as a Resource, and first when the Resource is advertised. (It
        # reports once more when any answer is ready; that report says nothing.)
        if receipt.get_status() == RNS.RequestReceipt.READY:
            return
        first, self.as_resource = not self.as_resource, True
        if first and self.on_resource:
            self.on_resource()

    def _answered(self, receipt):
        self.answer, self.seconds = receipt.get_response(), time.time() - self.sent
        self.done.set()

    def _failed(self, receipt):
        self.failed, self.seconds = True, time.time() - self.sent
        self.done.set()

    def wait(self, bulk=False):
        """The answer. A request must be answered within 5 s; one that moves a lot of data
        (`bulk`) must keep moving, with no silence of 5 s."""
        name = self.session.device.name
        if bulk:
            while not self.done.wait(1.0):
                if self.session.link.no_data_for() > NETWORK_BOUND:
                    raise TestFailure(f"{name}: {self.path} stood still for more than 5 s")
        elif not self.done.wait(NETWORK_BOUND):
            raise TestFailure(f"{name}: {self.path} was not answered within 5 s")
        if self.failed:
            raise TestFailure(f"{name}: {self.path} failed after {self.seconds:.1f} s")
        self.session.slowest = max(self.session.slowest, self.seconds)
        self.session.rig.asked.append((self.session.to, self.path, self.as_resource, self.seconds))
        if self.session.of_device:
            self.session.rig.answers.append((self.path, self.answer))
        return self.answer


class Session:
    """One link from a device to the node's `rfed.link` (section 3.1). With `old`, one from a
    caller to the node's old address, `rfed.node` (section 11)."""

    def __init__(self, device, node, identify=True, old=False):
        self.device = device
        self.of_device = type(device) is Device     # what a node answers another node has other forms (section 9.2)
        self.rig = node.rig
        self.to = node.hash             # the address this link was opened to
        self.pushes = []                # [path, data] of every push the node sent on this link, in the order they arrived
        self.arrived = 0                # how many pushes Reticulum has handed over
        self.leaving = 0.0              # until when the answer to a push may still be on its way out
        self.pushed = threading.Condition()
        self.answer = [True]            # what the device answers a push; None: it stays silent
        self.hold = None                # an Event: while it is not set, the device leaves each push unanswered
        self.slowest = 0.0              # the longest any request on this link waited for its answer
        self.up = threading.Event()
        self.closed = threading.Event()
        destination = RNS.Destination(RNS.Identity.recall(node.hash), RNS.Destination.OUT, RNS.Destination.SINGLE,
                                      "rfed", "node" if old else "link")
        # The node's two pushes are requests on the device's link (section 3.3).
        for path in ("/channel/delivery", "/lxmf/delivery"):
            destination.register_request_handler(path, self._pushed, allow=RNS.Destination.ALLOW_ALL)
        self.link = RNS.Link(destination, established_callback=lambda link: self.up.set(),
                             closed_callback=lambda link: self.closed.set())
        if not self.up.wait(NETWORK_BOUND):
            raise TestFailure(f"{device.name}: the link to the node did not come up within 5 s")
        if identify:
            self.link.identify(device.identity)

    def _pushed(self, path, data, request_id, link_id, remote_identity, requested_at):
        with self.pushed:
            turn, self.arrived = self.arrived, self.arrived + 1
        time.sleep(DISTANCE)
        hold = self.hold
        with self.pushed:
            self.pushed.wait_for(lambda: len(self.pushes) == turn, NETWORK_BOUND)       # each in its turn
            self.pushes.append([path, data])
            if hold is None:
                self.leaving = time.time() + DISTANCE
            self.pushed.notify_all()
        # Stock RNS hands each request to a thread of its own, so a push that is held back holds
        # back nothing else on the link. The answer is the one set when the hold ends.
        if hold is not None:
            hold.wait(NETWORK_BOUND)
            self.leaving = time.time() + DISTANCE
        return self.answer

    def send(self, path, data=None, on_resource=None):
        pending = Pending(self, path, on_resource)
        if self.link.request(path, data, response_callback=pending._answered, failed_callback=pending._failed,
                             progress_callback=pending._progress) is False:
            raise TestFailure(f"{self.device.name}: {path} could not be sent")
        return pending

    def ask(self, path, data=None, bulk=False):
        return self.send(path, data).wait(bulk)

    def hand(self, data, bulk=False, bound=NETWORK_BOUND):
        """Send `data` as one Reticulum Resource on this link, with no request, as a node hands
        items to a peer (section 9.2). Returns what Reticulum tells the sender of it: "complete",
        "rejected" (the other end did not accept it) or "failed". The sender must be told within
        `bound` seconds; a Resource that moves a lot of data (`bulk`) must keep moving instead."""
        done, told = threading.Event(), []

        def concluded(resource):
            # The statuses other than COMPLETE: RNS does not document them.
            told.append("complete" if resource.status == RNS.Resource.COMPLETE
                        else "rejected" if resource.status == RNS.Resource.REJECTED else "failed")
            done.set()
        sent = time.time()
        RNS.Resource(data, self.link, callback=concluded)
        if bulk:
            while not done.wait(1.0):
                if self.link.no_data_for() > NETWORK_BOUND:
                    raise TestFailure(f"{self.device.name}: a Resource of {len(data)} bytes stood still for more than 5 s")
        elif not done.wait(bound):
            raise TestFailure(f"{self.device.name}: the sender of a Resource of {len(data)} bytes was told nothing within {bound:g} s")
        self.handing = time.time() - sent       # how long it took until the sender was told
        return told[0]

    def pull(self, channel=None, bulk=False):
        """One page of a channel's posts, or with no channel of the Distro messages (section 5.4):
        (the answer, whether it arrived as a Resource)."""
        pending = self.send("/channel/pull", channel) if channel is not None else self.send("/distro/pull", None)
        return pending.wait(bulk), pending.as_resource

    def drain(self, channel=None, bulk=False):
        """Pull until `more` is false. Returns the pages as [items, more, arrived as a Resource]."""
        pages = []
        while not pages or pages[-1][1]:
            answer, as_resource = self.pull(channel, bulk)
            if not (type(answer) is list and len(answer) == 3 and answer[0] is True):
                raise TestFailure(f"{self.device.name}: the pull was answered {harness.brief(answer)}")
            pages.append([answer[1], answer[2], as_resource])
            if len(pages) > 500:
                raise TestFailure(f"{self.device.name}: the pull still says `more` after 500 pages")
        return pages

    def wait_pushes(self, count, bulk=False, bound=NETWORK_BOUND):
        """The pushes received on this link, once there are `count` of them. They must be there
        within 5 s; a push that moves a lot of data (`bulk`) must keep moving instead. Another `bound`
        is given only where the wait is for LXMF's own schedule, not for the network."""
        with self.pushed:
            while not self.pushed.wait_for(lambda: len(self.pushes) >= count, 1.0 if bulk else bound):
                if not bulk or self.link.no_data_for() > NETWORK_BOUND:
                    raise TestFailure(f"{self.device.name}: {len(self.pushes)} pushes arrived, {count} were expected")
            return list(self.pushes)

    def quiet(self, count, within=QUIET):
        """True when no push beyond the first `count` arrives within `within` seconds. (A push that
        Reticulum has handed over by then is seen: the device takes it in `DISTANCE` later.)"""
        with self.pushed:
            return not self.pushed.wait_for(lambda: len(self.pushes) > count, within + 2 * DISTANCE)

    def wait_closed(self, bound=NETWORK_BOUND):
        return self.closed.wait(bound)

    def close(self):
        """Close the link. A device answers a push it has taken in before it closes its link: the
        answer Reticulum is about to send for it leaves first."""
        time.sleep(max(0.0, self.leaving - time.time()))
        self.link.teardown()


# ---- what a device makes (section 4) -----------------------------------------

def channel(name):
    """A channel hash. A node knows a channel as 16 bytes and nothing more."""
    return RNS.Identity.full_hash(name.encode("utf-8"))[:16]


def workblock(hash, rounds):
    """An LXMF workblock, written from its definition (RFed.md section 4.2) and not made with LXMF's
    stamper, which the node calls, so the checks hold the node's weighing to the definition:
    `rounds` blocks of 256 bytes of HKDF-SHA256 (RFC 5869), block n made from `hash` with the
    salt SHA-256(hash | msgpack(n)). LXMF 1.1 and today's apps make it so."""
    blocks = b""
    for n in range(rounds):
        salt = hashlib.sha256(hash + umsgpack.packb(n)).digest()
        key, block = hmac.new(salt, hash, hashlib.sha256).digest(), b""
        for i in range(1, 9):
            block = hmac.new(key, block + bytes([i]), hashlib.sha256).digest()
            blocks += block
    return blocks


def zeros(workblock, stamp):
    """What a stamp is worth against a workblock: the leading zero bits of SHA-256(workblock | stamp)."""
    return 256 - int.from_bytes(hashlib.sha256(workblock + stamp).digest(), "big").bit_length()


def stamp_value(channel, post, stamp):
    """What a stamp is worth for a post (section 4.2), worked out as a device would."""
    return zeros(workblock(RNS.Identity.full_hash(channel + post), 16), stamp)


def stamp(channel, post, exactly=None, at_least=None):
    """An LXMF stamp for a post, worth `exactly` so much, or `at_least` so much.

        material  = channel (16 bytes) followed by post
        workblock = 16 rounds over SHA-256(material)
    """
    block = workblock(RNS.Identity.full_hash(channel + post), 16)
    while True:
        candidate = os.urandom(32)
        worth = zeros(block, candidate)
        if worth == exactly or (at_least is not None and worth >= at_least):
            return candidate


def unpack(app_data):
    return umsgpack.unpackb(app_data)


def post_hash(channel, post):
    """The hash a wake names a post by (section 6.3): SHA-256(channel | post), worked out as a device would."""
    return RNS.Identity.full_hash(channel + post)


def post_id(channel, post):
    """The id a node knows a post by (section 9.3): the first 16 bytes of SHA-256(channel | post)."""
    return RNS.Identity.full_hash(channel + post)[:16]


def message_id(message, marked=False):
    """The id a node knows a Distro message by (section 9.3): the first 16 bytes of SHA-256(item),
    where the item of a Distro Sync message is the mark and the message together."""
    return RNS.Identity.full_hash((MARK if marked else b"") + message)[:16]


def wake_id(wake_address, message):
    """The `id` a wake carries through a bridge (section 6.3): the first 16 bytes of SHA-256(wake address | message)."""
    return RNS.Identity.full_hash(wake_address + message)[:16]


# ---- what a device makes (sections 5 and 8) ----------------------------------

MARK = b"rfed.distro.sync"      # the 16 ASCII bytes in front of a Distro Sync message (section 5.5)


def pn_stamp(data, exactly=None, at_least=None):
    """An LXMF propagation stamp for `data` in the form today's apps make, worth `exactly` so much, or
    `at_least` so much. `data` is a message without its stamp, or for Distro Sync the mark and the
    message together.

        workblock = 1000 rounds over SHA-256(data), LXMF 1.1's form

    The stamp is worth the more of its two forms, as the node weighs it (pn_stamp_value), and the
    1000-round form is the one worth that: LXMF 1.1.1 weighs that form alone, and refuses a peer's
    message whose stamp only the newer form makes worth enough."""
    hash = RNS.Identity.full_hash(data)
    block = workblock(hash, 1000)
    while True:
        candidate = os.urandom(32)
        worth = zeros(block, candidate)
        if worth >= zeros(hash, candidate) and (worth == exactly or (at_least is not None and worth >= at_least)):
            return candidate


def pn_stamp_value(data, stamp):
    """What a propagation stamp is worth for `data`: the more of its two forms, LXMF 1.1's workblock
    of 1000 rounds and LXMF 1.3's, which is the hash itself (section 5.5)."""
    hash = RNS.Identity.full_hash(data)
    return max(zeros(workblock(hash, 1000), stamp), zeros(hash, stamp))


def lxmf_app_data(name):
    """What an LXMF address says in its announce: its display name, and the stamp cost it asks (none here)."""
    return umsgpack.packb([name.encode("utf-8"), None])


def upload(message, stamp):
    """LXMF's upload value with one message: [float timebase, [message and its stamp]] (section 8)."""
    return [time.time(), [message + stamp]]


def upload_at_lxmf(address, whole):
    """Upload one message with its stamp (`whole`) at a node's lxmf.propagation address, as LXMF's client does it
    for a message that does not fit one packet: a link, and LXMF's upload value as a Resource. Stock RNS calls only.
    True when Reticulum reports the Resource received and proven."""
    up, done = threading.Event(), threading.Event()
    link = RNS.Link(RNS.Destination(RNS.Identity.recall(address), RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "propagation"),
                    established_callback=lambda link: up.set())
    if not up.wait(NETWORK_BOUND):
        raise TestFailure("a link to the node's lxmf.propagation was not established within 5 s")
    resource = RNS.Resource(umsgpack.packb([time.time(), [whole]]), link, callback=lambda resource: done.set())
    done.wait(NETWORK_BOUND)
    received = resource.status == RNS.Resource.COMPLETE
    link.teardown()
    return received


def synced(message, stamp):
    """The data of /distro/sync: mark | message | stamp, the stamp made over the mark and the message (section 5.5)."""
    return MARK + message + stamp


def transient_id(message):
    """LXMF's id of a message: SHA-256 of the message without its propagation stamp."""
    return RNS.Identity.full_hash(message)


# ---- a scripted node (sections 9 and 11) -----------------------------------------

def record(hash, stamp, item):
    """One item as a hand-over lays it out (section 9.2):
    hash (16) | stamp length (1 byte) | stamp | item length (4 bytes, big-endian) | item"""
    stamp = stamp or b""
    return hash + bytes([len(stamp)]) + stamp + len(item).to_bytes(4, "big") + item


def records(data):
    """The items in a hand-over, each as [hash, stamp or None, item]. It must hold whole items and nothing else."""
    found, at = [], 0
    while at < len(data):
        hash, size = data[at:at + 16], data[at + 16]
        stamp = data[at + 17:at + 17 + size]
        at += 17 + size
        length = int.from_bytes(data[at:at + 4], "big")
        found.append([hash, stamp or None, data[at + 4:at + 4 + length]])
        at += 4 + length
        if at > len(data) or len(hash) != 16 or len(stamp) != size:
            raise TestFailure(f"a hand-over of {len(data)} bytes ends in the middle of an item")
    return found


def entry(hash, stamp, item, distro):
    """The entry /node/offer has for an item (section 9.2): [hash, id, value, distro]. `item` is as
    a hand-over lays it out: a post, or a Distro message without its stamp, a Distro Sync message
    with its mark in front."""
    if distro:
        return [hash, RNS.Identity.full_hash(item)[:16], pn_stamp_value(item, stamp) if stamp else 0, True]
    return [hash, post_id(hash, item), stamp_value(hash, item, stamp) if stamp else 0, False]


def old_record(hash, id, item):
    """One item as an old-version node's /rfed/get lays it out (section 11): hash (16) | id (16) | length (4) | item"""
    return hash + id + len(item).to_bytes(4, "big") + item


def old_records(answer):
    """The items of a /rfed/get answer, each as [hash, id, item]."""
    found, at = [], 0
    while at < len(answer):
        length = int.from_bytes(answer[at + 32:at + 36], "big")
        found.append([answer[at:at + 16], answer[at + 16:at + 32], answer[at + 36:at + 36 + length]])
        at += 36 + length
        if at > len(answer):
            raise TestFailure(f"a /rfed/get answer of {len(answer)} bytes ends in the middle of an item")
    return found


def is_integers(value, length=None):
    """Whether a value Reticulum unpacked was written as a msgpack array of integers 0 to 255, and not as `bin`."""
    return (type(value) is list and all(type(part) is int and 0 <= part <= 255 for part in value)
            and (length is None or len(value) == length))


HAND_OVER = "a hand-over"                # what a scripted node's list of requests calls a Resource it was handed whole
LOST = "a hand-over that did not arrive"


class ScriptedNode:
    """As much of a node as node peer sync sees of one, in the rig's own Reticulum (section 9).

    It hosts a link address and answers the node's /node/offer there with
    what the script has put into `wants`: a value, a function of the
    request's data, or None to leave the request unanswered. As it comes it
    wants everything it is offered: [true, [every id of the offer]]. What it
    does with the Resource the node then hands it is in `takes`: True, it
    accepts it; False, it does not (Reticulum rejects it); None, it says
    nothing to it. Everything asked of it is kept in `asked`, with the link
    address of the identity the caller showed, and so is every hand-over, in
    the place where it began to arrive. `link` opens a link to the node under
    test, as a peer's; on it the script offers and hands over in its turn
    (`give`).

    With `old` it stands in for an old-version node (section 11): it hosts
    `rfed.node`, answers /rfed/offer and /rfed/get with what the script has
    put into `offer` and `items`, and what it is asked and what it answers
    are in the old forms.
    """

    @staticmethod
    def all_of(data):
        """What a peer answers an offer when it wants every item of it."""
        return [True, [entry[1] for entry in data]]

    def __init__(self, rig, name, old=False):
        self.rig = rig
        self.name = name
        self.old = old
        self.identity = RNS.Identity()
        self.destination = RNS.Destination(self.identity, RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "node" if old else "link")
        self.address = self.destination.hash
        # What Reticulum itself says for the address when it answers a path request.
        self.destination.set_default_app_data(umsgpack.packb([name.encode("utf-8"), None, 2 if old else 3] + ([] if old else [True])))
        self.announced = 0                  # the second, in whole seconds, in which it last announced itself
        self.wants = self.all_of            # what it answers /node/offer with
        self.takes = True                   # what it does with a hand-over: accepts it, rejects it (False), says nothing (None)
        self.offer = []                     # an old-version node: what it answers /rfed/offer with
        self.items = []                     # an old-version node: what it answers /rfed/get with
        self.asked = []                     # [when, path, data, the caller's link address or None] of every request, and of every hand-over
        self.arriving = {}                  # link -> the entry of the hand-over that is arriving on it
        self.begun = []                     # when each piece of a Resource it accepted began to arrive
        self.arrived = threading.Condition()
        self.links = []                     # every link opened to it
        self.on_request = None              # called with (path, link) when a request arrives, before it is answered
        self.on_hand_over = None            # called with (link) when a hand-over it accepted begins to arrive
        self.destination.set_link_established_callback(self._opened)
        for path in ("/rfed/offer", "/rfed/get") if old else ("/node/offer",):
            self.destination.register_request_handler(path, self._asked, allow=RNS.Destination.ALLOW_ALL)

    def _opened(self, link):
        link.set_resource_callback(lambda advertisement: self.takes is True)
        link.set_resource_started_callback(lambda resource: self._begun(link))
        link.set_resource_concluded_callback(lambda resource: self._handed(link, resource))
        with self.arrived:
            self.links.append(link)
            self.arrived.notify_all()

    def _asked(self, path, data, request_id, link_id, remote_identity, requested_at):
        caller = RNS.Destination.hash(remote_identity, "rfed", "link") if remote_identity is not None else None
        link = next(link for link in self.links if link.link_id == link_id)
        with self.arrived:
            self.asked.append([time.time(), path, data, caller])
            self.arrived.notify_all()
        # As the script has it when the request arrives.
        answer = {"/node/offer": self.wants, "/rfed/offer": self.offer, "/rfed/get": self.items}[path]
        # Reticulum's own setting for a link accepts no Resource and says nothing to its sender;
        # with the other, it asks `takes` for each piece, and rejects what `takes` does not accept.
        link.set_resource_strategy(RNS.Link.ACCEPT_NONE if self.takes is None else RNS.Link.ACCEPT_APP)
        if self.on_request is not None:
            self.on_request(path, link)
        time.sleep(DISTANCE)
        return answer(data) if callable(answer) else answer

    def _begun(self, link):
        """A Resource it accepted begins to arrive. Reticulum says so once for each piece of one
        that comes in pieces: the first of them gives the hand-over its place among the requests."""
        with self.arrived:
            self.begun.append(time.time())
            first = link not in self.arriving
            if first:
                identity = link.get_remote_identity()
                caller = RNS.Destination.hash(identity, "rfed", "link") if identity is not None else None
                self.arriving[link] = [time.time(), LOST, None, caller]
                self.asked.append(self.arriving[link])
        if first and self.on_hand_over is not None:
            self.on_hand_over(link)

    def _handed(self, link, resource):
        """Reticulum has concluded the Resource: it hands over the whole of it as an open file, or
        reports that it did not arrive."""
        data = resource.data.read() if resource.status == RNS.Resource.COMPLETE else None
        with self.arrived:
            entry = self.arriving.pop(link)
            if data is not None:
                entry[1:3] = HAND_OVER, data
            self.arrived.notify_all()

    def announce(self, version=3, app_data=None, path_response=False):
        """Announce the address. A node of this standard tells version 3 at position 2 (section 2);
        an old-version node tells 1 or 2 at the same place. With `path_response` the announce goes
        out marked as one that answers a path request, though nobody asked: what a node hears on a
        shared medium when another instance there has asked for the path."""
        # Reticulum takes an announce in as new only when the time it carries, in whole seconds, is
        # later than the last one's. So no two of one address are made within one second.
        while int(time.time()) <= self.announced:
            time.sleep(0.05)
        self.rig.pace()
        self.announced = int(time.time())
        if app_data is None:
            said = [self.name.encode("utf-8"), None, version] + ([] if self.old else [True])
            app_data = umsgpack.packb(said)
        # UNDOCUMENTED for a program's use: `path_response` is the flag Reticulum's own transport
        # sets when it answers a path request (the manual: "Internal flag used by RNS.Transport.
        # Ignore"). The checks have no other way to send an announce marked so for an address the
        # node has not asked for.
        self.destination.announce(app_data=app_data, path_response=path_response)

    def _of(self, path):
        """The requests of `path` (all of them when it is None) and the hand-overs, as they stand.
        A hand-over that is still arriving is in its place already, and is left out until it is whole."""
        return [entry for entry in self.asked if path is None or entry[1] == path]

    def requests(self, path=None):
        """Everything asked of it and handed to it so far. A hand-over that is arriving is waited for."""
        with self.arrived:
            self.arrived.wait_for(lambda: not self.arriving, NETWORK_BOUND)
            return self._of(path)

    def wait_asked(self, count, path=None, bound=NETWORK_BOUND):
        """The requests made of it and the hand-overs (of `path`, when one is given), once there are
        `count` of them and none is still arriving."""
        with self.arrived:
            if not self.arrived.wait_for(lambda: len(self._of(path)) >= count and not self.arriving, bound):
                raise TestFailure(f"{self.name}: {len(self.asked)} request(s) and hand-over(s) arrived ({[e[1] for e in self.asked]}), "
                                  f"{count} of {path or 'any kind'} were expected within {bound:.1f} s")
            return self._of(path)

    def quiet(self, count, within=QUIET, path=None):
        """True when no request or hand-over beyond the first `count` (of `path`) arrives within `within` seconds."""
        with self.arrived:
            return not self.arrived.wait_for(lambda: len(self._of(path)) > count, within)

    def offered(self, since=0, by=None):
        """Every entry it has been offered, in the order they came, from its request number `since`
        on. Every node of a run that hears its announce takes it for a peer: `by` is the link
        address of the one node whose offers are meant."""
        return [entry for _, path, data, caller in self.requests()[since:]
                if path == "/node/offer" and by in (None, caller) for entry in data]

    def handed(self, since=0, by=None):
        """Every item it has been handed, as [hash, stamp or None, item], from its request number `since` on."""
        return [item for _, path, data, caller in self.requests()[since:]
                if path == HAND_OVER and by in (None, caller) for item in records(data)]

    def link(self, node, identify=True):
        """A link to the node under test, as a peer opens one: identified with this node's identity.
        An old-version node links to `rfed.node` and shows no identity."""
        return Session(self, node, identify and not self.old, old=self.old)

    def give(self, session, items, bulk=False):
        """One turn of a round with the node under test, on a link of this node's: offer `items`,
        each as (hash, stamp or None, item, distro), and hand over the ones the node wants, as one
        Resource. Returns [the answer to /node/offer, what Reticulum told the sender of the
        Resource, or None when nothing was wanted]."""
        entries = [entry(*item) for item in items]
        wanted = session.ask("/node/offer", entries)
        if not (type(wanted) is list and len(wanted) == 2 and wanted[0] is True and wanted[1]):
            return [wanted, None]
        data = b"".join(record(hash, stamp, item) for (hash, stamp, item, _), made in zip(items, entries) if made[1] in wanted[1])
        return [wanted, session.hand(data, bulk)]


# ---- a relay that counts what passes between two nodes ---------------------------

class Tap:
    """A relay of the rig's between two nodes of a run, which counts what passes (section 9.1).

    The node that joins another names the tap in its `joins` in place of that node. The tap takes
    the connection, opens one of its own to the node that listens, and passes every byte on as it
    comes, in both directions. It reads nothing of what it passes: `passed` is how many bytes went
    toward the node that listens and how many came from it, and `pieces` is when each piece came.
    Both of its ends are on 127.0.0.1. The rig runs no transport, so between two nodes joined
    through a tap there is no other way: what it counts is all that passes between them, whoever
    sends it: Reticulum, LXMF or the node.

    A check can have the line between the two nodes go dead (`goes_dark`): from then on the tap
    passes nothing on, in either direction, and says nothing to either node, as a radio link that
    is lost. Both keep their connection to the tap, and whatever they send is gone. `light` ends it.
    (The tap does not close the connections for that: stock RNS 1.5.2 takes a TCP interface whose
    send fails out of use until Reticulum is restarted, and writes errors.) A dead line does not
    tell one end that the other has gone, either: where one of them closes its connection while
    the line is dead, the other keeps its own.

    A line that dies loses whole packets: no node is handed half of one. So the tap ends what it
    passes, and begins again, between two packets. For that alone it looks at the bytes: Reticulum
    begins and ends every packet on a TCP connection with one byte, FLAG, which it writes nowhere
    inside a packet.
    """

    FLAG = 0x7E

    def __init__(self, rig, node, name=None, target=None, listens=None, dark=False, keeps=False):
        """`target` and `listens` name other ports than the node's own for nodes and the tap's usual
        one. With `dark` the line is dead from the start, until `light`. With `keeps` the tap keeps
        every byte that comes from either node, passed on or not, for `packets`."""
        self.name = name or f"{node.name}-counted"
        self.keeps = keeps
        self.kept = [bytearray(), bytearray()]      # with `keeps`: all that came toward the node that listens, and from it
        self.marks = [[], []]                       # with `keeps`: (where in `kept` each piece begins, when it came)
        self.came = []                              # [when, direction, bytes] of every piece that came, passed on or not
        self.target = target or node.listens
        self.listens = listens or rig.port + 5
        harness.check_ports_free([self.listens])
        self.passed = [0, 0]
        self.pieces = []                # [when, 0 toward the node that listens or 1 from it, bytes]
        self.lock = threading.Lock()
        self.held = []                  # every socket it holds
        self.stopping = False
        self.dark = dark                # whether the line is dead now
        self.dark_after = None          # (direction, the count of that direction at which the line goes dead)
        self.dark_at = None             # when the line last went dead
        self.went_dark = threading.Event()
        self.server = socket.create_server(("127.0.0.1", self.listens))
        # The wait for a connection ends twice a second to see whether the tap is stopped: a
        # listener that is closed under a thread that waits on it may stay bound.
        self.server.settimeout(0.5)
        self.accepting = threading.Thread(target=self._accept, daemon=True)
        self.accepting.start()

    def _accept(self):
        while not self.stopping:
            try:
                near, _ = self.server.accept()
                near.settimeout(None)
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                far = socket.create_connection(("127.0.0.1", self.target), NETWORK_BOUND)
                far.settimeout(None)
            except OSError:
                near.close()            # the node that listens is not up: the other one tries again by itself
                continue
            for each in (near, far):
                each.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            with self.lock:
                self.held += [near, far]
            threading.Thread(target=self._pass, args=(near, far, 0), daemon=True).start()
            threading.Thread(target=self._pass, args=(far, near, 1), daemon=True).start()

    def _packet_ends(self, data, inside):
        """Where a packet ends in `data`: the place behind each FLAG that closes one. `inside` says
        whether the bytes before `data` ended inside a packet."""
        ends, at = [], data.find(self.FLAG)
        while at >= 0:
            if inside:
                ends.append(at + 1)
            inside = not inside
            at = data.find(self.FLAG, at + 1)
        return ends

    def _pass(self, source, sink, direction):
        passing = True          # whether this direction's bytes go through
        inside = False          # whether the bytes read so far end inside a packet
        try:
            while True:
                data = source.recv(65536)
                if not data:
                    break
                with self.lock:
                    self.came.append([time.time(), direction, len(data)])
                    if self.keeps:
                        self.marks[direction].append((len(self.kept[direction]), time.time()))
                        self.kept[direction] += data
                    limit = self.dark_after
                    here = (passing and not self.dark and limit is not None and limit[0] == direction
                            and self.passed[direction] + len(data) >= limit[1])
                    if here:
                        self.dark_after, self.dark, self.dark_at = None, True, time.time()
                        self.went_dark.set()
                    if passing and not self.dark:
                        send = data
                    elif passing:
                        # The line dies here: behind the last packet that ends in the piece with which
                        # the count was reached, behind the first that ends in any other piece. A piece
                        # in which no packet ends passes, and the packet's end comes with the next.
                        ends = self._packet_ends(data, inside)
                        cut = (ends[-1] if here else ends[0] if inside else 0) if ends or not (inside or here) else None
                        send, passing = (data, True) if cut is None else (data[:cut], False)
                    elif self.dark:
                        send = b""
                    else:
                        # The line is back: from the next packet that begins.
                        ends = self._packet_ends(data, inside)
                        cut = 0 if not inside else ends[0] if ends else None
                        send, passing = (b"", False) if cut is None else (data[cut:], True)
                    inside ^= data.count(self.FLAG) % 2 == 1
                    if send:
                        self.passed[direction] += len(send)
                        self.pieces.append([time.time(), direction, len(send)])
                if send:
                    sink.sendall(send)
        except OSError:
            pass
        with self.lock:
            dead = self.dark
        self._close(*([source] if dead else [source, sink]))       # a dead line says nothing of one end to the other

    @staticmethod
    def _close(*sockets):
        for each in sockets:
            try:
                each.shutdown(socket.SHUT_RDWR)     # this ends the other direction's wait too
            except OSError:
                pass
            each.close()

    def count(self):
        """[bytes toward the node that listens, bytes from it] so far."""
        with self.lock:
            return list(self.passed)

    def since(self, when):
        """Every piece that came after `when`: [seconds after `when`, direction, bytes]."""
        with self.lock:
            return [[round(at - when, 3), direction, size] for at, direction, size in self.pieces if at > when]

    def settled(self, still=1.0, bound=NETWORK_BOUND):
        """Wait until nothing has passed for `still` seconds, and return the count."""
        ends = time.time() + bound
        while time.time() < ends:
            with self.lock:
                last = self.pieces[-1][0] if self.pieces else 0.0
            if time.time() - last >= still:
                break
            time.sleep(0.05)
        return self.count()

    def idle(self, still=2.0, bound=3 * NETWORK_BOUND):
        """Wait until nothing has come from either node for `still` seconds, counted from now at the
        earliest, whether it was passed on or not."""
        since = time.time()
        while time.time() < since + bound:
            with self.lock:
                last = max(since, self.came[-1][0] if self.came else 0.0)
            if time.time() - last >= still:
                return
            time.sleep(0.05)
        raise TestFailure(f"{self.name}: something kept coming, with no {still:g} s without any, for {bound:g} s")

    def packets(self, direction, times=False):
        """With `keeps`: every whole packet that has come in `direction` (0: toward the node that
        listens), passed on or not; with `times`, each as (the packet, when its last byte came).
        Reticulum puts each packet on a TCP connection between two FLAG bytes, and writes a FLAG or
        an ESC inside it as ESC and that byte with one bit turned (its manual, "Wire Format" and
        the TCP interfaces; RNS.Interfaces.TCPInterface.HDLC). Two FLAG bytes with nothing between
        them are no packet: the port of Reticulum sends them once a minute, to notice a dead line."""
        with self.lock:
            pieces, marks = bytes(self.kept[direction]).split(bytes([self.FLAG])), list(self.marks[direction])
        found, behind = [], 0           # behind: the place behind the FLAG that ends the piece looked at
        for index, piece in enumerate(pieces[:-1]):
            behind += len(piece) + 1
            if index % 2 and piece:
                packet = piece.replace(b"\x7d\x5e", b"\x7e").replace(b"\x7d\x5d", b"\x7d")
                found.append((packet, [came for begins, came in marks if begins < behind][-1]) if times else packet)
        return found

    def goes_dark(self, direction, after):
        """The line goes dead with the piece that brings what has passed in `direction` (0: toward
        the node that listens) to `after` more bytes: behind the last whole packet of that piece,
        and in the other direction behind the packet that is passing. Returns an Event that is set
        at that moment."""
        with self.lock:
            self.went_dark = threading.Event()
            self.dark_after = (direction, self.passed[direction] + after)
            return self.went_dark

    def cut(self):
        """The line goes dead now: in each direction behind the packet that is passing."""
        with self.lock:
            self.dark_after, self.dark, self.dark_at = None, True, time.time()

    def light(self):
        """The line is back, in each direction from the next packet that begins. What the nodes sent
        meanwhile is lost."""
        with self.lock:
            self.dark = False

    def stop(self):
        self.stopping = True
        self.accepting.join(NETWORK_BOUND)
        self.server.close()
        with self.lock:
            held, self.held = self.held, []
        self._close(*held)


def announces_in(packets):
    """The announces among Reticulum packets as they travelled (`Tap.packets`), in order: of each
    [the address announced, whether it answers a path request, whether it carries a ratchet, how
    many bytes of app_data it carries].

    Read as Reticulum's manual lays a packet out ("Wire Format"): one byte of flags (its two lowest
    bits the packet type, 0x20 the context flag, which an announce sets when it carries a ratchet,
    0x40 a second address before the destination's), one byte of hops, the destination's 16 bytes,
    one byte of context, then the data. An announce's data is the public key, the name hash, a
    random hash of 10 bytes, the ratchet where there is one, the signature, and then the app_data."""
    # UNDOCUMENTED for a program's use: the constants `RNS.Packet.ANNOUNCE` and `PATH_RESPONSE`, and
    # `RNS.Identity.NAME_HASH_LENGTH` and `SIGLENGTH`, which the reference does not list (it lists
    # KEYSIZE and RATCHETSIZE). RNS hands a program an announce it has taken in, and never one it
    # only saw pass: to see what a bridge sent toward a node that was not to hear it, the rig
    # reads the packets themselves.
    found = []
    for packet in packets:
        if len(packet) < 19 or packet[0] & 0x03 != RNS.Packet.ANNOUNCE:
            continue
        at = 2 + (16 if packet[0] & 0x40 else 0)
        ratchet = bool(packet[0] & 0x20)
        fixed = (RNS.Identity.KEYSIZE + RNS.Identity.NAME_HASH_LENGTH + (RNS.Identity.RATCHETSIZE if ratchet else 0)
                 + RNS.Identity.SIGLENGTH) // 8 + 10
        found.append([packet[at:at + 16], packet[at + 16] == RNS.Packet.PATH_RESPONSE, ratchet, len(packet) - (at + 17) - fixed])
    return found


def sent_to(packets, address):
    """The data packets for `address` among Reticulum packets as they travelled (`Tap.packets` with
    `times`), in order: of each (the hash a proof of it names, when it came). A wake is one such
    packet. Read as `announces_in` reads a packet. The hash a proof names is the first 16 bytes of
    SHA-256 over the packet without what changes on its way: the upper half of its flags, its
    hops, and a second address before the destination's (Reticulum's manual, "Wire Format";
    RNS.Packet.get_hashable_part)."""
    # UNDOCUMENTED for a program's use: the constants `RNS.Packet.DATA` and `PROOF`. RNS hands a
    # program the packets for an address it hosts, never one it only saw pass.
    found = []
    for packet, when in packets:
        at = 2 + (16 if packet[0] & 0x40 else 0)
        if len(packet) >= at + 17 and packet[0] & 0x03 == RNS.Packet.DATA and packet[at:at + 16] == address:
            found.append((RNS.Identity.full_hash(bytes([packet[0] & 0x0F]) + packet[at:])[:16], when))
    return found


def proofs_in(packets, sizes=False):
    """The proofs among such packets, in order: of each (the hash of the packet it proves, when it
    came), and with `sizes` the bytes of data it carries as a third. A proof is a packet of its own
    type, addressed to that hash. Its data is a signature of 64 bytes, or the proved packet's whole
    hash of 32 bytes and then the signature: Reticulum takes either."""
    found = []
    for packet, when in packets:
        at = 2 + (16 if packet[0] & 0x40 else 0)
        if len(packet) >= at + 17 and packet[0] & 0x03 == RNS.Packet.PROOF:
            found.append((packet[at:at + 16], when) + ((len(packet) - at - 17,) if sizes else ()))
    return found


def proof_time(address, more=0):
    """The seconds stock RNS gives a packet for `address` for its proof, as the rig's own Reticulum
    works them out for its own path there: its time for the first hop, and its time for each hop.
    With `more`, for a path that many hops longer than the rig's own."""
    # UNDOCUMENTED constant `RNS.Packet.TIMEOUT_PER_HOP`: the reference names the first hop's time
    # (`get_first_hop_timeout`) and not the constant Reticulum adds for each hop.
    return (RNS.Reticulum.get_instance().get_first_hop_timeout(address)
            + RNS.Packet.TIMEOUT_PER_HOP * (RNS.Transport.hops_to(address) + more))


def asked_in(packets, address):
    """When each path request for `address` came, among such packets. A path request is a data
    packet for Reticulum's own address `rnstransport.path.request`, which is no one's and is not
    encrypted: its data begins with the address that is asked for."""
    asks = RNS.Destination.hash_from_name_and_identity("rnstransport.path.request", None)
    return [when for packet, when in packets
            if len(packet) >= 35 and packet[0] & 0x43 == RNS.Packet.DATA and packet[2:18] == asks and packet[19:35] == address]


# ---- a real old-version node, and a device of the old protocol ------------------

class RealOldNode(Node):
    """A real old-version node (section 11): the program RFed-rust builds, run as it was built on
    this machine, with a folder of its own under the run's folder.

    The folder is named on its command line: left to itself the program would use ~/.rfed. The
    settings the rig writes there give its Reticulum `share_instance = No` and two interfaces,
    both on 127.0.0.1: a listener that nodes of this run join, and a client of the rig's own
    Reticulum. It is started only with those settings, and it is stopped with the run, as every
    node is. Nothing here builds the program or changes its checkout.

    The program is the one built beside this repository, or the one RFED_OLD_NODE names: a
    build of another commit, such as the one production runs.
    """

    PROGRAM = os.environ.get("RFED_OLD_NODE") or os.path.join(os.path.dirname(harness.REPO), "RFed-rust", "target", "release", "rfed")
    SETTINGS = """[reticulum]
  share_instance = No
  enable_transport = No
  panic_on_interface_error = No

[interfaces]

  [[nodes]]
    type = TCPServerInterface
    enabled = Yes
    listen_ip = 127.0.0.1
    listen_port = {listens}

  [[to_devices]]
    type = TCPClientInterface
    enabled = Yes
    target_host = 127.0.0.1
    target_port = {rig}

[node]
  name = {name}
  announce_at_start = yes
{node}
[storage]

[peering]
{peering}
[policy.default]
{policy}"""
    POLICY = "  stamp_cost = 0\n"       # the program's cost for posts, and for LXMF's propagation stamps

    def __init__(self, rig, name, listens, node="", peering="", policy=POLICY):
        self.rig = rig
        self.name = name
        self.outside = None
        self.listens = rig.port + 3 + listens       # where nodes of this run join it
        harness.check_ports_free([self.listens])
        self.folder = os.path.join(rig.log.rundir, name)
        self.proc = None
        self.ended = None
        self.hash = self.old = None                 # its `rfed.node` address: the one a node of this standard knows it by
        self.identity = None
        self.starts = 0
        self.lines = []
        self.times = []
        self.wrote = threading.Condition()
        os.makedirs(self.folder)
        self.settings(node, peering, policy)

    def settings(self, node="", peering="", policy=POLICY):
        """Write the program's settings: the Reticulum part is always the rig's, and `node`,
        `peering` and `policy` are lines for those three sections of the program's own."""
        self.write_settings(self.SETTINGS.format(listens=self.listens, rig=self.rig.port, name=self.name, node=node, peering=peering,
                                                 policy=policy))

    @classmethod
    def built(cls):
        """What the program says it was built from; None where it is not built."""
        if not os.path.isfile(cls.PROGRAM):
            return None
        return subprocess.run([cls.PROGRAM, "--build"], capture_output=True, text=True, timeout=NETWORK_BOUND).stdout.split("\n")[1].strip()

    def command(self, *more):
        return [self.PROGRAM, "--config", self.folder, *more]

    def start(self, *more):
        """Start the program and wait until it says it is active. The rig then asks the network for
        the path to the `rfed.node` address the program names as it starts, and so learns its identity."""
        if not os.path.isfile(os.path.join(self.folder, "config")):
            raise TestFailure("the old-version node is started only on settings the rig wrote")     # it would write a sample of its own
        mark = len(self.lines)
        self.starts += 1
        self.proc = subprocess.Popen(self.command(*more), cwd=self.folder, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace")
        self.ended = None
        self.reader = threading.Thread(target=self._read, args=(self.proc, os.path.join(self.folder, f"output-{self.starts}.log")),
                                       daemon=True)
        self.reader.start()
        named = self.wait_log("rfed.node dest hash: ", START_BOUND, mark)
        self.hash = self.old = bytes.fromhex(named.split("rfed.node dest hash: ")[1].strip()[:32])
        self.wait_log("Federation Node active", START_BOUND, mark)
        # The program announces all its sixteen addresses at once as it starts, and the rig's
        # Reticulum holds such a burst back. So the rig asks for the one address it needs.
        self.identity = self.rig.finds(self.old, f"{self.name}'s rfed.node")
        return self

    def sockets(self):
        """Every network socket the program holds, as lsof names it."""
        listed = subprocess.run(["lsof", "-a", "-p", str(self.proc.pid), "-i", "-n", "-P"], capture_output=True, text=True).stdout
        return [line.split()[-2] + " " + line.split()[-1] if line.rstrip().endswith(")") else line.split()[-1]
                for line in listed.splitlines()[1:]]

    def said(self):
        """What the program says for its `rfed.node` address when it is asked for the path."""
        data = RNS.Identity.recall_app_data(self.old)
        return umsgpack.unpackb(data) if data is not None else None


class OldDevice:
    """As much of a device of the old protocol as the checks of section 11 need, done as the old
    node's own test clients do it (cli-tests/rfed_tests/rfed_subscriber.py and rfed_publisher.py):
    it subscribes to a channel on a link to the node's `rfed.channel.subscribe`, hosts and
    announces `rfed.delivery`, where the node sends it a post in one packet, and publishes a post
    in one packet to the node's `rfed.channel.publish`. For tests/bridges.py it also names the
    node a push bridge to wake it through (`notify`)."""

    def __init__(self, rig, name, hosts=True):
        """With `hosts` false the device hosts no `rfed.delivery`: it sleeps, and the node cannot reach it."""
        self.rig = rig
        self.name = name
        self.identity = RNS.Identity()
        self.got = []                       # what arrived at `rfed.delivery`, packet by packet
        self.arrived = threading.Condition()
        self.delivery = None
        if hosts:
            self.delivery = RNS.Destination(self.identity, RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "delivery")
            self.delivery.set_packet_callback(self._delivered)

    def _delivered(self, data, packet):
        with self.arrived:
            self.got.append(data)
            self.arrived.notify_all()

    def wait_got(self, count, bound=NETWORK_BOUND):
        """What has arrived, once there are `count` packets; fewer when `bound` has passed first."""
        with self.arrived:
            self.arrived.wait_for(lambda: len(self.got) >= count, bound)
            return list(self.got)

    def _at(self, node, *aspects):
        destination = RNS.Destination(node.identity, RNS.Destination.OUT, RNS.Destination.SINGLE, "rfed", *aspects)
        self.rig.finds(destination.hash, f"{node.name}'s rfed.{'.'.join(aspects)}")
        return destination

    def _request(self, node, aspects, path, data):
        """One request on a new link to one of the node's addresses, identified with the device's
        identity. Returns the answer."""
        up, done, got = threading.Event(), threading.Event(), []
        link = RNS.Link(self._at(node, *aspects), established_callback=lambda link: up.set())
        if not up.wait(NETWORK_BOUND):
            raise TestFailure(f"{self.name}: the link to {node.name}'s rfed.{'.'.join(aspects)} did not come up within 5 s")
        link.identify(self.identity)
        time.sleep(0.3)                     # as the old client does: the old node may read the request before the identity

        def answered(receipt):
            got.append(receipt.get_response())
            done.set()
        link.request(path, data, response_callback=answered, failed_callback=lambda receipt: done.set())
        done.wait(NETWORK_BOUND)
        link.teardown()
        if not got:
            raise TestFailure(f"{self.name}: {path} was not answered by {node.name} within 5 s")
        return got[0]

    def subscribe(self, node, channel):
        """/rfed/subscribe on an identified link to the node's `rfed.channel.subscribe`: the msgpack of
        [channel hash, the device's public key, its signature over the channel hash], sent as a byte
        string. Returns the answer."""
        return self._request(node, ("channel", "subscribe"), "/rfed/subscribe",
                             umsgpack.packb([channel, self.identity.get_public_key(), self.identity.sign(channel)]))

    def notify(self, node, relay, channel=None):
        """/rfed/notify/register on an identified link to the node's `rfed.notify.register`: the device
        names where the node is to send its wakes, `relay`, which is a push bridge's old wake address.
        As the old node reads it (RFed-rust, rfed/src/destinations.rs): the msgpack of [value, the
        device's public key, its signature over value], sent as a byte string, where value is the
        msgpack of ["register", the relay's address as 32 hex characters, a channel's hash or nil].
        Returns the answer."""
        value = umsgpack.packb(["register", relay.hex(), channel])
        return self._request(node, ("notify", "register"), "/rfed/notify/register",
                             umsgpack.packb([value, self.identity.get_public_key(), self.identity.sign(value)]))

    def publish(self, node, channel, body):
        """One packet to the node's `rfed.channel.publish`: channel hash (16) | post. No stamp: the
        node asks none here."""
        return RNS.Packet(self._at(node, "channel", "publish"), channel + body, create_receipt=False).send() is not False


# ---- a third instance ----------------------------------------------------------

class Outsider:
    """A third Reticulum instance, in a process of its own, joined to the node and to nothing else.
    It hears what the node sends into the network, and holds a stock LXMF client (tests/outsider.py).
    With `port`, it is joined to whatever listens there instead (a `Peer`); with `ports`, to each of
    them. With `python`, it runs on that Python's Reticulum and LXMF rather than the rig's. With
    `takes_unstamped`, its Reticulum takes in announces that carry no network stamp."""

    STOCK_BOUND = 90.0      # LXMF's client works in rounds of 4 seconds and makes its stamps itself: not a network wait

    def __init__(self, rig, node, name, port=None, ports=None, python=None, takes_unstamped=False):
        self.name = name
        ports = ports or [port or node.outside]
        self.child = harness.Child(rig.log, [python or sys.executable, "-u", os.path.join(harness.HERE, "outsider.py"), "--name",
                                             name, "--rundir", rig.log.rundir] + (["--takes-unstamped"] if takes_unstamped else [])
                                   + ["--port"] + [str(each) for each in ports], name)
        ready = self.child.wait_event("ready", START_BOUND)
        self.address = bytes.fromhex(ready["address"])      # the client's own lxmf.delivery address
        self.key = bytes.fromhex(ready["key"])
        self.versions = ready["versions"]                   # of the Reticulum and LXMF it runs on
        self.takes_unstamped = ready.get("takes_unstamped")
        self.sent = 0

    def stop(self):
        return f"{self.name} {self.child.stop()}"

    def ask(self, cmd, bound=NETWORK_BOUND, **args):
        return self.child.request(cmd, bound, **args)

    def heard(self, address, bound=NETWORK_BOUND):
        """The next announce of `address` this instance takes in: (app_data, the announced public key, when)."""
        event = self.child.wait_event("announce", bound, address=address.hex())
        return (bytes.fromhex(event["app_data"]) if event["app_data"] is not None else None), bytes.fromhex(event["key"]), event["t"]

    def hears_none(self, address, within):
        return self.child.no_event("announce", within, address=address.hex())

    def finds(self, address, within=NETWORK_BOUND):
        """Whether this instance holds a path to `address` once it has asked the network for one and
        waited up to `within` seconds for the answer."""
        return self.ask("ask_path", within + NETWORK_BOUND, address=address.hex(), within=within)

    def send(self, to, content, key=None):
        """Hand the stock client one message for `to`, to send through the propagation node it uses.
        Returns the number `sent` knows it by."""
        self.sent += 1
        self.ask("send", to=to.hex(), key=key.hex() if key else None, content=content, n=self.sent)
        return self.sent

    def wait_sent(self, n):
        """LXMF's own word that the message was propagated: its id at the node (LXMF's transient id)."""
        event = self.child.wait_for(lambda ev: ev.get("event") in ("sent", "failed") and ev.get("n") == n,
                                    self.STOCK_BOUND, f"the stock client's message {n} to be propagated")
        if event["event"] == "failed":
            raise TestFailure(f"{self.name}: LXMF reports that message {n} failed")
        return bytes.fromhex(event["transient_id"])

    def fetch(self):
        """The stock client fetches its messages from the propagation node, as LXMF does it. Returns how many came."""
        return self.ask("fetch", self.STOCK_BOUND, within=self.STOCK_BOUND - 10)

    def received(self, content):
        """Whether LXMF delivered a message with this content to the stock client, and whether its signature was valid."""
        return self.child.wait_event("received", NETWORK_BOUND, content=content)["verified"]


class Peer:
    """A stock LXMF propagation node, in a process of its own (tests/peer.py), joined to the node. It and
    the node's LXMF find each other by their announces and sync by themselves. A stock LXMF client joins it at `port`."""

    LXMF_BOUND = 150.0      # LXMF announces a node 20 seconds late, syncs with a peer in rounds of 24 seconds,
                            # and makes its peering key first: not a network wait

    def __init__(self, rig, node, name):
        self.name = name
        self.port = rig.port + 2
        self.child = harness.Child(rig.log, [sys.executable, "-u", os.path.join(harness.HERE, "peer.py"), "--name", name,
                                             "--rundir", rig.log.rundir, "--port", str(node.outside), "--listen", str(self.port)], name)
        self.address = bytes.fromhex(self.child.wait_event("ready", START_BOUND)["address"])     # its lxmf.propagation address

    def stop(self):
        return f"{self.name} {self.child.stop()}"

    def peered(self, address):
        """Whether LXMF there makes the propagation node at `address` its peer, as it does on hearing its announce."""
        return self.child.request("peered", self.LXMF_BOUND + NETWORK_BOUND, address=address.hex(), within=self.LXMF_BOUND)

    def handed(self, address, count):
        """Whether LXMF there comes to have handed its peer at `address` `count` messages in all, by its own sync."""
        return self.child.request("handed", self.LXMF_BOUND + NETWORK_BOUND, address=address.hex(), count=count, within=self.LXMF_BOUND)

    def holds(self, transient_id, within=0.0):
        """Whether LXMF's store there holds the message; with `within`, whether it comes to hold it in that time."""
        return self.child.request("holds", within + NETWORK_BOUND, transient_id=transient_id.hex(), within=within)


class PushBridge:
    """What a device does at a push bridge (section 6.4), whichever program the bridge is: the
    stand-in (`Bridge`) or one of the two bridges RFed-rust builds (`RustBridge`). And what the
    checks of section 6 need to know of the program they run against."""

    label = "the stand-in bridge"       # what the checks call it
    other = None                        # the environment the checks register a second token with
    collapses = True                    # whether a push of this bridge has a collapse id
    holds_wake = "under the key rfed"   # where its push has the encrypted wake, and where the id: as the checks say it
    holds_id = "under the key rfed, and as its collapse id"

    def files(self, environment):
        """What this bridge files, and shows in its push, for a token registered with `environment`."""
        return environment

    def stopped(self, how):
        """Whether `how`, as `stop` gave it, says that the bridge stopped when it was told to."""
        return how.endswith("exited")

    def id_of(self, push):
        """The id by which a push of this bridge is told from another: its collapse id where it has one."""
        return push["collapse_id"] if self.collapses else push["payload"]["rfed"]["id"]

    def ask(self, path, data, alias=None, again=None):
        """One request on a new link to the bridge's rfed.push, identified with `alias` when one is given
        (section 6.4), and then once more with `again` when one is given. Returns the answer."""
        up, done, got = threading.Event(), threading.Event(), []
        link = RNS.Link(RNS.Destination(RNS.Identity.recall(self.address), RNS.Destination.OUT, RNS.Destination.SINGLE, "rfed", "push"),
                        established_callback=lambda link: up.set())
        if not up.wait(NETWORK_BOUND):
            raise TestFailure(f"a link to {self.name} did not come up within 5 s")
        for each in (alias, again):
            if each is not None:
                link.identify(each.identity)

        def answered(receipt):
            got.append(receipt.get_response())
            done.set()
        if link.request(path, data, response_callback=answered, failed_callback=lambda receipt: done.set()) is False:
            raise TestFailure(f"{path} could not be sent to {self.name}")
        if not done.wait(NETWORK_BOUND) or not got:
            raise TestFailure(f"{self.name} did not answer {path} within 5 s")
        link.teardown()
        return got[0]

    def register(self, alias, token, environment=None):
        """A device registers its push token, on a link identified with its alias."""
        return self.ask("/register", [token, environment], alias)


class Bridge(PushBridge):
    """A stand-in for a push bridge, in a process of its own (tests/bridge.py), joined to the rig and to
    the node. It files tokens and writes each push to a file; nothing in it talks to Apple or Google.
    With `announces` false it announces nothing, and is known to none until it is asked for.
    With `tap`, a `Tap`, it joins the node through it, and the tap keeps every packet that passes
    between the two."""

    def __init__(self, rig, node, name, announces=True, tap=None):
        self.rig = rig
        self.name = name
        self.child = harness.Child(rig.log, [sys.executable, "-u", os.path.join(harness.HERE, "bridge.py"), "--name", name,
                                             "--rundir", rig.log.rundir, "--ports", str(rig.port), str(tap.listens if tap else node.outside)]
                                   + ([] if announces else ["--silent"]), name)
        ready = self.child.wait_event("ready", START_BOUND)
        self.address = bytes.fromhex(ready["address"])      # its rfed.push address
        self.file = ready["pushes"]
        if announces:
            rig.wait_other(self.address, 1, NETWORK_BOUND, f"{name}'s announce")

    def stop(self):
        return f"{self.name} {self.child.stop()}"

    def found_by_rig(self):
        """Let the rig, and only the rig, learn the way to a bridge that has not announced: it asks
        the network for the path, and the bridge answers the one that asked."""
        RNS.Transport.request_path(self.address)
        ends = time.time() + NETWORK_BOUND
        while not RNS.Transport.has_path(self.address) and time.time() < ends:
            time.sleep(0.05)
        if not RNS.Transport.has_path(self.address):
            raise TestFailure(f"{self.name} did not answer the rig's path request within 5 s")

    def tokens(self):
        """Every token the bridge holds: {wake address as hex: [token, environment]}."""
        return self.child.request("tokens")

    def wait_push(self, token, bound=NETWORK_BOUND):
        """The next push the bridge writes for `token`: (the push, the data its wake packet carried
        as the bridge read it, the size of that whole packet as it travelled)."""
        event = self.child.wait_event("push", bound, token=token)
        return event["push"], bytes.fromhex(event["data"]), event["packet"]

    def no_push(self, token, within=QUIET):
        return self.child.no_event("push", within, token=token)

    def proves(self, skip):
        """For the checks of a wake's proof (section 6.3), as no bridge does: leave the next `skip`
        packets that reach rfed.push unproved, with -1 all of them; with 0 prove all again. The
        stand-in goes on writing a push for each."""
        return self.child.request("proves", skip=skip)

    def wait_arrivals(self, token, count, bound):
        """The next `count` pushes the bridge writes for `token`, each as (when the bridge wrote it,
        the push); fewer when `bound` has passed first."""
        found, ends = [], time.time() + bound
        while len(found) < count and time.time() < ends:
            try:
                event = self.child.wait_event("push", max(0.0, ends - time.time()), token=token)
            except TestFailure:
                break
            found.append((event["t"], event["push"]))
        return found

    def wait_dropped(self, why, bound=NETWORK_BOUND, **fields):
        return self.child.wait_event("dropped", bound, why=why, **fields)

    def written(self):
        """Every push in the bridge's file, in the order it was written."""
        with open(self.file) as f:
            return [json.loads(line) for line in f]


class RustBridge(PushBridge, Node):
    """One of the two push bridges that RFed-rust builds, the program as it was built on this machine,
    in the stand-in's place: joined to the rig, and to the node when there is one, by one TCP
    connection each on 127.0.0.1. `kind` is "apple" (the program apns_bridge) or "google" (fcm_bridge).
    In the run across two computers (`rig.far`) it joins the far node's listener as well.

    The rig writes the bridge's settings, in a folder of its own under the run's folder. They name a
    file for the bridge's setting `write_pushes_to`: the bridge then writes each push it would send
    to that file as one line, and sends nothing to Apple or Google. The keys the settings name are
    made here, for this run, and are nobody's; the Google account names a sign-in address on
    127.0.0.1. Every bridge the rig starts is also told (HTTPS_PROXY) to reach the outside through
    a port on 127.0.0.1 where nothing listens, so that nothing could leave this machine even from
    the bridge as it was before it had that setting (`start(unchanged=True)`). The rig sends that
    one no wake at all.

    With `tap`, a `Tap`, the bridge joins the node through it: while the tap is dark the node hears
    nothing of the bridge. With `port` it joins the node at that port: a real old-version node's
    listener.

    What the checks need of the bridge is read from outside it: its log (its own lines; started with
    `--debug` it shows the packet each wake came in), its file of pushes, and its database. Nothing
    here builds the program or changes its checkout.
    """

    FOLDER = os.path.join(os.path.dirname(harness.REPO), "push-build")      # where the programs were built
    TREE = "RFed-rust"                  # the checkout under it whose programs are run (tests/bridges.py --tree)
    PROGRAMS = {"apple": "apns_bridge", "google": "fcm_bridge"}
    LABELS = {"apple": "the Rust Apple bridge", "google": "the Rust Google bridge"}
    PRODUCTION, SANDBOX = "https://api.push.apple.com", "https://api.sandbox.push.apple.com"
    GOOGLE = "https://fcm.googleapis.com"
    BUNDLE, TITLE, BODY = "org.example.rig", "New message", "You have a new message waiting."
    PROJECT, PACKAGE = "rig-project", "org.example.rig"
    NOWHERE = "http://127.0.0.1:9"      # nothing listens there
    SETTINGS = """[reticulum]
  share_instance = No
  enable_transport = No
  panic_on_interface_error = No

[interfaces]
{interfaces}
[bridge]
  identity_path = {folder}/identity
  db_path = {folder}/tokens.db
  write_pushes_to = {folder}/pushes
"""
    INTERFACE = """
  [[{name}]]
    type = TCPClientInterface
    enabled = Yes
    target_host = 127.0.0.1
    target_port = {port}
"""
    OWN = {"apple": """
[apns]
  key_file = {folder}/key.p8
  key_id = KEY0000000
  team_id = TEAM000000
  bundle_id = {bundle}
  sandbox = false
  push_type = alert
  alert_title = {title}
  alert_body = {body}
  token_ttl = 3000
""", "google": """
[fcm]
  service_account_key = {folder}/account.json
  app_package_name = {package}
  token_ttl = 3000
"""}
    DROPS = {"no token for the wake address": "skipped   wake_address={address} (no token registered)",
             "the token ended": "skipped   wake_address={address} (its token ended, a year after it was registered)",
             "not a wake packet": "dropped   a packet that is no wake packet ({bytes} bytes)",
             "on a link": "dropped   a packet that came on a link ({bytes} bytes)"}

    def __init__(self, rig, node, kind, name, tap=None, port=None):
        self.rig = rig
        self.node = node
        self.kind = kind
        self.name = name
        self.label = self.LABELS[kind]
        self.other = "sandbox" if kind == "apple" else None
        self.collapses = kind == "apple"
        if kind == "google":
            self.holds_wake = "as the field wake of its data message"
            self.holds_id = "as the field id of its data message, which has no collapse id: the app shows one notification for one id"
        self.folder = os.path.join(rig.log.rundir, name)
        self.file = os.path.join(self.folder, "pushes")
        self.db = os.path.join(self.folder, "tokens.db")
        self.proc = None
        self.ended = None
        self.starts = 0
        self.stamped = False            # it has made the stamps of its addresses, which it keeps
        self.lines = []
        self.times = []
        self.wrote = threading.Condition()
        self.addresses = {}             # each address the bridge names as it starts: "apns.relay" -> its hash
        self.address = None             # its rfed.push address, once the program has one
        self.identity = None
        self.outs = {}
        self.environments = {}          # token -> the environment it was last registered with here
        self.given = {}                 # token -> how many of its pushes `wait_push` has given
        self.dropped = {}               # a line about a dropped wake -> how many of them `wait_dropped` has given
        self.sent = []                  # each packet the rig sent straight to one of its addresses: [the address's name, Reticulum's receipt, when]
        os.makedirs(self.folder)
        joins = [("to_devices", rig.port)] + ([("to_node", port or (tap.listens if tap else node.outside))] if node else [])
        far = "\n" + "\n".join(harness.far_client(rig.far)) if rig.far else ""      # in the run across two computers: the far node's listener
        settings = self.SETTINGS.format(folder=self.folder, interfaces="".join(self.INTERFACE.format(name=n, port=p) for n, p in joins) + far)
        settings += self.OWN[kind].format(folder=self.folder, bundle=self.BUNDLE, title=self.TITLE, body=self.BODY, package=self.PACKAGE)
        with open(os.path.join(self.folder, "bridge.conf"), "w", encoding="utf-8") as f:
            f.write(settings)
        pem = (serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
        if kind == "apple":
            with open(os.path.join(self.folder, "key.p8"), "wb") as f:
                f.write(ec.generate_private_key(ec.SECP256R1()).private_bytes(*pem))
        else:
            key = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(*pem).decode("ascii")
            with open(os.path.join(self.folder, "account.json"), "w", encoding="utf-8") as f:
                json.dump({"type": "service_account", "project_id": self.PROJECT, "client_email": f"nobody@{self.PROJECT}.example",
                           "private_key": key, "token_uri": self.NOWHERE + "/token"}, f)

    @classmethod
    def program(cls, kind, unchanged=False):
        return os.path.join(cls.FOLDER, "unchanged" if unchanged else os.path.join(cls.TREE, "target", "release"), cls.PROGRAMS[kind])

    @classmethod
    def built(cls, kind, unchanged=False):
        """What the program says it was built from; None where it is not built."""
        if not os.path.isfile(cls.program(kind, unchanged)):
            return None
        return subprocess.run([cls.program(kind, unchanged), "--build"], capture_output=True, text=True, timeout=NETWORK_BOUND).stdout.split("\n")[1].strip()

    def start(self, unchanged=False):
        """Start the bridge and wait until it says it runs; the rig then asks the network for each
        address the bridge named, and so learns its identity. With `unchanged` it is the program as
        it was before it had `write_pushes_to`, which makes no network stamps (run.take_unstamped)."""
        if self.proc is not None:
            # The rig's Reticulum still has its paths to the bridge that stopped: through a connection
            # that is gone. It drops them at its next look at its tables, and until then it would not
            # ask for the bridge again, and would send into nothing.
            ends = time.time() + 3 * NETWORK_BOUND
            while any(RNS.Transport.has_path(address) for address in self.addresses.values()) and time.time() < ends:
                time.sleep(0.05)
            if any(RNS.Transport.has_path(address) for address in self.addresses.values()):
                raise TestFailure(f"the rig's Reticulum kept a path to {self.name} for {3 * NETWORK_BOUND:.0f} s after it stopped")
        mark = len(self.lines)
        self.starts += 1
        nowhere = dict(os.environ, HTTPS_PROXY=self.NOWHERE, HTTP_PROXY=self.NOWHERE, ALL_PROXY=self.NOWHERE, NO_PROXY="")
        self.proc = subprocess.Popen([self.program(self.kind, unchanged), "--config", os.path.join(self.folder, "bridge.conf"), "--debug"],
                                     cwd=self.folder, env=nowhere, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     text=True, encoding="utf-8", errors="replace")
        self.ended = None
        self.started = time.time()
        self.reader = threading.Thread(target=self._read, args=(self.proc, os.path.join(self.folder, f"output-{self.starts}.log")),
                                       daemon=True)
        self.reader.start()
        self.wait_log("Bridge running", START_BOUND, mark)
        with self.wrote:
            named = re.findall(r"\] (\S+)(?: \(legacy\))? +hash: ([0-9a-f]{32})\s", "".join(self.lines[mark:]))
        self.addresses = {name: bytes.fromhex(hash) for name, hash in named}
        self.address = self.addresses.get("rfed.push")
        if not unchanged and not self.stamped:
            ends = time.time() + START_BOUND
            for address in self.addresses.values():
                self.wait_log(f"Announce stamp of {address.hex()} made", ends - time.time(), mark)
            self.stamped = True
        for name, address in self.addresses.items():
            self.identity = self.rig.finds(address, f"{self.name}'s {name}")
        self.outs = {}
        return self

    def stopped(self, how):
        return "terminated" in how

    def sockets(self):
        """Every network socket the bridge holds, as lsof names it."""
        return harness.sockets(self.proc.pid)

    def rows(self, sql, args=()):
        """Rows of the bridge's database, read beside the bridge while it runs or after it has stopped."""
        db = sqlite3.connect(self.db, timeout=NETWORK_BOUND)
        try:
            return db.execute(sql, args).fetchall()
        finally:
            db.close()

    def change(self, sql, args=()):
        """Change the stopped bridge's database, as the checks of a token's year do: they move the
        time a token was registered into the past."""
        if self.proc is not None and self.proc.poll() is None:
            raise TestFailure(f"{self.name} runs: its database is changed only while it is stopped")
        db = sqlite3.connect(self.db, timeout=NETWORK_BOUND)
        try:
            changed = db.execute(sql, args).rowcount
            db.commit()
            return changed
        finally:
            db.close()

    # ---- the old forms: one packet to one of the bridge's old addresses

    def to(self, name):
        """The bridge's address `name` ("apns.register"), as the rig sends to it."""
        if name not in self.outs:
            app, aspect = name.split(".")
            destination = RNS.Destination(self.identity, RNS.Destination.OUT, RNS.Destination.SINGLE, app, aspect)
            if destination.hash != self.addresses[name]:
                raise TestFailure(f"{self.name} names {self.addresses[name].hex()} as its {name}; under its identity that is {destination.hash.hex()}")
            self.outs[name] = destination
        return self.outs[name]

    def packet(self, name, value, link=False):
        """Send the bridge one packet at its address `name`: the msgpack of `value`, or `value` itself
        when it is bytes. Straight to the address, or with `link` on a new link to it; the link is
        returned, for the caller to close once it has seen what came of the packet."""
        data = value if isinstance(value, bytes) else umsgpack.packb(value)
        if not link:
            self.sent.append([name, RNS.Packet(self.to(name), data).send(), time.time()])
            return None
        up = threading.Event()
        opened = RNS.Link(self.to(name), established_callback=lambda link: up.set())
        if not up.wait(NETWORK_BOUND):
            raise TestFailure(f"a link to {self.name}'s {name} did not come up within 5 s")
        time.sleep(DISTANCE)
        RNS.Packet(opened, data).send()
        return opened

    def proofs(self):
        """What came of each packet the rig has sent straight to one of the bridge's addresses, once
        Reticulum at the rig has its proof or has reported none: {the address's name: [how many
        were proved, how many were not]}. Stock RNS keeps a receipt for each packet it sends, gives
        it its own time for the proof, and looks at its receipts once a second."""
        found = {}
        for name, receipt, when in self.sent:
            # UNDOCUMENTED attribute `PacketReceipt.timeout`: the time Reticulum gave this receipt.
            ends = when + (receipt.timeout if receipt else 0.0) + NETWORK_BOUND
            while receipt and receipt.get_status() == RNS.PacketReceipt.SENT and time.time() < ends:
                time.sleep(0.05)
            proved = bool(receipt) and receipt.get_status() == RNS.PacketReceipt.DELIVERED
            if not proved and not (receipt and receipt.get_status() == RNS.PacketReceipt.FAILED):
                raise TestFailure(f"Reticulum at the rig said neither that a packet for {self.name}'s {name} was proved nor that it "
                                  f"was not ({receipt.get_status() if receipt else 'it gave the packet no receipt'})")
            found.setdefault(name, [0, 0])[0 if proved else 1] += 1
        return found

    def pushed(self):
        """Every line of the bridge's file of pushes, in the order it was written."""
        try:
            with open(self.file, encoding="utf-8") as f:
                return [json.loads(line) for line in f if line.endswith("\n")]
        except FileNotFoundError:
            return []

    def wait_pushed(self, count, bound=NETWORK_BOUND):
        """The lines of the file once there are `count` of them; fewer when `bound` has passed first."""
        ends = time.time() + bound
        while len(lines := self.pushed()) < count and time.time() < ends:
            time.sleep(0.02)
        return lines

    # ---- the new form (sections 6.3 and 6.4), as the stand-in gives it to the checks

    def found_by_rig(self):
        self.rig.finds(self.address, f"{self.name}'s rfed.push")

    def files(self, environment):
        return environment if self.kind == "apple" else None

    def register(self, alias, token, environment=None):
        self.environments[token] = environment
        return super().register(alias, token, environment)

    def tokens(self):
        """Every token of the new form the bridge holds: {wake address as hex: [token, environment]}."""
        if self.kind == "apple":
            return {address: [token, environment] for address, token, environment in self.rows("SELECT wake_address, token, env FROM push_tokens")}
        return {address: [token, None] for address, token in self.rows("SELECT wake_address, token FROM push_tokens")}

    def pushes_of(self, lines):
        """The pushes that lines of the file are, each as the stand-in writes a push (token, environment,
        collapse_id, payload) and with its `lines`. At Apple a push for a sandbox token is two lines,
        to the sandbox host and then to the production host, alike but for the host; any other push
        is one line. A push whose hosts are neither has no environment here."""
        pushes, at = [], 0
        while at < len(lines):
            line, take = lines[at], 1
            if self.kind == "apple" and line["host"] == self.SANDBOX and at + 1 < len(lines):
                after = lines[at + 1]
                if (after["host"] == self.PRODUCTION and after["url"] == self.PRODUCTION + line["url"][len(self.SANDBOX):]
                        and all(after[key] == line[key] for key in ("token", "headers", "body"))):
                    take = 2
            mine, at = lines[at:at + take], at + take
            body = json.loads(line["body"])
            if self.kind == "apple":
                environment = {(self.PRODUCTION,): "production", (self.SANDBOX, self.PRODUCTION): "sandbox"}.get(tuple(each["host"] for each in mine))
                pushes.append({"token": line["token"], "environment": environment, "collapse_id": line["headers"].get("apns-collapse-id"),
                               "payload": {"rfed": body.get("rfed")}, "lines": mine})
            else:
                pushes.append({"token": line["token"], "environment": None, "collapse_id": None,
                               "payload": {"rfed": body.get("message", {}).get("data")}, "lines": mine})
        return pushes

    def written(self):
        """Every push in the bridge's file, in the order it was written."""
        return self.pushes_of(self.pushed())

    def wait_push(self, token, bound=NETWORK_BOUND):
        """The next push the bridge writes for `token`: (the push, the data its wake packet carried
        as the bridge read it, the size of that whole packet as it travelled)."""
        whole = 2 if self.kind == "apple" and self.environments.get(token) == "sandbox" else 1
        given, ends = self.given.get(token, 0), time.time() + bound
        while True:
            mine = [push for push in self.written() if push["token"] == token]
            late = time.time() >= ends
            if len(mine) > given and (len(mine[given]["lines"]) == whole or late):
                break
            if late:
                raise TestFailure(f"{self.name} wrote no push for {token!r} within {bound:.1f} s")
            time.sleep(0.02)
        self.given[token] = given + 1
        return (mine[given],) + self.carried(mine[given])

    def carried(self, push):
        """What the wake packet of a push carried as the bridge read it, and the size of that whole
        packet as it travelled: both as the bridge's own log has them."""
        id = push["payload"]["rfed"]["id"]
        about = self.wait_lines(f" id={id} (", 1)
        found = re.search(r"PUSH #(\d+) received  wake_address=[0-9a-f]{32} id=[0-9a-f]{32} \((\d+) bytes in a packet of (\d+)\)", about[0]) if about else None
        if not found:
            raise TestFailure(f"{self.name} did not write that it received the wake with the id {id}")
        packet = self.wait_lines(f"PUSH #{found.group(1)} packet    ", 1)
        if not packet:
            raise TestFailure(f"{self.name} did not write the packet of its wake {found.group(1)}")
        data = bytes.fromhex(packet[0].split("packet    ")[1].strip())
        if len(data) != int(found.group(2)):
            raise TestFailure(f"{self.name} wrote {len(data)} bytes for a wake it said was {found.group(2)} bytes")
        return data, int(found.group(3))

    def no_push(self, token, within=QUIET):
        """True when the bridge writes no push for `token`, beyond those `wait_push` has given, within `within` seconds."""
        time.sleep(within)
        return len([push for push in self.written() if push["token"] == token]) <= self.given.get(token, 0)

    def wait_dropped(self, why, bound=NETWORK_BOUND, **fields):
        """The next line the bridge writes about a wake it sent no push for."""
        text = self.DROPS[why].format(**fields)
        seen = self.dropped.get(text, 0)
        lines = self.wait_lines(text, seen + 1, 0, bound)
        if len(lines) <= seen:
            raise TestFailure(f"{self.name} did not write \"{text}\" within {bound:.1f} s")
        self.dropped[text] = seen + 1
        return lines[seen]
