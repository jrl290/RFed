"""The test rig: scripted devices on stock RNS, and the node under test.

The orchestrator process holds one Reticulum instance, and every scripted
device lives in it: a device is an identity, and each link it opens to the
node is a `Session`. The node under test is the real program, `python -m
rfed`, started as a child process with a Reticulum instance of its own; the
two are joined by one TCP connection on 127.0.0.1. A run may start more than
one node (a home node and a backup node, section 7): each is joined to the rig
alone, and the rig runs no transport, so no node hears another.

A device here does what RFed.md asks of a device, with stock RNS calls only:
it opens a link to the node's `rfed.link`, identifies, sends requests, and
answers the node's pushes on the same link. What it sends as LXMF is made by
stock LXMF (`LXMF.LXMessage`), and a Distro's announce by stock RNS.

An `Outsider` is a third Reticulum instance, in a process of its own
(tests/outsider.py), joined to the node alone. It hears what the node sends
into the network, and it runs a stock LXMF client. A `Peer` is a stock LXMF
propagation node, in a process of its own too (tests/peer.py). A `Bridge` is
a stand-in for a push bridge, in a process of its own (tests/bridge.py).

A device is woken through its `Alias` (section 6): the alias hosts the
device's wake address in the rig's Reticulum, where a wake arrives as one
packet, and it opens the wakes that come as pushes through a bridge.

Time is moved by ageing: with the node stopped, `Node.age` moves every time in
its store into the past. So the lifetimes of RFed.md section 10 are checked on
the real program, across real restarts, with no test switch in the node.
"""

import base64
import json
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time

import LXMF
import RNS
from LXMF import LXStamper
from RNS.vendor import umsgpack

import harness
from harness import NETWORK_BOUND, START_BOUND, TestFailure

QUIET = 0.5     # how long a check waits to see that nothing arrives


class Rig:
    """The orchestrator's own Reticulum instance, and what it hears announced."""

    def __init__(self, log, port, node_loglevel=5):
        self.log = log
        self.port = port
        self.node_loglevel = node_loglevel
        self.answers = []                   # (path, answer): every answer a device was given
        harness.check_ports_free([port, port + 1, port + 2])
        configdir = os.path.join(log.rundir, "devices", "rns")
        # Its own log shows warnings and errors only; they go to this program's output.
        harness.write_rns_config(configdir, servers=[("devices", port)], loglevel=2)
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


class Node:
    """The node under test: the real program, in a folder of its own."""

    def __init__(self, rig, name, settings=None, outside=False, loglevel=None):
        self.rig = rig
        self.name = name
        self.outside = rig.port + 1 if outside else None    # where an Outsider joins the node
        self.folder = os.path.join(rig.log.rundir, name)
        self.rnsconfig = os.path.join(self.folder, "rns")
        self.proc = None
        self.ended = None                   # when the program was last seen to have ended
        self.hash = None
        self.starts = 0
        self.lines = []                     # everything the program has written, over all its starts
        self.wrote = threading.Condition()
        os.makedirs(self.folder)
        harness.write_rns_config(self.rnsconfig, servers=[("outside", self.outside)] if outside else [],
                                 clients=[("to_devices", rig.port)], loglevel=loglevel or rig.node_loglevel)
        if settings is not None:            # with none, the node has no settings file and runs on its defaults
            self.write_settings(settings)

    def write_settings(self, settings):
        """Write the node's settings file. The program reads it at its start."""
        with open(os.path.join(self.folder, "config"), "w", encoding="utf-8") as f:
            f.write(settings)

    def command(self):
        return [sys.executable, "-u", "-m", "rfed", "--config", self.folder, "--rnsconfig", self.rnsconfig]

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
        self.proc = subprocess.Popen(self.command(), cwd=harness.REPO, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     text=True, encoding="utf-8")
        self.ended = None
        self.reader = threading.Thread(target=self._read, args=(self.proc, os.path.join(self.folder, f"output-{self.starts}.log")),
                                       daemon=True)
        self.reader.start()
        self.wait_log("is up", START_BOUND, mark)
        self.up_at = time.time()
        if announces:
            # At its first start the node's address is not known yet: it is the next one announced.
            # A run with two nodes starts them one after the other.
            self.hash = self.rig.wait_announce(before, NETWORK_BOUND, f"{self.name}'s announce at its start", of=self.hash)[1]
        return before

    def _read(self, proc, path):
        with open(path, "w", encoding="utf-8") as out:
            for line in proc.stdout:
                out.write(line)
                out.flush()
                with self.wrote:
                    self.lines.append(line)
                    self.wrote.notify_all()
        proc.wait()
        with self.wrote:
            self.wrote.notify_all()

    def wait_log(self, text, bound, mark=0):
        """The first line the program writes, from line `mark` on, that holds `text`."""
        found = []

        def look():
            found[:] = [line for line in self.lines[mark:] if text in line][:1]
            return found or self.proc.poll() is not None
        with self.wrote:
            self.wrote.wait_for(look, bound)
            look()
        if not found:
            ended = f"it exited with {self.proc.returncode}" if self.proc.poll() is not None else "it is still running"
            raise TestFailure(f"{self.name} did not write \"{text}\" within {bound:.1f} s ({ended}); see {self.folder}")
        return found[0]

    def log_lines(self, text, mark=0):
        with self.wrote:
            return [line for line in self.lines[mark:] if text in line]

    def wait_lines(self, text, count, mark=0, bound=NETWORK_BOUND):
        """The lines the program has written, from line `mark` on, that hold `text`, once there are
        `count` of them; fewer when `bound` has passed first."""
        def found():
            return [line for line in self.lines[mark:] if text in line]
        with self.wrote:
            self.wrote.wait_for(lambda: len(found()) >= count, bound)
            return found()

    def learns_path(self, address, mark=0, bound=NETWORK_BOUND):
        """Wait until the node's Reticulum has taken in a path to `address`, from its line `mark` on.
        Reticulum says so in its own log, at its log level 7 (`loglevel` of this node)."""
        return self.wait_log(f"Destination {RNS.prettyhexrep(address)} is now", bound, mark)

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

    def age(self, seconds):
        """Make everything the node keeps `seconds` older."""
        db = self._db()
        with db:
            db.execute("UPDATE devices SET hello = hello - ?", (seconds,))
            db.execute("UPDATE items SET arrived = arrived - ?", (seconds,))
            db.execute("UPDATE queue SET arrived = arrived - ?", (seconds,))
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
        if announce:
            self.rig.announce(self.hosted)
        return self

    def _arrived(self, data, packet):
        # Reticulum has decrypted the packet for the wake address: `data` is what the node packed.
        with self.woken:
            self.packets.append((data, len(packet.raw)))
            self.woken.notify_all()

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
        (`bulk`) must keep moving, with no silence of 5 s (DESIGN_PRINCIPLES.md section 1)."""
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
        self.session.rig.answers.append((self.path, self.answer))
        return self.answer


class Session:
    """One link from a device to the node's `rfed.link` (section 3.1)."""

    def __init__(self, device, node, identify=True):
        self.device = device
        self.rig = node.rig
        self.pushes = []                # [path, data] of every push the node sent on this link
        self.pushed = threading.Condition()
        self.answer = [True]            # what the device answers a push; None: it stays silent
        self.hold = None                # an Event: while it is not set, the device leaves each push unanswered
        self.slowest = 0.0              # the longest any request on this link waited for its answer
        self.up = threading.Event()
        self.closed = threading.Event()
        destination = RNS.Destination(RNS.Identity.recall(node.hash), RNS.Destination.OUT, RNS.Destination.SINGLE, "rfed", "link")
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
            self.pushes.append([path, data])
            self.pushed.notify_all()
        # Stock RNS hands each request to a thread of its own, so a push that is held back holds
        # back nothing else on the link. The answer is the one set when the hold ends.
        hold = self.hold
        if hold is not None:
            hold.wait(NETWORK_BOUND)
        return self.answer

    def send(self, path, data=None, on_resource=None):
        pending = Pending(self, path, on_resource)
        if self.link.request(path, data, response_callback=pending._answered, failed_callback=pending._failed,
                             progress_callback=pending._progress) is False:
            raise TestFailure(f"{self.device.name}: {path} could not be sent")
        return pending

    def ask(self, path, data=None, bulk=False):
        return self.send(path, data).wait(bulk)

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
        """True when no push beyond the first `count` arrives within `within` seconds."""
        with self.pushed:
            return not self.pushed.wait_for(lambda: len(self.pushes) > count, within)

    def wait_closed(self, bound=NETWORK_BOUND):
        return self.closed.wait(bound)

    def close(self):
        self.link.teardown()


# ---- what a device makes (section 4) -----------------------------------------

def channel(name):
    """A channel hash. A node knows a channel as 16 bytes and nothing more."""
    return RNS.Identity.full_hash(name.encode("utf-8"))[:16]


def stamp_value(channel, post, stamp):
    """What a stamp is worth for a post (section 4.2), worked out as a device would."""
    workblock = LXStamper.stamp_workblock(RNS.Identity.full_hash(channel + post), expand_rounds=16)
    return LXStamper.stamp_value(workblock, stamp)


def stamp(channel, post, exactly=None, at_least=None):
    """An LXMF stamp for a post, worth `exactly` so much, or `at_least` so much.

        material  = channel (16 bytes) followed by post
        workblock = LXStamper.stamp_workblock(SHA-256(material), expand_rounds = 16)
    """
    workblock = LXStamper.stamp_workblock(RNS.Identity.full_hash(channel + post), expand_rounds=16)
    while True:
        candidate = os.urandom(32)
        worth = LXStamper.stamp_value(workblock, candidate)
        if worth == exactly or (at_least is not None and worth >= at_least):
            return candidate


def unpack(app_data):
    return umsgpack.unpackb(app_data)


def post_hash(channel, post):
    """The hash a wake names a post by (section 6.3): SHA-256(channel | post), worked out as a device would."""
    return RNS.Identity.full_hash(channel + post)


def wake_id(wake_address, message):
    """The `id` a wake carries through a bridge (section 6.3): the first 16 bytes of SHA-256(wake address | message)."""
    return RNS.Identity.full_hash(wake_address + message)[:16]


# ---- what a device makes (sections 5 and 8) ----------------------------------

MARK = b"rfed.distro.sync"      # the 16 ASCII bytes in front of a Distro Sync message (section 5.5)


def pn_stamp(data, exactly=None, at_least=None):
    """An LXMF propagation stamp for `data`, worth `exactly` so much, or `at_least` so much. `data` is
    a message without its stamp, or for Distro Sync the mark and the message together.

        workblock = LXStamper.stamp_workblock(SHA-256(data), expand_rounds = LXMF's 1000 for a propagation stamp)
    """
    workblock = LXStamper.stamp_workblock(RNS.Identity.full_hash(data), expand_rounds=LXStamper.WORKBLOCK_EXPAND_ROUNDS_PN)
    while True:
        candidate = os.urandom(32)
        worth = LXStamper.stamp_value(workblock, candidate)
        if worth == exactly or (at_least is not None and worth >= at_least):
            return candidate


def pn_stamp_value(data, stamp):
    """What a propagation stamp is worth for `data`, worked out as LXMF does."""
    workblock = LXStamper.stamp_workblock(RNS.Identity.full_hash(data), expand_rounds=LXStamper.WORKBLOCK_EXPAND_ROUNDS_PN)
    return LXStamper.stamp_value(workblock, stamp)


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


# ---- a third instance ----------------------------------------------------------

class Outsider:
    """A third Reticulum instance, in a process of its own, joined to the node and to nothing else.
    It hears what the node sends into the network, and holds a stock LXMF client (tests/outsider.py).
    With `port`, it is joined to whatever listens there instead (a `Peer`)."""

    STOCK_BOUND = 90.0      # LXMF's client works in rounds of 4 seconds and makes its stamps itself: not a network wait

    def __init__(self, rig, node, name, port=None):
        self.name = name
        self.child = harness.Child(rig.log, [sys.executable, "-u", os.path.join(harness.HERE, "outsider.py"), "--name", name,
                                             "--rundir", rig.log.rundir, "--port", str(port or node.outside)], name)
        ready = self.child.wait_event("ready", START_BOUND)
        self.address = bytes.fromhex(ready["address"])      # the client's own lxmf.delivery address
        self.key = bytes.fromhex(ready["key"])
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


class Bridge:
    """A stand-in for a push bridge, in a process of its own (tests/bridge.py), joined to the rig and to
    the node. It files tokens and writes each push to a file; nothing in it talks to Apple or Google.
    With `announces` false it announces nothing, and is known to none until it is asked for."""

    def __init__(self, rig, node, name, announces=True):
        self.rig = rig
        self.name = name
        self.child = harness.Child(rig.log, [sys.executable, "-u", os.path.join(harness.HERE, "bridge.py"), "--name", name,
                                             "--rundir", rig.log.rundir, "--ports", str(rig.port), str(node.outside)]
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

    def ask(self, path, data, alias=None):
        """One request on a new link to the bridge's rfed.push, identified with `alias` when one is given
        (section 6.4). Returns the answer."""
        up, done, got = threading.Event(), threading.Event(), []
        link = RNS.Link(RNS.Destination(RNS.Identity.recall(self.address), RNS.Destination.OUT, RNS.Destination.SINGLE, "rfed", "push"),
                        established_callback=lambda link: up.set())
        if not up.wait(NETWORK_BOUND):
            raise TestFailure(f"a link to {self.name} did not come up within 5 s")
        if alias is not None:
            link.identify(alias.identity)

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

    def wait_push(self, token, bound=NETWORK_BOUND):
        """The next push the bridge writes for `token`: (the push, the data its wake packet carried
        as the bridge read it, the size of that whole packet as it travelled)."""
        event = self.child.wait_event("push", bound, token=token)
        return event["push"], bytes.fromhex(event["data"]), event["packet"]

    def no_push(self, token, within=QUIET):
        return self.child.no_event("push", within, token=token)

    def wait_dropped(self, why, bound=NETWORK_BOUND, **fields):
        return self.child.wait_event("dropped", bound, why=why, **fields)

    def written(self):
        """Every push in the bridge's file, in the order it was written."""
        with open(self.file) as f:
            return [json.loads(line) for line in f]
