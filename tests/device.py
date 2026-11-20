"""The test rig: scripted devices on stock RNS, and the node under test.

The orchestrator process holds one Reticulum instance, and every scripted
device lives in it: a device is an identity, and each link it opens to the
node is a `Session`. The node under test is the real program, `python -m
rfed`, started as a child process with a Reticulum instance of its own; the
two are joined by one TCP connection on 127.0.0.1.

A device here does what RFed.md asks of a device, with stock RNS calls only:
it opens a link to the node's `rfed.link`, identifies, sends requests, and
answers the node's pushes on the same link.

Time is moved by ageing: with the node stopped, `Node.age` moves every time in
its store into the past. So the lifetimes of RFed.md section 10 are checked on
the real program, across real restarts, with no test switch in the node.
"""

import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time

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
        harness.check_ports_free([port])
        configdir = os.path.join(log.rundir, "devices", "rns")
        # Its own log shows warnings and errors only; they go to this program's output.
        harness.write_rns_config(configdir, servers=[("devices", port)], loglevel=2)
        RNS.Reticulum(configdir=configdir)
        # Reticulum took SIGINT and SIGTERM for itself. Take them back, so
        # that a run that is stopped still stops its node.
        for number in (signal.SIGINT, signal.SIGTERM):
            signal.signal(number, self._interrupted)
        self.heard = []                     # [time, destination hash, identity, app_data] of every announce
        self.heard_more = threading.Condition()
        RNS.Transport.register_announce_handler(self)

    @staticmethod
    def _interrupted(number, frame):
        raise KeyboardInterrupt()

    aspect_filter = None                    # every announce, whatever its address

    def received_announce(self, destination_hash, announced_identity, app_data):
        with self.heard_more:
            self.heard.append([time.time(), destination_hash, announced_identity, app_data])
            self.heard_more.notify_all()

    def wait_announce(self, after, bound, what="an announce"):
        """The first announce heard beyond the first `after` ones."""
        with self.heard_more:
            if not self.heard_more.wait_for(lambda: len(self.heard) > after, bound):
                raise TestFailure(f"{what} was not heard within {bound:.1f} s")
            return self.heard[after]

    def silent(self, after, within):
        """True when no announce beyond the first `after` is heard within `within` seconds."""
        with self.heard_more:
            return not self.heard_more.wait_for(lambda: len(self.heard) > after, within)


class Node:
    """The node under test: the real program, in a folder of its own."""

    def __init__(self, rig, name, settings=None):
        self.rig = rig
        self.name = name
        self.folder = os.path.join(rig.log.rundir, name)
        self.rnsconfig = os.path.join(self.folder, "rns")
        self.proc = None
        self.hash = None
        self.starts = 0
        self.lines = []                     # everything the program has written, over all its starts
        self.wrote = threading.Condition()
        os.makedirs(self.folder)
        harness.write_rns_config(self.rnsconfig, clients=[("to_devices", rig.port)], loglevel=rig.node_loglevel)
        if settings is not None:            # with none, the node has no settings file and runs on its defaults
            with open(os.path.join(self.folder, "config"), "w", encoding="utf-8") as f:
                f.write(settings)

    def command(self):
        return [sys.executable, "-u", "-m", "rfed", "--config", self.folder, "--rnsconfig", self.rnsconfig]

    def start(self, announces=True):
        """Start the program and wait until it says it is up and, with `announces`, until its
        announce is heard. Returns how many announces had been heard before."""
        before = len(self.rig.heard)
        mark = len(self.lines)
        self.starts += 1
        self.proc = subprocess.Popen(self.command(), cwd=harness.REPO, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     text=True, encoding="utf-8")
        threading.Thread(target=self._read, args=(self.proc, os.path.join(self.folder, f"output-{self.starts}.log")),
                         daemon=True).start()
        self.wait_log("is up", START_BOUND, mark)
        self.up_at = time.time()
        if announces:
            self.hash = self.rig.wait_announce(before, NETWORK_BOUND, f"{self.name}'s announce at its start")[1]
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

    def stop(self):
        """Tell the program to stop (SIGTERM). Returns how it went, in words."""
        if self.proc is None:
            return f"{self.name} was never started"
        if self.proc.poll() is not None:
            return f"{self.name} had exited ({self.proc.returncode})"
        how = harness.stop_process(self.proc)
        return f"{self.name} {how} ({self.proc.returncode})"

    def kill(self):
        """End the program at once (SIGKILL), as a crash or a power cut would."""
        self.proc.kill()
        self.proc.wait()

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


class Device:
    """A scripted device: one identity. Its Device Address is the `lxmf.delivery` address of that identity."""

    def __init__(self, name):
        self.name = name
        self.identity = RNS.Identity()
        self.address = RNS.Destination.hash(self.identity, "lxmf", "delivery")

    def link(self, node, identify=True):
        return Session(self, node, identify)

    def hello(self, node):
        """A new link, identified, with an active hello. Returns (session, the hello's answer)."""
        session = Session(self, node, True)
        return session, session.ask("/hello", [True, None])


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
        return self.answer

    def send(self, path, data=None, on_resource=None):
        pending = Pending(self, path, on_resource)
        if self.link.request(path, data, response_callback=pending._answered, failed_callback=pending._failed,
                             progress_callback=pending._progress) is False:
            raise TestFailure(f"{self.device.name}: {path} could not be sent")
        return pending

    def ask(self, path, data=None, bulk=False):
        return self.send(path, data).wait(bulk)

    def pull(self, channel, bulk=False):
        """One page: (the answer, whether it arrived as a Resource)."""
        pending = self.send("/channel/pull", channel)
        return pending.wait(bulk), pending.as_resource

    def drain(self, channel, bulk=False):
        """Pull until `more` is false. Returns the pages as [items, more, arrived as a Resource]."""
        pages = []
        while not pages or pages[-1][1]:
            answer, as_resource = self.pull(channel, bulk)
            if not (type(answer) is list and len(answer) == 3 and answer[0] is True):
                raise TestFailure(f"{self.device.name}: /channel/pull was answered {harness.brief(answer)}")
            pages.append([answer[1], answer[2], as_resource])
            if len(pages) > 500:
                raise TestFailure(f"{self.device.name}: /channel/pull still says `more` after 500 pages")
        return pages

    def wait_pushes(self, count, bulk=False):
        """The pushes received on this link, once there are `count` of them. They must be there
        within 5 s; a push that moves a lot of data (`bulk`) must keep moving instead."""
        with self.pushed:
            while not self.pushed.wait_for(lambda: len(self.pushes) >= count, 1.0 if bulk else NETWORK_BOUND):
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
