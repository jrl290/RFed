"""Today's node and the new node side by side, for a test with today's apps (REPORT.md section 11).

    today's apps ──── the hub ──── today's node ──┬── the new node ──┐
    (a simulator,     (a stock      (the program  │   (this          ├── the rig: a scripted device
     an emulator,      Reticulum,    RFed-rust    │    repository)   │   of the new protocol
     a phone)          transport on) builds)      └──────────────────┘

Everything is on 127.0.0.1, in folders of its own under the run's folder. The
apps are not started from here: they are pointed at the hub's port by hand
(the README says how), and they know one node, today's.

- Today's node runs with the node settings of the template RFed-rust keeps for
  production (`rfed-nas.config`), and with the Reticulum part every real
  old-version node of the checks has (tests/device.py, RealOldNode): two
  interfaces on 127.0.0.1, no transport, no shared instance.
- The hub (tests/hub.py) is the only transport node. An app reaches its node,
  and another app, through it; nothing between the two nodes passes it, and
  nothing between the new node and the scripted device.
- The new node is started on `join`, with one setting beyond its name: it
  lists today's node by its `rfed.node` address (RFed.md section 11). Today's
  node is told nothing: it takes the new node for a peer from the announce it
  hears, as production's settings have it (no listed peers).
- The scripted device makes and reads a channel's posts as today's apps do,
  so that an app can show what it posts, and it can read what an app posts.
  How that is done is described at `channel_identity` and `app_post` below.

`serve` starts today's node and the hub and then does what it is told on a
control port, one JSON line a command. `say` sends one command and prints the
answer:

    side_by_side.py serve --old-node <the program>
    side_by_side.py say status
    side_by_side.py say join                            start the new node beside today's
    side_by_side.py say device                          the scripted device says hello at the new node
    side_by_side.py say subscribe name=public.x
    side_by_side.py say post name=public.x text=hello
    side_by_side.py say wait text=hello bound=30        until a push with that text has arrived
    side_by_side.py say send to=<address> text=hello    an LXMF message, uploaded at the new node
    side_by_side.py say distro                          a Distro the scripted device holds; its key, for an app's own import
    side_by_side.py say old_upload exactly=6            a message for the scripted device, uploaded at today's node with
                                                        a stamp of that worth, as today's apps upload one
    side_by_side.py say pushes                          what the scripted device was sent
    side_by_side.py say pull name=public.x              what the new node holds of the channel
    side_by_side.py say lines who=old text="[sync]"     what a program wrote, with the time each line was read
    side_by_side.py say carried                         what the hub carried
    side_by_side.py say stop

Every command and its answer is written to the run's `events.jsonl`.
"""

import argparse
import json
import os
import signal
import socket
import sys
import threading
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import LXMF
import RNS
from RNS.vendor import umsgpack

import harness
from device import (Device, Distro, Node, RealOldNode, Rig, Session, lxmf_app_data, pn_stamp, pn_stamp_value, post_id,
                    transient_id, upload)
from harness import NETWORK_BOUND, START_BOUND, TestFailure

ROUND_BOUND = 40.0      # the first round with today's node: the node's start, a path request, and the round


class Today(RealOldNode):
    """Today's node: the program RFed-rust builds, with the node settings of the template that
    repository keeps for production (`rfed-nas.config`). The Reticulum part is the rig's, as for
    every real old-version node of the checks: 127.0.0.1 only, no transport, no shared instance,
    and none of the template's interface discovery."""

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
  announce_interval_minutes = 360
  announce_at_start = yes
  lxmf_propagation = yes
  lxmf_propagation_autopeer = yes
{node}
[storage]
  limit_mb = 2000
  channel_transfer_limit_mb = 100
  channel_sync_limit_mb = 1000

[peering]
  from_static_only = no
  peering_cost = 18
  owner_offline_secs = 90
{peering}
[policy.default]
  stamp_cost = 8
  stamp_flexibility = 3
  deferred_queue_limit = 256
  allow_notify_registration = yes
  allow_subscription = yes
  trusted_backup_only = no

[policy.vip]
  stamp_cost = 4
  stamp_flexibility = 2
  deferred_queue_limit = 2048
  allow_notify_registration = yes
  allow_subscription = yes
  trusted_backup_only = no

[vip]
"""


# The new node's settings: its name, and today's node listed by its `rfed.node` address. Every
# other setting is left as it comes, LXMF's among them.
NEW = """[node]
name = new-node

[peering]
static_peers = {old}
from_static_only = no
"""


def clock(at):
    """A time as the report tells it, with the day in front: a test may run past midnight."""
    return time.strftime("%m-%d %H:%M:%S", time.localtime(at)) + f".{int(at % 1 * 1000):03d}"


def local(sockets):
    """Whether every socket lsof names has both its ends on 127.0.0.1."""
    return all(part.startswith("127.0.0.1:") for held in sockets for part in held.split(" ")[0].split("->"))


# ---- a channel and a post, as today's apps have them ----------------------------
#
# Written from the description of the format at the head of LXMF-rust's channel module, with
# stock RNS and LXMF calls:
#
#   - A channel is an identity made from its name: SHA-256(name) is both its X25519 private key
#     and its Ed25519 seed. The 16 bytes a node knows the channel by are that identity's hash.
#   - A post is an LXMF message from the sender to the channel identity's own lxmf.delivery
#     address, signed by the sender as any LXMF message is. It travels without its first 16
#     bytes (that address, which a reader works out from the name), behind the four bytes "RTID"
#     and the sender's 64-byte public key, and encrypted to the channel's identity:
#
#         encrypt_to_channel( "RTID" | sender's key (64) | source (16) | signature (64) | payload )
#
#   - A reader checks that the key gives the source address before it trusts the key, and
#     shows a post only when the signature holds.

def channel_identity(name):
    seed = RNS.Identity.full_hash(name.encode("utf-8"))
    return RNS.Identity.from_bytes(seed + seed)


def lxmf_address(identity):
    return RNS.Destination.hash(identity, "lxmf", "delivery")


def app_post(name, sender, text):
    """(the channel's hash, a post with this text by `sender`, the time LXMF gave the message)."""
    of = channel_identity(name)
    to = RNS.Destination(of, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
    source = RNS.Destination(sender, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
    message = LXMF.LXMessage(to, source, text, "", desired_method=LXMF.LXMessage.PROPAGATED)
    message.pack()
    return of.hash, of.encrypt(b"RTID" + sender.get_public_key() + message.packed[16:]), message.timestamp


def signed_by(sender, to, rest):
    """Whether the LXMF message `rest` (source | signature | payload), addressed to `to`, carries
    `sender`'s signature. LXMF signs the address, the source, the payload, and the SHA-256 of
    those three; a stamp at the end of the payload is not part of what is signed."""
    source, signature, payload = rest[:16], rest[16:80], rest[80:]
    parts = umsgpack.unpackb(payload)
    if len(parts) > 4:
        payload = umsgpack.packb(parts[:4])
    hashed = to + source + payload
    return sender.validate(signature, hashed + RNS.Identity.full_hash(hashed))


def read_post(name, post):
    """Read a post as today's apps do. Returns (what was read, the sender's identity where the
    key gave the source address and the signature held)."""
    of = channel_identity(name)
    to = lxmf_address(of)
    for form, data in (("as it came", post), ("without its last 32 bytes", post[:-32]), ("without its first 16 bytes", post[16:])):
        plain = of.decrypt(data)
        if plain is not None:
            break
    else:
        return {"read": False, "why": "the channel's identity does not open it"}, None
    if plain[:4] != b"RTID" or len(plain) < 4 + 64 + 16 + 64:
        return {"read": False, "why": "what it holds does not begin with RTID and a key", "form": form}, None
    sender = RNS.Identity(create_keys=False)
    sender.load_public_key(plain[4:68])
    rest = plain[68:]
    message = LXMF.LXMessage.unpack_from_bytes(to + rest)
    read = {"read": True, "form": form, "from": rest[:16].hex(), "the key gives the address": lxmf_address(sender) == rest[:16],
            "signed": signed_by(sender, to, rest), "text": message.content.decode("utf-8", "replace"),
            "title": message.title.decode("utf-8", "replace"), "made": message.timestamp, "fields": sorted(message.fields or {})}
    return read, sender if read["the key gives the address"] and read["signed"] else None


class Held(Session):
    """The scripted device's link to the new node, held open: it notes when each push arrived."""

    def __init__(self, bench, device, node):
        self.bench = bench
        super().__init__(device, node)

    def _pushed(self, path, data, request_id, link_id, remote_identity, requested_at):
        self.bench.arrived(time.time(), path, data)
        return super()._pushed(path, data, request_id, link_id, remote_identity, requested_at)


class Bench:
    """What `serve` holds, and what each command does."""

    def __init__(self, log, cleanup, rig, old, hub, apps, control, built):
        self.log, self.cleanup, self.rig, self.old, self.hub = log, cleanup, rig, old, hub
        self.apps, self.control, self.built = apps, control, built
        self.new = None                 # the new node, once it has joined
        self.device = None              # the scripted device
        self.session = None             # its link to the new node
        self.club = None                # the Distro it holds, once it has one
        self.channels = {}              # a channel's hash: its name
        self.known = {}                 # an lxmf.delivery address: the identity whose key a post from it carried
        self.got = []                   # every push the scripted device was sent, as it was read
        self.more = threading.Condition()
        self.stopping = threading.Event()
        self.commands = {"status": self.status, "join": self.join, "device": self.says_hello, "subscribe": self.subscribe,
                         "post": self.post, "send": self.send, "distro": self.shares, "old_upload": self.old_upload,
                         "wait": self.wait, "pushes": self.pushes, "pull": self.pull, "lines": self.lines, "carried": self.carried,
                         "stop": self.stop}

    # ---- the control port ------------------------------------------------------

    def answer(self, connection):
        name, asked = None, {}
        with connection, connection.makefile("rw", encoding="utf-8") as stream:
            try:
                asked = json.loads(stream.readline())
                name = asked.pop("command")
                result = {"ok": True, "answer": self.commands[name](**asked)}
            except TestFailure as e:
                result = {"ok": False, "error": str(e)}
            except Exception as e:
                result = {"ok": False, "error": f"{type(e).__name__}: {e}", "trace": traceback.format_exc()}
            self.log.record({"event": "command", "t": time.time(), "command": name, "asked": asked, **result})
            stream.write(json.dumps(result, default=harness._json_default) + "\n")
            stream.flush()

    # ---- what runs, and where -----------------------------------------------------

    def _says(self, address):
        data = RNS.Identity.recall_app_data(address)
        return umsgpack.unpackb(data) if data is not None else None

    def _lxmf_says(self, identity):
        """What the node last announced for its lxmf.propagation address, as the rig heard it."""
        address = RNS.Destination.hash(identity, "lxmf", "propagation")
        heard = [entry for entry in self.rig.heard_else if entry[1] == address and entry[3] is not None]
        return {"address": address.hex(), "announces heard": len(heard),
                "last": harness.brief(umsgpack.unpackb(heard[-1][3])) if heard else None}

    def status(self):
        old, new = self.old, self.new
        held = {"today's node": old.sockets(), "the hub": harness.sockets(self.hub.proc.pid), "the rig": harness.sockets(os.getpid())}
        told = {
            "run folder": self.log.rundir,
            "today's node": {"built from": self.built, "program": Today.PROGRAM, "started as": old.command()[1:] if old.starts else None,
                             "identity": old.identity.hash.hex(), "rfed.node": old.old.hex(),
                             "rfed.link": RNS.Destination.hash(old.identity, "rfed", "link").hex(),
                             "rfed.node says": harness.brief(old.said()), "lxmf.propagation": self._lxmf_says(old.identity),
                             "listens on": old.listens, "runs": old.proc.poll() is None},
            "the hub": {"apps join 127.0.0.1 port": self.apps, "runs": self.hub.proc.poll() is None},
            "the new node": None,
            "the scripted device": None,
        }
        if new is not None:
            identity = RNS.Identity.recall(new.hash)
            held["the new node"] = harness.sockets(new.proc.pid)
            told["the new node"] = {"rfed.link": new.hash.hex(), "rfed.node": new.old.hex(), "rfed.node says": harness.brief(self._says(new.old)),
                                    "lxmf.propagation": self._lxmf_says(identity), "runs": new.proc.poll() is None}
        if self.device is not None:
            told["the scripted device"] = {"address": self.device.address.hex(),
                                           "link is up": self.session is not None and not self.session.closed.is_set(),
                                           "channels": {X.hex(): name for X, name in self.channels.items()},
                                           "Distro": self.club.address.hex() if self.club is not None else None,
                                           "keys known": [address.hex() for address in self.known], "pushes": len(self.got)}
        told["sockets"] = held
        told["only 127.0.0.1"] = all(local(sockets) for sockets in held.values())
        return told

    def join(self):
        """Start the new node beside today's, listing it. Today's node is told nothing."""
        if self.new is not None:
            raise TestFailure("the new node has joined already")
        old = self.old
        new = Node(self.rig, "new-node", joins=[old], loglevel=6).make_identity()
        new.write_settings(NEW.format(old=old.old.hex()))
        self.cleanup(new.stop)
        started = time.time()
        new.start()
        self.new = new
        line = new.wait_log(f"A round with old-version node {RNS.prettyhexrep(old.old)} worked", ROUND_BOUND)
        worked = new.when(f"A round with old-version node {RNS.prettyhexrep(old.old)} worked")[0]
        taken = old.wait_lines(f"[sync] new peer: {new.old.hex()}", 1, 0, NETWORK_BOUND)
        at = old.when(f"[sync] new peer: {new.old.hex()}")
        return {"started": clock(started), "up": clock(new.up_at), "rfed.link": new.hash.hex(), "rfed.node": new.old.hex(),
                "its first round with today's node": [clock(worked), line.strip()[-160:]],
                "today's node took it for a peer": [clock(at[0]), taken[0].strip()[-120:]] if taken else None,
                "only 127.0.0.1": local(harness.sockets(new.proc.pid))}

    # ---- the scripted device --------------------------------------------------------

    def _link(self):
        if self.new is None:
            raise TestFailure("the new node has not joined: say join first")
        if self.device is None:
            self.device = Device("the scripted device")
        if self.session is None or self.session.closed.is_set():
            self.session = Held(self, self.device, self.new)
            self.hello = self.session.ask("/hello", [True, None])
        return self.session

    def says_hello(self):
        """The scripted device says hello at the new node, on a link it then holds."""
        self._link()
        key = self.device.identity.get_public_key().hex()
        return {"address": self.device.address.hex(), "key": key, "as a link": f"lxma://{self.device.address.hex()}:{key}",
                "hello": harness.brief(self.hello)}

    def subscribe(self, name):
        X = channel_identity(name).hash
        answer = self._link().ask("/channel/subscribe", [X, False])
        self.channels[X] = name
        return {"channel": X.hex(), "name": name, "answer": answer}

    def post(self, name, text):
        """A post as today's apps make it, published at the new node as the new protocol has it."""
        session = self._link()
        X, post, made = app_post(name, self.device.identity, text)
        self.channels.setdefault(X, name)
        at = time.time()
        answer = session.ask("/channel/publish", [X, post, None])
        return {"at": clock(at), "channel": X.hex(), "answer": answer, "id": post_id(X, post).hex(), "bytes": len(post), "made": made}

    def shares(self):
        """A Distro the scripted device holds, as one of a user's devices would: made here and
        registered at the new node, with an announce of its address. The announce holds no
        ratchet: a ratchet is one device's own, and an app given the same Distro would not hold it.
        The Distro's private key is told, so that an app can be given it by its own import."""
        session = self._link()
        if self.club is None:
            self.club = Distro(self.rig, "the shared Distro", ratchets=False)
            self.known[self.club.address] = self.club.identity
        club = self.club
        registered = session.ask("/distro/register", club.registration(self.device))
        announced = session.ask("/distro/announce", club.announce(lxmf_app_data("Side by side")))
        return {"address": club.address.hex(), "private key": club.identity.get_private_key().hex(), "key": club.key.hex(),
                "as a link": f"lxma://{club.address.hex()}:{club.key.hex()}", "registered": registered, "announced": announced,
                "the hello now": harness.brief(session.ask("/hello", [True, None]))}

    def send(self, to, text, worth="13"):
        """An LXMF message for an address whose key is known, uploaded at the new node with a
        propagation stamp worth at least `worth` (the new node's LXMF asks 16, less 8). An app's key is the
        one a post of its own carried: nothing else here has it. The Distro's is the rig's own."""
        session = self._link()
        identity = self.known.get(bytes.fromhex(to))
        if identity is None:
            raise TestFailure(f"no key is known for {to}: it is learnt from a post of that app's, read by the scripted device")
        message = self.device.message_to(identity, text)
        stamp = pn_stamp(message, at_least=int(worth))
        at = time.time()
        answer = session.ask("/propagation/upload", upload(message, stamp))
        return {"at": clock(at), "answer": answer, "id": transient_id(message).hex(), "bytes": len(message),
                "stamp worth": pn_stamp_value(message, stamp)}

    def old_upload(self, text, exactly="6"):
        """An LXMF message for the scripted device, uploaded at today's node on a link to its
        rfed.link as today's apps upload one, with a propagation stamp worth exactly `exactly`.
        Today's node takes a stamp worth its cost 8 less 3. One worth less than the new node asks
        it drops from its LXMF sync to the new node, and its line says what the new node asks."""
        self._link()
        message = self.device.message_to(self.device.identity, text)
        stamp = pn_stamp(message, exactly=int(exactly))
        session = Session(self.device, self.old)
        try:
            at = time.time()
            answer = session.ask("/propagation/upload", upload(message, stamp))
        finally:
            session.link.teardown()
        return {"at": clock(at), "answer": answer, "id": transient_id(message).hex(), "stamp worth": pn_stamp_value(message, stamp)}

    def _message(self, data):
        to = data[:16]
        if to == self.device.address:
            told, plain = {"for": "the device's own address"}, self.device.identity.decrypt(data[16:])
        elif self.club is not None and to == self.club.address:
            told, plain = {"for": "the Distro Address"}, self.club.destination.decrypt(data[16:])
        else:
            return {"read": False, "why": "it is for another address", "for": to.hex()}
        if plain is None:
            return {"read": False, "why": "the identity this device holds for that address does not open it", **told}
        message = LXMF.LXMessage.unpack_from_bytes(to + plain)
        sender = self.known.get(plain[:16])
        return {"read": True, **told, "from": plain[:16].hex(), "text": message.content.decode("utf-8", "replace"),
                "title": message.title.decode("utf-8", "replace"), "made": message.timestamp,
                "fields": {str(key): harness.brief(value) for key, value in (message.fields or {}).items()},
                "signed": signed_by(sender, to, plain) if sender is not None else "the sender's key is not known"}

    def arrived(self, at, path, data):
        """A push at the scripted device: read it, and keep it with the time it arrived."""
        entry = {"at": clock(at), "path": path}
        try:
            if path == "/channel/delivery" and type(data) is list and len(data) == 2:
                X, post = data
                entry.update(kind="post", channel=X.hex(), name=self.channels.get(X), id=post_id(X, post).hex(), bytes=len(post))
                if X in self.channels:
                    read, sender = read_post(self.channels[X], post)
                    entry.update(read)
                    if sender is not None:
                        self.known[bytes.fromhex(read["from"])] = sender
                        entry["its own"] = read["from"] == self.device.address.hex()
            elif path == "/lxmf/delivery" and type(data) is bytes:
                entry.update(kind="message", id=transient_id(data).hex(), bytes=len(data))
                entry.update(self._message(data))
            else:
                entry.update(kind="other", data=harness.brief(data))
        except Exception as e:
            entry.update(read=False, why=f"{type(e).__name__}: {e}")
        with self.more:
            self.got.append(entry)
            self.more.notify_all()
        self.log.record({"event": "push", "t": at, **entry})

    def wait(self, text, bound="30", kind=None):
        """Until a push that reads as `text` has arrived, `bound` seconds at most."""
        def found():
            return [entry for entry in self.got if entry.get("text") == text and kind in (None, entry.get("kind"))]
        asked = time.time()
        with self.more:
            self.more.wait_for(found, float(bound))
            hits = list(found())
        return {"asked": clock(asked), "answered": clock(time.time()), "arrived": bool(hits), "times": len(hits), "pushes": hits}

    def pushes(self, text=None, last="20"):
        with self.more:
            return [entry for entry in self.got if text is None or entry.get("text") == text][-int(last):]

    def pull(self, name):
        """What the new node holds of a channel, pulled by the scripted device and read."""
        X = channel_identity(name).hash
        pages = self._link().drain(X)
        read = []
        for items, _, _ in pages:
            for item in items:
                read.append(read_post(name, item)[0] if type(item) is bytes else {"read": False, "item": harness.brief(item)})
        return {"channel": X.hex(), "pages": len(pages), "posts": read}

    # ---- what the programs wrote --------------------------------------------------

    def lines(self, who, text, after=None, last="40"):
        """The lines a program wrote that hold `text`, each with the time the rig read it; with
        `after`, a time as `clock` writes it (MM-DD HH:MM:SS), those read since then."""
        if who == "hub":
            with open(self.hub.stderr_path, encoding="utf-8", errors="replace") as f:
                return [line.rstrip()[:400] for line in f if text in line][-int(last):]
        node = {"old": self.old, "new": self.new}[who]
        if node is None:
            raise TestFailure("the new node has not joined")
        with node.wrote:
            pairs = [(clock(at), line.rstrip()[:400]) for line, at in zip(node.lines, node.times) if text in line]
        return [pair for pair in pairs if after is None or pair[0] >= after][-int(last):]

    def carried(self):
        return self.hub.request("told")

    def stop(self):
        self.stopping.set()
        socket.create_connection(("127.0.0.1", self.control)).close()      # the loop that takes commands sees it at once
        return "stopping"


def serve(args):
    if args.old_node:
        Today.PROGRAM = args.old_node
    signal.signal(signal.SIGHUP, signal.SIG_IGN)        # the terminal it was started from may go; `stop` ends it

    def body(log, c, cleanup):
        built = Today.built()
        c.check("11", f"today's node is built on this machine, at {Today.PROGRAM}", built is not None, built)
        if built is None:
            return
        apps, control = args.port + 5, args.port + 10
        harness.check_ports_free([apps, control])
        rig = Rig(log, args.port, node_loglevel=6)
        old = Today(rig, "old-node", listens=0)
        cleanup(old.stop)
        old.start("--announce-interval", str(args.announce_minutes))
        hub = harness.Child(log, [sys.executable, "-u", os.path.join(harness.HERE, "hub.py"), "--config", os.path.join(log.rundir, "hub", "rns"),
                                  "--apps", str(apps), "--node", str(old.listens)], "hub")
        cleanup(lambda: f"hub {hub.stop()}")
        hub.wait_event("ready", START_BOUND)
        bench = Bench(log, cleanup, rig, old, hub, apps, control, built)
        listener = socket.create_server(("127.0.0.1", control))
        cleanup(lambda: listener.close() or "the control port is closed")
        status = bench.status()
        c.check("11", f"today's node ({built}), the hub and the rig run, each in a folder of its own under the run's folder, and hold no "
                      "socket but on 127.0.0.1", status["only 127.0.0.1"] and status["today's node"]["runs"] and status["the hub"]["runs"],
                status["sockets"])
        log.note(f"today's node {old.identity.hash.hex()} is up (rfed.node {old.old.hex()}); the apps join 127.0.0.1:{apps}; "
                 f"commands on 127.0.0.1:{control}")
        while True:
            connection, _ = listener.accept()
            if bench.stopping.is_set():
                connection.close()
                break
            threading.Thread(target=bench.answer, args=(connection,), daemon=True).start()
        status = bench.status()
        c.check("11", "at the end every program of the run still holds no socket but on 127.0.0.1", status["only 127.0.0.1"], status["sockets"])
        log.record({"event": "status at the end", "t": time.time(), "status": status, "carried": bench.carried()})

    return harness.run("side-by-side", body)


def say(args):
    asked = {"command": args.command}
    for pair in args.fields:
        key, _, value = pair.partition("=")
        asked[key] = value
    with socket.create_connection(("127.0.0.1", args.port + 10)) as connection, connection.makefile("rw", encoding="utf-8") as stream:
        stream.write(json.dumps(asked) + "\n")
        stream.flush()
        answer = json.loads(stream.readline())
    print(json.dumps(answer["answer"] if answer.get("ok") else answer, indent=1, ensure_ascii=False))
    return 0 if answer.get("ok") else 1


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--port", type=int, default=47300, help="the first of the run's ports on 127.0.0.1 (it uses this one to +10)")
    sub = p.add_subparsers(dest="what", required=True)
    s = sub.add_parser("serve")
    s.add_argument("--old-node", help="today's node: the program RFed-rust built (default: RFED_OLD_NODE, or the build beside this repository)")
    s.add_argument("--announce-minutes", type=float, default=2.0,
                   help="how often today's node announces. Production's template has 360; the new node peers with it for LXMF only "
                        "when it hears one of its announces, so the test does not wait six hours for the next")
    q = sub.add_parser("say")
    q.add_argument("command")
    q.add_argument("fields", nargs="*", help="name=value")
    args = p.parse_args()
    sys.exit(serve(args) if args.what == "serve" else say(args))


if __name__ == "__main__":
    main()
