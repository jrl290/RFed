"""What the node leans on in stock RNS, tried on stock RNS.

The node's rules for live delivery and for pulled pages (RFed.md sections 3.1,
3.4 and 3.5) rest on how Reticulum's link requests behave. This program tries
each of those behaviours between two stock Reticulum instances, with no RFed
code in between. Run it after any RNS update: a check that fails here names
the part of rfed/link.py that has to be looked at again.

    python tests/stock.py [--base-port N]

The near end (this process) plays a device. The far end (a child process)
plays a node: it holds a destination, answers requests, and sends requests
back on the link the device opened.

The last part tries what the node's wakes lean on (section 6.3): how Reticulum
encrypts a packet to a single destination, what it does with a packet it has
no path for, and how a path and a key are asked of the network. Then what a
wake's proof and its three tries lean on: the receipt Reticulum keeps of a
packet and its two calls on it, the time it gives a proof, and a path that is
dropped and asked afresh. There the near end hosts the wake addresses and a
push bridge's address, and the far end sends what a node would send. A check
that fails there names rfed/wakes.py.

The part after it tries what node peer sync leans on (section 9): an answer of
megabytes sent as a Resource, what the asking end is told when such an answer
fails on a link that stays up, and how a link to a host that no longer answers
ends. Then a request whose data needs a Resource, as a large /node/offer does:
that its data arrives whole, and what the asking end is told when such a
request is answered late, or never. That differs between a request Reticulum
sends as one Resource and one it sends as more than one, and both are tried.

The last part tries what a hand-over leans on (section 9.2): a Resource that
comes with no request, sent from an open file, of 0.1 MB up to the 100 MB one
hand-over may carry. That it arrives whole and the sender is told so; what the
accepting end is asked, and how often; what the sender is told when the other
end does not accept the Resource, says nothing to it, or closes the link in
the middle of it; that the sender is told before the receiving program has
looked at the data; and what Reticulum's own compression costs. A check that
fails in these two parts names rfed/peers.py.
"""

import argparse
import hashlib
import os
import queue
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness
from harness import NETWORK_BOUND, START_BOUND, TestFailure

APP, ASPECT = "rfedtest", "far"


# --------------------------------------------------------------------------
# The far end: a child process that plays the node
# --------------------------------------------------------------------------

def far_main(args):
    import RNS
    from RNS.vendor import umsgpack

    events = harness.Events("far")       # from here on, whatever prints (Reticulum's log too) goes to stderr, a file
    RNS.Reticulum(configdir=os.path.join(args.rundir, "far", "rns"))
    identity = RNS.Identity()
    destination = RNS.Destination(identity, RNS.Destination.IN, RNS.Destination.SINGLE, APP, ASPECT)
    links = {}
    order = []
    gates = {}

    def established(link):
        links[link.link_id] = link      # `link_id`: an attribute RNS does not document, and the one name a handler is given a link by
        link.set_link_closed_callback(lambda l: events.emit("link_closed", link=l.link_id))
        link.set_remote_identified_callback(lambda l, i: events.emit("identified", link=l.link_id, identity=i.hash))
        events.emit("link_established", link=link.link_id)
    destination.set_link_established_callback(established)

    def who(path, data, request_id, link_id, remote_identity, requested_at):
        return [True, remote_identity.hash if remote_identity else None]

    def echo(path, data, request_id, link_id, remote_identity, requested_at):
        return [True, data]

    def silent(path, data, request_id, link_id, remote_identity, requested_at):
        events.emit("silent_seen", link=link_id)
        return None

    def in_order(path, data, request_id, link_id, remote_identity, requested_at):
        order.append(data)
        return [True]

    def page(path, data, request_id, link_id, remote_identity, requested_at):
        # The node's own way of answering a pull (section 3.5): the answer goes
        # as a Resource whatever its size, and its conclusion is reported.
        if data and data.get("gate"):
            gate = gates.setdefault(data["gate"], threading.Event())
            events.emit("page_waiting", gate=data["gate"])
            gate.wait()
        started = time.time()
        items, digest, withdraw_at = (data or {}).get("items", []), None, (data or {}).get("withdraw_at")
        if data and data.get("make"):       # one item of that many bytes, made here
            items = [os.urandom(data["make"])]
            digest = RNS.Identity.full_hash(items[0])
        withdrawn = threading.Event()

        def concluded(resource):
            # `total_segments`: an attribute RNS does not document; how many Resources the answer was split into.
            events.emit("page_concluded", status=resource.status, complete=resource.status == RNS.Resource.COMPLETE,
                        seconds=time.time() - started, tag=(data or {}).get("tag"), segments=resource.total_segments,
                        digest=digest)

        def progress(resource):
            # An answer that fails part way: the far end withdraws its own Resource once that share of it has left.
            if resource.get_progress() >= withdraw_at and not withdrawn.is_set():
                withdrawn.set()
                threading.Thread(target=resource.cancel, daemon=True).start()
        packed = umsgpack.packb([request_id, [True, items, False]])
        RNS.Resource(packed, links[link_id], callback=concluded, progress_callback=progress if withdraw_at is not None else None,
                     request_id=request_id, is_response=True, auto_compress=False)
        return None

    def digest(path, data, request_id, link_id, remote_identity, requested_at):
        # What a node's hand-over leans on (section 9.2): the data of a request, megabytes of it.
        whole = type(data) is bytes
        events.emit("request_seen", size=len(data) if whole else None, digest=RNS.Identity.full_hash(data) if whole else None,
                    seconds=time.time() - requested_at)
        return [True, len(data) if whole else None]

    def late(path, data, request_id, link_id, remote_identity, requested_at):
        # An answer that takes longer to make than Reticulum waits for one. `data` is [seconds, padding].
        time.sleep(data[0])
        events.emit("late_answered", seconds=time.time() - requested_at, size=len(data[1]))
        return [True, "late"]

    for path, generator in (("/who", who), ("/echo", echo), ("/silent", silent), ("/order", in_order), ("/page", page),
                            ("/digest", digest), ("/late", late)):
        destination.register_request_handler(path, generator, allow=RNS.Destination.ALLOW_ALL)

    def push(link, path, data, tag, hook=False):
        started = time.time()

        def answered(receipt):
            events.emit("push_answered", tag=tag, response=receipt.get_response(), seconds=time.time() - started)

        def failed(receipt):
            events.emit("push_failed", tag=tag, seconds=time.time() - started)
        try:
            receipt = links[bytes.fromhex(link)].request(path, bytes.fromhex(data) if isinstance(data, str) else data,
                                                         response_callback=answered, failed_callback=failed)
            if hook and receipt is not False and receipt.packet_receipt is not None:
                # What rfed/link.py does, for a request that left in one packet.
                receipt.packet_receipt.set_timeout_callback(
                    lambda packet_receipt: events.emit("push_timed_out", tag=tag, seconds=time.time() - started))
            return {"sent": receipt is not False, "kind": type(receipt).__name__,
                    "one_packet": receipt is not False and receipt.packet_receipt is not None}
        except Exception as e:
            return {"sent": False, "raised": f"{type(e).__name__}: {e}"}

    def teardown(link):
        links[bytes.fromhex(link)].teardown()
        return True

    def take_order():
        taken = list(order)
        order.clear()
        return taken

    def open_gate(gate):
        gates.setdefault(gate, threading.Event()).set()
        return True

    def announce():
        destination.announce(app_data=b"far")
        return True

    # ---- what a node does for a wake (section 6.3)
    class Heard:
        aspect_filter = None
        receive_path_responses = True       # an announce that answers a path request is told too

        def received_announce(self, destination_hash, announced_identity, app_data):
            events.emit("heard", address=destination_hash)
    RNS.Transport.register_announce_handler(Heard())

    def holder_of(key):
        identity = RNS.Identity(create_keys=False)
        identity.load_public_key(bytes.fromhex(key))
        return identity

    def path(address):
        address = bytes.fromhex(address)
        return {"path": RNS.Transport.has_path(address), "key": RNS.Identity.recall(address) is not None}

    def ask_path(address):
        RNS.Transport.request_path(bytes.fromhex(address))
        return True

    def packet(aspects, data, key=None, address=None):
        # To a key the far end was given (an alias), or to an address whose key Reticulum recalls (a bridge).
        identity = holder_of(key) if key else RNS.Identity.recall(bytes.fromhex(address))
        to = RNS.Destination(identity, RNS.Destination.OUT, RNS.Destination.SINGLE, *aspects)
        sent = RNS.Packet(to, bytes.fromhex(data), create_receipt=False).send()
        return {"sent": sent is not False, "returned": repr(sent), "to": to.hash}

    def seal(key, data, aspects=None):
        # With aspects: as Reticulum encrypts a packet to that destination. Without: to the key alone.
        if aspects:
            to = RNS.Destination(holder_of(key), RNS.Destination.OUT, RNS.Destination.SINGLE, *aspects)
            return to.encrypt(bytes.fromhex(data))
        return holder_of(key).encrypt(bytes.fromhex(data))

    def limits():
        return {"encrypted_mdu": RNS.Packet.ENCRYPTED_MDU, "mtu": RNS.Reticulum.MTU}

    # ---- a wake's proof and its tries (section 6.3)
    def proved_packet(aspects, data, key):
        # As `packet`, with Reticulum's receipt kept, as a node keeps it for a wake: its two calls
        # are told as they come. Reticulum makes the first once it has checked the proof.
        to = RNS.Destination(holder_of(key), RNS.Destination.OUT, RNS.Destination.SINGLE, *aspects)
        left = time.time()
        receipt = RNS.Packet(to, bytes.fromhex(data)).send()
        if not receipt:
            return {"sent": False}
        receipt.set_delivery_callback(lambda receipt: events.emit("proof", to=to.hash, came=True, after=time.time() - left))
        receipt.set_timeout_callback(lambda receipt: events.emit("proof", to=to.hash, came=False, after=time.time() - left))
        # UNDOCUMENTED attribute `PacketReceipt.timeout`: the time Reticulum gave this receipt for its proof.
        return {"sent": True, "given": receipt.timeout, "to": to.hash}

    def own_times(address):
        # Reticulum's own times, as a node takes them. UNDOCUMENTED constants `Packet.TIMEOUT_PER_HOP`
        # and `Transport.PATH_REQUEST_TIMEOUT`.
        own, address = RNS.Reticulum.get_instance(), bytes.fromhex(address)
        return {"first_hop": own.get_first_hop_timeout(address), "each_hop": RNS.Packet.TIMEOUT_PER_HOP, "hops": RNS.Transport.hops_to(address),
                "path_request": RNS.Transport.PATH_REQUEST_TIMEOUT, "medium": own.get_medium_path_timeout()}

    def drop(address):
        # What a node does after a wake's first failure. UNDOCUMENTED method `Reticulum.drop_path`,
        # which `rnpath -d` calls. Then: how long Reticulum still says that it has the path.
        address = bytes.fromhex(address)
        said = RNS.Reticulum.get_instance().drop_path(address)
        still, started = RNS.Transport.has_path(address), time.time()
        while RNS.Transport.has_path(address) and time.time() < started + NETWORK_BOUND:
            time.sleep(0.002)
        return {"said": said, "still": still, "gone": not RNS.Transport.has_path(address), "after": time.time() - started}

    # ---- a host that stops answering (section 9.1: a peer that has stopped)
    gone = RNS.Destination(RNS.Identity(), RNS.Destination.IN, RNS.Destination.SINGLE, APP, "gone")

    def announce_gone():
        gone.announce()
        return gone.hash

    def stop_answering():
        gone.accepts_links(False)       # a link request for it is left unanswered from now on
        return True

    # ---- a Resource that comes with no request (section 9.2: a hand-over)
    def resources(link, mode, seconds=0.0, piece=1):
        """How the far end treats a Resource that comes with no request on that link, from now on:

            accept   it accepts each, and reports what Reticulum then hands it
            reject   it is asked, and says no
            ignore   it is not asked: Reticulum's own setting for a link, which says nothing
            close    it accepts, and closes the link as piece number `piece` of the Resource begins
            slow     it accepts, and its own callback takes `seconds` before it looks at the data
        """
        its = links[bytes.fromhex(link)]

        def advertised(advertisement):
            # RNS documents four getters for what it hands this callback: the two sizes, the parts, and
            # whether it is compressed. `get_segments` it has too. `i` (which piece of how many this
            # advertisement is for) is an attribute RNS does not document.
            events.emit("resource_advertised", link=its.link_id, accepted=mode != "reject", data_size=advertisement.get_data_size(),
                        transfer_size=advertisement.get_transfer_size(), parts=advertisement.get_parts(),
                        compressed=advertisement.is_compressed(), segments=advertisement.get_segments(), piece=advertisement.i)
            return mode != "reject"

        begun = [0]             # how many pieces have begun. The pieces themselves are not kept: each holds what it carried

        def started(resource):
            # Reticulum calls this once for each piece, when it has accepted that piece and before it asks for
            # the piece's first parts. The link is closed inside the call, so that the piece is on its way and
            # cannot be over first. (Closed between two pieces, with none on its way, Reticulum has no Resource
            # to give up at this end, and tells the program nothing: seen when this check closed the link from
            # a thread of its own.)
            begun[0] += 1
            if mode == "close" and begun[0] == piece:
                events.emit("resource_closing", link=its.link_id, progress=resource.get_progress(), piece=begun[0])
                its.teardown()

        def concluded(resource):
            called = time.time()
            complete = resource.status == RNS.Resource.COMPLETE
            if complete and mode == "slow":
                events.emit("resource_in_hand", link=its.link_id)
                time.sleep(seconds)
            size = digest = None
            if complete:
                # What RNS's Filetransfer example reads: `data` is an open file. It is read a megabyte at a time.
                hasher, size = hashlib.sha256(), 0
                for chunk in iter(lambda: resource.data.read(1 << 20), b""):
                    hasher.update(chunk)
                    size += len(chunk)
                digest = hasher.digest()
            # `total_segments`: an attribute RNS does not document. A Resource that did not arrive has no
            # `data` at all in RNS 1.5.2: reading it there raises AttributeError, which RNS logs as an error
            # in this callback. So the status is looked at first, as RNS's Filetransfer example does.
            events.emit("resource_concluded", link=its.link_id, complete=complete, status=resource.status, size=size, digest=digest,
                        a_file=complete and hasattr(resource.data, "read"), has_data=hasattr(resource, "data"),
                        segments=resource.total_segments, seconds=time.time() - called, thread=threading.get_ident())

        its.set_resource_strategy(RNS.Link.ACCEPT_NONE if mode == "ignore" else RNS.Link.ACCEPT_APP)
        its.set_resource_callback(advertised)
        its.set_resource_started_callback(started)
        its.set_resource_concluded_callback(concluded)
        return True

    events.emit("ready", destination=destination.hash)
    harness.serve_commands(events, {"proved_packet": proved_packet, "own_times": own_times, "drop": drop,
                                    "push": push, "teardown": teardown, "take_order": take_order,
                                    "open_gate": open_gate, "announce": announce, "path": path,
                                    "ask_path": ask_path, "packet": packet, "seal": seal, "limits": limits,
                                    "announce_gone": announce_gone, "stop_answering": stop_answering, "resources": resources})
    os._exit(0)


# --------------------------------------------------------------------------
# The near end: this process plays a device and holds the checks
# --------------------------------------------------------------------------

class Near:
    """One link from a device to the far end, with blocking helpers for the checks."""

    def __init__(self, RNS, far_hash, identity=None, handlers=None):
        self.RNS = RNS
        far_identity = RNS.Identity.recall(far_hash)
        self.destination = RNS.Destination(far_identity, RNS.Destination.OUT, RNS.Destination.SINGLE, APP, ASPECT)
        for path, generator in (handlers or {}).items():
            self.destination.register_request_handler(path, generator, allow=RNS.Destination.ALLOW_ALL)
        self.up = threading.Event()
        self.closed = threading.Event()
        self.closed_at = None
        self.link = RNS.Link(self.destination, established_callback=lambda l: self.up.set(), closed_callback=self._closed)
        if not self.up.wait(NETWORK_BOUND):
            raise TestFailure("the link to the far end did not come up within 5 s")
        if identity:
            self.link.identify(identity)

    def _closed(self, link):
        self.closed_at = time.time()
        self.closed.set()

    def send(self, path, data=None):
        """Send a request; return (done event, result dict)."""
        done, result = threading.Event(), {"sent_at": time.time()}

        def answered(receipt):
            result.update(answer=receipt.get_response(), seconds=time.time() - result["sent_at"])
            done.set()

        def failed(receipt):
            result.update(failed=True, seconds=time.time() - result["sent_at"])
            done.set()
        result["receipt"] = self.link.request(path, data, response_callback=answered, failed_callback=failed)
        return done, result

    def ask(self, path, data=None, bound=NETWORK_BOUND):
        done, result = self.send(path, data)
        if not done.wait(bound):
            raise TestFailure(f"no answer to {path} within {bound} s")
        return result

    def hand(self, size, **how):
        """Send `size` random bytes as one Resource with no request, from an open file, as a node
        hands items to a peer (rfed/peers.py). Returns (done event, what the sender was told).
        `how` goes to RNS.Resource: nothing, or auto_compress=False."""
        RNS = self.RNS
        source, hasher, left = tempfile.TemporaryFile(), hashlib.sha256(), size
        while left:
            chunk = os.urandom(min(left, 1 << 20))
            source.write(chunk)
            hasher.update(chunk)
            left -= len(chunk)
        source.flush()
        source.seek(0)
        done, told = threading.Event(), {"digest": hasher.hexdigest(), "moved": [time.time()], "size": size}

        def concluded(resource):
            # `total_segments`, and the statuses other than COMPLETE: RNS does not document them.
            told.update(complete=resource.status == RNS.Resource.COMPLETE, status=resource.status,
                        rejected=resource.status == RNS.Resource.REJECTED, seconds=time.time() - told["moved"][0],
                        at=time.time(), segments=resource.total_segments)
            done.set()
        RNS.Resource(source, self.link, callback=concluded, progress_callback=lambda resource: told["moved"].append(time.time()), **how)
        return done, told

    def far_treats(self, far, mode, **more):
        """Tell the far end how to treat a Resource that comes with no request on this link."""
        far.request("resources", link=self.link.link_id.hex(), mode=mode, **more)


def body(args):
    def run_body(log, checks, cleanup):
        import RNS
        port = args.base_port
        harness.check_ports_free([port])
        # The near end's own log shows warnings and errors only; they go to this program's output.
        harness.write_rns_config(os.path.join(log.rundir, "near", "rns"), servers=[("near", port)], loglevel=2)
        harness.write_rns_config(os.path.join(log.rundir, "far", "rns"), clients=[("to_near", port)], loglevel=args.loglevel)
        RNS.Reticulum(configdir=os.path.join(log.rundir, "near", "rns"))

        heard = threading.Event()

        class Heard:
            aspect_filter = f"{APP}.{ASPECT}"

            def received_announce(self, destination_hash, announced_identity, app_data):
                heard.set()
        RNS.Transport.register_announce_handler(Heard())

        far = harness.Child(log, [sys.executable, os.path.abspath(__file__), "--role", "far", "--rundir", log.rundir], "far")
        cleanup(far.stop)
        far_hash = bytes.fromhex(far.wait_event("ready", START_BOUND)["destination"])
        # The far end's TCP client connected while its Reticulum started, so one
        # announce is enough.
        far.request("announce")
        if not heard.wait(NETWORK_BOUND):
            raise TestFailure("the far end's announce was not heard within 5 s")
        log.note(f"far end {far_hash.hex()} heard; RNS {RNS.__version__}")

        me = RNS.Identity()

        # ---- 3.1: the identify is taken in before a request sent right after it
        seen = []
        for _ in range(30):
            near = Near(RNS, far_hash, identity=me)
            seen.append(near.ask("/who")["answer"])
            near.link.teardown()
        checks.check("3.1", "a request sent right after the identify finds the caller known, 30 links out of 30",
                     all(a == [True, me.hash] for a in seen), f"{sum(a == [True, me.hash] for a in seen)} of 30")

        near = Near(RNS, far_hash)
        checks.equal("3.1", "a request on a link with no identify finds no caller", near.ask("/who")["answer"], [True, None])
        near.link.teardown()

        # ---- 3.1 rule 4: are a link's requests handled in the order they arrive?
        near = Near(RNS, far_hash, identity=me)
        link_id = near.link.link_id
        far.wait_event("identified", link=link_id.hex())
        rounds, late = 20, 0
        for _ in range(rounds):
            pending = [near.send("/order", n) for n in range(25)]
            for done, _ in pending:
                if not done.wait(NETWORK_BOUND):
                    raise TestFailure("an /order request was not answered within 5 s")
            if far.request("take_order") != list(range(25)):
                late += 1
        checks.note("3.1", "25 requests sent back to back on one link",
                    f"handled out of their order in {late} of {rounds} rounds: RNS starts a thread for each request")

        # ---- 3.5: an answer sent as a Resource whatever its size, and its proof
        result = near.ask("/page", {"items": [b"a", b"bc"], "tag": "small"})
        checks.equal("3.5", "a small answer sent as a Resource reaches the requester whole",
                     result.get("answer"), [True, [b"a", b"bc"], False])
        ev = far.wait_event("page_concluded", tag="small")
        checks.check("3.5", "the sender is told when the requester has proven it", ev["complete"], ev)
        big = [os.urandom(40000) for _ in range(5)]
        result = near.ask("/page", {"items": big, "tag": "big"})
        ev = far.wait_event("page_concluded", tag="big")
        checks.check("3.5", "a 200 kB answer the same way", result.get("answer") == [True, big, False] and ev["complete"], ev)

        # ---- 3.5: a page that is not proven
        done, result = near.send("/page", {"items": [b"lost"], "tag": "unproven", "gate": "g1"})
        far.wait_event("page_waiting", gate="g1")
        near.link.teardown()
        far.wait_event("link_closed", link=link_id.hex())
        far.request("open_gate", gate="g1")
        ev = far.wait_event("page_concluded", tag="unproven")
        checks.check("3.5", "a page whose link has closed concludes as not proven, at once",
                     not ev["complete"] and ev["seconds"] < 1.0, ev)

        # ---- 3.4: a request from the far end to the device, on the device's link
        pushed = []

        def delivery(path, data, request_id, link_id, remote_identity, requested_at):
            pushed.append(data)
            return [True]

        def mute(path, data, request_id, link_id, remote_identity, requested_at):
            pushed.append(("mute", data))
            return None
        near = Near(RNS, far_hash, identity=me, handlers={"/delivery": delivery, "/mute": mute})
        link_hex = near.link.link_id.hex()
        far.wait_event("link_established", link=link_hex)
        sent = far.request("push", link=link_hex, path="/delivery", data=b"small".hex(), tag="p1")
        ev = far.wait_event("push_answered", tag="p1")
        checks.check("3.4", "the far end's request on the device's link is answered [true]",
                     sent["sent"] and ev["response"] == [True] and pushed == [b"small"], f"{sent} {ev}")
        blob = os.urandom(60000)
        far.request("push", link=link_hex, path="/delivery", data=blob.hex(), tag="p2")
        ev = far.wait_event("push_answered", tag="p2")
        checks.check("3.4", "a 60 kB request (sent as a Resource) the same way", ev["response"] == [True] and pushed[-1] == blob, ev)

        # ---- 3.4: no answer within Reticulum's own request timeout
        # Two requests that are never answered, each in one packet: one left to
        # Reticulum's own failed callback, one with the hook rfed/link.py sets.
        far.request("push", link=link_hex, path="/mute", data=b"x".hex(), tag="p3")
        sent = far.request("push", link=link_hex, path="/mute", data=b"x2".hex(), tag="p3-hooked", hook=True)
        ev = far.wait_event("push_timed_out", 20.0, tag="p3-hooked")
        checks.check("3.4", "a request in one packet that is never answered: its packet receipt times out at Reticulum's own "
                            "request timeout (11.25 s and six round trips), which is where rfed/link.py takes \"no answer\" from",
                     sent["one_packet"] and 11.0 <= ev["seconds"] <= 13.5, f"{sent} {ev}")
        if far.no_event("push_failed", 3.0, tag="p3"):
            checks.note("3.4", "the same request, left to Reticulum's failed callback",
                        "not reported failed: RNS reports it only for a request sent as a Resource. That is why the hook is there")
        else:
            checks.note("3.4", "the same request, left to Reticulum's failed callback",
                        "reported failed: RNS now reports it, and the hook in rfed/link.py can go")

        # ---- 3.4: the link closing first
        far.request("push", link=link_hex, path="/mute", data=b"y".hex(), tag="p4")
        time.sleep(0.2)
        near.link.teardown()
        ev = far.wait_event("link_closed", link=link_hex)
        closed_at = ev["t"]
        try:
            ev = far.wait_event("push_failed", 20.0, tag="p4")
            checks.note("3.4", "a request pending when its link closes", f"reported failed {ev['t'] - closed_at:.2f} s after the close")
        except TestFailure:
            checks.note("3.4", "a request pending when its link closes", "NOT reported failed within 20 s of the close")
        sent = far.request("push", link=link_hex, path="/delivery", data=b"z".hex(), tag="p5")
        checks.note("3.4", "a request on a link that has closed", str(sent))

        # ---- 3.2: the far end closing a link
        near = Near(RNS, far_hash, identity=me)
        far.wait_event("link_established", link=near.link.link_id.hex())
        started = time.time()
        far.request("teardown", link=near.link.link_id.hex())
        told = near.closed.wait(NETWORK_BOUND)
        checks.check("3.2", "a link the far end closes is reported closed at the device", told, f"{time.time() - started:.3f} s")

        # ---- 6.3: what the node's wakes lean on
        from RNS.vendor import umsgpack
        IN, SINGLE = RNS.Destination.IN, RNS.Destination.SINGLE

        told = []       # when each address of the near end's was made

        def host(name, aspect, ratchets=False, announce=True):
            """An address of the near end's own, with what arrives at it. Reticulum counts the
            announces that arrive on an interface, path responses too. From the third on, where
            they have come at more than 3 a second since the first, it holds back those of
            addresses it has no path to and has not asked for. So these come 2 a second at most."""
            if len(told) >= 2:
                time.sleep(max(0.0, told[0] + (len(told) + 1) / 2.0 - time.time()))
            told.append(time.time())
            holder = RNS.Identity()
            at = RNS.Destination(holder, IN, SINGLE, "rfed", aspect)
            if ratchets:
                at.enable_ratchets(os.path.join(log.rundir, "near", f"{name}.ratchets"))
                at.enforce_ratchets()       # a packet encrypted to the alias's own key is not opened
            arrived = queue.Queue()
            at.set_packet_callback(lambda data, packet: arrived.put(data))
            if announce:
                at.announce()
                far.wait_event("heard", address=at.hash.hex())
            return holder, at, arrived

        def arrives(arrived, within=NETWORK_BOUND):
            try:
                return arrived.get(timeout=within)
            except queue.Empty:
                return None

        key = lambda holder: holder.get_public_key().hex()
        post_wake = umsgpack.packb([os.urandom(16), os.urandom(32), os.urandom(16)])    # the largest wake: a post's
        other_wake = umsgpack.packb([os.urandom(16), os.urandom(32), None])
        limits = far.request("limits")

        # Straight to a wake address that was announced without a ratchet.
        plain, plain_at, plain_got = host("plain", "notify")
        sent = far.request("packet", key=key(plain), aspects=["rfed", "notify"], data=post_wake.hex())
        checks.check("6.3", "a packet to an announced wake address arrives, and Reticulum has decrypted it with the alias",
                     sent["sent"] and sent["returned"] == "None" and bytes.fromhex(sent["to"]) == plain_at.hash
                     and arrives(plain_got) == post_wake, sent)

        # Straight to one that was announced with a ratchet, and takes nothing else.
        ratcheted, ratcheted_at, ratcheted_got = host("ratcheted", "notify", ratchets=True)
        sent = far.request("packet", key=key(ratcheted), aspects=["rfed", "notify"], data=other_wake.hex())
        checks.check("6.3", "to a wake address announced with a ratchet (and set to take nothing else), the packet arrives: "
                            "Reticulum encrypted it to the ratchet of the announce",
                     sent["sent"] and arrives(ratcheted_got) == other_wake, sent)

        # What goes through a bridge: encrypted to the alias's key alone.
        never = RNS.Identity()              # an alias that hosts nothing and has never announced
        for name, holder in (("never announced", never), ("announced without a ratchet", plain),
                             ("announced with a ratchet", ratcheted)):
            token = bytes.fromhex(far.request("seal", key=key(holder), data=post_wake.hex()))
            checks.check("6.3", f"a wake encrypted to the alias's key alone is opened with the alias alone (alias {name})",
                         holder.decrypt(token) == post_wake, f"{len(token)} bytes")
        token = bytes.fromhex(far.request("seal", key=key(ratcheted), data=post_wake.hex()))
        checks.check("6.3", "a wake address that takes ratchets only does not open one encrypted to the alias's key",
                     ratcheted_at.decrypt(token) is None, "")
        as_packet = bytes.fromhex(far.request("seal", key=key(ratcheted), data=post_wake.hex(), aspects=["rfed", "notify"]))
        checks.check("6.3", "encrypted as a packet to that wake address would be, it is opened by the address's ratchet "
                            "and not by the alias alone",
                     ratcheted.decrypt(as_packet) is None and ratcheted_at.decrypt(as_packet) == post_wake, "")
        as_packet = bytes.fromhex(far.request("seal", key=key(never), data=post_wake.hex(), aspects=["rfed", "notify"]))
        checks.check("6.3", "for an alias that never announced, encrypting as a packet and encrypting to the key are the same thing",
                     never.decrypt(as_packet) == post_wake, "")
        post_token = len(bytes.fromhex(far.request("seal", key=key(never), data=post_wake.hex())))
        other_token = len(bytes.fromhex(far.request("seal", key=key(never), data=other_wake.hex())))
        checks.note("6.3", "sizes of a wake",
                    f"packed {len(other_wake)} bytes (a post's: {len(post_wake)}); encrypted {other_token} bytes "
                    f"(a post's: {post_token}); Reticulum carries {limits['encrypted_mdu']} bytes of data in one "
                    f"encrypted packet")

        # No path: what Reticulum does by itself, and how the network is asked.
        hidden, hidden_at, hidden_got = host("hidden", "notify", announce=False)
        state = far.request("path", address=hidden_at.hash.hex())
        checks.equal("6.3", "an address that was never announced: Reticulum has no path to it and no key for it",
                     state, {"path": False, "key": False})
        sent = far.request("packet", key=key(hidden), aspects=["rfed", "notify"], data=other_wake.hex())
        came = arrives(hidden_got, 1.0)
        checks.note("6.3", "a packet handed to Reticulum for an address it has no path to",
                    ("is sent all the same, out of every interface: it arrived at the address's host. "
                     if came == other_wake else "did not arrive. ") +
                    f"So the node looks for the path first and hands Reticulum nothing ({sent})")
        started = time.time()
        far.request("ask_path", address=hidden_at.hash.hex())
        far.wait_event("heard", address=hidden_at.hash.hex())
        took = time.time() - started
        state = far.request("path", address=hidden_at.hash.hex())
        checks.check("6.3", "asked of the network, the path comes from the address's host, and the key with it",
                     state == {"path": True, "key": True}, f"{state} after {took:.3f} s")
        far.request("packet", key=key(hidden), aspects=["rfed", "notify"], data=post_wake.hex())
        checks.check("6.3", "the next packet to it arrives", arrives(hidden_got) == post_wake, "")

        # A bridge: its key is known only from its announce.
        bridge, bridge_at, bridge_got = host("bridge", "push", announce=False)
        state = far.request("path", address=bridge_at.hash.hex())
        checks.equal("6.3", "a bridge whose announce was not heard: no path and no key", state, {"path": False, "key": False})
        far.request("ask_path", address=bridge_at.hash.hex())
        far.wait_event("heard", address=bridge_at.hash.hex())
        through = umsgpack.packb([plain_at.hash, os.urandom(16), os.urandom(post_token)])
        sent = far.request("packet", address=bridge_at.hash.hex(), aspects=["rfed", "push"], data=through.hex())
        checks.check("6.3", f"the largest wake through a bridge (a post's) is {len(through)} bytes of data and goes as one "
                            f"packet, which may carry {limits['encrypted_mdu']}",
                     sent["sent"] and bytes.fromhex(sent["to"]) == bridge_at.hash and arrives(bridge_got) == through
                     and len(through) <= limits["encrypted_mdu"], sent)

        # A wake's proof and its tries: Reticulum's receipt of a packet and its two calls, the
        # time it gives a proof, and a path that is dropped and asked afresh.
        proving, proving_at, proving_got = host("proving", "notify")
        proving_at.set_proof_strategy(RNS.Destination.PROVE_ALL)       # as a device's wake address and a bridge's rfed.push do
        silent, silent_at, silent_got = host("silent", "notify")        # it proves nothing, which is Reticulum's default
        own = far.request("own_times", address=proving_at.hash.hex())
        sent = far.request("proved_packet", key=key(proving), aspects=["rfed", "notify"], data=other_wake.hex())
        proof = far.wait_event("proof", to=proving_at.hash.hex())
        checks.check("6.3", f"a packet to an address that is set to prove all: Reticulum at the sender keeps a receipt of it and "
                            f"gives it {sent.get('given', 0):.4f} s for its proof, which is its time for the first hop "
                            f"({own['first_hop']:.4f} s) and {own['each_hop']} s for each of the {own['hops']} hop(s). It calls the "
                            f"receipt's delivery callback when it has the proof, {proof['after'] * 1000:.0f} ms after the packet left",
                     sent["sent"] and proof["came"] and arrives(proving_got) == other_wake
                     and abs(sent["given"] - (own["first_hop"] + own["each_hop"] * own["hops"])) < 1e-6, [sent, proof, own])
        unproved = far.request("proved_packet", key=key(silent), aspects=["rfed", "notify"], data=other_wake.hex())
        there = arrives(silent_got) == other_wake

        # While that packet's time runs: the path is dropped, and asked afresh.
        dropped = far.request("drop", address=proving_at.hash.hex())
        checks.check("6.3", f"`drop_path`, which a node calls after a wake's first failure: right after it Reticulum still says "
                            f"that it has the path, and has none {dropped['after'] * 1000:.0f} ms later, at its next look at its "
                            f"tables. So a node notes the drop itself, until Reticulum hears of the address again or its time "
                            f"for the path request is over",
                     dropped["still"] and dropped["gone"] and dropped["after"] < 1.0, dropped)
        far.request("ask_path", address=proving_at.hash.hex())
        far.wait_event("heard", address=proving_at.hash.hex())
        state = far.request("path", address=proving_at.hash.hex())
        again = far.request("proved_packet", key=key(proving), aspects=["rfed", "notify"], data=post_wake.hex())
        proof = far.wait_event("proof", to=proving_at.hash.hex())
        checks.check("6.3", "asked afresh, the address's host answers with a new announce, which Reticulum hands to the program's "
                            "announce handler: the path is there again, and the next packet is proved",
                     state == {"path": True, "key": True} and again["sent"] and proof["came"] and arrives(proving_got) == post_wake,
                     [state, proof])
        proof = far.wait_event("proof", unproved["given"] + NETWORK_BOUND, to=silent_at.hash.hex())
        checks.check("6.3", f"a packet to an address that proves nothing arrives all the same, and no proof comes: Reticulum calls "
                            f"the receipt's timeout callback when its time for the proof is over, {proof['after']:.3f} s after "
                            f"the packet left (it looks at its receipts once a second). Its time for a path request is "
                            f"{max(own['path_request'], own['medium']):g} s (PATH_REQUEST_TIMEOUT, or a round trip of its largest "
                            f"packet on its slowest interface where that is longer: here {own['medium']:.4f} s)",
                     there and unproved["sent"] and not proof["came"] and unproved["given"] <= proof["after"] < unproved["given"] + 1.5,
                     [unproved, proof, own])

        # ---- 3.4: an answer that comes back before Link.request has returned
        # Link.request sends the request and notes it as pending afterwards. An answer that is
        # back before that finds no pending request, and RNS drops it without a word. On an
        # idle program the sending thread is always quicker than the answer. Where another
        # thread is at work, the sending thread and the thread that reads the answer both wait
        # for it, and either may go first.
        def burst(busy, count=200):
            near = Near(RNS, far_hash)
            stop = threading.Event()

            def work():
                while not stop.is_set():
                    sum(range(2000))
            if busy:
                threading.Thread(target=work, daemon=True).start()
            sent = []
            for n in range(count):
                sent.append(near.send("/echo", n))
                time.sleep(0.02)
            time.sleep(1.0)
            stop.set()
            lost = sum(1 for done, _ in sent if not done.is_set())
            near.link.teardown()
            return lost
        idle, at_work = burst(False), burst(True)
        checks.check("3.4", "200 requests on a link with no delay, each answered at once, from a program that does nothing else: "
                            "every one is answered", idle == 0, f"{idle} of 200 had no answer")
        checks.note("3.4", "the same, while another thread of the sending program is at work",
                    f"{at_work} of 200 had no answer a second later: RNS drops an answer that is back before Link.request has "
                    f"noted the request. A device is never that near; a scripted one in the rig is, so it waits 50 ms before it "
                    f"answers a push")

        # ---- 9.2: an answer of megabytes
        # A node answers /node/offer, and /rfed/offer and /rfed/get at its old address, with a Resource it makes
        # from bytes (rfed/peers.py, `send`).
        # (On a TCP interface RNS 1.5.2 gives a link packets of up to 262 kB, so megabytes move in a few packets here.)
        near = Near(RNS, far_hash)
        size = 3_000_000
        result = near.ask("/page", {"make": size, "tag": "3 MB"}, bound=60.0)
        ev = far.wait_event("page_concluded", 60.0, tag="3 MB")
        answer = result.get("answer")
        whole = (type(answer) is list and len(answer) == 3 and type(answer[1]) is list and len(answer[1]) == 1
                 and len(answer[1][0]) == size and RNS.Identity.full_hash(answer[1][0]).hex() == ev["digest"])
        checks.check("9.2", "an answer of 3 MB, made from bytes and sent as a Resource, reaches the asking end whole. RNS writes "
                            "bytes of a megabyte or more to a file of its own and sends them as segments of a megabyte, one "
                            "Resource after another on the link (three here); the answering end is told once, after the last, and "
                            "so is the asking end",
                     whole and ev["complete"] and ev["segments"] == 3,
                     f"{result.get('seconds', 0):.2f} s for 3 MB over 127.0.0.1; {ev['segments']} segment(s)")

        # ---- 9.1: an answer that fails on a link that stays up
        done, result = near.send("/page", {"make": size, "tag": "withdrawn", "withdraw_at": 0.1})
        ev = far.wait_event("page_concluded", 60.0, tag="withdrawn")
        waited = 15.0       # longer than the request's own timeout, about 11 s
        told = done.wait(waited)
        status = result["receipt"].get_status()
        checks.check("9.1", "an answer whose Resource fails after it has begun to arrive, on a link that stays up (the answering "
                            f"end withdraws it part way): in the {waited:g} seconds the check waits, longer than the request's own "
                            "timeout, the asking program is told nothing, neither the answer nor a failure. Its request stays at "
                            "\"receiving\", and its link stays up. So a node closes the link when an answer of its own does not "
                            "arrive, and the closed link is what ends the asking node's round",
                     not ev["complete"] and not told and status == RNS.RequestReceipt.RECEIVING and near.link.status == RNS.Link.ACTIVE,
                     f"the far end's Resource: status {ev['status']} after {ev['seconds']:.1f} s; the near end: "
                     f"{'told' if told else 'not told'}, request status {status}, link status {near.link.status}")
        near.link.teardown()

        # ---- 9.1: a link to a host that no longer answers
        heard_gone = threading.Event()

        class HeardGone:
            aspect_filter = f"{APP}.gone"

            def received_announce(self, destination_hash, announced_identity, app_data):
                heard_gone.set()
        RNS.Transport.register_announce_handler(HeardGone())
        gone_hash = bytes.fromhex(far.request("announce_gone"))
        if not heard_gone.wait(NETWORK_BOUND):
            raise TestFailure("the announce of the host that is to stop answering was not heard within 5 s")
        far.request("stop_answering")
        ended, started = threading.Event(), time.time()
        link = RNS.Link(RNS.Destination(RNS.Identity.recall(gone_hash), RNS.Destination.OUT, RNS.Destination.SINGLE, APP, "gone"),
                        established_callback=lambda l: ended.set(), closed_callback=lambda l: ended.set())
        reported = ended.wait(30.0)
        took = time.time() - started
        # `teardown_reason`: an attribute RNS does not document, and the one place it says why a link closed.
        checks.check("9.1", "a link to an address Reticulum knows a path to, whose host no longer answers: the link does not come "
                            "up, and Reticulum itself reports it closed, as timed out. That report is what ends a node's round "
                            "with a peer that has stopped; the node runs no timer of its own for it",
                     reported and link.status == RNS.Link.CLOSED and link.teardown_reason == RNS.Link.TIMEOUT,
                     f"reported closed after {took:.1f} s; status {link.status}, reason {getattr(link, 'teardown_reason', None)}")

        # ---- 9.2: a request whose data needs a Resource
        # A node's /node/offer is a request (rfed/peers.py). One of more than a few hundred entries needs a
        # Resource, and one of more than about 26,000 is over a megabyte.
        near = Near(RNS, far_hash)
        tried = []
        for size, bound in ((100_000, 30.0), (3_000_000, 60.0)):
            data = os.urandom(size)
            want = RNS.Identity.full_hash(data).hex()
            moved = [time.time()]
            done, result = near.send("/digest", data)
            del data
            receipt = result["receipt"]
            # `RequestReceipt.resource` and `Resource.progress_callback`: RNS does not document them; rfed/link.py
            # follows a request on its way out with them. `total_segments` is undocumented too.
            resource = getattr(receipt, "resource", None)
            if resource is not None:
                resource.progress_callback(lambda resource: moved.append(time.time()))
            if not done.wait(bound):
                raise TestFailure(f"a request with {size} bytes of data was not answered within {bound:g} s")
            moved.append(time.time())
            ev = far.wait_event("request_seen", NETWORK_BOUND, size=size)
            tried.append({"size": size, "whole": ev["digest"] == want, "answer": result.get("answer"), "failed": result.get("failed", False),
                          "seconds": round(result.get("seconds", 0), 2), "seconds_to_arrive": round(ev["seconds"], 2),
                          "segments": getattr(resource, "total_segments", None), "one_packet": receipt.packet_receipt is not None,
                          "moved": len(moved) - 2, "longest_silence": round(max(b - a for a, b in zip(moved, moved[1:])), 2)})
        checks.check("9.2", "a request whose data needs a Resource (100 kB), as an offer of some thousand entries does, and one "
                            "larger than Reticulum sends in one piece (3 MB): the data of each reaches the answering end whole, in "
                            "one call of its handler, and the answer comes back. RNS sends the larger one as segments of a "
                            "megabyte, one Resource after another",
                     all(t["whole"] and t["answer"] == [True, t["size"]] and not t["failed"] and not t["one_packet"] for t in tried)
                     and [t["segments"] for t in tried] == [1, 3],
                     "; ".join(f"{t['size'] / 1e6:g} MB{'' if t['whole'] else ' NOT WHOLE'}: {t['segments']} segment(s), there "
                               f"after {t['seconds_to_arrive']:g} s, answered after {t['seconds']:g} s, longest silence "
                               f"{t['longest_silence']:g} s" for t in tried))
        near.link.teardown()

        # ---- 9.1: a request that left as a Resource, and its answer
        near = Near(RNS, far_hash)
        done, result = near.send("/silent", os.urandom(100_000))
        far.wait_event("silent_seen", NETWORK_BOUND)
        told = done.wait(30.0)
        checks.check("9.1", "a request that left as a Resource and is never answered: Reticulum tells the asking end that it "
                            "failed, at its own request timeout. That is what ends a node's round when a peer does not answer",
                     told and result.get("failed") is True and 5.0 < result["seconds"] < 20.0 and near.link.status == RNS.Link.ACTIVE,
                     f"told {'failed' if result.get('failed') else result.get('answer')!r} after {result.get('seconds', 0):.1f} s; "
                     f"link status {near.link.status}")
        wait = 16.0
        done, result = near.send("/late", [wait, os.urandom(100_000)])
        told = done.wait(30.0)
        ev = far.wait_event("late_answered", 30.0)
        time.sleep(2.0)
        checks.check("9.1", f"an answer that takes {wait:g} s to make, to a request that left as a Resource: the asking end is told "
                            "that its request failed, at Reticulum's request timeout, and the answer that leaves later reaches "
                            "no one. So an offer that a peer takes longer to answer than Reticulum waits is a failed round for "
                            "the node that made it",
                     told and result.get("failed") is True and result["seconds"] < wait and "answer" not in result
                     and near.link.status == RNS.Link.ACTIVE,
                     f"told {'failed' if result.get('failed') else result.get('answer')!r} after {result.get('seconds', 0):.1f} s; "
                     f"the far end answered after {ev['seconds']:.1f} s; link status {near.link.status}")
        near.link.teardown()

        # ---- 9.1: the same two, with a request that Reticulum sends as more than one Resource
        near = Near(RNS, far_hash)
        large = 1_500_000
        done, result = near.send("/late", [wait, os.urandom(large)])
        told = done.wait(60.0)
        ev = far.wait_event("late_answered", 60.0, size=large)
        checks.check("9.1", f"the same answer, {wait:g} s in the making, to a request of 1.5 MB, which Reticulum sends as two "
                            "Resources one after another: the asking end is not told that its request failed, and it is handed the "
                            "answer when that comes. Reticulum's request timeout does not run for a request it sends in more than "
                            "one Resource",
                     told and result.get("answer") == [True, "late"] and not result.get("failed") and result["seconds"] > wait
                     and near.link.status == RNS.Link.ACTIVE,
                     f"told {'failed' if result.get('failed') else result.get('answer')!r} after {result.get('seconds', 0):.1f} s; "
                     f"the far end answered after {ev['seconds']:.1f} s; link status {near.link.status}")
        watched = 40.0
        done, result = near.send("/silent", os.urandom(large))
        far.wait_event("silent_seen", 30.0)
        told = done.wait(watched)
        status = result["receipt"].get_status()
        checks.check("9.1", f"and such a request that is never answered: in the {watched:g} seconds the check waits after it arrived, "
                            "more than three times Reticulum's request timeout, the asking end is told nothing, neither an answer "
                            "nor a failure, and its link stays up. While the link is up, nothing of Reticulum's ends a node's round "
                            "then: that of an offer over a megabyte that is never answered (RFed.md section 9.1)",
                     not told and "failed" not in result and "answer" not in result and near.link.status == RNS.Link.ACTIVE,
                     f"{'told' if told else 'not told'}; request status {status}; link status {near.link.status}")
        near.link.teardown()

        # ---- 9.2: a hand-over: a Resource that comes with no request
        # A node hands a peer the items it wants as one Resource on the link, from an open file (rfed/peers.py).
        MB = 1_000_000

        def handed_over(size, bound, **how):
            """One Resource of `size` bytes on a link of its own, which the far end accepts: what both ends report."""
            near = Near(RNS, far_hash)
            link = near.link.link_id.hex()
            near.far_treats(far, "accept")
            done, told = near.hand(size, **how)
            if not done.wait(bound):
                raise TestFailure(f"the sender of a Resource of {size} bytes was told nothing within {bound:g} s")
            got = far.wait_event("resource_concluded", bound, link=link)
            asked = [far.wait_event("resource_advertised", NETWORK_BOUND, link=link) for _ in range(told["segments"])]
            once = far.no_event("resource_advertised", 0.5, link=link) and far.no_event("resource_concluded", 0, link=link)
            moved = told["moved"] + [told["at"]]
            memory = [harness.own_memory(os.getpid()), harness.own_memory(far.proc.pid)]
            near.link.teardown()
            return {"size": size, "told": told, "got": got, "asked": asked, "once": once, "seconds": round(told["seconds"], 2),
                    "memory": memory,
                    "longest_silence": round(max(b - a for a, b in zip(moved, moved[1:])), 2),
                    "whole": told["complete"] and got["complete"] and got["size"] == size and got["digest"] == told["digest"]}

        def spoken(tried):
            return (f"{tried['size'] / MB:g} MB{'' if tried['whole'] else ' NOT WHOLE'}: {tried['told']['segments']} piece(s), the sender "
                    f"told after {tried['seconds']:g} s ({tried['size'] / MB / tried['told']['seconds']:.1f} MB/s), longest silence "
                    f"{tried['longest_silence']:g} s")

        tried = [handed_over(size, bound) for size, bound in ((100_000, 30.0), (3 * MB, 60.0), (30 * MB, 300.0), (100 * MB, 900.0))]
        checks.check("9.2", "a Resource that comes with no request, sent from an open file: 0.1 MB, and three larger than Reticulum "
                            "sends in one piece (3 MB, 30 MB and 100 MB, the most one hand-over may carry). Each reaches the other "
                            "end whole, and the sender is told that it is complete. RNS sends the larger ones in pieces of a "
                            "megabyte, one Resource after another on the link (3, 29 and 96), and tells the sender once, after "
                            "the last",
                     all(t["whole"] for t in tried) and [t["told"]["segments"] for t in tried] == [1, 3, 29, 96],
                     "; ".join(spoken(t) for t in tried))
        pieces = [[[a["piece"], a["segments"], a["data_size"], a["transfer_size"]] for a in t["asked"]] for t in tried]
        checks.check("9.2", "what the accepting end is asked, and what it is handed. Reticulum asks its program once for each piece, "
                            "in their order (1, 3, 29 and 96 times), and each time tells it the size of the whole Resource "
                            "(get_data_size) and how many pieces there are. It hands the program the Resource once, after the "
                            "last piece, as an open file that holds the whole of it",
                     all(t["once"] and t["got"]["a_file"] and len(t["asked"]) == t["told"]["segments"]
                         and [a["piece"] for a in t["asked"]] == list(range(1, t["told"]["segments"] + 1))
                         and all(a["accepted"] and a["data_size"] == t["size"] and a["segments"] == t["told"]["segments"] for a in t["asked"])
                         for t in tried),
                     harness.brief([p[:3] + p[-1:] for p in pieces], 1200))

        # ---- 9.2: Reticulum's own compression of a Resource
        plain = [handed_over(size, bound, auto_compress=False) for size, bound in ((30 * MB, 300.0), (100 * MB, 900.0))]
        compressed = [[a["compressed"] for a in t["asked"]] for t in tried]
        checks.check("9.2", "the same 30 MB and 100 MB with Reticulum's compression turned off arrive whole too. What a node hands over "
                            "is encrypted and does not get smaller: with compression left as it comes, no piece above went "
                            "compressed. (RNS 1.5.2 tries to compress each piece of a Resource of up to 64 MiB, and none of a "
                            "larger one)",
                     all(t["whole"] for t in plain) and not any(any(c) for c in compressed),
                     "; ".join(spoken(t) for t in plain))
        checks.note("9.2", "what Reticulum's compression costs a hand-over that cannot shrink",
                    "; ".join(f"{with_it['size'] / MB:g} MB: {with_it['seconds']:g} s with compression as it comes, {without['seconds']:g} s "
                              f"with it turned off" for with_it, without in zip(tried[2:], plain)))
        checks.note("9.2", "what a Resource costs the two programs in memory, with nothing of RFed's in either: each program's own "
                           "memory in MB as macOS counts it (vmmap), as [now, the most it has been since the program started], "
                           "read when the sender has been told and the receiver has been handed the Resource. In the order they "
                           "were sent",
                    "; ".join(f"{t['size'] / MB:g} MB{'' if how else ' with compression turned off'} at "
                              f"{t['size'] / MB / t['told']['seconds']:.0f} MB/s: sender {t['memory'][0]}, receiver {t['memory'][1]}"
                              for how, t in [(True, t) for t in tried] + [(False, t) for t in plain]))

        # ---- 9.2: a Resource the other end does not accept
        refused = []
        for size in (100_000, 3 * MB):
            near = Near(RNS, far_hash)
            link = near.link.link_id.hex()
            near.far_treats(far, "reject")
            done, told = near.hand(size)
            said = done.wait(NETWORK_BOUND)
            asked = far.wait_event("resource_advertised", NETWORK_BOUND, link=link)
            quiet = far.no_event("resource_advertised", 1.0, link=link) and far.no_event("resource_concluded", 0, link=link)
            refused.append({"size": size, "said": said, "told": told, "asked": asked, "quiet": quiet, "link": near.link.status})
            near.link.teardown()
        checks.check("9.2", "a Resource the other end does not accept (its program is asked, and says no): Reticulum tells the sender "
                            "at once, and the sender's callback is called with the Resource rejected. Tried at 0.1 MB and at 3 MB: "
                            "of the larger one the first piece is refused, and no further piece is advertised. The link stays up, "
                            "and the program that refused is handed nothing",
                     all(r["said"] and not r["told"]["complete"] and r["told"]["rejected"] and r["told"]["seconds"] < 2.0 and r["quiet"]
                         and r["asked"]["accepted"] is False and r["link"] == RNS.Link.ACTIVE for r in refused),
                     "; ".join(f"{r['size'] / MB:g} MB: told status {r['told'].get('status')} after {r['told'].get('seconds', 0):.2f} s, "
                               f"link status {r['link']}" for r in refused))

        # ---- 9.1: a Resource the other end says nothing to
        unanswered = []
        for size in (100_000, 3 * MB):
            near = Near(RNS, far_hash)      # a link the far end has set nothing for: Reticulum's own setting accepts no Resource, and says nothing
            link = near.link.link_id.hex()
            done, told = near.hand(size)
            said = done.wait(60.0)
            unanswered.append({"size": size, "said": said, "told": told, "link": near.link.status,
                               "unasked": far.no_event("resource_advertised", 0, link=link)})
            near.link.teardown()
        checks.check("9.1", "a Resource the other end says nothing to (Reticulum's own setting for a link, where the program is not "
                            "asked): Reticulum advertises it again, gives it up by itself, and tells the sender that it failed. "
                            "Tried at 0.1 MB and at 3 MB. The link stays up. That is what ends a node's round when a peer that "
                            "asked for items does not take them",
                     all(u["said"] and not u["told"]["complete"] and not u["told"]["rejected"] and 2.0 < u["told"]["seconds"] < 30.0
                         and u["unasked"] and u["link"] == RNS.Link.ACTIVE for u in unanswered),
                     "; ".join(f"{u['size'] / MB:g} MB: told status {u['told'].get('status')} after {u['told'].get('seconds', 0):.1f} s, "
                               f"link status {u['link']}" for u in unanswered))

        # ---- 9.1: a link that closes in the middle of a Resource
        near = Near(RNS, far_hash)
        link = near.link.link_id.hex()
        near.far_treats(far, "close", piece=10)
        done, told = near.hand(30 * MB)
        said = done.wait(120.0)
        closing = far.wait_event("resource_closing", NETWORK_BOUND, link=link)
        near.closed.wait(NETWORK_BOUND)
        got = far.wait_event("resource_concluded", NETWORK_BOUND, link=link)
        once = far.no_event("resource_concluded", 1.0, link=link)
        after = told.get("at", 0) - closing["t"]
        checks.check("9.1", "a link that closes in the middle of a Resource (the other end closes it as the tenth of the 29 pieces "
                            "of 30 MB begins, with nine arrived): Reticulum tells the sender at once that the Resource failed, and "
                            "then that the link closed. The receiving program is told once that the Resource did not arrive, and "
                            "is handed nothing of it, the nine pieces that had arrived neither: the Resource it is given has no "
                            "data to read",
                     said and not told["complete"] and not told["rejected"] and after < 2.0 and near.closed_at is not None
                     and told["at"] <= near.closed_at and not got["complete"] and got["size"] is None and not got["has_data"] and once
                     and closing["piece"] == 10 and 0.25 < closing["progress"] < 0.4,
                     f"closed at {closing['progress']:.2f} of the Resource; the sender was told status {told.get('status')} {after:.2f} s "
                     f"later, and that the link closed {(near.closed_at or 0) - told.get('at', 0):.3f} s after that; the far end's "
                     f"program was told status {got['status']}")

        # ---- 9.3: the sender is told before the receiving program has looked at the data
        slow = 15.0
        near = Near(RNS, far_hash)
        link = near.link.link_id.hex()
        near.far_treats(far, "slow", seconds=slow)
        done, told = near.hand(100_000)
        said = done.wait(NETWORK_BOUND)
        far.wait_event("resource_in_hand", NETWORK_BOUND, link=link)
        echoed = near.ask("/echo", "a request while the callback runs")
        again, told_again = near.hand(100_000)
        said_again = again.wait(NETWORK_BOUND)
        far.wait_event("resource_in_hand", NETWORK_BOUND, link=link)
        early = far.no_event("resource_concluded", 0, link=link)
        got = [far.wait_event("resource_concluded", slow + NETWORK_BOUND, link=link) for _ in range(2)]
        checks.check("9.3", f"the sender is told that a Resource is complete though the receiving program's own callback takes {slow:g} "
                            "seconds: Reticulum proves the Resource before it calls the program. So a node that hands items over "
                            "is told so before the peer has checked them, however long the check takes. Reticulum calls that "
                            "callback on a thread of its own: while it runs, a request on the same link is answered, and a second "
                            "Resource on it is accepted, proven, and handed to the program on another thread",
                     said and told["complete"] and told["seconds"] < NETWORK_BOUND and echoed.get("answer") == [True, "a request while the callback runs"]
                     and echoed["seconds"] < NETWORK_BOUND and said_again and told_again["complete"] and told_again["seconds"] < NETWORK_BOUND
                     and early and all(g["complete"] and g["seconds"] >= slow for g in got)
                     and sorted(g["digest"] for g in got) == sorted([told["digest"], told_again["digest"]])
                     and got[0]["thread"] != got[1]["thread"],
                     f"the sender was told after {told.get('seconds', 0):.2f} s and {told_again.get('seconds', 0):.2f} s; the request "
                     f"was answered after {echoed.get('seconds', 0):.2f} s; the far end's callbacks took "
                     f"{', '.join(f'{g['seconds']:.1f}' for g in got)} s")
        near.link.teardown()
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--role")
    p.add_argument("--rundir")
    p.add_argument("--base-port", type=int, default=47150)
    p.add_argument("--loglevel", type=int, default=5, help="the far end's Reticulum log level")
    a = p.parse_args()
    if a.role == "far":
        far_main(a)
    else:
        code = harness.run("stock", body(a))
        os._exit(code)
