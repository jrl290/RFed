"""The device client (rfed/client.py, rfed/channel.py, rfed/blob.py), checked against
RFed.md, Channel.md and the node in this folder.

    python tests/client.py [--base-port N] [--only PART ...]

`units` needs no network: a channel's key and hash from its name, posts and
the binding of the poster's key, Channel Display Names, stamps weighed three
ways (the client's, the node's with LXMF's stamper, and tests/device.py's
from the definition), the forms of the node's answers, what the client
answers a push, and the names kept from rfed 0.2.0.

`node` starts the node as a program on 127.0.0.1, as tests/run.py does, with
a cost of 8 for a post and one VIP device, and runs clients of this process
against it on Reticulum 1.6: the link and the hello, subscribing, a post
delivered live to its subscribers and its poster, stamps at the announced
cost and at a VIP's own, the refusals a device meets, raw posts, what a
device without a handler leaves queued, pulling, forget me, and a node that
stops under a client.
"""

import argparse
import hashlib
import os
import sys
import threading
import time
import warnings

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(1, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))      # the package, `rfed`

import RNS
from RNS.vendor import umsgpack

import device
import harness
from device import Node, Rig
from harness import NETWORK_BOUND, TestFailure
from rfed import blob, channel, client, constants, stamps

CHANNEL = "client.check"
RAW = "client.check.raw"

SETTINGS = """
[node]
name = Client check
backup = yes

[policy.default]
stamp_cost = 8
stamp_flexibility = 0

[policy.vip]
stamp_cost = 0
stamp_flexibility = 0

[vip]
subscribers = {vip}
"""


def caught(call):
    """The exception `call` raises, or None."""
    try:
        call()
    except Exception as error:
        return error
    return None


def raises(call, kind):
    return isinstance(caught(call), kind)


def warned(call):
    """What `call` returns, and the messages of the DeprecationWarnings it gave."""
    with warnings.catch_warnings(record=True) as given:
        warnings.simplefilter("always")
        value = call()
    return value, [str(w.message) for w in given if issubclass(w.category, DeprecationWarning)]


# ==============================================================================
# units: what needs no network
# ==============================================================================

def units(c):
    seed = hashlib.sha256(CHANNEL.encode("utf-8")).digest()
    identity = channel.channel_identity(CHANNEL)
    c.equal("Chan", "a channel's private key is SHA-256 of its name, twice: the X25519 key, then the Ed25519 key",
            identity.get_private_key(), seed + seed)
    c.equal("Chan", "the channel hash is the identity's hash", channel.channel_id_hash(CHANNEL), identity.hash)
    again, hash = channel.derive_channel(CHANNEL)
    c.check("Chan", "derive_channel gives that identity and hash", again.get_private_key() == seed + seed and hash == identity.hash)
    c.equal("Chan", "channel_path joins a name's segments with dots", channel.channel_path("dacar", "policy", "main"),
            "dacar.policy.main")

    # ---- an LXMF post ----
    poster = RNS.Identity()
    packed = channel.pack_post(CHANNEL, poster, "Hello", "First", {0x01: b"x"}, display_name="  Ann ‮\u0007 Lee‍ ")
    plain = identity.decrypt(packed.post)
    c.check("Chan", "a post opens with the channel's key to \"RTID\", the poster's public key, and LXMF's message less its "
                    "destination", plain[:4] == b"RTID" and plain[4:68] == poster.get_public_key()
            and plain[68:] == packed.message.packed[16:])
    read = channel.unpack_post(CHANNEL, packed.post)
    c.check("Chan", "unpack_post reads it back: content, title and fields, the poster's address and key, and a signature "
                    "that holds", read.kind == "lxmf" and read.message.content == b"Hello" and read.message.title == b"First"
            and read.message.fields.get(0x01) == b"x" and read.source_hash == RNS.Destination.hash(poster, "lxmf", "delivery")
            and read.sender_pub == poster.get_public_key() and read.signature_valid is True)
    c.equal("Chan", "the Channel Display Name goes as bin under key 0 of field 0xD1, cleaned: white space made one space, "
                    "controls and bidi overrides gone, a trailing U+200D gone", [read.message.fields.get(0xD1), read.display_name],
            [{0: b"Ann Lee"}, "Ann Lee"])
    full = hashlib.sha256(identity.hash + packed.post).digest()
    c.equal("4.2", "a post's hash is SHA-256(channel | post), and its id the first 16 bytes of it",
            [packed.hash, read.hash, channel.post_id(CHANNEL, packed.post)], [full, full, full[:16]])

    def name_of(**given):
        return channel.unpack_post(CHANNEL, channel.pack_post(CHANNEL, poster, "x", **given).post).display_name
    c.equal("Chan", "a post given no name carries none, and \"\" says \"no name now\"", [name_of(), name_of(display_name="")],
            [None, ""])
    c.equal("Chan", "a name is cut to 64 scalars", name_of(display_name="é" * 70), "é" * 64)
    c.equal("Chan", "a name another app wrote as str is read too", name_of(fields={0xD1: {0: "Bob"}}), "Bob")

    # ---- the binding of the poster's key ----
    victim, attacker = RNS.Identity(), RNS.Identity()
    claim = identity.decrypt(channel.pack_post(CHANNEL, victim, "I am the victim").post)
    forged = identity.encrypt(claim[:4] + attacker.get_public_key() + claim[68:])
    victim_address = RNS.Destination.hash(victim, "lxmf", "delivery")
    c.check("Chan", "a post whose prelude key does not produce its source address is refused, and Reticulum is handed no key "
                    "for that address", raises(lambda: channel.unpack_post(CHANNEL, forged), ValueError)
            and RNS.Identity.recall(victim_address) is None)
    at = claim.find(b"I am the victim")
    tampered = identity.encrypt(claim[:at] + b"I am the vandal" + claim[at + 15:])
    error = caught(lambda: channel.unpack_post(CHANNEL, tampered))
    c.check("Chan", "a post whose content was changed after LXMF signed it is refused", isinstance(error, ValueError)
            and "signature" in str(error), repr(error))

    # ---- a raw post ----
    raw = channel.pack_raw_post(CHANNEL, poster, b"\x00raw bytes")
    got = channel.unpack_raw_post(CHANNEL, raw.post)
    c.check("Chan", "a raw post reads back as the application's bytes after the poster's key", got.kind == "raw"
            and got.payload == b"\x00raw bytes" and got.sender_pub == poster.get_public_key() and got.channel_hash == identity.hash)
    c.check("Chan", "a post opens with its own channel's key alone", raises(lambda: channel.unpack_raw_post("another.channel",
                                                                                                         raw.post), ValueError))
    c.check("Chan", "a raw post does not read as an LXMF post", raises(lambda: channel.unpack_post(CHANNEL, raw.post), ValueError))

    # ---- stamps ----
    stamp, worth = channel.generate_channel_stamp(CHANNEL, packed.post, 8)
    c.check("4.2", "a stamp made at cost 8 is worth 8 or more, and the client, the node (LXMF's stamper) and the definition "
                   "(tests/device.py) weigh it alike", worth >= 8 and channel.validate_channel_stamp(CHANNEL, packed.post, stamp, 8)
            and stamps.post_worth(full, stamp) == worth == device.stamp_value(identity.hash, packed.post, stamp),
            f"worth {worth}")
    other = raw.post
    other_worth = device.stamp_value(identity.hash, other, stamp)
    c.check("4.2", "for another post the same stamp is weighed alike, and is valid there only if it is worth the cost",
            stamps.post_worth(channel.post_hash(CHANNEL, other), stamp) == other_worth
            and channel.validate_channel_stamp(CHANNEL, other, stamp, 8) == (other_worth >= 8), f"worth {other_worth}")
    c.equal("4.2", "no stamp is worth 0: it is valid at cost 0 and not at 1, and at cost 0 none is made",
            [channel.validate_channel_stamp(CHANNEL, other, None, 0), channel.validate_channel_stamp(CHANNEL, other, None, 1),
             list(channel.generate_channel_stamp(CHANNEL, other, 0))], [True, False, [None, 0]])
    c.check("4.2", "a stamp of other than 32 bytes is never valid", not channel.validate_channel_stamp(CHANNEL, packed.post,
                                                                                                      stamp[:31], 0))

    # ---- the node's announce ----
    tail = bytes([0xC1, 0]) + os.urandom(14) + bytes(2)     # what Reticulum 1.6 can leave after the app_data
    c.equal("2", "a node's announce reads as [name, cost, version, backup], with Reticulum 1.6's 18 bytes after it",
            client.NodeAnnounce.read(umsgpack.packb([b"Node", 8, 3, True]) + tail), client.NodeAnnounce("Node", 8, 3, True))
    c.equal("2", "a node that asks no cost announces nil", client.NodeAnnounce.read(umsgpack.packb([b"Node", None, 3, False])),
            client.NodeAnnounce("Node", None, 3, False))
    old = client.NodeAnnounce.read(umsgpack.packb([b"Old", 8, 2, 10, 256]))
    c.check("11.1", "an old-version node's announce reads, and a device does not use the node", old is not None
            and old.version == 2 and not old.usable)
    c.equal("2", "app_data that is no node's announce reads as None",
            [client.NodeAnnounce.read(data) for data in (b"", b"\x01", umsgpack.packb([b"Node", 8, 3]),
                                                         umsgpack.packb(["Node", 8, 3, True]))], [None] * 4)

    # ---- the hello's answer ----
    h1, h2, h3, h4, d1, d2, d3, w1, w2, b2 = (os.urandom(16) for _ in range(10))
    c.equal("3.2", "the hello's answer reads by position",
            client.HelloAnswer.read([True, [[h1, True]], [[d1, False]], [[w1, None], [w2, b2]], [[h1, 2]], 1, 0]),
            client.HelloAnswer([(h1, True)], [(d1, False)], [(w1, None), (w2, b2)], [(h1, 2)], 1, 0))
    refusal = caught(lambda: client.HelloAnswer.read([False, "is_distro"]))
    c.check("3.2", "a refused hello raises NotAccepted with the node's reason", isinstance(refusal, client.NotAccepted)
            and refusal.refused and refusal.reason == "is_distro" and refusal.request == "/hello", repr(refusal))
    wrong = [caught(lambda answer=answer: client.HelloAnswer.read(answer)) for answer in
             ("yes", [], [False], [True, [], [], [], [], 0], [True, [[h1, 1]], [], [], [], 0, None])]
    c.check("3.3", "an answer in another form raises Unreadable, which is no refusal",
            all(isinstance(error, client.Unreadable) and not error.refused for error in wrong), [repr(e) for e in wrong])

    own = client.Registrations(channels=[(h1, True), (h3, False)], distros=[d1, d3], relays=[(w1, None)])
    answer = client.HelloAnswer(channels=[(h1, False), (h4, True)], distros=[(d1, False), (d2, True)], relays=[(w2, b2)],
                                waiting=[(h1, 3), (h4, 1), (d1, 2)], lxmf_held=0)
    c.equal("3.2", "after a hello a device sends only the differences, and pulls only what waits under what it still wants",
            client.AfterHello.between(own, answer),
            client.AfterHello(subscribe=[(h1, True), (h3, False)], unsubscribe=[h4], register_distros=[d3],
                              unregister_distros=[d2], announce_distros=[d1, d3], register_relays=[(w1, None)],
                              unregister_relays=[(w2, b2)], pull_channels=[h1], pull_distros=True, fetch_lxmf=False))

    page = client.Page.read([True, [b"a", b"b"], True])
    c.equal("3.5", "a page reads as its items, oldest first, and whether more is left", [page.items, page.more],
            [[b"a", b"b"], True])
    c.check("3.5", "a page in another form raises Unreadable", raises(lambda: client.Page.read([True, [1], False]), client.Unreadable))

    # ---- what the client answers a push ----
    taker = client.RFedClient(RNS.Identity())
    known = taker._know(CHANNEL, False)
    pushed = channel.pack_post(CHANNEL, poster, "pushed").post

    def push(data, handler):
        taker.on_message = handler
        return taker._channel_delivery(constants.PATH_CHANNEL_DELIVERY, data, None, None, None, time.time())

    def breaks(post):
        raise RuntimeError("the application could not keep it")
    c.equal("3.4", "a push is answered [true] when on_message takes the post; [false, \"failed\"] with no handler, when the "
                   "handler returns False or raises, and for a channel whose name the client was not given; [false, "
                   "\"invalid\"] for a post it cannot read and for data in another form",
            [push([known, pushed], lambda post: None), push([known, pushed], None), push([known, pushed], lambda post: False),
             push([known, pushed], breaks), push([os.urandom(16), pushed], lambda post: None),
             push([known, bytes(100)], lambda post: None), push([known], lambda post: None)],
            [[True], [False, "failed"], [False, "failed"], [False, "failed"], [False, "failed"], [False, "invalid"],
             [False, "invalid"]])
    c.equal("8", "an LXMF message pushed on the link is answered [false, \"failed\"]: LXMF keeps it for the device to fetch",
            taker._lxmf_delivery(constants.PATH_LXMF_DELIVERY, b"x", None, None, None, time.time()), [False, "failed"])

    # ---- the names of rfed 0.2.0 ----
    refused_class, said_refused = warned(lambda: client.RFedRefused)
    items, said_page = warned(lambda: client.PullPage(posts=[b"a"], more=True).posts)
    magic, said_magic = warned(lambda: constants.MAGIC_RTID)
    address, said_hash = warned(lambda: client.RFedClient(identity=poster, rns=None).node_hash)
    c.check("0.2.0", "rfed 0.2.0's names work, each with a DeprecationWarning: RFedRefused is NotAccepted, "
                     "PullPage(posts=...).posts is Page.items, MAGIC_RTID is PRELUDE_MAGIC, node_hash is node_link_address",
            refused_class is client.NotAccepted and items == [b"a"] and magic == constants.PRELUDE_MAGIC and address is None
            and [len(said_refused), len(said_page), len(said_magic), len(said_hash)] == [1, 3, 1, 1],
            [said_refused, said_page, said_magic, said_hash])
    wrapped, said_wrap = warned(lambda: blob.wrap_raw_channel_message(channel_identity=identity, sender_identity=poster,
                                                                      payload=b"delta"))
    c.check("0.2.0", "wrap_raw_channel_message makes a raw post that unpack_raw_post reads, names the channel's hash and "
                     "lxmf.delivery address, and warns", channel.unpack_raw_post(CHANNEL, wrapped.inner_blob).payload == b"delta"
            and wrapped.channel_hash == identity.hash
            and wrapped.channel_delivery_hash == RNS.Destination.hash(identity, "lxmf", "delivery") and len(said_wrap) == 1)
    kept, said_kept = warned(lambda: [constants.MAGIC_LENGTH, constants.PRELUDE_LENGTH, constants.PUBLIC_KEY_LENGTH,
                                      channel.channel_path("a", "b"), callable(client.RFedClient.publish_post),
                                      callable(client.RFedClient.pull_all)])
    c.check("0.2.0", "the names of 0.2.0 this package keeps as its own give no warning",
            kept == [4, 68, 64, "a.b", True, True] and not said_kept, said_kept)


# ==============================================================================
# node: clients of this process against the node
# ==============================================================================

class Timed(client.RFedClient):
    """A client that keeps the longest time any request took to be answered."""

    longest = [0.0, ""]

    def _ask(self, path, data):
        start = time.time()
        try:
            return super()._ask(path, data)
        finally:
            took = time.time() - start
            if took > Timed.longest[0]:
                Timed.longest[:] = [took, path]


class Inbox:
    """What a client's on_message was handed, and a wait for it."""

    def __init__(self):
        self.posts = []
        self.more = threading.Condition()

    def __call__(self, post):
        with self.more:
            self.posts.append(post)
            self.more.notify_all()

    def wait(self, count, what):
        """The `count`th post, once it has arrived."""
        with self.more:
            if not self.more.wait_for(lambda: len(self.posts) >= count, NETWORK_BOUND):
                raise TestFailure(f"{what} did not arrive within {NETWORK_BOUND:.1f} s ({len(self.posts)} posts did)")
            return self.posts[count - 1]


def against_node(rig, c, cleanup):
    vip = RNS.Identity()
    node = Node(rig, "node", SETTINGS.format(vip=RNS.Destination.hash(vip, "lxmf", "delivery").hex()))
    cleanup(node.stop)
    node.start()
    c.equal("2", "the node's announce reads as its settings say: its name, a cost of 8 for a post, version 3, backups taken",
            client.heard_node(node.hash), client.NodeAnnounce("Client check", 8, 3, True))
    key = RNS.Identity.recall(node.hash)
    c.equal("2", "node_link_address gives the node's rfed.link address from its identity or its identity's hash",
            [client.node_link_address(key), client.node_link_address(key.hash)], [node.hash, node.hash])
    hash, raw_hash = channel.channel_id_hash(CHANNEL), channel.channel_id_hash(RAW)

    # ---- the link and the hello ----
    a, at_a = Timed(RNS.Identity()), Inbox()
    a.on_message = at_a
    early = caught(lambda: a.subscribe(CHANNEL))
    c.check("3.1", "a request before connect raises NotAnswered, which is no refusal",
            isinstance(early, client.NotAnswered) and not early.refused, repr(early))
    a.connect(node.hash)
    cleanup(a.close)
    c.check("3.1", "connect opens a link to the node's rfed.link", a.link is not None and a.link.status == RNS.Link.ACTIVE)
    before = caught(lambda: a.subscribe(CHANNEL))
    node_says = a._ask(constants.PATH_CHANNEL_SUBSCRIBE, [hash, False])
    c.check("3.1", "before the hello the client refuses a request itself with no_hello, as the node does",
            isinstance(before, client.NotAccepted) and before.refused and before.reason == "no_hello"
            and node_says == [False, "no_hello"], [repr(before), node_says])
    c.equal("3.2", "the first hello of a new device lists nothing: no channels, Distros, relays or waiting items, no LXMF "
                   "messages and no VIP cost", a.hello(), client.HelloAnswer())
    c.equal("4.2", "the device's cost of a post is the one the node announces", a.stamp_cost(), 8)
    c.check("4.1", "a subscription is accepted", a.subscribe(CHANNEL))
    c.equal("3.2", "and the next hello lists it, with its wake flag", a.hello().channels, [(hash, False)])

    # ---- a post, delivered live ----
    b, at_b = Timed(RNS.Identity()), Inbox()
    b.on_message = at_b
    b.connect(node.hash)
    cleanup(b.close)
    b.hello()
    b.subscribe(CHANNEL)
    b.subscribe_raw(RAW)
    c.check("4.2", "a post the client stamped at the announced cost is accepted",
            a.publish(CHANNEL, "Hello from A", "First", display_name="Ann"))
    got = at_b.wait(1, "the post at B")
    c.check("4.3", "a subscriber that holds its link is delivered the post: an LXMF post with its content, title and Channel "
                   "Display Name, from the poster's Device Address", got.kind == "lxmf" and got.message.content == b"Hello from A"
            and got.message.title == b"First" and got.display_name == "Ann" and got.source_hash == a.device_address)
    c.check("4.3", "the poster's own device is delivered it too, and knows it by the same hash",
            at_a.wait(1, "the post at its poster").hash == got.hash)

    # ---- the refusals a device meets ----
    unstamped = channel.pack_post(CHANNEL, a.identity, "no stamp").post
    seven = channel.pack_post(CHANNEL, a.identity, "a stamp worth 7").post
    refusals = [caught(lambda: a.publish_post(hash, unstamped, stamp=None)),
                caught(lambda: a.publish_post(hash, seven, stamp=device.stamp(hash, seven, exactly=7)))]
    c.check("4.2", "a post with no stamp, and one with a stamp worth 7, are refused stamp_invalid at a cost of 8",
            all(isinstance(r, client.NotAccepted) and r.refused and r.reason == "stamp_invalid" for r in refusals),
            [repr(r) for r in refusals])
    large = caught(lambda: a.publish_post(hash, bytes(constants.POST_BYTES + 1)))
    c.check("10", "a post of more than 1,000,000 bytes is refused too_large by the client itself",
            isinstance(large, client.NotAccepted) and large.reason == "too_large", repr(large))

    # ---- raw posts ----
    c.check("4.2", "a raw post is accepted", a.publish_raw(RAW, b"\x01raw bytes"))
    raw = at_b.wait(2, "the raw post at B")
    c.check("4.3", "and delivered as the application's bytes with the poster's key", raw.kind == "raw"
            and raw.payload == b"\x01raw bytes" and raw.sender_pub == a.identity.get_public_key())
    wrapped, _ = warned(lambda: blob.wrap_raw_channel_message(channel_identity=channel.channel_identity(RAW),
                                                              sender_identity=a.identity, payload=b"a dacar delta"))
    c.check("4.2", "a post made by wrap_raw_channel_message, as code written for rfed 0.2.0 makes one, goes with publish_post",
            a.publish_post(wrapped.channel_hash, wrapped.inner_blob))
    c.equal("4.3", "and arrives as its payload", at_b.wait(3, "the wrapped post at B").payload, b"a dacar delta")

    # ---- a device with no handler ----
    quiet = Timed(RNS.Identity())
    quiet.connect(node.hash)
    cleanup(quiet.close)
    quiet.hello()
    quiet.subscribe(CHANNEL)
    mark = len(node.lines)
    a.publish(CHANNEL, "Kept for a device without a handler")
    node.wait_log("was not confirmed (the device answered [False, 'failed'])", NETWORK_BOUND, mark)
    page = quiet.pull(CHANNEL)
    c.check("3.4", "a device with no on_message answers the push [false, \"failed\"], so the node keeps the post queued, and "
                   "the next pull hands it over", len(page.items) == 1 and not page.more
            and channel.unpack_post(CHANNEL, page.items[0]).message.content == b"Kept for a device without a handler")
    c.equal("3.5", "a pull after it finds nothing left", [quiet.pull(CHANNEL).items], [[]])
    at_b.wait(4, "the same post at B")      # B holds its link: it is delivered there live

    # ---- pulling what waited ----
    b.close()
    for n in (1, 2):
        a.publish(CHANNEL, f"While B was away, {n}")
    b.connect()
    back = b.hello()
    after = client.AfterHello.between(client.Registrations(channels=[(hash, False), (raw_hash, False)]), back)
    c.check("3.2", "back again, B's hello lists two posts waiting under the channel, and B has nothing to send but the pull",
            back.waiting_under(hash) == 2 and after.pull_channels == [hash] and not after.subscribe and not after.unsubscribe,
            back)
    c.equal("3.5", "pull_all hands both to on_message, oldest first",
            [b.pull_all(CHANNEL), [post.message.content for post in at_b.posts[4:]]],
            [2, [b"While B was away, 1", b"While B was away, 2"]])

    # ---- a VIP ----
    v = Timed(vip)
    v.connect(node.hash)
    cleanup(v.close)
    told = v.hello()
    c.check("10", "a VIP device is told its own cost of a post at its hello, 0 here, and the client takes that cost",
            told.vip_cost == 0 and v.stamp_cost() == 0, told)
    c.check("4.2", "the VIP's post, made with no stamp at its cost of 0, is accepted", v.publish(CHANNEL, "From the VIP"))

    # ---- ending ----
    c.check("4.1", "unsubscribe is accepted, and the next hello lists no channel", a.unsubscribe(CHANNEL)
            and a.hello().channels == [])
    c.check("3.6", "forget me is accepted, and the next hello finds nothing registered", b.forget()
            and b.hello().channels == [])
    took, path = Timed.longest
    c.check("3.3", f"every request was answered within {NETWORK_BOUND:.0f} s on 127.0.0.1 (the longest: {path}, {took:.2f} s)",
            took <= NETWORK_BOUND)
    node.stop()
    gone = caught(lambda: a.subscribe(CHANNEL))
    c.check("3.4", "once the node has stopped, a request raises NotAnswered", isinstance(gone, client.NotAnswered), repr(gone))


def body(args):
    def run_body(log, c, cleanup):
        parts = args.only or ["units", "node"]
        if "units" in parts:
            log.note("---- units")
            units(c)
        if "node" in parts:
            log.note("---- node")
            try:
                against_node(Rig(log, args.base_port), c, cleanup)
            except TestFailure as failure:
                c.check("-", "the run against the node reached its end", False, str(failure))
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="The device client of rfed/, checked against RFed.md, Channel.md and the node.")
    p.add_argument("--base-port", type=int, default=47460,
                   help="the 127.0.0.1 port the rig listens on; the two after it must be free too (default %(default)s)")
    p.add_argument("--only", nargs="+", choices=["units", "node"], metavar="PART", help="run only these: units, node")
    code = harness.run("client", body(p.parse_args()))
    os._exit(code)
