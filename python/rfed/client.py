"""A device's session with one RFed node (spec/RFed.md sections 2, 3, 4 and 10).

`RFedClient` is one device, an identity whose `lxmf.delivery` address is its
Device Address, holding one link to one node's `rfed.link` address. A device
that also uses a backup node (section 7) has a second client for that node.

    client = RFedClient(identity)               Reticulum already runs in this process
    client.on_message = handle                  takes the posts the node delivers on the link (3.4)
    client.connect(node_link_address)           the link, and Reticulum's identify on it (3.1)
    client.hello()                              nothing else is served before its answer (3.2)
    client.subscribe("team.news", wake=True)    4.1
    client.publish("team.news", "Hello")        stamped at the cost that applies (4.2)
    page = client.pull("team.news")             what was queued for the device (3.5, 4.4)
    client.close()

A request names a channel by its name or by its hash. The client reads a
post only with the channel's name, and it learns the name when a call is
given it. `subscribe` and `publish` make LXMF posts of a channel;
`subscribe_raw` and `publish_raw` make raw ones (channel.py).

Each request blocks the calling thread until Reticulum reports its answer,
or reports that none will come: the link closed, or the request failed at
Reticulum's own timeout. The client sets no timer of its own and sends
nothing a second time. A request that fails raises; the next attempt is the
caller's, at its next event. Call the client from a thread that may wait,
never from a UI thread.

A node answers a request on a fast link within 5 seconds, so the client logs
an answer that took longer on a link whose round trip is 1 second or less. A
link with a longer round trip, as over LoRa, has no such bound. A request or
an answer that travels as a Resource is not timed either, since it is judged
by its progress.

The names `rfed` 0.2.0 gave some of these things (`RFedRefused`, `PullPage`,
`Page.posts`, `node_hash`, `node_name()`, `node_backup()`) still work until
the next major version, each with a DeprecationWarning.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

import RNS
from RNS.vendor import umsgpack

from . import _deprecation
from .channel import (DecodedPost, PackedPost, channel_hash_of, generate_channel_stamp, pack_post, pack_raw_post,
                      unpack_post, unpack_raw_post)
from .constants import (APP_NAME, HASH_LENGTH, LINK_ASPECT, PATH_CHANNEL_DELIVERY, PATH_CHANNEL_PUBLISH,
                        PATH_CHANNEL_PULL, PATH_CHANNEL_SUBSCRIBE, PATH_CHANNEL_UNSUBSCRIBE, PATH_FORGET,
                        PATH_HELLO, PATH_LXMF_DELIVERY, POST_BYTES, REFUSAL_FAILED, REFUSAL_INVALID,
                        REFUSAL_NO_HELLO, REFUSAL_NO_IDENTITY, REFUSAL_STAMP_INVALID, REFUSAL_TOO_LARGE, VERSION)

__all__ = ["AfterHello", "DecodedPost", "HelloAnswer", "NodeAnnounce", "NotAccepted", "NotAnswered", "PackedPost",
           "Page", "Registrations", "RFedClient", "Unreadable", "heard_node", "node_link_address"]

FAST_LINK_ANSWER = 5.0      # seconds a node has to answer on a fast link
FAST_LINK_ROUND_TRIP = 1.0  # a link with a longer round trip is a slow one


# ── Answers that are not acceptances ────────────────────────────────────────

class NotAccepted(Exception):
    """A request the node did not accept: refused with a reason, `[false, reason]` (section 3.3).

    `reason` is the node's reason, such as "stamp_invalid", and `request` the
    request's path. The client raises two refusals itself, as the node would
    give them, without sending the request: `no_hello` before the hello is
    answered, and `too_large` for a post of more than 1,000,000 bytes.

    The two subclasses are answers that are no refusal: one in a form the
    standard does not give (`Unreadable`), and none at all (`NotAnswered`).
    For those, `reason` says what happened, and `refused` is False.
    """

    refused = True

    def __init__(self, reason, request=None):
        super().__init__(reason, request)
        self.reason = reason
        self.request = request

    def __str__(self):
        said = f"refused: {self.reason}" if self.refused else self.reason
        return f"{self.request} {said}" if self.request else said


class Unreadable(NotAccepted):
    """An answer in no form the standard gives: a node of another version, or a fault at one end."""
    refused = False


class NotAnswered(NotAccepted):
    """No answer came: no link, no path to the node, the link closed first, or the request failed."""
    refused = False


def _accepted(answer, request):
    """What follows `true` in an accepted answer; raises for any other answer."""
    if not isinstance(answer, list) or not answer or not isinstance(answer[0], bool):
        raise Unreadable(f"answered {answer!r}, which does not start with a bool", request)
    if answer[0]:
        return answer[1:]
    if len(answer) > 1 and isinstance(answer[1], str):
        raise NotAccepted(answer[1], request)
    raise Unreadable("refused with no reason", request)


def _is_refusal(answer, reason):
    return isinstance(answer, list) and len(answer) > 1 and answer[0] is False and answer[1] == reason


def _is_hash(value):
    return isinstance(value, bytes) and len(value) == HASH_LENGTH


def _is_uint(value):
    return type(value) is int and value >= 0


# ── Section 2: the node's announce ──────────────────────────────────────────

def node_link_address(node):
    """The `rfed.link` address of a node, from its RNS.Identity or its identity hash."""
    return RNS.Destination.hash(node if isinstance(node, RNS.Identity) else bytes(node), APP_NAME, LINK_ASPECT)


@dataclass(frozen=True)
class NodeAnnounce:
    """What a node's `rfed.link` announce says: `[bin name, uint | nil cost, uint version, bool backup]`."""
    display_name: str
    stamp_cost: Optional[int]   # the cost of a post in the default tier; None when the node asks none
    version: int                # 3 at a node of the standard
    backup: bool                # whether the node takes backup registrations (section 7)

    @classmethod
    def read(cls, app_data):
        """Read an announce's app_data, or None when it is not a node's.

        Only the msgpack value at the start is read: Reticulum 1.6 can leave
        the announce's stamp, 18 bytes, after it. An old-version node announces
        `[name, cost, version, LXMF cost, LXMF limit]`, with its version in the
        same place; its announce reads with `backup` False, and is not `usable`.
        """
        try:
            items = umsgpack.unpackb(app_data)
        except Exception:
            return None
        if not isinstance(items, list) or len(items) < 3 or not _is_uint(items[2]):
            return None
        name, cost, version = items[0], items[1], items[2]
        if isinstance(name, bytes):
            name = name.decode("utf-8", errors="replace")
        elif name is None:
            name = ""
        elif not isinstance(name, str):
            return None
        if cost is not None and not _is_uint(cost):
            return None
        backup = False
        if version == VERSION:
            if len(items) != 4 or not isinstance(items[0], bytes) or not isinstance(items[3], bool):
                return None
            backup = items[3]
        return cls(name, cost, version, backup)

    @property
    def usable(self):
        """Whether a device of the standard may use the node: it announces version 3."""
        return self.version == VERSION


def heard_node(address):
    """What the newest announce Reticulum holds of the node at this `rfed.link` address says;
    None when it holds none it can read."""
    app_data = RNS.Identity.recall_app_data(bytes(address))
    return NodeAnnounce.read(app_data) if app_data is not None else None


# ── Section 3.2: the hello's answer ─────────────────────────────────────────

def _pairs(value, second, request):
    """A list of [address, x] pairs, each x as `second` reads it; raises when one is not."""
    wrong = Unreadable("not the hello's answer", request)
    if not isinstance(value, list):
        raise wrong
    pairs = []
    for pair in value:
        if not isinstance(pair, list) or len(pair) != 2 or not _is_hash(pair[0]):
            raise wrong
        ok, read = second(pair[1])
        if not ok:
            raise wrong
        pairs.append((pair[0], read))
    return pairs


def _flag(value):
    return isinstance(value, bool), value


def _bridge(value):
    return value is None or _is_hash(value), value


def _count(value):
    return _is_uint(value), value


@dataclass
class HelloAnswer:
    """What the hello's answer says, by position (section 3.2)."""
    channels: List[Tuple[bytes, bool]] = field(default_factory=list)            # 1: channel hash, wake flag
    distros: List[Tuple[bytes, bool]] = field(default_factory=list)             # 2: Distro Address, its announce held
    relays: List[Tuple[bytes, Optional[bytes]]] = field(default_factory=list)   # 3: wake address, bridge or None
    waiting: List[Tuple[bytes, int]] = field(default_factory=list)              # 4: channel hash or Distro Address, items
    lxmf_held: int = 0          # 5: LXMF messages held for the Device Address
    vip_cost: Optional[int] = None  # 6: a VIP's own cost of a post (0: none); None: the announced cost applies

    @classmethod
    def read(cls, answer, request=PATH_HELLO):
        """Read the answer, or raise: a refusal (`no_identity`, `is_distro`, `no_backup`, `invalid`) or another form."""
        items = _accepted(answer, request)
        if len(items) < 6 or not _is_uint(items[4]) or not (items[5] is None or _is_uint(items[5])):
            raise Unreadable("not the hello's answer", request)
        return cls(_pairs(items[0], _flag, request), _pairs(items[1], _flag, request),
                   _pairs(items[2], _bridge, request), _pairs(items[3], _count, request), items[4], items[5])

    def waiting_under(self, hash):
        """How many items wait under a channel hash or Distro Address."""
        return sum(count for waits_under, count in self.waiting if waits_under == hash)


@dataclass
class Registrations:
    """What a device keeps registered at a node, from its own records."""
    channels: List[Tuple[bytes, bool]] = field(default_factory=list)            # channel hash, wake flag
    distros: List[bytes] = field(default_factory=list)                          # Distro Addresses
    relays: List[Tuple[bytes, Optional[bytes]]] = field(default_factory=list)   # wake address, bridge or None


@dataclass
class AfterHello:
    """What a device sends after a hello: only the differences between its records and the
    hello's lists, then the pulls of what waits (section 3.2)."""
    subscribe: List[Tuple[bytes, bool]] = field(default_factory=list)   # lost by the node, or its wake flag differs
    unsubscribe: List[bytes] = field(default_factory=list)              # no longer wanted
    register_distros: List[bytes] = field(default_factory=list)         # lost by the node: register, then announce
    unregister_distros: List[bytes] = field(default_factory=list)
    announce_distros: List[bytes] = field(default_factory=list)         # the node holds no announce of it
    register_relays: List[Tuple[bytes, Optional[bytes]]] = field(default_factory=list)
    unregister_relays: List[Tuple[bytes, Optional[bytes]]] = field(default_factory=list)
    pull_channels: List[bytes] = field(default_factory=list)            # posts wait under a channel still wanted
    pull_distros: bool = False                                          # messages wait under a Distro still wanted
    fetch_lxmf: bool = False                                            # LXMF holds messages for the Device Address

    @classmethod
    def between(cls, own, answer):
        """The differences between `own` (Registrations) and the hello's `answer`. What waits under a
        hash the device no longer wants is not pulled: it stays at the node until it expires (section 10)."""
        after = cls()
        for channel, wake in own.channels:
            if (channel, wake) not in answer.channels:
                after.subscribe.append((channel, wake))
        own_channels = [channel for channel, _ in own.channels]
        after.unsubscribe = [channel for channel, _ in answer.channels if channel not in own_channels]
        held = dict(answer.distros)
        for distro in own.distros:
            if distro not in held:
                after.register_distros.append(distro)
                after.announce_distros.append(distro)
            elif not held[distro]:
                after.announce_distros.append(distro)
        after.unregister_distros = [distro for distro, _ in answer.distros if distro not in own.distros]
        after.register_relays = [relay for relay in own.relays if relay not in answer.relays]
        after.unregister_relays = [relay for relay in answer.relays if relay not in own.relays]
        for hash, count in answer.waiting:
            if count == 0:
                continue
            if hash in own_channels:
                if hash not in after.pull_channels:
                    after.pull_channels.append(hash)
            elif hash in own.distros:
                after.pull_distros = True
        after.fetch_lxmf = answer.lxmf_held > 0
        return after


# ── Section 3.5: a page of a pull ───────────────────────────────────────────

class Page:
    """A page of a pull, `[true, [item, ...], more]`: the items oldest first, and whether more is left."""

    __slots__ = ("items", "more")

    def __init__(self, items=None, more=False, *, posts=None):
        if posts is not None:
            _deprecation.renamed("Page(posts=...)", "Page(items=...)")
            items = posts if items is None else items
        self.items = list(items or [])
        self.more = bool(more)

    @classmethod
    def read(cls, answer, request=PATH_CHANNEL_PULL):
        rest = _accepted(answer, request)
        if (len(rest) < 2 or not isinstance(rest[0], list) or not isinstance(rest[1], bool)
                or not all(isinstance(item, bytes) for item in rest[0])):
            raise Unreadable("not a page", request)
        return cls(rest[0], rest[1])

    @property
    def posts(self):
        _deprecation.renamed("Page.posts", "Page.items")
        return self.items

    def __eq__(self, other):
        return isinstance(other, Page) and (self.items, self.more) == (other.items, other.more)

    def __repr__(self):
        return f"Page(items=<{len(self.items)} items>, more={self.more})"


# ── The client ──────────────────────────────────────────────────────────────

@dataclass
class _Known:
    """A channel the client knows by name, and how it reads its posts."""
    name: str
    raw: bool


class _Session:
    """One link to the node, and the requests still waiting for an answer on it."""

    def __init__(self):
        self.link = None
        self.ready = threading.Event()  # set when the link comes up, or closes first
        self.up = False
        self.closed = False
        self.served = False             # its hello was answered [true, ...]
        self.waiting = set()            # the events of requests on it not yet answered
        self.lock = threading.Lock()

    def came_up(self, link):
        self.up = True
        self.ready.set()

    def went_down(self, link):
        with self.lock:
            self.closed = True
            waiting = list(self.waiting)
        self.ready.set()
        for event in waiting:
            event.set()


_MAKE = object()    # the stamp when none is given: made at the cost that applies


class RFedClient:
    """One device's session with one node: its link, its hello, and its channels.

    `identity` is the device's RNS.Identity, with its private key, and `rns`
    the RNS.Reticulum this process runs (by default, the one it started).

    Set `on_message` to take the posts the node delivers on the link
    (section 3.4). It is called on one of Reticulum's threads with a
    DecodedPost. A return of False, or an exception, says the device could
    not keep the post; any other return is answered `[true]`, the proof of
    delivery. Without a handler the answer is `[false, "failed"]`, and a post
    that cannot be read is answered `[false, "invalid"]`. On a refusal the
    node goes on as if the device held no link: it queues the post for a
    pull, and wakes the device if its subscription asks for wakes (4.3).

    A post can come twice, pushed and then pulled, or from the home node and
    the backup node. `DecodedPost.hash` is the same each time.
    """

    def __init__(self, identity, rns=None):
        self.identity = identity
        self.rns = rns
        self.node_link_address = None       # the node this client connects to
        self.hello_answer = None            # the answer to the last hello on the current link
        self.on_message = None
        self._channels = {}                 # channel hash: _Known
        self._session = None

    # ── who and where ──

    @property
    def device_address(self):
        """The Device Address: the `lxmf.delivery` address of the device's identity."""
        return RNS.Destination.hash(self.identity, "lxmf", "delivery")

    @property
    def link(self):
        """The RNS.Link to the node while it is up, else None."""
        session = self._session
        return session.link if session is not None and session.up and not session.closed else None

    def node_announce(self):
        """What the node's newest announce says, as Reticulum holds it; None when it holds none."""
        return heard_node(self.node_link_address) if self.node_link_address is not None else None

    def stamp_cost(self):
        """The cost of this device's posts at the node: a VIP's own from the hello's answer,
        otherwise the one the node announces. 0 when it asks none; None while no announce of
        the node is known."""
        if self.hello_answer is not None and self.hello_answer.vip_cost is not None:
            return self.hello_answer.vip_cost
        announce = self.node_announce()
        if announce is None:
            return None
        return announce.stamp_cost or 0

    # ── section 3.1: the link ──

    def connect(self, node_link_address=None, *, node_hash=None):
        """Open a link to the node's `rfed.link` address and identify on it with the device's identity.

        Without an address, connect again to the node of the last call. A path
        is asked of the network first when Reticulum has none: NotAnswered when
        none comes in the time Reticulum gives a path request, or when the link
        does not come up. Unreadable when the node's announce says another
        version than 3. An earlier link of this client is closed first.
        """
        if node_hash is not None:
            _deprecation.renamed("connect(node_hash=...)", "connect(node_link_address=...)")
            node_link_address = node_hash
        address = bytes(node_link_address) if node_link_address is not None else self.node_link_address
        if not _is_hash(address):
            raise ValueError(f"a node's link address is {HASH_LENGTH} bytes, not {address!r}")
        if (self.rns or RNS.Reticulum.get_instance()) is None:
            raise RuntimeError("Reticulum is not running in this process: start RNS.Reticulum before connecting")
        self.close()
        self.node_link_address = address
        if not RNS.Transport.has_path(address) and not RNS.Transport.await_path(address):
            raise NotAnswered(f"no path to {RNS.prettyhexrep(address)} came in the time Reticulum gives a path request")
        node = RNS.Identity.recall(address)
        if node is None:
            raise NotAnswered(f"Reticulum has a path to {RNS.prettyhexrep(address)}, but not the node's key")
        announce = heard_node(address)
        if announce is not None and not announce.usable:
            raise Unreadable(f"the node announces version {announce.version}; this client speaks version {VERSION}")
        destination = RNS.Destination(node, RNS.Destination.OUT, RNS.Destination.SINGLE, APP_NAME, LINK_ASPECT)
        if destination.hash != address:
            raise ValueError(f"{RNS.prettyhexrep(address)} is not an {APP_NAME}.{LINK_ASPECT} address")
        # The node's pushes are requests on the device's own link (section 3.4). Reticulum serves a
        # request on a link from the handlers of the destination the link was opened to.
        destination.register_request_handler(PATH_CHANNEL_DELIVERY, self._channel_delivery,
                                             allow=RNS.Destination.ALLOW_ALL)
        destination.register_request_handler(PATH_LXMF_DELIVERY, self._lxmf_delivery, allow=RNS.Destination.ALLOW_ALL)
        session = _Session()
        session.link = RNS.Link(destination, established_callback=session.came_up, closed_callback=session.went_down)
        session.ready.wait()            # Reticulum closes a link that does not come up in its time
        if not session.up or session.closed:
            raise NotAnswered(f"the link to {RNS.prettyhexrep(address)} did not come up")
        session.link.identify(self.identity)
        self._session = session

    def close(self):
        """Close the link. With nothing registered at the node, the device's registration there ends with it."""
        session, self._session = self._session, None
        self.hello_answer = None
        if session is not None and not session.closed:
            session.link.teardown()

    # ── section 3.3: requests ──

    def _ask(self, path, data):
        """Send one request on the link and wait for Reticulum's word on it: the answer as
        Reticulum unpacked it, or NotAnswered."""
        session = self._session
        if session is None:
            raise NotAnswered("the client holds no link to a node: connect first", path)
        done, answered, as_resource = threading.Event(), [], []

        def progress(receipt):
            # Progress before the answer is ready comes only when the answer is a Resource.
            if receipt.get_status() != RNS.RequestReceipt.READY:
                as_resource.append(True)

        with session.lock:
            if session.closed:
                raise NotAnswered("the link to the node has closed: connect again", path)
            session.waiting.add(done)
        sent = time.time()
        try:
            receipt = session.link.request(path, data, response_callback=lambda r: (answered.append(r.get_response()),
                                                                                  done.set()),
                                           failed_callback=lambda r: done.set(), progress_callback=progress)
            if receipt is False:
                raise NotAnswered("Reticulum did not send the request", path)
            done.wait()
        finally:
            with session.lock:
                session.waiting.discard(done)
        took = time.time() - sent
        if not answered:
            raise NotAnswered("the link closed before the answer came" if session.closed
                              else f"the request failed after {took:.1f} s", path)
        # A request that left in one packet has a packet receipt; one sent as a Resource has none.
        one_packet = getattr(receipt, "packet_receipt", None) is not None
        rtt = session.link.rtt
        if (took > FAST_LINK_ANSWER and one_packet and not as_resource and rtt is not None
                and rtt <= FAST_LINK_ROUND_TRIP):
            RNS.log(f"Late on a fast link: {path} was answered after {took:.1f} s, on a link with a round trip "
                    f"of {rtt * 1000:.0f} ms", RNS.LOG_WARNING)
        answer = answered[0]
        if _is_refusal(answer, REFUSAL_NO_IDENTITY) and session is self._session:
            # The node does not know the caller on this link, so the attempt has failed (section 3.1).
            self.close()
        return answer

    def _ready(self, path):
        """Raise, without sending, for a request that cannot be served now: NotAnswered with no link,
        and before the hello the node's own refusal (section 3.1)."""
        session = self._session
        if session is None:
            raise NotAnswered("the client holds no link to a node: connect first", path)
        if session.closed:
            raise NotAnswered("the link to the node has closed: connect again", path)
        if not session.served:
            raise NotAccepted(REFUSAL_NO_HELLO, path)

    def request(self, path, data=None):
        """Any request of section 3.3, answered as the node answered it, unread. For the requests
        this client has no call for: Distros, relays, LXMF propagation, `/backup`."""
        if path not in (PATH_HELLO, PATH_FORGET):
            self._ready(path)
        session = self._session
        answer = self._ask(path, data)
        if path == PATH_HELLO and isinstance(answer, list) and answer and answer[0] is True:
            session.served = True
        return answer

    def _accept(self, path, data):
        self._ready(path)
        _accepted(self._ask(path, data), path)
        return True

    # ── section 3.2: the hello ──

    def hello(self, active=True, since=None):
        """Say hello, and return its answer (HelloAnswer). Every other request but `forget` waits for it.

        `active` False keeps the device's registration at the node silent (a
        backup registration, section 7.1). `since`, a number of seconds, goes
        only with the hello that makes a backup registration active (7.3). A
        hello refused `no_identity` closes the link, since that attempt has
        failed (3.1).
        """
        session = self._session
        read = HelloAnswer.read(self._ask(PATH_HELLO, [bool(active), since]))
        session.served = True
        self.hello_answer = read
        return read

    # ── section 3.6: forget me ──

    def forget(self):
        """`/forget`: end everything the device has registered at the node, at once. What waits
        for it stays, to be pulled until it expires. It may go in place of the hello."""
        _accepted(self._ask(PATH_FORGET, None), PATH_FORGET)
        return True

    # ── section 4: channels ──

    def _know(self, channel, raw):
        """The channel's hash. A name given is kept, with how the channel's posts are read: raw
        when `raw` is True, as LXMF when False, and as before when None (LXMF for a new name)."""
        hash = channel_hash_of(channel)
        if isinstance(channel, str):
            known = self._channels.get(hash)
            if known is None:
                self._channels[hash] = _Known(channel, bool(raw))
            elif raw is not None:
                known.raw = bool(raw)
        return hash

    def _name_of(self, channel, raw):
        """The channel's name, to make a post with. A name new to the client is kept, read as `raw` says."""
        hash = channel_hash_of(channel)
        if hash not in self._channels and isinstance(channel, str):
            self._channels[hash] = _Known(channel, raw)
        known = self._channels.get(hash)
        if known is None:
            raise ValueError(f"a post is made with its channel's name, and the client knows none for {hash.hex()}")
        return known.name

    def subscribe(self, channel, wake=False):
        """Subscribe to a channel of LXMF posts, or change its wake flag. With `wake` the device is
        woken for a post it could not be given live (section 6)."""
        return self._accept(PATH_CHANNEL_SUBSCRIBE, [self._know(channel, False), bool(wake)])

    def subscribe_raw(self, channel, wake=False):
        """Subscribe to a channel of raw posts: each is handed on as it is after its prelude."""
        return self._accept(PATH_CHANNEL_SUBSCRIBE, [self._know(channel, True), bool(wake)])

    def unsubscribe(self, channel):
        """End the subscription. Accepted also when there was none."""
        return self._accept(PATH_CHANNEL_UNSUBSCRIBE, self._know(channel, None))

    def publish(self, channel, content, title="", fields=None, display_name=None, stamp=_MAKE):
        """Post an LXMF message from this device: `content` and `title` as bytes or str, LXMF's
        `fields`, and with `display_name` the poster's Channel Display Name (pack_post)."""
        packed = pack_post(self._name_of(channel, False), self.identity, content, title, fields, display_name)
        return self.publish_post(packed.channel_hash, packed.post, stamp)

    def publish_raw(self, channel, payload, stamp=_MAKE):
        """Post the application's own bytes, after a prelude with this device's key. Nothing signs them."""
        packed = pack_raw_post(self._name_of(channel, True), self.identity, payload)
        return self.publish_post(packed.channel_hash, packed.post, stamp)

    def publish_post(self, channel, post, stamp=_MAKE):
        """`/channel/publish` with a post already made (section 4.2). True when the node took it.

        Without `stamp` the client makes one at `stamp_cost()`, or sends none
        where that is 0; `stamp=None` sends none. A VIP may stamp at the
        announced cost all the same (`generate_channel_stamp` at
        `node_announce().stamp_cost`): every node a post reaches checks its
        stamp at its own cost, and passes on only a post stamped for enough.
        A post refused `stamp_invalid` asks the network for the node's
        announce before the refusal is raised, since the cost may have changed.
        """
        hash, post = self._know(channel, None), bytes(post)
        self._ready(PATH_CHANNEL_PUBLISH)      # before the stamp, which can take seconds to make
        if len(post) > POST_BYTES:
            raise NotAccepted(REFUSAL_TOO_LARGE, PATH_CHANNEL_PUBLISH)
        if stamp is _MAKE:
            stamp, _ = generate_channel_stamp(hash, post, self.stamp_cost() or 0)
        try:
            return self._accept(PATH_CHANNEL_PUBLISH, [hash, post, stamp])
        except NotAccepted as refusal:
            if refusal.refused and refusal.reason == REFUSAL_STAMP_INVALID and self.node_link_address is not None:
                RNS.Transport.request_path(self.node_link_address)
            raise

    def pull(self, channel):
        """One page of the posts queued for the device under a channel (sections 3.5, 4.4), oldest
        first. The node takes them off its queue once the page has arrived."""
        self._ready(PATH_CHANNEL_PULL)
        return Page.read(self._ask(PATH_CHANNEL_PULL, self._know(channel, None)))

    def pull_all(self, channel):
        """Pull page after page until nothing is left, handing each post to `on_message`.

        Returns how many posts the handler took. A post that cannot be read, and
        one the handler refuses, is lost with its page: the node gave it up when
        the page arrived. So a handler must be set first.
        """
        if self.on_message is None:
            raise ValueError("pull_all hands each post to on_message, and none is set: the posts would be lost")
        hash = self._know(channel, None)
        known = self._channels.get(hash)
        if known is None:
            raise ValueError(f"posts are read with their channel's name, and the client knows none for {hash.hex()}")
        taken, more = 0, True
        while more:
            page = self.pull(hash)
            for post in page.items:
                taken += self._hand(known, post) is None
            more = page.more
        return taken

    # ── section 3.4: what the node pushes ──

    def _hand(self, known, post):
        """Read a post and hand it to `on_message`. None when the handler took it, otherwise the
        refusal its push is answered with."""
        handler = self.on_message
        if handler is None:
            return REFUSAL_FAILED
        try:
            decoded = unpack_raw_post(known.name, post) if known.raw else unpack_post(known.name, post)
        except ValueError as error:
            RNS.log(f"A post in channel {known.name!r} could not be read: {error}", RNS.LOG_NOTICE)
            return REFUSAL_INVALID
        try:
            taken = handler(decoded) is not False
        except Exception as error:
            RNS.log(f"on_message raised {error!r} for a post in channel {known.name!r}", RNS.LOG_ERROR)
            taken = False
        return None if taken else REFUSAL_FAILED

    def _channel_delivery(self, path, data, request_id, link_id, remote_identity, requested_at):
        if not (isinstance(data, list) and len(data) == 2 and _is_hash(data[0]) and isinstance(data[1], bytes)):
            return [False, REFUSAL_INVALID]
        known = self._channels.get(data[0])
        if known is None:
            RNS.log(f"A post for channel {data[0].hex()}, whose name this client was not given, stays with the node",
                    RNS.LOG_DEBUG)
            return [False, REFUSAL_FAILED]
        refusal = self._hand(known, data[1])
        return [True] if refusal is None else [False, refusal]

    def _lxmf_delivery(self, path, data, request_id, link_id, remote_identity, requested_at):
        # This client takes no LXMF message on its link: LXMF keeps it for the device to fetch (section 8).
        return [False, REFUSAL_FAILED]

    # ── the names of rfed 0.2.0 ──

    @property
    def node_hash(self):
        _deprecation.renamed("RFedClient.node_hash", "RFedClient.node_link_address")
        return self.node_link_address

    def node_name(self):
        _deprecation.renamed("RFedClient.node_name()", "RFedClient.node_announce().display_name")
        announce = self.node_announce()
        return announce.display_name.encode("utf-8") if announce is not None else None

    def node_backup(self):
        _deprecation.renamed("RFedClient.node_backup()", "RFedClient.node_announce().backup")
        announce = self.node_announce()
        return announce.backup if announce is not None else None


_RENAMED = {"RFedRefused": ("NotAccepted", NotAccepted), "PullPage": ("Page", Page)}


def __getattr__(name):
    if name in _RENAMED:
        new, value = _RENAMED[name]
        _deprecation.renamed(f"rfed.client.{name}", f"rfed.client.{new}")
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
