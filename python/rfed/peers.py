"""Node peer sync (RFed.md section 9).

Nodes pass channel posts and Distro messages to each other, the way LXMF
propagation nodes pass their messages. A node offers each peer what is new to
that peer, once, and hands over what the peer wants of it. With nothing new,
no link is opened and nothing passes between two nodes.

    9.1  the peers, what is still to offer each, the rounds, the wait after one that failed
    9.2  /node/offer, answered only to a peer; the hand-over, a Reticulum Resource
         with no request, accepted only where the node asked for items; the two limits
    9.3  taking items in, and holding off a peer whose item did not pass
    7.2  /backup: the peer the node names to a device as its backup node

What the node knows of its peers is in store.py. The `peers` table says who
they are, when each was last heard, and the wait that runs for each. The
`to_offer` table holds, for each peer of this standard, the ids of the items
the node has still to offer it. All of it is kept over a restart. The store
notes an item as still to offer in the transaction that stores it
(`Store.put`), whichever way the item came, and drops the note with the item
or with the peer.

A round is one object, and nothing of the node waits on it. One thread starts
the rounds that have something to do, and sleeps until the next one has. Each
step of a round after that is called by Reticulum, on a thread of Reticulum's:
the link came up, an answer arrived, a hand-over was concluded. No round holds
the store's lock while it waits for the network.

No timer of the node's own ends a round. Reticulum does, by one of these, and
each reaches `Round.end`:

    the link's closed callback      the link could not be made, or it closed
    the request's failed callback   a request that left as a Resource failed,
                                    or was not answered within Reticulum's
                                    request timeout
    the packet receipt's timeout    a request that left in one packet was not
                                    answered within that timeout
    the request's response          the answer came
    the Resource's callback         a hand-over arrived whole, was not accepted,
                                    or did not arrive

One request Reticulum does not end (RNS 1.5.2; tests/stock.py shows it): one
it sends as more than one Resource, over about a megabyte, that is never
answered. The asking end is told nothing while the link is up. An offer of
more than about 26,000 entries is such a request, so a round whose offer of
that size is never answered stays open until its link closes (RFed.md section
9.1, and Appendix B).

A hand-over waits for no answer, as LXMF's does not: the wanted items go as
one Resource with no request, and Reticulum tells the offering node whether it
arrived whole. It tells it before the node that got the Resource has looked
inside. So the offering node never learns what the peer's check made of an
item, and it crosses off what it sent either way: a peer is handed an item
once.

The answer to /node/offer that names ids leaves as a Reticulum Resource which
the node makes itself (`send`), and the node closes the link when that
Resource does not arrive. RNS 1.5.2 tells the asking program nothing when an
answer's Resource fails on a link that stays up (tests/stock.py shows it). A
closed link it does tell. Every other answer is one packet, and RNS reports
nothing of whether a packet of an answer arrived.

Old-version nodes are in old.py (section 11). They sync the old way: every 10
seconds the node asks a listed one for the list of everything it stores. That
round is `OldRound` there, built on the `Round` of this module. An old-version
node is offered nothing.

Calls into RNS and LXMF that their documentation does not describe are marked
UNDOCUMENTED, each with the reason there is no documented way.
"""

import io
import struct
import tempfile
import threading
import time
import traceback

import RNS
from LXMF import LXStamper
from RNS.vendor import umsgpack

from .channels import STAMP_BYTES, least_worth, post_hash, post_id, stamp_value
from .distros import MARK, message_hash, message_id
from .link import Held, Moving, is_count, is_hash, refuse
from .settings import HOLD_OFF, ROUND_WAIT, VERSION
from .store import LOOKED_UP_AT_ONCE, MESSAGE, POST, SYNC, Full

HOUR = 3600.0       # what the limit for all hand-overs together is counted over (section 9.2)

# What a hand-over puts around an item: hash (16) | stamp length (1) | stamp | item length (4) | item
AROUND_AN_ITEM = 16 + 1 + 4
# The same in an answer to /rfed/get (section 11): hash (16) | id (16) | length (4) | item
AROUND_AN_OLD_ITEM = 16 + 16 + 4


def array_header(count):
    """The bytes a msgpack array of `count` elements begins with."""
    if count < 16:
        return bytes([0x90 | count])
    return b"\xdc" + struct.pack(">H", count) if count < 0x10000 else b"\xdd" + struct.pack(">I", count)


def is_refusal(answer):
    """[false, reason]: neither answer of section 9.2 can be mistaken for it."""
    return type(answer) is list and len(answer) == 2 and answer[0] is False and type(answer[1]) is str


def version_of(app_data):
    """The version a node's announce tells: position 2 of its app_data (section 2). None when it tells none."""
    try:
        said = umsgpack.unpackb(app_data)
    except Exception:
        return None
    return said[2] if type(said) is list and len(said) > 2 and type(said[2]) is int else None


def takes_backup(app_data):
    """Whether a node's announce says version 3 and backup true (section 2): positions 2 and 3 of its
    app_data."""
    try:
        said = umsgpack.unpackb(app_data)
    except Exception:
        return False
    return type(said) is list and len(said) > 3 and type(said[2]) is int and said[2] == VERSION and said[3] is True


def length_of(kind, stamp, body):
    """The bytes an item takes in a hand-over, from its kind and the lengths of its stamp and
    its body. A Distro Sync message goes with its mark in front."""
    return AROUND_AN_ITEM + stamp + (len(MARK) if kind == SYNC else 0) + body


def offered(data):
    """What comes with /node/offer, as (hash, id, value, distro); None for data of another form."""
    if type(data) is list and all(type(entry) is list and len(entry) == 4 and is_hash(entry[0]) and is_hash(entry[1])
                                  and is_count(entry[2]) and type(entry[3]) is bool for entry in data):
        return [tuple(entry) for entry in data]
    return None


def items_in(file):
    """The items of a hand-over, read one after another from the open file Reticulum hands a
    Resource over as: (hash, stamp, item) each, laid out as

        hash (16) | stamp length (1 byte) | stamp | item length (4 bytes, big-endian) | item

    Where the data ends in the middle of an item, the last thing given is None. No more than one
    item is in memory at a time: a hand-over may be 100 MB. And nothing is read that the file
    does not hold: an item length is a peer's word, and one that says four gigabytes where a few
    bytes follow costs the node no memory.
    """
    left = file.seek(0, io.SEEK_END)        # the bytes of the file that are not read yet
    file.seek(0)

    def read(length):
        nonlocal left
        if length > left:
            return None
        left -= length
        return file.read(length)

    while left:
        head = read(17)
        rest = read(head[16] + 4) if head is not None else None
        item = read(struct.unpack(">I", rest[-4:])[0]) if rest is not None else None
        if item is None:
            yield None
            return
        yield head[:16], rest[:-4], item


def send(links, held, request, parts, what):
    """Send one msgpack value as the answer to the request `request` on the link of `held`.

    `parts` are the value's bytes, in pieces. The answer leaves as a Reticulum
    Resource whatever its size, as a pulled page does (Links.page), and
    without compression: what a node stores is encrypted, and does not get
    smaller. When the Resource does not arrive, the node closes the link. That
    is what ends the asking node's round: Reticulum tells the asking program
    that its link closed, and tells it nothing of an answer that failed.
    """
    watch = Moving(links, held, what)

    def concluded(resource):
        watch.moved()
        if resource.status != RNS.Resource.COMPLETE:
            RNS.log(f"{what} on {held.link} did not arrive. The link is closed, so that the asking node's round ends",
                    RNS.LOG_VERBOSE)
            held.link.teardown()

    # UNDOCUMENTED arguments `request_id` and `is_response`: they make the Resource
    # the answer to the request, as RNS itself does for an answer too large for a
    # packet. RNS would compress such an answer, and reports nothing of how it went.
    # [request, value] is a msgpack array of two: the byte 0x92, and then the two.
    RNS.Resource(b"".join([b"\x92", umsgpack.packb(request), *parts]), held.link, auto_compress=False, callback=concluded,
                 progress_callback=lambda resource: watch.moved(), request_id=request, is_response=True)


class Allowance:
    """What the node may hand over in an hour, to all nodes together (section 9.2).

    The first hour begins when the node starts, and each next one with the
    first hand-over 3600 seconds or more after the last began. It is kept
    in memory: a node that starts again begins a new hour.
    """

    def __init__(self, limit, now):
        self.limit, self.began, self.used = limit, now, 0

    def left(self, now):
        """The bytes a hand-over that is made now may carry. It begins a new hour when the last
        one began 3600 seconds ago or more."""
        if now - self.began >= HOUR:
            self.began, self.used = now, 0
        return self.limit - self.used

    def would_leave(self, now):
        """The same for an offer, which hands nothing over and so begins no hour."""
        return self.limit if now - self.began >= HOUR else self.limit - self.used

    def over(self):
        """When this hour is over: a hand-over from then on begins a new one."""
        return self.began + HOUR


class Peers:
    # What Reticulum hands to `received_announce`: the announces of link addresses,
    # those that answer a path request among them.
    aspect_filter = "rfed.link"
    receive_path_responses = True

    def __init__(self, identity, links, store, settings, channels, distros, propagation):
        self.identity = identity
        self.links = links
        self.store = store
        self.settings = settings
        self.channels = channels
        self.distros = distros
        self.propagation = propagation
        self.own = {RNS.Destination.hash(identity, "rfed", "link")}     # the node's own addresses: never a peer's
        self.rounds = {False: Offering}     # the round the node runs with a peer; old.py adds the one for an old-version node
        self.wake = threading.Event()       # set when the thread that starts rounds has something to look at
        # These change only inside `with self.store`.
        self.running = {}                   # a peer's address -> the round that runs with it: one at a time with a peer
        self.blocked = {}                   # a peer's address -> when this hour is over: it allows none of what is still to offer the peer
        self.held_off = {}                  # a peer's address -> until when it is held off (section 9.3)
        self.stopping = False
        self.hour = Allowance(settings.sync_limit_bytes, time.time())
        with self.store as store:
            store.peers_at_start(time.time())
            self._forget(store, time.time())        # what ran out while the node was stopped
        self.store.on_stored = self.stored
        # A Resource that comes with no request, on any link to the node's link address.
        links.accepts, links.arrived = self._accepts, self._arrived
        links.serve("/backup", self._backup)
        RNS.log(f"Node peer sync: {len(settings.static_peers)} peer(s) listed"
                f"{', and only they are peers' if settings.from_static_only else ''}. One hand-over carries up to "
                f"{settings.channel_transfer_limit_mb:g} MB, all hand-overs of an hour {settings.channel_sync_limit_mb:g} MB",
                RNS.LOG_NOTICE)
        # Documented: Transport.register_announce_handler, with `aspect_filter` and
        # `receive_path_responses` above and the five arguments of `received_announce`.
        RNS.Transport.register_announce_handler(self)

    def open(self, destination):
        """Answer /node/offer on the node's link address (section 9.2). It does not go through
        `Links.serve`: a peer says no hello, and is known by its identity alone."""
        destination.register_request_handler("/node/offer", self._offer, allow=RNS.Destination.ALLOW_ALL)

    def start(self):
        """Run rounds from now on. The node calls it once it has announced itself: a peer that
        does not list this node answers it only once it has heard that announce."""
        threading.Thread(target=self._run, daemon=True).start()

    def stop(self):
        """The node is stopping: close the links of the rounds that run, those that have come up.
        Nothing is noted of them: the node's own stop is no failure of a peer's. From here on no
        round begins and none takes a further step."""
        with self.store:
            self.stopping = True
            running = list(self.running.values())
        self.wake.set()
        for round in running:
            round.close()

    # ---- 9.1 Peers -------------------------------------------------------------

    def received_announce(self, destination_hash, announced_identity, app_data, announce_packet_hash, is_path_response):
        """Reticulum has heard the announce of a link address. It calls this on a thread of its own.

        A node whose announce tells version 3 becomes a peer, unless the
        node takes only its listed peers. An announce that answers a path
        request makes no new peer and does not count as hearing one, as LXMF
        has it for its own peers: the node asked for it itself. Any announce
        of a peer ends the wait that follows a round which failed.
        """
        if destination_hash in self.own:
            return
        version, now = version_of(app_data), time.time()
        # Section 11: the same node's `rfed.node` address, listed. The node syncs with it as
        # with an old-version node, and loses every stamp on the way.
        if version == VERSION and RNS.Destination.hash(announced_identity, "rfed", "node") in self.settings.static_peers:
            RNS.log(f"The settings list {RNS.prettyhexrep(RNS.Destination.hash(announced_identity, 'rfed', 'node'))}, the old "
                    f"address of a node of this standard. Listed so, its items arrive without their stamps and its Distro "
                    f"Sync messages without their mark. List its link address {RNS.prettyhexrep(destination_hash)} in its place",
                    RNS.LOG_WARNING)
        with self.store as store:
            self._forget(store, now)
            peer = store.peer(destination_hash)
            listed = destination_hash in self.settings.static_peers
            if peer is None:
                if version != VERSION or is_path_response or self.settings.from_static_only:
                    return
                store.add_peer(destination_hash, now)
                RNS.log(f"Node {RNS.prettyhexrep(destination_hash)} announced itself (version {VERSION}): it is a peer now. "
                        f"It is offered what the node stores from now on", RNS.LOG_NOTICE)
            elif version != VERSION and not listed:
                return      # a peer by its announces only, and this one is not of this standard
            else:
                self.heard(store, peer, False, is_path_response, now)
            if listed and version != VERSION:
                RNS.log(f"Listed peer {RNS.prettyhexrep(destination_hash)} announces version {version}, not {VERSION}: "
                        f"it will not answer the requests of node peer sync", RNS.LOG_WARNING)
        self.wake.set()

    def heard(self, store, peer, old, is_path_response, now):
        """A peer has announced itself. `peer` is its row in the store, and `old` says which kind of
        node the announce shows it to be."""
        address, kind, _, wait, due = peer
        if kind is None:
            self._is(store, address, old)       # a listed address: now it is known whose it is
        if not is_path_response:
            store.peer_heard(address, now)
        if wait > ROUND_WAIT and due > now:
            store.end_wait(address, now)
            RNS.log(f"Peer {RNS.prettyhexrep(address)} announced itself: the wait is over", RNS.LOG_VERBOSE)

    def _forget(self, store, now):
        """Forget the peers whose time has run out (section 9.1), each with what was still to offer
        it. No timer does it: the node looks whenever it looks at its peers."""
        for address in store.forget_peers(now):
            self.blocked.pop(address, None)
            self.held_off.pop(address, None)
            RNS.log(f"Peer {RNS.prettyhexrep(address)} is forgotten: not heard for 14 days", RNS.LOG_NOTICE)

    def _kind(self, store, address):
        """Which kind of node a listed address belongs to, once Reticulum knows the identity behind
        it: False a node of this standard (the identity makes it an `rfed.link` address), True an
        old-version node (an `rfed.node` address). None while that is not known."""
        identity = RNS.Identity.recall(address)
        if identity is not None:
            for old, aspect in ((False, "link"), (True, "node")):
                if RNS.Destination.hash(identity, "rfed", aspect) == address:
                    self._is(store, address, old)
                    return old
        return None

    def _is(self, store, address, old):
        """The node has learnt which kind of node a listed address belongs to."""
        store.peer_is(address, old)
        RNS.log(f"Listed peer {RNS.prettyhexrep(address)} is {'an old-version node' if old else 'a node of this standard'}"
                f": the address is its rfed.{'node' if old else 'link'}", RNS.LOG_NOTICE)

    # ---- 7.2 The backup node ---------------------------------------------------

    def _backup(self, caller, data):
        """/backup: name a backup node for the caller (section 7.2). The answer is
        [true, the peer's link address], or [true, nil] where no peer may be named.

        The peers that may be named are those whose last round with this node
        worked, and whose newest announce, as Reticulum at the node holds it,
        says version 3 and backup: a listed peer whose announce the node has
        not heard is not one of them. A peer the node has had no round with
        yet, or whose last round failed, is not named: the node named must take
        this node's items, and its rounds must reach it. A listed peer comes
        before one the node has only heard, and of those the nearest: the
        fewest hops, as Reticulum knows them, and a peer with no path known
        last. Among equals, any one. The node never names itself, and keeps no
        record of whom it named.
        """
        if data is not None:
            return refuse("invalid")
        with self.store as store:
            self._forget(store, time.time())
            addresses = [peer[0] for peer in store.peers()]
            worked = store.worked_peers()
        # Documented: Identity.recall_app_data, Transport.has_path and Transport.hops_to.
        takers = [address for address in addresses
                  if address not in self.own and takes_backup(RNS.Identity.recall_app_data(address))]
        named = [address for address in takers if address in worked]
        if not named:
            RNS.log("A device asked for a backup node: " + (f"none is named. {len(takers)} peer(s) take backup, and the last "
                                                            f"round with each of them has not worked, or none has run yet"
                                                            if takers else "no peer takes backup"), RNS.LOG_VERBOSE)
            return [True, None]

        def order(address):
            hops = RNS.Transport.hops_to(address) if RNS.Transport.has_path(address) else float("inf")
            return (address not in self.settings.static_peers, hops)
        chosen = min(named, key=order)
        RNS.log(f"A device asked for a backup node: {RNS.prettyhexrep(chosen)} is named, of {len(named)} peer(s) that take backup "
                f"and whose last round worked ({len(takers)} take backup)", RNS.LOG_VERBOSE)
        return [True, chosen]

    def knows(self, address):
        """Whether the caller whose identity gives this link address is a peer (section 9.2): the
        address is one the settings list, or one whose announce the node has heard."""
        with self.store as store:
            self._forget(store, time.time())
            peer = store.peer(address)
            if peer is not None and peer[1] is None:
                self._is(store, address, False)     # a listed address, and its owner has just shown that it is a link address
        return peer is not None

    # ---- 9.1 What is still to offer, and the rounds ---------------------------------

    def stored(self, kind, stamp, body):
        """The store has taken an item in (`Store.on_stored`: the item is on disk, and noted as
        still to offer). A peer that waits for the hour to be over waits on, unless this item
        fits what the hour has left."""
        if self.blocked and length_of(kind, stamp, body) <= min(self.settings.transfer_limit_bytes,
                                                                self.hour.would_leave(time.time())):
            with self.store:
                self.blocked.clear()
        self.wake.set()

    def _run(self):
        """Start each round when there is something for it to do, and sleep until the next one has.

        The sleep ends early when something has changed: an item was stored,
        a peer announced itself, a round ended, the node is stopping.
        """
        try:
            self._rounds()
        except Exception:
            # Never silent. Nothing starts it again: an error here is a fault to be found.
            RNS.log(f"Node peer sync has stopped, and no round will run until the node is started again:\n"
                    f"{traceback.format_exc()}", RNS.LOG_CRITICAL)

    def _rounds(self):
        while True:
            begin, sleep, now = [], None, time.time()
            with self.store as store:
                if self.stopping:
                    return
                self._forget(store, now)
                waiting = store.offered_to()
                for address, old, _, _, due in store.peers():
                    if address in self.running or address in self.own:
                        continue
                    if old == 0:
                        # A node of this standard: a round only while something is still to offer
                        # it, and not while the hour allows none of that.
                        if address not in waiting:
                            continue
                        due = max(due, self.blocked.get(address, 0))
                    if due > now:
                        sleep = due - now if sleep is None else min(sleep, due - now)
                        continue
                    self.blocked.pop(address, None)
                    if old is None:
                        # A listed address. Until the node knows whose it is, it asks the
                        # network for the path and does nothing else with it.
                        old = self._kind(store, address)
                        if old is False and address not in waiting:
                            continue
                    self.running[address] = round = self.rounds[bool(old)](self, address)
                    begin.append(round)
            for round in begin:
                round.step(round.begin)
            self.wake.wait(sleep)
            self.wake.clear()

    def offer(self, store, address, now):
        """What the node offers the peer now: [[hash, id, value, distro], ...], the oldest first.

        An offer holds no more than the node's limits would let it hand over
        if the peer wanted all of it (section 9.2): `channel_transfer_limit_mb`
        in one hand-over, and what this hour's `channel_sync_limit_mb` has
        left. An item that does not fit is passed over for this offer, and
        the ones after it are still looked at. An item larger than one
        hand-over may carry, or than a whole hour allows, is crossed off: it
        would never go. When
        the hour allows none of what is left, the peer waits for the hour to
        be over (`blocked`), and the node runs no round with it until then.
        """
        most = min(self.settings.transfer_limit_bytes, self.settings.sync_limit_bytes)
        room = min(self.settings.transfer_limit_bytes, self.hour.would_leave(now))
        entries, never, size, passed_over = [], [], 0, 0
        for hash, id, worth, kind, stamp, body in store.to_offer(address):
            length = length_of(kind, stamp, body)
            if length > most:
                never.append(id)
            elif size + length <= room:
                entries.append([hash, id, worth, kind != POST])
                size += length
            else:
                passed_over += 1
        if never:
            store.cross_off(address, never)
            RNS.log(f"{len(never)} item(s) are not offered to peer {RNS.prettyhexrep(address)}, now or later: each is larger than "
                    f"the {most} bytes one hand-over may carry", RNS.LOG_WARNING)
        if passed_over and not entries:
            self.blocked[address] = self.hour.over()
            RNS.log(f"Peer {RNS.prettyhexrep(address)} is offered nothing for now: {passed_over} item(s) are still to offer it, "
                    f"and this hour's {self.settings.sync_limit_bytes} bytes have {self.hour.would_leave(now)} left. They go once "
                    f"the hour is over, in {self.hour.over() - now:.0f} s", RNS.LOG_VERBOSE)
        return entries

    def cross_off(self, address, ids):
        """These items are no longer to offer to the peer. A few hundred go in one transaction, so
        that the lock is never held for long."""
        ids = list(ids)
        for at in range(0, len(ids), LOOKED_UP_AT_ONCE):
            with self.store as store:
                store.cross_off(address, ids[at:at + LOOKED_UP_AT_ONCE])

    def wanted(self, entries):
        """What the node wants of what is offered, as (hash, id, distro), in the order offered (section 9.2).

        `entries` are (hash, id, value, distro). The node wants an entry when
        it does not remember that id (section 10: no item with it has arrived
        here in the last 180 days), and

            distro is false, and hash is a channel one of its devices subscribes to
                    and no Distro Address registered here, and
                value >= the cost the node announces, less its flexibility
            or distro is true, and hash is a Distro Address one of its devices is registered under, and
                value >= the cost LXMF asks here for a propagation stamp, less LXMF's flexibility

        A silent registration counts like an active one (section 7.2). An
        old-version node tells neither value nor kind (section 11): there both
        are None, the hash and the id decide alone, and the kind is what the
        hash is at this node. An id an old-version node gave to an item counts
        as remembered with that item's own id, whoever offers it.

        The ids the node remembers are never loaded for this. Of what is
        offered, the ids that could be wanted are looked up in the store, a
        few hundred in one transaction, so the lock is never held for long
        and nothing is read but what a peer offers.
        """
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            channels, distros = store.of_devices()
        least = {True: self.propagation.asks()[0], False: least_worth(self.settings.default)}
        # What the node's devices are here for and what is worth enough: each id once, in the
        # order it was offered. An id that is offered twice is asked for once.
        might = {}
        for hash, id, value, distro in entries:
            if distro is None:
                distro = hash in distros
            here = hash in distros if distro else hash in channels and hash not in distros
            if here and id not in might and (value is None or value >= least[distro]):
                might[id] = (hash, id, distro)
        might, wanted = list(might), [might[id] for id in might]
        remembered = set()
        for at in range(0, len(might), LOOKED_UP_AT_ONCE):
            with self.store as store:
                remembered |= store.remembered_of(might[at:at + LOOKED_UP_AT_ONCE])
        return [entry for entry in wanted if entry[1] not in remembered]

    # ---- 9.3 Taking items in ----------------------------------------------------

    def registered(self, hashes):
        """Which of `hashes` are Distro Addresses registered here."""
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            return {hash for hash in hashes if store.is_distro(hash)}

    def take(self, asked, hash, stamp, item, cost, source):
        """Take in one item the peer `source` handed over. The node takes nothing on a peer's word.
        `asked` is what it asked that peer for on this link, id -> (hash, distro), and the entry
        it asked for the item by says what the item is:

            a post (distro false):
                id = first 16 bytes of SHA-256(hash | item)
                a stamp of 32 bytes, or none
                passes when its value is at least the cost this node announces, less its flexibility
            a Distro message (distro true):
                id = first 16 bytes of SHA-256(item)
                the item must begin with hash, or with the mark and then hash
                a stamp of 32 bytes: LXStamper.validate_pn_stamp(item | stamp, cost)
                no stamp: passes only where that cost is 0

            in both cases the node must have asked for the item on this link: an entry it
            wanted there has this hash, and this id as the entry's kind makes it

        Returns (why, new): `why` says why the item does not pass, and is None
        for one that does; `new` says whether it was stored. An item that
        passes and whose id the node has come to remember meanwhile is not
        stored a second time. Raises Full when the node's whole storage is
        smaller than the item.
        """
        if len(stamp) not in (0, STAMP_BYTES):
            return f"its stamp has {len(stamp)} bytes: a stamp has {STAMP_BYTES}, or there is none", False
        stamp = stamp or None
        digest = post_hash(hash, item)
        id = post_id(digest)
        if asked.get(id) == (hash, False):
            worth = stamp_value(digest, stamp)
            if worth < least_worth(self.settings.default):
                return f"its stamp is worth {worth}, and a post needs {least_worth(self.settings.default)} here", False
            return None, self.keep(hash, False, POST, id, item, stamp, worth, digest, source=source)
        marked = not item.startswith(hash) and item.startswith(MARK + hash)
        body = item[len(MARK):] if marked else item
        digest = message_hash(body)
        id = message_id(body, digest, marked)
        if asked.get(id) != (hash, True):
            return "it was not asked for on this link", False
        if not (marked or item.startswith(hash)):
            return "it does not begin with the Distro Address it came under", False
        if stamp is None:
            if cost > 0:
                return f"it has no stamp, and LXMF asks {cost} here", False
            worth = 0
        else:
            # UNDOCUMENTED function `LXStamper.validate_pn_stamp`: LXMF documents no stamper calls. The
            # standard names this one. Its third answer is what the stamp is worth, None when it does not pass.
            worth = LXStamper.validate_pn_stamp(item + stamp, cost)[2]
            if worth is None:
                return f"its stamp is not worth the {cost} LXMF asks here", False
        return None, self.keep(hash, True, SYNC if marked else MESSAGE, id, body, stamp, worth, digest, source=source)

    def keep(self, hash, is_distro, kind, id, body, stamp, worth, digest, given=None, source=None):
        """Store an item another node handed over, and fan it out: by the Distro Fanout when its
        hash is a Distro Address registered here, by the Channel Fanout otherwise, never both.

        It is the same fan-out, in the same transaction, as for an item a
        device hands in, so everything of sections 3.4, 6 and 7 holds for it:
        pushed to a device that holds its link, queued and woken for
        otherwise, and only kept for a silent registration. An item whose id
        the node remembers (section 10) is not stored and not fanned out
        again, also when the store has let the item itself go.

        `source` is the peer of this standard that handed the item over. The
        item is from now on still to offer to every peer but that one, which
        has it (section 9.1). `given` is the id an old-version node knows the
        item by (section 11): it is remembered beside the item's own, whether
        the item was new here or not, so the node does not ask for it under
        that id again.

        An item whose hash has become a Distro Address registered here, or
        has stopped being one, since the node asked for it is left out, with
        no fault of the peer's (section 9.3). Returns whether the item was
        new here. Raises Full when the node's whole storage is smaller than
        the item.
        """
        now = time.time()
        with self.store as store:
            store.expire(now, self.links.holds_link)
            if store.is_distro(hash) != is_distro:
                RNS.log(f"An item under {RNS.prettyhexrep(hash)} is left out: a device registered under that hash, or the last "
                        f"one left it, since the node asked for the item", RNS.LOG_VERBOSE)
                return False
            new = not store.remembers(id)
            if new:
                store.put(id, kind, hash, body, stamp, worth, digest, now, source=source)
                pushes = (self.distros.fanout(store, hash, kind, id, digest, now) if is_distro
                          else self.channels.fanout(store, hash, id, digest, now))
            elif source is not None:
                store.cross_off(source, [id])       # the peer handed over an item the node holds: it is not offered it
            if given is not None and given != id:
                store.give_id(given, id)
        if new and is_distro:
            self.links.push(pushes, "/lxmf/delivery", body)
        elif new:
            self.links.push(pushes, "/channel/delivery", [hash, body])
        return new

    # ---- 9.2 The offer, answered ---------------------------------------------------

    def _answer(self, path, link_id, remote_identity, make):
        """Answer a request of section 9.2 with make(held, address), where `held` is the caller's
        link and `address` the link address the caller's identity gives. The refusals, in this order:

            no identity on the link                 [false, "no_identity"]
            that address is not one of the peers    [false, "not_a_peer"]
            the peer is held off (section 9.3)      [false, "throttled"]
            data of another form                    [false, "invalid"]      (by `make`)
            an error of the node's own              [false, "failed"]
        """
        try:
            held = self.links.links.get(link_id)
            if held is None:
                return None             # the link closed while the request was on its way in
            if remote_identity is None:
                return refuse("no_identity")
            address = RNS.Destination.hash(remote_identity, "rfed", "link")
            if not self.knows(address):
                return refuse("not_a_peer")
            if self.holds_off(address):
                RNS.log(f"{path} of peer {RNS.prettyhexrep(address)} is refused: it is held off", RNS.LOG_DEBUG)
                return refuse("throttled")
            return make(held, address)
        except Exception:
            # Never silent: the caller is told, and the log says why.
            RNS.log(f"{path} failed:\n{traceback.format_exc()}", RNS.LOG_ERROR)
            return refuse("failed")

    def holds_off(self, address):
        """Whether the peer is held off now (section 9.3): its offers are refused, and no Resource
        of its is accepted. No timer ends the hold: the node looks when the peer comes."""
        with self.store:
            until = self.held_off.get(address)
            if until is not None and until <= time.time():
                del self.held_off[address]
                until = None
        return until is not None

    def _offer(self, path, data, request_id, link_id, remote_identity, requested_at):
        """/node/offer. Data: one entry for each item the peer offers,

            [ [bin(16) hash, bin(16) id, uint value, bool distro], ... ]

        Answer: [true, [bin(16) id, ...]], the ids the node wants, which may
        be none (`wanted`). The node notes on the caller's link what it asked
        for, and of whom: only that may be handed to it there (section 9.3).
        And what the peer offers, the peer has: every item of the offer that
        the node holds is crossed off from what the node has still to offer
        that peer.
        """
        def make(held, address):
            entries = offered(data)
            if entries is None:
                return refuse("invalid")
            self.cross_off(address, [id for _, id, _, _ in entries])
            wanted = self.wanted(entries)
            RNS.log(f"Peer {RNS.prettyhexrep(address)} offers {len(entries)} item(s): {len(wanted)} wanted", RNS.LOG_DEBUG)
            if not wanted:
                return [True, []]
            held.asked.update((id, (hash, distro)) for hash, id, distro in wanted)
            held.peer = address
            # [true, [id, ...]]: a msgpack array of two, `true`, and an array of bins of 16 bytes.
            send(self.links, held, request_id, [b"\x92\xc3", array_header(len(wanted)), *(b"\xc4\x10" + id for _, id, _ in wanted)],
                 "The answer to /node/offer")
            return None                 # the Resource is the answer: RNS sends nothing more

        return self._answer(path, link_id, remote_identity, make)

    # ---- 9.2 and 9.3 The hand-over, taken in ----------------------------------------

    def _accepts(self, held, advertisement):
        """Reticulum asks whether the node accepts a Resource that comes with no request on the
        link `held` (section 9.2). It does only on a link where it has asked for items: from a peer
        whose offer on that link it has answered with ids, and that it does not hold off.

        Reticulum asks once for each piece of a Resource that it sends in more
        than one (over about a megabyte), since it advertises each piece by
        itself. A Resource the node does not accept is rejected by Reticulum,
        which tells its sender at once. Nobody is held off for one.
        """
        try:
            if held.peer is None:
                why = "the node has asked for nothing on this link"
            elif not self.knows(held.peer):
                why = f"{RNS.prettyhexrep(held.peer)}, whose offer the node answered there, is no peer any more"
            elif self.holds_off(held.peer):
                why = f"peer {RNS.prettyhexrep(held.peer)} is held off"
            else:
                return True
            # Documented for what Reticulum hands this callback: `get_data_size`.
            RNS.log(f"A Resource of {advertisement.get_data_size()} bytes that came with no request on {held.link} is not "
                    f"accepted: {why}", RNS.LOG_VERBOSE)
        except Exception:
            RNS.log(f"A Resource that came with no request on {held.link} is not accepted: the node met an error of its own:\n"
                    f"{traceback.format_exc()}", RNS.LOG_ERROR)
        return False

    def _arrived(self, held, resource):
        """Reticulum has concluded a Resource the node accepted on the link `held`: a hand-over.

        Reticulum calls this on a thread of its own, once for a whole
        Resource however many pieces it came in, and after it has told the
        sender that the Resource arrived. So nothing can be answered here any
        more. An error of the node's own is written to the log, and the items
        of the hand-over that were not stored yet are lost to the node from
        that peer, which has crossed them off (section 9.3). It is the same
        at an LXMF node.
        """
        peer = f"peer {RNS.prettyhexrep(held.peer)}"
        if resource.status != RNS.Resource.COMPLETE:
            RNS.log(f"A hand-over of {peer} did not arrive whole. Nothing of it is taken", RNS.LOG_VERBOSE)
            return
        try:
            # Documented by RNS's Filetransfer example: `data` of a Resource that has arrived is an open file.
            with self.links.together():     # section 6.1: the wakes for these items come due together
                self.take_in(held, held.peer, peer, resource.data)
        except Exception:
            RNS.log(f"The node met an error of its own while it took in what {peer} handed over. What it had not stored of that "
                    f"hand-over by then is not taken, and that peer does not offer it again:\n{traceback.format_exc()}", RNS.LOG_ERROR)

    def take_in(self, held, address, peer, file):
        """Take in a hand-over that Reticulum has given the node whole, as the open file `file`
        (section 9.3). The items are in it one after another, each as

            hash (16) | stamp length (1 byte) | stamp | item length (4 bytes, big-endian) | item

        with a Distro Sync message's mark in front of it. Each is checked
        (`take`), and the ones that pass are stored and fanned out. When one
        does not pass, or the data ends in the middle of an item, the others
        are kept all the same; the node then closes the link and holds the
        peer off: for 180 seconds its offers are refused with "throttled" and
        no Resource of its is accepted, as LXMF does with a peer whose
        messages fail their stamps. The hold is kept in memory, so a restart
        ends it, as at an LXMF node.

        Two kinds of item pass and are still left out, with no fault of the
        peer's: one whose hash has changed its kind here since the node asked
        for it (`keep`), and one larger than the node's whole storage.
        """
        cost = self.propagation.asks()[0]
        count = new = failed = 0
        whole = True
        for found in items_in(file):
            if found is None:
                whole = False
                break
            count += 1
            hash, stamp, item = found
            try:
                why, stored = self.take(held.asked, hash, stamp, item, cost, address)
            except Full as full:
                RNS.log(f"An item that {peer} handed over under {RNS.prettyhexrep(hash)} is left out: {full}", RNS.LOG_WARNING)
                continue
            new += stored
            if why is not None:
                failed += 1
                RNS.log(f"An item that {peer} handed over under {RNS.prettyhexrep(hash)} did not pass: {why}. It is not stored",
                        RNS.LOG_WARNING)
        if not failed and whole:
            RNS.log(f"{peer[0].upper()}{peer[1:]} handed over {count} item(s): {new} taken in", RNS.LOG_DEBUG)
            return
        with self.store:
            self.held_off[address] = time.time() + HOLD_OFF
        RNS.log(f"{peer[0].upper()}{peer[1:]} handed over {count} item(s): {new} taken in, "
                f"{f'{failed} did not pass' if failed else 'and the data ended in the middle of an item'}. The link is closed, and "
                f"for {HOLD_OFF:g} s its offers are refused and no Resource of its is accepted", RNS.LOG_WARNING)
        if self.links.links.get(held.id) is held:
            held.link.teardown()

    # ---- 9.2 The hand-over, made ----------------------------------------------------

    def chosen(self, ids, old=False):
        """Which of the items asked for go into a hand-over that is made now, each as (the id it
        was asked for by, the item's own id), in the order asked.

        A hand-over goes up to the node's two limits (sections 9.2 and 10):
        `channel_transfer_limit_mb` in one, and `channel_sync_limit_mb` in an
        hour to all nodes together. An item that does not fit is left out,
        and the items after it are still looked at. The limits count each
        item as it is laid out, megabytes of 1,000,000, and they count it
        here, when the hand-over is made, whether or not it arrives.

        With `old` the hand-over is the answer to an old-version node's
        /rfed/get (section 11), where an item may be asked for by the id an
        old-version node gave it. Both kinds draw on the same hour.
        """
        now = time.time()
        chosen, size, left_out = [], 0, 0
        with self.store as store:
            store.expire(now, self.links.holds_link)
            of_the_hour = self.hour.left(now)
            room = min(self.settings.transfer_limit_bytes, of_the_hour)
            for asked in dict.fromkeys(ids):        # each id once, in the order they were asked for
                id = store.named(asked) if old else asked
                found = store.size(id)
                if found is None:
                    continue                        # not held here, or no longer
                kind, stamp, body = found
                length = AROUND_AN_OLD_ITEM + body if old else length_of(kind, stamp, body)
                if size + length <= room:
                    chosen.append((asked, id))
                    size += length
                else:
                    left_out += 1
            self.hour.used += size
        if left_out:
            RNS.log(f"{left_out} item(s) that were asked for are left out of the hand-over, which may carry {room} bytes: one "
                    f"carries up to {self.settings.transfer_limit_bytes}, and {of_the_hour} were left of this hour's "
                    f"{self.settings.sync_limit_bytes}", RNS.LOG_VERBOSE)
        return chosen

    def laid_out(self, chosen, old=False):
        """The items `chosen` as a hand-over lays them out, one after another: (the id the item was
        asked for by, its bytes in pieces) each.

        For a peer an item is laid out as section 9.2 has it, with its stamp,
        and a Distro Sync message with its mark in front. With `old` it is
        laid out as the answer to /rfed/get has it (section 11), under the id
        it was asked for by: no stamp, and no mark. The items are read from
        the store one by one, as they are asked for here, so the lock is
        never held for long and no more than one item is in memory.
        """
        for asked, id in chosen:
            with self.store as store:
                found = store.item(id)
            if found is None:
                continue                            # the store has let it go meanwhile
            kind, hash, stamp, body = found
            if old:
                yield asked, [hash, asked, struct.pack(">I", len(body)), body]
            else:
                stamp, mark = stamp or b"", MARK if kind == SYNC else b""
                yield asked, [hash, bytes([len(stamp)]), stamp, struct.pack(">I", len(mark) + len(body)), mark, body]

    def gather(self, ids, old=False):
        """A hand-over made in memory: (its bytes in pieces, how many bytes, the ids that are in it)."""
        parts, sent = [], []
        for asked, piece in self.laid_out(self.chosen(ids, old), old):
            parts += piece
            sent.append(asked)
        return parts, sum(len(part) for part in parts), sent


class Round:
    """What every round has: one link to one node, requests on it one after another, and one end.

    `Offering` below is the round with a node of this standard, and `OldRound`
    in old.py the one with an old-version node.
    """

    aspects = ("rfed", "link")
    pause = 0.0             # after a round that worked, the next one starts no sooner than this

    def __init__(self, peers, address):
        self.peers = peers
        self.address = address
        self.name = f"peer {RNS.prettyhexrep(address)}"
        self.link = None
        self.held = None        # the link as `Moving` knows one, once it is up
        self.up = False         # whether Reticulum has brought the round's link up
        self.over = False       # changes inside `with store`

    def step(self, act, *args):
        """Do one step of the round. An error of the node's own ends the round and is logged: no
        round is left open, and none fails without a word."""
        if self.over or self.peers.stopping:
            return              # what comes after the round has ended, or while the node stops, is no longer acted on
        try:
            act(*args)
        except Exception:
            RNS.log(f"A round with {self.name} met an error of the node's own:\n{traceback.format_exc()}", RNS.LOG_ERROR)
            self.end(False, "the node met an error of its own")

    def begin(self):
        identity = RNS.Identity.recall(self.address)
        if identity is not None and RNS.Destination.hash(identity, *self.aspects) != self.address:
            return self.end(False, "the address is listed as a peer's, and it is the address of something else")
        if identity is None or not RNS.Transport.has_path(self.address):
            # The round is noted as failed before the question leaves. The answer
            # is the peer's announce, and that ends the wait which starts here.
            self.end(False, "no path to it is known. The network is asked for one")
            RNS.Transport.request_path(self.address)
            return
        if not self.ready():
            return
        RNS.log(f"A round with {self.name} begins", RNS.LOG_DEBUG)
        destination = RNS.Destination(identity, RNS.Destination.OUT, RNS.Destination.SINGLE, *self.aspects)
        self.link = RNS.Link(destination, established_callback=self._established, closed_callback=self._down)

    def ready(self):
        """Whether the round has anything to open a link for."""
        return True

    def _established(self, link):
        """Reticulum has brought the link up."""
        self.up = True
        self.step(self._up, link)

    def _up(self, link):
        self.link, self.held = link, Held(link)
        self.identify(link)
        self.first()

    def _down(self, link):
        """Reticulum reports the link closed. In a round that is not over, that is how it ends."""
        self.link = link
        # UNDOCUMENTED attribute `Link.teardown_reason`: RNS has no getter for why a link closed. It is only logged.
        why = {RNS.Link.TIMEOUT: "it timed out", RNS.Link.DESTINATION_CLOSED: "the peer closed it"}.get(link.teardown_reason, "closed")
        self.end(False, f"the link: {why}")

    def identify(self, link):
        link.identify(self.peers.identity)

    def ask(self, path, data, then):
        """Send a request on the round's link, and go on with then(answer) when it is answered.

        The request is watched as every transfer is, for a silence of more than
        5 seconds on a fast link: one that needs a Resource moves with each part,
        and any request moves once more when its answer comes.
        """
        watch = Moving(self.peers.links, self.held, f"{path} to {self.name}")
        failed = lambda why: self.end(False, f"{path} {why}")

        def answered(receipt):
            watch.moved()
            self.step(then, receipt.get_response())

        # No timeout is given: Reticulum's own request timeout decides.
        receipt = self.link.request(path, data, response_callback=answered,
                                    failed_callback=lambda receipt: failed("failed, or was not answered within Reticulum's request timeout"))
        if receipt is False:
            failed("could not leave")
        elif receipt.packet_receipt is not None:
            # UNDOCUMENTED attribute `RequestReceipt.packet_receipt`, as in Links._push: RNS 1.5.2
            # never calls `failed_callback` for a request that left in one packet and is not
            # answered. The packet's own receipt times out at the timeout RNS gave the request.
            receipt.packet_receipt.set_timeout_callback(
                lambda packet_receipt: failed("was not answered within Reticulum's request timeout"))
        else:
            # The request was too large for a packet and travels as a Resource.
            # UNDOCUMENTED attribute `RequestReceipt.resource` and method `Resource.progress_callback`,
            # as in Links._push: RNS documents no way to follow a request on its way out.
            receipt.resource.progress_callback(lambda resource: watch.moved())

    def end(self, worked, how):
        """The round is over (section 9.1). After one that failed the node waits before its next
        round with that node, twice as long each time, up to an hour. One that worked ends the
        doubling. `worked` is None when no round ran after all: nothing is noted then."""
        with self.peers.store as store:
            if self.over:
                return
            self.over = True
            if self.peers.running.get(self.address) is self:
                del self.peers.running[self.address]
            if self.peers.stopping:
                return
            wait = None if worked is None else store.round_over(self.address, worked, self.pause, time.time())
        if worked is None:
            RNS.log(f"No round with {self.name}: {how}", RNS.LOG_DEBUG)
        else:
            RNS.log(f"A round with {self.name} {'worked' if worked else 'failed'}: {how}"
                    f"{f'. The next one in {wait:g} s' if wait else ''}", RNS.LOG_VERBOSE)
        self.close()
        self.peers.wake.set()

    def close(self):
        """Close the round's link. A link that Reticulum is still bringing up is left to Reticulum:
        only the node's own stop meets one, and closing it at that moment crosses Reticulum's own
        handshake, which then writes errors (RNS 1.5.2). The peer's half of it ends by Reticulum's
        own timeout for a link that does not come up."""
        link = self.link
        if link is not None and self.up:
            link.teardown()


class Offering(Round):
    """A round with a node of this standard (section 9.1). It runs while something is still to
    offer the peer:

        open a link to the peer's rfed.link
        identify with the node's own identity
        while something is still to offer the peer:
            /node/offer    what is to offer, the oldest first
                           the peer answers with the ids it wants
                           what it does not want is crossed off
            a hand-over    the wanted items, when it wants any, as one
                           Reticulum Resource on the link, with no answer asked
                           they are crossed off when Reticulum reports the
                           Resource complete
        close the link

    What the node stores while the round runs goes with its next offer.
    """

    def __init__(self, peers, address):
        super().__init__(peers, address)
        self.entries = None     # the offer the round begins with
        self.offer = set()      # the ids of the offer that is on its way
        self.sent = []          # the ids of the items in the hand-over that is on its way
        self.turns = self.offered = self.wanted = self.handed = 0

    def ready(self):
        """The first offer is made before any link is opened: while the limits allow none of what
        is still to offer the peer, the node runs no round with it."""
        with self.peers.store as store:
            self.entries = self.peers.offer(store, self.address, time.time())
        if not self.entries:
            self.end(None, "nothing can be offered to it now")
        return bool(self.entries)

    def first(self):
        entries, self.entries = self.entries, None
        self.turn(entries)

    def turn(self, entries=None):
        """Offer what is still to offer. When that is nothing, the round has worked."""
        if entries is None:
            with self.peers.store as store:
                entries = self.peers.offer(store, self.address, time.time())
        if not entries:
            return self.end(True, f"{self.turns} offer(s) with {self.offered} item(s), {self.wanted} wanted, "
                                  f"{self.handed} handed over")
        self.turns += 1
        self.offered += len(entries)
        self.offer = {id for _, id, _, _ in entries}
        self.ask("/node/offer", entries, self._wanted)

    def _wanted(self, answer):
        """The peer has answered the offer: [true, [the ids it wants]]. What it does not want is
        crossed off: a peer is offered an item once. An id the offer did not hold is passed over.
        What it wants is handed to it as one Reticulum Resource on the round's link."""
        if is_refusal(answer):
            return self.end(False, f"/node/offer was refused: {answer[1]}")
        if not (type(answer) is list and len(answer) == 2 and answer[0] is True and type(answer[1]) is list
                and all(is_hash(id) for id in answer[1])):
            return self.end(False, "the answer to /node/offer was not the ids the peer wants")
        wanted = [id for id in dict.fromkeys(answer[1]) if id in self.offer]
        self.peers.cross_off(self.address, self.offer.difference(wanted))
        self.wanted += len(wanted)
        if not wanted:
            return self.turn()
        # The items go into a file of the node's own, one by one, and Reticulum sends the file: a
        # hand-over may be 100 MB, and neither the node nor Reticulum holds it in memory.
        file, self.sent = tempfile.TemporaryFile(), []
        for asked, piece in self.peers.laid_out(self.peers.chosen(wanted)):
            file.writelines(piece)
            self.sent.append(asked)
        if not self.sent:
            file.close()
            return self.turn()      # the limits allow none of it now: it stays to offer, and the next offer leaves it out
        file.flush()
        file.seek(0)
        watch = Moving(self.peers.links, self.held, f"a hand-over to {self.name}")
        # Documented: a Resource takes an open file for its data, and calls `callback` when it
        # has concluded. Whether Reticulum compresses it is left to Reticulum, as LXMF leaves it.
        # Reticulum closes the file when the whole of it has arrived; after a hand-over that
        # failed the file is closed when Python lets go of it.
        RNS.Resource(file, self.link, callback=lambda resource: self.step(self._handed, resource, watch),
                     progress_callback=lambda resource: watch.moved())

    def _handed(self, resource, watch):
        """Reticulum has concluded the hand-over. When it reports the Resource complete, what was
        sent is crossed off: a peer is handed an item once, whatever its check then makes of it.
        A Resource that did not arrive whole, or that the peer did not accept, leaves what it held
        still to offer, and the round has failed."""
        # Documented by RNS's Filetransfer example: `status`, and `Resource.COMPLETE`.
        if resource.status != RNS.Resource.COMPLETE:
            # UNDOCUMENTED constant `Resource.REJECTED`: RNS documents no way to tell a Resource the
            # other end did not accept from one that failed on its way. It is only logged.
            how = "was not accepted by the peer" if resource.status == RNS.Resource.REJECTED else "did not arrive whole"
            return self.end(False, f"the hand-over of {len(self.sent)} item(s) {how}")
        watch.moved()
        self.peers.cross_off(self.address, self.sent)
        self.handed += len(self.sent)
        self.turn()
