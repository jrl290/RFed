"""Node peer sync (RFed.md section 9).

Nodes pass channel posts and Distro messages to each other. A node asks each
of its peers, in rounds, for the list of everything that peer stores. It
fetches what its own devices are here for, checks every item for itself, and
fans it out as if a device had handed it in.

    9.1  the peers, the rounds, and the wait between two rounds
    9.2  /node/offer and /node/get, answered only to a peer
    9.3  taking items in

What the node knows of its peers is the `peers` table of store.py: who they
are, when each was last heard, and the wait that runs for each. All of it is
kept over a restart.

A round is one object (`Round`), and nothing of the node waits on it. One
thread starts the rounds that are due and sleeps until the next one is. Each
step of a round after that is called by Reticulum, on a thread of Reticulum's:
the link came up, an answer arrived. No round holds the store's lock while it
waits for the network, and none runs on the thread of a request the node is
answering.

No timer of the node's own ends a round. Reticulum does, by one of these, and
each reaches `Round.end`:

    the link's closed callback      the link could not be made, or it closed
    the request's failed callback   a request that left as a Resource failed
    the packet receipt's timeout    a request that left in one packet was not
                                    answered within Reticulum's request timeout
    the request's response          the answer came

An answer that holds anything leaves as a Reticulum Resource which the node
makes itself (`send`), and the node closes the link when that Resource does
not arrive. RNS 1.5.2 tells the asking program nothing when an answer's
Resource fails on a link that stays up (tests/stock.py shows it). A closed
link it does tell.

Old-version nodes are in old.py (section 11). It runs its rounds with the
`Round` of this module, changed where an old-version node differs.

Calls into RNS and LXMF that their documentation does not describe are marked
UNDOCUMENTED, each with the reason there is no documented way.
"""

import struct
import threading
import time
import traceback

import RNS
from LXMF import LXStamper
from RNS.vendor import umsgpack

from .channels import STAMP_BYTES, least_worth, post_hash, post_id, stamp_value
from .distros import MARK, message_hash, message_id
from .link import Moving, is_count, is_hash, refuse
from .settings import ROUND_WAIT, VERSION
from .store import LOOKED_UP_AT_ONCE, MESSAGE, POST, SYNC, Full

HOUR = 3600.0       # what the limit for all answers together is counted over (section 9.2)

# What a /node/get answer puts around an item: hash (16) | stamp length (1) | stamp | item length (4) | item
AROUND_AN_ITEM = 16 + 1 + 4
# The same at an old-version node's /rfed/get (section 11): hash (16) | id (16) | length (4) | item
AROUND_AN_OLD_ITEM = 16 + 16 + 4

UINT = [umsgpack.packb(value) for value in range(257)]      # what a stamp can be worth, each as its msgpack uint


def array_header(count):
    """The bytes a msgpack array of `count` elements begins with."""
    if count < 16:
        return bytes([0x90 | count])
    return b"\xdc" + struct.pack(">H", count) if count < 0x10000 else b"\xdd" + struct.pack(">I", count)


def bin_header(length):
    """The bytes a msgpack `bin` of `length` bytes begins with."""
    if length < 0x100:
        return b"\xc4" + bytes([length])
    return b"\xc5" + struct.pack(">H", length) if length < 0x10000 else b"\xc6" + struct.pack(">I", length)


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
    """What all answers of an hour may carry together (section 9.2).

    The hour begins when the node starts, and begins anew with the first
    answer that is asked for 3600 seconds or more after it began. It is kept
    in memory: a node that starts again begins a new hour.
    """

    def __init__(self, limit, now):
        self.limit, self.began, self.used = limit, now, 0

    def left(self, now):
        """The bytes the answers of this hour may still carry."""
        if now - self.began >= HOUR:
            self.began, self.used = now, 0
        return self.limit - self.used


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
        self.rounds = {False: Round}    # the round the node runs with a peer; old.py adds the one for an old-version node
        self.wake = threading.Event()   # set when the thread that starts rounds has something to look at
        # These change only inside `with self.store`.
        self.running = {}               # a peer's address -> the round that runs with it: one at a time with a peer
        self.stopping = False
        self.hour = Allowance(settings.sync_limit_bytes, time.time())
        with self.store as store:
            store.peers_at_start(time.time())
            self._forget(store, time.time())        # what ran out while the node was stopped
        RNS.log(f"Node peer sync: {len(settings.static_peers)} peer(s) listed"
                f"{', and only they are peers' if settings.from_static_only else ''}. One answer carries up to "
                f"{settings.channel_transfer_limit_mb:g} MB, all answers of an hour {settings.channel_sync_limit_mb:g} MB",
                RNS.LOG_NOTICE)
        # Documented: Transport.register_announce_handler, with `aspect_filter` and
        # `receive_path_responses` above and the five arguments of `received_announce`.
        RNS.Transport.register_announce_handler(self)

    def open(self, destination):
        """Answer the two requests of section 9.2 on the node's link address. They do not go
        through `Links.serve`: a peer says no hello, and is known by its identity alone."""
        destination.register_request_handler("/node/offer", self._offer, allow=RNS.Destination.ALLOW_ALL)
        destination.register_request_handler("/node/get", self._get, allow=RNS.Destination.ALLOW_ALL)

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
        of a peer ends the wait that follows a round which failed or was
        refused, but not after a round in which the peer handed over an item
        that did not pass.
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
                RNS.log(f"Node {RNS.prettyhexrep(destination_hash)} announced itself (version {VERSION}): it is a peer now",
                        RNS.LOG_NOTICE)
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
        address, kind, _, wait, due, failed = peer
        if kind is None:
            self._is(store, address, old)       # a listed address: now it is known whose it is
        if not is_path_response:
            store.peer_heard(address, now)
        if wait > ROUND_WAIT and due > now:
            if failed:
                RNS.log(f"Peer {RNS.prettyhexrep(address)} announced itself. Its last round brought an item that did "
                        f"not pass, so the wait goes on", RNS.LOG_VERBOSE)
            else:
                store.end_wait(address, now)
                RNS.log(f"Peer {RNS.prettyhexrep(address)} announced itself: the wait is over", RNS.LOG_VERBOSE)

    def _forget(self, store, now):
        """Forget the peers whose time has run out (section 9.1). No timer does it: the node looks
        whenever it looks at its peers."""
        for address in store.forget_peers(now):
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

    def knows(self, identity):
        """Whether the caller with this identity is a peer (section 9.2): the link address its
        identity gives is one the settings list, or one whose announce the node has heard."""
        address = RNS.Destination.hash(identity, "rfed", "link")
        with self.store as store:
            self._forget(store, time.time())
            peer = store.peer(address)
            if peer is not None and peer[1] is None:
                self._is(store, address, False)     # a listed address, and its owner has just shown that it is a link address
        return peer is not None

    # ---- 9.1 Rounds ------------------------------------------------------------

    def _run(self):
        """Start each round when it is due, and sleep until the next one is.

        The sleep ends early when something has changed: a peer announced
        itself, a round ended, the node is stopping.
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
                for address, old, _, _, due, _ in store.peers():
                    if address in self.running or address in self.own:
                        continue
                    if due > now:
                        sleep = due - now       # the peers come in the order they are due
                        break
                    if old is None:
                        old = self._kind(store, address)
                    self.running[address] = round = self.rounds[bool(old)](self, address)
                    begin.append(round)
            for round in begin:
                round.step(round.begin)
            self.wake.wait(sleep)
            self.wake.clear()

    def wanted(self, entries):
        """The ids the node wants of what a peer offers, in the order they were offered (section 9.2).

        `entries` are (hash, id, value). The node wants an entry when it
        does not remember that id (section 10: no item with it has arrived
        here in the last 180 days), and

            hash is a Distro Address one of its devices is registered under, and
                value >= the cost LXMF asks here for a propagation stamp, less LXMF's flexibility
            or hash is a channel one of its devices subscribes to, and
                value >= the cost the node announces, less its flexibility

        A silent registration counts like an active one (section 7.2). An
        old-version node tells no value (section 11): there `value` is None,
        and the hash and the id decide alone. An id an old-version node gave
        to an item counts as remembered with that item's own id, whoever
        offers it.

        The ids the node remembers are never loaded for a round. Of what is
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
        might = list(dict.fromkeys(id for hash, id, value in entries
                                   if (hash in distros or hash in channels) and (value is None or value >= least[hash in distros])))
        wanted = []
        for at in range(0, len(might), LOOKED_UP_AT_ONCE):
            some = might[at:at + LOOKED_UP_AT_ONCE]
            with self.store as store:
                remembered = store.remembered_of(some)
            wanted += [id for id in some if id not in remembered]
        return wanted

    # ---- 9.3 Taking items in ----------------------------------------------------

    def terms(self, hashes):
        """What decides how each item of an answer is checked: (which of `hashes` are Distro
        Addresses registered here, the least a propagation stamp may be worth here)."""
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            distros = {hash for hash in hashes if store.is_distro(hash)}
        return distros, self.propagation.asks()[0]

    def take(self, hash, stamp, item, is_distro, cost, asked):
        """Take in one item a peer handed over. The node takes nothing on a peer's word:

            hash is a Distro Address registered here:
                the item must begin with that address, or with the mark and then that address
                id = first 16 bytes of SHA-256(item)
                a stamp of 32 bytes: LXStamper.validate_pn_stamp(item | stamp, cost)
                no stamp: passes only where that cost is 0
            otherwise the hash is a channel:
                id = first 16 bytes of SHA-256(hash | item)
                a stamp of 32 bytes, or none
                passes when its value is at least the cost this node announces, less its flexibility

            in both cases the id must be one the node asked for in this round

        Returns (why, new): `why` says why the item does not pass, and is None
        for one that does; `new` says whether it was stored. An item that
        passes and whose id the node has come to remember meanwhile is not
        stored a second time. Raises Full when the node's whole storage is
        smaller than the item.
        """
        if len(stamp) not in (0, STAMP_BYTES):
            return f"its stamp has {len(stamp)} bytes: a stamp has {STAMP_BYTES}, or there is none", False
        stamp = stamp or None
        if is_distro:
            marked = not item.startswith(hash) and item.startswith(MARK + hash)
            if not (marked or item.startswith(hash)):
                return "it does not begin with the Distro Address it came under", False
            body = item[len(MARK):] if marked else item
            digest = message_hash(body)
            id = message_id(body, digest, marked)
            if id not in asked:
                return "it was not asked for", False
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
            kind = SYNC if marked else MESSAGE
        else:
            digest = post_hash(hash, item)
            id = post_id(digest)
            if id not in asked:
                return "it was not asked for", False
            worth = stamp_value(digest, stamp)
            if worth < least_worth(self.settings.default):
                return f"its stamp is worth {worth}, and a post needs {least_worth(self.settings.default)} here", False
            kind, body = POST, item
        return None, self.keep(hash, is_distro, kind, id, body, stamp, worth, digest)

    def keep(self, hash, is_distro, kind, id, body, stamp, worth, digest, given=None):
        """Store an item a peer handed over, and fan it out: by the Distro Fanout when its hash is
        a Distro Address registered here, by the Channel Fanout otherwise, never both.

        It is the same fan-out, in the same transaction, as for an item a
        device hands in, so everything of sections 3.4, 6 and 7 holds for it:
        pushed to a device that holds its link, queued and woken for
        otherwise, and only kept for a silent registration. An item whose id
        the node remembers (section 10) is not stored and not fanned out
        again, also when the store has let the item itself go. `given` is the
        id an old-version node knows the item by (section 11): it is
        remembered beside the item's own, whether the item was new here or
        not, so the node does not ask for it under that id again. Returns
        whether the item was new here.
        """
        now = time.time()
        with self.store as store:
            store.expire(now, self.links.holds_link)
            if store.is_distro(hash) != is_distro:
                return False        # a device registered or left meanwhile: the next round looks at the item afresh
            new = not store.remembers(id)
            if new:
                store.put(id, kind, hash, body, stamp, worth, digest, now)
                pushes = (self.distros.fanout(store, hash, kind, id, digest, now) if is_distro
                          else self.channels.fanout(store, hash, id, digest, now))
            if given is not None and given != id:
                store.give_id(given, id)
        if new and is_distro:
            self.links.push(pushes, "/lxmf/delivery", body)
        elif new:
            self.links.push(pushes, "/channel/delivery", [hash, body])
        return new

    # ---- 9.2 The two requests, answered -------------------------------------------

    def _answer(self, path, link_id, remote_identity, make):
        """Answer a request of section 9.2 with make(held), where `held` is the caller's link.

        The caller is taken from the link's identity, and the link address
        that identity gives must be a peer's:

            no identity on the link                 [false, "no_identity"]
            that address is not one of the peers    [false, "not_a_peer"]
        """
        try:
            held = self.links.links.get(link_id)
            if held is None:
                return None             # the link closed while the request was on its way in
            if remote_identity is None:
                return refuse("no_identity")
            if not self.knows(remote_identity):
                return refuse("not_a_peer")
            return make(held)
        except Exception:
            # Never silent: the caller is told, and the log says why.
            RNS.log(f"{path} failed:\n{traceback.format_exc()}", RNS.LOG_ERROR)
            return refuse("failed")

    def _offer(self, path, data, request_id, link_id, remote_identity, requested_at):
        """/node/offer: one entry for every item the node stores,

            [ [bin(16) hash, bin(16) id, uint value], ... ]

        `data` is not read. A node of this standard sends the empty list
        with its offer; today's nodes send the ids of what they hold, and no
        node reads them (section 9.2).
        """
        def make(held):
            with self.store as store:
                store.expire(time.time(), self.links.holds_link)
                offered = store.offer()
            RNS.log(f"Peer {RNS.prettyhexrep(RNS.Destination.hash(remote_identity, 'rfed', 'link'))} asks what the node stores: "
                    f"{len(offered)} item(s) are told", RNS.LOG_DEBUG)
            if not offered:
                return []
            # Each entry is a msgpack array of three: two bins of 16 bytes and a uint.
            parts = [array_header(len(offered))]
            parts += [b"\x93\xc4\x10" + hash + b"\xc4\x10" + id + UINT[worth] for hash, id, worth in offered]
            send(self.links, held, request_id, parts, "The answer to /node/offer")
            return None                 # the Resource is the answer: RNS sends nothing more

        return self._answer(path, link_id, remote_identity, make)

    def _get(self, path, data, request_id, link_id, remote_identity, requested_at):
        """/node/get. Data: the wanted ids. Answer: one `bin` that holds the items one after another, each as

            hash (16) | stamp length (1 byte) | stamp | item length (4 bytes, big-endian) | item

        A Distro Sync message has its mark in front. An id the node does not
        hold is left out, and so is what does not fit the node's two limits.
        """
        def make(held):
            if not (type(data) is list and all(is_hash(id) for id in data)):
                return refuse("invalid")
            parts, size = self.gather(data)
            RNS.log(f"Peer {RNS.prettyhexrep(RNS.Destination.hash(remote_identity, 'rfed', 'link'))} asks for {len(data)} item(s), "
                    f"and is handed {size} bytes", RNS.LOG_DEBUG)
            if not size:
                return b""
            send(self.links, held, request_id, [bin_header(size), *parts], "The answer to /node/get")
            return None

        return self._answer(path, link_id, remote_identity, make)

    def gather(self, ids, old=False):
        """The items a /node/get is answered with, as (the answer's bytes in pieces, how many bytes).

        The answer goes up to the node's two limits (sections 9.2 and 10):
        `channel_transfer_limit_mb` in one answer, and `channel_sync_limit_mb`
        in an hour for every asking node together. An item that does not fit
        is left out, and the items after it are still looked at: the asking
        node asks again in a later round. The limits count the bytes of the
        answer, megabytes of 1,000,000.

        With `old` the items are laid out for an old-version node's /rfed/get
        (section 11), each under the id it was asked for by: no stamp, and a
        Distro Sync message without its mark. Both requests draw on the same
        hour.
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
                length = AROUND_AN_OLD_ITEM + body if old else AROUND_AN_ITEM + stamp + (len(MARK) if kind == SYNC else 0) + body
                if size + length <= room:
                    chosen.append((asked, id))
                    size += length
                else:
                    left_out += 1
            self.hour.used += size
        if left_out:
            RNS.log(f"{left_out} item(s) that were asked for are left out of the answer, which may carry {room} bytes: one answer "
                    f"carries up to {self.settings.transfer_limit_bytes}, and {of_the_hour} were left of this hour's "
                    f"{self.settings.sync_limit_bytes}", RNS.LOG_VERBOSE)
        # The items themselves are read one by one, so that the lock is never held for long.
        parts, size = [], 0
        for asked, id in chosen:
            with self.store as store:
                found = store.item(id)
            if found is None:
                continue
            kind, hash, stamp, body = found
            if old:
                piece = [hash, asked, struct.pack(">I", len(body)), body]
            else:
                stamp, mark = stamp or b"", MARK if kind == SYNC else b""
                piece = [hash, bytes([len(stamp)]), stamp, struct.pack(">I", len(mark) + len(body)), mark, body]
            parts += piece
            size += sum(len(part) for part in piece)
        return parts, size


class Round:
    """One round with one peer (section 9.1): open a link to the peer's `rfed.link`, identify with
    the node's own identity, send /node/offer, send /node/get if anything is wanted, close the link.
    Nothing is sent with the offer: its data is the empty list (section 9.2)."""

    aspects = ("rfed", "link")
    offer_path, get_path = "/node/offer", "/node/get"

    def __init__(self, peers, address):
        self.peers = peers
        self.address = address
        self.name = f"peer {RNS.prettyhexrep(address)}"
        self.link = None
        self.up = False         # whether Reticulum has brought the round's link up
        self.asked = set()      # the ids asked for in this round (section 9.3)
        self.offered = 0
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
        RNS.log(f"A round with {self.name} begins", RNS.LOG_DEBUG)
        destination = RNS.Destination(identity, RNS.Destination.OUT, RNS.Destination.SINGLE, *self.aspects)
        self.link = RNS.Link(destination, established_callback=self._established, closed_callback=self._down)

    def _established(self, link):
        """Reticulum has brought the link up."""
        self.up = True
        self.step(self._up, link)

    def _up(self, link):
        self.link = link
        self.identify(link)
        self.ask(self.offer_path, [], self._offered)

    def _down(self, link):
        """Reticulum reports the link closed. In a round that is not over, that is how it ends."""
        self.link = link
        # UNDOCUMENTED attribute `Link.teardown_reason`: RNS has no getter for why a link closed. It is only logged.
        why = {RNS.Link.TIMEOUT: "it timed out", RNS.Link.DESTINATION_CLOSED: "the peer closed it"}.get(link.teardown_reason, "closed")
        self.end(False, f"the link: {why}")

    def identify(self, link):
        link.identify(self.peers.identity)

    def ask(self, path, data, then):
        """Send a request on the round's link, and go on with then(answer) when it is answered."""
        failed = lambda why: self.end(False, f"{path} {why}")
        # No timeout is given: Reticulum's own request timeout decides.
        receipt = self.link.request(path, data, response_callback=lambda receipt: self.step(then, receipt.get_response()),
                                    failed_callback=lambda receipt: failed("failed"))
        if receipt is False:
            failed("could not leave")
        elif receipt.packet_receipt is not None:
            # UNDOCUMENTED attribute `RequestReceipt.packet_receipt`, as in Links._push: RNS 1.5.2
            # never calls `failed_callback` for a request that left in one packet and is not
            # answered. The packet's own receipt times out at the timeout RNS gave the request.
            receipt.packet_receipt.set_timeout_callback(
                lambda packet_receipt: failed("was not answered within Reticulum's request timeout"))

    def _offered(self, answer):
        """The peer has answered the offer."""
        if is_refusal(answer):
            return self.end(False, f"{self.offer_path} was refused: {answer[1]}")
        entries = self.entries(answer)
        if entries is None:
            return self.end(False, f"the answer to {self.offer_path} was not a list of what the peer stores")
        wanted = self.peers.wanted(entries)
        self.offered = len(entries)
        if not wanted:
            return self.end(True, f"{self.offered} offered, none wanted")
        self.asked = set(wanted)
        self.ask(self.get_path, self.ids(wanted), self._got)

    def entries(self, answer):
        """What /node/offer answers, as (hash, id, value); None for anything else."""
        if type(answer) is list and all(type(entry) is list and len(entry) == 3 and is_hash(entry[0]) and is_hash(entry[1])
                                        and is_count(entry[2]) for entry in answer):
            return [tuple(entry) for entry in answer]
        return None

    def ids(self, ids):
        """The ids as they are written in a request to this peer."""
        return ids

    def _got(self, answer):
        """The peer has handed over what was asked for."""
        if is_refusal(answer):
            return self.end(False, f"{self.get_path} was refused: {answer[1]}")
        found = self.items(answer)
        if found is None:
            return self.end(False, f"the answer to {self.get_path} was not a byte string")
        del answer
        items, whole = found
        try:
            new, failed = self.take(items)
        except Full as full:
            return self.end(False, f"an item was handed over that the node's storage cannot hold: {full}")
        if failed:
            self.end(False, f"{failed} of the {len(items)} item(s) handed over did not pass, {new} taken in", bad=True)
        elif not whole:
            self.end(False, f"the answer to {self.get_path} ended in the middle of an item, {new} taken in")
        else:
            self.end(True, f"{self.offered} offered, {len(self.asked)} wanted, {len(items)} handed over, {new} taken in")

    def items(self, answer):
        """What /node/get answers, as ([(hash, stamp, item), ...], whole); None when it is no `bin`.
        `whole` is False when the answer ends in the middle of an item."""
        if type(answer) is not bytes:
            return None
        items, at, end = [], 0, len(answer)
        while at < end:
            if end - at < 17:
                return items, False
            hash, stamp_length = answer[at:at + 16], answer[at + 16]
            at += 17
            if end - at < stamp_length + 4:
                return items, False
            stamp, (length,) = answer[at:at + stamp_length], struct.unpack_from(">I", answer, at + stamp_length)
            at += stamp_length + 4
            if end - at < length:
                return items, False
            items.append((hash, stamp, answer[at:at + length]))
            at += length
        return items, True

    def take(self, items):
        """Take the items of an answer in (section 9.3). An item that does not pass is not stored;
        the others are kept. Returns (how many were new here, how many did not pass)."""
        distros, cost = self.peers.terms({hash for hash, _, _ in items})
        new, failed = 0, 0
        for hash, stamp, item in items:
            why, stored = self.peers.take(hash, stamp, item, hash in distros, cost, self.asked)
            new += stored
            if why is not None:
                failed += 1
                RNS.log(f"An item that {self.name} handed over under {RNS.prettyhexrep(hash)} did not pass: {why}. It is not stored",
                        RNS.LOG_WARNING)
        return new, failed

    def end(self, worked, how, bad=False):
        """The round is over (section 9.1). After one that worked, the next one starts 10 seconds
        later. After one that failed or was refused, the wait doubles, up to an hour. `bad` says
        that the peer handed over an item that did not pass: its announce does not end the wait."""
        with self.peers.store as store:
            if self.over:
                return
            self.over = True
            if self.peers.running.get(self.address) is self:
                del self.peers.running[self.address]
            if self.peers.stopping:
                return
            wait = store.round_over(self.address, worked, bad, time.time())
        RNS.log(f"A round with {self.name} {'worked' if worked else 'failed'}: {how}. The next one in {wait:g} s",
                RNS.LOG_WARNING if bad else RNS.LOG_VERBOSE)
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
