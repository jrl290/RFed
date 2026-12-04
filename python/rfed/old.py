"""Old-version nodes (RFed.md section 11).

Old-version nodes find and sync with a peer only at the address `rfed.node`.
Until the last of them is gone, a node of this standard also does these four
things there, and nothing else of the old protocol:

    1. it holds `rfed.node` under its identity, and announces it as an
       old-version node does
    2. it answers /rfed/offer and /rfed/get there in today's forms, to any
       caller, and asks for no identity
    3. it runs rounds, with those two paths, with the old-version nodes
       whose `rfed.node` address its settings list, and with no other: every
       10 seconds it asks such a node for the list of everything it stores,
       and fetches what it wants of it (`OldRound`)
    4. it answers /rfed/backup/push with the bare `true`, and keeps nothing

On `rfed.node`, in both directions, every byte string of the two sync requests
(each hash, each id, and the whole answer of /rfed/get) is a msgpack array of
integers 0 to 255, one for each byte, and not a `bin`. Old-version nodes write
them so and read nothing else. `integers` writes one and `as_bytes` reads one.

An old-version node keeps no stamp. So an item taken from one has no stamp
and is worth 0 to the nodes of this standard, and nothing an old-version node
hands over can be checked: the operator's list is all that stands for it. And
an old-version node knows no mark, so a Distro Sync message leaves there as
the plain message.

An old-version node gives a post a random id. The node stores every item
under the id this standard gives it, and keeps the id an old-version node gave
beside it (the `given_ids` table of store.py): it does not ask for that id
again, and at `rfed.node` it names the item by it. A given id is remembered
as long as the item's own, 180 days after the item arrived (section 10), so
that an item the node has let go of does not come back from an old-version
node either.

Nodes of this standard sync another way (section 9, peers.py): each offers a
peer what is new to that peer, once. What the two kinds of node share is in
peers.py: the peers and the wait after a round that failed, one round at a
time, the two limits and their hour, and the one place every item is stored
and fanned out through (`Peers.keep`). An item taken from an old-version node
is from then on still to offer to every peer of this standard, like any other
item the node stores. An old-version node is offered nothing: it asks for
itself, at `rfed.node`.
"""

import struct
import time
import traceback

import RNS
from RNS.vendor import umsgpack

from .channels import post_hash, post_id
from .distros import message_hash, message_id
from .link import Held, link_id
from .peers import AROUND_AN_OLD_ITEM, Round, array_header, is_refusal, send
from .settings import OLD_VERSION, ROUND_WAIT
from .store import MESSAGE, POST, Full

# For `integers`: 0x40 where a byte is 0xc3, and every 0xc2 and 0xc3 made 0xcc.
OWED_AFTER_C3 = bytes(0x40 if byte == 0xC3 else 0 for byte in range(256))
LEADS = bytes(0xCC if byte in (0xC2, 0xC3) else byte for byte in range(256))
AT_ONCE = 1 << 20       # the bytes `integers` turns at once: what bounds the memory it needs


def integers(data):
    """A byte string as an old-version node writes it: a msgpack array with one integer for each
    byte. An integer below 128 is one byte, itself. Any other is two: 0xcc, and the integer.

    Python has no call that writes a whole byte string so, and done byte by
    byte a megabyte takes most of a second. UTF-8 has almost the same shape,
    and Python writes that at once. Read as Latin-1 and written as UTF-8, a
    byte below 128 stays as it is, and any other becomes two bytes:

        0x80 to 0xbf   ->   0xc2, the byte
        0xc0 to 0xff   ->   0xc3, the byte less 0x40

    Two things are then left to do: every 0xc2 and 0xc3 becomes 0xcc, and the
    byte after a 0xc3 gets its 0x40 back. The second is one OR over the whole
    string, done as one large integer.
    """
    parts = [array_header(len(data))]
    for at in range(0, len(data), AT_ONCE):
        utf8 = data[at:at + AT_ONCE].decode("latin-1").encode("utf-8")
        if len(utf8) > min(AT_ONCE, len(data) - at):        # it holds a byte of 128 or more
            owed = int.from_bytes(utf8.translate(OWED_AFTER_C3), "big") >> 8        # 0x40 at each byte that follows a 0xc3
            utf8 = (int.from_bytes(utf8.translate(LEADS), "big") | owed).to_bytes(len(utf8), "big")
        parts.append(utf8)
    return b"".join(parts)


def as_bytes(value, length=None):
    """The byte string an old-version node wrote as an array of integers. None for anything else,
    and for one that is not `length` bytes long. (Reticulum has unpacked the array into a list.)"""
    if type(value) is not list:
        return None
    try:
        found = bytes(value)
    except (TypeError, ValueError):
        return None
    return found if length is None or len(found) == length else None


class Old:
    # What Reticulum hands to `received_announce`: the announces of `rfed.node` addresses.
    aspect_filter = "rfed.node"
    receive_path_responses = True

    def __init__(self, identity, peers, links, store, settings, propagation):
        self.peers = peers
        self.device_links = links       # the node's `Links`: what the store's expiry and a transfer's watch ask
        self.store = store
        self.settings = settings
        self.propagation = propagation
        self.links = {}                 # link id -> Held: every link open to `rfed.node`
        self.destination = RNS.Destination(identity, RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "node")
        peers.own.add(self.destination.hash)
        peers.rounds[True] = OldRound
        # Every announce of the address tells the same, one that answers a path request too.
        self.destination.set_default_app_data(self.announce_data)
        self.destination.set_link_established_callback(self._opened)
        for path, respond in (("/rfed/offer", self._offer), ("/rfed/get", self._get), ("/rfed/backup/push", self._backup)):
            self.destination.register_request_handler(path, respond, allow=RNS.Destination.ALLOW_ALL)
        RNS.Transport.register_announce_handler(self)

    # ---- 1. The old address and its announce ----------------------------------------

    def announce_data(self):
        """[ name, channel stamp cost or nil, 2, LXMF stamp cost or nil, LXMF limit in kB or nil ]

        The last two are what the node's `lxmf.propagation` announce tells.
        This node always runs a propagation node, so they are never nil here.
        """
        cost = self.settings.default.stamp_cost
        lxmf_cost, _, lxmf_limit = self.propagation.announced()
        return umsgpack.packb([self.settings.name.encode("utf-8"), cost if cost > 0 else None, OLD_VERSION, lxmf_cost, int(lxmf_limit)])

    def announce(self):
        """Announce the old address. The node calls it with each of its own announces."""
        self.destination.announce()
        RNS.log(f"Announced the old address {RNS.prettyhexrep(self.destination.hash)}", RNS.LOG_VERBOSE)

    def received_announce(self, destination_hash, announced_identity, app_data, announce_packet_hash, is_path_response):
        """Reticulum has heard the announce of an `rfed.node` address. Only a listed one matters:
        its announce ends the wait after a round that failed (peers.py). An old-version node that
        announces itself and is not listed is left alone."""
        if destination_hash in self.settings.static_peers and destination_hash not in self.peers.own:
            with self.store as store:
                peer = store.peer(destination_hash)
                if peer is not None:
                    self.peers.heard(store, peer, True, is_path_response, time.time())
            self.peers.wake.set()

    # ---- 2 and 4. The old requests, answered to any caller ---------------------------

    def _opened(self, link):
        link.set_link_closed_callback(lambda link: self.links.pop(link_id(link), None))
        self.links[link_id(link)] = Held(link)

    def _answer(self, path, link, make):
        """Answer an old request with make(held), where `held` is the caller's link. Who the caller
        is does not matter here. An error of the node's own leaves the request unanswered, and is
        logged: the old requests have no refusal to answer with."""
        try:
            held = self.links.get(link)
            return None if held is None else make(held)
        except Exception:
            RNS.log(f"{path} failed, and is not answered:\n{traceback.format_exc()}", RNS.LOG_ERROR)
            return None

    def _offer(self, path, data, request_id, link, remote_identity, requested_at):
        """/rfed/offer: one pair [hash, id] for every item the node stores, each of the two as an
        array of integers. `data` is not read, as no old-version node reads it: an old-version node
        sends the ids of what it holds there, and a node of this standard the empty list."""
        def make(held):
            with self.store as store:
                store.expire(time.time(), self.device_links.holds_link)
                pairs = store.offer_named()
            RNS.log(f"A caller at the old address asks what the node stores: {len(pairs)} item(s) are told", RNS.LOG_DEBUG)
            if not pairs:
                return []
            parts = [array_header(len(pairs))]
            parts += [b"\x92" + integers(hash) + integers(id) for hash, id in pairs]
            send(self.device_links, held, request_id, parts, "The answer to /rfed/offer")
            return None                 # the Resource is the answer: RNS sends nothing more

        return self._answer(path, link, make)

    def _get(self, path, data, request_id, link, remote_identity, requested_at):
        """/rfed/get. Data: the wanted ids, each as an array of integers. Answer: the items one after
        another, the whole of it as one array of integers, each item as

            hash (16) | id (16) | length (4 bytes, big-endian) | item

        with no stamp, and a Distro Sync message without its mark. The node's two limits hold
        here as for a hand-over to a peer, and the hour is the same one. Data that is no list of
        ids is answered with nothing, as an old-version node answers what it cannot read.
        """
        def make(held):
            ids = [as_bytes(id, 16) for id in data] if type(data) is list else [None]
            parts, size, _ = ([], 0, []) if None in ids else self.peers.gather(ids, old=True)
            RNS.log(f"A caller at the old address asks for {len(ids)} item(s), and is handed {size} bytes", RNS.LOG_DEBUG)
            if not size:
                return []
            send(self.device_links, held, request_id, [integers(b"".join(parts))], "The answer to /rfed/get")
            return None

        return self._answer(path, link, make)

    def _backup(self, path, data, request_id, link, remote_identity, requested_at):
        """/rfed/backup/push: an old-version node hands over what it keeps for its devices. It is
        answered with the bare `true` and nothing of it is kept: unanswered or refused, the
        old-version node would send the same push again every 30 seconds."""
        RNS.log("A caller at the old address hands over what it keeps for its devices. It is answered true, and nothing of it "
                "is kept", RNS.LOG_DEBUG)
        return True


class OldRound(Round):
    """A round with an old-version node (section 11, item 3):

        open a link to the node's rfed.node, with no identify
        /rfed/offer    with the empty list
        /rfed/get      for the pairs the node wants, when it wants any
        close the link

    No identity is shown: an old-version node asks for none. After a round
    that worked, the next one starts 10 seconds after its end.
    """

    aspects = ("rfed", "node")
    pause = ROUND_WAIT

    def __init__(self, peers, address):
        super().__init__(peers, address)
        self.name = f"old-version node {RNS.prettyhexrep(address)}"
        self.asked = set()      # the ids asked for in this round
        self.offered = 0

    def identify(self, link):
        pass

    def first(self):
        self.ask("/rfed/offer", [], self._offered)

    def _offered(self, answer):
        """The old-version node has answered with the list of what it stores."""
        if is_refusal(answer):
            return self.end(False, f"/rfed/offer was refused: {answer[1]}")
        entries = self.entries(answer)
        if entries is None:
            return self.end(False, "the answer to /rfed/offer was not a list of what the peer stores")
        wanted = [id for _, id, _ in self.peers.wanted(entries)]
        self.offered = len(entries)
        if not wanted:
            return self.end(True, f"{self.offered} offered, none wanted")
        self.asked = set(wanted)
        self.ask("/rfed/get", [list(id) for id in wanted], self._got)

    def entries(self, answer):
        """What /rfed/offer answers: pairs [hash, id], here as (hash, id, None, None). An
        old-version node tells neither what a stamp is worth nor which kind an item is."""
        if type(answer) is not list:
            return None
        entries = []
        for pair in answer:
            hash, id = (as_bytes(pair[0], 16), as_bytes(pair[1], 16)) if type(pair) is list and len(pair) == 2 else (None, None)
            if hash is None or id is None:
                return None
            entries.append((hash, id, None, None))
        return entries

    def _got(self, answer):
        """The old-version node has handed over what was asked for."""
        if is_refusal(answer):
            return self.end(False, f"/rfed/get was refused: {answer[1]}")
        found = self.items(answer)
        if found is None:
            return self.end(False, "the answer to /rfed/get was not a byte string")
        del answer
        items, whole = found
        try:
            with self.peers.links.together():   # section 6.1: the wakes for these items come due together
                new = self.take(items)
        except Full as full:
            return self.end(False, f"an item was handed over that the node's storage cannot hold: {full}")
        if not whole:
            self.end(False, f"the answer to /rfed/get ended in the middle of an item, {new} taken in")
        else:
            self.end(True, f"{self.offered} offered, {len(self.asked)} wanted, {len(items)} handed over, {new} taken in")

    def items(self, answer):
        """What /rfed/get answers, as ([(hash, the id the old-version node gave, item), ...], whole);
        None when it is no byte string. `whole` is False when it ends in the middle of an item."""
        answer = as_bytes(answer)
        if answer is None:
            return None
        items, at, end = [], 0, len(answer)
        while at < end:
            if end - at < AROUND_AN_OLD_ITEM:
                return items, False
            hash, given, (length,) = answer[at:at + 16], answer[at + 16:at + 32], struct.unpack_from(">I", answer, at + 32)
            at += AROUND_AN_OLD_ITEM
            if end - at < length:
                return items, False
            items.append((hash, given, answer[at:at + length]))
            at += length
        return items, True

    def take(self, items):
        """Store what the old-version node handed over, and fan it out, as today's node does: the
        Distro Fanout for a hash that is a Distro Address registered here, the Channel Fanout
        otherwise. Nothing is checked, since nothing can be. Each item is stored under the id this
        standard gives it, with no stamp, and the id it came under is remembered beside it. An
        item whose own id the node remembers is not stored or fanned out again (section 10); the
        id it came under is remembered all the same. Returns how many were new here."""
        distros = self.peers.registered({hash for hash, _, _ in items})
        new = 0
        for hash, given, item in items:
            if hash in distros:
                digest = message_hash(item)
                id, kind = message_id(item, digest), MESSAGE
            else:
                digest = post_hash(hash, item)
                id, kind = post_id(digest), POST
            new += self.peers.keep(hash, hash in distros, kind, id, item, None, 0, digest, given=given)
        return new
