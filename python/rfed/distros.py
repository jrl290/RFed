"""Distros (RFed.md section 5).

A Distro is an LXMF identity that a user's devices share. Its `lxmf.delivery`
address is the Distro Address. Others send it ordinary LXMF messages through
propagation, and the node hands each message to every device registered
under the Distro.

    5.1  /distro/register, /distro/unregister
    5.2  /distro/announce, and sending the announce on
    5.3  catching a message, and the Distro Fanout
    5.4  /distro/pull
    5.5  /distro/sync: Distro Sync

`message_id` is the one place where a Distro message's id is made. Node peer
sync (section 9.3, peers.py) makes the same id with it. What the node stores
for a Distro message is the `items` table of store.py: the message without
the mark and without the stamp, the stamp and what it is worth, whether the
message carries the mark (its kind), and when it arrived. The node remembers
a message's id for 180 days after the message arrived (section 10), and takes
no message in again while it does.

A wake names a Distro message by `message_hash`, LXMF's transient id of it
(section 6.3). It is taken when the message arrives and kept with each queue
entry, so no wake reads a message again.

At a node a hash is a channel or a Distro Address, never both. The refusals
`is_distro` of sections 3.2, 4.1 and 4.2 ask `Store.is_distro`.
"""

import time
import traceback
from typing import NamedTuple

import RNS

from .link import OK, identity_of, is_hash, refuse
from .stamps import STAMP_BYTES as STAMP, propagation_worth
from .store import MESSAGE, SYNC, Full

MARK = b"rfed.distro.sync"      # the 16 bytes in front of a Distro Sync message (section 5.5)

# The parts of a Reticulum announce's data, in bytes (section 5.2).
KEY, NAME_HASH, RANDOM_HASH, RATCHET, SIGNATURE = 64, 10, 10, 32, 64

# How long after its last sending a Distro's announce is sent again, in seconds. A transport node on Reticulum 1.6
# forgets a path that nobody has used for 105 minutes, and only then takes a repeat in.
REPEAT_AFTER = 106 * 60

# Reticulum 1.6 takes in six announces of an address that come less than an hour apart, and refuses the next. Once an
# hour has passed since the last one it took in, it drops its count within five minutes more, here in seconds.
IN_A_ROW, ROW_ENDS_AFTER = 6, 65 * 60

# What Reticulum 1.6 adds to the end of the app_data of an announce with a network stamp: how long it is, and its first
# byte, which begins no msgpack value. UNDOCUMENTED: constants of `RNS.Identity`.
EXTENSION, MARKER = RNS.Identity.EXTPAYLOADLENGTH, RNS.Identity.EXTPAYLOADMARKER

# The name hash every announce of an `lxmf.delivery` address carries.
LXMF_DELIVERY = RNS.Identity.full_hash(RNS.Destination.expand_name(None, "lxmf", "delivery").encode("utf-8"))[:NAME_HASH]


def message_hash(message):
    """SHA-256 of the message without its stamp and without the mark: LXMF's transient id of it."""
    return RNS.Identity.full_hash(message)


def message_id(message, hash, marked=False):
    """A Distro message's id: the first 16 bytes of SHA-256 of the message without its stamp
    (section 5.3), which is `hash`, its `message_hash`. For a Distro Sync message it is taken
    over the mark and the message together (section 5.5), so the same message with the mark is
    another message with another id. Either way it is the same at every node."""
    return RNS.Identity.full_hash(MARK + message)[:16] if marked else hash[:16]


def address_of(identity):
    """The Distro Address: the `lxmf.delivery` address of the Distro's identity."""
    return RNS.Destination.hash(identity, "lxmf", "delivery")


def told(announce, ratchet):
    """What a Distro's announce tells the network, its ratchet and its app_data without the network
    stamp, and whether it has a network stamp."""
    rest = announce[KEY + NAME_HASH + RANDOM_HASH:]
    own_ratchet, app_data = (rest[:RATCHET], rest[RATCHET + SIGNATURE:]) if ratchet else (b"", rest[SIGNATURE:])
    stamped = len(app_data) >= EXTENSION and app_data[-EXTENSION] == MARKER
    return (own_ratchet, app_data[:-EXTENSION] if stamped else app_data), stamped


class Sent(NamedTuple):
    """The last sending of a Distro's announce. The node keeps this in memory, and none of it from run to run."""
    at: float               # when, by `time.monotonic`
    row: int = 0            # how many have gone out, each less than ROW_ENDS_AFTER after the one before
    what: tuple = None      # what it told
    stamped: bool = False   # whether it had a network stamp


class Distros:
    def __init__(self, links, store, settings, propagation):
        self.links = links
        self.store = store
        self.settings = settings
        self.propagation = propagation
        self.sent = {}                      # the last sending (`Sent`) of each Distro's announce, by its address
        self.started = time.monotonic()
        propagation.catch = self.catch
        links.serve("/distro/register", self._register)
        links.serve("/distro/unregister", self._unregister)
        links.serve("/distro/announce", self._announce)
        links.serve("/distro/pull", self._pull)
        links.serve("/distro/sync", self._sync)

    # ---- 5.1 Registering a device ---------------------------------------------

    def _register(self, caller, data):
        """[Distro public key, signature]: register the caller under the Distro.

        `signature` is the Distro identity's signature over the caller's own
        64-byte public key, the one Reticulum has proven on this link. It
        proves that a holder of the Distro's key wants this device in.
        """
        if not (type(data) is list and len(data) == 2 and all(type(part) is bytes and len(part) == 64 for part in data)):
            return refuse("invalid")
        key, signature = data
        own = caller.identity.get_public_key()
        if key == own:
            return refuse("invalid")        # a Distro's identity is never used as a device's
        distro = identity_of(key)
        if distro is None or not distro.validate(signature, own):
            return refuse("bad_signature")
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            store.register(caller.device, address_of(distro))
        return OK

    def _unregister(self, caller, data):
        """Distro Address: remove the caller from the Distro here. [true] also when there was nothing to end.
        With its last device, the node lets go of the Distro's announce (section 10)."""
        if not is_hash(data):
            return refuse("invalid")
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            store.unregister(caller.device, data)
        return OK

    # ---- 5.2 The Distro's announce --------------------------------------------

    def _announce(self, caller, data):
        """[announce, ratchet]: keep the Distro's announce, and send it into the network at once when it
        tells something new. Every other goes out with the next repeat.

        `announce` is the data of a Reticulum announce of the Distro Address:

            public key (64) | name hash (10) | random hash (10) | ratchet (32, only when `ratchet` is true) | signature (64) | app_data
        """
        if not (type(data) is list and len(data) == 2 and type(data[0]) is bytes and type(data[1]) is bool):
            return refuse("invalid")
        announce, ratchet = data
        # It has every part its layout names, and it is no longer than a Reticulum packet carries.
        if not KEY + NAME_HASH + RANDOM_HASH + (RATCHET if ratchet else 0) + SIGNATURE <= len(announce) <= RNS.Packet.PLAIN_MDU:
            return refuse("invalid")
        key, rest = announce[:KEY], announce[KEY:]
        name_hash, random_hash, rest = rest[:NAME_HASH], rest[NAME_HASH:NAME_HASH + RANDOM_HASH], rest[NAME_HASH + RANDOM_HASH:]
        ratchet_key, rest = (rest[:RATCHET], rest[RATCHET:]) if ratchet else (b"", rest)
        signature, app_data = rest[:SIGNATURE], rest[SIGNATURE:]
        distro = identity_of(key)
        address = address_of(distro) if distro is not None else None
        # As Reticulum checks an announce: the signature is over the address and every part but itself.
        valid = (distro is not None and name_hash == LXMF_DELIVERY
                 and distro.validate(signature, address + key + name_hash + random_hash + ratchet_key + app_data))
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            if address is None or not store.is_registered(caller.device, address):
                return refuse("not_registered")
            if not valid:
                return refuse("bad_signature")
            what, stamped = told(announce, ratchet)
            # One for a Distro: the last one accepted. But a device on Reticulum 1.5 makes announces without a stamp,
            # which Reticulum 1.6 drops. So one of those does not take the place of a stamped one that tells the same.
            kept = store.announce(address)
            if stamped or kept is None or told(*kept) != (what, True):
                store.keep_announce(address, announce, ratchet)
            last = self.sent.get(address, Sent(self.started))
            new = what != last.what or stamped and not last.stamped
            sending = self._next(last, what, stamped)
            at_once = new and sending.row <= IN_A_ROW
            if at_once:
                self.sent[address] = sending
        if at_once:
            self.send_on(address, announce, ratchet)
        return OK

    @staticmethod
    def _next(last, what, stamped):
        """The `Sent` of an announce that is sent now, after `last`."""
        now = time.monotonic()
        return Sent(now, last.row + 1 if now - last.at < ROW_ENDS_AFTER else 1, what, stamped)

    def repeat(self, every=False):
        """Send again each kept announce that was last sent REPEAT_AFTER ago, or an announce interval
        ago where that is longer; with `every`, all of them, as the node does at its start. Returns
        when the next one is due, by `time.monotonic`.

        Reticulum takes in an announce it has heard before only where it no
        longer holds a path to the address. So these repeats bring a Distro
        back where it has been forgotten, and change nothing where it is
        still known.
        """
        after = max(REPEAT_AFTER, self.settings.announce_interval_minutes * 60)
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)    # an announce lives while a device is registered under its Distro
            kept = store.announces()
            now = time.monotonic()
            last = {address: self.sent.get(address, Sent(self.started)) for address, _, _ in kept}
            due = [row for row in kept if every or now - last[row[0]].at >= after]
            self.sent = last | {address: self._next(last[address], *told(announce, ratchet)) for address, announce, ratchet in due}
            next_due = min((sent.at for sent in self.sent.values()), default=now) + after
        for address, announce, ratchet in due:
            self.send_on(address, announce, ratchet)
        return next_due

    def send_on(self, address, announce, ratchet):
        """Send a Distro's announce into the network, unchanged, as an announce of the Distro Address."""
        try:
            # The address as a destination to send to. Reticulum registers nothing for it.
            destination = RNS.Destination(identity_of(announce[:KEY]), RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
            # UNDOCUMENTED: the list `RNS.Transport.interfaces`, an interface's `OUT`,
            # `online` and `mode`, and the arguments `packet_type`, `context_flag` and
            # `attached_interface` of RNS.Packet. RNS documents one way to announce,
            # `Destination.announce`, and it signs with the private key of an address
            # the program itself answers at. The node holds no Distro's key and answers
            # at no Distro Address. And a plain announce packet is stopped inside RNS
            # (Transport.outbound) when the address is neither local nor known by a
            # path. A packet with its interface named passes, so the node sends one on
            # each interface RNS would announce a local address on: every one that
            # sends, but for access points.
            sent = 0
            for interface in list(RNS.Transport.interfaces):
                if interface.OUT and interface.online and interface.mode != RNS.Interfaces.Interface.Interface.MODE_ACCESS_POINT:
                    RNS.Packet(destination, announce, packet_type=RNS.Packet.ANNOUNCE, create_receipt=False,
                               context_flag=RNS.Packet.FLAG_SET if ratchet else RNS.Packet.FLAG_UNSET,
                               attached_interface=interface).send()
                    sent += 1
        except Exception:
            RNS.log(f"The announce of Distro {RNS.prettyhexrep(address)} could not be sent:\n{traceback.format_exc()}", RNS.LOG_ERROR)
            return
        if sent:
            RNS.log(f"Sent the announce of Distro {RNS.prettyhexrep(address)} on {sent} interface(s)", RNS.LOG_VERBOSE)
        else:
            RNS.log(f"The announce of Distro {RNS.prettyhexrep(address)} went nowhere: no interface is up to send it on", RNS.LOG_WARNING)

    # ---- 5.3 Catching a message, and the Distro Fanout ------------------------

    def catch(self, message, stamp, hash, worth=None):
        """LXMF has taken in `message` and checked its propagation stamp, and hands the two over apart.
        `hash` is the message's `message_hash`. `worth` is what the stamp is worth, where the
        caller has weighed it already, as an upload on the device's link has.

        Returns None when the message's destination, its first 16 bytes, is
        not a Distro Address registered here: the message is LXMF's. Otherwise
        RFed takes it: LXMF does not keep it and does not offer it to LXMF
        peers. Returns True when the message is new here, and False for one
        whose id the node remembers (section 10), which is not stored or
        fanned out again: what LXMF's own sync hands over once more, and a
        message the node has let go of since.
        """
        distro, item = message[:16], message_id(message, hash)
        with self.store as store:
            if not store.is_distro(distro):
                return None
        # What the stamp is worth: the more of its two forms (stamps.py), not the
        # worth LXMF's check reported, which can be the lesser form's. It takes a
        # workblock of 256,000 bytes, so it is worked out outside the store's
        # lock, and only for a Distro's message.
        if worth is None:
            worth = propagation_worth(message, stamp) or 0
        now = time.time()
        with self.store as store:
            store.expire(now, self.links.holds_link)
            if not store.is_distro(distro):
                return None
            if store.remembers(item):
                return False
            store.put(item, MESSAGE, distro, message, stamp, worth, hash, now)      # raises Full: the message is not taken
            pushes = self.fanout(store, distro, MESSAGE, item, hash, now)
        self.links.push(pushes, "/lxmf/delivery", message)
        return True

    def fanout(self, store, distro, kind, item, hash, now, but=None):
        """Distro Fanout. For each device registered under the Distro at this node (but for `but`):

            if the device holds its link here:
                push /lxmf/delivery; done when it answers [true]
            otherwise, or when the push is not confirmed:
                queue the message for the device under the Distro
                wake it      (section 6: Links.queued. For a Distro Sync message, only at the bounds of section 5.5)

        Call it inside the transaction that stored the message, as Channel
        Fanout is called. `hash` is the message's `message_hash`. Returns the
        pushes to send with `Links.push`. A message that arrives from another
        node is fanned out the same way (section 9.3, peers.py).
        """
        pushes = []
        for device in store.registered(distro):
            if device != but:
                push = self.links.hand(store, device, kind, distro, item, hash, now)
                if push is not None:
                    pushes.append(push)
        return pushes

    # ---- 5.4 Pulling ----------------------------------------------------------

    def _pull(self, caller, data):
        """nil: the Distro messages queued for the caller, of every Distro at once.
        Each message starts with its Distro Address, as every LXMF message starts with its destination."""
        if data is not None:
            return refuse("invalid")
        return self.links.page(caller, None)

    # ---- 5.5 Distro Sync ------------------------------------------------------

    def _sync(self, caller, data):
        """mark (16) | Distro Address (16) | encrypted part | stamp (32)

        What a device sends to its own Distro so that the user's other
        devices have it too: one LXMF message for the Distro, as LXMF would
        upload it, with the mark in front that says "do not wake for this".
        The stamp is LXMF's propagation stamp over the mark and the message
        together, so no node can put the mark on a message or take it off.
        """
        if not (type(data) is bytes and data.startswith(MARK) and len(data) >= len(MARK) + 16 + STAMP):
            return refuse("invalid")
        message, stamp = data[len(MARK):-STAMP], data[-STAMP:]
        # Two hashes, by what each is defined over: the id over the mark and the
        # message, and the hash a wake names over the message alone (section 6.3).
        hash = message_hash(message)
        distro, item = message[:16], message_id(message, hash, marked=True)
        cost, limit = self.propagation.asks()       # as for a message a device uploads (section 8)
        if len(message) + STAMP > limit:
            return refuse("too_large")
        # LXMF's propagation stamp over the mark and the message, as stamps.py weighs it.
        worth = propagation_worth(data[:-STAMP], stamp)
        now = time.time()
        with self.store as store:
            store.expire(now, self.links.holds_link)
            if not store.is_registered(caller.device, distro):
                return refuse("not_registered")
            if worth is None or worth < cost:
                return refuse("stamp_invalid")
            if store.remembers(item):
                return OK       # a message whose id the node remembers is answered [true], and is not stored or handed on again
            try:
                store.put(item, SYNC, distro, message, stamp, worth, hash, now)
            except Full as full:
                RNS.log(f"A Distro Sync message was refused: {full}", RNS.LOG_WARNING)
                return refuse("failed")
            # To the Distro's other devices here, not back to the caller, and without the mark.
            pushes = self.fanout(store, distro, SYNC, item, hash, now, but=caller.device)
        self.links.push(pushes, "/lxmf/delivery", message)
        return OK
