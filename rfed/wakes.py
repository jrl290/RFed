"""Notify: wakes (RFed.md section 6).

A wake is one packet that tells a device holding no link to open one and
fetch. It carries no content. It is sent once: no proof is asked for it, and a
wake that cannot leave is dropped, never kept for later.

    6.1  when a node wakes a device
    6.2  /notify/register, /notify/unregister: the alias and the relays
    6.3  the wake, straight to the device or through a push bridge

A push bridge (section 6.4) and a device's own wake address (section 6.5) are
other programs: a node only sends them packets.

Every call into RNS here is one its documentation describes.
"""

import queue
import threading
import time
import traceback

import RNS
from RNS.vendor import umsgpack

from .link import OK, identity_of, is_hash, refuse
from .settings import SYNC_WAKE_QUEUE, SYNC_WAKE_WAITING
from .store import POST, SYNC

OUT, SINGLE = RNS.Destination.OUT, RNS.Destination.SINGLE


def encrypts_to(alias):
    """Whether a wake can be encrypted to the alias. Reticulum takes any 64 bytes for a public
    key, and finds out that they are none only when it encrypts to them."""
    try:
        alias.encrypt(b"")
        return True
    except ValueError:
        return False


class Wakes:
    def __init__(self, identity, links, store, settings):
        self.links = links
        self.store = store
        self.settings = settings
        self.node = RNS.Destination.hash(identity, "rfed", "link")     # `node` of every wake: this node's link address
        self.leaving = queue.SimpleQueue()      # the wakes that are due, each with the relays it goes to
        links.wake = self.wake
        links.serve("/notify/register", self._register)
        links.serve("/notify/unregister", self._unregister)
        threading.Thread(target=self._send_all, daemon=True).start()

    # ---- 6.1 When a node wakes a device ----------------------------------------

    def wake(self, store, device, kind, hash, digest):
        """Something for the device was not given live (Links.queued). Wake it, by the table:

            an LXMF message for its Device Address    wake
            a message for its Distro                  wake
            a Distro Sync message                     wake only if the device now has 64 or more
                                                      messages of this Distro waiting, or the node's
                                                      queue holds three-quarters or more of all the
                                                      entries it may (section 5.5)
            a post                                    wake only if the subscription has the wake flag

        A wake goes to each of the device's relays. A device with no relay is
        not woken. This is called inside the store's transaction: the wake is
        noted, and leaves once the transaction is on disk. Returns what the
        log says of it.
        """
        relays = store.relays(device)
        if not relays:
            return "no wake, the device has no relay"
        if kind == POST and not store.wake_flag(device, hash):
            return "no wake, the subscription has no wake flag"
        if kind == SYNC and store.waiting_of_distro(device, hash) < SYNC_WAKE_WAITING and store.waiting_in_all() < SYNC_WAKE_QUEUE:
            return "no wake, Distro Sync is below its bounds"
        wake = umsgpack.packb([self.node, digest, hash if kind == POST else None])
        store.after(lambda: self.leaving.put((wake, digest, relays)))
        return f"a wake goes to its {len(relays)} relay(s)"

    # ---- 6.2 The alias and the relays -------------------------------------------

    def _register(self, caller, data):
        """[alias public key, bridge]: keep a relay for the caller, a way to reach it with a wake.

        The wake address is `rfed.notify` under the alias. `bridge` nil: the
        wake goes straight to the wake address. `bridge` an address: it goes
        to that push bridge. A relay the node already keeps is answered
        [true] and stays one relay.
        """
        if not (type(data) is list and len(data) == 2 and type(data[0]) is bytes and len(data[0]) == 64
                and (data[1] is None or is_hash(data[1]))):
            return refuse("invalid")
        key, bridge = data
        if key == caller.identity.get_public_key():
            return refuse("invalid")        # the alias is never the device's own identity
        alias = identity_of(key)
        if alias is None or not encrypts_to(alias):
            return refuse("invalid")        # 64 bytes that are no key
        if not self.settings.tier(caller.device).allow_notify_registration:
            return refuse("not_allowed")
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            if not store.relay(caller.device, RNS.Destination.hash(alias, "rfed", "notify"), key, bridge):
                return refuse("too_many")
        return OK

    def _unregister(self, caller, data):
        """[wake address, bridge]: end that relay. [true] also when there was nothing to end."""
        if not (type(data) is list and len(data) == 2 and is_hash(data[0]) and (data[1] is None or is_hash(data[1]))):
            return refuse("invalid")
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            store.unrelay(caller.device, data[0], data[1])
        return OK

    # ---- 6.3 The wake ------------------------------------------------------------
    #
    #     wake = [ bin(16) node, bin(32) message, bin(16) channel or nil ]
    #
    # `message` is the hash of the item the wake is for, which the node took
    # when the item arrived: LXMF's transient id of an LXMF message (for the
    # device or for its Distro), SHA-256(channel | post) of a post.

    def _send_all(self):
        """The one thread wakes leave from, in the order they came due.

        A wake is noted inside a request, or inside one of Reticulum's own
        callbacks. Neither waits for it to be encrypted and sent. What is due
        is held in memory only, until it has left or been dropped: a wake is
        never kept.
        """
        while True:
            wake, message, relays = self.leaving.get()
            for address, key, bridge in relays:
                try:
                    self._send(wake, message, address, identity_of(key), bridge)
                except Exception:
                    RNS.log(f"A wake for {RNS.prettyhexrep(address)} could not be sent:\n{traceback.format_exc()}", RNS.LOG_ERROR)

    def _send(self, wake, message, address, alias, bridge):
        """Send one wake to one relay, once. It asks no proof, and nothing sends it again."""
        about = f"A wake for {RNS.prettyhexrep(address)}"
        if bridge is None:
            # Straight to the device: the encrypted wake is the packet. Reticulum itself
            # encrypts a packet to a single destination: to the alias's key, or to the
            # ratchet of the wake address's last announce when that announce had one.
            if not RNS.Transport.has_path(address):
                # Reticulum would send a packet it has no path for out of every
                # interface (tests/stock.py). So it is handed nothing.
                RNS.Transport.request_path(address)
                RNS.log(f"{about} was dropped: no path to the wake address. The network was asked for it", RNS.LOG_VERBOSE)
                return
            packet = RNS.Packet(RNS.Destination(alias, OUT, SINGLE, "rfed", "notify"), wake, create_receipt=False)
            how = "straight to the wake address"
        else:
            # Through a bridge: one packet [ wake address, id, encrypted wake ]. The bridge's
            # key is known only from its announce. The wake inside is encrypted to the
            # alias's key and to no ratchet, so the device opens it with its alias alone,
            # whatever it has announced.
            holder = RNS.Identity.recall(bridge)
            if holder is None or not RNS.Transport.has_path(bridge):
                RNS.Transport.request_path(bridge)
                RNS.log(f"{about} was dropped: no path to the bridge {RNS.prettyhexrep(bridge)}, or no key for it yet. "
                        f"The network was asked", RNS.LOG_VERBOSE)
                return
            to = RNS.Destination(holder, OUT, SINGLE, "rfed", "push")
            if to.hash != bridge:
                RNS.log(f"{about} was dropped: {RNS.prettyhexrep(bridge)} is not the rfed.push address of a push bridge", RNS.LOG_VERBOSE)
                return
            id = RNS.Identity.full_hash(address + message)[:16]
            packet = RNS.Packet(to, umsgpack.packb([address, id, alias.encrypt(wake)]), create_receipt=False)
            how = f"through the bridge {RNS.prettyhexrep(bridge)}"
        if packet.send() is False:
            RNS.log(f"{about} was dropped: Reticulum could not send it {how}", RNS.LOG_WARNING)
        else:
            RNS.log(f"{about} left, {how}", RNS.LOG_VERBOSE)
