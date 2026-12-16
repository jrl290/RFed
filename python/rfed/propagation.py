"""LXMF propagation (RFed.md section 8).

An RFed node is a stock LXMF propagation node. Its `lxmf.propagation`
address, its peers, its store, its stamps, limits and expiry are LXMF's:
this module makes an `LXMF.LXMRouter` as LXMF publishes it, under the node's
identity, and turns its propagation node on. Any LXMF client is served there
by LXMF itself, and nothing here stands between the two.

RFed adds three things, and they are all in this module:

    /propagation/upload   LXMF's upload with one message, on the device's link
    /propagation/get      LXMF's /get, on the device's link
    `Propagation.take_in` what RFed does when LXMF takes in a message, from a
                          device or from a peer: the three cases of section 8

Calls into LXMF that it does not document are marked UNDOCUMENTED, each with
the reason there is no documented way. LXMF documents next to none of its
node's calls, so most of what a node needs is of that kind.
"""

import threading
import time
import traceback

import LXMF
import RNS
from LXMF.LXMPeer import LXMPeer
from RNS.vendor import umsgpack

from .link import OK, refuse
from .stamps import STAMP_BYTES, propagation_worth
from .store import Full


class Router(LXMF.LXMRouter):
    """LXMF's router, with one thing added: RFed sees each message the propagation node takes in.

    UNDOCUMENTED method `LXMRouter.lxmf_propagation`. Every message passes it
    on its way into LXMF's store, whether a client uploaded it or a peer
    handed it over, once LXMF has checked its stamp. LXMF has no callback
    there, so the node extends the method. What LXMF does with a message it
    keeps is LXMF's own code, called and not changed.
    """

    rfed = None     # the `Propagation` this router belongs to

    def lxmf_propagation(self, lxmf_data, *args, stamp_value=None, stamp_data=None, refuses=False, worth=None, **kwargs):
        """`refuses` and `worth` are RFed's own arguments: the caller can refuse the message to its
        sender, and has weighed its stamp already (stamps.py)."""
        def keep():
            return super(Router, self).lxmf_propagation(lxmf_data, *args, stamp_value=stamp_value, stamp_data=stamp_data, **kwargs)

        if stamp_data is None:
            # Not a message the propagation node takes in: LXMF's other two
            # uses of this method (a paper message, a message this router
            # fetched for itself) come without a stamp. They are LXMF's alone.
            return keep()
        try:
            return self.rfed.take_in(lxmf_data, stamp_data, keep, worth)
        except Full as full:
            if refuses:
                raise       # on the device's link the request is answered `failed` (section 10)
            # LXMF's own handlers have no way to refuse a message: its sender holds
            # its proof already, and an error raised here would cost the other
            # messages of the same transfer. So the node does what LXMF does when
            # it cannot write a message: it says so, and goes on.
            RNS.log(f"A message for a Distro was dropped: {full}", RNS.LOG_WARNING)
            return False


class Propagation:
    def __init__(self, identity, folder, links, store, settings):
        self.links = links
        self.store = store
        self.intake = threading.Lock()      # held while LXMF's list of stored messages is changed or read from here
        # Section 5.3: distros.py puts its `catch` here. Until then no address is a Distro Address.
        self.catch = lambda message, stamp, hash, worth: None
        # LXMF keeps everything of its own under `folder`/lxmf. Its settings
        # are those of the node's `[propagation]` section, each under the name
        # lxmd reads it by; one that is left out is left to LXMF, but for the
        # flexibility, which is the node's 8 then (settings.py, section 8).
        self.router = Router(identity=identity, storagepath=folder, name=settings.name, **settings.lxmf)
        self.router.rfed = self
        self.router.set_message_storage_limit(megabytes=settings.lxmf_storage_mb)
        links.lxmf_holds = self.holds
        links.serve("/propagation/upload", self._upload)
        links.serve("/propagation/get", self._get)

    def start(self):
        """Turn LXMF's propagation node on. LXMF announces `lxmf.propagation` by itself when it has."""
        self.router.enable_propagation()
        RNS.log(f"LXMF propagation node {RNS.prettyhexrep(self.router.propagation_destination.hash)} is on", RNS.LOG_NOTICE)

    def announce(self):
        """Announce `lxmf.propagation` again, as LXMF's own daemon does at its announce interval."""
        self.router.announce_propagation_node()

    def announcement(self):
        """The address `lxmf.propagation` and the app_data of its announce, as LXMF makes it."""
        return self.router.propagation_destination, self.router.get_propagation_node_app_data()

    def announced(self):
        """(cost, flexibility, limit): what the node's `lxmf.propagation` announce says of a
        propagation stamp's cost and its flexibility, and of the largest message, in kilobytes."""
        # UNDOCUMENTED method `LXMRouter.get_propagation_node_app_data`: LXMF documents no way
        # to ask what it announces, and a device reads the costs here.
        said = umsgpack.unpackb(self.announcement()[1])
        # 5: [stamp cost, its flexibility, the peering cost], rounded up to whole numbers by
        # LXMF 1.3, which are exact here: the node's settings take whole numbers only.
        # 3: the limit for one message, in kilobytes.
        return said[5][0], said[5][1], said[3]

    def asks(self):
        """(cost, limit): the least a propagation stamp may be worth here, and the largest message in bytes.

        Both are read from what the node's `lxmf.propagation` announce says,
        where a device learns them as any LXMF client does (section 3.2): the
        cost it asks less LXMF's flexibility, and its limit for one message.
        """
        cost, flexibility, limit = self.announced()
        return max(0, cost - flexibility), int(limit * 1000)

    # ---- The two requests on the device's link ---------------------------------
    # LXMF has no entry that takes an upload or a /get which arrived on another
    # address's link: its own two upload handlers want LXMF's own packet or
    # Resource and prove or close LXMF's own link. So each request below makes
    # the same calls into LXMF that LXMF's handler makes, and copies none of
    # its code.

    def _upload(self, caller, data):
        """[timebase, [message]]: LXMF's upload value with one message, its propagation stamp at its end.

        Handled as LXMF handles a client's upload: the stamp is checked, as
        stamps.py weighs LXMF's propagation stamp, and LXMF's router takes the
        message in. A message LXMF already has is answered [true] as well, as
        LXMF proves a client's upload.
        """
        if not (type(data) is list and len(data) == 2 and type(data[0]) is float
                and type(data[1]) is list and len(data[1]) == 1 and type(data[1][0]) is bytes):
            return refuse("invalid")
        stamped = data[1][0]
        cost, limit = self.asks()
        if len(stamped) > limit:
            return refuse("too_large")
        message, stamp = stamped[:-STAMP_BYTES], stamped[-STAMP_BYTES:]
        value = propagation_worth(message, stamp)
        if value is None or value < cost:
            return refuse("stamp_invalid")
        try:
            self.router.lxmf_propagation(message, stamp_value=value, stamp_data=stamp, refuses=True, worth=value)
        except Full as full:
            RNS.log(f"A message for a Distro was refused: {full}", RNS.LOG_WARNING)
            return refuse("failed")
        # UNDOCUMENTED attribute `LXMRouter.client_propagation_messages_received`: LXMF's
        # own count of what clients uploaded, which its handler adds to at this point.
        self.router.client_propagation_messages_received += 1
        return OK

    def _get(self, caller, data):
        """LXMF's /get: the same data and the same answers, LXMF's error numbers included.

        The answer is LXMF's own, handed on as it is: a list of message ids,
        a list of messages, or one of LXMF's error numbers. It is the one
        answer on the link that is not an array starting with a bool.
        """
        # LXMF reads the first two elements, each nil or a list of ids, and
        # leaves a client that sends anything else without an answer. Here
        # every request is answered (section 3.1).
        if not (type(data) is list and len(data) >= 2 and all(
                part is None or (type(part) is list and all(type(id) is bytes for id in part)) for part in data[:2])):
            return refuse("invalid")
        answer = self._lxmf_get(data, caller.identity, caller.request, caller.at)
        if answer is None:
            RNS.log(f"/propagation/get of {RNS.prettyhexrep(caller.device)}: LXMF met an error of its own and gave no answer", RNS.LOG_ERROR)
            return refuse("failed")
        return answer

    def _lxmf_get(self, data, identity, request=None, at=None):
        # UNDOCUMENTED method `LXMRouter.message_get_request`: the handler LXMF itself
        # registers for /get on `lxmf.propagation`. It needs only the caller's
        # identity, not LXMF's link, so it is called as Reticulum would call it.
        # It walks LXMF's list of stored messages, which LXMF does not guard: so
        # it does not run while a message is on its way into that list.
        with self.intake:
            return self.router.message_get_request(LXMPeer.MESSAGE_GET_PATH, data, request, identity, at or time.time())

    def holds(self, identity):
        """How many messages LXMF holds for the identity's `lxmf.delivery` address: position 5 of
        the hello's answer. It is the length of the list LXMF's /get gives that identity, so the
        hello and the /propagation/get that follows it agree. None when LXMF gave no list."""
        listed = self._lxmf_get([None, None], identity)
        return len(listed) if type(listed) is list else None

    # ---- What RFed does when LXMF takes in a message ----------------------------

    def take_in(self, message, stamp, keep, worth=None):
        """LXMF has taken in a message, from a device or from a peer, and has checked its stamp.
        `keep()` lets LXMF store the message as usual, and says whether it was new to LXMF.
        `worth` is what the stamp is worth, where the caller has weighed it already.

            1. The destination is a Distro Address registered here: RFed takes the
               message (section 5.3). LXMF does not keep it.
            2. Otherwise LXMF stores it as usual. If the destination is the Device
               Address of a device that holds its link here, the node pushes it with
               /lxmf/delivery. The message stays in LXMF's store either way.
            3. If that push is not confirmed, or the device holds no link, the node
               wakes the device (Links.queued). It wakes for a message once, when
               LXMF first stores it.

        Returns what LXMF's own method returns: whether the message was new.
        """
        # LXMF's transient id of the message: the hash of it without its stamp. RFed
        # takes it once, here. A Distro message's id is made from it (section 5.3),
        # and a wake names the message by it (section 6.3).
        hash = RNS.Identity.full_hash(message)
        taken = self.catch(message, stamp, hash, worth)     # 1
        if taken is not None:
            return taken
        # One message can come in on two links at once. The lock lets LXMF
        # look at them one after the other, so the message is new only once.
        # It is never held together with the store's lock.
        with self.intake:
            new = keep()                                    # 2
        if new is True:
            try:
                self._stored(message, hash)
            except Exception:
                # LXMF holds the message, and the device fetches it there. Only the push or the wake is lost.
                RNS.log(f"A message LXMF stored could not be pushed or woken for:\n{traceback.format_exc()}", RNS.LOG_ERROR)
        return new

    def _stored(self, message, hash):
        """LXMF has stored a message it did not hold before (cases 2 and 3). `hash` is its transient id."""
        device = message[:16]                               # an LXMF message starts with its destination
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            # Any other destination is no device of this node: nobody to push to, and no relay to wake.
            push = self.links.hand_lxmf(store, device, hash) if store.knows(device) else None
        if push is not None:
            self.links.push([push], "/lxmf/delivery", message)
