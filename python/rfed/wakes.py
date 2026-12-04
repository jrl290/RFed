"""Notify: wakes (RFed.md section 6).

A wake is one packet that tells a device holding no link to open one and
fetch. It carries no content. Every wake packet asks for Reticulum's proof,
and a wake that is not proved is tried again: three tries at most.

    6.1  when a node wakes a device; coalescing, and the two wakes a device may have on their way
    6.2  /notify/register, /notify/unregister: the alias and the relays
    6.3  the wake, straight to the device or through a push bridge; its
         proof, and its three tries

A push bridge (section 6.4) and a device's own wake address (section 6.5) are
other programs: a node only sends them packets.

Every time here is Reticulum's own, or a multiple of one: the node sets none.
Every call into RNS here is one its documentation describes, but for the
three marked UNDOCUMENTED.
"""

import collections
import contextlib
import heapq
import itertools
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


def path_time():
    """Reticulum's own time for a path request, as its path discovery takes it (Transport.py, where
    it looks for a path on behalf of a request): the larger of its PATH_REQUEST_TIMEOUT and of a
    full round trip of its largest packet on its slowest interface. A program on a shared
    instance is given the second by that instance."""
    # UNDOCUMENTED constant `Transport.PATH_REQUEST_TIMEOUT`: RNS names that time nowhere else.
    return max(RNS.Transport.PATH_REQUEST_TIMEOUT, RNS.Reticulum.get_instance().get_medium_path_timeout() or 0)


class Wake:
    """One wake for a device, to each of the device's relays, from when it is due until every relay
    is done with it (section 6.1). It stands for its own item and for every item for the device that
    came due before it left. It is in memory only, as its Leavings are."""

    def __init__(self, device, wake, message, relays):
        self.device = device            # the Device Address
        self.wake = wake                # the packed wake, which names the first item
        self.message = message          # the hash of the first item
        self.relays = relays            # (wake address, alias key, bridge) of each relay the device had when that item arrived
        self.items = 1                  # how many items it stands for
        self.sent = False               # whether a packet of it has left
        self.open = 0                   # how many of its relays are not done with it


class Leaving:
    """One wake on its way to one relay, from when it comes due until it is proved or given up.
    It is in memory only: a node that stops forgets it (section 6.3)."""

    def __init__(self, of, address, bridge):
        self.of = of                    # the Wake it is part of
        self.wake = of.wake             # the packed wake
        self.message = of.message       # the hash of the item it is for
        self.address = address          # the device's wake address
        self.alias = None               # the alias, as an identity that holds its public key
        self.bridge = bridge            # the bridge it goes through, or None
        self.to = bridge or address     # the relay's own address: where the packet goes, and what a path is asked for
        # How the log names it: the wake address, a short form of the item's hash, and the relay.
        self.about = f"A wake for {RNS.prettyhexrep(address)} (item {self.message[:4].hex()})"
        self.relay = "the wake address" if bridge is None else f"the bridge {RNS.prettyhexrep(bridge)}"
        self.how = f"straight to {self.relay}" if bridge is None else f"through {self.relay}"
        self.tries = 0                  # how many packets of it have left
        self.T = None                   # the time Reticulum gave try 1 for its proof
        self.receipt = None             # Reticulum's receipt of the try that is out
        self.failed = None              # when Reticulum last reported no proof
        self.not_before = 0.0           # the next try goes no sooner
        self.wait = None                # the timer of that wait, while it runs
        self.asked = None               # when the network was last asked for a path
        self.bound = None               # the timer of Reticulum's own time for that asking, while the wake waits for a path
        self.done = False


class Wakes:
    # While a wake waits for a path, this is registered with Reticulum as an announce handler.
    # Reticulum then hands `received_announce` every announce it takes in, those that answer a
    # path request among them. A relay's address is a device's wake address or a bridge's, and a
    # device may name any address as its bridge.
    aspect_filter = None
    receive_path_responses = True

    def __init__(self, identity, links, store, settings):
        self.links = links
        self.store = store
        self.settings = settings
        self.node = RNS.Destination.hash(identity, "rfed", "link")     # `node` of every wake: this node's link address
        self.events = queue.SimpleQueue()   # what the wake thread goes on with: a wake that is due, and what Reticulum reports
        # These belong to the wake thread alone. (`received_announce` looks whether an address is in `waiting`.)
        self.timers = []                    # a heap of (when, number, the wake): the waits that run
        self.numbers = itertools.count(1)
        self.waiting = {}                   # a relay's address -> the wakes that wait for a path to it
        # A relay's address whose path the node dropped and has not heard of since -> when it dropped it.
        # Reticulum takes a dropped path out of its table a moment after the call, and until then says that it
        # has it. Where the node is a program on a shared instance, its own table keeps the path.
        self.dropped = {}
        self.unfinished = 0                 # how many wakes are on their way, counted by relay
        # A Device Address -> [its Wake that left or is about to, the Wake that waits behind it or None] (section 6.1).
        self.devices = {}
        self.local = threading.local()      # `batch`: the items of a hand-over that is being taken in on this thread
        links.wake = self.wake
        links.together = self.together
        links.serve("/notify/register", self._register)
        links.serve("/notify/unregister", self._unregister)
        threading.Thread(target=self._run, daemon=True).start()

    def stop(self):
        """The node is stopping. A wake that is not finished is in memory only (section 6.3): it is
        forgotten, and none is sent when the node starts again."""
        waited = sum(1 for places in list(self.devices.values()) if places[1] is not None)
        if self.unfinished or waited:
            RNS.log(f"{self.unfinished} wake(s) were not finished{f', and {waited} waited' if waited else ''}. They are "
                    f"forgotten: none is sent when the node starts again", RNS.LOG_NOTICE)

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
        noted, and is due once the transaction is on disk. Whether it leaves
        then, joins a wake that has not left, or waits is decided as it comes
        due (`_due`). Returns what the log says of it.
        """
        relays = store.relays(device)
        if not relays:
            return "no wake, the device has no relay"
        if kind == POST and not store.wake_flag(device, hash):
            return "no wake, the subscription has no wake flag"
        if kind == SYNC and store.waiting_of_distro(device, hash) < SYNC_WAKE_WAITING and store.waiting_in_all() < SYNC_WAKE_QUEUE:
            return "no wake, Distro Sync is below its bounds"
        due = (device, umsgpack.packb([self.node, digest, hash if kind == POST else None]), digest, relays)
        store.after(lambda: self._noted(due))
        return f"a wake is due for its {len(relays)} relay(s)"

    def _noted(self, due):
        """A wake is due, and its item is on disk. This thread is the one that stored the item: inside
        a hand-over (`together`) the wake goes with the hand-over's others, and otherwise by itself."""
        batch = getattr(self.local, "batch", None)
        if batch is not None:
            batch.append(due)
        else:
            self.events.put(("due", [due]))

    @contextlib.contextmanager
    def together(self):
        """The items stored on this thread inside this come due together, as one hand-over of a peer
        does: their wakes reach the wake thread at once, once the last is stored, so that each device
        gets one wake for all of them (section 6.1)."""
        if getattr(self.local, "batch", None) is not None:
            yield                           # inside another: that one hands them on
            return
        self.local.batch = []
        try:
            yield
        finally:
            batch, self.local.batch = self.local.batch, None
            if batch:
                self.events.put(("due", batch))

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
    #
    # Its proof and its three tries, each wake for itself and for each relay:
    #
    #     T = the time Reticulum gives try 1 for its proof
    #
    #     try 1:  send the wake, asking Reticulum for its proof
    #         the proof comes             ->  the wake is done
    #         Reticulum reports no proof  ->  log it; drop the path to the relay
    #     try 2:  when T has passed since that failure and a path is known,
    #             send the wake in a new packet, asking for its proof
    #         Reticulum reports no proof  ->  log it
    #     try 3:  when 2T has passed since that failure,
    #             send the wake in a new packet, asking for its proof
    #         Reticulum reports no proof  ->  log "not delivered"; give the wake up
    #
    #     whenever a wake has no path to its relay (as it comes due, or when a
    #     wait is over):
    #         ask the network for one, and go on when it is known
    #         none in Reticulum's own time for a path request
    #                                     ->  log "not delivered: no path"; give the wake up
    #
    # The path is dropped at the first failure, and the network is asked for
    # another only when the wait before try 2 is over. Asked at once, a
    # Reticulum that the node shares with other programs answers from the path
    # it was just told to drop, and nobody asks the network (tests/run.py,
    # the run `shared`).
    #
    # A wake that is given up is never sent later, and nothing else follows from
    # it: the relay stays, and the item waits for the device.

    def _run(self):
        """The one thread wakes leave from, and the only place where a wake goes on.

        A wake is noted inside a request, or inside one of Reticulum's own
        callbacks. Neither waits for it: each only says here what happened.
        This thread waits for the next of those: a wake that is due, a proof
        or none (Reticulum's two calls on a packet's receipt), an announce
        Reticulum took in for an address a wake waits for, or the end of a
        wait. It looks at nothing in between. While no wake is unfinished no
        wait runs and Reticulum calls nothing here: this thread waits for
        the next wake that comes due.

        Wakes that come due are taken together with every other wake that is
        due by then, so that the items of a burst make one wake for a device
        (section 6.1). What else was waiting here goes on after them, in the
        order it came.
        """
        later = collections.deque()         # what came while wakes that were due were taken together
        while True:
            # A timer whose wake is done with, or has gone on another way, is dropped as it reaches
            # the top. So once no wake is unfinished no timer is left.
            while self.timers and self.timers[0][1] not in (self.timers[0][2].wait, self.timers[0][2].bound):
                heapq.heappop(self.timers)
            now = time.monotonic()
            if self.timers and self.timers[0][0] <= now:
                _, number, leaving = heapq.heappop(self.timers)
                event = ("timer", leaving, number)
            elif later:
                event = later.popleft()
            else:
                try:
                    event = self.events.get(timeout=self.timers[0][0] - now if self.timers else None)
                except queue.Empty:
                    continue
            while event[0] == "due":
                try:
                    more = self.events.get_nowait()
                except queue.Empty:
                    break
                if more[0] == "due":
                    event = ("due", event[1] + more[1])
                else:
                    later.append(more)
            try:
                getattr(self, "_" + event[0])(*event[1:])
            except Exception:
                RNS.log(f"A wake could not go on:\n{traceback.format_exc()}", RNS.LOG_ERROR)
                for part in event[1:]:
                    if isinstance(part, Leaving):
                        self._end(part)

    def _due(self, due):
        """Wakes are due, each (device, packed wake, item, relays), in the order their items came due
        (section 6.1). A device's wake that has not left yet takes the item in: it stands for every
        item that came due before it left. Once it has left, the next item makes a wake that waits
        behind it, and every item after that joins the one that waits. The new wakes leave once all
        of `due` is taken in, so that items that came due together make one wake."""
        new = []
        for device, wake, message, relays in due:
            places = self.devices.get(device)
            if places is None:
                self.devices[device] = [Wake(device, wake, message, relays), None]
                new.append(self.devices[device][0])
                continue
            item, first = message[:4].hex(), places[0].message[:4].hex()
            if not places[0].sent:
                places[0].items += 1
                RNS.log(f"Item {item} for {RNS.prettyhexrep(device)} joins the wake for item {first}, which has not left yet",
                        RNS.LOG_VERBOSE)
            elif places[1] is None:
                places[1] = Wake(device, wake, message, relays)
                RNS.log(f"A wake for {RNS.prettyhexrep(device)} (item {item}) waits: the wake for item {first} has left and "
                        f"is being tried", RNS.LOG_VERBOSE)
            else:
                places[1].items += 1
                RNS.log(f"Item {item} for {RNS.prettyhexrep(device)} joins the wake for item {places[1].message[:4].hex()}, "
                        f"which waits", RNS.LOG_VERBOSE)
        for wake in new:
            self._start(wake)

    def _start(self, wake):
        """The wake leaves, to each of its relays, which it tries for by itself (section 6.3)."""
        wake.open = len(wake.relays)        # all of them first: a relay can be done with it before the next is tried
        for address, key, bridge in wake.relays:
            self.unfinished += 1
            leaving = None
            try:
                leaving = Leaving(wake, address, bridge)
                leaving.alias = identity_of(key)
                self._go_on(leaving)
            except Exception:
                # A relay that cannot be tried is done with the wake, so that the device's next wake is not held up.
                RNS.log(f"A wake for {RNS.prettyhexrep(address)} could not be sent:\n{traceback.format_exc()}", RNS.LOG_ERROR)
                if leaving is None:
                    self._relay_done(wake)
                else:
                    self._end(leaving)

    def _done(self, wake):
        """Every relay is done with the wake: the one waiting behind it, if any, leaves now."""
        places = self.devices.get(wake.device)
        if places is None or places[0] is not wake:
            return
        if places[1] is None:
            del self.devices[wake.device]
        else:
            self.devices[wake.device] = [places[1], None]
            self._start(places[1])

    def _go_on(self, leaving, over=False):
        """Send the wake's next try, if its relay has a path and the wait before that try is over.

        A relay has a path when Reticulum has one to its address and, for a
        bridge, the node knows the bridge's key. A path the node dropped
        counts as none until Reticulum has heard of the address again, or
        its own time for the asking is over (`dropped`). With none the node
        asks the network, and the announce that answers brings the wake here
        again (`received_announce`). `over`: Reticulum's own time for that
        asking has passed.
        """
        holder = None if leaving.bridge is None else RNS.Identity.recall(leaving.bridge)
        if holder is not None and RNS.Destination.hash(holder, "rfed", "push") != leaving.bridge:
            RNS.log(f"{leaving.about} was not delivered: {RNS.prettyhexrep(leaving.bridge)} is not the rfed.push address of a "
                    f"push bridge. Nothing was sent", RNS.LOG_WARNING)
            return self._end(leaving)
        now = time.monotonic()
        dropped = leaving.to in self.dropped and not over
        if dropped or not RNS.Transport.has_path(leaving.to) or (leaving.bridge is not None and holder is None):
            if over:
                RNS.log(f"{leaving.about} was not delivered: no path to {leaving.relay} came in the {now - leaving.asked:.0f} s "
                        f"Reticulum gives a path request ({leaving.tries} of its tries had left)", RNS.LOG_WARNING)
                self._end(leaving)
            elif leaving.bound is None:
                # Reticulum would send a packet it has no path for out of every interface
                # (tests/stock.py). So it is handed nothing, and is asked for the path.
                leaving.asked = now
                leaving.bound = self._at(now + path_time(), leaving)
                first = not self.waiting
                self.waiting.setdefault(leaving.to, []).append(leaving)     # before the asking: its answer finds the wake here
                if first:
                    # Documented: Transport.register_announce_handler, with `aspect_filter` and
                    # `receive_path_responses` above and the five arguments of `received_announce`.
                    RNS.Transport.register_announce_handler(self)
                RNS.Transport.request_path(leaving.to)
                RNS.log(f"{leaving.about} waits for a path to {leaving.relay}"
                        f"{' and for its key' if leaving.bridge is not None and holder is None else ''}: the network was asked",
                        RNS.LOG_VERBOSE)
            return
        self._found(leaving)
        if now >= leaving.not_before:
            self._send(leaving, holder, now)

    def _send(self, leaving, holder, now):
        """Hand Reticulum one try of the wake: a new packet, whose receipt Reticulum keeps."""
        if leaving.bridge is None:
            # Straight to the device: the encrypted wake is the packet. Reticulum itself
            # encrypts a packet to a single destination: to the alias's key, or to the
            # ratchet of the wake address's last announce when that announce had one.
            packet = RNS.Packet(RNS.Destination(leaving.alias, OUT, SINGLE, "rfed", "notify"), leaving.wake)
        else:
            # Through a bridge: one packet [ wake address, id, encrypted wake ]. The bridge's
            # key is known only from its announce. The wake inside is encrypted to the
            # alias's key and to no ratchet, so the device opens it with its alias alone,
            # whatever it has announced. Every try carries the same id.
            id = RNS.Identity.full_hash(leaving.address + leaving.message)[:16]
            packet = RNS.Packet(RNS.Destination(holder, OUT, SINGLE, "rfed", "push"),
                                umsgpack.packb([leaving.address, id, leaving.alias.encrypt(leaving.wake)]))
        receipt = packet.send()
        if not receipt:
            # Reticulum gave no receipt, so there is no time of its own to wait by.
            RNS.log(f"{leaving.about} was not delivered: Reticulum could not send it {leaving.how}", RNS.LOG_WARNING)
            return self._end(leaving)
        leaving.tries += 1
        leaving.receipt = receipt
        leaving.of.sent = True              # from now on an item that comes due for the device makes the wake that waits
        if leaving.tries == 1:
            # UNDOCUMENTED attribute `PacketReceipt.timeout`: RNS has no getter for the time it gives a receipt.
            leaving.T = receipt.timeout
        receipt.set_delivery_callback(lambda receipt: self.events.put(("proved", leaving, receipt)))
        receipt.set_timeout_callback(lambda receipt: self.events.put(("unproved", leaving, receipt)))
        if receipt.get_status() != RNS.PacketReceipt.SENT:
            # Reticulum was done with the receipt before the two calls above, and then calls neither.
            self.events.put(("proved" if receipt.get_status() == RNS.PacketReceipt.DELIVERED else "unproved", leaving, receipt))
        after = "" if leaving.tries == 1 else f", {now - leaving.failed:.3f} s after try {leaving.tries - 1} was reported unproved"
        RNS.log(f"{leaving.about} left, {leaving.how}: try {leaving.tries}{after}", RNS.LOG_VERBOSE)

    def _proved(self, leaving, receipt):
        """Reticulum has the proof of the try that is out, and has checked it: the wake is done."""
        if receipt is leaving.receipt:
            RNS.log(f"{leaving.about} was proved, {leaving.how}: try {leaving.tries}, its proof came after "
                    f"{receipt.get_rtt() * 1000:.0f} ms", RNS.LOG_VERBOSE)
            self._end(leaving)

    def _unproved(self, leaving, receipt):
        """Reticulum reports no proof of the try that is out: its time for one has passed, or it
        ended the receipt early (it keeps 1,024 at most), which counts the same."""
        if receipt is not leaving.receipt:
            return
        now = time.monotonic()
        leaving.receipt, leaving.failed = None, now
        if leaving.tries == 3:
            RNS.log(f"{leaving.about} was not delivered {leaving.how}: none of its 3 tries was proved", RNS.LOG_WARNING)
            return self._end(leaving)
        said = f"{leaving.about} was not proved, {leaving.how}: try {leaving.tries} of 3"
        if leaving.tries == 1:
            RNS.log(f"{said}, for whose proof Reticulum gave {leaving.T:.3f} s. The path to {leaving.relay} is dropped. Try 2 "
                    f"goes when {leaving.T:.0f} s have passed and a path is known: with none known then, the network is asked",
                    RNS.LOG_NOTICE)
            # UNDOCUMENTED method `Reticulum.drop_path`: what `rnpath -d` calls. It drops the path at
            # the Reticulum that carries the node's packets: the node's own, or the shared instance
            # the node is a program on. The node notes the drop itself, until the address is heard
            # of again. The network is asked when the wait is over, and not now (see above).
            RNS.Reticulum.get_instance().drop_path(leaving.to)
            self.dropped[leaving.to] = now
        else:
            RNS.log(f"{said}. Try 3 goes when {2 * leaving.T:.0f} s have passed", RNS.LOG_NOTICE)
        leaving.not_before = now + leaving.tries * leaving.T
        leaving.wait = self._at(leaving.not_before, leaving)

    def _timer(self, leaving, number):
        if number == leaving.wait:          # the wait before its next try is over
            leaving.wait = None
            self._go_on(leaving)
        elif number == leaving.bound:       # Reticulum's own time for a path request is over
            self._go_on(leaving, over=True)

    def received_announce(self, destination_hash, announced_identity, app_data, announce_packet_hash, is_path_response):
        """Reticulum has taken in an announce, and so has a path to that address and its key. While
        a wake waits for a path it calls this on a thread of its own, for every address: only an
        address that a wake waits for is passed on to the wake thread."""
        if destination_hash in self.waiting:
            self.events.put(("heard", destination_hash, time.monotonic()))

    def _heard(self, address, when):
        """An address that wakes wait for was heard of: each of them goes on."""
        if self.dropped.get(address, when) < when:
            del self.dropped[address]
        for leaving in list(self.waiting.get(address, ())):
            self._go_on(leaving)

    def _at(self, when, leaving):
        """Come to `_timer` for this wake at `when`, once. Returns the timer's number."""
        number = next(self.numbers)
        heapq.heappush(self.timers, (when, number, leaving))
        return number

    def _found(self, leaving):
        """The wake waits for a path no longer: it has one, or it is done with."""
        if leaving.bound is not None:
            leaving.bound = None
            waiting = self.waiting[leaving.to]
            waiting.remove(leaving)
            if not waiting:
                del self.waiting[leaving.to]
                self.dropped.pop(leaving.to, None)      # by now Reticulum's own table says what there is
                if not self.waiting:
                    RNS.Transport.deregister_announce_handler(self)     # documented. No wake waits for a path

    def _end(self, leaving):
        """The relay is done with the wake: it was proved, or given up. Nothing of it is kept, and
        nothing sends it later. Once every relay is done, the device's next wake may leave."""
        if not leaving.done:
            leaving.done = True
            self._found(leaving)
            leaving.receipt = leaving.wait = None
            self._relay_done(leaving.of)

    def _relay_done(self, wake):
        """One relay is done with the wake. Once every relay is, the device's next wake may leave."""
        self.unfinished -= 1
        wake.open -= 1
        if wake.open == 0:
            self._done(wake)
