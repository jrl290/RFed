"""The link (RFed.md section 3).

Everything a device asks of a node, and everything a node sends a device that
is connected, travels on one Reticulum link from the device to the node's
`rfed.link`. This module holds that link's rules:

    3.1  who the caller is, and the two refusals every request can meet first
    3.2  the hello
    3.3  how a request is served and answered
    3.4  live delivery, and what proves it
    3.5  a pulled page, and what proves it
    3.6  forget me

The parts of the standard that ride on the link (channels now; Distros, wakes
and LXMF propagation later) register their requests with `Links.serve`, hand
over what arrives with `Links.hand` and `Links.push`, and answer a pull with
`Links.page`.

Calls into RNS that its documentation does not describe are marked
UNDOCUMENTED, each with the reason there is no documented way.
"""

import threading
import time
import traceback
from dataclasses import dataclass

import RNS
from RNS.vendor import umsgpack

from .settings import PAGE_BYTES

OK = [True]

# Every request a device can make of a node (the first table of section 3.3).
DEVICE_REQUESTS = (
    "/hello", "/forget",
    "/channel/subscribe", "/channel/unsubscribe", "/channel/publish", "/channel/pull",
    "/distro/register", "/distro/unregister", "/distro/announce", "/distro/pull", "/distro/sync",
    "/notify/register", "/notify/unregister",
    "/propagation/upload", "/propagation/get",
)


def refuse(reason):
    """A refusal: [false, reason], the reason as a str (section 3.3)."""
    return [False, reason]


def is_hash(value):
    """An address or a channel hash: a msgpack bin of 16 bytes."""
    return type(value) is bytes and len(value) == 16


def is_count(value):
    """A msgpack uint."""
    return type(value) is int and value >= 0


def link_id(link):
    """The id Reticulum names a link by when it hands a request to its handler."""
    return link.link_id             # UNDOCUMENTED attribute `Link.link_id`: RNS has no getter for it


class Held:
    """One link that a caller holds open to this node."""

    def __init__(self, link):
        self.link = link
        self.id = link_id(link)
        self.device = None          # the caller's Device Address, once Reticulum has proven who the caller is
        self.hello = False          # whether a hello has been answered true on this link


@dataclass
class Caller:
    """Who sent a request, as the link tells it. No payload names the caller (section 3.1)."""
    held: Held
    device: bytes
    request: bytes      # the request's id, which a pulled page is answered under


class Links:
    def __init__(self, destination, store, settings):
        self.destination = destination
        self.store = store
        self.settings = settings
        # These two change only inside `with self.store`.
        self.links = {}         # link id -> Held: every link open to this node
        self.of_device = {}     # Device Address -> Held: the device's link at this node (section 3.2, step 2)
        self.served = set()     # the request paths that have a handler; filled at the node's start
        destination.set_link_established_callback(self._opened)
        self.serve("/hello", self._hello, before_hello=True)
        self.serve("/forget", self._forget, before_hello=True)

    # ---- 3.1 Opening it ------------------------------------------------------

    def _opened(self, link):
        # Reticulum calls this before it looks at the link's next packet, so a
        # link is known here before its first request is handled.
        link.set_link_closed_callback(self._closed)
        with self.store:
            self.links[link_id(link)] = Held(link)

    def _closed(self, link):
        """Reticulum reports the link closed: the device no longer holds it (section 3.4)."""
        with self.store as store:
            held = self.links.pop(link_id(link), None)
            if held is None:
                return
            self._gone(store, held)
            if self.of_device.get(held.device) is held:
                del self.of_device[held.device]
                store.unregister_if_idle(held.device)       # section 7.1

    def _gone(self, store, held):
        """A link stops being a device's link: what was in flight on it was not delivered."""
        held.hello = False
        for entry in store.link_gone(held.id):
            self.queued(store, *entry)
            RNS.log(f"A push to {RNS.prettyhexrep(entry[0])} was not confirmed (its link is gone); the item is queued", RNS.LOG_VERBOSE)

    def holds_link(self, device):
        return device in self.of_device

    def close_all(self):
        """The node is stopping: tell every caller now, so that none waits for a link that is gone."""
        with self.store:
            links = [held.link for held in self.links.values()]
        for link in links:
            link.teardown()

    # ---- 3.3 Requests --------------------------------------------------------

    def serve(self, path, handler, before_hello=False):
        """Answer the device request `path` with handler(caller, data).

        The handler returns the answer, or None when it has sent the answer
        itself (a page, section 3.5). Before it is called the caller is
        established (section 3.1):

            2. a request on a link whose caller is not known: no_identity, at once
            5. anything but /hello and /forget before the hello is answered true: no_hello
        """
        def respond(path, data, request_id, link_id, remote_identity, requested_at):
            try:
                held = self.links.get(link_id)
                if held is None:
                    return None                 # the link closed while the request was on its way in
                if remote_identity is None:
                    return refuse("no_identity")
                if held.device is None:
                    # The caller's own LXMF address. Reticulum has checked the identify's
                    # signature over this link's id; nothing else says who the caller is.
                    held.device = RNS.Destination.hash(remote_identity, "lxmf", "delivery")
                if not (held.hello or before_hello):
                    return refuse("no_hello")
                return handler(Caller(held, held.device, request_id), data)
            except Exception:
                # Never silent: the caller is told, and the log says why.
                RNS.log(f"{path} failed:\n{traceback.format_exc()}", RNS.LOG_ERROR)
                return refuse("failed")

        self.served.add(path)
        self.destination.register_request_handler(path, respond, allow=RNS.Destination.ALLOW_ALL)

    def refuse_the_rest(self):
        """Call it when every part of the node has registered its requests.

        A request of the standard that no part of this build serves yet
        (sections 5, 6 and 8: stages 2 and 3) is still a device request: it
        meets the two refusals of section 3.1 like any other, and is then
        refused with `failed`. It is never left without an answer.
        """
        for path in DEVICE_REQUESTS:
            if path not in self.served:
                self.serve(path, lambda caller, data: refuse("failed"))

    # ---- 3.2 The hello -------------------------------------------------------

    def _hello(self, caller, data):
        if not (type(data) is list and len(data) == 2 and type(data[0]) is bool
                and (data[1] is None or is_count(data[1]))):
            return refuse("invalid")
        active, since = data
        now = time.time()
        with self.store as store:
            store.expire(now, self.holds_link)
            if store.is_distro(caller.device):
                return refuse("is_distro")
            if not active:
                # Section 7.1 (stage 4): a silent hello makes the backup
                # registration. Until backup is built this node is one that
                # takes none: it announces `backup` false (section 2) and
                # refuses as such a node does.
                return refuse("no_backup")
            # 1 and 3: the registration is active, and everything the device has registered here is renewed.
            store.hello(caller.device, now)
            # 2: this link is the device's link from now on, and an earlier one is closed.
            earlier = self.of_device.get(caller.device)
            self.of_device[caller.device] = caller.held
            caller.held.hello = True
            if earlier is caller.held:
                earlier = None
            if earlier is not None:
                self._gone(store, earlier)
            # 4: section 7.2 (stage 4): a hello that makes a silent registration active queues
            #    what arrived in the last `since` seconds. At any other hello `since` is ignored.
            # 5: the answer. No delivery starts: the device pulls what list 4 names.
            answer = [True,
                      store.channels_of(caller.device),    # 1  its channels here, each with its wake flag
                      [],                                  # 2  section 5 (stage 2): its Distro Addresses here
                      [],                                  # 3  section 6.2 (stage 3): its relays
                      store.waiting(caller.device),        # 4  waiting: a channel hash, and how many items are queued
                      0,                                   # 5  section 8 (stage 2): LXMF messages held for its Device Address
                      None]                                # 6  section 10 (stage 4): a VIP's own stamp cost of a post
        if earlier is not None:
            earlier.link.teardown()
        return answer

    # ---- 3.4 Live delivery and its proof --------------------------------------

    def hand(self, store, device, hash, item, now):
        """Something has arrived for a device registered here.

        Call it inside the transaction that stored the item. A device that
        holds its link gets a push: the return value is that push, to be sent
        with `push` once the transaction is done. For any other device the
        item is queued under `hash`, and the return value is None.
        """
        # Section 7.2 (stage 4): for a device whose registration is silent, nothing is queued or sent.
        held = self.of_device.get(device)
        if held is None:
            store.enqueue(device, hash, item, now)
            self.queued(store, device, hash, item)
            return None
        # The entry is written before the push leaves and names the link it
        # goes out on. So an item in flight is never only in memory: if the
        # node stops now, it is found queued at the next start.
        return held, store.enqueue(device, hash, item, now, live=held.id)

    def queued(self, store, device, hash, item):
        """An item has joined a device's queue: the device holds no link here, or did not confirm the push."""
        # Section 6.1 (stage 3): this is the one place where the node wakes
        # the device, by the rule of what was queued. For a post: only if the
        # subscription (device, hash) has the wake flag. It is called inside
        # the store's transaction, so the wake is noted here and leaves once
        # the transaction is done, as a push does.

    def push(self, pushes, path, data):
        """Send the pushes that `hand` returned, each as the request `path` on the device's link."""
        if pushes:
            threading.Thread(target=self._push, args=(pushes, path, data), daemon=True).start()

    def _push(self, pushes, path, data):
        for held, seq in pushes:
            watch = Moving(self, held, "a push")
            try:
                # No timeout is given: Reticulum's own request timeout decides (section 3.4).
                receipt = held.link.request(
                    path, data,
                    response_callback=lambda receipt, seq=seq, watch=watch: self._answered(seq, receipt, watch),
                    failed_callback=lambda receipt, seq=seq: self._unconfirmed(seq, "the request failed"))
            except Exception:
                RNS.log(f"A push could not be sent:\n{traceback.format_exc()}", RNS.LOG_ERROR)
                receipt = False
            if receipt is False:
                self._unconfirmed(seq, "the request could not leave")
            elif receipt.packet_receipt is not None:
                # UNDOCUMENTED attribute `RequestReceipt.packet_receipt`. RNS 1.5.2 never
                # calls `failed_callback` for a request that left in one packet and is
                # not answered (RequestReceipt.request_timed_out acts only on a request
                # sent as a Resource; tests/stock.py shows it). The packet's own receipt
                # does time out, at the timeout RNS gave the request, and its timeout
                # callback is documented. That is the one event that says "no answer
                # within Reticulum's own request timeout".
                receipt.packet_receipt.set_timeout_callback(
                    lambda packet_receipt, seq=seq: self._unconfirmed(seq, "no answer within Reticulum's request timeout"))
            else:
                # The push was too large for a packet and travels as a Resource.
                # UNDOCUMENTED attribute `RequestReceipt.resource` and method
                # `Resource.progress_callback`: RNS documents no way to follow a
                # request on its way out, and the 5-second rule needs one.
                receipt.resource.progress_callback(lambda resource, watch=watch: watch.moved())

    def _answered(self, seq, receipt, watch):
        """The device's [true] is the proof of delivery. Anything else means the item was not delivered."""
        watch.moved()
        answer = receipt.get_response()
        if type(answer) is list and len(answer) == 1 and answer[0] is True:
            with self.store as store:
                store.delivered(seq)
        else:
            self._unconfirmed(seq, f"the device answered {answer!r}")

    def _unconfirmed(self, seq, why):
        """The node goes on as if the device held no link. The push is never sent a second time."""
        with self.store as store:
            entry = store.unconfirmed(seq)
            if entry is not None:
                self.queued(store, *entry)
        if entry is not None:
            RNS.log(f"A push to {RNS.prettyhexrep(entry[0])} was not confirmed ({why}); the item is queued", RNS.LOG_VERBOSE)

    # ---- 3.5 Pulling what is queued -------------------------------------------

    def page(self, caller, hash):
        """Answer a pull: the oldest of what is queued for the caller under `hash`.

        A page that holds anything is sent as a Reticulum Resource whatever
        its size, and its items leave the queue when the Resource is proven.
        If it is not proven they stay queued, at the front. An empty page is
        an ordinary answer.
        """
        held = caller.held
        with self.store as store:
            store.expire(time.time(), self.holds_link)
            entries, items, more = store.take_page(caller.device, hash, held.id,
                                                   self.settings.tier(caller.device).deferred_pull_batch_limit, PAGE_BYTES)
        answer = [True, items, more]
        if not items:
            return answer

        def concluded(resource):
            watch.moved()
            with self.store as store:
                store.settle_page(entries, held.id, resource.status == RNS.Resource.COMPLETE)

        watch = Moving(self, held, "a pulled page")
        try:
            # UNDOCUMENTED arguments `request_id` and `is_response`: they make the
            # Resource the answer to the request, as RNS itself does for an answer
            # too large for a packet. RNS sends a smaller answer as a plain packet
            # and reports no proof of it, so the node builds the Resource itself.
            RNS.Resource(umsgpack.packb([caller.request, answer]), held.link, auto_compress=False,
                         callback=concluded, progress_callback=lambda resource: watch.moved(),
                         request_id=caller.request, is_response=True)
        except Exception:
            with self.store as store:
                store.settle_page(entries, held.id, False)
            raise
        return None     # the Resource is the answer: RNS sends nothing more

    # ---- 3.6 Forget me --------------------------------------------------------

    def _forget(self, caller, data):
        if data is not None:
            return refuse("invalid")
        with self.store as store:
            store.expire(time.time(), self.holds_link)
            store.forget(caller.device)
            # With nothing registered, a registration lasts no longer than the device's link.
            if not self.holds_link(caller.device):
                store.unregister_if_idle(caller.device)
        return OK

    # ---- DESIGN_PRINCIPLES.md section 1: the 5-second rule ---------------------

    def fast(self, held):
        """Whether the link is a high-speed one: its round trip, as Reticulum measured it when the
        link came up, is 1 second or less ("LoRa connections")."""
        # UNDOCUMENTED attribute `Link.rtt`: RNS has no getter for a link's round trip.
        return held.link.rtt is not None and held.link.rtt <= 1.0


class Moving:
    """Something on its way to a device: a push, or a pulled page.

    On a high-speed link it may not stand still for more than 5 seconds
    (DESIGN_PRINCIPLES.md section 1). A push in one packet moves once, when it
    is answered; a Resource moves with each part, and may take minutes in all
    ("Bulk transfers"). A silence is logged as a fault to be found. It never
    fails the transfer and nothing is sent again: Reticulum's own conclusion
    decides what happens to the item.
    """

    def __init__(self, links, held, what):
        self.links, self.held, self.what = links, held, what
        self.last = time.time()

    def moved(self):
        now = time.time()
        silence, self.last = now - self.last, now
        if silence > 5.0 and self.links.fast(self.held):  # NEVER REMOVE EVER — see DESIGN_PRINCIPLES.md §1
            RNS.log(f"DESIGN_PRINCIPLES 1: {self.what} on {self.held.link} stood still for {silence:.1f} s. "
                    f"A late success hides a fault upstream; find it.", RNS.LOG_ERROR)
