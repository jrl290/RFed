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

The parts of the standard that ride on the link (channels, Distros, LXMF
propagation and wakes) register their requests with `Links.serve`, hand over
what arrives with `Links.hand` and `Links.push`, and answer a pull with
`Links.page`. Whatever is not given live reaches `Links.queued`, the one place
a wake starts from.

Backup (section 7) is here too, since it is a rule about the link's two ends:
the hello says whether a device's registration is active or silent, and
`Links.hand`, `Links.hand_lxmf` and `Links.queued` are where a silent one is
queued nothing, pushed nothing and woken for nothing.

Calls into RNS that its documentation does not describe are marked
UNDOCUMENTED, each with the reason there is no documented way.
"""

import contextlib
import threading
import time
import traceback
from dataclasses import dataclass

import RNS
from RNS.vendor import umsgpack

from .requestlog import RequestLog
from .settings import PAGE_BYTES
from .store import LXMF_MESSAGE, MESSAGE, POST, SYNC

OK = [True]

# Every request a device can make of a node (the first table of section 3.3).
DEVICE_REQUESTS = (
    "/hello", "/forget",
    "/channel/subscribe", "/channel/unsubscribe", "/channel/publish", "/channel/pull",
    "/distro/register", "/distro/unregister", "/distro/announce", "/distro/pull", "/distro/sync",
    "/notify/register", "/notify/unregister",
    "/propagation/upload", "/propagation/get",
    "/backup",
)

# What the log calls each kind of item.
WHAT = {POST: "a post", MESSAGE: "a Distro message", SYNC: "a Distro Sync message", LXMF_MESSAGE: "an LXMF message"}


def refuse(reason):
    """A refusal: [false, reason], the reason as a str (section 3.3)."""
    return [False, reason]


def is_hash(value):
    """An address or a channel hash: a msgpack bin of 16 bytes."""
    return type(value) is bytes and len(value) == 16


def is_count(value):
    """A msgpack uint."""
    return type(value) is int and value >= 0


def identity_of(public_key):
    """The identity a 64-byte public key belongs to; None when the bytes are no key."""
    identity = RNS.Identity(create_keys=False)
    return identity if identity.load_public_key(public_key) else None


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
        self.passing = set()        # the LXMF messages in flight on it as pushes (`Passing`); changes inside `with store`
        self.asked = {}             # node peer sync: what the node asked this caller for on this link, id -> (hash, distro)
        self.peer = None            # node peer sync: the peer whose offer on this link the node last answered with ids


class Passing:
    """An LXMF message on its way to a device as a push (section 8, case 2).

    A post or a Distro message in flight has its queue entry (`Links.hand`).
    An LXMF message has none, since it waits in LXMF's store and not in the
    queue, so what is in flight is noted here, on the link it travels on.
    """

    def __init__(self, device, digest):
        self.entry = (device, LXMF_MESSAGE, device, digest)     # as the store tells a queue entry


@dataclass
class Caller:
    """Who sent a request, as the link tells it. No payload names the caller (section 3.1)."""
    held: Held
    device: bytes       # the caller's Device Address
    identity: object    # the identity Reticulum has proven on the link: an RNS.Identity
    request: bytes      # the request's id, which a pulled page is answered under
    at: float           # when the device sent the request, by its own clock, as Reticulum gives it
    arrived: float      # when the node took the request in, by its own clock
    path: str           # the request's path


class Links:
    def __init__(self, store, settings):
        self.store = store
        self.settings = settings
        # These two change only inside `with self.store`.
        self.links = {}         # link id -> Held: every link open to this node
        self.of_device = {}     # Device Address -> Held: the device's link at this node (section 3.2, step 2)
        self.served = {}        # request path -> what answers it; filled at the node's start, by `serve`
        self.requests = RequestLog()    # what the log says of each device request (not part of the standard)
        self.stopping = False   # set once, by `close_all`
        # Section 8: how many messages LXMF holds for a caller, or None when LXMF
        # cannot say. propagation.py puts LXMF's own count here.
        self.lxmf_holds = lambda identity: 0
        # Section 6.1: whether a device is woken for what `queued` is told of.
        # wakes.py puts its `wake` here. It answers with what the log says.
        self.wake = lambda store, device, kind, hash, digest: "no part of the node wakes"
        # Section 6.1: what a hand-over of many items is taken in inside, so that their wakes come due
        # together. wakes.py puts its `together` here.
        self.together = contextlib.nullcontext
        # Section 9.2: whether a Resource that comes with no request is accepted on a link,
        # and what is done with one that Reticulum has concluded. peers.py puts its own two
        # here. A device sends no such Resource.
        self.accepts = lambda held, advertisement: False
        self.arrived = lambda held, resource: None
        self.serve("/hello", self._hello, before_hello=True)
        self.serve("/forget", self._forget, before_hello=True)

    def open(self, destination):
        """Take links on the node's address, and answer the requests that come on them.

        Call it when every part of the node has registered its requests and
        is ready to act on them: from here on devices are answered, and no
        device request is left without an answer.
        """
        unserved = [path for path in DEVICE_REQUESTS if path not in self.served]
        if unserved:
            raise RuntimeError(f"no part of the node serves {', '.join(unserved)}")
        destination.set_link_established_callback(self._opened)
        for path, respond in self.served.items():
            destination.register_request_handler(path, respond, allow=RNS.Destination.ALLOW_ALL)

    # ---- 3.1 Opening it ------------------------------------------------------

    def _opened(self, link):
        # Reticulum calls this before it looks at the link's next packet, so a
        # link is known here before its first request is handled.
        held = Held(link)
        link.set_link_closed_callback(self._closed)
        # A Resource that comes with no request (section 9.2): Reticulum asks the node whether
        # to accept each, tells the sender at once of one the node does not accept, and hands
        # over the ones it accepted when it has concluded them.
        link.set_resource_strategy(RNS.Link.ACCEPT_APP)
        link.set_resource_callback(lambda advertisement: self.accepts(held, advertisement))
        link.set_resource_concluded_callback(lambda resource: self.arrived(held, resource))
        with self.store:
            self.links[link_id(link)] = held

    def _closed(self, link):
        """Reticulum reports the link closed: the device no longer holds it (section 3.4)."""
        with self.store as store:
            held = self.links.pop(link_id(link), None)
            if held is None:
                return
            # A node that is stopping wakes no one for what its own stop leaves unconfirmed.
            self._gone(store, held, no_wake="the node is stopping" if self.stopping else None)
            if self.of_device.get(held.device) is held:
                del self.of_device[held.device]
                store.unregister_if_idle(held.device)       # section 7.1

    def _gone(self, store, held, no_wake=None):
        """A link stops being a device's link: what was in flight on it was not delivered."""
        held.hello = False
        entries = store.link_gone(held.id) + [passing.entry for passing in held.passing]
        held.passing.clear()
        for entry in entries:
            self.queued(store, *entry, no_wake=no_wake)
            RNS.log(f"A push to {RNS.prettyhexrep(entry[0])} was not confirmed (its link is gone); {self._waits(entry)}", RNS.LOG_VERBOSE)

    @staticmethod
    def _waits(entry):
        return "the message waits in LXMF's store" if entry[1] == LXMF_MESSAGE else "the item is queued"

    def holds_link(self, device):
        return device in self.of_device

    def close_all(self):
        """The node is stopping: tell every caller now, so that none waits for a link that is gone."""
        with self.store:
            self.stopping = True
            links = [held.link for held in self.links.values()]
        for link in links:
            link.teardown()

    # ---- 3.3 Requests --------------------------------------------------------

    def serve(self, path, handler, before_hello=False):
        """Answer the device request `path` with handler(caller, data), once the link is open (`open`).

        The handler returns the answer, or None when it has sent the answer
        itself (a page, section 3.5). Before it is called the caller is
        established (section 3.1):

            2. a request on a link whose caller is not known: no_identity, at once
            5. anything but /hello and /forget before the hello is answered true: no_hello
        """
        def answer(held, data, request_id, remote_identity, requested_at, arrived):
            if remote_identity is None:
                return refuse("no_identity")
            if held.device is None:
                # The caller's own LXMF address. Reticulum has checked the identify's
                # signature over this link's id; nothing else says who the caller is.
                held.device = RNS.Destination.hash(remote_identity, "lxmf", "delivery")
            if not (held.hello or before_hello):
                return refuse("no_hello")
            return handler(Caller(held, held.device, remote_identity, request_id, requested_at, arrived, path), data)

        def respond(path, data, request_id, link_id, remote_identity, requested_at):
            arrived = time.time()
            held = self.links.get(link_id)
            if held is None:
                self.requests.unanswered(path, link_id, requested_at, arrived, "its link had closed when it arrived")
                return None
            try:
                answered = answer(held, data, request_id, remote_identity, requested_at, arrived)
            except Exception:
                # Never silent: the caller is told, and the log says why.
                RNS.log(f"{path} failed:\n{traceback.format_exc()}", RNS.LOG_ERROR)
                answered = refuse("failed")
            self.requests.answered(path, held, link_id, requested_at, arrived, answered)
            return answered

        self.served[path] = respond

    # ---- 3.2 The hello -------------------------------------------------------

    def _hello(self, caller, data):
        if not (type(data) is list and len(data) == 2 and type(data[0]) is bool
                and (data[1] is None or is_count(data[1]))):
            return refuse("invalid")
        active, since = data
        # Position 5 of the answer is LXMF's to say. It is asked before the
        # node's lock is taken, and a hello that cannot be answered truly is
        # refused before it has changed anything.
        held_by_lxmf = self.lxmf_holds(caller.identity)
        if held_by_lxmf is None:
            RNS.log(f"A hello of {RNS.prettyhexrep(caller.device)} was refused: LXMF could not say what it holds for the device", RNS.LOG_ERROR)
            return refuse("failed")
        now = time.time()
        with self.store as store:
            store.expire(now, self.holds_link)
            if store.is_distro(caller.device):
                return refuse("is_distro")
            if not active and not self.settings.backup:
                return refuse("no_backup")      # section 7.1: this node takes no backup registrations
            # 1 and 3: the registration is active or silent as this hello says, and everything the
            #    device has registered here is renewed. `was` is what the registration was before.
            was = store.hello(caller.device, now, active)
            # 2: this link is the device's link from now on, and an earlier one is closed.
            earlier = self.of_device.get(caller.device)
            self.of_device[caller.device] = caller.held
            caller.held.hello = True
            if earlier is caller.held:
                earlier = None
            if earlier is not None:
                # What was in flight on the earlier link counts as not delivered, and the
                # device is not woken for it: this answer counts what waits.
                self._gone(store, earlier, no_wake="its new hello counts what waits")
            # 4: a hello that makes a silent registration active queues what arrived here for the
            #    device in the last `since` seconds (section 7.2). At any other hello `since` is
            #    ignored: at a device's first hello here, and at one that changes nothing.
            if active and was is False and since is not None:
                found = store.queue_since(caller.device, since, now)
                RNS.log(f"The registration of {RNS.prettyhexrep(caller.device)} was made active: {found} item(s) that arrived "
                        f"in the last {since} s were queued for it", RNS.LOG_VERBOSE)
            # A hello that makes an active registration silent needs nothing done here: what is
            # queued stays until it is pulled or expires, and `hand`, `hand_lxmf` and `queued`
            # queue and wake nothing more.
            # 5: the answer. No delivery starts: the device pulls what list 4 names.
            answer = [True,
                      store.channels_of(caller.device),    # 1  its channels here, each with its wake flag
                      store.distros_of(caller.device),     # 2  its Distro Addresses here, each with "the node holds this Distro's announce"
                      store.relays_of(caller.device),      # 3  its relays: wake address, and the bridge it goes through
                      store.waiting(caller.device),        # 4  waiting: a channel hash or Distro Address, and how many items are queued
                      held_by_lxmf,                        # 5  LXMF messages held for its Device Address
                      # 6  a VIP's own stamp cost of a post, 0 when it is asked none; nil for a
                      #    device of the default tier: the announced cost applies (section 10)
                      self.settings.vip.stamp_cost if self.settings.is_vip(caller.device) else None]
        if earlier is not None:
            earlier.link.teardown()
        return answer

    # ---- 3.4 Live delivery and its proof --------------------------------------

    def hand(self, store, device, kind, hash, item, digest, now):
        """A post or a Distro message has arrived for a device registered here.

        Call it inside the transaction that stored the item. A device that
        holds its link gets a push: the return value is that push, to be sent
        with `push` once the transaction is done. For any other device the
        item is queued under `hash`, and the return value is None. `digest` is
        the hash a wake names the item by (section 6.3), taken while the item
        was in hand: no wake reads an item again.

        A device whose registration is silent gets nothing (section 7.2): the
        item is in the store, as for any device, and that is all. Everything
        that arrives for a device comes through here, whichever way it came
        in: a post made here, a message caught here, a Distro Sync message,
        and what node peer sync brings (section 9, stage 5).
        """
        if self._silent(store, device, kind, hash):
            return None
        held = self.of_device.get(device)
        if held is None:
            store.enqueue(device, kind, hash, item, digest, now)
            self.queued(store, device, kind, hash, digest)
            return None
        # The entry is written before the push leaves and names the link it
        # goes out on. So an item in flight is never only in memory: if the
        # node stops now, it is found queued at the next start.
        return held, store.enqueue(device, kind, hash, item, digest, now, live=held.id)

    def hand_lxmf(self, store, device, digest):
        """LXMF has stored a message for the Device Address of a device registered here (section 8).

        The message is never queued: it stays in LXMF's store, where the
        device fetches it. A device that holds its link gets a push besides
        (case 2): the return value is that push, to be sent with `push`. For
        any other device the return value is None, and the device is woken
        (case 3). `digest` is LXMF's transient id of the message.

        A device whose registration is silent gets neither (section 7.2):
        LXMF holds the message for its `/propagation/get`, and the hello's
        answer counts it.
        """
        if self._silent(store, device, LXMF_MESSAGE, device):
            return None
        held = self.of_device.get(device)
        if held is None:
            self.queued(store, device, LXMF_MESSAGE, device, digest)
            return None
        passing = Passing(device, digest)
        held.passing.add(passing)
        return held, passing

    def _silent(self, store, device, kind, hash):
        """Whether the device's registration is silent, so that it is queued nothing, pushed nothing
        and woken for nothing (section 7.1). The log says so for each item."""
        if not store.is_silent(device):
            return False
        RNS.log(f"Nothing for {RNS.prettyhexrep(device)}, whose registration is silent: {WHAT[kind]} under "
                f"{RNS.prettyhexrep(hash)} is kept, and not queued or sent", RNS.LOG_VERBOSE)
        return True

    def queued(self, store, device, kind, hash, digest, no_wake=None):
        """Something for a device was not given live: the device holds no link here, or did not confirm the push.

        Every "wake it" of the standard comes here and nowhere else, with what
        the table of section 6.1 decides by (wakes.py):

            POST          a post, queued under the channel `hash`
            MESSAGE       a message for the Distro `hash`, queued
            SYNC          a Distro Sync message of the Distro `hash`, queued
            LXMF_MESSAGE  an LXMF message for the Device Address (`hash` is that address again).
                          It is not queued: LXMF's store holds it

        `digest` is the hash a wake names the item by. `no_wake` says why the
        table is not asked, in the cases where it is not: the device's new
        hello has replaced the link, and its answer counts what waits (section
        3.2); and the node is stopping, so that the device sees its link close.
        Nor is it asked for a device whose registration is silent (section
        7.2). That is a push which was on its way when the device's hello made
        the registration silent: what was in flight stays queued, as what is
        queued stays, and the device is not woken for it.
        It is called inside the store's transaction; a wake leaves once the
        transaction is done.
        """
        if no_wake is None and store.is_silent(device):
            no_wake = "its registration is silent"
        outcome = self.wake(store, device, kind, hash, digest) if no_wake is None else f"no wake, {no_wake}"
        RNS.log(f"Not given live to {RNS.prettyhexrep(device)}: {WHAT[kind]} under {RNS.prettyhexrep(hash)}; {outcome}",
                RNS.LOG_VERBOSE)

    def push(self, pushes, path, data):
        """Send the pushes that `hand` and `hand_lxmf` returned, each as the request `path` on the device's link."""
        if pushes:
            threading.Thread(target=self._push, args=(pushes, path, data), daemon=True).start()

    def _push(self, pushes, path, data):
        # `ticket` is what the push is known by until it is settled: the number
        # of its queue entry, or its `Passing`.
        for held, ticket in pushes:
            watch = Moving(self, held, "a push")
            unconfirmed = lambda why, held=held, ticket=ticket: self._unconfirmed(held, ticket, why)
            try:
                # No timeout is given: Reticulum's own request timeout decides (section 3.4).
                receipt = held.link.request(
                    path, data,
                    response_callback=lambda receipt, held=held, ticket=ticket, watch=watch: self._answered(held, ticket, receipt, watch),
                    failed_callback=lambda receipt, unconfirmed=unconfirmed: unconfirmed("the request failed"))
            except Exception:
                RNS.log(f"A push could not be sent:\n{traceback.format_exc()}", RNS.LOG_ERROR)
                receipt = False
            if receipt is False:
                unconfirmed("the request could not leave")
            elif receipt.packet_receipt is not None:
                # UNDOCUMENTED attribute `RequestReceipt.packet_receipt`. RNS 1.5 never
                # calls `failed_callback` for a request that left in one packet and is
                # not answered (RequestReceipt.request_timed_out acts only on a request
                # sent as a Resource; tests/stock.py shows it). The packet's own receipt
                # does time out, at the timeout RNS gave the request, and its timeout
                # callback is documented. That is the one event that says "no answer
                # within Reticulum's own request timeout". RNS 1.6 reports that failure
                # itself, from this same callback, which the one set here replaces: the
                # push is settled once on either. With RNS 1.6 as the least version this
                # branch can go.
                receipt.packet_receipt.set_timeout_callback(
                    lambda packet_receipt, unconfirmed=unconfirmed: unconfirmed("no answer within Reticulum's request timeout"))
            else:
                # The push was too large for a packet and travels as a Resource.
                # UNDOCUMENTED attribute `RequestReceipt.resource` and method
                # `Resource.progress_callback`: RNS documents no way to follow a
                # request on its way out, and the 5-second rule needs one.
                receipt.resource.progress_callback(lambda resource, watch=watch: watch.moved())

    def _answered(self, held, ticket, receipt, watch):
        """The device's [true] is the proof of delivery. Anything else means the item was not delivered."""
        watch.moved()
        answer = receipt.get_response()
        if type(answer) is list and len(answer) == 1 and answer[0] is True:
            with self.store as store:
                if type(ticket) is Passing:
                    held.passing.discard(ticket)
                else:
                    store.delivered(ticket)
        else:
            self._unconfirmed(held, ticket, f"the device answered {answer!r}")

    def _unconfirmed(self, held, ticket, why):
        """The node goes on as if the device held no link. The push is never sent a second time."""
        with self.store as store:
            if type(ticket) is Passing:
                entry = ticket.entry if ticket in held.passing else None
                held.passing.discard(ticket)
            else:
                entry = store.unconfirmed(ticket)
            if entry is not None:
                self.queued(store, *entry)
        if entry is not None:
            RNS.log(f"A push to {RNS.prettyhexrep(entry[0])} was not confirmed ({why}); {self._waits(entry)}", RNS.LOG_VERBOSE)

    # ---- 3.5 Pulling what is queued -------------------------------------------

    def page(self, caller, channel):
        """Answer a pull: the oldest of the caller's queued posts of `channel`, or with `channel`
        None the oldest of its queued Distro messages (section 5.4).

        A page that holds anything is sent as a Reticulum Resource whatever
        its size, and its items leave the queue when the Resource is proven.
        If it is not proven they stay queued, at the front. An empty page is
        an ordinary answer.
        """
        held = caller.held
        with self.store as store:
            store.expire(time.time(), self.holds_link)
            entries, items, more = store.take_page(caller.device, channel, held.id,
                                                   self.settings.tier(caller.device).deferred_pull_batch_limit, PAGE_BYTES)
        answer = [True, items, more]
        if not items:
            return answer

        def concluded(resource):
            watch.moved()
            complete = resource.status == RNS.Resource.COMPLETE
            with self.store as store:
                store.settle_page(entries, held.id, complete)
            self.requests.page_ended(caller, len(packed), complete)

        watch = Moving(self, held, "a pulled page")
        packed = umsgpack.packb([caller.request, answer])
        try:
            # UNDOCUMENTED arguments `request_id` and `is_response`: they make the
            # Resource the answer to the request, as RNS itself does for an answer
            # too large for a packet. RNS sends a smaller answer as a plain packet
            # and reports no proof of it, so the node builds the Resource itself.
            RNS.Resource(packed, held.link, auto_compress=False,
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

    # ---- The 5-second rule: on a fast link nothing stands still for 5 s ---------

    def fast(self, held):
        """Whether the link is a high-speed one: its round trip, as Reticulum measured it when the
        link came up, is 1 second or less. A slower link is taken for LoRa, where airtime alone can
        pass 5 seconds, so the 5-second rule does not hold there."""
        # UNDOCUMENTED attribute `Link.rtt`: RNS has no getter for a link's round trip.
        return held.link.rtt is not None and held.link.rtt <= 1.0


class Moving:
    """Something on its way to a device: a push, or a pulled page.

    On a high-speed link it may not stand still for more than 5 seconds: one
    that does and then succeeds is a late success, and hides a slow or
    out-of-order step before it. A push in one packet moves once, when it is
    answered; a Resource moves with each part, and may take minutes in all, so
    only its silences count, never its whole time. A silence is logged as a
    fault to be found. It never fails the transfer and nothing is sent again:
    Reticulum's own conclusion decides what happens to the item.
    """

    def __init__(self, links, held, what):
        self.links, self.held, self.what = links, held, what
        self.last = time.time()

    def moved(self):
        now = time.time()
        silence, self.last = now - self.last, now
        # NEVER REMOVE EVER: without this check a fast link that stalls and then succeeds leaves
        # no trace, and the slow or out-of-order step behind the stall is never looked for.
        if silence > 5.0 and self.links.fast(self.held):
            RNS.log(f"Late on a fast link: {self.what} on {self.held.link} stood still for {silence:.1f} s, "
                    f"past the 5 s allowed. A late success hides a slow or out-of-order step upstream; "
                    f"find it.", RNS.LOG_ERROR)
