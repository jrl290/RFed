"""Channels (RFed.md section 4).

A node knows a channel as a 16-byte hash and nothing more. It stores posts
under that hash and hands them to the devices subscribed to it.

    4.1  /channel/subscribe, /channel/unsubscribe
    4.2  /channel/publish: the stamp, the post's id, what is stored
    4.3  Channel Fanout
    4.4  /channel/pull

A post is hashed once, when it arrives (`post_hash`). Its stamp is weighed
against that hash, its id is the hash's first 16 bytes, and a wake names the
post by the whole of it (section 6.3). `post_id` is the one place where a
post's id is made, and `stamp_value` the one place where its stamp is
weighed. Node peer sync (section 9.3, peers.py) makes the same id and weighs
the same stamp again with them, at the default tier's cost. What the node
stores for a post is the `items` table of store.py: the post, its stamp, and
what the stamp is worth, which is what the node tells its peers (section 9.2).
The node remembers a post's id for 180 days after the post arrived (section
10), and takes no post in again while it does.

A device's tier (section 10) decides the cost and the flexibility its post is
weighed at, and whether it may subscribe. The post of a VIP is stored with the
stamp it came with and fanned out as any post: nothing kept with it says whose
it was.
"""

import time

import RNS
from LXMF import LXStamper

from .link import OK, is_hash, refuse
from .settings import POST_BYTES
from .store import POST, Full

STAMP_BYTES = 32        # an LXMF stamp
STAMP_ROUNDS = 16       # expand_rounds of a post's workblock


def post_hash(channel, post):
    """SHA-256(channel | post): what a post's stamp, its id and its wake are all made from."""
    return RNS.Identity.full_hash(channel + post)


def post_id(hash):
    """A post's id: the first 16 bytes of SHA-256(channel | post), so it is the same at every node."""
    return hash[:16]


def stamp_value(hash, stamp):
    """What a post's stamp is worth, weighed with LXMF's own stamper; 0 when there is none.

        material  = channel (16 bytes) followed by post
        workblock = LXStamper.stamp_workblock(SHA-256(material), expand_rounds = 16)
        value     = LXStamper.stamp_value(workblock, stamp)
    """
    if stamp is None:
        return 0
    # UNDOCUMENTED, in that LXMF describes no stamper calls at all. The standard names these two.
    workblock = LXStamper.stamp_workblock(hash, expand_rounds=STAMP_ROUNDS)
    return LXStamper.stamp_value(workblock, stamp)


def least_worth(tier):
    """The least a post's stamp may be worth in `tier`:  valid when  value >= cost - flexibility.

    A missing stamp is worth 0, so it passes only where the tier asks no more.
    """
    return tier.stamp_cost - tier.stamp_flexibility


class Channels:
    def __init__(self, links, store, settings):
        self.links = links
        self.store = store
        self.settings = settings
        links.serve("/channel/subscribe", self._subscribe)
        links.serve("/channel/unsubscribe", self._unsubscribe)
        links.serve("/channel/publish", self._publish)
        links.serve("/channel/pull", self._pull)

    # ---- 4.1 Subscribing -----------------------------------------------------

    def _subscribe(self, caller, data):
        """[channel, wake]: make the caller a subscriber of the channel here, or change its wake flag."""
        if not (type(data) is list and len(data) == 2 and is_hash(data[0]) and type(data[1]) is bool):
            return refuse("invalid")
        channel, wake = data
        if not self.settings.tier(caller.device).allow_subscription:
            return refuse("not_allowed")
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            if store.is_distro(channel):
                return refuse("is_distro")
            store.subscribe(caller.device, channel, wake)
        return OK

    def _unsubscribe(self, caller, data):
        """channel: end the subscription. [true] also when there was nothing to end."""
        if not is_hash(data):
            return refuse("invalid")
        with self.store as store:
            store.expire(time.time(), self.links.holds_link)
            store.unsubscribe(caller.device, data)
        return OK

    # ---- 4.2 Posting ---------------------------------------------------------

    def _publish(self, caller, data):
        """[channel, post, stamp]: store the post with its stamp, answer [true], and fan it out.
        The caller need not be subscribed."""
        if not (type(data) is list and len(data) == 3 and is_hash(data[0]) and type(data[1]) is bytes
                and (data[2] is None or (type(data[2]) is bytes and len(data[2]) == STAMP_BYTES))):
            return refuse("invalid")
        channel, post, stamp = data
        if len(post) > POST_BYTES:
            return refuse("too_large")
        hash = post_hash(channel, post)
        worth = stamp_value(hash, stamp)
        if worth < least_worth(self.settings.tier(caller.device)):
            return refuse("stamp_invalid")
        item, now = post_id(hash), time.time()
        with self.store as store:
            store.expire(now, self.links.holds_link)
            if store.is_distro(channel):
                return refuse("is_distro")
            if store.remembers(item):
                # A post whose id the node remembers is answered [true] and is not stored or fanned
                # out again. Of a post it still holds, the node keeps the stamp it stored first.
                return OK
            try:
                store.put(item, POST, channel, post, stamp, worth, hash, now)
            except Full as full:
                RNS.log(f"A post was refused: {full}", RNS.LOG_WARNING)
                return refuse("failed")
            pushes = self.fanout(store, channel, item, hash, now)
        self.links.push(pushes, "/channel/delivery", [channel, post])
        return OK

    # ---- 4.3 Channel Fanout --------------------------------------------------

    def fanout(self, store, channel, item, hash, now):
        """For each device subscribed to the channel at this node, the poster's own device included:

            if the device holds its link here:
                push /channel/delivery; done when it answers [true]
            otherwise, or when the push is not confirmed:
                queue the post for the device under the channel
                if its subscription has the wake flag: wake it      (section 6: Links.queued)

        Call it inside the transaction that stored the post: then a post that
        is stored is also noted for each of its subscribers, whatever happens
        to the node next. `hash` is the post's `post_hash`. Returns the pushes
        to send with `Links.push`. A post that arrives from another node is
        fanned out the same way (section 9.3, peers.py).
        """
        pushes = []
        for device in store.subscribers(channel):
            push = self.links.hand(store, device, POST, channel, item, hash, now)
            if push is not None:
                pushes.append(push)
        return pushes

    # ---- 4.4 Pulling ---------------------------------------------------------

    def _pull(self, caller, data):
        """channel: the caller's queued posts of that channel. The caller need not be subscribed any longer."""
        if not is_hash(data):
            return refuse("invalid")
        return self.links.page(caller, data)
