"""What a node keeps: one SQLite file, and every statement that touches it.

Four tables:

    devices        the devices registered here, each with the time of its last hello
    subscriptions  which device subscribes to which channel, and its wake flag
    items          the store: every post the node holds, with its stamp
    queue          what waits for a device, one entry for each device and item

A queue entry points at its item in the store, so a post that waits for a
hundred devices is kept once. The store and the queue have lifetimes and
limits of their own (RFed.md section 10), and neither cuts the other short:
when the store lets go of an item that still waits in a queue, the entries
that point at it take the bytes with them (`_drop`).

Use it as

    with store:
        store.subscribe(...)
        ...

One `with` block is one transaction, and the lock it holds is the node's one
lock: everything the node knows, here and in memory, changes only inside such
a block. Nothing inside it waits for the network.
"""

import sqlite3
import threading

from .settings import QUEUE_ENTRY_LIFE, QUEUE_LIMIT, STORED_ITEM_LIFE, SUBSCRIPTION_LIFE

SCHEMA = """
CREATE TABLE IF NOT EXISTS devices (
    address BLOB PRIMARY KEY,       -- the Device Address
    hello   REAL NOT NULL           -- when the device last said hello here (section 10: what its registrations live from)
);
CREATE INDEX IF NOT EXISTS devices_by_hello ON devices (hello);

CREATE TABLE IF NOT EXISTS subscriptions (
    device  BLOB NOT NULL,
    channel BLOB NOT NULL,
    wake    INTEGER NOT NULL,       -- "wake me for a post I could not be given live" (section 4.1)
    PRIMARY KEY (device, channel)
);
CREATE INDEX IF NOT EXISTS subscribers ON subscriptions (channel);

-- What the node stores for a post (section 4.2). Node peer sync (section 9,
-- stage 5) offers and hands over what is here, and checks a stamp again
-- against what is here.
CREATE TABLE IF NOT EXISTS items (
    id      BLOB PRIMARY KEY,       -- the post's id: channels.post_id
    hash    BLOB NOT NULL,          -- the channel
    body    BLOB NOT NULL,          -- the post, as it was handed in
    stamp   BLOB,                   -- its stamp, as it was handed in; NULL when it came with none
    arrived REAL NOT NULL           -- when it arrived here
);
CREATE INDEX IF NOT EXISTS items_by_age ON items (arrived);

CREATE TABLE IF NOT EXISTS queue (
    seq     INTEGER PRIMARY KEY AUTOINCREMENT,   -- the order of arrival: a pull hands over the lowest first
    device  BLOB NOT NULL,
    hash    BLOB NOT NULL,          -- what it is queued under: the channel
    item    BLOB NOT NULL,          -- the id of the item in the store
    arrived REAL NOT NULL,
    body    BLOB,                   -- the item's bytes, once the store no longer holds them; NULL until then
    live    BLOB,                   -- the link a push of it is in flight on (section 3.4). Not queued yet while set
    page    BLOB                    -- the link it is travelling on in a pull page not yet proven (section 3.5)
);
CREATE INDEX IF NOT EXISTS queue_by_device ON queue (device, hash, seq);
CREATE INDEX IF NOT EXISTS queue_by_item ON queue (item);
CREATE INDEX IF NOT EXISTS queue_by_age ON queue (arrived);

-- The bytes the store holds, kept by the two triggers.
CREATE TABLE IF NOT EXISTS stored (bytes INTEGER NOT NULL);
INSERT INTO stored (bytes) SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM stored);
CREATE TRIGGER IF NOT EXISTS item_stored  AFTER INSERT ON items BEGIN UPDATE stored SET bytes = bytes + length(new.body); END;
CREATE TRIGGER IF NOT EXISTS item_dropped AFTER DELETE ON items BEGIN UPDATE stored SET bytes = bytes - length(old.body); END;
"""

# A queue entry that waits: no push of it is in flight.
WAITING = "live IS NULL"


class Full(Exception):
    """The item cannot be stored: it is larger than all the storage the node has (section 10)."""


class Store:
    def __init__(self, path, settings):
        self.settings = settings
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode = WAL")
        self.db.executescript(SCHEMA)
        with self:
            # No link outlives the node. So a push or a page that was in
            # flight when the node last stopped was never confirmed: its
            # entry waits in the queue (sections 3.4 and 3.5). And a device
            # with nothing registered was registered no longer than its link
            # (section 7.1).
            self.db.execute("UPDATE queue SET live = NULL, page = NULL")
            self.db.execute("DELETE FROM devices WHERE address NOT IN (SELECT device FROM subscriptions)")

    def __enter__(self):
        self.lock.acquire()
        try:
            self.db.execute("BEGIN IMMEDIATE")
        except BaseException:
            self.lock.release()
            raise
        return self

    def __exit__(self, failed, error, trace):
        try:
            self.db.execute("ROLLBACK" if failed else "COMMIT")
        finally:
            self.lock.release()

    def close(self):
        with self.lock:
            self.db.close()

    def _one(self, sql, args=()):
        row = self.db.execute(sql, args).fetchone()
        return row[0] if row else None

    # ---- Section 10, "Expiry" -----------------------------------------------
    # No timer runs this. Each request does it first, so that nothing that has
    # expired is ever acted on.

    def expire(self, now, holds_link):
        """Forget what has outlived its time. `holds_link(device)` says whether a device holds its link here."""
        # A channel subscription: 30 days after the device's last hello at the node.
        for (device,) in self.db.execute("SELECT address FROM devices WHERE hello <= ?", (now - SUBSCRIPTION_LIFE,)).fetchall():
            self.db.execute("DELETE FROM subscriptions WHERE device = ?", (device,))
            if not holds_link(device):
                self.unregister_if_idle(device)
        # A queue entry: 7 days.
        self.db.execute(f"DELETE FROM queue WHERE {WAITING} AND arrived <= ?", (now - QUEUE_ENTRY_LIFE,))
        # A stored post: 30 days.
        self._drop("arrived <= ?", (now - STORED_ITEM_LIFE,))

    # ---- Devices and their registrations (sections 3.2, 3.6, 4.1, 7.1) ------

    def hello(self, device, now):
        """Record a hello. It is the one thing that renews a device's registrations here, and it renews all of them."""
        self.db.execute("INSERT INTO devices (address, hello) VALUES (?, ?) "
                        "ON CONFLICT (address) DO UPDATE SET hello = excluded.hello", (device, now))

    def unregister_if_idle(self, device):
        """A device that holds no link here stays registered only while it has anything registered (section 7.1)."""
        self.db.execute("DELETE FROM devices WHERE address = ? "
                        "AND NOT EXISTS (SELECT 1 FROM subscriptions WHERE device = devices.address)", (device,))

    def forget(self, device):
        """End everything the device has registered here (section 3.6). What is queued for it stays."""
        self.db.execute("DELETE FROM subscriptions WHERE device = ?", (device,))
        # Sections 5.1 and 6.2 (stages 2 and 3): its registrations under Distros and its relays end here too.

    def is_distro(self, address):
        """Whether the address is a Distro Address registered at this node."""
        # Section 5 (stage 2): until Distros are built, no address is one.
        return False

    def subscribe(self, device, channel, wake):
        self.db.execute("INSERT INTO subscriptions (device, channel, wake) VALUES (?, ?, ?) "
                        "ON CONFLICT (device, channel) DO UPDATE SET wake = excluded.wake", (device, channel, int(wake)))

    def unsubscribe(self, device, channel):
        self.db.execute("DELETE FROM subscriptions WHERE device = ? AND channel = ?", (device, channel))

    def channels_of(self, device):
        """The device's channels here, each with its wake flag: list 1 of the hello's answer."""
        return [[channel, bool(wake)] for channel, wake in
                self.db.execute("SELECT channel, wake FROM subscriptions WHERE device = ? ORDER BY channel", (device,))]

    def subscribers(self, channel):
        """The devices subscribed to the channel at this node."""
        return [device for (device,) in self.db.execute("SELECT device FROM subscriptions WHERE channel = ?", (channel,))]

    # ---- The store (sections 4.2 and 10) ------------------------------------

    def holds(self, item):
        return self._one("SELECT 1 FROM items WHERE id = ?", (item,)) is not None

    def put(self, item, hash, body, stamp, now):
        """Store an item with its stamp. When the store is full the oldest items are dropped to make room."""
        limit = self.settings.limit_bytes
        if len(body) > limit:
            raise Full(f"an item of {len(body)} bytes cannot fit a store of {limit} bytes")
        while self._one("SELECT bytes FROM stored") + len(body) > limit:
            self._drop("id = ?", (self._one("SELECT id FROM items ORDER BY arrived, rowid LIMIT 1"),))
        self.db.execute("INSERT INTO items (id, hash, body, stamp, arrived) VALUES (?, ?, ?, ?, ?)",
                        (item, hash, body, stamp, now))

    def _drop(self, which, args=()):
        """The store lets go of items. A queue entry that still waits for one takes the bytes with it:
        nothing that waits for a device is deleted before it is delivered (section 3.5)."""
        self.db.execute(f"UPDATE queue SET body = (SELECT body FROM items WHERE items.id = queue.item) "
                        f"WHERE body IS NULL AND item IN (SELECT id FROM items WHERE {which})", args)
        self.db.execute(f"DELETE FROM items WHERE {which}", args)

    # ---- The queue (sections 3.4, 3.5 and 10) -------------------------------

    def enqueue(self, device, hash, item, now, live=None):
        """Note an item for a device: queued, or with `live` the link a push of it is about to go out on.
        Returns the entry's number."""
        seq = self.db.execute("INSERT INTO queue (device, hash, item, arrived, live) VALUES (?, ?, ?, ?, ?)",
                              (device, hash, item, now, live)).lastrowid
        if live is None:
            self._keep_within_limits(device)
        return seq

    def delivered(self, seq):
        """The device answered the push [true]: that is the proof of delivery (section 3.4).
        It counts whenever it comes, also when the entry has joined the queue meanwhile."""
        self.db.execute("DELETE FROM queue WHERE seq = ?", (seq,))

    def unconfirmed(self, seq):
        """The push was not confirmed: the entry joins the queue (section 3.4).
        Returns (device, hash, item), or None when the entry was settled before."""
        entry = self.db.execute("SELECT device, hash, item FROM queue WHERE seq = ? AND live IS NOT NULL", (seq,)).fetchone()
        if entry:
            self.db.execute("UPDATE queue SET live = NULL WHERE seq = ?", (seq,))
            self._keep_within_limits(entry[0])
        return entry

    def link_gone(self, link):
        """A link is no longer a device's link: no push on it will be confirmed and no page on it proven.
        Returns the entries that joined the queue by it, as (device, hash, item)."""
        self.db.execute("UPDATE queue SET page = NULL WHERE page = ?", (link,))
        entries = self.db.execute("SELECT device, hash, item FROM queue WHERE live = ? ORDER BY seq", (link,)).fetchall()
        self.db.execute("UPDATE queue SET live = NULL WHERE live = ?", (link,))
        for device in {device for device, _, _ in entries}:
            self._keep_within_limits(device)
        return entries

    def _keep_within_limits(self, device):
        """An entry has joined `device`'s queue (section 10, "Limits")."""
        # When a device's queue is full its oldest entry is dropped.
        limit = self.settings.tier(device).deferred_queue_limit
        while self._one(f"SELECT COUNT(*) FROM queue WHERE device = ? AND {WAITING}", (device,)) > limit:
            self._drop_oldest_of(device)
        # When the whole queue is full, the oldest entry of the device that holds the most is dropped.
        while self._one(f"SELECT COUNT(*) FROM queue WHERE {WAITING}") > QUEUE_LIMIT:
            self._drop_oldest_of(self._one(
                f"SELECT device FROM queue WHERE {WAITING} GROUP BY device ORDER BY COUNT(*) DESC, MIN(seq) LIMIT 1"))

    def _drop_oldest_of(self, device):
        self.db.execute(f"DELETE FROM queue WHERE seq = (SELECT MIN(seq) FROM queue WHERE device = ? AND {WAITING})", (device,))

    def waiting(self, device):
        """What waits for the device, as [hash, how many]: list 4 of the hello's answer."""
        return [[hash, count] for hash, count in self.db.execute(
            f"SELECT hash, COUNT(*) FROM queue WHERE device = ? AND {WAITING} GROUP BY hash ORDER BY MIN(seq)", (device,))]

    def take_page(self, device, hash, link, most_items, most_bytes):
        """The next page of what is queued for the device under `hash`, oldest first (section 3.5).

        Returns (entries, items, more). The entries stay in the queue, marked
        as travelling on `link`, until `settle_page` says how the page went;
        no other pull hands them over meanwhile. An item that does not fit
        ends the page, so that nothing behind it overtakes it, and an item
        larger than a page goes alone.
        """
        ready = f"device = ? AND queue.hash = ? AND {WAITING} AND page IS NULL"
        rows = self.db.execute(
            f"SELECT seq, length(COALESCE(queue.body, items.body)) FROM queue LEFT JOIN items ON items.id = queue.item "
            f"WHERE {ready} ORDER BY seq LIMIT ?", (device, hash, most_items + 1)).fetchall()
        entries, size = [], 0
        for seq, length in rows[:most_items]:
            size += packed_size(length)
            if entries and size > most_bytes:
                break
            entries.append(seq)
        items = []
        for seq in entries:
            items.append(self._one("SELECT COALESCE(queue.body, items.body) FROM queue "
                                   "LEFT JOIN items ON items.id = queue.item WHERE seq = ?", (seq,)))
            self.db.execute("UPDATE queue SET page = ? WHERE seq = ?", (link, seq))
        return entries, items, len(rows) > len(entries)

    def settle_page(self, entries, link, proven):
        """A page's Resource has concluded. Proven: its items are delivered and leave the queue.
        Not proven: they stay queued, at the front (section 3.5)."""
        for seq in entries:
            if proven:
                self.db.execute("DELETE FROM queue WHERE seq = ?", (seq,))
            else:
                self.db.execute("UPDATE queue SET page = NULL WHERE seq = ? AND page = ?", (seq, link))


def packed_size(length):
    """The bytes one item of `length` bytes takes in a page: the item and its msgpack `bin` header."""
    return length + (2 if length < 0x100 else 3 if length < 0x10000 else 5)
