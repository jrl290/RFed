"""What a node keeps: one SQLite file, and every statement that touches it.

Eleven tables:

    devices        the devices registered here, each with the time of its last hello, and
                   whether its registration is active or silent
    subscriptions  which device subscribes to which channel, and its wake flag
    registrations  which device is registered under which Distro
    announces      the one announce the node keeps for a Distro
    relays         the ways to reach a device with a wake
    items          the store: every post and Distro message the node holds, with its stamp
                   and what the stamp is worth
    remembered     the id of every item the node has stored, for 180 days after the item
                   arrived: the store may have let the item itself go long before
    queue          what waits for a device, one entry for each device and item
    peers          the nodes this node syncs with, each with the wait before its next round
    to_offer       for each peer of this standard, the items the node has still to offer it
    given_ids      the ids under which old-version nodes handed this node items, each
                   remembered as long as its item's own id

A queue entry points at its item in the store, so a post that waits for a
hundred devices is kept once. The store and the queue have lifetimes and
limits of their own (RFed.md section 10), and neither cuts the other short:
when the store lets go of an item that still waits in a queue, the entries
that point at it take the bytes with them (`_drop`).

LXMF's messages are not here. LXMF keeps its own store (section 8).

Use it as

    with store:
        store.subscribe(...)
        ...

One `with` block is one transaction, and the lock it holds is the node's one
lock: everything the node knows, here and in memory, changes only inside such
a block. Nothing inside it waits for the network. What has to follow a change
out into the network is noted with `after`, and is done once the transaction
is on disk.
"""

import sqlite3
import threading

from .settings import (LONGEST_WAIT, PEER_LIFE, QUEUE_ENTRY_LIFE, QUEUE_LIMIT, REGISTRATION_LIFE, RELAY_LIFE, RELAYS,
                       REMEMBERED_ID_LIFE, ROUND_WAIT, STORED_ITEM_LIFE, SUBSCRIPTION_LIFE)

# What an item is. Each kind has its own row in the table of section 6.1,
# which says when a device is woken for it.
POST = 0            # a post in a channel (section 4)
MESSAGE = 1         # a message for a Distro (section 5.3)
SYNC = 2            # a Distro Sync message: a message for a Distro that came with the mark (section 5.5)
LXMF_MESSAGE = 3    # an LXMF message for a Device Address (section 8). Never in this store or its queue: LXMF holds it

VERSION = 7         # of the tables below. A file with another version was made by another build, and is not opened

SCHEMA = f"""
CREATE TABLE devices (
    address  BLOB PRIMARY KEY,      -- the Device Address
    hello    REAL NOT NULL,         -- when the device last said hello here (section 10: what its registrations live from)
    active   INTEGER NOT NULL,      -- its registration here: 1 active, 0 silent. The last hello decides (section 7.1)
    channels INTEGER NOT NULL DEFAULT 0,    -- how many channels it subscribes to here; counted by the triggers below
    distros  INTEGER NOT NULL DEFAULT 0,    -- how many Distros it is registered under here; likewise
    relays   INTEGER NOT NULL DEFAULT 0     -- how many relays it has here; likewise
);
-- Expiry looks only at the devices that have something of the kind to lose.
CREATE INDEX subscribed_by_hello ON devices (hello) WHERE channels > 0;
CREATE INDEX registered_by_hello ON devices (hello) WHERE distros > 0;
CREATE INDEX relayed_by_hello ON devices (hello) WHERE relays > 0;

CREATE TABLE subscriptions (
    device  BLOB NOT NULL,
    channel BLOB NOT NULL,
    wake    INTEGER NOT NULL,       -- "wake me for a post I could not be given live" (section 4.1)
    PRIMARY KEY (device, channel)
);
CREATE INDEX subscribers ON subscriptions (channel);
CREATE TRIGGER subscription_made  AFTER INSERT ON subscriptions BEGIN UPDATE devices SET channels = channels + 1 WHERE address = new.device; END;
CREATE TRIGGER subscription_ended AFTER DELETE ON subscriptions BEGIN UPDATE devices SET channels = channels - 1 WHERE address = old.device; END;

CREATE TABLE registrations (
    device  BLOB NOT NULL,
    distro  BLOB NOT NULL,          -- the Distro Address
    PRIMARY KEY (device, distro)
);
CREATE INDEX devices_of_distro ON registrations (distro);

-- The one announce the node keeps for a Distro: the last one accepted (section 5.2).
CREATE TABLE announces (
    distro   BLOB PRIMARY KEY,
    announce BLOB NOT NULL,         -- the announce's data, as it was handed in
    ratchet  INTEGER NOT NULL       -- whether it holds a ratchet: what the announce packet's context flag says
);
CREATE TRIGGER registration_made  AFTER INSERT ON registrations BEGIN UPDATE devices SET distros = distros + 1 WHERE address = new.device; END;
CREATE TRIGGER registration_ended AFTER DELETE ON registrations BEGIN
    UPDATE devices SET distros = distros - 1 WHERE address = old.device;
    -- A Distro's announce lives while a device is registered under the Distro (section 10).
    DELETE FROM announces WHERE distro = old.distro AND NOT EXISTS (SELECT 1 FROM registrations WHERE distro = old.distro);
END;

-- The ways to reach a device with a wake (section 6.2).
CREATE TABLE relays (
    device  BLOB NOT NULL,
    address BLOB NOT NULL,          -- the wake address: `rfed.notify` under the alias
    alias   BLOB NOT NULL,          -- the alias's public key, which a wake is encrypted to
    bridge  BLOB NOT NULL,          -- the push bridge the wake goes through; empty when it goes straight to the wake address
    PRIMARY KEY (device, address, bridge)
);
CREATE TRIGGER relay_made  AFTER INSERT ON relays BEGIN UPDATE devices SET relays = relays + 1 WHERE address = new.device; END;
CREATE TRIGGER relay_ended AFTER DELETE ON relays BEGIN UPDATE devices SET relays = relays - 1 WHERE address = old.device; END;

-- What the node stores for a post (section 4.2) and for a Distro message
-- (sections 5.3 and 5.5). Node peer sync (section 9) offers and hands over
-- what is here, each item with its stamp.
-- The body comes last, so that a statement which does not ask for it reads none of it.
CREATE TABLE items (
    id      BLOB PRIMARY KEY,       -- the item's id: channels.post_id, distros.message_id
    kind    INTEGER NOT NULL,       -- {POST} a post, {MESSAGE} a Distro message, {SYNC} a Distro Sync message: it carries the mark
    hash    BLOB NOT NULL,          -- the channel, or the Distro Address
    digest  BLOB NOT NULL,          -- the 32-byte hash a wake names the item by (section 6.3); a post's stamp is weighed against it
    arrived REAL NOT NULL,          -- when it arrived here (section 7.2: "what arrived here in the last `since` seconds")
    worth   INTEGER NOT NULL,       -- what its stamp is worth, worked out once, when it arrived (section 9.2); 0 with no stamp
    stamp   BLOB,                   -- its stamp, as it was handed in; NULL for an item that came with none
    body    BLOB NOT NULL           -- the post or the message as it was handed in, without the mark and without the stamp
);
CREATE INDEX items_by_age ON items (arrived);
-- What arrived for one channel or one Distro, newest first: what a hello with `since` asks (section 7.2).
CREATE INDEX items_by_hash ON items (hash, arrived);

-- The id of every item the node has stored (section 10, "Expiry"). The node remembers it for
-- 180 days after the item arrived, also once the store has let the item itself go: at its 30
-- days, for the storage limit, or any other way. An item whose id is here is not taken in
-- again, whichever way it comes. It is written once, when the item is stored, and nothing
-- renews it.
CREATE TABLE remembered (
    id      BLOB PRIMARY KEY,
    arrived REAL NOT NULL           -- when the item arrived here
) WITHOUT ROWID;
CREATE INDEX remembered_by_age ON remembered (arrived);

-- The id under which an old-version node handed this node an item (section 11). The item is
-- stored under the id this standard gives it, or was stored earlier and is remembered by that
-- id; this node does not ask for the given id again, and names the item by it at `rfed.node`.
-- A given id is remembered with its item's own id, and forgotten with it.
CREATE TABLE given_ids (
    given BLOB PRIMARY KEY,
    item  BLOB NOT NULL             -- the item's own id, which `remembered` holds
);
CREATE INDEX given_ids_of_item ON given_ids (item);
CREATE TRIGGER given_ids_forgotten AFTER DELETE ON remembered BEGIN DELETE FROM given_ids WHERE item = old.id; END;

-- The node's peers (sections 9.1 and 11): the nodes its settings list, and the nodes of this
-- standard whose announce it has heard.
CREATE TABLE peers (
    address BLOB PRIMARY KEY,       -- the peer's `rfed.link` address; of an old-version node, its `rfed.node` address
    old     INTEGER,                -- 0 a node of this standard, 1 an old-version node; NULL for a listed address whose
                                    -- identity the node has not learnt yet
    heard   REAL,                   -- its last announce, or the last round with it that worked; NULL when there was neither
    wait    REAL NOT NULL,          -- 10 seconds, doubled by each round with it that failed; a round that works makes it 10 again
    due     REAL NOT NULL,          -- no round with it starts before this: the end of the wait after a round that failed, and
                                    -- for an old-version node also the 10 seconds after a round that worked
    worked  INTEGER                 -- 1 when its last round worked, 0 when its last round failed; NULL while no round with it
                                    -- has ended. Only a peer whose last round worked is named as backup (section 7.2)
);

-- What the node has still to offer each peer of this standard (section 9.1), as LXMF keeps a
-- peer's unhandled messages. A row is made when the node stores an item, for every peer but the
-- one that handed it over. It goes when the peer has been offered the item, when the peer
-- offers or hands the node that item, when the store lets the item go, and when the peer is
-- forgotten. A new peer starts with none. An old-version node has none: it asks for itself.
CREATE TABLE to_offer (
    peer    BLOB NOT NULL,          -- the peer's address
    item    BLOB NOT NULL,          -- the item's id; the store holds the item
    PRIMARY KEY (peer, item)
) WITHOUT ROWID;
CREATE INDEX to_offer_by_item ON to_offer (item);
CREATE TRIGGER nothing_to_offer_of_a_dropped_item AFTER DELETE ON items BEGIN DELETE FROM to_offer WHERE item = old.id; END;
CREATE TRIGGER nothing_to_offer_a_forgotten_peer  AFTER DELETE ON peers BEGIN DELETE FROM to_offer WHERE peer = old.address; END;

CREATE TABLE queue (
    seq     INTEGER PRIMARY KEY AUTOINCREMENT,   -- the order of arrival: a pull hands over the lowest first
    device  BLOB NOT NULL,
    kind    INTEGER NOT NULL,       -- as the item's
    hash    BLOB NOT NULL,          -- what it is queued under: the channel, or the Distro Address
    item    BLOB NOT NULL,          -- the id of the item in the store
    digest  BLOB NOT NULL,          -- the 32-byte hash a wake names the item by (section 6.3)
    arrived REAL NOT NULL,
    body    BLOB,                   -- the item's bytes, once the store no longer holds them; NULL until then
    live    BLOB,                   -- the link a push of it is in flight on (section 3.4). Not queued yet while set
    page    BLOB                    -- the link it is travelling on in a pull page not yet proven (section 3.5)
);
CREATE INDEX queue_by_device ON queue (device, hash, seq);
CREATE INDEX queue_by_item ON queue (item);
CREATE INDEX queue_by_age ON queue (arrived);

-- The bytes the store holds, kept by the two triggers.
CREATE TABLE stored (bytes INTEGER NOT NULL);
INSERT INTO stored (bytes) VALUES (0);
CREATE TRIGGER item_stored  AFTER INSERT ON items BEGIN UPDATE stored SET bytes = bytes + length(new.body); END;
CREATE TRIGGER item_dropped AFTER DELETE ON items BEGIN UPDATE stored SET bytes = bytes - length(old.body); END;
"""

# A queue entry that waits: no push of it is in flight.
WAITING = "live IS NULL"

# How many ids `Store.remembered_of` looks up in one statement. Each id is named twice there,
# and SQLite takes 999 values in one statement wherever it runs.
LOOKED_UP_AT_ONCE = 400

# The id an old-version node knows an item by (section 11): the id an old-version node gave it,
# for an item taken from one, and the item's own id for every other.
NAMED = "COALESCE((SELECT given FROM given_ids WHERE item = items.id ORDER BY rowid LIMIT 1), id)"


class StoreError(Exception):
    """The file cannot be this node's store."""


class Full(Exception):
    """The item cannot be stored: it is larger than all the storage the node has (section 10)."""


class Store:
    def __init__(self, path, settings):
        self.settings = settings
        self.on_stored = None           # what node peer sync has done once an item is stored: it looks whom to offer it
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode = WAL")
        if self._one("SELECT COUNT(*) FROM sqlite_master") == 0:
            self.db.executescript(f"BEGIN; {SCHEMA} PRAGMA user_version = {VERSION}; COMMIT;")
        elif self._one("PRAGMA user_version") != VERSION:
            raise StoreError(f"{path} was made by another build of the node: its tables are of version "
                             f"{self._one('PRAGMA user_version')}, and this build keeps version {VERSION}")
        elif "worked" not in [column[1] for column in self.db.execute("PRAGMA table_info(peers)")]:
            # A store made before section 7.2 named only a peer whose last round worked
            # (2026-11-30). The column is added in place and the version stays, so a build from
            # before then still opens the file; it leaves the column as it finds it. No peer has a
            # round that worked yet: none is named as backup until a round with it works.
            self.db.execute("ALTER TABLE peers ADD COLUMN worked INTEGER")
        with self:
            # No link outlives the node. So a push or a page that was in
            # flight when the node last stopped was never confirmed: its
            # entry waits in the queue (sections 3.4 and 3.5). And a device
            # with nothing registered was registered no longer than its link
            # (section 7.1).
            self.db.execute("UPDATE queue SET live = NULL, page = NULL")
            self.db.execute("DELETE FROM devices WHERE channels = 0 AND distros = 0 AND relays = 0")

    def __enter__(self):
        self.lock.acquire()
        try:
            self.db.execute("BEGIN IMMEDIATE")
        except BaseException:
            self.lock.release()
            raise
        self.then = []
        return self

    def __exit__(self, failed, error, trace):
        then, self.then = self.then, None
        try:
            self.db.execute("ROLLBACK" if failed else "COMMIT")
        finally:
            self.lock.release()
        if not failed:
            for act in then:
                act()

    def after(self, act):
        """Do `act()` once this transaction is on disk and the lock is free. A transaction that fails does none."""
        self.then.append(act)

    def _one(self, sql, args=()):
        row = self.db.execute(sql, args).fetchone()
        return row[0] if row else None

    # ---- Section 10, "Expiry" -----------------------------------------------
    # No timer runs this. Each request does it first, and so does each message
    # LXMF takes in, so that nothing that has expired is ever acted on.

    def expire(self, now, holds_link):
        """Forget what has outlived its time. `holds_link(device)` says whether a device holds its link here."""
        # A channel subscription: 30 days after the device's last hello at the node. A Distro
        # registration and a relay: one year after it. A Distro's announce goes with its last
        # registration (`registration_ended`).
        for has, table, life in (("channels", "subscriptions", SUBSCRIPTION_LIFE),
                                 ("distros", "registrations", REGISTRATION_LIFE),
                                 ("relays", "relays", RELAY_LIFE)):
            for (device,) in self.db.execute(f"SELECT address FROM devices WHERE {has} > 0 AND hello <= ?",
                                             (now - life,)).fetchall():
                self.db.execute(f"DELETE FROM {table} WHERE device = ?", (device,))
                if not holds_link(device):
                    self.unregister_if_idle(device)
        # A queue entry: 7 days.
        self.db.execute(f"DELETE FROM queue WHERE {WAITING} AND arrived <= ?", (now - QUEUE_ENTRY_LIFE,))
        # A stored post or Distro message: 30 days.
        self._drop("arrived <= ?", (now - STORED_ITEM_LIFE,))
        # The id of a post or Distro message the node has stored: 180 days after the item arrived.
        # The ids old-version nodes gave it go with it (`given_ids_forgotten`).
        self.db.execute("DELETE FROM remembered WHERE arrived <= ?", (now - REMEMBERED_ID_LIFE,))

    # ---- Devices and their registrations (sections 3.2, 3.6, 4.1, 5.1, 6.2, 7.1) --
    # A subscription, a registration or a relay is made only for a device that is
    # registered here. One whose link closed while its request was on its way
    # in is registered no longer, and leaves nothing behind.

    def hello(self, device, now, active):
        """Record a hello. It is the one thing that renews a device's registrations here, and it
        renews all of them. And it decides whether the device's registration here is active or
        silent (section 7.1). Returns what the registration was before: True active, False
        silent, None when the device was not registered here."""
        was = self._one("SELECT active FROM devices WHERE address = ?", (device,))
        self.db.execute("INSERT INTO devices (address, hello, active) VALUES (?, ?, ?) "
                        "ON CONFLICT (address) DO UPDATE SET hello = excluded.hello, active = excluded.active",
                        (device, now, int(active)))
        return None if was is None else bool(was)

    def knows(self, device):
        """Whether the device is registered here."""
        return self._one("SELECT 1 FROM devices WHERE address = ?", (device,)) is not None

    def is_silent(self, device):
        """Whether the device is registered here and its registration is silent (section 7.1)."""
        return self._one("SELECT 1 FROM devices WHERE address = ? AND active = 0", (device,)) is not None

    def unregister_if_idle(self, device):
        """A device that holds no link here stays registered only while it has anything registered (section 7.1)."""
        self.db.execute("DELETE FROM devices WHERE address = ? AND channels = 0 AND distros = 0 AND relays = 0", (device,))

    def forget(self, device):
        """End everything the device has registered here (section 3.6). What is queued for it stays."""
        self.db.execute("DELETE FROM subscriptions WHERE device = ?", (device,))
        self.db.execute("DELETE FROM registrations WHERE device = ?", (device,))
        self.db.execute("DELETE FROM relays WHERE device = ?", (device,))

    def subscribe(self, device, channel, wake):
        self.db.execute("INSERT INTO subscriptions (device, channel, wake) "
                        "SELECT ?, ?, ? WHERE EXISTS (SELECT 1 FROM devices WHERE address = ?) "
                        "ON CONFLICT (device, channel) DO UPDATE SET wake = excluded.wake", (device, channel, int(wake), device))

    def unsubscribe(self, device, channel):
        self.db.execute("DELETE FROM subscriptions WHERE device = ? AND channel = ?", (device, channel))

    def wake_flag(self, device, channel):
        """Whether the device subscribes to the channel here with "wake me for a post I could not be given live"."""
        return bool(self._one("SELECT wake FROM subscriptions WHERE device = ? AND channel = ?", (device, channel)))

    def channels_of(self, device):
        """The device's channels here, each with its wake flag: list 1 of the hello's answer."""
        return [[channel, bool(wake)] for channel, wake in
                self.db.execute("SELECT channel, wake FROM subscriptions WHERE device = ? ORDER BY channel", (device,))]

    def subscribers(self, channel):
        """The devices subscribed to the channel at this node."""
        return [device for (device,) in self.db.execute("SELECT device FROM subscriptions WHERE channel = ?", (channel,))]

    # ---- Distros (sections 5.1 and 5.2) --------------------------------------

    def is_distro(self, address):
        """Whether the address is a Distro Address registered at this node: a device is registered under it here."""
        return self._one("SELECT 1 FROM registrations WHERE distro = ? LIMIT 1", (address,)) is not None

    def register(self, device, distro):
        self.db.execute("INSERT OR IGNORE INTO registrations (device, distro) "
                        "SELECT ?, ? WHERE EXISTS (SELECT 1 FROM devices WHERE address = ?)", (device, distro, device))

    def unregister(self, device, distro):
        self.db.execute("DELETE FROM registrations WHERE device = ? AND distro = ?", (device, distro))

    def is_registered(self, device, distro):
        return self._one("SELECT 1 FROM registrations WHERE device = ? AND distro = ?", (device, distro)) is not None

    def distros_of(self, device):
        """The device's Distro Addresses here, each with "the node holds this Distro's announce":
        list 2 of the hello's answer."""
        return [[distro, bool(held)] for distro, held in self.db.execute(
            "SELECT distro, EXISTS (SELECT 1 FROM announces WHERE announces.distro = registrations.distro) "
            "FROM registrations WHERE device = ? ORDER BY distro", (device,))]

    def registered(self, distro):
        """The devices registered under the Distro at this node."""
        return [device for (device,) in self.db.execute("SELECT device FROM registrations WHERE distro = ?", (distro,))]

    def keep_announce(self, distro, announce, ratchet):
        """Keep the Distro's announce in place of the one kept before."""
        self.db.execute("INSERT INTO announces (distro, announce, ratchet) VALUES (?, ?, ?) "
                        "ON CONFLICT (distro) DO UPDATE SET announce = excluded.announce, ratchet = excluded.ratchet",
                        (distro, announce, int(ratchet)))

    def announce(self, distro):
        """The Distro's announce the node keeps, as (announce, ratchet), or None."""
        row = self.db.execute("SELECT announce, ratchet FROM announces WHERE distro = ?", (distro,)).fetchone()
        return (row[0], bool(row[1])) if row else None

    def announces(self):
        """Every Distro's announce the node keeps, as (Distro Address, announce, ratchet)."""
        return [(distro, announce, bool(ratchet)) for distro, announce, ratchet in
                self.db.execute("SELECT distro, announce, ratchet FROM announces ORDER BY distro")]

    # ---- Relays (section 6.2) -------------------------------------------------
    # A relay is known by its wake address and its bridge. `bridge` is None for
    # one that goes straight to the wake address.

    def relay(self, device, address, alias, bridge):
        """Keep a relay for the device. Returns False when the device has as many as it may
        (section 10) and this is none of them."""
        if self._one("SELECT 1 FROM relays WHERE device = ? AND address = ? AND bridge = ?", (device, address, bridge or b"")):
            return True
        if (self._one("SELECT relays FROM devices WHERE address = ?", (device,)) or 0) >= RELAYS:
            return False
        self.db.execute("INSERT INTO relays (device, address, alias, bridge) "
                        "SELECT ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM devices WHERE address = ?)",
                        (device, address, alias, bridge or b"", device))
        return True

    def unrelay(self, device, address, bridge):
        self.db.execute("DELETE FROM relays WHERE device = ? AND address = ? AND bridge = ?", (device, address, bridge or b""))

    def relays(self, device):
        """The device's relays, each as (wake address, the alias's public key, bridge)."""
        return [(address, alias, bridge or None) for address, alias, bridge in self.db.execute(
            "SELECT address, alias, bridge FROM relays WHERE device = ? ORDER BY address, bridge", (device,))]

    def relays_of(self, device):
        """The device's relays, each as [wake address, bridge]: list 3 of the hello's answer."""
        return [[address, bridge] for address, _, bridge in self.relays(device)]

    # ---- The store (sections 4.2, 5.3, 5.5 and 10) ---------------------------

    def remembers(self, item):
        """Whether the node remembers the id (section 10): an item with it has arrived here in the
        last 180 days. Such an item is not stored and not fanned out again, whichever way it
        comes. Ask it, and `put` the item, inside one transaction."""
        return self._one("SELECT 1 FROM remembered WHERE id = ?", (item,)) is not None

    def put(self, item, kind, hash, body, stamp, worth, digest, now, source=None):
        """Store an item with its stamp, with what the stamp is worth, and with `digest`, the hash a
        wake names it by, and remember its id from now. When the store is full the oldest items
        are dropped to make room; their ids stay remembered.

        Whichever way the item came, it is from now on still to offer to
        every peer of this standard but `source`, the peer that handed it
        over (section 9.1). A listed address the node does not yet know the
        kind of counts as such a peer until it is known to be an old-version
        node's (`peer_is`)."""
        limit = self.settings.limit_bytes
        if len(body) > limit:
            raise Full(f"an item of {len(body)} bytes cannot fit a store of {limit} bytes")
        while self._one("SELECT bytes FROM stored") + len(body) > limit:
            self._drop("id = ?", (self._one("SELECT id FROM items ORDER BY arrived, rowid LIMIT 1"),))
        self.db.execute("INSERT INTO items (id, kind, hash, body, stamp, worth, digest, arrived) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        (item, kind, hash, body, stamp, worth, digest, now))
        self.db.execute("INSERT INTO remembered (id, arrived) VALUES (?, ?)", (item, now))
        self.db.execute("INSERT INTO to_offer (peer, item) SELECT address, ? FROM peers WHERE old IS NOT 1 AND address IS NOT ?",
                        (item, source))
        if self.on_stored is not None:
            self.after(lambda: self.on_stored(kind, len(stamp or b""), len(body)))

    def _drop(self, which, args=()):
        """The store lets go of items. A queue entry that still waits for one takes the bytes with it:
        nothing that waits for a device is deleted before it is delivered (section 3.5)."""
        self.db.execute(f"UPDATE queue SET body = (SELECT body FROM items WHERE items.id = queue.item) "
                        f"WHERE body IS NULL AND item IN (SELECT id FROM items WHERE {which})", args)
        self.db.execute(f"DELETE FROM items WHERE {which}", args)

    # ---- What node peer sync asks of the store (sections 9.2 and 11) ---------
    # None of these reads an item's body but `item`, which hands one item over.

    def to_offer(self, peer):
        """What the node has still to offer the peer (section 9.1), the oldest first by its arrival
        here: (hash, id, what its stamp is worth, kind, the length of its stamp, the length of its body)."""
        return self.db.execute("SELECT items.hash, items.id, items.worth, items.kind, COALESCE(length(items.stamp), 0), "
                               "length(items.body) FROM to_offer JOIN items ON items.id = to_offer.item "
                               "WHERE to_offer.peer = ? ORDER BY items.arrived, items.rowid", (peer,)).fetchall()

    def cross_off(self, peer, ids):
        """These items are no longer to offer to the peer (sections 9.1 and 9.2): it has been
        offered them, or it has offered or handed them to this node."""
        self.db.executemany("DELETE FROM to_offer WHERE peer = ? AND item = ?", [(peer, id) for id in ids])

    def offered_to(self):
        """The peers the node has something still to offer."""
        return {address for (address,) in self.db.execute(
            "SELECT address FROM peers WHERE EXISTS (SELECT 1 FROM to_offer WHERE to_offer.peer = peers.address)")}

    def offer_named(self):
        """Every item the node stores, oldest first, as (hash, the id an old-version node knows the
        item by): the answer of /rfed/offer."""
        return self.db.execute(f"SELECT hash, {NAMED} FROM items ORDER BY arrived, rowid").fetchall()

    def of_devices(self):
        """What this node's devices are here for: (their channels, the Distro Addresses they are
        registered under), a silent registration counting like an active one (section 7.2)."""
        return ({channel for (channel,) in self.db.execute("SELECT DISTINCT channel FROM subscriptions")},
                {distro for (distro,) in self.db.execute("SELECT DISTINCT distro FROM registrations")})

    def remembered_of(self, ids):
        """Which of `ids` the node remembers, either way (sections 9.2 and 11): as the id of an item
        that arrived here in the last 180 days, or as an id an old-version node gave to such an
        item. The ids are looked up, each by the key of its table: nothing is read but what is
        asked for, however many ids the node remembers. Hand it no more than LOOKED_UP_AT_ONCE."""
        marks = ", ".join("?" * len(ids))
        return {id for (id,) in self.db.execute(f"SELECT id FROM remembered WHERE id IN ({marks}) "
                                                f"UNION ALL SELECT given FROM given_ids WHERE given IN ({marks})", (*ids, *ids))}

    def give_id(self, given, item):
        """Remember the id an old-version node gave to an item whose own id the node remembers
        (section 11), for as long as it remembers that one. The store need not hold the item
        any longer."""
        self.db.execute("INSERT OR IGNORE INTO given_ids (given, item) VALUES (?, ?)", (given, item))

    def named(self, id):
        """The item's own id, for the id an old-version node asks for it by."""
        return self._one("SELECT item FROM given_ids WHERE given = ?", (id,)) or id

    def size(self, id):
        """(kind, the length of its stamp, the length of its body) of an item, or None when the node does not hold it."""
        return self.db.execute("SELECT kind, COALESCE(length(stamp), 0), length(body) FROM items WHERE id = ?", (id,)).fetchone()

    def item(self, id):
        """(kind, hash, stamp, body) of an item, or None when the node does not hold it."""
        return self.db.execute("SELECT kind, hash, stamp, body FROM items WHERE id = ?", (id,)).fetchone()

    # ---- The peers (sections 9.1 and 11) -------------------------------------
    # A peer is told to its caller as (address, old, heard, wait, due).

    def peers_at_start(self, now):
        """Bring the peers the node kept in line with what its settings list now.

        The node keeps its peers over a restart, each with the wait that was
        running and with what is still to offer it. A listed address is a
        peer from the start, with nothing to offer it yet. An old-version
        node is a peer only while it is listed (section 11). A node that is
        no longer listed stays a peer while its own announce or a round still
        counts for it, and only where the node does not take its listed peers
        alone. What was still to offer a peer that goes here goes with it.
        """
        listed = self.settings.static_peers
        for address, old, heard in self.db.execute("SELECT address, old, heard FROM peers").fetchall():
            if address not in listed and (old != 0 or heard is None or self.settings.from_static_only):
                self.db.execute("DELETE FROM peers WHERE address = ?", (address,))
        for address in sorted(listed):
            self.db.execute("INSERT OR IGNORE INTO peers (address, old, heard, wait, due) VALUES (?, NULL, NULL, ?, 0)",
                            (address, ROUND_WAIT))

    def forget_peers(self, now):
        """A peer that is not listed is forgotten when the node has not heard it for 14 days, counted
        from its last announce or from the last round with it that worked. A listed peer is never
        forgotten. Returns the addresses forgotten."""
        gone = [address for (address,) in self.db.execute("SELECT address FROM peers WHERE heard <= ?", (now - PEER_LIFE,))
                if address not in self.settings.static_peers]
        for address in gone:
            self.db.execute("DELETE FROM peers WHERE address = ?", (address,))
        return gone

    def peer(self, address):
        return self.db.execute("SELECT address, old, heard, wait, due FROM peers WHERE address = ?", (address,)).fetchone()

    def peers(self):
        return self.db.execute("SELECT address, old, heard, wait, due FROM peers ORDER BY due, address").fetchall()

    def add_peer(self, address, now):
        """A node of this standard whose announce was heard becomes a peer. Nothing is to offer to it yet."""
        self.db.execute("INSERT INTO peers (address, old, heard, wait, due) VALUES (?, 0, ?, ?, 0)", (address, now, ROUND_WAIT))

    def peer_is(self, address, old):
        """The node has learnt which kind of node a listed address belongs to. An old-version node
        is offered nothing (section 11): what was noted for the address while its kind was not
        known goes."""
        self.db.execute("UPDATE peers SET old = ? WHERE address = ?", (int(old), address))
        if old:
            self.db.execute("DELETE FROM to_offer WHERE peer = ?", (address,))

    def peer_heard(self, address, now):
        self.db.execute("UPDATE peers SET heard = ? WHERE address = ?", (now, address))

    def end_wait(self, address, now):
        """The peer's announce ends the wait that follows a round which failed, and the doubling
        begins again."""
        self.db.execute("UPDATE peers SET wait = ?, due = ? WHERE address = ?", (ROUND_WAIT, now, address))

    def round_over(self, address, worked, pause, now):
        """A round with the peer has ended. One that worked ends the doubling, and the next round
        starts `pause` seconds later: 10 with an old-version node (section 11), and none with a
        node of this standard, where a round runs when something is to offer (section 9.1). After
        one that failed the wait doubles, up to an hour. Either way the peer keeps how its last
        round went (section 7.2). Returns the wait."""
        if worked:
            self.db.execute("UPDATE peers SET heard = ?, wait = ?, due = ?, worked = 1 WHERE address = ?",
                            (now, ROUND_WAIT, now + pause, address))
            return pause
        wait = min((self._one("SELECT wait FROM peers WHERE address = ?", (address,)) or ROUND_WAIT) * 2, LONGEST_WAIT)
        self.db.execute("UPDATE peers SET wait = ?, due = ?, worked = 0 WHERE address = ?", (wait, now + wait, address))
        return wait

    def worked_peers(self):
        """The peers whose last round with this node worked: the only ones it may name as backup (section 7.2)."""
        return {address for (address,) in self.db.execute("SELECT address FROM peers WHERE worked = 1")}

    # ---- The queue (sections 3.4, 3.5 and 10) -------------------------------
    # An entry is told to its caller as (device, kind, hash, digest): all that
    # decides whether the device is woken for it, and all its wake says.

    def enqueue(self, device, kind, hash, item, digest, now, live=None):
        """Note an item for a device: queued, or with `live` the link a push of it is about to go out on.
        `digest` is the hash a wake names the item by. Returns the entry's number."""
        seq = self.db.execute("INSERT INTO queue (device, kind, hash, item, digest, arrived, live) VALUES (?, ?, ?, ?, ?, ?, ?)",
                              (device, kind, hash, item, digest, now, live)).lastrowid
        if live is None:
            self._keep_within_limits(device)
        return seq

    def queue_since(self, device, since, now):
        """The device's registration has just been made active (section 7.2): queue what arrived
        here for it in the last `since` seconds.

        That is every item the store holds with an arrival time in that span
        which is a post of a channel the device subscribes to here, or a
        message of a Distro it is registered under here, Distro Sync messages
        among them. The entries join the queue in the order the items
        arrived. An item that is already in the device's queue is not queued
        a second time. The queue's limits apply (section 10): of more items
        than the device's queue may hold, the newest are queued. Nothing is
        pushed and no one is woken: the hello's answer lists what waits.
        Returns how many entries were made.

        Each of the device's channels and Distros is asked by itself, for no
        more items than the device's queue may hold. So the work is bounded
        by what is for the device, whatever else the store holds, and no
        item's body is read.
        """
        limit = self.settings.tier(device).deferred_queue_limit
        newest = []
        for kinds, mine in ((f"kind = {POST}", "SELECT channel FROM subscriptions WHERE device = ?"),
                            (f"kind != {POST}", "SELECT distro FROM registrations WHERE device = ?")):
            for (hash,) in self.db.execute(mine, (device,)).fetchall():
                queued = {item for (item,) in self.db.execute("SELECT item FROM queue WHERE device = ? AND hash = ?", (device, hash))}
                found = self.db.execute(
                    f"SELECT arrived, rowid, kind, hash, id, digest FROM items WHERE hash = ? AND arrived >= ? AND {kinds} "
                    f"ORDER BY arrived DESC, rowid DESC LIMIT ?", (hash, now - since, limit + len(queued))).fetchall()
                newest += [row for row in found if row[4] not in queued]
        newest = sorted(newest)[-limit:]        # the newest of them all, in the order they arrived
        for arrived, rowid, kind, hash, item, digest in newest:
            self.db.execute("INSERT INTO queue (device, kind, hash, item, digest, arrived) VALUES (?, ?, ?, ?, ?, ?)",
                            (device, kind, hash, item, digest, now))
        if newest:
            self._keep_within_limits(device)
        return len(newest)

    def delivered(self, seq):
        """The device answered the push [true]: that is the proof of delivery (section 3.4).
        It counts whenever it comes, also when the entry has joined the queue meanwhile."""
        self.db.execute("DELETE FROM queue WHERE seq = ?", (seq,))

    def unconfirmed(self, seq):
        """The push was not confirmed: the entry joins the queue (section 3.4).
        Returns the entry, or None when it was settled before."""
        entry = self.db.execute("SELECT device, kind, hash, digest FROM queue WHERE seq = ? AND live IS NOT NULL", (seq,)).fetchone()
        if entry:
            self.db.execute("UPDATE queue SET live = NULL WHERE seq = ?", (seq,))
            self._keep_within_limits(entry[0])
        return entry

    def link_gone(self, link):
        """A link is no longer a device's link: no push on it will be confirmed and no page on it proven.
        Returns the entries that joined the queue by it."""
        self.db.execute("UPDATE queue SET page = NULL WHERE page = ?", (link,))
        entries = self.db.execute("SELECT device, kind, hash, digest FROM queue WHERE live = ? ORDER BY seq", (link,)).fetchall()
        self.db.execute("UPDATE queue SET live = NULL WHERE live = ?", (link,))
        for device in {entry[0] for entry in entries}:
            self._keep_within_limits(device)
        return entries

    def _keep_within_limits(self, device):
        """Entries have joined `device`'s queue (section 10, "Limits")."""
        # When a device's queue is full its oldest entry is dropped: all that waits for it but
        # the newest entries its tier allows.
        limit = self.settings.tier(device).deferred_queue_limit
        self.db.execute(f"DELETE FROM queue WHERE seq IN (SELECT seq FROM queue WHERE device = ? AND {WAITING} "
                        f"ORDER BY seq DESC LIMIT -1 OFFSET ?)", (device, limit))
        # When the whole queue is full, the oldest entry of the device that holds the most is dropped.
        while self.waiting_in_all() > QUEUE_LIMIT:
            self._drop_oldest_of(self._one(
                f"SELECT device FROM queue WHERE {WAITING} GROUP BY device ORDER BY COUNT(*) DESC, MIN(seq) LIMIT 1"))

    def _drop_oldest_of(self, device):
        self.db.execute(f"DELETE FROM queue WHERE seq = (SELECT MIN(seq) FROM queue WHERE device = ? AND {WAITING})", (device,))

    def waiting(self, device):
        """What waits for the device, as [hash, how many]: list 4 of the hello's answer.
        The hash is a channel's, or a Distro Address."""
        return [[hash, count] for hash, count in self.db.execute(
            f"SELECT hash, COUNT(*) FROM queue WHERE device = ? AND {WAITING} GROUP BY hash ORDER BY MIN(seq)", (device,))]

    def waiting_of_distro(self, device, distro):
        """How many messages of the Distro wait for the device."""
        return self._one(f"SELECT COUNT(*) FROM queue WHERE device = ? AND hash = ? AND kind != {POST} AND {WAITING}", (device, distro))

    def waiting_in_all(self):
        """How many entries the whole queue holds: what QUEUE_LIMIT limits."""
        return self._one(f"SELECT COUNT(*) FROM queue WHERE {WAITING}")

    def take_page(self, device, channel, link, most_items, most_bytes):
        """The next page of what is queued for the device, oldest first (section 3.5): its posts of
        `channel`, or with `channel` None its Distro messages, of every Distro at once (section 5.4).

        Returns (entries, items, more). The entries stay in the queue, marked
        as travelling on `link`, until `settle_page` says how the page went;
        no other pull hands them over meanwhile. An item that does not fit
        ends the page, so that nothing behind it overtakes it, and an item
        larger than a page goes alone.
        """
        which, of = (f"queue.kind = {POST} AND queue.hash = ?", (channel,)) if channel is not None else (f"queue.kind != {POST}", ())
        rows = self.db.execute(
            f"SELECT seq, length(COALESCE(queue.body, items.body)) FROM queue LEFT JOIN items ON items.id = queue.item "
            f"WHERE device = ? AND {which} AND {WAITING} AND page IS NULL ORDER BY seq LIMIT ?",
            (device, *of, most_items + 1)).fetchall()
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
