"""A node's settings, and the fixed limits and lifetimes of the standard
(RFed.md section 10).

The settings are read from the file `config` in the node's folder. The file
has the form Reticulum's own config has, and the section names of the
old-version node:

    [node]
    name = rfed
    announce_interval_minutes = 65
    announce_at_start = yes
    backup = yes

    [storage]
    limit_mb = 2000
    channel_transfer_limit_mb = 100
    channel_sync_limit_mb = 1000

    [peering]
    static_peers =
    from_static_only = no

    [policy.default]
    stamp_cost = 0
    stamp_flexibility = 3
    deferred_queue_limit = 256
    deferred_pull_batch_limit = 25
    allow_subscription = yes
    allow_notify_registration = yes

    [policy.vip]
    stamp_cost = 0
    stamp_flexibility = 2
    deferred_queue_limit = 1024
    deferred_pull_batch_limit = 25
    allow_subscription = yes
    allow_notify_registration = yes

    [vip]
    subscribers =

Every setting may be left out; the values above are the defaults. A name the
standard does not have stops the node at its start, so that a misspelt
setting is never mistaken for its default.

`[vip] subscribers` lists the Device Addresses of the VIP devices, each as 32
hex digits, with commas between them. Every other device is in the default
tier. A setting left out of `[policy.vip]` has the VIP tier's own default,
whatever `[policy.default]` says.

`stamp_cost = 0` asks no stamp, and it is the default of both tiers: no post
needs a stamp until the node's operator sets a cost. One who sets a cost for
the default tier alone asks the VIP devices none.

`[peering] static_peers` lists the node's peers in the same form (section
9.1): the `rfed.link` address of a node of this standard, or the `rfed.node`
address of an old-version node (section 11). With `from_static_only = yes`
the node takes only the listed ones for its peers. The two `channel_` limits
are those of node peer sync (section 9.2): the most one hand-over carries,
and the most the node hands over in an hour to all nodes together.

LXMF's own settings stay LXMF's (section 10). The node hands them to LXMF
from the section `[propagation]`, under the names LXMF's own daemon (lxmd)
reads them by; `LXMF_SETTINGS` below lists them. One that is left out is left
to LXMF, but for three: LXMF's store, where the node takes lxmd's 500 MB, and
LXMF's cost and flexibility. Where `propagation_stamp_cost_target` is left
out the node hands LXMF a cost of 16, and where
`propagation_stamp_cost_flexibility` is left out a flexibility of 8 (section
8), so LXMF takes a stamp worth 8 or more. A device of this standard stamps
at 8, the cost less the flexibility. LXMF hands a peer only what that peer
takes, so the 8 is what lets such a chat go on from one node to the next.
The 16 is LXMF 1.1's own default; LXMF 1.3 asks 22.5 by default, at which
the apps' stamps of 8 would not pass. An operator's own value stands.
"""

import configparser
import os
from dataclasses import dataclass, field

DAY = 24 * 3600.0

# ---- Section 10, "Expiry" ---------------------------------------------------
SUBSCRIPTION_LIFE = 30 * DAY    # a channel subscription, after the device's last hello at the node
REGISTRATION_LIFE = 365 * DAY   # a Distro registration, after the device's last hello at the node
RELAY_LIFE = 365 * DAY          # a relay, after the device's last hello at the node
STORED_ITEM_LIFE = 30 * DAY     # a stored post or Distro message
REMEMBERED_ID_LIFE = 180 * DAY  # the id of a post or Distro message the node has stored, after the item arrived
QUEUE_ENTRY_LIFE = 7 * DAY

# ---- Section 10, "Limits" ---------------------------------------------------
QUEUE_LIMIT = 4096              # entries in the whole queue, all devices together
PAGE_BYTES = 1_048_511          # a pull page: one Resource segment, less 64 bytes for what goes around the items
POST_BYTES = 1_000_000          # the largest post
RELAYS = 4                      # relays for one device
# Distro Sync wakes a device only at 64 messages of the Distro waiting for it,
# or with the whole queue three-quarters full (section 5.5).
SYNC_WAKE_WAITING = 64
SYNC_WAKE_QUEUE = QUEUE_LIMIT * 3 // 4

# ---- Section 9.1: node peer sync ------------------------------------------------
ROUND_WAIT = 10.0               # the wait after a round that failed doubles from this; and section 11: after a round
                                # with an old-version node that worked, the next one starts 10 seconds later
LONGEST_WAIT = 3600.0           # after each further round that fails the wait is twice as long, up to an hour
PEER_LIFE = 14 * DAY            # a peer that is not listed is forgotten when it has not been heard for 14 days
HOLD_OFF = 180.0                # section 9.3: a peer whose item did not pass is refused for this long, as LXMF holds
                                # off a peer whose messages fail their stamps (its PN_STAMP_THROTTLE)

# ---- Section 8: LXMF propagation -------------------------------------------------
LXMF_COST = 16                  # the propagation stamp cost LXMF asks, where the operator sets none
LXMF_FLEXIBILITY = 8            # how far below LXMF's cost LXMF takes a propagation stamp, where the operator sets
                                # nothing: 16 less 8, the 8 a device of this standard stamps at, from a device and
                                # from another node alike

# ---- Sections 2 and 11 --------------------------------------------------------
VERSION = 3                     # the version a node of this standard announces
OLD_VERSION = 2                 # the version an old-version node announces at `rfed.node`, and this node there too


class SettingsError(Exception):
    pass


@dataclass
class Tier:
    """The six settings a tier has (section 10). The defaults here are the default tier's."""
    stamp_cost: int = 0                  # the cost of its posts; 0 asks none, and none is asked until the operator sets one
    stamp_flexibility: int = 3           # how far below the cost a stamp may fall
    deferred_queue_limit: int = 256      # its queue
    deferred_pull_batch_limit: int = 25  # the items in one of its pull pages
    allow_subscription: bool = True      # whether it may subscribe to channels
    allow_notify_registration: bool = True   # whether it may register relays


@dataclass
class Settings:
    name: str = "rfed"                        # the display name in the announce
    # When the link address is announced. A Reticulum 1.6 node forgets a path that nobody has used for 105 minutes,
    # and counts an announce less than an hour after the last one against the address.
    announce_interval_minutes: float = 65
    announce_at_start: bool = True
    backup: bool = True                       # whether the node takes backup registrations (section 7.1)
    limit_mb: float = 2000                    # storage for posts and Distro messages
    channel_transfer_limit_mb: float = 100    # node peer sync: the most one hand-over carries (section 9.2)
    channel_sync_limit_mb: float = 1000       # node peer sync: the most all hand-overs carry in an hour, all peers together
    static_peers: frozenset = frozenset()     # the listed peers, by address (sections 9.1 and 11)
    from_static_only: bool = False            # whether only the listed ones are peers
    default: Tier = field(default_factory=Tier)
    vip: Tier = field(default_factory=lambda: Tier(stamp_flexibility=2, deferred_queue_limit=1024))
    subscribers: frozenset = frozenset()      # the Device Addresses of the VIP devices
    # LXMF's own settings, as the arguments of LXMF.LXMRouter: the operator's, and the node's cost and
    # flexibility where the operator sets none (section 8).
    lxmf: dict = field(default_factory=lambda: {"propagation_cost": LXMF_COST,
                                                "propagation_cost_flexibility": LXMF_FLEXIBILITY})
    lxmf_storage_mb: float = 500                  # LXMF's message store, as lxmd's `message_storage_limit`

    def is_vip(self, device):
        """Whether the device is one of the VIP tier: its Device Address is listed under `[vip] subscribers`."""
        return device in self.subscribers

    def tier(self, device):
        """The tier of a device, by its Device Address: the VIP tier for a listed device, the
        default tier for every other."""
        return self.vip if device in self.subscribers else self.default

    @property
    def limit_bytes(self):
        return megabytes(self.limit_mb)

    @property
    def transfer_limit_bytes(self):
        return megabytes(self.channel_transfer_limit_mb)

    @property
    def sync_limit_bytes(self):
        return megabytes(self.channel_sync_limit_mb)

    @classmethod
    def load(cls, path):
        """Read the settings file; a missing file gives the defaults."""
        settings = cls()
        parser = configparser.ConfigParser(interpolation=None)
        if os.path.exists(path):
            try:
                with open(path, encoding="utf-8") as f:
                    parser.read_file(f)
            except configparser.Error as e:
                raise SettingsError(f"{path}: {e}")
        for section in parser.sections():
            target = {"node": settings, "storage": settings, "vip": settings, "peering": settings,
                      "policy.default": settings.default, "policy.vip": settings.vip}.get(section)
            for key, text in parser[section].items():
                kind = READ.get((section, key))
                if kind is None and section == "propagation":
                    raise SettingsError(f"{path}: [{section}] {key} is not one of LXMF's settings this node hands on")
                if kind is None:
                    raise SettingsError(f"{path}: [{section}] {key} is not a setting of the standard")
                try:
                    value = kind(text)
                except ValueError:
                    raise SettingsError(f"{path}: [{section}] {key} = {text!r}: {kind.__doc__} is needed")
                if section != "propagation":
                    setattr(target, key, value)
                elif key == "message_storage_limit":
                    settings.lxmf_storage_mb = value
                else:
                    settings.lxmf[LXMF_SETTINGS[key][0]] = value
        return settings


def megabytes(count):
    """Megabytes in bytes: 1,000,000 each, as LXMF counts its own limits."""
    return int(count * 1000 * 1000)


def as_written(text):
    """a text"""
    return text


def yes_no(text):
    """yes or no"""
    try:
        return configparser.ConfigParser.BOOLEAN_STATES[text.strip().lower()]
    except KeyError:
        raise ValueError(text)


def count(text):
    """a whole number, 0 or more"""
    value = int(text)
    if value < 0:
        raise ValueError(text)
    return value


def at_least_one(text):
    """a whole number, 1 or more"""
    value = int(text)
    if value < 1:
        raise ValueError(text)
    return value


def positive(text):
    """a number above 0"""
    value = float(text)
    if not value > 0:
        raise ValueError(text)
    return value


def addresses(text):
    """a list of addresses, each 32 hex digits, with commas between them"""
    found = [bytes.fromhex(part.strip()) for part in text.split(",") if part.strip()]
    if any(len(address) != 16 for address in found):
        raise ValueError(text)
    return found


def address_set(text):
    """a list of addresses, each 32 hex digits, with commas between them"""
    return frozenset(addresses(text))


# LXMF's own settings (section 8): the name lxmd reads each by, the argument of
# LXMF.LXMRouter it becomes, and how it is read. `message_storage_limit` is
# megabytes, and is set with LXMRouter.set_message_storage_limit.
LXMF_SETTINGS = {
    "propagation_message_max_accepted_size": ("propagation_limit", positive),      # kilobytes: the largest message
    "propagation_sync_max_accepted_size": ("sync_limit", positive),               # kilobytes: the largest sync from a peer
    "propagation_stamp_cost_target": ("propagation_cost", count),
    "propagation_stamp_cost_flexibility": ("propagation_cost_flexibility", count),
    "peering_cost": ("peering_cost", count),
    "remote_peering_cost_max": ("max_peering_cost", count),
    "autopeer": ("autopeer", yes_no),
    "autopeer_maxdepth": ("autopeer_maxdepth", count),
    "max_peers": ("max_peers", count),
    "static_peers": ("static_peers", addresses),
    "from_static_only": ("from_static_only", yes_no),
    "message_storage_limit": (None, positive),
}

# The six settings of a tier, and how each is read.
OF_A_TIER = {
    "stamp_cost": count,
    "stamp_flexibility": count,
    "deferred_queue_limit": at_least_one,
    "deferred_pull_batch_limit": at_least_one,
    "allow_subscription": yes_no,
    "allow_notify_registration": yes_no,
}

# The settings this build reads, and how each is read.
READ = {
    ("node", "name"): as_written,
    ("node", "announce_interval_minutes"): positive,
    ("node", "announce_at_start"): yes_no,
    ("node", "backup"): yes_no,
    ("storage", "limit_mb"): positive,
    ("storage", "channel_transfer_limit_mb"): positive,
    ("storage", "channel_sync_limit_mb"): positive,
    ("peering", "static_peers"): address_set,
    ("peering", "from_static_only"): yes_no,
    ("vip", "subscribers"): address_set,
    **{(tier, key): how for tier in ("policy.default", "policy.vip") for key, how in OF_A_TIER.items()},
    **{("propagation", key): how for key, (_, how) in LXMF_SETTINGS.items()},
}
