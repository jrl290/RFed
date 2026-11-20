"""A node's settings, and the fixed limits and lifetimes of the standard
(RFed.md section 10).

The settings are read from the file `config` in the node's folder. The file
has the form Reticulum's own config has, and the section names of the
old-version node:

    [node]
    name = rfed
    announce_interval_minutes = 360
    announce_at_start = yes

    [storage]
    limit_mb = 2000

    [policy.default]
    stamp_cost = 16
    stamp_flexibility = 3
    deferred_queue_limit = 256
    deferred_pull_batch_limit = 25
    allow_subscription = yes

Every setting may be left out; the values above are the defaults. A name the
standard does not have stops the node at its start, so that a misspelt
setting is never mistaken for its default.
"""

import configparser
import os
from dataclasses import dataclass, field

DAY = 24 * 3600.0

# ---- Section 10, "Expiry" ---------------------------------------------------
SUBSCRIPTION_LIFE = 30 * DAY    # after the device's last hello at the node
STORED_ITEM_LIFE = 30 * DAY     # a stored post
QUEUE_ENTRY_LIFE = 7 * DAY

# ---- Section 10, "Limits" ---------------------------------------------------
QUEUE_LIMIT = 4096              # entries in the whole queue, all devices together
PAGE_BYTES = 1_048_511          # a pull page: one Resource segment, less 64 bytes for what goes around the items
POST_BYTES = 1_000_000          # the largest post

# ---- Section 2 --------------------------------------------------------------
VERSION = 3                     # the version a node of this standard announces


class SettingsError(Exception):
    pass


@dataclass
class Tier:
    """The six settings a tier has (section 10)."""
    stamp_cost: int = 16                 # the cost of its posts; 0 asks none
    stamp_flexibility: int = 3           # how far below the cost a stamp may fall
    deferred_queue_limit: int = 256      # its queue
    deferred_pull_batch_limit: int = 25  # the items in one of its pull pages
    allow_subscription: bool = True      # whether it may subscribe to channels
    allow_notify_registration: bool = True   # section 6.2 (stage 3): whether it may register relays


@dataclass
class Settings:
    name: str = "rfed"                        # the display name in the announce
    announce_interval_minutes: float = 360    # when the link address is announced
    announce_at_start: bool = True
    limit_mb: float = 2000                    # storage for posts
    default: Tier = field(default_factory=Tier)
    not_yet: list = field(default_factory=list)   # settings found in the file that this build does not act on yet

    def tier(self, device):
        """The tier of a device, by its Device Address."""
        # Section 10 (stage 4): the VIP tier, for the Device Addresses listed
        # under `[vip] subscribers`. Until then every device is in the
        # default tier.
        return self.default

    @property
    def limit_bytes(self):
        return int(self.limit_mb * 1000 * 1000)    # megabytes as LXMF counts its own storage limit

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
            target = {"node": settings, "storage": settings, "policy.default": settings.default}.get(section)
            for key, text in parser[section].items():
                if (section, key) in OF_A_LATER_STAGE:
                    settings.not_yet.append((section, key, OF_A_LATER_STAGE[(section, key)]))
                    continue
                kind = READ.get((section, key))
                if kind is None:
                    raise SettingsError(f"{path}: [{section}] {key} is not a setting of the standard")
                try:
                    value = kind(text)
                except ValueError:
                    raise SettingsError(f"{path}: [{section}] {key} = {text!r}: {kind.__doc__} is needed")
                setattr(target, key, value)
        return settings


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


# The settings this build reads, and how each is read.
READ = {
    ("node", "name"): as_written,
    ("node", "announce_interval_minutes"): positive,
    ("node", "announce_at_start"): yes_no,
    ("storage", "limit_mb"): positive,
    ("policy.default", "stamp_cost"): count,
    ("policy.default", "stamp_flexibility"): count,
    ("policy.default", "deferred_queue_limit"): at_least_one,
    ("policy.default", "deferred_pull_batch_limit"): at_least_one,
    ("policy.default", "allow_subscription"): yes_no,
}

# The other settings of section 10. They belong to parts of the standard that
# are not built yet; the node says so at its start and does not act on them.
OF_A_LATER_STAGE = {
    ("node", "backup"): "section 7, stage 4",
    ("storage", "channel_transfer_limit_mb"): "section 9, stage 5",
    ("storage", "channel_sync_limit_mb"): "section 9, stage 5",
    ("peering", "static_peers"): "section 9, stage 5",
    ("peering", "from_static_only"): "section 9, stage 5",
    ("vip", "subscribers"): "section 10, stage 4",
    ("policy.default", "allow_notify_registration"): "section 6.2, stage 3",
    **{("policy.vip", key): "section 10, stage 4" for key in (
        "stamp_cost", "stamp_flexibility", "deferred_queue_limit", "deferred_pull_batch_limit",
        "allow_subscription", "allow_notify_registration")},
}
