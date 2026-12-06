"""The names and numbers of the RFed standard that a device uses (spec/RFed.md).

A device's addresses and requests are in sections 2 and 3.3, the prelude of
a post in spec/Channel.md, and the limits in section 10.
"""

from . import _deprecation

APP_NAME = "rfed"           # the app name of every RFed address
LINK_ASPECT = "link"        # a node's one RFed address, for links (section 2)
VERSION = 3                 # the version a node of the standard announces; a device uses only such nodes

HASH_LENGTH = 16            # an address, a channel hash
PUBLIC_KEY_LENGTH = 64      # a Reticulum public key: 32 bytes X25519, then 32 bytes Ed25519
STAMP_LENGTH = 32           # the stamp of a post (section 4.2)
POST_ROUNDS = 16            # the blocks of a post stamp's workblock (section 4.2)

# The plaintext of every post opens with the prelude: these four bytes, then
# the poster's public key. An LXMF post goes on with LXMF's message less its
# destination, a raw post with whatever the application put there.
PRELUDE_MAGIC = b"RTID"
MAGIC_LENGTH = len(PRELUDE_MAGIC)
PRELUDE_LENGTH = MAGIC_LENGTH + PUBLIC_KEY_LENGTH

POST_BYTES = 1_000_000      # the largest post a node takes (section 10)

# The requests a device makes of a node on its link (section 3.3).
PATH_HELLO = "/hello"
PATH_CHANNEL_SUBSCRIBE = "/channel/subscribe"
PATH_CHANNEL_UNSUBSCRIBE = "/channel/unsubscribe"
PATH_CHANNEL_PUBLISH = "/channel/publish"
PATH_CHANNEL_PULL = "/channel/pull"
PATH_FORGET = "/forget"
# What a node sends a device on that link (section 3.4).
PATH_CHANNEL_DELIVERY = "/channel/delivery"
PATH_LXMF_DELIVERY = "/lxmf/delivery"

# The reasons a node refuses with, `[false, reason]` (section 3.3). A device
# refuses a node's push with two of them (section 3.4): `failed` when it
# cannot keep the item, `invalid` when the data is not what the standard
# describes.
REFUSAL_NO_IDENTITY = "no_identity"
REFUSAL_NO_HELLO = "no_hello"
REFUSAL_INVALID = "invalid"
REFUSAL_FAILED = "failed"
REFUSAL_IS_DISTRO = "is_distro"
REFUSAL_NO_BACKUP = "no_backup"
REFUSAL_NOT_ALLOWED = "not_allowed"
REFUSAL_STAMP_INVALID = "stamp_invalid"
REFUSAL_TOO_LARGE = "too_large"

_RENAMED = {"MAGIC_RTID": "PRELUDE_MAGIC"}


def __getattr__(name):
    if name in _RENAMED:
        _deprecation.renamed(f"rfed.constants.{name}", f"rfed.constants.{_RENAMED[name]}")
        return globals()[_RENAMED[name]]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
