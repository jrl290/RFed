"""A channel's key and hash from its name, and its posts (spec/Channel.md, spec/RFed.md 4.2).

A channel is a Reticulum identity made from its name, so anyone who knows
the name holds the channel's private key:

    seed     = SHA-256(name in UTF-8)
    identity = RNS.Identity.from_bytes(seed | seed)    X25519 and Ed25519 keys from the one seed
    hash     = identity.hash                           16 bytes: all a node knows of the channel

A post is encrypted to that identity, so a node, which never learns the
name, cannot read it:

    post = identity.encrypt("RTID" | the poster's public key (64 bytes) | body)

The four bytes and the key are the prelude. The body of an LXMF post is the
message as LXMF packs it, less its first 16 bytes: the message is addressed
to the channel's `lxmf.delivery` address, which every reader derives from
the name, so it is left out. The body of a raw post is the application's own
bytes, and nothing here signs or checks them.

A reader of an LXMF post checks that the prelude's key produces the
message's source address before it trusts or remembers that key, and then
checks LXMF's signature. Anyone who knows a channel's name can post to it,
so without that check a post could claim a contact's address and replace
the key Reticulum holds for the contact.

Nothing here needs a running Reticulum, but `unpack_post` hands the poster's
key to Reticulum (`RNS.Identity.remember`) when Reticulum holds none for the
poster's address.
"""

from __future__ import annotations

import hashlib
import hmac
import itertools
import os
from dataclasses import dataclass
from typing import Optional

import LXMF
import RNS
from RNS.vendor import umsgpack

from .constants import (HASH_LENGTH, MAGIC_LENGTH, POST_ROUNDS, PRELUDE_LENGTH, PRELUDE_MAGIC,
                        PUBLIC_KEY_LENGTH, STAMP_LENGTH)

# Retichat's LXMF field, a map. Its key 0 holds the poster's Channel Display
# Name: a name as bin (a reader takes str too), or an empty value for "no
# name now". A post without the key carries no name.
FIELD_RETICHAT = 0xD1
DISPLAY_NAME_KEY = 0
DISPLAY_NAME_SCALARS = 64       # the longest name, in Unicode scalars
SIGNATURE_LENGTH = 64           # LXMF's signature, after the source address


# ── A channel's key and hash ────────────────────────────────────────────────

def channel_identity(name):
    """The channel's identity, with its private key: SHA-256(name) as both seeds."""
    seed = hashlib.sha256(name.encode("utf-8")).digest()
    return RNS.Identity.from_bytes(seed + seed)


def channel_id_hash(name):
    """The channel hash: the 16 bytes a node knows the channel by, and every request names it by."""
    return channel_identity(name).hash


def derive_channel(name):
    """The channel's identity and its hash, as a pair."""
    identity = channel_identity(name)
    return identity, identity.hash


def channel_path(*segments):
    """A channel name from its parts, joined with dots: channel_path("team", "news") is "team.news"."""
    return ".".join(segments)


def channel_hash_of(channel):
    """The channel hash of `channel`, given as its name or as its hash."""
    if isinstance(channel, str):
        return channel_id_hash(channel)
    if isinstance(channel, (bytes, bytearray)) and len(channel) == HASH_LENGTH:
        return bytes(channel)
    raise ValueError(f"a channel is its name (str) or its hash ({HASH_LENGTH} bytes), not {channel!r}")


def _delivery_address(identity):
    """The `lxmf.delivery` address of an identity, or of the identity whose hash this is."""
    return RNS.Destination.hash(identity, "lxmf", "delivery")


# ── A post's hash, id and stamp (RFed.md 4.2) ───────────────────────────────

def post_hash(channel, post):
    """SHA-256(channel hash | post): what the post's stamp is made over, and what a device knows it by."""
    return RNS.Identity.full_hash(channel_hash_of(channel) + bytes(post))


def post_id(channel, post):
    """The post's id at a node: the first 16 bytes of its hash, the same at every node."""
    return post_hash(channel, post)[:16]


def _workblock(hash):
    """The workblock of a post's stamp: block n is 256 bytes of HKDF-SHA256 (RFC 5869) of
    `hash`, with the salt SHA-256(hash | n written as a msgpack uint) and no info."""
    blocks = []
    for n in range(POST_ROUNDS):
        salt = hashlib.sha256(hash + umsgpack.packb(n)).digest()
        key = hmac.new(salt, hash, hashlib.sha256).digest()                   # HKDF's extract
        block = b""
        for counter in range(1, 256 // 32 + 1):                             # and its expand
            block = hmac.new(key, block + bytes([counter]), hashlib.sha256).digest()
            blocks.append(block)
    return b"".join(blocks)


def _leading_zeros(digest):
    return 256 - int.from_bytes(digest, "big").bit_length()


def _stamp_worth(workblock, stamp):
    """The leading zero bits of SHA-256(workblock | stamp); 0 when there is no stamp."""
    if stamp is None:
        return 0
    return _leading_zeros(hashlib.sha256(workblock + bytes(stamp)).digest())


def generate_channel_stamp(channel, post, cost):
    """A stamp for the post worth at least `cost`, and what it is worth: (stamp, worth).

    (None, 0) when `cost` is 0 or less: the post then goes with no stamp. The
    search takes about 2**cost tries of one SHA-256 each, on the calling thread.
    """
    cost = int(cost)
    if cost <= 0:
        return None, 0
    if cost > 256:
        raise ValueError(f"no stamp is worth {cost}: a stamp is worth at most 256")
    workblock = hashlib.sha256(_workblock(post_hash(channel, post)))
    below = 1 << (256 - cost)       # a digest below this starts with at least `cost` zero bits
    start = os.urandom(STAMP_LENGTH - 8)
    for count in itertools.count():
        stamp = start + count.to_bytes(8, "big")
        trial = workblock.copy()
        trial.update(stamp)
        digest = trial.digest()
        if int.from_bytes(digest, "big") < below:
            return stamp, _leading_zeros(digest)


def validate_channel_stamp(channel, post, stamp, cost):
    """Whether `stamp` is worth `cost` or more for the post. A missing stamp (None) is worth 0.

    A node takes a stamp worth its cost less its flexibility (section 4.2): to check
    as a node does, pass that difference as `cost`.
    """
    if stamp is not None and len(stamp) != STAMP_LENGTH:
        return False
    if stamp is None:
        return int(cost) <= 0
    return _stamp_worth(_workblock(post_hash(channel, post)), stamp) >= int(cost)


# ── The Channel Display Name ────────────────────────────────────────────────

def _is_white_space(c):
    """Unicode's White_Space characters."""
    o = ord(c)
    return (0x09 <= o <= 0x0D or o in (0x20, 0x85, 0xA0, 0x1680, 0x2028, 0x2029, 0x202F, 0x205F, 0x3000)
            or 0x2000 <= o <= 0x200A)


def _is_removed(c):
    """Controls, DEL, the bidirectional embeddings, overrides and isolates, and the invisible
    U+200B, U+200E, U+200F, U+2060 and U+FEFF. U+200C and U+200D stay: scripts need them."""
    o = ord(c)
    return (o <= 0x1F or 0x7F <= o <= 0x9F or 0x202A <= o <= 0x202E or 0x2066 <= o <= 0x2069
            or o in (0x200B, 0x200E, 0x200F, 0x2060, 0xFEFF))


def _clean_name(raw):
    """A display name as every reader shows it, or None when nothing is left of it.

    Bytes must be UTF-8. Each White_Space character becomes a space, the
    characters of `_is_removed` go, runs of spaces become one, the ends are
    trimmed, and the name is cut to 64 scalars, after which trailing spaces
    and U+200D go too.
    """
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = bytes(raw).decode("utf-8")
        except UnicodeDecodeError:
            return None
    kept, after_space = [], True
    for c in raw:
        c = " " if _is_white_space(c) else c
        if _is_removed(c) or (c == " " and after_space):
            continue
        after_space = c == " "
        kept.append(c)
    del kept[DISPLAY_NAME_SCALARS:]
    while kept and kept[-1] in (" ", "\u200d"):
        kept.pop()
    return "".join(kept) or None


def _int_key(mapping, key):
    """The value under integer `key` of a msgpack map; None when there is none. A bool key is no integer."""
    for k, value in mapping.items():
        if type(k) is int and k == key:
            return value
    return None


def _display_name_of(fields):
    """The name a post's fields carry: None when they carry none, "" for "no name now", or the name."""
    retichat = _int_key(fields, FIELD_RETICHAT) if isinstance(fields, dict) else None
    if not isinstance(retichat, dict):
        return None
    value = _int_key(retichat, DISPLAY_NAME_KEY)
    if isinstance(value, str):
        value = value.encode("utf-8")
    if not isinstance(value, bytes):
        return None
    if not value:
        return ""
    return _clean_name(value)


# ── Posts ───────────────────────────────────────────────────────────────────

@dataclass
class PackedPost:
    """A post as `/channel/publish` sends it."""
    channel_hash: bytes
    post: bytes
    message: Optional[LXMF.LXMessage] = None    # an LXMF post's message, as LXMF packed it; None for a raw post

    @property
    def hash(self):
        return post_hash(self.channel_hash, self.post)


@dataclass
class DecodedPost:
    """A post as a reader sees it: delivered by a node (section 3.4), pulled (section 3.5), or unpacked."""
    kind: str                       # "lxmf" or "raw"
    channel_name: str
    channel_hash: bytes
    post: bytes                     # the post as the node holds it
    sender_pub: bytes               # the prelude's key: an LXMF post's poster; for a raw post, anybody's
    sender_identity: RNS.Identity   # an identity with that key alone
    payload: Optional[bytes] = None             # a raw post: the application's bytes
    message: Optional[LXMF.LXMessage] = None    # an LXMF post: the message, as LXMF unpacked it
    source_hash: Optional[bytes] = None         # an LXMF post: the poster's `lxmf.delivery` address
    signature_valid: Optional[bool] = None      # an LXMF post: True, since no other is unpacked
    display_name: Optional[str] = None          # an LXMF post: its name; "" for "no name now"

    @property
    def hash(self):
        """The post's hash, which a wake names it by (RFed.md 6.3)."""
        return post_hash(self.channel_hash, self.post)


def _seal(identity, sender, body):
    """`body` after the prelude with `sender`'s public key, encrypted to the channel's identity."""
    return identity.encrypt(PRELUDE_MAGIC + sender.get_public_key() + bytes(body))


def _name_field(display_name):
    """The value of key 0 for a name given to `pack_post`: empty bytes for "", the cleaned name otherwise."""
    if not display_name:
        return b""
    cleaned = _clean_name(display_name)
    if cleaned is None:
        raise ValueError(f"the display name {display_name!r} cleans to nothing; give \"\" to say there is none")
    return cleaned.encode("utf-8")


def pack_post(channel_name, sender, content=b"", title=b"", fields=None, display_name=None):
    """An LXMF post from `sender`, an RNS.Identity with its private key.

    `content` and `title` are bytes or str, `fields` LXMF's fields. With
    `display_name` the post carries the poster's Channel Display Name in
    Retichat's field (0xD1, key 0): "" says the poster has none now. LXMF makes
    and signs the message; it carries no LXMF stamp.
    """
    identity = channel_identity(channel_name)
    to = RNS.Destination(identity, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
    source = RNS.Destination(sender, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
    fields = dict(fields or {})
    if display_name is not None:
        retichat = dict(fields.get(FIELD_RETICHAT) or {})
        retichat[DISPLAY_NAME_KEY] = _name_field(display_name)
        fields[FIELD_RETICHAT] = retichat
    # The method changes nothing in the packed message. DIRECT makes LXMF encrypt nothing.
    message = LXMF.LXMessage(to, source, content, title, fields, desired_method=LXMF.LXMessage.DIRECT)
    message.pack()
    return PackedPost(identity.hash, _seal(identity, sender, message.packed[HASH_LENGTH:]), message)


def pack_raw_post(channel_name, sender, payload):
    """A raw post: `payload` after the prelude with `sender`'s public key. Nothing signs it."""
    identity = channel_identity(channel_name)
    return PackedPost(identity.hash, _seal(identity, sender, payload))


def _open(channel_name, post):
    """Decrypt a post and split its prelude off: (channel identity, sender's key, body)."""
    identity = channel_identity(channel_name)
    plain = identity.decrypt(bytes(post))
    if plain is None:
        raise ValueError(f"the post does not open with the key of channel {channel_name!r}")
    if len(plain) < PRELUDE_LENGTH or plain[:MAGIC_LENGTH] != PRELUDE_MAGIC:
        raise ValueError("the post does not start with the prelude: \"RTID\" and the poster's key")
    return identity, plain[MAGIC_LENGTH:PRELUDE_LENGTH], plain[PRELUDE_LENGTH:]


def _key_only(public_key):
    identity = RNS.Identity(create_keys=False)
    identity.load_public_key(public_key)
    return identity


def unpack_raw_post(channel_name, post):
    """Read a raw post. Raises ValueError when it does not open with the channel's key or has no prelude."""
    identity, sender_pub, payload = _open(channel_name, post)
    return DecodedPost("raw", channel_name, identity.hash, bytes(post), sender_pub, _key_only(sender_pub),
                       payload=payload)


def unpack_post(channel_name, post):
    """Read an LXMF post, checking the key binding and LXMF's signature. Raises ValueError for any
    post that fails one, and for one that is not an LXMF message."""
    identity, sender_pub, body = _open(channel_name, post)
    if len(body) < HASH_LENGTH + SIGNATURE_LENGTH:
        raise ValueError(f"the post's LXMF message is {len(body)} bytes, shorter than its source and signature")
    source_hash = body[:HASH_LENGTH]
    if _delivery_address(RNS.Identity.truncated_hash(sender_pub)) != source_hash:
        raise ValueError(f"the prelude's key does not produce the post's source {source_hash.hex()}")
    # Nothing of a post that is refused is remembered: the payload is read before the key is.
    try:
        payload = umsgpack.unpackb(body[HASH_LENGTH + SIGNATURE_LENGTH:])
    except Exception as error:
        raise ValueError(f"the post's LXMF payload is not msgpack: {error}") from None
    if not isinstance(payload, list) or len(payload) < 4:
        raise ValueError("the post's LXMF payload is not LXMF's [time, title, content, fields]")
    # LXMF checks the signature against the key Reticulum holds for the source. Reticulum is
    # handed the prelude's key only when it holds none, so an announce's app_data stays.
    # `_no_use`, as LXMF passes it when it unpacks: a look that counts as no use of the
    # address, and that needs no running Reticulum.
    if RNS.Identity.recall(source_hash, _no_use=True) is None:
        RNS.Identity.remember(None, source_hash, sender_pub)
    try:
        message = LXMF.LXMessage.unpack_from_bytes(_delivery_address(identity) + body, LXMF.LXMessage.PROPAGATED)
    except Exception as error:
        raise ValueError(f"LXMF could not unpack the post: {error}") from None
    if not message.signature_validated:
        raise ValueError(f"LXMF's signature over the post from {source_hash.hex()} does not hold")
    return DecodedPost("lxmf", channel_name, identity.hash, bytes(post), sender_pub, _key_only(sender_pub),
                       message=message, source_hash=source_hash, signature_valid=True,
                       display_name=_display_name_of(message.fields))
