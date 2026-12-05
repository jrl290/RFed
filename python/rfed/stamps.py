"""What a stamp is worth (RFed.md sections 4.2, 5.5, 8 and 9).

A stamp is 32 bytes, and what it is worth is a whole number: the leading zero
bits of SHA-256(workblock | stamp). The workblock is made from the hash the
stamp is for:

    workblock(hash, rounds) = block 0 | block 1 | ... | block rounds-1
    block n = 256 bytes of HKDF-SHA256 (RFC 5869): input key material `hash`,
              salt SHA-256(hash | n) with n as msgpack writes an unsigned
              integer (one byte below 128), and no info
    workblock(hash, 0) = hash

    a post (4.2)                hash = SHA-256(channel | post), 16 rounds
    LXMF's propagation stamp    hash = SHA-256(message without its stamp),
                                worth the more of 1000 rounds (the form LXMF
                                1.1 makes, and today's apps) and 0 rounds (the
                                form LXMF 1.3 makes); LXMF 1.3 takes either

Both are LXMF's own stamps. The node works them out here, with Python's own
hashlib and hmac, rather than calling LXMF's stamper, which has no documented
calls and changed in LXMF 1.3: it moved into Reticulum, its stamp_value now
returns a fraction where LXMF 1.1 returned whole bits, and its propagation
stamp check reports the worth of whichever form passes the asked cost first,
so at a low cost a stamp of the 1000-round form comes back worth less than it
is. A node offers its peers each item with a whole worth (section 9.2), and
peers compare it with their own cost. Worked out here, a new LXMF or
Reticulum cannot change what a stamp is worth.
"""

import hashlib
import hmac

STAMP_BYTES = 32                # an LXMF stamp
POST_ROUNDS = 16                # the rounds of a post's workblock (section 4.2)
PROPAGATION_ROUNDS = 1000       # the rounds of a propagation stamp as LXMF 1.1 makes it
LXMF_OVERHEAD = 112             # an LXMF message's two addresses, signature, time and msgpack framing


# HMAC-SHA256 (RFC 2104) pads its key to SHA-256's block of 64 bytes and XORs it with
# 0x36 for the inner hash and 0x5C for the outer one; bytes.translate does the XOR.
_INNER = bytes(x ^ 0x36 for x in range(256))
_OUTER = bytes(x ^ 0x5C for x in range(256))
_EXPAND = [bytes([i]) for i in range(1, 9)]     # HKDF's expand: 8 steps of 32 bytes make a block


def _uint(n):
    """n as msgpack writes an unsigned integer below 65536."""
    if n < 0x80:
        return bytes([n])
    if n < 0x100:
        return b"\xcc" + bytes([n])
    return b"\xcd" + n.to_bytes(2, "big")


def workblock(hash, rounds):
    """`rounds` blocks of 256 bytes of HKDF-SHA256; `hash` itself for 0 rounds.

    A node makes one of 1000 rounds for every propagation stamp it checks, so
    each block's eight HMACs share one key schedule: the hash states of the
    padded key are made once and copied for each 32 bytes.
    """
    if rounds == 0:
        return hash
    sha256 = hashlib.sha256
    blocks = bytearray()
    for n in range(rounds):
        salt = sha256(hash + _uint(n)).digest()
        key = hmac.digest(salt, hash, "sha256") + bytes(32)       # HKDF's extract, padded to 64 bytes
        inner, outer = sha256(key.translate(_INNER)), sha256(key.translate(_OUTER))
        t = b""
        for step in _EXPAND:
            mac = inner.copy()
            mac.update(t + step)
            out = outer.copy()
            out.update(mac.digest())
            t = out.digest()
            blocks += t
    return bytes(blocks)


def worth(workblock, stamp):
    """The leading zero bits of SHA-256(workblock | stamp)."""
    return 256 - int.from_bytes(hashlib.sha256(workblock + stamp).digest(), "big").bit_length()


def post_worth(hash, stamp):
    """What a post's stamp is worth; `hash` is SHA-256(channel | post). 0 when there is no stamp."""
    if stamp is None:
        return 0
    return worth(workblock(hash, POST_ROUNDS), stamp)


def propagation_worth(data, stamp):
    """What LXMF's propagation stamp over `data` is worth: the more of its two forms.

    `data` is an LXMF message without its stamp, or for Distro Sync the mark
    and the message. None for data no longer than LXMF's overhead, which
    LXMF's own check never passes. The 1000-round form takes a workblock of
    256,000 bytes, as LXMF's own check of such a stamp does.
    """
    if len(data) <= LXMF_OVERHEAD:
        return None
    hash = hashlib.sha256(data).digest()
    return max(worth(hash, stamp), worth(workblock(hash, PROPAGATION_ROUNDS), stamp))
