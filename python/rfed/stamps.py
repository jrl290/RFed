"""What a stamp is worth (RFed.md sections 4.2, 5.5, 8 and 9).

A stamp is 32 bytes, and what it is worth is a whole number: the leading zero
bits of SHA-256(workblock | stamp). The workblock is made from the hash the
stamp is for:

    a post (4.2)                hash = SHA-256(channel | post), 16 rounds
    LXMF's propagation stamp    hash = SHA-256(message without its stamp),
                                worth the more of its two forms: 1000 rounds
                                (the form LXMF 1.1.1 makes, and today's apps)
                                and the hash itself as the workblock (the form
                                LXMF 1.3.2 makes); LXMF 1.3.2 takes either

LXMF's stamper makes each workblock and weighs each stamp. Its `stamp_value`
gives whole bits in LXMF 1.1.1 and 256ths of a bit in LXMF 1.3.2, rounded
down, so its whole part is the leading zero bits in both. The node keeps the
whole part: it offers its peers each item with a whole worth (section 9.2),
and peers compare that with their own cost.

The worth that LXMF's own propagation stamp check reports is not used. In
LXMF 1.3.2 that check tries the newer form first and reports the worth of
whichever form passes the cost it was asked, so at a low cost a stamp of the
1000-round form comes back worth less than it is.

UNDOCUMENTED: LXMF documents no way to weigh a stamp. The node calls
`LXStamper.stamp_workblock` and `LXStamper.stamp_value`, and takes the
constants `LXStamper.STAMP_SIZE` and `LXMessage.LXMF_OVERHEAD`. LXMF 1.1.1
and 1.3.2 have each of them.
"""

import math

import LXMF
import RNS
from LXMF import LXStamper

STAMP_BYTES = LXStamper.STAMP_SIZE              # an LXMF stamp
LXMF_OVERHEAD = LXMF.LXMessage.LXMF_OVERHEAD    # an LXMF message's two addresses, signature, time and msgpack framing
POST_ROUNDS = 16                # the rounds of a post's workblock (section 4.2)
# The rounds of a propagation stamp's 1000-round form. LXMF 1.1.1 names them
# WORKBLOCK_EXPAND_ROUNDS_PN; LXMF 1.3.2 gives that name 0, its newer form, and
# calls 1000 WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY, so no name of LXMF's is 1000 in both.
PROPAGATION_ROUNDS = 1000


def _worth(workblock, stamp):
    """The leading zero bits of SHA-256(workblock | stamp): the whole part of what LXMF gives."""
    return math.floor(LXStamper.stamp_value(workblock, stamp))


def post_worth(hash, stamp):
    """What a post's stamp is worth; `hash` is SHA-256(channel | post). 0 when there is no stamp."""
    if stamp is None:
        return 0
    return _worth(LXStamper.stamp_workblock(hash, expand_rounds=POST_ROUNDS), stamp)


def propagation_worth(data, stamp):
    """What LXMF's propagation stamp over `data` is worth: the more of its two forms.

    `data` is an LXMF message without its stamp, or for Distro Sync the mark
    and the message. None for data no longer than LXMF's overhead, which
    LXMF's own check never passes. The 1000-round form takes a workblock of
    256,000 bytes, as LXMF's own check of such a stamp does. The newer form's
    workblock is the hash itself, which is what LXMF 1.3.2's `stamp_workblock`
    returns with `no_expand`. It is passed as it is because LXMF 1.1.1 has no
    `no_expand`, and for 0 rounds makes an empty workblock.
    """
    if len(data) <= LXMF_OVERHEAD:
        return None
    hash = RNS.Identity.full_hash(data)
    return max(_worth(hash, stamp),
               _worth(LXStamper.stamp_workblock(hash, expand_rounds=PROPAGATION_ROUNDS), stamp))
