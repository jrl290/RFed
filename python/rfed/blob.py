"""A raw post as `rfed` 0.2.0 made one, kept for code written for 0.2.0.

`wrap_raw_channel_message` is `channel.pack_raw_post` under the name 0.2.0
gave it, taking the channel's identity where `pack_raw_post` takes its name.
It warns with DeprecationWarning, and goes in the next major version.
"""

from dataclasses import dataclass

from . import _deprecation
from .channel import _delivery_address, _seal


@dataclass(frozen=True)
class ChannelPost:
    """A post made for a channel. `inner_blob` is the post: what `/channel/publish` sends, and what a node keeps."""
    channel_hash: bytes
    channel_delivery_hash: bytes    # the channel's `lxmf.delivery` address
    inner_blob: bytes


def wrap_raw_channel_message(*, channel_identity, sender_identity, payload):
    """A raw post of `payload` from `sender_identity`, to the channel whose identity is `channel_identity`."""
    _deprecation.renamed("rfed.blob.wrap_raw_channel_message", "rfed.channel.pack_raw_post")
    return ChannelPost(channel_identity.hash, _delivery_address(channel_identity),
                       _seal(channel_identity, sender_identity, payload))
