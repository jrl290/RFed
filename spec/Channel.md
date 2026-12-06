# RFed channels: keys, posts and display names

This document holds the rules between clients for RFed channels: how a
channel's keys and hash come from its name, what a post holds and how a
reader checks it, the display name a post can carry, and how the devices of
one user share their channels. A node reads none of it. [RFed.md](RFed.md)
leaves these rules out (§1) and holds the requests that carry posts (§4).
In this repository, `python/rfed/channel.py` makes and reads posts as
sections 1 to 4 below say.

A section number alone (§2) is one of this document's. RFed.md's are
written "RFed.md §4".

## 1. A channel's keys and hash

A channel is a Reticulum identity made from its name:

    seed     = SHA-256(the name in UTF-8)
    identity = the Reticulum identity whose X25519 and Ed25519 private
               keys are both seed
    hash     = the identity's hash: the first 16 bytes of SHA-256 of
               its 64-byte public key

The name is the whole secret. Anyone who knows it can make the private
key, so anyone who knows a channel's name can read the channel's posts and
post to it. A node is given the hash and never the name, so it cannot read
a post.

The hash names the channel in every request (RFed.md §4), and a node
stores posts under it. It is not the channel's `lxmf.delivery` address,
which comes from the same identity: that address is what a post's LXMF
message is addressed to and signed over (§2), and it is never sent.

## 2. A post

A post is the `bin` that a device hands to `/channel/publish` and that a
node hands to the channel's subscribers (RFed.md §3.4, §3.5). It is
encrypted to the channel's identity, as Reticulum encrypts to any identity
(`RNS.Identity.encrypt`). Decrypted, it is:

    "RTID" (4 bytes) | the poster's public key (64 bytes) | body

The first two parts are the prelude. A post is one of two kinds. The users
of a channel agree on which kind its posts are; nothing in a post says.

- **An LXMF post.** The body is an LXMF message to the channel's
  `lxmf.delivery` address, as LXMF packs a message (destination, source,
  signature, payload), less the destination: every reader makes it from
  the name. So the body is the source (16 bytes), LXMF's signature (64
  bytes) and LXMF's msgpack payload `[timestamp, title, content, fields]`.
  The source is the poster's `lxmf.delivery` address, and LXMF signs the
  message as it signs any other. The message carries no LXMF stamp: a
  post has a stamp of its own (§4).
- **A raw post.** The body is the application's own bytes. Nothing signs
  them, and the prelude's key is whatever the poster put there.

### Reading an LXMF post

A reader decrypts the post with the channel's identity and drops it when it
does not decrypt or does not start with the prelude. It then checks, in
this order:

1. **The key binding.** The prelude's key must produce the message's
   source as an `lxmf.delivery` address. The reader checks this before it
   trusts or remembers the key. Anyone who knows a channel's name can post
   to it, so without this check a post could claim a contact's address and
   replace the key the reader holds for that contact.
2. **The signature.** LXMF's signature must hold, checked as LXMF checks
   any message: with the channel's `lxmf.delivery` address put back in
   front, against the source's key.

A post that fails either check is dropped, and its display name is not
taken.

## 3. The Channel Display Name

An LXMF post can carry the name its poster goes by in that channel, the
Channel Display Name. It goes in LXMF's fields, in the Retichat field
`0xD1`, a msgpack map, under key 0:

    fields = { 0xD1: { 0: name } }

`name` is the name in UTF-8, as a msgpack `bin`; a reader takes a `str`
too. An empty value says the poster has no name now, and the reader drops
the name it holds for that poster in that channel. A post without key 0
says nothing about the name, and a `0xD1` that is not a map is ignored.

A name is cleaned before it is sent, kept or shown:

1. Bytes that are not UTF-8 are no name.
2. Each of Unicode's White_Space characters becomes a space.
3. These are removed: U+0000 to U+001F, U+007F to U+009F, the
   bidirectional embeddings, overrides and isolates (U+202A to U+202E and
   U+2066 to U+2069), and U+200B, U+200E, U+200F, U+2060 and U+FEFF.
   U+200C and U+200D stay, since some scripts and emoji sequences need
   them.
4. A run of spaces becomes one space, and both ends are trimmed.
5. The name is cut to 64 Unicode scalar values, and spaces and U+200D
   left at its end are removed.
6. A name with nothing left is no name.

A poster that has a name includes it in a post when the name differs from
the one it last included in that channel, when a poster it had not seen
there has posted since then, or when it last included the name more than
24 hours earlier. The poster's own posting identities (§6) never count as
a poster it had not seen.

A reader takes the name only from a post that passed both checks of §2,
and keeps it for that channel and that poster. It is a name for that
channel only: it never becomes the poster's contact name, and where the
reader has a name of its own for the poster, that name comes first.

## 4. A post's stamp and hash

A post's stamp is made over the channel hash and the post, as RFed.md §4.2
says, at the cost the node's announce gives (RFed.md §2). A device in the
node's VIP tier has its cost from its hello's answer instead (RFed.md
§3.2). A device refused with `stamp_invalid` asks the network for the
node's announce before it stamps another post, since the cost may have
changed.

A post's hash is SHA-256(channel hash | post), and a device knows a post
by it. A wake names a post by its hash (RFed.md §6.3), and a node's id for
the post is the hash's first 16 bytes.

## 5. At a node

A device uses a channel at its node on the link it holds there, identified
as itself (RFed.md §3.1):

| To | it sends | RFed.md |
|---|---|---|
| be handed the channel's new posts | `/channel/subscribe [hash, wake]`. With `wake` true, the node wakes the device for a post it could not hand over | §4.1 |
| stop being handed them | `/channel/unsubscribe hash` | §4.1 |
| post | `/channel/publish [hash, post, stamp]` | §4.2 |
| fetch what waited for it | `/channel/pull hash`, a page at a time | §4.4 |

A post needs no subscription. While the device holds its link, the node
hands it each new post of the channels it is subscribed to as
`/channel/delivery [hash, post]` (RFed.md §3.4). The device answers
`[true]` once it has kept the post, `[false, "failed"]` when it cannot keep
it, and `[false, "invalid"]` when it cannot read it, a post that fails a
check of §2 among them. A post refused either way stays queued at the node
for the next pull.

The poster's own device is handed its post too, when it is subscribed
(RFed.md §4.3). A post can also reach a device more than once: pushed and
then pulled, or from the device's home node and from its backup node
(RFed.md §3.4). §6 says how a client tells.

## 6. A user's devices

### Who posts and who subscribes

A device that holds a Distro's key (RFed.md §5) posts as the Distro and
subscribes as itself. A device without one does both as itself.

| | Whose identity |
|---|---|
| A post: its source, the key in its prelude and its LXMF signature | the Distro's when the device holds one, otherwise the device's |
| The link a device subscribes, posts, pulls and is handed posts on | the device's |

Posting as the Distro gives readers one poster for all of the user's
devices, at the address the user gives contacts: a reader's own name for
that address labels the posts, a direct message to the poster reaches
every one of the user's devices, and each of those devices can tell a
sibling's post from a stranger's. Neither nodes nor readers need anything
more for it: a node never sees who signed a post, and the key binding
takes any identity whose key produces the source.

Subscribing as the device keeps the user's devices apart at the node. A
node keeps a subscriber's subscriptions, its queue and its wakes under the
identity on its link (RFed.md §3.5, §4, §6). Devices that shared one
identity there would take each other's posts: the node would hand each
post to one of them, the first to pull would take what the others had
missed, and every wake would go to one address. A node also refuses the
hello of a caller whose address is a Distro Address registered there
(`is_distro`, RFed.md §3.2).

### Own posts

A post is the user's own when its source is this device's `lxmf.delivery`
address, or that of the Distro the device holds now. Whichever of the
user's devices sent it, a client:

- shows it as the user's own post, with no poster's name. It came from a
  node, so it has the state an own post has once a node holds it: sent,
  never sending or failed. It is never shown as delivered either, since
  a post has no receipt from its readers;
- makes no notification for it;
- does not count it as a poster not seen before (§3), and makes no contact
  for its source;
- takes the display name it carries as its own only when that is the
  value this device would send: its own name, or an empty value while its
  own name is unset. A device never takes, and so never clears, a
  sibling's different name.

A device that gives up its Distro no longer holds it, so to that device
the Distro's later posts are another poster's.

An app that predates posting as the Distro signs its posts with its device
identity. To its siblings those posts are another poster's, as all of a
sibling's posts were before, and to it a sibling's posts are posts from
the Distro, not its own.

### Duplicates

A post's identity is its source and its LXMF timestamp in milliseconds. A
client keeps it with every post it stores, and drops a post whose identity
it already holds, after a restart or a page reload too: a check against
memory alone is not enough. A device's own post has the same identity once
a node holds it, so the node's copy of it, pushed or pulled, is dropped
against the stored post. Two of the user's devices that post in one channel
in the same millisecond make two posts with one identity, and the second is
taken for a copy of the first.

### A user's channels across their devices

When the user joins or leaves a channel on a device that holds a Distro,
the device tells the user's other devices with one LXMF message to the
Distro, sent by Distro Sync (RFed.md §5.5). LXMF's custom type field
(`0xFB`) holds `"rfed.distro.channel"`, and its custom data field (`0xFC`)
holds `[op, name, at_ms]`: `"join"` or `"leave"`, the channel's name, and
the time of the user's action in milliseconds. Each of the other devices
then subscribes or unsubscribes with its own link, so a node sees only
ordinary subscriptions. The message's full rules, who sends it and how a
device checks and applies it, are in `rust/SPEC.md` §17.12, under
"Membership message".

## 7. What protects a post

| Against | What answers it |
|---|---|
| A post under someone else's address | The key binding, checked before the key is kept, and then LXMF's signature (§2). A raw post has neither. |
| Spam | The post's stamp, which every node the post reaches checks at its own cost (RFed.md §4.2, §9.3) |
| Readers who do not know the name | Encryption to the channel's identity (§1). A node is given the hash alone. |
| The same post twice | The identity kept with every stored post (§6) |

## The old-version node

The old-version node (`rust/`) takes the same posts, at addresses of its
own and under older request names. Its record is this document as it was
at [v1.0.0](https://github.com/jrl290/RFed/blob/v1.0.0/spec/Channel.md),
with [Link.md](Link.md) and `rust/SPEC.md`.
