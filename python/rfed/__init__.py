"""The new-version RFed node (RFed.md), and a device's client for it, in Python on stock
Reticulum and LXMF.

Read the node's modules in this order:

    settings.py     section 10: the settings, the tiers, the fixed limits and lifetimes
    store.py        what a node keeps, and every statement that touches it
    node.py         section 2: the node, its addresses and its announce
    link.py         section 3: the link, the hello, requests, live delivery, pulling, forget me;
                    section 7: backup, the active and the silent registration
    channels.py     section 4: channels
    propagation.py  section 8: the LXMF propagation node, and what RFed does with what it takes in
    distros.py      section 5: Distros
    wakes.py        section 6: relays, and the wake a device is sent when it holds no link
    peers.py        section 9: node peer sync
    old.py          section 11: what a node still does for old-version nodes
    requestlog.py   not the standard's: the log of every device request, what an operator reads

The client is four modules of its own, and imports none of the node's:

    constants.py    the standard's names and numbers that a device uses
    channel.py      a channel's key and hash from its name, its posts, and their stamps (Channel.md, 4.2)
    client.py       sections 2 to 4: a device's session with one node
    blob.py         a raw post under the name rfed 0.2.0 gave it, for code written for 0.2.0
"""

__version__ = "1.0.1"
