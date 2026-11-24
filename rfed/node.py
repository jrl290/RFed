"""The node and its addresses (RFed.md section 2).

A node has one RFed address, for links: `rfed.link`, under the node's
identity. It is announced at the node's start and then at the announce
interval, with the app_data

    [ bin name, uint | nil cost, uint version, bool backup ]

Its second address is `lxmf.propagation`, as stock LXMF has it, under the
same identity (propagation.py). While old-version nodes exist it also keeps
their address, `rfed.node` (old.py, section 11).

The node's folder holds its settings (`config`, see settings.py), its identity
(`identity`), its store (`rfed.db`) and what LXMF keeps (`lxmf/`). Reticulum
and LXMF are used as they are published: nothing of either is changed or
copied.
"""

import os
import threading

import RNS
from RNS.vendor import umsgpack

from .channels import Channels
from .distros import Distros
from .link import Links
from .old import Old
from .peers import Peers
from .propagation import Propagation
from .settings import VERSION, Settings
from .store import Store
from .wakes import Wakes


class Node:
    def __init__(self, folder, rnsconfig=None, verbosity=0):
        # In the order each part needs the one before it (DESIGN_PRINCIPLES.md
        # section 5): settings, Reticulum and its interfaces, the identity,
        # what the node kept, the parts of the standard, LXMF's propagation
        # node, and last the address devices link to. The first announce
        # comes after all of it, in `run`. LXMF sets signal handlers when its
        # router is made, so a node is made in the program's main thread.
        os.makedirs(folder, exist_ok=True)
        self.settings = Settings.load(os.path.join(folder, "config"))
        self.reticulum = RNS.Reticulum(configdir=rnsconfig)
        # The log level is the one Reticulum's own config sets, moved by -v and -q.
        RNS.loglevel = max(RNS.LOG_CRITICAL, min(RNS.LOG_EXTREME, RNS.loglevel + verbosity))
        self.identity = self._identity(os.path.join(folder, "identity"))
        self.store = Store(os.path.join(folder, "rfed.db"), self.settings)
        self.links = Links(self.store, self.settings)
        self.channels = Channels(self.links, self.store, self.settings)
        self.propagation = Propagation(self.identity, folder, self.links, self.store, self.settings)
        self.distros = Distros(self.links, self.store, self.settings, self.propagation)
        self.wakes = Wakes(self.identity, self.links, self.store, self.settings)
        self.peers = Peers(self.identity, self.links, self.store, self.settings, self.channels, self.distros, self.propagation)
        # LXMF takes messages in once RFed is ready for what it takes in
        # (section 8), and devices are answered once LXMF can be asked.
        self.propagation.start()
        self.destination = RNS.Destination(self.identity, RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "link")
        # Every announce of the address tells the same, one that answers a path
        # request too: Reticulum makes that one itself, with this app_data.
        self.destination.set_default_app_data(self.announce_data)
        self.links.open(self.destination)
        self.peers.open(self.destination)
        self.old = Old(self.identity, self.peers, self.links, self.store, self.settings, self.propagation)
        self.stopping = threading.Event()

    @staticmethod
    def _identity(path):
        if os.path.exists(path):
            identity = RNS.Identity.from_file(path)
            if identity is None:
                raise SystemExit(f"{path} does not hold a Reticulum identity")
            return identity
        identity = RNS.Identity()
        identity.to_file(path)
        return identity

    @property
    def takes_backup(self):
        """Whether the node takes backup registrations (section 7.1): what `[node] backup` says.
        Its announce says the same, and a node that takes none refuses a silent hello with
        no_backup (link.py)."""
        return self.settings.backup

    def announce_data(self):
        """[ bin name, uint | nil cost, uint version, bool backup ]

        `cost` is the stamp cost of a channel post in the default tier, nil
        when the node asks none. A device learns it here, as LXMF learns a
        stamp cost: from the announce.
        """
        cost = self.settings.default.stamp_cost
        return umsgpack.packb([self.settings.name.encode("utf-8"), cost if cost > 0 else None, VERSION, self.takes_backup])

    def announce(self):
        """Announce the link address, send every Distro's announce the node keeps again (section
        5.2), and announce the old address (section 11)."""
        self.destination.announce()
        RNS.log(f"Announced {RNS.prettyhexrep(self.destination.hash)}", RNS.LOG_VERBOSE)
        self.distros.announce_all()
        self.old.announce()

    def run(self):
        """Announce at the start, then at every announce interval, until `stop`."""
        RNS.log(f"RFed node {RNS.prettyhexrep(self.destination.hash)} is up", RNS.LOG_NOTICE)
        if self.settings.announce_at_start:
            self.announce()
        # Rounds with the peers start once the node has announced itself: a peer
        # that does not list this node answers it only once it has heard that
        # announce (section 9.2).
        self.peers.start()
        # `lxmf.propagation` is announced as LXMF has it: by LXMF itself when
        # its propagation node goes on, and after that with the node's own
        # announces, as LXMF's daemon repeats it at its interval.
        while not self.stopping.wait(self.settings.announce_interval_minutes * 60):
            self.announce()
            self.propagation.announce()

    def stop(self):
        """Close the devices' links and those of the rounds that run, and end. The store
        needs no closing: each of its transactions is on disk when it ends, and one cut
        short was never answered. LXMF saves what it keeps by itself, as the program ends."""
        self.stopping.set()
        self.peers.stop()
        self.links.close_all()
        self.wakes.stop()
        RNS.log("RFed node stopped", RNS.LOG_NOTICE)
