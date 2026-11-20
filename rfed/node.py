"""The node and its address (RFed.md section 2).

A node has one RFed address, for links: `rfed.link`, under the node's
identity. It is announced at the node's start and then at the announce
interval, with the app_data

    [ bin name, uint | nil cost, uint version, bool backup ]

The node's folder holds its settings (`config`, see settings.py), its identity
(`identity`) and its store (`rfed.db`). Reticulum and LXMF are used as they
are published: nothing of either is changed or copied.
"""

import os
import threading

import RNS
from RNS.vendor import umsgpack

from .channels import Channels
from .link import Links
from .settings import VERSION, Settings
from .store import Store


class Node:
    def __init__(self, folder, rnsconfig=None, verbosity=0):
        # In the order each part needs the one before it (DESIGN_PRINCIPLES.md
        # section 5): settings, Reticulum and its interfaces, the identity,
        # what the node kept, the address with its requests. The first
        # announce comes last, in `run`.
        os.makedirs(folder, exist_ok=True)
        self.settings = Settings.load(os.path.join(folder, "config"))
        self.reticulum = RNS.Reticulum(configdir=rnsconfig)
        # The log level is the one Reticulum's own config sets, moved by -v and -q.
        RNS.loglevel = max(RNS.LOG_CRITICAL, min(RNS.LOG_EXTREME, RNS.loglevel + verbosity))
        for section, key, where in self.settings.not_yet:
            RNS.log(f"Setting [{section}] {key} is not acted on yet: it belongs to {where}", RNS.LOG_WARNING)
        self.identity = self._identity(os.path.join(folder, "identity"))
        self.store = Store(os.path.join(folder, "rfed.db"), self.settings)
        self.destination = RNS.Destination(self.identity, RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "link")
        self.links = Links(self.destination, self.store, self.settings)
        self.channels = Channels(self.links, self.store, self.settings)
        # Sections 5 and 8 (stage 2): the LXMF propagation node and Distros.
        # Section 6 (stage 3): wakes. Section 9 (stage 5): node peer sync.
        self.links.refuse_the_rest()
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

    # Section 7 (stage 4): until backup is built, this node takes no backup
    # registrations, whatever its settings say. It announces so, and refuses
    # a silent hello with no_backup (link.py).
    takes_backup = False

    def announce_data(self):
        """[ bin name, uint | nil cost, uint version, bool backup ]

        `cost` is the stamp cost of a channel post in the default tier, nil
        when the node asks none. A device learns it here, as LXMF learns a
        stamp cost: from the announce.
        """
        cost = self.settings.default.stamp_cost
        return umsgpack.packb([self.settings.name.encode("utf-8"), cost if cost > 0 else None, VERSION, self.takes_backup])

    def announce(self):
        self.destination.announce(app_data=self.announce_data())
        RNS.log(f"Announced {RNS.prettyhexrep(self.destination.hash)}", RNS.LOG_VERBOSE)

    def run(self):
        """Announce at the start, then at every announce interval, until `stop`."""
        RNS.log(f"RFed node {RNS.prettyhexrep(self.destination.hash)} is up", RNS.LOG_NOTICE)
        if self.settings.announce_at_start:
            self.announce()
        while not self.stopping.wait(self.settings.announce_interval_minutes * 60):
            self.announce()

    def stop(self):
        """Close the devices' links and end. The store needs no closing: each of its
        transactions is on disk when it ends, and one cut short was never answered."""
        self.stopping.set()
        self.links.close_all()
        RNS.log("RFed node stopped", RNS.LOG_NOTICE)
