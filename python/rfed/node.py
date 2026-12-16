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

At its start the node writes `status.json` in its folder, once: its name, its
identity and its three addresses, what it was built from, when it started, and
the interfaces Reticulum brought up. A reader learns there who the node is
without reading its log.
"""

import datetime
import json
import os
import platform
import threading
import time

import LXMF
import RNS
from RNS.vendor import umsgpack

from .channels import Channels
from .distros import Distros
from .link import Links
from .old import Old
from .peers import Peers
from .propagation import Propagation
from .settings import VERSION, Settings, SettingsError
from .store import Store
from .wakes import Wakes


def build():
    """What the node was built from: `rfed-python=<the commit's first 12 hex characters> rns=… lxmf=…
    python=…`. The image names its commit in RFED_PYTHON_COMMIT; elsewhere the commit is `local`."""
    commit = os.environ.get("RFED_PYTHON_COMMIT", "").strip().lower()
    if len(commit) < 12 or any(ch not in "0123456789abcdef" for ch in commit):
        commit = "local"
    return f"rfed-python={commit[:12]} rns={RNS.__version__} lxmf={LXMF.__version__} python={platform.python_version()}"


def interface_of(interface):
    """One interface Reticulum brought up from its config: its name there, its kind, and where it
    connects to or listens."""
    # UNDOCUMENTED attributes `name`, and `target_ip`, `target_port`, `bind_ip`, `bind_port` of the TCP
    # interfaces: Reticulum documents the settings of an interface, not the object it makes of them.
    if getattr(interface, "target_ip", None) is not None:
        target = f"{interface.target_ip}:{interface.target_port}"
    elif getattr(interface, "bind_ip", None) is not None:
        target = f"{interface.bind_ip}:{interface.bind_port}"
    else:
        target = None
    return {"name": getattr(interface, "name", str(interface)), "type": type(interface).__name__, "target": target}


# Reticulum's switches for its network stamps that `set_stamps` sets. UNDOCUMENTED: they are class
# attributes of `RNS.Transport`, which Reticulum's manual does not describe.
STAMP_SWITCHES = ("STAMPS_ENABLED", "STAMPS_ENFORCED", "LR_STAMPS_ENFORCED", "STAMP_DESTINATIONS")
# LXMF's rounds for the workblock of a peering key, now and in the old form, that `set_stamps` reads.
# UNDOCUMENTED: constants of `LXMF.LXStamper`, which LXMF reads each time it makes a key.
PEERING_ROUNDS = ("WORKBLOCK_EXPAND_ROUNDS_PEERING", "WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY")


# With --unstamped-too, how long after its stamped announce an address is announced without a stamp. A node on
# Reticulum 1.5 passes both on and keeps the one that was made last, which is the one its apps can read. Each
# of those nodes waits up to half a second before it passes an announce on, so after ten of them the second is
# still behind the first.
UNSTAMPED_AFTER = 30


def set_stamps(stamp_announces, take_unstamped, old_peering_keys):
    """Decide what Reticulum does with network stamps in this program: whether the node's announces
    carry one (--stamp-announces), and whether an announce, a path request or a link request that
    comes without one is taken in (--take-unstamped). And the form of the peering keys LXMF makes
    for the propagation nodes it offers messages to (--old-peering-keys).

    Called after Reticulum has read its config and before the node makes any address or LXMF's
    router. Reticulum's config, and the arguments it is started with, can only switch Reticulum's
    on, so what is set here holds. Raises SettingsError where this Reticulum or LXMF has one of
    them missing."""
    missing = []
    lacking = [f"RNS.Transport.{name}" for name in STAMP_SWITCHES if not hasattr(RNS.Transport, name)]
    if lacking:
        missing.append(f"Reticulum {RNS.__version__} has no {', '.join(lacking)}")
    lacking = [f"LXMF.LXStamper.{name}" for name in PEERING_ROUNDS if not hasattr(LXMF.LXStamper, name)]
    if lacking:
        missing.append(f"LXMF {LXMF.__version__} has no {', '.join(lacking)}")
    if missing:
        raise SettingsError(f"{' and '.join(missing)}, which the node sets for --stamp-announces, --take-unstamped and "
                            f"--old-peering-keys. It needs Reticulum 1.6.2 and LXMF 1.3.2 or later")
    # Look for a stamp on every announce and path request, and take a valid one off the end of an
    # announce's app_data before the node or LXMF reads it. Off, a stamped announce would reach
    # them with 18 bytes more in its app_data.
    RNS.Transport.STAMPS_ENABLED = True
    # Drop an announce or a path request without a valid stamp. Apps on Reticulum 1.5, which has no
    # stamps, and on the ports of it send all of theirs without one.
    RNS.Transport.STAMPS_ENFORCED = not take_unstamped
    # Refuse a link request whose key is not a stamp worth the address's link cost. The same apps
    # make their keys at random.
    RNS.Transport.LR_STAMPS_ENFORCED = not take_unstamped
    # Stamp the node's own announces: rfed.link, lxmf.propagation and rfed.node. Reticulum 1.5 takes
    # the stamp for part of the app_data, so an app that reads an announce's app_data as one msgpack
    # value that takes every byte reads nothing from a stamped one.
    RNS.Transport.STAMP_DESTINATIONS = stamp_announces
    # The node's path requests and link requests are stamped as Reticulum has them. Reticulum 1.5
    # reads a path request's address, instance and tag and nothing after them, where the stamp is,
    # and a link request's stamp is its key.
    RNS.log(f"Network stamps: the node's announces carry {'one' if stamp_announces else 'none'}, and an announce, "
            f"path request or link request without one is {'taken in' if take_unstamped else 'dropped'}", RNS.LOG_NOTICE)
    # LXMF 1.3 makes a peering key over the bare key material, and takes a key in either form. LXMF 1.1
    # and the old-version node (section 11) check only the old form, over a workblock of 25 rounds, and
    # refuse a key in the new one. LXMF keeps the key it made with its peer and makes no other when the
    # peer refuses it (LXMPeer.offer_response has no case for the refusal), so a node turns this on
    # before it first makes a key for such a peer.
    if old_peering_keys:
        LXMF.LXStamper.WORKBLOCK_EXPAND_ROUNDS_PEERING = LXMF.LXStamper.WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY
    RNS.log(f"LXMF's peering keys: made over a workblock of {LXMF.LXStamper.WORKBLOCK_EXPAND_ROUNDS_PEERING} rounds, "
            f"{'the old form, which LXMF 1.1 and the old-version node check' if old_peering_keys else 'which only LXMF 1.3 takes'}",
            RNS.LOG_NOTICE)


class Node:
    def __init__(self, folder, rnsconfig=None, verbosity=0, logfile=None, stamp_announces=True, take_unstamped=True,
                 old_peering_keys=False, unstamped_too=False):
        # In the order each part needs the one before it, each made only once the
        # one it needs is ready: settings, Reticulum and its interfaces, what
        # Reticulum does with stamps, the identity, what the node kept, the parts
        # of the standard, LXMF's propagation node, and last the address devices
        # link to. The first announce comes after all of it, in `run`. LXMF sets
        # signal handlers when its router is made, so a node is made in the
        # program's main thread.
        os.makedirs(folder, exist_ok=True)
        self.folder = folder
        self.settings = Settings.load(os.path.join(folder, "config"))
        if rnsconfig is not None and not os.path.isfile(os.path.join(rnsconfig, "config")):
            # Reticulum would write its own default config there and use it, and that one has an
            # AutoInterface, which reaches every computer on the local network.
            raise SettingsError(f"{rnsconfig} holds no Reticulum config (the file `config`). The node does not "
                                f"start without one: Reticulum would write its default config there, which has an "
                                f"AutoInterface")
        if logfile is not None:
            # UNDOCUMENTED: the module variable `RNS.logfile`, and Reticulum's argument `logdest`, with which
            # rnsd writes its log to a file. Reticulum then writes its own lines and the node's to `logfile`,
            # and moves the file to `logfile`.1 when it grows past 5 MB (RNS.LOG_MAXSIZE).
            RNS.logfile = logfile
            self.reticulum = RNS.Reticulum(configdir=rnsconfig, logdest=RNS.LOG_FILE)
        else:
            self.reticulum = RNS.Reticulum(configdir=rnsconfig)
        # The log level is the one Reticulum's own config sets, moved by -v and -q.
        RNS.loglevel = max(RNS.LOG_CRITICAL, min(RNS.LOG_EXTREME, RNS.loglevel + verbosity))
        set_stamps(stamp_announces, take_unstamped, old_peering_keys)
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
        self.unstamped_too = unstamped_too
        if unstamped_too:
            # Reticulum has read the two addresses' stamps from its storage, if it made them in an earlier run. From
            # here on it stamps no announce of its own, and neither does LXMF: an answer to a path request goes
            # without one, since the apps on Reticulum 1.5 can ask for nothing else. `_announce_stamped` sends the
            # others.
            RNS.Transport.STAMP_DESTINATIONS = False
            RNS.log(f"Each announce of the node goes out again without a stamp after {UNSTAMPED_AFTER} seconds", RNS.LOG_NOTICE)
        # Every announce of the address tells the same, one that answers a path
        # request too: Reticulum makes that one itself, with this app_data.
        self.destination.set_default_app_data(self.announce_data)
        self.links.open(self.destination)
        self.peers.open(self.destination)
        self.old = Old(self.identity, self.peers, self.links, self.store, self.settings, self.propagation)
        self.stopping = threading.Event()
        self.write_status()

    def write_status(self):
        """Write `status.json` in the node's folder, once, at the start. It is written beside its place
        and then moved there, so that a reader never finds half of it. Nothing writes it again until
        the next start."""
        # UNDOCUMENTED attribute `RNS.Transport.interfaces`: the interfaces Reticulum brought up. Its
        # documented stats (Reticulum.get_interface_stats) name an interface by a string of its own.
        status = {
            "node_name": self.settings.name,
            "identity": self.identity.hash.hex(),
            "destinations": {
                "rfed.link": self.destination.hash.hex(),
                "lxmf.propagation": RNS.Destination.hash(self.identity, "lxmf", "propagation").hex(),
                "rfed.node": RNS.Destination.hash(self.identity, "rfed", "node").hex(),
            },
            "build": build(),
            "started": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "interfaces": [interface_of(interface) for interface in RNS.Transport.interfaces],
        }
        path = os.path.join(self.folder, "status.json")
        with open(path + ".new", "w", encoding="utf-8") as f:
            json.dump(status, f, indent=2)
            f.write("\n")
        os.replace(path + ".new", path)
        RNS.log(f"Wrote {path}: {status['build']}", RNS.LOG_NOTICE)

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
        """Announce the link address, and the old address (section 11). With --unstamped-too the
        link address and `lxmf.propagation` are announced with a stamp first."""
        if self.unstamped_too and self._announce_stamped() and self.stopping.wait(UNSTAMPED_AFTER):
            return
        self.destination.announce()
        RNS.log(f"Announced {RNS.prettyhexrep(self.destination.hash)}", RNS.LOG_VERBOSE)
        self.old.announce()

    def _announce_stamped(self):
        """Announce `rfed.link` and `lxmf.propagation` with their stamps (--unstamped-too). False
        while they have none: `_make_stamps` makes them at the node's first start."""
        addresses = ((self.destination, self.announce_data()), self.propagation.announcement())
        # UNDOCUMENTED: `Destination.stamp`.
        if any(destination.stamp is None for destination, _ in addresses):
            return False
        for destination, app_data in addresses:
            # Reticulum reads the switch as it makes the announce. Another that it makes in the same millisecond, to
            # answer a path request, would carry a stamp too, and an app on Reticulum 1.5 then asks again later.
            RNS.Transport.STAMP_DESTINATIONS = True
            try:
                announce = destination.announce(app_data=app_data, send=False)
            finally:
                RNS.Transport.STAMP_DESTINATIONS = False
            announce.send()
        RNS.log("Announced with stamps", RNS.LOG_VERBOSE)
        return True

    def _make_stamps(self):
        """Make the stamps of `rfed.link` and `lxmf.propagation`, minutes of work that Reticulum
        keeps in its storage, and announce the two with them."""
        for destination, _ in ((self.destination, None), self.propagation.announcement()):
            # UNDOCUMENTED: `Destination._await_stamp`, with which Reticulum makes an address's stamp before its
            # first announce.
            destination._await_stamp()
        if not self.stopping.is_set():
            self.announce()
            self.propagation.announce()

    def run(self):
        """Announce at the start, then at every announce interval, until `stop`. A Distro's
        announce goes out at the start too, and again when its own time comes (section 5.2)."""
        RNS.log(f"RFed node {RNS.prettyhexrep(self.destination.hash)} is up", RNS.LOG_NOTICE)
        if self.settings.announce_at_start:
            self.announce()
        repeat = self.distros.repeat(every=self.settings.announce_at_start)
        if self.unstamped_too and None in (self.destination.stamp, self.propagation.announcement()[0].stamp):
            threading.Thread(target=self._make_stamps, daemon=True).start()
        # Rounds with the peers start once the node has announced itself: a peer
        # that does not list this node answers it only once it has heard that
        # announce (section 9.2).
        self.peers.start()
        # `lxmf.propagation` is announced as LXMF has it: by LXMF itself when
        # its propagation node goes on, and after that with the node's own
        # announces, as LXMF's daemon repeats it at its interval.
        interval = self.settings.announce_interval_minutes * 60
        due = time.monotonic() + interval
        while not self.stopping.wait(max(0, min(due, repeat) - time.monotonic())):
            if time.monotonic() >= due:
                self.announce()
                self.propagation.announce()
                due = time.monotonic() + interval
            repeat = self.distros.repeat()

    def stop(self):
        """Close the devices' links and those of the rounds that run, and end. The store
        needs no closing: each of its transactions is on disk when it ends, and one cut
        short was never answered. LXMF saves what it keeps by itself, as the program ends."""
        self.stopping.set()
        self.peers.stop()
        self.links.close_all()
        self.wakes.stop()
        RNS.log("RFed node stopped", RNS.LOG_NOTICE)
