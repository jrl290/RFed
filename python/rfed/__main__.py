"""Run a node:  python -m rfed [--config FOLDER] [--rnsconfig FOLDER] [--logfile FILE] [-v] [-q]
                              [--no-stamp-announces | --unstamped-too] [--no-take-unstamped] [--old-peering-keys]"""

import argparse
import os
import signal
import sys
import time

from . import __version__
from .node import Node
from .settings import SettingsError
from .store import StoreError


def main():
    parser = argparse.ArgumentParser(prog="rfed", description="An RFed node (RFed.md), on stock Reticulum and LXMF.")
    parser.add_argument("--config", default="~/.rfed-python", metavar="FOLDER",
                        help="the node's folder: its settings (the file `config`), its identity and its store (default %(default)s)")
    parser.add_argument("--rnsconfig", default=None, metavar="FOLDER",
                        help="Reticulum's config folder, which must hold its config (default: Reticulum's own choice)")
    parser.add_argument("--logfile", default=None, metavar="FILE",
                        help="write the log to FILE, as Reticulum writes its own: moved to FILE.1 past 5 MB "
                             "(default: the standard output)")
    # Reticulum's network stamps, and the form of LXMF's peering keys: node.py, set_stamps.
    parser.add_argument("--stamp-announces", action=argparse.BooleanOptionalAction, default=True,
                        help="stamp the node's announces, as Reticulum 1.6 does; apps on Reticulum 1.5 read a "
                             "stamped announce's app_data with the stamp in it (default: yes)")
    parser.add_argument("--unstamped-too", action="store_true",
                        help="announce the node a second time, 30 seconds later, without a stamp, for apps on Reticulum "
                             "1.5; Reticulum 1.6 drops that one and keeps the first")
    parser.add_argument("--take-unstamped", action=argparse.BooleanOptionalAction, default=True,
                        help="take in an announce, a path request or a link request that comes without a stamp, as "
                             "apps on Reticulum 1.5 send them; Reticulum 1.6 drops them (default: yes)")
    parser.add_argument("--old-peering-keys", action=argparse.BooleanOptionalAction, default=False,
                        help="make LXMF's peering keys in the old form, of 25 rounds, which LXMF 1.1 and the old-version "
                             "node check; LXMF 1.3 makes them in a form only it takes (default: no)")
    parser.add_argument("-v", "--verbose", action="count", default=0, help="log more")
    parser.add_argument("-q", "--quiet", action="count", default=0, help="log less")
    parser.add_argument("--version", action="version", version=f"rfed {__version__}")
    args = parser.parse_args()
    if args.unstamped_too and not args.stamp_announces:
        parser.error("--unstamped-too announces with a stamp first, and --no-stamp-announces says not to")

    try:
        node = Node(os.path.expanduser(args.config), args.rnsconfig, verbosity=args.verbose - args.quiet, logfile=args.logfile,
                    stamp_announces=args.stamp_announces, take_unstamped=args.take_unstamped,
                    old_peering_keys=args.old_peering_keys, unstamped_too=args.unstamped_too)
    except (SettingsError, StoreError) as error:
        if args.logfile is not None:
            # The reason goes to the log file too, where the node's lines are looked for.
            with open(args.logfile, "a", encoding="utf-8") as f:
                f.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [Critical] rfed: {error}\n")
        sys.exit(f"rfed: {error}")

    # Reticulum set its own handlers when it started; these replace them, so
    # that a stop closes the devices' links before Reticulum goes down.
    for number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(number, lambda *_: node.stopping.set())
    node.run()
    node.stop()


if __name__ == "__main__":
    main()
