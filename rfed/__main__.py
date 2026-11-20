"""Run a node:  python -m rfed [--config FOLDER] [--rnsconfig FOLDER] [-v] [-q]"""

import argparse
import os
import signal
import sys

from . import __version__
from .node import Node
from .settings import SettingsError
from .store import StoreError


def main():
    parser = argparse.ArgumentParser(prog="rfed", description="An RFed node (RFed.md), on stock Reticulum and LXMF.")
    parser.add_argument("--config", default="~/.rfed-python", metavar="FOLDER",
                        help="the node's folder: its settings (the file `config`), its identity and its store (default %(default)s)")
    parser.add_argument("--rnsconfig", default=None, metavar="FOLDER",
                        help="Reticulum's config folder (default: Reticulum's own choice)")
    parser.add_argument("-v", "--verbose", action="count", default=0, help="log more")
    parser.add_argument("-q", "--quiet", action="count", default=0, help="log less")
    parser.add_argument("--version", action="version", version=f"rfed {__version__}")
    args = parser.parse_args()

    try:
        node = Node(os.path.expanduser(args.config), args.rnsconfig, verbosity=args.verbose - args.quiet)
    except (SettingsError, StoreError) as error:
        sys.exit(f"rfed: {error}")

    # Reticulum set its own handlers when it started; these replace them, so
    # that a stop closes the devices' links before Reticulum goes down.
    for number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(number, lambda *_: node.stopping.set())
    node.run()
    node.stop()


if __name__ == "__main__":
    main()
