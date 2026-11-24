"""A stock Reticulum instance that a program shares, for the checks.

A program can have Reticulum to itself, or join an instance that already runs
on its computer and holds the interfaces: a shared instance. Every other run
starts the node with a Reticulum of its own. This is the shared instance of
the one run that does not (`shared` of tests/run.py). It runs as a child of
the rig and is started with the Reticulum config folder that the node is then
started with too: it brings up that folder's interfaces, and the node finds it
running and joins it. Nothing of RFed is in this program, and it does nothing
else.

The config gives it an instance name and two ports of the run's own on
127.0.0.1, so that it meets no other Reticulum on the computer.

It speaks JSON lines (tests/harness.py): one command a line on stdin, one
event a line on stdout.

    events    ready      it is up, as a shared instance
    commands  path       whether its own table has a path to `address` now
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import RNS

import harness


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--name", required=True)
    p.add_argument("--config", required=True, help="the Reticulum config folder, which the node is started with too")
    args = p.parse_args()

    events = harness.Events(args.name)
    reticulum = RNS.Reticulum(configdir=args.config)
    if not reticulum.is_shared_instance:
        raise SystemExit("this Reticulum did not come up as a shared instance")
    events.emit("ready")
    harness.serve_commands(events, {"path": lambda address: RNS.Transport.has_path(bytes.fromhex(address))})
    os._exit(0)


if __name__ == "__main__":
    main()
