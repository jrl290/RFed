"""A stock LXMF propagation node, in a process of its own.

It runs as a child of tests/run.py (the `Peer` of tests/device.py): a
Reticulum instance joined to the node under test, and `LXMF.LXMRouter` as LXMF
publishes it, with its propagation node switched on. It is to the RFed node
what any other LXMF propagation node on the network is: the two find each
other by their announces, peer by LXMF's own autopeering, and sync their
messages both ways on LXMF's own schedule. Nothing of RFed is in this program.

A stock LXMF client (tests/outsider.py) joins it on a port of its own, and
sends through it and fetches from it.

It speaks JSON lines (tests/harness.py): one command a line on stdin, one
event a line on stdout.

    events    ready    its lxmf.propagation address

    commands  peered   wait until LXMF here has made the node at an address its peer
              handed   wait until LXMF here has handed that peer so many messages
              holds    whether LXMF's store here holds a message; with `within`, wait for it
"""

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import LXMF
import RNS

import harness


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--name", required=True)
    p.add_argument("--rundir", required=True)
    p.add_argument("--port", type=int, required=True, help="where the node under test listens for it, on 127.0.0.1")
    p.add_argument("--listen", type=int, required=True, help="where it listens for a stock LXMF client, on 127.0.0.1")
    args = p.parse_args()

    events = harness.Events(args.name)
    folder = os.path.join(args.rundir, args.name)
    harness.write_rns_config(os.path.join(folder, "rns"), servers=[("clients", args.listen)],
                             clients=[("to_node", args.port)], loglevel=4)
    RNS.Reticulum(configdir=os.path.join(folder, "rns"))

    # LXMF's defaults throughout, but for the stamp cost: 13 is the least LXMF lets a node ask, and
    # the stock client here makes its stamps on one core.
    router = LXMF.LXMRouter(identity=RNS.Identity(), storagepath=folder, propagation_cost=13)
    router.enable_propagation()         # LXMF announces lxmf.propagation by itself, 20 seconds from here

    # What the commands below read (`peers` and a peer's `outgoing`, `propagation_entries` and
    # `propagation_destination`) are attributes of LXMRouter and LXMPeer that LXMF does not
    # document. They are read, never written: they let the checks see what LXMF has done by itself.
    def wait(for_it, within):
        ends = time.time() + within
        while not for_it() and time.time() < ends:
            time.sleep(0.05)
        return bool(for_it())

    def peered(address, within):
        """Whether LXMF here has made the propagation node at `address` its peer, within `within` seconds."""
        address = bytes.fromhex(address)
        return wait(lambda: address in router.peers, within)

    def handed(address, count, within):
        """Whether LXMF here has handed its peer at `address` `count` messages in all, within `within` seconds:
        the count LXMF keeps of the messages it has transferred to a peer."""
        address = bytes.fromhex(address)
        return wait(lambda: address in router.peers and router.peers[address].outgoing >= count, within)

    def holds(transient_id, within=0.0):
        """Whether LXMF's store here holds the message LXMF knows by this id, within `within` seconds."""
        transient_id = bytes.fromhex(transient_id)
        return wait(lambda: transient_id in router.propagation_entries, within)

    events.emit("ready", address=router.propagation_destination.hash)
    harness.serve_commands(events, {"peered": peered, "handed": handed, "holds": holds})
    os._exit(0)


if __name__ == "__main__":
    main()
