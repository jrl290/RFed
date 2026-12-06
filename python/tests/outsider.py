"""A third Reticulum instance, joined to the node under test and to nothing else, or to each of
the nodes whose ports it is given.

It runs as a child of tests/run.py (the `Outsider` of tests/device.py) and
does what any stranger on the network can do: it hears announces, and it runs
a stock LXMF client, `LXMF.LXMRouter` as LXMF publishes it, that sends through
the node's `lxmf.propagation` and fetches from it. Nothing of RFed is in this
program.

It runs on the Reticulum and LXMF of the Python that starts it. Started by a
Python with Reticulum 1.5 and LXMF 1.1, it makes no network stamp, and it
stamps its messages for a propagation node in LXMF 1.1's form. On LXMF 1.3 it
stamps them in LXMF 1.3's newer form.

On Reticulum 1.6.2 it drops every announce that carries no network stamp,
and so never learns the key of an address announced without one, such as an
old-version node's. With --takes-unstamped it takes such announces in: its
Reticulum's RNS.Transport.STAMPS_ENFORCED is off, as the node's own
--take-unstamped has it. Reticulum's config has no setting for this. It then
stands for an LXMF 1.3 client whose Reticulum takes in announces without a
stamp, which can use an old-version node as its propagation node.

It speaks JSON lines (tests/harness.py): one command a line on stdin, one
event a line on stdout.

    events    ready      its own lxmf.delivery address, its public key, and the
                         versions of Reticulum and LXMF it runs on
              announce   every announce its Reticulum takes in
              sent       LXMF says a message was propagated: its transient id
              failed     LXMF says a message failed
              received   a message LXMF fetched and delivered to this client

    commands  use_node, send, fetch, has_path, ask_path, drop_path, known_key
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
    p.add_argument("--port", type=int, nargs="+", required=True, help="where the node listens for it, on 127.0.0.1; "
                                                                     "with more than one, where each node does")
    p.add_argument("--takes-unstamped", action="store_true", help="take in announces that carry no network stamp")
    args = p.parse_args()

    events = harness.Events(args.name)
    folder = os.path.join(args.rundir, args.name)
    clients = [("to_node", args.port[0])] + [(f"to_node_{n}", port) for n, port in enumerate(args.port[1:], 2)]
    harness.write_rns_config(os.path.join(folder, "rns"), clients=clients, loglevel=4)
    reticulum = RNS.Reticulum(configdir=os.path.join(folder, "rns"))
    if args.takes_unstamped:
        # Set once Reticulum has read its config, as the node sets it (rfed/node.py, set_stamps).
        # UNDOCUMENTED: a class attribute of RNS.Transport, which Reticulum 1.5 does not have.
        RNS.Transport.STAMPS_ENFORCED = False

    class Heard:
        aspect_filter = None        # every announce, whatever its address

        @staticmethod
        def received_announce(destination_hash, announced_identity, app_data):
            events.emit("announce", address=destination_hash, key=announced_identity.get_public_key(), app_data=app_data)
    RNS.Transport.register_announce_handler(Heard)

    # The stock LXMF client: one identity, and its lxmf.delivery address.
    identity = RNS.Identity()
    router = LXMF.LXMRouter(identity=identity, storagepath=folder)
    delivery = router.register_delivery_identity(identity, display_name=args.name)
    router.register_delivery_callback(lambda message: events.emit(
        "received", content=message.content.decode("utf-8"), source=message.source_hash,
        verified=bool(message.signature_validated)))

    def use_node(address):
        """Send through, and fetch from, the propagation node at `address`."""
        router.set_outbound_propagation_node(bytes.fromhex(address))
        return True

    def send(to, content, n, key=None):
        """One message for the lxmf.delivery address `to`, propagated. The recipient's key is the one
        this instance heard announced, or `key` for an address that has announced nothing."""
        if key is None:
            recipient = RNS.Identity.recall(bytes.fromhex(to))
            if recipient is None:
                raise RuntimeError(f"no announce of {to} was heard, so its key is not known")
        else:
            recipient = RNS.Identity(create_keys=False)
            recipient.load_public_key(bytes.fromhex(key))
        destination = RNS.Destination(recipient, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
        if destination.hash != bytes.fromhex(to):
            raise RuntimeError(f"the key does not belong to {to}")
        message = LXMF.LXMessage(destination, delivery, content, "from a stock LXMF client", desired_method=LXMF.LXMessage.PROPAGATED)
        message.register_delivery_callback(lambda m: events.emit("sent", n=n, transient_id=m.transient_id))
        message.register_failed_callback(lambda m: events.emit("failed", n=n))
        router.handle_outbound(message)
        return True

    def fetch(within=20.0):
        """Fetch this client's messages from the propagation node, as LXMF does it. Returns how many came."""
        router.request_messages_from_propagation_node(identity)
        ends = time.time() + within
        while router.propagation_transfer_state < LXMF.LXMRouter.PR_COMPLETE and time.time() < ends:
            time.sleep(0.05)
        if router.propagation_transfer_state != LXMF.LXMRouter.PR_COMPLETE:
            raise RuntimeError(f"LXMF's fetch ended in state {router.propagation_transfer_state:#x}")
        return router.propagation_transfer_last_result

    def has_path(address):
        return RNS.Transport.has_path(bytes.fromhex(address))

    def ask_path(address, within):
        """Ask the network for the path to an address, as `rnpath` does, and wait up to `within` seconds
        for Reticulum to take the answer in. Returns whether it holds a path then."""
        address = bytes.fromhex(address)
        RNS.Transport.request_path(address)
        ends = time.time() + within
        while not RNS.Transport.has_path(address) and time.time() < ends:
            time.sleep(0.05)
        return RNS.Transport.has_path(address)

    def drop_path(address, bound=15.0):
        """Forget the path to an address, as `rnpath -d` does. Returns once Reticulum holds none."""
        address = bytes.fromhex(address)
        reticulum.drop_path(address)
        ends = time.time() + bound
        while RNS.Transport.has_path(address) and time.time() < ends:
            time.sleep(0.05)
        if RNS.Transport.has_path(address):
            raise RuntimeError("Reticulum still holds the path")
        return True

    def known_key(address):
        """The public key Reticulum has learned for an address from its announce; None when it has heard none."""
        known = RNS.Identity.recall(bytes.fromhex(address))
        return known.get_public_key() if known is not None else None

    events.emit("ready", address=delivery.hash, key=identity.get_public_key(), versions=[RNS.__version__, LXMF.__version__],
                takes_unstamped=not getattr(RNS.Transport, "STAMPS_ENFORCED", False))
    harness.serve_commands(events, {"use_node": use_node, "send": send, "fetch": fetch, "has_path": has_path,
                                    "ask_path": ask_path, "drop_path": drop_path, "known_key": known_key})
    os._exit(0)


if __name__ == "__main__":
    main()
