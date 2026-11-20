"""A stand-in for a push bridge (RFed.md section 6.4), for the checks.

It is not a bridge: it holds no key of Apple's or Google's and talks to
neither. It runs as a child of tests/run.py (the `Bridge` of tests/device.py)
and speaks section 6.4 as written, on stock RNS:

    one address, rfed.push, announced at its start
    a device registers its push token on a link to that address, identified
      with its alias:      /register    [str token, str environment or nil]   [true]
                           /unregister  nil                                   [true]
    the token is filed under the wake address of the link's identity
    a request on a link with no identity is refused [false, "no_identity"]
    for each wake packet [wake address, id, encrypted wake] whose wake address
      it holds a token for, one push: here a line of JSON in the file `pushes`,
      with the token and, under the key "rfed", `id` as 32 hex characters and
      `wake` as base64, and `id` as its collapse id
    a wake for an address it does not know is dropped

It is joined to the rig, where the scripted devices are, and to the node, by
one TCP connection each. Nothing of RFed is in this program.

It speaks JSON lines (tests/harness.py): one command a line on stdin, one
event a line on stdout.

    events    ready        its rfed.push address, and the file its pushes go to
              registered   a token was filed under a wake address
              unregistered
              push         a push it wrote, as it stands in the file, and what the wake packet carried
              dropped      a wake packet it sent no push for, and why

    commands  announce, tokens
"""

import argparse
import base64
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import RNS
from RNS.vendor import umsgpack

import harness


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--name", required=True)
    p.add_argument("--rundir", required=True)
    p.add_argument("--ports", type=int, nargs="+", required=True, help="where the rig and the node listen, on 127.0.0.1")
    p.add_argument("--silent", action="store_true", help="announce nothing at the start")
    args = p.parse_args()

    events = harness.Events(args.name)
    folder = os.path.join(args.rundir, args.name)
    harness.write_rns_config(os.path.join(folder, "rns"), clients=[(f"to_{port}", port) for port in args.ports], loglevel=4)
    RNS.Reticulum(configdir=os.path.join(folder, "rns"))

    address = RNS.Destination(RNS.Identity(), RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "push")
    tokens = {}         # wake address -> (token, environment)
    pushes = os.path.join(folder, "pushes")
    open(pushes, "w").close()

    def register(path, data, request_id, link_id, remote_identity, requested_at):
        if remote_identity is None:
            return [False, "no_identity"]
        if not (type(data) is list and len(data) == 2 and type(data[0]) is str and (data[1] is None or type(data[1]) is str)):
            return [False, "invalid"]
        wake_address = RNS.Destination.hash(remote_identity, "rfed", "notify")
        tokens[wake_address] = tuple(data)
        events.emit("registered", address=wake_address, token=data[0], environment=data[1])
        return [True]

    def unregister(path, data, request_id, link_id, remote_identity, requested_at):
        if remote_identity is None:
            return [False, "no_identity"]
        if data is not None:
            return [False, "invalid"]
        wake_address = RNS.Destination.hash(remote_identity, "rfed", "notify")
        tokens.pop(wake_address, None)
        events.emit("unregistered", address=wake_address)
        return [True]

    address.register_request_handler("/register", register, allow=RNS.Destination.ALLOW_ALL)
    address.register_request_handler("/unregister", unregister, allow=RNS.Destination.ALLOW_ALL)

    def wake_packet(data, packet):
        """One wake packet (section 6.3): [ bin(16) wake address, bin(16) id, bin encrypted wake ]."""
        try:
            wake_address, id, wake = umsgpack.unpackb(data)
            well_formed = (type(wake_address) is bytes and len(wake_address) == 16 and type(id) is bytes and len(id) == 16
                           and type(wake) is bytes)
        except Exception:
            well_formed = False
        if not well_formed:
            events.emit("dropped", why="not a wake packet", bytes=len(data))
            return
        if wake_address not in tokens:
            events.emit("dropped", why="no token for the wake address", address=wake_address)
            return
        token, environment = tokens[wake_address]
        push = {"token": token, "environment": environment, "collapse_id": id.hex(),
                "payload": {"rfed": {"id": id.hex(), "wake": base64.b64encode(wake).decode("ascii")}}}
        with open(pushes, "a") as f:
            f.write(json.dumps(push) + "\n")
        # `data` is what the wake packet carried, as Reticulum decrypted it for this address,
        # and `packet.raw` the packet as it travelled: what the checks give as its size.
        events.emit("push", push=push, token=token, data=data, packet=len(packet.raw))
    address.set_packet_callback(wake_packet)

    def announce():
        address.announce()
        return True

    if not args.silent:
        announce()
    events.emit("ready", address=address.hash, pushes=pushes)
    harness.serve_commands(events, {"announce": announce,
                                    "tokens": lambda: {wake_address.hex(): list(filed) for wake_address, filed in tokens.items()}})
    os._exit(0)


if __name__ == "__main__":
    main()
