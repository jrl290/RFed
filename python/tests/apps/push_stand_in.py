"""A stand-in for a push bridge (RFed.md section 6.4) on a test network: it answers at the
`rfed.push` address of the identity it is given, as a bridge does, and sends nothing to Apple
or Google, whose keys it does not have.

A device registers its push token on a link, with `/register` or `/unregister`, and is
answered `[true]` as a bridge answers it. A node sends it wake packets, each of which
Reticulum proves, as at a bridge. It writes a line for each: for a token, the device's
identity, the wake address the token is filed under and the token's length (never the
token); for a wake, the wake address, the id a bridge would push, and the encrypted wake's
length.

It also answers at `fcm.unregister`, the old removal address of production's Google bridge.
Before an Android app of today first registers at `rfed.push`, it sends one packet there,
`{"subscriber_hash": <its Device Address>}`, and waits for Reticulum's proof of it (RFed.md
section 11). The bridge proves every packet at that address, and so does this program, which
writes a line for each and keeps nothing.

Production's bridges run on Reticulum 1.5, as the apps do: their announces carry no network
stamp, and they take path requests and link requests without one. This program does the same
on Reticulum 1.6.2, with the switches the node sets for --no-stamp-announces (rfed/node.py,
set_stamps).

    push_stand_in.py --identity FILE --rnsconfig FOLDER
"""

import argparse
import threading
import time

import RNS
from RNS.vendor import umsgpack


def say(text):
    now = time.time()
    print(f"{time.strftime('%H:%M:%S', time.localtime(now))}.{int(now * 1000) % 1000:03d} {text}", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--identity", required=True, help="the bridge's identity, in Reticulum's file form")
    p.add_argument("--rnsconfig", required=True, help="Reticulum's config folder")
    p.add_argument("--announce-minutes", type=float, default=360.0, help="between announces, after the one at the start "
                                                                         "(section 6.4: every 6 hours)")
    args = p.parse_args()

    RNS.Reticulum(configdir=args.rnsconfig)
    RNS.Transport.STAMPS_ENABLED = True
    RNS.Transport.STAMPS_ENFORCED = False
    RNS.Transport.LR_STAMPS_ENFORCED = False
    RNS.Transport.STAMP_DESTINATIONS = False

    identity = RNS.Identity.from_file(args.identity)
    push = RNS.Destination(identity, RNS.Destination.IN, RNS.Destination.SINGLE, "rfed", "push")
    push.set_proof_strategy(RNS.Destination.PROVE_ALL)

    def wake(data, packet):
        try:
            value = umsgpack.unpackb(data)
        except Exception:
            value = None
        if isinstance(value, list) and len(value) == 3 and all(isinstance(part, bytes) for part in value):
            say(f"wake for {value[0].hex()}, id {value[1].hex()}, {len(value[2])} bytes encrypted")
        else:
            say(f"a packet of another form, {len(data)} bytes")
    push.set_packet_callback(wake)

    def established(link):
        say(f"link {link.link_id.hex()} established")
        link.set_remote_identified_callback(lambda link, identity: say(f"link {link.link_id.hex()} identified as {identity.hash.hex()}"))
    push.set_link_established_callback(established)

    def register(path, data, request_id, link_id, remote_identity, requested_at):
        if remote_identity is None:
            say(f"{path} on link {link_id.hex()} with no identity: refused")
            return [False, "no_identity"]
        wake_address = RNS.Destination.hash(remote_identity, "rfed", "notify").hex()
        if path == "/unregister":
            say(f"/unregister from {remote_identity.hash.hex()} (wake address {wake_address})")
            return [True]
        if not (isinstance(data, list) and len(data) == 2 and isinstance(data[0], str) and (data[1] is None or isinstance(data[1], str))):
            say(f"/register from {remote_identity.hash.hex()} of another form: refused")
            return [False, "invalid"]
        say(f"/register from {remote_identity.hash.hex()}: a token of {len(data[0])} characters, environment {data[1]}, "
            f"filed under wake address {wake_address}")
        return [True]
    for path in ("/register", "/unregister"):
        push.register_request_handler(path, response_generator=register, allow=RNS.Destination.ALLOW_ALL)

    removal = RNS.Destination(identity, RNS.Destination.IN, RNS.Destination.SINGLE, "fcm", "unregister")
    removal.set_proof_strategy(RNS.Destination.PROVE_ALL)

    def removed(data, packet):
        try:
            value = umsgpack.unpackb(data)
        except Exception:
            value = None
        device = value.get("subscriber_hash") if isinstance(value, dict) else None
        if isinstance(device, bytes) and len(device) == 16:
            say(f"fcm.unregister: the old-form removal for {device.hex()}")
        else:
            say(f"fcm.unregister: a packet of another form, {len(data)} bytes")
    removal.set_packet_callback(removed)

    # The Google bridge announces fcm.unregister before rfed.push (tests/bridges.py, ADDRESSES).
    def announce():
        while True:
            for destination, name in ((removal, "fcm.unregister"), (push, "rfed.push")):
                destination.announce()
                say(f"announced {name} {destination.hash.hex()} (identity {identity.hash.hex()})")
            time.sleep(args.announce_minutes * 60)
    threading.Thread(target=announce, daemon=True).start()
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
