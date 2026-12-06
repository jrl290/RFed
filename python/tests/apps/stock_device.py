"""A stock device on the rig of tests/apps/rig.sh: Reticulum and LXMF as published, at their own
settings, with one LXMF identity, joined to the gateway's listener for devices. Nothing of RFed
is in it. On Reticulum 1.6.2 it stamps its announces, path requests and link requests, and
drops announces and path requests that come without a stamp, as every such device does.

`serve` runs the device and takes commands on a control port on 127.0.0.1, one JSON line a
command; `say` sends one and prints the answer:

    stock_device.py serve --folder F --gateway 47330 --propagation-node <hash> [--control 47339]
    stock_device.py say status
    stock_device.py say announce
    stock_device.py say known to=<lxmf.delivery address>     whether its key and a path are known,
                                                             and how many announces were dropped
    stock_device.py say ask to=<address> bound=15            ask for a path, wait for it
    stock_device.py say send to=<address> text=hello method=direct|propagated
    stock_device.py say fetch                                fetch from its propagation node
    stock_device.py say received
    stock_device.py say remember to=<address> key=<public key, 128 hex>
                                                             take a key by hand, as no stock device does

It writes each event, with the time, to its output: what it sent and what became of it, and
each message it received, with its sender and whether the signature was checked.
"""

import argparse
import json
import os
import socket
import threading
import time

import LXMF
import RNS


def say(text):
    now = time.time()
    print(f"{time.strftime('%H:%M:%S', time.localtime(now))}.{int(now * 1000) % 1000:03d} {text}", flush=True)


STATES = {getattr(LXMF.LXMessage, name): name for name in ("GENERATING", "OUTBOUND", "SENDING", "SENT", "DELIVERED",
                                                           "REJECTED", "CANCELLED", "FAILED")}


def serve(args):
    os.makedirs(os.path.join(args.folder, "rns"), exist_ok=True)
    with open(os.path.join(args.folder, "rns", "config"), "w") as f:
        f.write(f"""# A stock device: Reticulum's own settings, but for one interface, to the rig's gateway.
[reticulum]
  enable_transport = No
  share_instance = No
  panic_on_interface_error = No
  discover_interfaces = No

[logging]
  loglevel = 5

[interfaces]
  [[Gateway]]
    type = TCPClientInterface
    enabled = Yes
    target_host = 127.0.0.1
    target_port = {args.gateway}
""")
    RNS.Reticulum(configdir=os.path.join(args.folder, "rns"))
    path = os.path.join(args.folder, "identity")
    identity = RNS.Identity.from_file(path) if os.path.isfile(path) else RNS.Identity()
    identity.to_file(path)
    router = LXMF.LXMRouter(identity=identity, storagepath=os.path.join(args.folder, "lxmf"))
    delivery = router.register_delivery_identity(identity, display_name=args.name)
    router.set_outbound_propagation_node(bytes.fromhex(args.propagation_node))
    received = []

    def arrived(message):
        entry = {"t": time.time(), "from": message.source_hash.hex(), "text": message.content_as_string(),
                 "signature checked": bool(message.signature_validated), "method": message.method}
        received.append(entry)
        say(f"received from {entry['from']}: {entry['text']!r} (signature checked: {entry['signature checked']}, method {message.method})")
    router.register_delivery_callback(arrived)
    say(f"stock device up: lxmf.delivery {delivery.hash.hex()}, identity {identity.hash.hex()}, Reticulum {RNS.__version__}, "
        f"LXMF {LXMF.__version__}, propagation node {args.propagation_node}")

    def status():
        return {"lxmf.delivery": delivery.hash.hex(), "identity": identity.hash.hex(), "propagation node": args.propagation_node,
                "versions": [RNS.__version__, LXMF.__version__], "received": len(received)}

    def announce():
        delivery.announce()
        say("announced lxmf.delivery")
        return True

    def known(to):
        to = bytes.fromhex(to)
        # Reticulum's count of the announces it dropped. On 1.6.2 an announce without a network
        # stamp is one of them, path responses included, and its key is not taken.
        return {"key known": RNS.Identity.recall(to) is not None, "path": RNS.Transport.has_path(to),
                "hops": RNS.Transport.hops_to(to) if RNS.Transport.has_path(to) else None,
                "announces dropped": RNS.Transport.filtered_arxc}

    def remember(to, key):
        # No stock device does this: it takes a key only from an announce, and on 1.6.2 only from
        # one with a network stamp. It is a probe of what follows once the key is known.
        public_key = bytes.fromhex(key)
        identity = RNS.Identity(create_keys=False)
        identity.load_public_key(public_key)
        if RNS.Destination.hash(identity, "lxmf", "delivery").hex() != to:
            return {"taken": False, "why": "the key is not the key of that lxmf.delivery address"}
        RNS.Identity.remember(RNS.Identity.full_hash(public_key), bytes.fromhex(to), public_key)
        say(f"took the key of {to} by hand, as no stock device does")
        return {"taken": True}

    def ask(to, bound="15"):
        address = bytes.fromhex(to)
        RNS.Transport.request_path(address)
        ends = time.time() + float(bound)
        while not RNS.Transport.has_path(address) and time.time() < ends:
            time.sleep(0.1)
        return known(to)

    def send(to, text, method="direct"):
        recipient = RNS.Identity.recall(bytes.fromhex(to))
        if recipient is None:
            say(f"not sent to {to}: its key is not known (no announce of it was taken)")
            return {"sent": False, "why": "its key is not known: no announce of it was taken"}
        destination = RNS.Destination(recipient, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
        desired = LXMF.LXMessage.PROPAGATED if method == "propagated" else LXMF.LXMessage.DIRECT
        message = LXMF.LXMessage(destination, delivery, text, "", desired_method=desired)
        message.try_propagation_on_fail = False
        message.register_delivery_callback(lambda m: say(f"{text!r} to {to}: {STATES.get(m.state, m.state)}"))
        message.register_failed_callback(lambda m: say(f"{text!r} to {to}: {STATES.get(m.state, m.state)}"))
        router.handle_outbound(message)
        say(f"handed LXMF {text!r} for {to}, {method}")
        return {"sent": True}

    def fetch(bound="30"):
        router.request_messages_from_propagation_node(identity)
        ends = time.time() + float(bound)
        while router.propagation_transfer_state < LXMF.LXMRouter.PR_COMPLETE and time.time() < ends:
            time.sleep(0.1)
        state, result = router.propagation_transfer_state, router.propagation_transfer_last_result
        say(f"fetch ended in state {state:#x}, {result} message(s)")
        return {"state": hex(state), "messages": result}

    commands = {"status": status, "announce": announce, "known": known, "ask": ask, "send": send, "fetch": fetch,
                "received": lambda: received, "remember": remember}

    def answer(connection):
        with connection, connection.makefile("rw", encoding="utf-8") as stream:
            asked = json.loads(stream.readline())
            name = asked.pop("command")
            try:
                reply = {"ok": True, "answer": commands[name](**asked)}
            except Exception as e:
                reply = {"ok": False, "error": f"{type(e).__name__}: {e}"}
            stream.write(json.dumps(reply, default=lambda o: o.hex() if isinstance(o, bytes) else repr(o)) + "\n")
            stream.flush()

    listener = socket.create_server(("127.0.0.1", args.control))
    while True:
        connection, _ = listener.accept()
        threading.Thread(target=answer, args=(connection,), daemon=True).start()


def ask_device(args):
    asked = {"command": args.command}
    for pair in args.fields:
        key, _, value = pair.partition("=")
        asked[key] = value
    with socket.create_connection(("127.0.0.1", args.control)) as connection, connection.makefile("rw", encoding="utf-8") as stream:
        stream.write(json.dumps(asked) + "\n")
        stream.flush()
        reply = json.loads(stream.readline())
    print(json.dumps(reply.get("answer") if reply.get("ok") else reply, indent=1, ensure_ascii=False))
    return 0 if reply.get("ok") else 1


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--control", type=int, default=47339, help="the control port, on 127.0.0.1")
    sub = p.add_subparsers(dest="what", required=True)
    s = sub.add_parser("serve")
    s.add_argument("--folder", required=True)
    s.add_argument("--gateway", type=int, required=True, help="the gateway's listener for devices, on 127.0.0.1")
    s.add_argument("--propagation-node", required=True, help="the lxmf.propagation address it sends through and fetches from")
    s.add_argument("--name", default="stock")
    q = sub.add_parser("say")
    q.add_argument("command")
    q.add_argument("fields", nargs="*", help="name=value")
    args = p.parse_args()
    raise SystemExit(serve(args) if args.what == "serve" else ask_device(args))


if __name__ == "__main__":
    main()
