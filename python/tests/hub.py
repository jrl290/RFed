"""A stock Reticulum with its transport on: the apps' door to the test network.

Today's apps reach their node, and each other, through transport nodes. In
the test of the two kinds of node side by side (tests/side_by_side.py) this
is the one. The apps join its listener, and it joins the listener of today's
node. Both are on 127.0.0.1: it has no AutoInterface, no interface discovery
and no shared instance. Nothing of RFed is in this program, and it does
nothing but carry.

It runs as a child of the rig and speaks JSON lines (tests/harness.py): one
command a line on stdin, one event a line on stdout. Reticulum's own log goes
to the child's error output, which the rig keeps in a file.

    events    ready      it is up, with its transport on
    commands  told       what it has carried: each interface with the bytes it took and gave,
                         the paths in its table, and how many links pass through it
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import RNS

import harness

CONFIG = """# Written by RFed-python/tests/hub.py. Loopback only: no AutoInterface,
# no interface discovery, no shared instance.
[reticulum]
  enable_transport = Yes
  share_instance = No
  panic_on_interface_error = Yes
  discover_interfaces = No
  respond_to_probes = No

[logging]
  loglevel = {loglevel}

[stamps]
  destination_value = 8
  destination_cost = 8
  pr_value = 8
  pr_cost = 8
  lr_cost = 8

[interfaces]
  [[apps]]
    type = TCPServerInterface
    enabled = Yes
    listen_ip = 127.0.0.1
    listen_port = {apps}

  [[to_node]]
    type = TCPClientInterface
    enabled = Yes
    target_host = 127.0.0.1
    target_port = {node}
"""


def told(reticulum):
    """What Reticulum itself tells of what it carried, as `rnstatus` and `rnpath` read it."""
    stats = reticulum.get_interface_stats()
    return {"interfaces": [{"name": entry["name"], "took": entry["rxb"], "gave": entry["txb"], "up": entry["status"]}
                           for entry in stats["interfaces"]],
            "paths": [{"address": entry["hash"].hex(), "hops": entry["hops"], "by": entry["interface"]}
                      for entry in reticulum.get_path_table()],
            "links": reticulum.get_link_count()}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--name", default="hub")
    p.add_argument("--config", required=True, help="a Reticulum config folder of its own, which it writes")
    p.add_argument("--apps", type=int, required=True, help="the port on 127.0.0.1 that the apps join")
    p.add_argument("--node", type=int, required=True, help="the port on 127.0.0.1 where today's node listens")
    p.add_argument("--loglevel", type=int, default=5)
    p.add_argument("--takes-unstamped", action="store_true", help="pass on announces without a network stamp, as the house gateway does")
    args = p.parse_args()

    os.makedirs(args.config, exist_ok=True)
    with open(os.path.join(args.config, "config"), "w", encoding="utf-8") as f:
        f.write(CONFIG.format(loglevel=args.loglevel, apps=args.apps, node=args.node))
    events = harness.Events(args.name)
    reticulum = RNS.Reticulum(configdir=args.config)
    if not RNS.Reticulum.transport_enabled():
        raise SystemExit("this Reticulum did not come up with its transport on")
    if args.takes_unstamped:
        # Set once Reticulum has read its config, as the node sets it (rfed/node.py, set_stamps).
        # UNDOCUMENTED: a class attribute of RNS.Transport, which Reticulum 1.5 does not have.
        RNS.Transport.STAMPS_ENFORCED = False
    events.emit("ready")
    harness.serve_commands(events, {"told": lambda: told(reticulum)})
    os._exit(0)


if __name__ == "__main__":
    main()
