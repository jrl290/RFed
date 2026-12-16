"""The node as the image runs it on the NAS (deploy/NAS.md), privately, on 127.0.0.1 alone.

    python tests/nas_dry_run.py --old-node PATH --commit SHA [--base-port N]

It runs the node of this checkout as the image's entrypoint does, with the options that container
rfed-python has,

    python -m rfed --config DATA --rnsconfig DATA/reticulum --logfile DATA/rfed.log --unstamped-too --old-peering-keys

with RFED_PYTHON_COMMIT set to SHA, as the image sets it, and with DATA a copy of deploy/nas/ under
the run's folder, changed in two places and no other:

    - the interface `Gateway LAN` connects to a stock Reticulum with its transport on, on
      127.0.0.1 (tests/hub.py), in the place of the house gateway at 192.168.2.1:4243;
    - `static_peers` names the `rfed.node` address of a stand-in for today's node: the program
      RFed-rust builds, from PATH, with the rig's settings for an old-version node, joined to the
      rig, as every real old-version node of the checks is, and to that same hub. The other static
      peers are left as they are: no node here has their addresses.

The stand-in makes no network stamps, so the hub and the rig take announces without one, as the
gateway does.

The hub joins the rig's own Reticulum, so scripted devices reach the node through it, as phones
reach today's node through the gateway. Nothing here downloads or installs anything, and nothing
leaves 127.0.0.1. What the image itself does differently (its Python, its paths, Docker) is not
shown here.
"""

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import LXMF
import RNS

import harness
import run
from device import Device, Node, OldDevice, RealOldNode, Rig, channel, pn_stamp, stamp, unpack, upload
from harness import NETWORK_BOUND, START_BOUND, TestFailure, same

DEPLOY = os.path.join(harness.REPO, "deploy", "nas")
DRY = "dry run"         # the section the checks are filed under: the NAS, not a section of RFed.md
# A round of today's node with a peer, and a round of the node with the old-version node it lists (10 s),
# each with a way through the hub: the bound for an item to cross.
CROSSING = 60.0
LXMF_ANNOUNCE = 20 + START_BOUND    # LXMF's announce of lxmf.propagation leaves 20 s after the start
# Reticulum 1.6 searches for the stamps of the node's two addresses, each worth 25, on one core of a Mac:
# 80 million tries on average for both, at 200,000 a second.
STAMPS_MADE = 1800.0
OPTIONS = ["--unstamped-too", "--old-peering-keys"]         # as container rfed-python has them (deploy/NAS.md)
PEERS = "static_peers = 8772cfeaee0489ba496c4b229e849472, cd49c888f668866c897147c7343b301b"


class StandIn(RealOldNode):
    """Today's node for the dry run: the program RFed-rust builds, from the path given, with the rig's
    settings for an old-version node, joined to the rig as every real old-version node of the checks
    is, and to the hub, as today's node is joined to the gateway. The hub, a stock Reticulum with its
    interfaces in their default mode, as far as these checks go, answers a path request only from the
    paths it has heard announced: it asks no one else."""

    SETTINGS = RealOldNode.SETTINGS.replace("[node]\n", "  [[to_gateway]]\n    type = TCPClientInterface\n    enabled = Yes\n"
                                                         "    target_host = 127.0.0.1\n    target_port = {gateway}\n\n[node]\n", 1)

    def __init__(self, rig, name, gateway):
        self.gateway = gateway
        super().__init__(rig, name, listens=0)

    def settings(self, node="", peering="", policy=RealOldNode.POLICY):
        self.write_settings(self.SETTINGS.format(listens=self.listens, rig=self.rig.port, gateway=self.gateway, name=self.name,
                                                 node=node, peering=peering, policy=policy))


class ImageNode(Node):
    """The node as the image runs it: `python -m rfed` from this checkout with OPTIONS, its folder `data`,
    Reticulum's folder `data`/reticulum and its log `data`/rfed.log, and RFED_PYTHON_COMMIT set. What
    it writes to its own output, which Docker would keep, goes to a file beside `data`. The waits read
    the log file as it grows (`tail -F`), across a restart and a move to rfed.log.1."""

    def __init__(self, rig, name, data, commit):
        self.rig, self.name, self.folder, self.commit = rig, name, data, commit
        self.logfile = os.path.join(data, "rfed.log")
        self.proc = self.tail = self.reader = None
        self.ended = None
        self.hash = None
        self.starts = 0
        self.outputs = []
        self.lines, self.times = [], []
        self.wrote = threading.Condition()

    def command(self):
        return [sys.executable, "-m", "rfed", "--config", self.folder, "--rnsconfig", os.path.join(self.folder, "reticulum"),
                "--logfile", self.logfile, *OPTIONS]

    def start(self):
        if self.tail is None:
            # BSD tail -F waits for a file that is not there yet, and follows it when it is moved.
            self.tail = subprocess.Popen(["tail", "-n", "+1", "-F", self.logfile], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                         stderr=subprocess.DEVNULL, text=True, encoding="utf-8", errors="replace")
            self.reader = threading.Thread(target=self._read, args=(self.tail, os.path.join(os.path.dirname(self.folder), f"{self.name}-log-as-read.log")),
                                           daemon=True)
            self.reader.start()
        mark = len(self.lines)
        self.starts += 1
        env = dict(os.environ, RFED_PYTHON_COMMIT=self.commit, PYTHONUNBUFFERED="1", PYTHONDONTWRITEBYTECODE="1")
        output = os.path.join(os.path.dirname(self.folder), f"{self.name}-output-{self.starts}.log")
        self.outputs.append(output)
        with open(output, "w") as out:
            self.proc = subprocess.Popen(self.command(), cwd=harness.REPO, env=env, stdin=subprocess.DEVNULL, stdout=out,
                                         stderr=subprocess.STDOUT)
        self.ended = None
        up = self.wait_log("is up", START_BOUND, mark)
        self.hash = bytes.fromhex(up.split("RFed node <")[1].split(">")[0])
        return mark

    def stop(self):
        if self.proc is None:
            return f"{self.name} was never started"
        if self.proc.poll() is not None:
            return f"{self.name} had exited ({self.proc.returncode})"
        mark = len(self.lines)
        how = harness.stop_process(self.proc)
        self.ended = time.time()
        self.wait_lines("RFed node stopped", 1, mark)       # its last line, handed over by the tail
        return f"{self.name} {how} ({self.proc.returncode})"

    def end_tail(self):
        if self.tail is not None and self.tail.poll() is None:
            harness.stop_process(self.tail)
        return "the tail of the log is stopped"


def md5(path):
    with open(path, "rb") as f:
        return hashlib.md5(f.read()).hexdigest()


def swap(path, old, new):
    """Change `old` to `new` in the file, where it is found exactly once."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    if text.count(old) != 1:
        raise TestFailure(f"{path}: {old!r} is not found exactly once")
    with open(path, "w", encoding="utf-8") as f:
        f.write(text.replace(old, new))


def differences(a, b):
    """The lines of `diff -r` between two folders that say what changed."""
    said = subprocess.run(["diff", "-r", a, b], capture_output=True, text=True).stdout
    return [line for line in said.splitlines() if line[:2] in ("< ", "> ")]


def body(args):
    def run_body(log, c, cleanup):
        base = args.base_port
        rig = Rig(log, base)
        run.take_unstamped(cleanup)
        gateway = base + 5
        harness.check_ports_free([gateway])
        hub = harness.Child(log, [sys.executable, "-u", os.path.join(harness.HERE, "hub.py"), "--name", "gateway", "--config",
                                  os.path.join(log.rundir, "gateway", "rns"), "--apps", str(gateway), "--node", str(base),
                                  "--takes-unstamped"], "gateway")
        cleanup(lambda: f"gateway {hub.stop()}")
        hub.wait_event("ready", START_BOUND)

        StandIn.PROGRAM = args.old_node
        built = StandIn.built()
        if built is None:
            raise TestFailure(f"the stand-in for today's node is not built at {args.old_node}")
        old = StandIn(rig, "stand-in", gateway)
        cleanup(old.stop)
        # It announces every 6 seconds, as the `real` run of tests/run.py has it: its first announce at its start can
        # leave before its connection to the hub is up, and the hub learns a path from an announce alone.
        old.start("--announce-interval", "0.1")

        # ---- DATA: deploy/nas/ with two changes
        data = os.path.join(log.rundir, "data")
        shutil.copytree(DEPLOY, data)
        swap(os.path.join(data, "reticulum", "config"), "    target_host = 192.168.2.1\n    target_port = 4243\n",
             f"    target_host = 127.0.0.1\n    target_port = {gateway}\n")
        peers = PEERS.replace("8772cfeaee0489ba496c4b229e849472", old.old.hex())
        swap(os.path.join(data, "config"), PEERS, peers)
        changed = differences(DEPLOY, data)
        c.note(DRY, "the stand-in for today's node was built from", built)
        c.check(DRY, "DATA is deploy/nas/ with two changes and no other: the gateway interface goes to the private hub on "
                     f"127.0.0.1:{gateway} in the place of 192.168.2.1:4243, and static_peers names the stand-in's rfed.node in the "
                     "place of the old-version node's",
                changed == ["< " + PEERS, "> " + peers,
                            "<     target_host = 192.168.2.1", "<     target_port = 4243",
                            "> " + "    target_host = 127.0.0.1", f">     target_port = {gateway}"], changed)

        # ---- 1. the first start
        node = ImageNode(rig, "rfed-python", data, args.commit)
        cleanup(node.end_tail)
        cleanup(node.stop)
        node.start()
        made = sorted(os.listdir(data))
        c.check(DRY, "the first start, as the image's entrypoint runs the node, makes its identity in DATA (`identity`), its store "
                     "(`rfed.db`), LXMF's folder (`lxmf`), status.json and the log there, and Reticulum's storage under "
                     "DATA/reticulum",
                all(os.path.isfile(os.path.join(data, name)) for name in ("identity", "rfed.db", "status.json", "rfed.log"))
                and os.path.isdir(os.path.join(data, "lxmf")) and os.path.isdir(os.path.join(data, "reticulum", "storage")),
                [made, sorted(os.listdir(os.path.join(data, "reticulum")))])

        # ---- 2 and 3. status.json, and what the node announces
        with open(os.path.join(data, "status.json"), encoding="utf-8") as f:
            status = json.load(f)
        where = {name: bytes.fromhex(address) for name, address in status["destinations"].items()}
        link = rig.finds(node.hash, "the node's rfed.link")
        link_said = unpack(RNS.Identity.recall_app_data(node.hash))
        # LXMF announces the address itself, 20 seconds after its propagation node is switched on; the hub
        # answers a path request only for an address it has heard announced.
        rig.wait_other(where["lxmf.propagation"], 1, LXMF_ANNOUNCE, "the node's lxmf.propagation announce")
        lxmf_said = unpack(RNS.Identity.recall_app_data(where["lxmf.propagation"]))
        lxmf = RNS.Identity.recall(where["lxmf.propagation"])
        old_address = rig.finds(where["rfed.node"], "the node's rfed.node")
        build = f"rfed-python={args.commit[:12]} rns={RNS.__version__} lxmf={LXMF.__version__} python={platform.python_version()}"
        c.check(DRY, f"status.json names the build ({status['build']}), the identity and the three addresses, and they are what the "
                     "node announces: the identity of each address's announce is the one status.json names, and gives that address",
                status["build"] == build and status["node_name"] == "rfed" and where["rfed.link"] == node.hash
                and all(identity is not None and identity.hash.hex() == status["identity"] for identity in (link, lxmf, old_address))
                and RNS.Destination.hash(link, "rfed", "link") == where["rfed.link"]
                and RNS.Destination.hash(link, "lxmf", "propagation") == where["lxmf.propagation"]
                and RNS.Destination.hash(link, "rfed", "node") == where["rfed.node"], status)
        c.check(DRY, "the link announce says [rfed, 8, 3, true]: the name, a post's stamp cost of 8 as today's node asks, version 3, "
                     "and backup. The LXMF announce asks a stamp cost of 16 with a flexibility of 8",
                same(link_said, [b"rfed", 8, 3, True]) and same(lxmf_said[5][:2], [16, 8]), [link_said, lxmf_said[5][:2]])

        # ---- 4 and 5. the log, and the one interface
        with open(node.outputs[0], encoding="utf-8") as f:
            printed = f.read()
        logged = [line.strip() for line in node.lines if "is up" in line or "status.json" in line]
        c.check(DRY, "the log is in DATA/rfed.log: the node's lines and LXMF's are there, written by Reticulum's own logging, and "
                     "the program writes nothing to its own output (what Docker would keep)", len(logged) == 2 and printed == "",
                [logged, printed[:300]])
        sockets = harness.sockets(node.proc.pid)
        c.check(DRY, "Reticulum has the one TCP interface and no other: status.json names `Gateway LAN`, a TCPClientInterface to the "
                     "hub, and the program holds one socket, that connection; no AutoInterface, no listener",
                status["interfaces"] == [{"name": "Gateway LAN", "type": "TCPClientInterface", "target": f"127.0.0.1:{gateway}"}]
                and len(sockets) == 1 and f"->127.0.0.1:{gateway}" in sockets[0], [status["interfaces"], sockets])

        # ---- 6. section 11.2 with the stand-in: an item each way
        X = channel("nas-dry-run/news")
        od = OldDevice(rig, "a device of the old protocol at the stand-in")
        rig.announce(od.delivery)
        subscribed = od.subscribe(old, X)
        nd = Device("a device of this standard at the node")
        sn = run.subscribe(nd, node, X, stay=True)
        heard = run.logs(old, f"[sync] new peer: {where['rfed.node'].hex()}", 0, CROSSING)
        p1 = b"a post made at the new node"
        took = sn.ask("/channel/publish", [X, p1, stamp(X, p1, at_least=8)])
        got = od.wait_got(1, CROSSING)
        p2 = b"a post made at the stand-in for today's node"
        sent = od.publish(old, X, p2)
        pushed = sn.wait_pushes(2, bound=CROSSING)
        c.check(DRY, "section 11.2 with the stand-in works, an item each way: a post made at the node with a stamp of 8 reaches a "
                     "device of the old protocol at the stand-in, which took the node for a peer from its rfed.node announce; and a "
                     "post made at the stand-in reaches the node in its rounds with the listed old-version node, which pushes it to "
                     "its device",
                same(subscribed, [True, None]) and heard and same(took, [True]) and same(got, [X + p1]) and sent
                and same(pushed, [["/channel/delivery", [X, p1]], ["/channel/delivery", [X, p2]]]),
                [subscribed, heard, took, [harness.brief(item) for item in got], harness.brief(pushed)])

        # ---- 7. a device's hello, /backup and a chat at 8
        chat = nd.message_to(RNS.Identity(), "a chat stamped at 8")
        asked = [sn.ask("/backup", None), sn.ask("/propagation/upload", upload(chat, pn_stamp(chat, exactly=8)))]
        c.check(DRY, "a device of this standard says hello, asks /backup (nil here: the node has no peer of this standard), and has "
                     "a chat stamped at exactly 8 taken on its link", same(asked, [[True, None], [True]]), asked)
        sn.close()

        # ---- 8. a restart, with the log past 5 MB
        kept = md5(os.path.join(data, "identity"))
        stamps = os.path.join(data, "reticulum", "storage", "stamps")
        ends = time.time() + STAMPS_MADE
        while len(os.listdir(stamps)) < 2 and time.time() < ends:       # a stop waits for a stamp that is being made
            time.sleep(0.5)
        c.check(DRY, "Reticulum keeps the stamps of the node's two addresses, one file each, in DATA/reticulum/storage/stamps",
                len(os.listdir(stamps)) == 2, os.listdir(stamps))
        how = node.stop()
        with open(node.logfile, "a", encoding="utf-8") as f:
            line = "[filler written by tests/nas_dry_run.py, to take the log past 5 MB]\n"
            f.write(line * (RNS.LOG_MAXSIZE // len(line) + 1))
        time.sleep(max(0.0, int(node.ended) + 1 - time.time()))       # status.json gives the start time in whole seconds
        node.start()
        with open(os.path.join(data, "status.json"), encoding="utf-8") as f:
            again = json.load(f)
        moved = os.path.getsize(node.logfile + ".1") if os.path.exists(node.logfile + ".1") else None
        c.check(DRY, "a restart keeps the identity and writes status.json again, with a later start time and the same identity and "
                     "addresses. Reticulum moved the log, now past 5 MB, to rfed.log.1 at its first line, and writes on in "
                     "rfed.log",
                how.endswith("(0)") and md5(os.path.join(data, "identity")) == kept and again["started"] > status["started"]
                and {key: again[key] for key in ("identity", "destinations")} == {key: status[key] for key in ("identity", "destinations")}
                and moved is not None and moved > RNS.LOG_MAXSIZE and os.path.getsize(node.logfile) < RNS.LOG_MAXSIZE,
                [how, again["started"], status["started"], moved, os.path.getsize(node.logfile)])

        # ---- 9. an empty Reticulum folder
        empty = os.path.join(log.rundir, "data-empty")
        os.makedirs(os.path.join(empty, "reticulum"))
        shutil.copy(os.path.join(DEPLOY, "config"), os.path.join(empty, "config"))
        env = dict(os.environ, RFED_PYTHON_COMMIT=args.commit, PYTHONUNBUFFERED="1", PYTHONDONTWRITEBYTECODE="1")
        stopped = subprocess.run([sys.executable, "-m", "rfed", "--config", empty, "--rnsconfig", os.path.join(empty, "reticulum"),
                                  "--logfile", os.path.join(empty, "rfed.log")], cwd=harness.REPO, env=env, capture_output=True,
                                 text=True, timeout=START_BOUND)
        with open(os.path.join(empty, "rfed.log"), encoding="utf-8") as f:
            said = f.read()
        c.check(DRY, "a data folder with an empty Reticulum folder stops the node at its start, with exit code 1 and the reason on "
                     "its output and in its log; Reticulum wrote nothing there, no default config and no storage",
                stopped.returncode == 1 and "holds no Reticulum config" in stopped.stderr and "holds no Reticulum config" in said
                and os.listdir(os.path.join(empty, "reticulum")) == [] and sorted(os.listdir(empty)) == ["config", "reticulum", "rfed.log"],
                [stopped.returncode, stopped.stderr.strip(), said.strip(), sorted(os.listdir(empty))])

        # ---- the end
        how = node.stop()
        wrong = [line.strip() for line in node.lines if "[Error]" in line or "[Critical]" in line or "Traceback" in line]
        printed = []
        for output in node.outputs:
            with open(output, encoding="utf-8") as f:
                printed.append(f.read())
        c.check(DRY, "the node stops when it is told to, with exit code 0; its log has no error, and it wrote nothing to its own "
                     "output in either start", how.endswith("(0)") and not wrong and printed == ["", ""], [how, wrong[:3], printed])
        sockets = old.sockets()
        c.check(DRY, "the stand-in holds no socket but on 127.0.0.1", sockets and all("127.0.0.1:" in each for each in sockets), sockets)
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="The node as the image runs it on the NAS, privately on 127.0.0.1.")
    p.add_argument("--old-node", required=True, help="today's node, built from production's commits: the program `rfed` of RFed-rust")
    p.add_argument("--commit", required=True, help="the commit the checkout is at, for RFED_PYTHON_COMMIT, as the image has it")
    p.add_argument("--base-port", type=int, default=47600, help="the 127.0.0.1 port the rig listens on; the next five are the run's too")
    args = p.parse_args()
    os._exit(harness.run("nas-dry-run", body(args)))
