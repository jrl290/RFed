"""One run of the checks across two computers.

    python tests/across.py --here ADDRESS --there HOST --there-repo FOLDER [--bridge apple|google]

None of the three places has a default. The environment variables RFED_ACROSS_HERE,
RFED_ACROSS_THERE and RFED_ACROSS_THERE_REPO can give them instead, and the program names what is
missing before it starts anything.

Every other test program here runs on one computer, over 127.0.0.1. This one has a node on a
second computer, so that each kind of traffic the standard has crosses a real network:

    here, where the command is given            there, reached by ssh
    ----------------------------------------    ----------------------------------------------
    the far node: `python -m rfed`, which       the near node: `python -m rfed`
    listens on this computer's address in       the rig with its scripted devices
    the house network                           one Rust push bridge, as tests/bridges.py starts it

The near node, the rig's Reticulum and the bridge each connect to the far node's listener. Those
three TCP connections, and the ssh session this program drives the other side through, are all
that passes between the two computers. No program runs Reticulum's transport, so whatever speaks
with the far node does so over its own connection to it.

The listener has no network name and no passphrase (Reticulum's own, on an interface). The port
of Reticulum under the bridge sends without them whatever its config says, and stock Reticulum at
the far node then drops all the bridge sends (REPORT.md, point 213). So for the minutes of a run
the listener takes whoever connects, and the run shows from the far node's own sockets, and from
Reticulum's line for each connection the listener accepted, that only the other computer did.
`--access` puts a name and a passphrase on the listener and on the three ends that join it, made
for the run and kept nowhere: the run then fails where the bridge is to be reached.

This program does all of it. It copies this checkout to the other computer, starts the far node
here, runs tests/across_rig.py there (the rig and the checks) and sends it every line the far
node writes, as the node writes it. What that side asks of this computer, this program does: a
look at the far node's sockets and memory, and stopping it. However the run ends, the far node is
stopped and its folders are deleted, and this program then looks on both computers that nothing
of the run still runs.

This program holds nothing of Reticulum: it imports neither RNS nor LXMF. The far node is the one
process of Reticulum's it starts here, always with `--config` and `--rnsconfig` naming folders of
this run in the system's folder for temporary files, so that the node never reads the Reticulum
config of the person whose computer this is. Its own Reticulum config has no shared instance, no
AutoInterface, no discovery, and one interface: the listener.

The run's log stays under tests/runs/ on both computers: here the far node's whole output
(far.log), the other side's output (there.log) and both results; there what every rig run keeps.

tests/across_rig.py --near runs the same checks on one computer, with the far node at 127.0.0.1:
the times to set beside these.
"""

import argparse
import json
import os
import platform
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

import harness
from harness import START_BOUND, TestFailure

THERE_PYTHON = "../.venv/bin/python"    # on the other computer, from the folder this checkout is copied to
# Where the run takes place: option, its value's name, the environment variable that can stand in
# for the option, and what it is. None has a default.
WHERE = (("--here", "ADDRESS", "RFED_ACROSS_HERE", "this computer's address in the house network, where the far node listens"),
         ("--there", "HOST", "RFED_ACROSS_THERE", "the other computer, as ssh reaches it: it runs everything else"),
         ("--there-repo", "FOLDER", "RFED_ACROSS_THERE_REPO",
          f"the folder on the other computer that this checkout is copied to; the rig runs there with {THERE_PYTHON}"))
SCRATCH = "rfed-across-"        # what the far node's folder is named by, in the system's folder for temporary files
ASK = "@@across "               # in front of a line the other side writes for this program, not for the reader
LOOK_BOUND = 15.0               # how long the other side waits for what it asks of this program (lsof, vmmap, stopping the far node)
MEMORY_LIMIT = 1000             # MB. The far node is stopped, and the run with it, when it holds more
# What must not be running on the other computer when this run starts there: another run of the
# rig, or a build. (Each name is written so that the pattern does not find the shell that carries it.)
BUSY = "[t]ests/(run|bridges|stock|measure|across|across_rig)[.]py|[p]ush-build/.*(apns|fcm)_bridge|[c]argo |[r]ustc "
LEFT = "[t]ests/across_rig[.]py|[t]ests/runs/across-"       # what a run of this program starts there

# The settings of both nodes: a cost for a post, as the rig's runs of node peer sync have it, and
# LXMF's flexibility as large as its cost, as the rig's runs of wakes have it. LXMF at these nodes
# takes no other node for its own peer: what passes between the two is node peer sync alone.
SETTINGS = """
[node]
name = {name}

[policy.default]
stamp_cost = 6
stamp_flexibility = 2

[propagation]
propagation_stamp_cost_target = 13
propagation_stamp_cost_flexibility = 13
autopeer = no
{more}"""


def write_far(folder, at):
    """Write the far node's two folders under `folder`: its own (`node`, with its settings) and
    Reticulum's (`rns`, with a config of one interface, the listener at `at`). `at` is {"host",
    "port", "name", "passphrase"} (harness.far_client). Returns the command that starts the node."""
    own, rns = os.path.join(folder, "node"), os.path.join(folder, "rns")
    os.makedirs(own)
    os.makedirs(rns)
    with open(os.path.join(own, "config"), "w", encoding="utf-8") as f:
        f.write(SETTINGS.format(name="far", more=""))
    lines = [
        "# Written by RFed-python/tests/across.py for one run: one TCP listener, and nothing else.",
        "[reticulum]",
        "  enable_transport = No",
        "  share_instance = No",
        "  panic_on_interface_error = Yes",
        "  discover_interfaces = No",
        "  respond_to_probes = No",
        "",
        "[logging]",
        "  loglevel = 7",       # Reticulum says when it takes in a path, and a node when a round begins: the checks wait for both
        "",
        "[interfaces]",
        "  [[across]]",
        "    type = TCPServerInterface",
        "    enabled = Yes",
        f"    listen_ip = {at['host']}",
        f"    listen_port = {at['port']}",
    ] + harness.access(at)
    with open(os.path.join(rns, "config"), "w") as f:
        f.write("\n".join(lines) + "\n")
    return [sys.executable, "-u", "-m", "rfed", "--config", own, "--rnsconfig", rns]


def access():
    """A network name and a passphrase for one run."""
    return {"name": SCRATCH + secrets.token_hex(4), "passphrase": secrets.token_urlsafe(24)}


class FarNode:
    """The far node as this program holds it: the process, and every line it writes. Each line is
    written to a file here and, once the other side runs, sent on to it."""

    def __init__(self, command, path):
        self.proc = subprocess.Popen(command, cwd=harness.REPO, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace")
        self.lines = []
        self.wrote = threading.Condition()
        self.to = None              # sends one line to the other side, once it runs
        self.sent = 0
        self.most = 0               # MB: the most memory the process was seen to hold
        self.grew = None            # MB, when it was stopped for holding more than MEMORY_LIMIT
        self.reader = threading.Thread(target=self._read, args=(path,), daemon=True)
        self.reader.start()
        threading.Thread(target=self._watch, daemon=True).start()

    def _read(self, path):
        with open(path, "w", encoding="utf-8") as out:
            for line in self.proc.stdout:
                out.write(line)
                out.flush()
                with self.wrote:
                    self.lines.append(line)
                    self._send()
                    self.wrote.notify_all()
        self.proc.wait()
        with self.wrote:
            self._send(f"X{self.proc.returncode}")      # the node has ended, and this is every line it wrote
            self.wrote.notify_all()

    def _send(self, last=None):
        """Send on what has not been sent. Called with `self.wrote` held, so the lines leave in order."""
        try:
            while self.to is not None and self.sent < len(self.lines):
                self.to("L" + self.lines[self.sent])
                self.sent += 1
            if self.to is not None and last:
                self.to(last)
        except (OSError, ValueError):
            self.to = None          # the other side is gone. The node's lines are still written to its file here

    def forward(self, to):
        with self.wrote:
            self.to = to
            self._send(f"X{self.proc.returncode}" if self.proc.poll() is not None else None)

    def wait_log(self, text, bound):
        """The first line that holds `text`; None when the node has written none within `bound` seconds, or has ended."""
        def found():
            return next((line for line in self.lines if text in line), None)
        with self.wrote:
            self.wrote.wait_for(lambda: found() or self.proc.poll() is not None, bound)
            return found()

    def _watch(self):
        """Look at the node's memory every two seconds for as long as it runs, and stop it when it
        holds more than MEMORY_LIMIT: this is someone's own computer, with other work on it."""
        while self.proc.poll() is None:
            told = subprocess.run(["ps", "-o", "rss=", "-p", str(self.proc.pid)], capture_output=True, text=True).stdout.strip()
            self.most = max(self.most, int(told or 0) // 1024)
            if self.most > MEMORY_LIMIT:
                self.grew = self.most
                self.proc.terminate()
                return
            time.sleep(2.0)

    def load(self):
        """What the node costs this computer: its memory as macOS counts it (now, and the most it
        has been), the most `ps` showed it to hold, the processor time it has used, and the
        computer's load averages."""
        used = subprocess.run(["ps", "-o", "cputime=", "-p", str(self.proc.pid)], capture_output=True, text=True).stdout.strip()
        return {"footprint": harness.own_memory(self.proc.pid), "most": self.most, "limit": MEMORY_LIMIT, "cpu": used,
                "load": [round(each, 2) for each in os.getloadavg()]}

    def stop(self):
        """Stop the node (SIGTERM) and wait until every line it wrote has been read and sent on."""
        how = harness.stop_process(self.proc)
        self.reader.join(harness.NETWORK_BOUND)
        return {"how": how, "code": self.proc.returncode}


def on(there, command, bound=30.0):
    """Run a command on the other computer; (exit code, its output)."""
    done = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", there, command],
                          capture_output=True, text=True, timeout=bound)
    return done.returncode, (done.stdout + done.stderr).strip()


def running(pattern):
    """The processes on this computer whose command line holds `pattern`, as pgrep lists them."""
    return subprocess.run(["pgrep", "-fl", pattern], capture_output=True, text=True).stdout.strip().splitlines()


def this_computer():
    """What the far node runs on: [Python's version, the kind of processor Python was built for,
    whether this is a computer with Apple's own processor on which that Python is translated]."""
    def sysctl(name):
        return subprocess.run(["sysctl", "-n", name], capture_output=True, text=True).stdout.strip()
    return [sys.version.split()[0], platform.machine(), sysctl("sysctl.proc_translated") == "1" or
            (platform.machine() == "x86_64" and sysctl("hw.optional.arm64") == "1")]


def body(args):
    def run_body(log, c, cleanup):
        def stopped(number, frame):
            raise KeyboardInterrupt()
        signal.signal(signal.SIGHUP, stopped)       # the terminal is gone: stop as for any other end
        here, there, there_repo = args.here, args.there, args.there_repo
        state = {}

        # ---- before anything starts
        left = running(SCRATCH)
        if left:
            raise TestFailure(f"a far node of an earlier run still runs here: {left}. Stop it and delete its folder first")
        try:
            probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            probe.bind((here, 0))
            port = probe.getsockname()[1]
            probe.close()
        except OSError as e:
            raise TestFailure(f"{here} is not an address of this computer ({e}); name the right one with --here")
        code, busy = on(there, f"pgrep -fl '{BUSY}'")
        if code not in (0, 1):
            raise TestFailure(f"ssh to {there} failed: {busy}")
        if busy:
            raise TestFailure(f"the other computer runs a rig or a build of its own, and this run would get in its way: {busy}")
        copied = subprocess.run(["rsync", "-a", "--delete", "--exclude", "runs/", "--exclude", "__pycache__/", "--exclude", ".git/",
                                 harness.REPO + "/", f"{there}:{there_repo}/"], capture_output=True, text=True)
        if copied.returncode:
            raise TestFailure(f"this checkout could not be copied to {there}:{there_repo}: {copied.stderr.strip()}")
        log.note(f"this checkout is copied to {there}:{there_repo}")

        # ---- what is left when the run is over, however it ends: looked at last
        def at_the_end():
            folder = state.get("folder")
            c.check("here", "the far node's folders are deleted: nothing of its identity, its databases or its Reticulum config "
                            "is left on this computer", folder is not None and not os.path.exists(folder), folder)
            still = running(SCRATCH)
            listening = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            listening.settimeout(1.0)
            taken = listening.connect_ex((here, port)) == 0
            listening.close()
            c.check("here", "nothing of the run still runs on this computer: no far node, and nothing listens where it listened",
                    not still and not taken, [still, taken])
            code, there_still = on(there, f"pgrep -fl '{LEFT}'")
            c.check("there", "nothing of the run still runs on the other computer", code == 1 and not there_still, [code, there_still])
            if state.get("passphrase"):
                kept = [name for name in os.listdir(log.rundir)
                        if state["passphrase"].encode() in open(os.path.join(log.rundir, name), "rb").read()]
                c.check("here", "the run's passphrase is in no file the run leaves here", not kept, kept)
            c.check("here", "this program loaded nothing of Reticulum, neither RNS nor LXMF: the far node is the one thing of "
                            "Reticulum's that ran on this computer", not {"RNS", "LXMF"} & set(sys.modules))
            return "looked at what is left"
        cleanup(at_the_end)

        # ---- the far node
        at = {"host": here, "port": port, "name": None, "passphrase": None}
        if args.access:
            at.update(access())
            state["passphrase"] = at["passphrase"]
        folder = state["folder"] = tempfile.mkdtemp(prefix=SCRATCH)
        cleanup(lambda: (shutil.rmtree(folder), f"deleted {folder}")[1])
        node = FarNode(write_far(folder, at), os.path.join(log.rundir, "far.log"))
        cleanup(lambda: f"the far node {node.stop()}")
        up = node.wait_log("is up", START_BOUND)
        if not up:
            raise TestFailure(f"the far node did not come up within {START_BOUND:g} s; see far.log in {log.rundir}")
        holds, mine = harness.sockets(node.proc.pid), running(folder)
        c.check("here", f"the far node runs here, one process, started with folders of this run alone ({folder}), and holds one "
                        f"socket: its listener on {here}:{port}",
                holds == [f"{here}:{port} (LISTEN)"] and len(mine) == 1, [holds, mine])

        # ---- the other side
        told = {"far": at, "there": there, "computer": this_computer()}
        side = subprocess.Popen(["ssh", "-o", "BatchMode=yes", "-o", "ServerAliveInterval=5", there,
                                 f"cd {there_repo} && {THERE_PYTHON} -u tests/across_rig.py --bridge {args.bridge}"
                                 + (" --ask" if args.ask else "")],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, encoding="utf-8", errors="replace")
        writing = threading.Lock()

        def to(text):
            with writing:
                side.stdin.write(text if text.endswith("\n") else text + "\n")
                side.stdin.flush()

        def stop_side():
            """Close the other side's input: it stops everything it started when this program is gone."""
            if side.poll() is None:
                with writing:
                    try:
                        side.stdin.close()
                    except OSError:
                        pass
                try:
                    side.wait(timeout=4 * harness.NETWORK_BOUND)
                except subprocess.TimeoutExpired:
                    side.kill()
                    side.wait()
            return f"the other side ended ({side.returncode})"
        cleanup(stop_side)
        to("T" + json.dumps(told))
        node.forward(to)
        asked = {"sockets": lambda: harness.sockets(node.proc.pid), "load": node.load, "stop": node.stop}
        result = None
        with open(os.path.join(log.rundir, "there.log"), "w", encoding="utf-8") as out:
            for line in side.stdout:
                if not line.startswith(ASK):
                    out.write(line)
                    out.flush()
                    print(line, end="", flush=True)
                    continue
                said = json.loads(line[len(ASK):])
                if "result" in said:
                    result = said
                else:
                    to("R" + json.dumps({"answer": asked[said["ask"]]()}))
        side.wait()
        if node.grew:
            c.check("here", f"the far node stays under {MEMORY_LIMIT} MB", False, f"it held {node.grew} MB and was stopped")
        if result is None:
            raise TestFailure(f"the other side ended ({side.returncode}) without its result; see there.log in {log.rundir}")
        with open(os.path.join(log.rundir, "there.json"), "w") as f:
            json.dump(result, f, indent=2)
        # The other side's checks are this run's checks: its lines are above, and its result is counted here.
        c.items.extend(result["result"]["checks"])
        log.note(f"the other side: {result['result']['passed']} passed, {result['result']['failed']} failed; its folder there is {result['rundir']}")
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="One run of the checks across two computers: one node here, everything else on the other.")
    for option, value, variable, what in WHERE:
        p.add_argument(option, metavar=value, default=os.environ.get(variable), help=f"{what}; or set {variable}")
    p.add_argument("--bridge", choices=["apple", "google"], default="apple", help="which Rust push bridge runs there (default %(default)s)")
    p.add_argument("--access", action="store_true",
                   help="give the far node's listener, and the three ends that join it, a network name and a passphrase made for "
                        "the run. The Rust bridge cannot use them: the run fails where the bridge is to be reached")
    p.add_argument("--ask", action="store_true",
                   help="have both nodes learn the bridge by asking the network, the near node in the second after the far node, "
                        "so that the far node is misled about the way to the bridge (REPORT.md, point 214): its next wake through "
                        "the bridge is then not proved, and the run shows its second try on a way asked afresh (section 6.3)")
    args = p.parse_args()
    missing = [f"{option} {value} (or {variable}): {what}" for option, value, variable, what in WHERE
               if not getattr(args, option[2:].replace("-", "_"))]
    if missing:
        p.error("not set, and none has a default:\n  " + "\n  ".join(missing))
    code = harness.run("across", body(args))
    os._exit(code)
