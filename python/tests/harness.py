"""What every test program here shares: Reticulum configs that reach only
127.0.0.1, child processes, bounded waits, and the list of checks.

A test program is one orchestrator process. Whatever needs a Reticulum
instance of its own (the node under test, a probe's far end) runs as a child
process with its own config directory:

    share_instance = No      no instance attaches to a Reticulum already running
    TCP on 127.0.0.1 only    no AutoInterface, no outside interface, no discovery

One run has one interface more: in the run across two computers
(tests/across.py) the rig's Reticulum, the near node and the bridge each
join the far node's listener on the other computer as well (`far_client`).

One run has a shared instance (`shared` of tests/run.py): the node there is a
program on a stock Reticulum that runs in a process of the rig
(tests/shared.py), with an instance name and two ports of the run's own on
127.0.0.1, so that it meets no other Reticulum on the computer.

Every wait is on an event, and every wait has a bound. The bound only detects
a failure: a missing event fails the check. No bound is there to be
lengthened, since a check that passes only with a longer wait has found a
fault.
"""

import json
import os
import queue
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)

# On loopback, a network action that needs longer than this is a finding, never
# a reason to wait longer: a late success hides a fault before it.
NETWORK_BOUND = 5.0
# Starting a Python process that loads RNS is not a network action.
START_BOUND = 30.0


class TestFailure(Exception):
    pass


# --------------------------------------------------------------------------
# Ports and Reticulum configs
# --------------------------------------------------------------------------

def check_ports_free(ports):
    """Fail unless nothing listens on, and nothing is bound to, each 127.0.0.1 port."""
    busy = []
    for port in ports:
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        probe.settimeout(0.5)
        try:
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                busy.append(port)
                continue
        finally:
            probe.close()
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # RNS's TCPServerInterface binds with address reuse, so a previous run's
        # closing connections (TIME_WAIT) do not block it; a listener still does.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            busy.append(port)
        finally:
            sock.close()
    if busy:
        raise TestFailure(f"127.0.0.1 ports already in use: {busy}. Run again with --base-port set to a free range.")


def far_client(far):
    """The lines of the one interface that leaves 127.0.0.1: a TCPClientInterface to the far
    node's listener, in the run across two computers (tests/across.py). `far` is {"host", "port",
    "name", "passphrase"}: where the far node listens, and Reticulum's own network name and
    passphrase for that interface (None for none)."""
    return ["  [[to_far]]", "    type = TCPClientInterface", "    enabled = Yes",
            f"    target_host = {far['host']}", f"    target_port = {far['port']}"] + access(far) + [""]


def access(far):
    """Reticulum's network name and passphrase, as the lines of an interface that has them."""
    return [f"    network_name = {far['name']}", f"    passphrase = {far['passphrase']}"] if far.get("name") else []


def write_rns_config(configdir, *, servers=(), clients=(), loglevel=5, far=None, shared=None):
    """Write a Reticulum config that can only reach 127.0.0.1.

    servers: [(name, port)] for TCPServerInterface listening on 127.0.0.1.
    clients: [(name, port)] for TCPClientInterface connecting to 127.0.0.1.
    far:     with one, the config has one interface more, to the far node's listener (`far_client`).
    shared:  (instance name, port, control port): the instance that starts first with this config
             holds the interfaces, and a program that starts with it afterwards joins that one
             (tests/shared.py). With none, no instance attaches to another.
    """
    os.makedirs(configdir, exist_ok=True)
    lines = [
        "# Written by RFed-python/tests/harness.py. Loopback only: no AutoInterface,",
        "# no interface discovery" + (", no shared instance." if shared is None else
                                    ", and a shared instance with a name and ports of the run's own."),
        "[reticulum]",
        "  enable_transport = No",
        *(["  share_instance = No"] if shared is None else
          ["  share_instance = Yes", f"  instance_name = {shared[0]}",
           f"  shared_instance_port = {shared[1]}", f"  instance_control_port = {shared[2]}"]),
        "  panic_on_interface_error = Yes",
        "  discover_interfaces = No",
        "  respond_to_probes = No",
        "",
        "[logging]",
        f"  loglevel = {loglevel}",
        "",
        # Reticulum 1.6 stamps every announce, path request and link request it sends, and
        # drops or refuses what arrives without a stamp. At its default costs an address's
        # first announce waits for a stamp worth 25 bits: four of them took 26 to 98 s of one
        # core of an M1. Here every instance makes and checks its stamps as always, at 8 bits.
        # Reticulum 1.5 has no such section and ignores it.
        "[stamps]",
        "  destination_value = 8",
        "  destination_cost = 8",
        "  pr_value = 8",
        "  pr_cost = 8",
        "  lr_cost = 8",
        "",
        "[interfaces]",
    ]
    for name, port in servers:
        lines += [f"  [[{name}]]", "    type = TCPServerInterface", "    enabled = Yes",
                  "    listen_ip = 127.0.0.1", f"    listen_port = {port}", ""]
    for name, port in clients:
        lines += [f"  [[{name}]]", "    type = TCPClientInterface", "    enabled = Yes",
                  "    target_host = 127.0.0.1", f"    target_port = {port}", ""]
    if far:
        lines += far_client(far)
    with open(os.path.join(configdir, "config"), "w") as f:
        f.write("\n".join(lines) + "\n")


# --------------------------------------------------------------------------
# A child that speaks JSON lines (a probe's far end)
# --------------------------------------------------------------------------

def _json_default(o):
    if isinstance(o, (bytes, bytearray)):
        return bytes(o).hex()
    return repr(o)


class Events:
    """Child side: one JSON object per line on stdout."""

    def __init__(self, name):
        self.name = name
        self.lock = threading.Lock()
        self.out = sys.stdout
        sys.stdout = sys.stderr      # nothing else may write to stdout

    def emit(self, event, **fields):
        line = json.dumps({"event": event, "child": self.name, "t": time.time(), **fields}, default=_json_default)
        with self.lock:
            self.out.write(line + "\n")
            self.out.flush()


def serve_commands(events, handlers):
    """Child main loop: one command per stdin line, one reply event per command.

    The child exits when it is told to, or when stdin closes (the orchestrator
    is gone), so no instance outlives its test program.
    """
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        cmd = json.loads(line)
        name = cmd.pop("cmd")
        rid = cmd.pop("id", None)
        if name == "exit":
            events.emit("reply", id=rid, cmd=name, ok=True, result="exiting")
            break
        try:
            events.emit("reply", id=rid, cmd=name, ok=True, result=handlers[name](**cmd))
        except Exception as e:
            events.emit("reply", id=rid, cmd=name, ok=False,
                        error=f"{type(e).__name__}: {e}", trace=traceback.format_exc())


class Child:
    """Orchestrator side of a JSON-lines child."""

    def __init__(self, log, argv, name):
        self.log = log
        self.name = name
        self.stderr_path = os.path.join(log.rundir, f"{name}.stderr.log")
        self.proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=open(self.stderr_path, "w"), text=True, bufsize=1, cwd=REPO)
        self.q = queue.Queue()
        self.backlog = []
        self.next_id = 0
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:
            try:
                ev = json.loads(line)
            except ValueError:
                ev = {"event": "noise", "child": self.name, "text": line.rstrip("\n"), "t": time.time()}
            self.log.record(ev)
            self.q.put(ev)
        self.q.put({"event": "eof", "child": self.name, "t": time.time()})

    def wait_for(self, match, bound, what):
        for i, ev in enumerate(self.backlog):
            if match(ev):
                return self.backlog.pop(i)
        deadline = time.monotonic() + bound
        while True:
            try:
                ev = self.q.get(timeout=max(0.0, deadline - time.monotonic()))
            except queue.Empty:
                raise TestFailure(f"{self.name}: {what} did not happen within {bound:.1f} s")
            if ev.get("event") == "eof":
                self.backlog.append(ev)
                raise TestFailure(f"{self.name} exited while waiting for {what}; see {self.stderr_path}")
            if match(ev):
                return ev
            self.backlog.append(ev)

    def wait_event(self, event, bound=NETWORK_BOUND, **fields):
        return self.wait_for(lambda ev: ev.get("event") == event and all(ev.get(k) == v for k, v in fields.items()),
                             bound, f"event {event} {fields or ''}")

    def no_event(self, event, within, **fields):
        """True when no such event arrives within `within` seconds (a wait for silence)."""
        try:
            self.wait_event(event, within, **fields)
        except TestFailure:
            return True
        return False

    def request(self, cmd, bound=NETWORK_BOUND, **args):
        rid = self.next_id
        self.next_id += 1
        self.proc.stdin.write(json.dumps({"cmd": cmd, "id": rid, **args}, default=_json_default) + "\n")
        self.proc.stdin.flush()
        ev = self.wait_for(lambda e: e.get("event") == "reply" and e.get("id") == rid, bound, f"reply to {cmd}")
        if not ev.get("ok"):
            raise TestFailure(f"{self.name}: {cmd} failed: {ev.get('error')}\n{ev.get('trace', '')}")
        return ev.get("result")

    def stop(self):
        return stop_process(self.proc, close_stdin=True)


def stop_process(proc, close_stdin=False, bound=NETWORK_BOUND):
    """Stop a child and say how it went: 'exited', 'terminated' or 'killed'."""
    if proc.poll() is not None:
        return "already exited"
    if close_stdin:
        try:
            proc.stdin.close()
        except (BrokenPipeError, ValueError):
            pass
        try:
            proc.wait(timeout=bound)
            return "exited"
        except subprocess.TimeoutExpired:
            pass
    proc.terminate()
    try:
        proc.wait(timeout=bound)
        return "terminated"
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        return "killed"


# --------------------------------------------------------------------------
# The run folder, the log and the checks
# --------------------------------------------------------------------------

class RunLog:
    def __init__(self, name):
        self.rundir = os.path.join(HERE, "runs", f"{name}-{time.strftime('%Y%m%d-%H%M%S')}")
        os.makedirs(self.rundir)
        self.lock = threading.Lock()
        self.f = open(os.path.join(self.rundir, "events.jsonl"), "a")
        self.t0 = time.time()

    def record(self, ev):
        with self.lock:
            self.f.write(json.dumps(ev, default=_json_default) + "\n")
            self.f.flush()

    def note(self, text):
        self.record({"event": "note", "t": time.time(), "text": text})
        print(f"[{time.time() - self.t0:7.3f}s] {text}", flush=True)


def same(got, want):
    """Equal, and of the same msgpack types all the way down: true is not 1, and 3 is not 3.0."""
    if type(got) is not type(want):
        return False
    if isinstance(want, (list, tuple)):
        return len(got) == len(want) and all(same(g, w) for g, w in zip(got, want))
    return got == want


def sockets(pid):
    """Every network socket a process holds, as lsof names it: "host:port (LISTEN)" for a
    listener, "host:port->host:port (ESTABLISHED)" for a connection."""
    listed = subprocess.run(["lsof", "-a", "-p", str(pid), "-i", "-n", "-P"], capture_output=True, text=True).stdout
    return [line.split()[-2] + " " + line.split()[-1] if line.rstrip().endswith(")") else line.split()[-1]
            for line in listed.splitlines()[1:]]


def own_memory(pid):
    """What macOS counts as the memory of a process itself, in MB, as `vmmap --summary` tells it:
    [now, the most it has been since the process started]. [None, None] where that cannot be read."""
    try:
        told = subprocess.run(["vmmap", "--summary", str(pid)], capture_output=True, text=True).stdout
    except OSError:
        return [None, None]
    found = {}
    for line in told.splitlines():
        if line.startswith("Physical footprint"):
            value = line.split(":")[1].strip()
            found["peak" in line] = round(float(value[:-1]) * {"K": 1 / 1024, "M": 1.0, "G": 1024.0}[value[-1]])
    return [found.get(False), found.get(True)]


def brief(value, most=400):
    """A value for a check's detail, with long byte strings cut short."""
    if isinstance(value, (bytes, bytearray)) and len(value) > 24:
        return f"<{len(value)} bytes {bytes(value[:8]).hex()}...>"
    if isinstance(value, (list, tuple)):
        text = "[" + ", ".join(brief(v, most) for v in value) + "]"
    elif isinstance(value, dict):
        text = "{" + ", ".join(f"{k!r}: {brief(v, most)}" for k, v in value.items()) + "}"
    else:
        text = repr(value)
    return text if len(text) <= most else text[:most] + " ..."


class Checks:
    """The checks of one run. Each names the section of the standard it proves."""

    def __init__(self, log):
        self.log = log
        self.items = []

    def check(self, section, name, ok, detail=""):
        detail = detail if isinstance(detail, str) else brief(detail)
        item = {"section": section, "check": name, "ok": bool(ok), "detail": detail[:2000]}
        self.items.append(item)
        self.log.record({"event": "check", "t": time.time(), **item})
        print(f"  {'PASS' if ok else 'FAIL'}  {section:<6} {name}" + (f"  ({detail})" if detail and not ok else ""), flush=True)
        return bool(ok)

    def equal(self, section, name, got, want):
        return self.check(section, name, same(got, want), f"got {brief(got)}, want {brief(want)}")

    def note(self, section, name, detail):
        self.log.record({"event": "observation", "t": time.time(), "section": section, "check": name, "detail": str(detail)})
        print(f"  NOTE  {section:<6} {name}  ({detail})", flush=True)


def run(name, body):
    """Run body(log, checks, cleanup); always run the cleanups; write result.json; return the exit code."""
    log = RunLog(name)
    checks = Checks(log)
    cleanups = []

    def on_signal(signum, frame):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, on_signal)

    log.note(f"{name}: run folder {log.rundir}")
    started = time.time()
    error = None
    try:
        body(log, checks, cleanups.append)
    except TestFailure as e:
        error = str(e)
    except KeyboardInterrupt:
        error = "interrupted"
    except Exception as e:
        error = f"{type(e).__name__}: {e}\n{traceback.format_exc()}"
    if error:
        checks.check("-", "the run reached its end", False, error)

    stopped = []
    for cleanup in reversed(cleanups):
        try:
            stopped.append(cleanup())
        except Exception as e:
            stopped.append(f"cleanup failed: {e}")
    log.note(f"stopped: {stopped}")

    failed = [c for c in checks.items if not c["ok"]]
    result = {
        "run": name,
        "started": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(started)),
        "duration_s": round(time.time() - started, 3),
        "python": sys.version.split()[0],
        "rns": _version("rns"),
        "lxmf": _version("lxmf"),
        "error": error,
        "passed": len(checks.items) - len(failed),
        "failed": len(failed),
        "checks": checks.items,
        "stopped": stopped,
    }
    with open(os.path.join(log.rundir, "result.json"), "w") as f:
        json.dump(result, f, indent=2, default=_json_default)
    print(f"\n{name}: {result['passed']} passed, {result['failed']} failed, in {result['duration_s']} s"
          f" (rns {result['rns']}, lxmf {result['lxmf']}); details in {log.rundir}", flush=True)
    return 1 if failed else 0


def _version(dist):
    from importlib.metadata import version
    return version(dist)
