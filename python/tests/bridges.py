"""The two push bridges that RFed-rust builds, checked on the wire: their old forms as they are
today, and the form of RFed.md sections 6.3 and 6.4, which they take beside the old ones.

    python tests/bridges.py                     every run
    python tests/bridges.py --only apple-old    one or more of them

The bridges are Rust programs on the Rust port of Reticulum (RFed-rust: apns-bridge, fcm-bridge).
Nothing here builds them: the rig runs each as it was built on this machine (tests/device.py,
RustBridge), with settings of its own that make it write every push to a file. It contacts
neither Apple nor Google, holds no key of anybody's, and is stopped with the run.

    apple-old, google-old   the old forms, which must not change: each way to register and to
                            remove a token, an old wake and the push it gives, a wake for a
                            receiver the bridge does not know. A scripted device on stock RNS
                            sends them; no node is needed. And what section 11 adds to them:
                            the old removal address proves every packet that reaches it, the
                            removal an app sends when it changes to the new form among them,
                            and the other old addresses prove nothing.
    apple-new, google-new   the new form. The checks of sections 6.3 and 6.4 that tests/run.py
                            runs against the stand-in (through_a_bridge, no_path), with the Rust
                            bridge in the stand-in's place: the Python node, scripted devices on
                            stock RNS, and the bridge between them. Then, with wake packets the
                            rig sends as a node would: both refusals in every form, a second
                            /register, /unregister, another alias, an unknown wake address,
                            packets of other forms, a long token, old and new at one bridge at
                            once, a restart, and a token's year. And the proof (section 6.3):
                            every wake packet is proved by the bridge's rfed.push and the proof
                            taken by stock RNS at the node; a wake whose proof is lost on the way
                            is sent again and gives two pushes with one id; of the old addresses
                            the removal address proves every packet too (section 11), and the
                            others prove nothing.
    apple-db, google-db     a database written by the bridge as it is on RFed-rust's main, opened
                            by the bridge with the new form, and then by the unchanged one again.
    apple-real, google-real a real old-version node (the program RFed-rust built on this machine
                            at an earlier commit, in a folder of its own) sends its own wake to
                            the bridge with the new form, for a device of the old protocol.

Every wait is on an event and has a bound, as in tests/run.py.
"""

import argparse
import base64
import json
import os
import sys
import threading
import time
from urllib.parse import quote

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import RNS
from RNS.vendor import umsgpack

import harness
import run
from device import (QUIET, Alias, Device, Node, OldDevice, RealOldNode, Rig, RustBridge, Tap, announces_in, channel, proof_time, proofs_in,
                    sent_to, took_path, transient_id)
from harness import NETWORK_BOUND, TestFailure, same

OLD = "old"         # the section a check of the old forms is filed under: they are in no section of RFed.md
YEAR = 365 * 24 * 60 * 60       # section 10: a year is 365 days
# The addresses each bridge names as it starts, in the order it announces them.
ADDRESSES = {"apple": ["apns.relay", "apns.register", "rfed.apns", "apns.unregister", "rfed.push"],
             "google": ["rfed.notify", "fcm.register", "fcm.unregister", "rfed.push"]}
OLD_WAKES = {"apple": "apns.relay", "google": "rfed.notify"}        # where each bridge takes an old wake
REMOVALS = {"apple": "apns.unregister", "google": "fcm.unregister"}  # each bridge's old removal address, which proves all (section 11)
# The port of Reticulum under the bridges sends a program's own announces one at a time on a connection,
# ten seconds apart (its Transport: OWN_ANNOUNCE_SPACING_SECS). At most two leave for each of five addresses.
ANNOUNCES_BOUND = 120.0
STAMP = 18          # bytes that Reticulum 1.6 adds to the end of an announce's app_data: the address's network stamp


def apple_line(bridge, host, token, rfed, collapse=None):
    """One line of the Apple bridge's file: the push it would send to `host` for `token`, with `rfed`
    under that key and `collapse` as its collapse id."""
    headers = {"apns-topic": bridge.BUNDLE, "apns-push-type": "alert", "apns-priority": "10", "Content-Type": "application/json"}
    if collapse is not None:
        headers["apns-collapse-id"] = collapse
    body = {"aps": {"alert": {"title": bridge.TITLE, "body": bridge.BODY}, "sound": "default", "mutable-content": 1}, "rfed": rfed}
    return {"host": host, "url": f"{host}/3/device/{quote(token, safe='')}", "token": token, "headers": headers,
            "body": json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)}


def google_line(bridge, token, data):
    """One line of the Google bridge's file: the data message it would send for `token`, with `data`."""
    body = {"message": {"token": token, "data": data,
                        "android": {"priority": "HIGH", "restricted_package_name": bridge.PACKAGE, "ttl": "30s"}}}
    return {"host": bridge.GOOGLE, "url": f"{bridge.GOOGLE}/v1/projects/{bridge.PROJECT}/messages:send", "token": token,
            "headers": {"Content-Type": "application/json"}, "body": json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)}


def tells(bridge, text, send):
    """Send, and wait for the line with `text` that the bridge then writes. `send` returns the link
    it sent on, or None. True when the bridge wrote the line."""
    mark = len(bridge.lines)
    link = send()
    found = bool(bridge.wait_lines(text, 1, mark))
    if link is not None:
        link.teardown()
    return found


def proved(bridge, at, value, text):
    """Send one packet straight to the bridge's `at`, as an app sends its old removal (RFed.md section
    11), and wait for the line with `text` that the bridge then writes, and for what stock RNS at the
    rig says of the packet's proof. [True when the bridge wrote the line, the seconds from the send
    to the proof, or None where Reticulum reported none]."""
    mark = len(bridge.lines)
    bridge.packet(at, value)
    receipt = bridge.sent[-1][1]
    said = bool(bridge.wait_lines(text, 1, mark))
    ended = threading.Event()
    if receipt:
        receipt.set_delivery_callback(lambda _: ended.set())
        receipt.set_timeout_callback(lambda _: ended.set())
        if receipt.get_status() == RNS.PacketReceipt.SENT:
            # UNDOCUMENTED attribute `PacketReceipt.timeout`, as in RustBridge.proofs: the time Reticulum gave this receipt.
            ended.wait(receipt.timeout + NETWORK_BOUND)
    return [said, round(receipt.get_rtt(), 3) if receipt and receipt.get_status() == RNS.PacketReceipt.DELIVERED else None]


def removal_proved(c, bridge, register):
    """The removal an app sends when it changes to the new form (RFed.md section 11, Appendix B item 20):
    one packet straight to the bridge's old removal address, which proves every packet that reaches it
    (section 6.4). A removal of a token, one where there is none, and packets of other forms, each
    handled and logged as before. `register(subscriber)` files a token for a subscriber hash in the
    old form."""
    at = REMOVALS[bridge.kind]
    skipped = "skipped   receiver={} (no APNs token registered)" if bridge.kind == "apple" else "skipped   receiver={} (no FCM token registered)"

    def table():
        return bridge.rows("SELECT * FROM tokens ORDER BY subscriber_hash")

    def filed(subscriber):
        return bool(bridge.rows("SELECT 1 FROM tokens WHERE subscriber_hash = ?", (subscriber.hex(),)))

    subscriber = os.urandom(16)
    register(subscriber)
    there, before = filed(subscriber), len(bridge.pushed())
    said, rtt = proved(bridge, at, {"subscriber_hash": subscriber}, f"{at}: removed for {subscriber.hex()}")
    gone = not filed(subscriber)
    woken = tells(bridge, skipped.format(subscriber.hex()),
                  lambda: bridge.packet(OLD_WAKES[bridge.kind], {"receiver": subscriber, "message": os.urandom(32)}))
    time.sleep(QUIET)
    c.check("11", f"the removal as an app sends it when it changes to the new form: the map {{subscriber_hash}} as one packet straight to "
                  f"{at}, for a subscriber hash with a token filed, is proved: stock RNS at the rig had the proof {rtt} s after the send. "
                  f"The bridge removed the token and said so, as before, and an old wake for that subscriber hash is then skipped and "
                  f"gives no push", there and said and rtt is not None and gone and woken and len(bridge.pushed()) == before,
            [there, said, rtt, gone, woken, bridge.pushed()[before:]])

    subscriber, rows = os.urandom(16), table()
    said, rtt = proved(bridge, at, {"subscriber_hash": subscriber}, f"{at}: not found for {subscriber.hex()}")
    c.check("11", f"the same removal for a subscriber hash with no token filed is proved like any other ({rtt} s), and changes nothing: "
                  f"the bridge says as before that it found none, and its table of tokens is as it was ({len(rows)} rows)",
            said and rtt is not None and table() == rows, [said, rtt, len(rows), len(table())])

    rows, got = table(), []
    for wrong, why in (({"subscriber_hash": subscriber[:8]}, "subscriber_hash must be 16 bytes"), (b"\xc1 no msgpack", "cannot parse msgpack map")):
        got.append(proved(bridge, at, wrong, f"{at}: rejected — {why}"))
    c.check("11", f"a packet of another form at {at}, a map whose subscriber hash is not 16 bytes and bytes that are no msgpack, is proved "
                  f"like any other ({' and '.join(f'{rtt} s' for _, rtt in got)}), is refused in the log as before, and changes nothing",
            all(said and rtt is not None for said, rtt in got) and table() == rows, [got, len(rows), len(table())])


def heard(rig, bridge):
    """When the rig heard each of the bridge's addresses announced, in seconds after the bridge's start."""
    names = {address: name for name, address in bridge.addresses.items()}
    with rig.heard_more:
        return [[names[entry[1]], round(entry[0] - bridge.started, 2)] for entry in rig.heard_else if entry[1] in names]


def old_apple(rig, c, bridge):
    """The Apple bridge's old forms: apns.register, rfed.apns, apns.unregister and apns.relay."""
    P, S = bridge.PRODUCTION, bridge.SANDBOX
    BOTH_WAYS = ((False, "straight to the address"), (True, "on a link to it"))

    def token():
        return os.urandom(32).hex()

    def filed(subscriber):
        rows = bridge.rows("SELECT apns_token, env, registered, updated FROM tokens WHERE subscriber_hash = ?", (subscriber.hex(),))
        return list(rows[0]) if rows else None

    def count():
        return bridge.rows("SELECT COUNT(*) FROM tokens")[0][0]

    def registered(at, link, subscriber, value, env):
        return tells(bridge, f"apns.register: token stored for {subscriber.hex()} env={env}", lambda: bridge.packet(at, value, link))

    # ---- each way to register
    first = None
    for at in ("apns.register", "rfed.apns"):
        for link, how in BOTH_WAYS:
            subscriber, mine = os.urandom(16), token()
            took = registered(at, link, subscriber, {"subscriber_hash": subscriber, "apns_token": mine, "env": "sandbox"}, "sandbox")
            row = filed(subscriber)
            first = first or (subscriber, row)
            c.check(OLD, f"{at}, one packet {how}: the map {{subscriber_hash, apns_token, env}} files the token under the subscriber "
                         f"hash, with its environment and the time",
                    took and row is not None and row[:2] == [mine, "sandbox"] and row[2] == row[3] and abs(row[2] - time.time()) < 60, row)

    # ---- the env field
    envs = [(None, "production"), ("production", "production"), ("prod", "production"), ("sandbox", "sandbox"),
            ("development", "sandbox"), ("dev", "sandbox"), (" Sandbox ", "sandbox")]
    got = []
    for given, kept in envs:
        subscriber = os.urandom(16)
        value = {"subscriber_hash": subscriber, "apns_token": token(), **({} if given is None else {"env": given})}
        took = registered("apns.register", False, subscriber, value, kept)
        got.append([given, (filed(subscriber) or [None, None])[1] if took else "nothing was filed"])
    c.check(OLD, "the env field: with none the token is filed as the bridge's settings have it (sandbox = false: production); "
                 "production and prod are production; sandbox, development and dev are sandbox, in any case and with spaces around",
            got == [[given, kept] for given, kept in envs], got)
    subscriber, before = os.urandom(16), count()
    refused = tells(bridge, "apns.register: rejected — env must be 'sandbox' or 'production', got \"staging\"",
                    lambda: bridge.packet("apns.register", {"subscriber_hash": subscriber, "apns_token": token(), "env": "staging"}))
    c.check(OLD, "any other env is refused: the bridge says so in its log and files nothing",
            refused and filed(subscriber) is None and count() == before, [refused, filed(subscriber)])

    # ---- the token and the subscriber hash
    subscriber, mine = os.urandom(16), token()
    took = registered("apns.register", False, subscriber, {"subscriber_hash": subscriber, "apns_token": mine.upper()}, "production")
    c.check(OLD, "a token is 64 hex characters, filed in lower case whatever case it came in", took and filed(subscriber)[0] == mine, filed(subscriber))
    before, refusals = count(), []
    for wrong in (mine[:63], mine + "0", "zz" * 32, ""):
        other = os.urandom(16)
        refusals.append(tells(bridge, "apns.register: rejected — apns_token must be 64-char lowercase hex",
                              lambda: bridge.packet("apns.register", {"subscriber_hash": other, "apns_token": wrong})) and filed(other) is None)
    for wrong, says in (({"subscriber_hash": os.urandom(15), "apns_token": mine}, "subscriber_hash must be 16 bytes"),
                        ({"subscriber_hash": os.urandom(16).hex(), "apns_token": mine}, "subscriber_hash must be 16 bytes"),
                        ({"apns_token": mine}, "subscriber_hash must be 16 bytes"),
                        ([os.urandom(16), mine], "cannot parse msgpack map"),
                        (b"\xc1 no msgpack", "cannot parse msgpack map")):
        refusals.append(tells(bridge, f"apns.register: rejected — {says}", lambda: bridge.packet("apns.register", wrong)))
    c.check(OLD, "a token of another length or with other characters, a subscriber hash that is not 16 bytes of bin, and a packet that "
                 "is no map are each refused in the log, and nothing is filed",
            all(refusals) and count() == before, refusals)
    subscriber, row = first
    mine = token()
    took = registered("apns.register", False, subscriber, {"subscriber_hash": subscriber, "apns_token": mine, "env": "production"}, "production")
    again = filed(subscriber)
    c.check(OLD, "a second registration for a subscriber hash puts its token and environment in place of the first, and keeps the time "
                 "of the first registration", took and again[:3] == [mine, "production", row[2]] and again[3] >= row[3], [row, again])

    # ---- each way to remove a token
    for at, says, more in (("apns.register", "apns.register: {} for {} (unregister via missing token)", "the map without a token"),
                           ("rfed.apns", "apns.register: {} for {} (unregister via missing token)", "the map without a token"),
                           ("apns.unregister", "apns.unregister: {} for {}", "the map {subscriber_hash}")):
        for link, how in BOTH_WAYS:
            subscriber = os.urandom(16)
            registered("apns.register", False, subscriber, {"subscriber_hash": subscriber, "apns_token": token()}, "production")
            there = filed(subscriber) is not None
            gone = tells(bridge, says.format("removed", subscriber.hex()), lambda: bridge.packet(at, {"subscriber_hash": subscriber}, link))
            none = tells(bridge, says.format("not found", subscriber.hex()), lambda: bridge.packet(at, {"subscriber_hash": subscriber}, link))
            c.check(OLD, f"{at}, one packet {how}: {more} removes the subscriber's token, and once more finds none",
                    there and gone and filed(subscriber) is None and none, [there, gone, filed(subscriber), none])
    subscriber, mine = os.urandom(16), token()
    registered("apns.register", False, subscriber, {"subscriber_hash": subscriber, "apns_token": mine}, "production")
    gone = tells(bridge, f"apns.unregister: removed for {subscriber.hex()}",
                 lambda: bridge.packet("apns.unregister", {"subscriber_hash": subscriber, "apns_token": token()}))
    refused = tells(bridge, "apns.unregister: rejected — subscriber_hash must be 16 bytes",
                    lambda: bridge.packet("apns.unregister", {"subscriber_hash": subscriber[:8]}))
    c.check(OLD, "apns.unregister does not read a token in its map: the subscriber's token is removed. A subscriber hash that is not "
                 "16 bytes is refused in the log", gone and filed(subscriber) is None and refused, [gone, filed(subscriber), refused])
    removal_proved(c, bridge, lambda subscriber: registered("apns.register", False, subscriber,
                                                            {"subscriber_hash": subscriber, "apns_token": token()}, "production"))

    # ---- an old wake, and the push it gives
    def line(host, token, rfed, collapse=None):
        return apple_line(bridge, host, token, rfed, collapse)

    def woken(wake, env, link=False):
        """Send one old wake and wait until the bridge says it pushed it for `env`. The lines it then wrote."""
        before = len(bridge.pushed())
        pushed = tells(bridge, f"pushed    receiver={wake['receiver'].hex()} env={env}", lambda: bridge.packet("apns.relay", wake, link))
        time.sleep(QUIET)
        return bridge.pushed()[before:] if pushed else "the bridge did not say that it pushed"

    start = len(bridge.pushed())
    prod, sand, prod_token, sand_token = os.urandom(16), os.urandom(16), token(), token()
    registered("apns.register", False, prod, {"subscriber_hash": prod, "apns_token": prod_token, "env": "production"}, "production")
    registered("apns.register", False, sand, {"subscriber_hash": sand, "apns_token": sand_token, "env": "sandbox"}, "sandbox")
    sender, channel, message = os.urandom(16), os.urandom(16), os.urandom(32)
    whole = {"receiver": prod, "sender": sender, "channel": channel, "message": message}
    as_hex = {"receiver": prod.hex(), "sender": sender.hex(), "channel": channel.hex(), "message": message.hex()}
    lines = woken(whole, "production")
    c.check(OLD, "an old wake, one packet {receiver, sender, channel, message} straight to apns.relay, for a production token: one push "
                 "to Apple's production host and to no other, for that token, with today's headers (topic, push type, priority 10, and "
                 "the message's hash as apns-collapse-id) and today's body: aps as the settings have it, and under rfed the four as hex",
            lines == [line(P, prod_token, as_hex, message.hex())], lines)
    lines = woken({**whole, "receiver": sand}, "production")
    c.check(OLD, "the same wake for a sandbox token is sent to both hosts, the sandbox host first and then the production host, alike "
                 "but for the host", lines == [line(host, sand_token, {**as_hex, "receiver": sand.hex()}, message.hex()) for host in (S, P)], lines)
    lines = woken(whole, "production", link=True)
    c.check(OLD, "an old wake that comes on a link to apns.relay gives the same push", lines == [line(P, prod_token, as_hex, message.hex())], lines)
    lines = woken({"receiver": prod}, "production")
    c.check(OLD, "a wake that names only its receiver: under rfed the receiver alone, and no apns-collapse-id",
            lines == [line(P, prod_token, {"receiver": prod.hex()})], lines)
    lines = woken({"receiver": prod, "sender": sender[:15], "channel": channel, "message": message[:16]}, "production")
    c.check(OLD, "a sender or channel that is not 16 bytes, or a message that is not 32, is left out, and the push goes on without it",
            lines == [line(P, prod_token, {"receiver": prod.hex(), "channel": channel.hex()})], lines)
    before, unknown = len(bridge.pushed()), os.urandom(16)
    skipped = tells(bridge, f"skipped   receiver={unknown.hex()} (no APNs token registered)",
                    lambda: bridge.packet("apns.relay", {**whole, "receiver": unknown}))
    no_map = tells(bridge, "[dispatch_wake] cannot parse msgpack map", lambda: bridge.packet("apns.relay", [prod, sender, message]))
    no_receiver = tells(bridge, "[dispatch_wake] missing valid 'receiver' key", lambda: bridge.packet("apns.relay", {"message": message}))
    tells(bridge, f"apns.unregister: removed for {sand.hex()}", lambda: bridge.packet("apns.unregister", {"subscriber_hash": sand}))
    removed = tells(bridge, f"skipped   receiver={sand.hex()} (no APNs token registered)",
                    lambda: bridge.packet("apns.relay", {**whole, "receiver": sand}))
    time.sleep(QUIET)
    c.check(OLD, "a wake for a receiver the bridge has no token for is skipped, and the log says so; so is one for a receiver whose token "
                 "was removed. A packet that is no map, or a map without a 16-byte receiver, is dropped with a line in the log. None of "
                 "them gives a push", skipped and no_map and no_receiver and removed and len(bridge.pushed()) == before,
            [skipped, no_map, no_receiver, removed, len(bridge.pushed()) - before])
    c.check(OLD, "in all the bridge wrote one line for each push to each host, and no other: six lines for the five pushes",
            len(bridge.pushed()) - start == 6, len(bridge.pushed()) - start)
    return prod, prod_token, lambda: woken(whole, "production"), lambda: [line(P, prod_token, as_hex, message.hex())]


def old_google(rig, c, bridge):
    """The Google bridge's old forms: fcm.register, fcm.unregister and rfed.notify."""
    BOTH_WAYS = ((False, "straight to the address"), (True, "on a link to it"))

    def token():
        return "fcm-" + os.urandom(60).hex()

    def filed(subscriber):
        rows = bridge.rows("SELECT fcm_token, registered, updated FROM tokens WHERE subscriber_hash = ?", (subscriber.hex(),))
        return list(rows[0]) if rows else None

    def count():
        return bridge.rows("SELECT COUNT(*) FROM tokens")[0][0]

    def registered(link, subscriber, value):
        return tells(bridge, f"fcm.register: token stored for {subscriber.hex()}", lambda: bridge.packet("fcm.register", value, link))

    # ---- each way to register
    first = None
    for link, how in BOTH_WAYS:
        subscriber, mine = os.urandom(16), token()
        took = registered(link, subscriber, {"subscriber_hash": subscriber, "fcm_token": mine})
        row = filed(subscriber)
        first = first or (subscriber, row)
        c.check(OLD, f"fcm.register, one packet {how}: the map {{subscriber_hash, fcm_token}} files the token under the subscriber hash, "
                     f"with the time", took and row is not None and row[0] == mine and row[1] == row[2] and abs(row[1] - time.time()) < 60, row)

    # ---- the token and the subscriber hash
    subscriber, mine = os.urandom(16), token()
    took = registered(False, subscriber, {"subscriber_hash": subscriber, "fcm_token": f"  {mine}\n"})
    c.check(OLD, "a token is filed without the spaces around it", took and filed(subscriber)[0] == mine, filed(subscriber))
    before, refusals = count(), []
    for wrong in ("", "   "):
        other = os.urandom(16)
        refusals.append(tells(bridge, "fcm.register: rejected — fcm_token must not be empty",
                              lambda: bridge.packet("fcm.register", {"subscriber_hash": other, "fcm_token": wrong})) and filed(other) is None)
    for wrong, says in (({"subscriber_hash": os.urandom(15), "fcm_token": mine}, "subscriber_hash must be 16 bytes"),
                        ({"subscriber_hash": os.urandom(16).hex(), "fcm_token": mine}, "subscriber_hash must be 16 bytes"),
                        ({"fcm_token": mine}, "subscriber_hash must be 16 bytes"),
                        ([os.urandom(16), mine], "cannot parse msgpack map"),
                        (b"\xc1 no msgpack", "cannot parse msgpack map")):
        refusals.append(tells(bridge, f"fcm.register: rejected — {says}", lambda: bridge.packet("fcm.register", wrong)))
    c.check(OLD, "an empty token, a subscriber hash that is not 16 bytes of bin, and a packet that is no map are each refused in the "
                 "log, and nothing is filed", all(refusals) and count() == before, refusals)
    subscriber, row = first
    mine = token()
    took = registered(False, subscriber, {"subscriber_hash": subscriber, "fcm_token": mine})
    again = filed(subscriber)
    c.check(OLD, "a second registration for a subscriber hash puts its token in place of the first, and keeps the time of the first "
                 "registration", took and again[:2] == [mine, row[1]] and again[2] >= row[2], [row, again])

    # ---- each way to remove a token
    for at, says, more in (("fcm.register", "fcm.register: {} for {} (unregister via missing token)", "the map without a token"),
                           ("fcm.unregister", "fcm.unregister: {} for {}", "the map {subscriber_hash}")):
        for link, how in BOTH_WAYS:
            subscriber = os.urandom(16)
            registered(False, subscriber, {"subscriber_hash": subscriber, "fcm_token": token()})
            there = filed(subscriber) is not None
            gone = tells(bridge, says.format("removed", subscriber.hex()), lambda: bridge.packet(at, {"subscriber_hash": subscriber}, link))
            none = tells(bridge, says.format("not found", subscriber.hex()), lambda: bridge.packet(at, {"subscriber_hash": subscriber}, link))
            c.check(OLD, f"{at}, one packet {how}: {more} removes the subscriber's token, and once more finds none",
                    there and gone and filed(subscriber) is None and none, [there, gone, filed(subscriber), none])
    subscriber = os.urandom(16)
    registered(False, subscriber, {"subscriber_hash": subscriber, "fcm_token": token()})
    gone = tells(bridge, f"fcm.unregister: removed for {subscriber.hex()}",
                 lambda: bridge.packet("fcm.unregister", {"subscriber_hash": subscriber, "fcm_token": token()}))
    refused = tells(bridge, "fcm.unregister: rejected — subscriber_hash must be 16 bytes",
                    lambda: bridge.packet("fcm.unregister", {"subscriber_hash": subscriber[:8]}))
    c.check(OLD, "fcm.unregister does not read a token in its map: the subscriber's token is removed. A subscriber hash that is not "
                 "16 bytes is refused in the log", gone and filed(subscriber) is None and refused, [gone, filed(subscriber), refused])
    removal_proved(c, bridge, lambda subscriber: registered(False, subscriber, {"subscriber_hash": subscriber, "fcm_token": token()}))

    # ---- an old wake, and the push it gives
    def line(token, data):
        return google_line(bridge, token, data)

    def woken(wake, link=False):
        """Send one old wake and wait until the bridge says it pushed it. The lines it then wrote."""
        before = len(bridge.pushed())
        pushed = tells(bridge, f"pushed    receiver={wake['receiver'].hex()}", lambda: bridge.packet("rfed.notify", wake, link))
        time.sleep(QUIET)
        return bridge.pushed()[before:] if pushed else "the bridge did not say that it pushed"

    start = len(bridge.pushed())
    receiver, mine = os.urandom(16), token()
    registered(False, receiver, {"subscriber_hash": receiver, "fcm_token": mine})
    sender, channel, message = os.urandom(16), os.urandom(16), os.urandom(32)
    whole = {"receiver": receiver, "sender": sender, "channel": channel, "message": message}
    as_hex = {"receiver": receiver.hex(), "sender": sender.hex(), "channel": channel.hex(), "message": message.hex()}
    lines = woken(whole)
    c.check(OLD, "an old wake, one packet {receiver, sender, channel, message} straight to the bridge's rfed.notify: one push, today's "
                 "data message to Google's host for the bridge's project, for that token, with the four as hex for its data and "
                 "today's android block (priority HIGH, the app's package, ttl 30s)", lines == [line(mine, as_hex)], lines)
    lines = woken(whole, link=True)
    c.check(OLD, "an old wake that comes on a link to rfed.notify gives the same push", lines == [line(mine, as_hex)], lines)
    lines = woken({"receiver": receiver})
    c.check(OLD, "a wake that names only its receiver: the receiver alone is its data", lines == [line(mine, {"receiver": receiver.hex()})], lines)
    lines = woken({"receiver": receiver, "sender": sender[:15], "channel": channel, "message": message[:16]})
    c.check(OLD, "a sender or channel that is not 16 bytes, or a message that is not 32, is left out, and the push goes on without it",
            lines == [line(mine, {"receiver": receiver.hex(), "channel": channel.hex()})], lines)
    before, unknown, away = len(bridge.pushed()), os.urandom(16), os.urandom(16)
    skipped = tells(bridge, f"skipped   receiver={unknown.hex()} (no FCM token registered)",
                    lambda: bridge.packet("rfed.notify", {**whole, "receiver": unknown}))
    no_map = tells(bridge, "[dispatch_wake] cannot parse msgpack map", lambda: bridge.packet("rfed.notify", [receiver, sender, message]))
    no_receiver = tells(bridge, "[dispatch_wake] missing valid 'receiver' key", lambda: bridge.packet("rfed.notify", {"message": message}))
    registered(False, away, {"subscriber_hash": away, "fcm_token": token()})
    tells(bridge, f"fcm.unregister: removed for {away.hex()}", lambda: bridge.packet("fcm.unregister", {"subscriber_hash": away}))
    removed = tells(bridge, f"skipped   receiver={away.hex()} (no FCM token registered)",
                    lambda: bridge.packet("rfed.notify", {**whole, "receiver": away}))
    time.sleep(QUIET)
    c.check(OLD, "a wake for a receiver the bridge has no token for is skipped, and the log says so; so is one for a receiver whose token "
                 "was removed. A packet that is no map, or a map without a 16-byte receiver, is dropped with a line in the log. None of "
                 "them gives a push", skipped and no_map and no_receiver and removed and len(bridge.pushed()) == before,
            [skipped, no_map, no_receiver, removed, len(bridge.pushed()) - before])
    c.check(OLD, "in all the bridge wrote one line for each push, and no other: four lines for the four pushes",
            len(bridge.pushed()) - start == 4, len(bridge.pushed()) - start)
    return receiver, mine, lambda: woken(whole), lambda: [line(mine, as_hex)]


def old_run(kind):
    """The old forms of one bridge, with no node: a scripted device on stock RNS, and the bridge."""
    def body(rig, c, cleanup):
        built = RustBridge.built(kind)
        c.check(OLD, f"{RustBridge.LABELS[kind]} is built on this machine, at {RustBridge.program(kind)}", built is not None, built)
        if built is None:
            return
        c.note(OLD, f"{RustBridge.LABELS[kind]} was built from", built)
        bridge = RustBridge(rig, None, kind, f"{kind}-old")
        cleanup(bridge.stop)
        bridge.start()
        c.note(OLD, "when the rig heard each of its addresses announced, in seconds after its start", heard(rig, bridge))
        receiver, token, woken, expected = (old_apple if kind == "apple" else old_google)(rig, c, bridge)

        # ---- nothing left this machine, and the tokens are kept over a restart
        sockets = bridge.sockets()
        c.check(OLD, "after all those pushes every network socket the bridge holds is on 127.0.0.1: it contacted neither Apple nor "
                     "Google (its setting write_pushes_to names the file each push was written to)",
                sockets and all("127.0.0.1:" in each and "->127.0.0.1:" in each for each in sockets), sockets)
        rows = bridge.rows("SELECT * FROM tokens ORDER BY subscriber_hash")
        how = bridge.stop()
        bridge.start()
        again = bridge.rows("SELECT * FROM tokens ORDER BY subscriber_hash")
        lines = woken()
        c.check(OLD, f"the bridge stops when it is told to; started again it holds every token it held ({len(rows)} rows, each as it "
                     f"was), and an old wake gives the same push as before", bridge.stopped(how) and rows and again == rows and lines == expected(),
                [how, len(rows), len(again), lines])
        proofs = bridge.proofs()
        removal = proofs.pop(REMOVALS[kind], [0, 0])
        c.check("11", f"the bridge's old removal address proves every packet that reaches it: stock RNS at the rig has the proof of each of "
                      f"the {sum(removal)} packets it sent straight to {REMOVALS[kind]} in this run, removals of a token and of none, maps "
                      f"with a token in them, and packets of other forms", removal[0] > 0 and removal[1] == 0, removal)
        others = [name for name in ADDRESSES[kind] if name not in (REMOVALS[kind], "rfed.push")]
        c.check(OLD, f"the bridge's other old addresses prove nothing, as before: of the {sum(sum(each) for each in proofs.values())} packets "
                     f"the rig sent straight to them in this run ({', '.join(f'{sum(each)} to {name}' for name, each in proofs.items())}), "
                     f"none was proved. Stock RNS at the rig kept a receipt for each, and reported each unproved when its time for a "
                     f"proof was over ({proof_time(bridge.address):.0f} s to an address one hop away)",
                sorted(proofs) == sorted(others) and all(proved == 0 and unproved > 0 for proved, unproved in proofs.values()), proofs)
        panics = [line for line in bridge.lines if "panicked" in line or "PANIC" in line]
        c.check(OLD, "the bridge wrote no panic", not panics, panics[:3])
    return body


# ---- the new form (RFed.md sections 6.3 and 6.4) ------------------------------------------

def pushed_new(bridge, wake_address, id=None, wake=None):
    """Send the bridge one wake packet of the new form as a node sends it (section 6.3), [wake address,
    id, encrypted wake], and wait until the bridge says it pushed for that wake address. Returns
    (id, the encrypted wake, the lines the bridge then wrote)."""
    id, wake = id or os.urandom(16), os.urandom(150) if wake is None else wake
    before = len(bridge.pushed())
    said = f"pushed    wake_address={wake_address.hex()}" + (" env=production" if bridge.kind == "apple" else "")
    pushed = tells(bridge, said, lambda: bridge.packet("rfed.push", [wake_address, id, wake]))
    time.sleep(QUIET)
    return id, wake, bridge.pushed()[before:] if pushed else "the bridge did not say that it pushed"


def pushed_old(bridge, wake):
    """Send the bridge one old wake, a map, and wait until it says it pushed it. The lines it then wrote."""
    before = len(bridge.pushed())
    said = f"pushed    receiver={wake['receiver'].hex()}" + (" env=production" if bridge.kind == "apple" else "")
    pushed = tells(bridge, said, lambda: bridge.packet(OLD_WAKES[bridge.kind], wake))
    time.sleep(QUIET)
    return bridge.pushed()[before:] if pushed else "the bridge did not say that it pushed"


def new_lines(bridge, token, environment, id, wake):
    """The lines the bridge writes for one push of the new form (the block at the end of section 6.4)."""
    carried = {"id": id.hex(), "wake": base64.b64encode(wake).decode("ascii")}
    if bridge.kind == "google":
        return [google_line(bridge, token, carried)]
    hosts = (bridge.SANDBOX, bridge.PRODUCTION) if environment == "sandbox" else (bridge.PRODUCTION,)
    return [apple_line(bridge, host, token, carried, id.hex()) for host in hosts]


def dropped(bridge, why, value, link=False, **fields):
    """Send the bridge one packet at rfed.push that gives no push, straight to the address or with
    `link` on a new link to it, and wait for the line the bridge writes about it. True when it
    wrote the line and no push."""
    before = len(bridge.pushed())
    opened = bridge.packet("rfed.push", value, link)
    try:
        bridge.wait_dropped(why, **fields)
        said = True
    except TestFailure:
        said = False
    if opened is not None:
        time.sleep(QUIET)
        opened.teardown()
    return said and len(bridge.pushed()) == before


def its_address(rig, c, bridge):
    """The bridge's one more address, and what its announce carries as stock RNS took it in."""
    named = list(bridge.addresses)
    under = all(bridge.to(name).hash == bridge.addresses[name] for name in named)
    c.check("6.4", f"({bridge.label}) it has one more address, rfed.push, under the bridge's own identity like its others: "
                   f"{len(ADDRESSES[bridge.kind])} addresses in all ({', '.join(ADDRESSES[bridge.kind])})",
            named == ADDRESSES[bridge.kind] and under, named)
    carries = [RNS.Identity.recall_app_data(bridge.address), RNS.Identity.current_ratchet_id(bridge.address)]
    c.check("6.3", f"({bridge.label}) the announce of its rfed.push, as stock RNS took it in, has no app_data and no ratchet: Reticulum "
                   f"encrypts a wake packet for it to the bridge's own key", carries == [None, None], carries)


def introduce(node, c, bridge, mark):
    """Have the node come to know the bridge's rfed.push the way a node does in use: the bridge's
    announces leave it one at a time from its start, rfed.push last, and a node that has a wake due
    through the bridge before it has heard that one learns it by asking (section 6.3): the wake
    waits for the answer, goes, and is proved. `mark` is the node's line before the bridge started."""
    rig = node.rig
    time.sleep(QUIET)       # what the node's Reticulum takes in of the announces at the bridge's start, it has by now
    took = [name for name, address in bridge.addresses.items() if node.log_lines(took_path(address), mark)]
    scout, sender = Device("scout"), Device("scout's sender")
    scout.alias = Alias(rig, "scout's alias")       # it registers a relay through the bridge, and no token at the bridge
    session, _ = scout.hello(node)
    run.relay(session, scout.alias, bridge)
    session.close()
    s, _ = sender.hello(node)
    at = len(node.lines)
    first = run.hand_up(s, sender.message_to(scout.identity, "the first wake that is due through the bridge"))
    s.close()
    told = run.ended(node, scout.alias, transient_id(first), at)
    if "rfed.push" in took:
        c.check("6.3", f"({bridge.label}) the node's Reticulum took in the bridge's rfed.push from the announces at the bridge's start "
                       f"(of its {len(bridge.addresses)} addresses it took in: {', '.join(took)}): the first wake that is due through "
                       f"the bridge goes at once and is proved", told == ["try 1", "proved 1"], told)
        return
    learned = run.in_turn(node, at, f"waits for a path to the bridge {run.pretty(bridge.address)} and for its key: the network was asked",
                          took_path(bridge.address), f"{run.wake_of(scout.alias, transient_id(first))} left, ")
    c.check("6.3", f"({bridge.label}) the port of Reticulum under the bridge sends the bridge's own announces one at a time, some seconds "
                   f"apart, and rfed.push is the last of its {len(bridge.addresses)}: half a second after the bridge's start the node's "
                   f"Reticulum has taken in {', '.join(took) or 'none'}. A wake that is due through the bridge before the node has heard "
                   f"its rfed.push waits: the node asks the network, the bridge answers with the announce of its rfed.push, the node "
                   f"has the path and the key, and then the wake's first packet goes and is proved. The bridge holds no token for "
                   f"that wake and sends no push, and proves the packet like any other (section 6.4)",
            told == ["asked", "try 1", "proved 1"] and learned and "rfed.push" not in took, [took, told, learned])


def late_bridge(rig, c, node, kind, cleanup):
    """A second bridge whose announces the node has not heard: it joins the node through a line of
    the rig's that is dead while the bridge announces, and that keeps what comes. So the announces
    of its start are read here as they left the bridge, and none of them reaches the node."""
    line = Tap(rig, node, f"{kind}-late-line", target=node.outside, listens=rig.port + 5, dark=True, keeps=True)
    cleanup(line.stop)
    late = RustBridge(rig, node, kind, f"{kind}-late", tap=line)
    cleanup(late.stop)
    late.start()
    names = {address: name for name, address in late.addresses.items()}

    def said():
        """Each announce that has left the bridge toward the node: [the address by its name, whether it answers
        a path request, whether it has a ratchet, bytes of app_data, seconds after the bridge's start]."""
        return [[names.get(bytes(address), bytes(address).hex()), answer, ratchet, app_data, round(when - late.started, 1)]
                for packet, when in line.packets(0, times=True) for address, answer, ratchet, app_data in announces_in([packet])]
    def stamped(announces):
        return [name for name, _, _, app_data, _ in announces if app_data == STAMP]
    ends = time.time() + ANNOUNCES_BOUND
    while len(stamped(said())) < len(late.addresses) and time.time() < ends:
        time.sleep(0.1)
    line.idle()         # and nothing comes behind them
    left = said()
    # An address announced before its stamp was made is announced once more with it.
    early = [name for name, _, _, app_data, _ in left if app_data == 0]
    firsts = list(dict.fromkeys(name for name, *_ in left))
    c.check("6.4", f"({late.label}) the bridge announces rfed.push like its other addresses, at its start and after them, in the order "
                   f"{', '.join(late.addresses)}. One announce of each of its {len(late.addresses)} addresses leaves it with the address's "
                   f"network stamp, and before it at most one without, made while the stamp was not ready. None has app_data of its own "
                   f"or a ratchet (read from the bridge's own connection, on a line that passed none of it on)",
            list(late.addresses) == ADDRESSES[kind] and firsts == ADDRESSES[kind] and sorted(stamped(left)) == sorted(ADDRESSES[kind])
            and len(early) == len(set(early)) and len(left) == len(early) + len(late.addresses)
            and not any(answer or ratchet for _, answer, ratchet, _, _ in left)
            and all(left.index(a) < left.index(b) for a in left for b in left if a[0] == b[0] and a[3] < b[3]),
            left)
    c.note("6.4", f"when each of those announces left {late.label}, in seconds after its start (the port of Reticulum under it sends a "
                  f"program's own announces one at a time on a connection)", [[each[0], each[4]] for each in left])
    line.light()
    late.line = line
    return late


def lost_proof(node, c, late):
    """Sections 6.3 and 6.4 at a Rust bridge, read from the line between the node and the bridge: the
    proofs of the wakes that went through it, and a wake that arrives while its proof does not.
    `late` is the second bridge of `run.no_path`, which joined the node through a line of the rig's
    that keeps every packet. Every time here is Reticulum's own."""
    rig, line = node.rig, late.line

    def from_node():
        return sent_to(line.packets(1, times=True), late.address)

    def from_bridge():
        return proofs_in(line.packets(0, times=True), sizes=True)

    # ---- the two wakes of `no_path`, each proved at once
    time.sleep(QUIET)
    packets, proofs = from_node(), from_bridge()
    sizes = sorted({size for _, _, size in proofs})
    form = {64: "a signature of 64 bytes, as stock Reticulum sends it", 96: "the packet's whole hash and a signature, 96 bytes"}
    c.check("6.3", f"({late.label}) the two wakes that went through this bridge, read from the line between the node and the bridge: each "
                   f"was one packet for the bridge's rfed.push, and the port of Reticulum under the bridge sent one proof for each, "
                   f"which names that packet's hash and came after it. A proof's data is "
                   f"{' or '.join(form.get(size, f'{size} bytes') for size in sizes) or 'not seen'}. Stock RNS at the node took both: the "
                   f"node wrote that each wake was proved at its first try",
            len(packets) == 2 and [proof[0] for proof in proofs] == [hash for hash, _ in packets]
            and all(proof[1] >= packet[1] for proof, packet in zip(proofs, packets)) and set(sizes) <= set(form),
            [len(packets), len(proofs), sizes])

    # ---- a wake that arrives, and its proof does not
    moe, sender = Device("moe"), Device("lost-proof sender")
    moe.alias = Alias(rig, "moe's alias")
    late.register(moe.alias, "moe's token", "production" if late.kind == "apple" else None)
    session, _ = moe.hello(node)
    run.relay(session, moe.alias, late)
    session.close()
    s, _ = sender.hello(node)
    mark = len(node.lines)
    dark = line.goes_dark(1, 1)         # the line dies behind the node's next packet: the wake arrives, and its proof finds no way back
    message = run.hand_up(s, sender.message_to(moe.identity, "arrives, and its proof does not"))
    s.close()
    first = late.wait_push("moe's token")[0]
    went = dark.wait(NETWORK_BOUND)
    time.sleep(QUIET)                   # the bridge's proof has come to the line by now, and ended there
    line.light()
    hash = transient_id(message)
    told = run.ended(node, moe.alias, hash, mark, bound=2 * proof_time(late.address) + 2 * NETWORK_BOUND)
    second = late.wait_push("moe's token")[0]
    packets, proofs = from_node()[len(packets):], from_bridge()[len(proofs):]
    failed = node.log_lines(f"{run.wake_of(moe.alias, hash)} was not proved, ", mark)
    left = node.log_lines(f"{run.wake_of(moe.alias, hash)} left, ", mark)
    T = run.seconds_in(failed[0], "Reticulum gave") if failed else None
    waited = run.seconds_in(left[1], "try 2,") if len(left) == 2 else None
    c.check("6.3", f"({late.label}) a wake that arrives while its proof does not (the line between the node and the bridge went dead "
                   f"behind the wake's packet, and was back half a second later): the bridge wrote its push and sent its proof, "
                   f"which was lost. Reticulum at the node reported no proof when its {T} s were over; the node dropped the path, "
                   f"asked the network when those seconds had passed once more, had the bridge's answer, and sent the wake again "
                   f"{waited} s after the failure, as a new packet. That one was proved: two packets left the node, and the "
                   f"bridge sent a proof for each",
            told == ["try 1", "unproved 1", "asked", "try 2", "proved 2"] and went and len({hash for hash, _ in packets}) == 2
            and [proof[0] for proof in proofs] == [hash for hash, _ in packets]
            and T is not None and waited is not None and T <= waited < T + 0.5, [told, len(packets), len(proofs), T, waited])
    ids, id = [push["payload"]["rfed"]["id"] for push in (first, second)], run.wake_id(moe.alias.address, hash)
    c.check("6.4", f"({late.label}) a wake that reaches a bridge more than once makes a push each time, all with that one id: the bridge "
                   f"does not look whether it has seen a wake before. Two pushes for the device's token, and both carry the id of "
                   f"that wake" + (", which is the collapse id of both: Apple shows one notification" if late.collapses else
                                   ": the app shows one notification for one id"),
            ids == [id.hex()] * 2 and [push["collapse_id"] for push in (first, second)] == [id.hex() if late.collapses else None] * 2
            and all(same(moe.alias.open(push), [node.hash, hash, None]) for push in (first, second)) and late.no_push("moe's token"),
            [ids, id.hex()])


def added(rig, c, bridge):
    """What is added to the checks of section 6 at a Rust bridge. The wakes here are scripted: the
    rig sends the bridge the packet a node would send."""
    kind, label = bridge.kind, bridge.label
    env = "production" if kind == "apple" else None     # what a device registers with at a bridge of this kind
    ann, ben, cat = [Alias(rig, f"{name}'s alias") for name in ("ann", "ben", "cat")]
    start = bridge.tokens()

    def filed(alias):
        return bridge.tokens().get(alias.address.hex())

    # ---- no identity
    answers = [bridge.ask("/register", ["a token", env]), bridge.ask("/register", "no array at all"), bridge.ask("/register", None),
               bridge.ask("/unregister", None), bridge.ask("/unregister", ["something"])]
    c.check("6.4", f"({label}) a request on a link with no identity is refused [false, \"no_identity\"] whatever its data: /register "
                   f"with data of the right form and of another, /unregister with nil and with something else ({len(answers)} requests). "
                   f"Nothing is filed",
            run.all_are(answers, [False, "no_identity"]) and bridge.tokens() == start, run.others(answers, [False, "no_identity"]))

    # ---- a token, and data of another form
    took = bridge.register(ann, "ann's first token", env)
    first_id, first_wake, first_lines = pushed_new(bridge, ann.address)
    c.check("6.4", f"({label}) a wake packet for a wake address with a token gives one push, once, in the form of the block at the end of "
                   f"section 6.4: {'aps as the settings have it, under rfed the id as 32 hex characters and the wake as base64, and the id as apns-collapse-id' if kind == 'apple' else 'the data message of today with the two fields id (32 hex characters) and wake (base64) as its data, and the android block of today'}",
            same(took, [True]) and first_lines == new_lines(bridge, "ann's first token", env, first_id, first_wake), first_lines)
    forms = [None, True, "a token", b"", b"\xc1", [], ["a token"], ["a token", env, None], [b"a token", env], [5, env], [["a token"], env],
             ["a token", 5], ["a token", b"production"], ["a token", ["production"]], {"token": "a token", "environment": env}]
    if kind == "apple":
        forms += [["a token", None], ["a token", ""], ["a token", "Sandbox"], ["a token", "production "], ["a token", "prod"],
                  ["a token", "dev"], ["a token", "development"]]
    answers = {repr(form): bridge.ask("/register", form, ann) for form in forms}
    more = (", among them an environment that is neither \"sandbox\" nor \"production\": nil, another case, a space behind it, and the "
            "names that today's form also takes (prod, dev, development)") if kind == "apple" else ""
    c.check("6.4", f"({label}) /register on an identified link with data that is not [str token, "
                   f"{'str environment' if kind == 'apple' else 'str environment or nil'}] is refused [false, \"invalid\"] ({len(forms)} "
                   f"forms{more})", run.all_are(answers, [False, "invalid"]), run.others(answers, [False, "invalid"]))
    if kind == "google":
        taken = [bridge.register(cat, "cat's token", environment) for environment in (None, "production", "sandbox", "anything at all")]
        c.check("6.4", f"({label}) a Google bridge does not read the environment: nil, \"production\", \"sandbox\" and any other str are "
                       f"each answered [true], and the token is filed the same",
                run.all_are(taken, [True]) and filed(cat) == ["cat's token", None], [taken, filed(cat)])
        bridge.ask("/unregister", None, cat)
    forms = [[], "", 0, False, [None], {}, "nil", b"x"]
    answers = {repr(form): bridge.ask("/unregister", form, ann) for form in forms}
    c.check("6.4", f"({label}) /unregister on an identified link with data that is not nil is refused [false, \"invalid\"] ({len(forms)} "
                   f"forms)", run.all_are(answers, [False, "invalid"]), run.others(answers, [False, "invalid"]))
    c.check("6.4", f"({label}) none of the refused requests filed, changed or removed a token",
            bridge.tokens() == {**start, ann.address.hex(): ["ann's first token", bridge.files(env)]}, bridge.tokens())
    wrapped = umsgpack.packb(["cat's wrapped token", env])
    got = [bridge.ask("/register", wrapped, cat), filed(cat), bridge.ask("/unregister", b"", cat), filed(cat)]
    c.check("6.4", f"({label}; where it differs from the stand-in) the port of Reticulum under the bridge hands a request's data to the "
                   f"bridge as bytes: the content of a bin, and nothing for nil. So the bridge cannot tell an array from a bin that holds "
                   f"that array packed, nor nil from an empty bin: /register with such a bin is answered [true] and files the token, and "
                   f"/unregister with an empty bin is answered [true] and removes it. The stand-in refuses both as invalid",
            same(got, [[True], ["cat's wrapped token", bridge.files(env)], [True], None]), got)

    # ---- a second /register
    took = bridge.register(ann, "ann's second token", bridge.other)
    second_id, second_wake, second_lines = pushed_new(bridge, ann.address)
    c.check("6.4", f"({label}) a second /register puts its token in place of the first: one token is filed under the wake address, and "
                   f"the next wake's push is for the second token alone",
            same(took, [True]) and filed(ann) == ["ann's second token", bridge.files(bridge.other)]
            and second_lines == new_lines(bridge, "ann's second token", bridge.other, second_id, second_wake), [filed(ann), second_lines])
    if kind == "apple":
        hosts = [[line["host"] for line in lines] for lines in (first_lines, second_lines)]
        c.check("6.4", f"({label}) the push goes to Apple's host by the environment the token was registered with, as today's does: for "
                       f"a production token to the production host alone, and for a sandbox token to the sandbox host and then to the "
                       f"production host, alike but for the host",
                hosts == [[bridge.PRODUCTION], [bridge.SANDBOX, bridge.PRODUCTION]], hosts)

    # ---- another alias
    took = bridge.register(ben, "ben's token", env)
    ben_id, ben_wake, ben_lines = pushed_new(bridge, ben.address)
    ann_id, ann_wake, ann_lines = pushed_new(bridge, ann.address)
    removed = bridge.ask("/unregister", None, ben)
    c.check("6.4", f"({label}) another alias cannot move or remove a token: its /register files its token under its own wake address, "
                   f"each of the two wake addresses is pushed to with its own token, and its /unregister removes its own token and "
                   f"leaves the other as it was",
            same([took, removed], [[True], [True]]) and ben_lines == new_lines(bridge, "ben's token", env, ben_id, ben_wake)
            and ann_lines == new_lines(bridge, "ann's second token", bridge.other, ann_id, ann_wake)
            and filed(ben) is None and filed(ann) == ["ann's second token", bridge.files(bridge.other)], [ben_lines, ann_lines, bridge.tokens()])
    bridge.register(ben, "ben's token", env)
    moved = bridge.ask("/register", ["a token sent behind a second identify", env], ben, ann)
    after = [filed(ben), filed(ann)]
    removed = bridge.ask("/unregister", None, ben, ann)
    c.check("6.4", f"({label}) a link has one caller, the first identity proven on it (section 3.1): on a link identified with one alias "
                   f"and then with another, /register files under the first alias's wake address and /unregister removes there, and the "
                   f"second alias's token is as it was",
            same([moved, removed], [[True], [True]])
            and after == [["a token sent behind a second identify", bridge.files(env)], ["ann's second token", bridge.files(bridge.other)]]
            and [filed(ben), filed(ann)] == [None, ["ann's second token", bridge.files(bridge.other)]], [moved, after, removed, bridge.tokens()])

    # ---- /unregister
    removed = bridge.ask("/unregister", None, ann)
    gone = dropped(bridge, "no token for the wake address", [ann.address, os.urandom(16), os.urandom(150)], address=ann.address.hex())
    again = bridge.ask("/unregister", None, ann)
    c.check("6.4", f"({label}) /unregister nil removes the caller's token: the next wake for that wake address is dropped, and the log "
                   f"says so. /unregister is answered [true] also when there is no token",
            same([removed, again], [[True], [True]]) and gone and filed(ann) is None, [removed, gone, again])
    c.check("6.4", f"({label}) with every token of these checks removed, the bridge holds the tokens it held before them",
            bridge.tokens() == start, bridge.tokens())

    # ---- a wake for an unknown wake address, and packets of another form
    bridge.register(ben, "ben's token", env)
    unknown = os.urandom(16)
    c.check("6.4", f"({label}) a wake for a wake address the bridge has never heard of is dropped, and the log says so as it says today's "
                   f"skip", dropped(bridge, "no token for the wake address", [unknown, os.urandom(16), os.urandom(150)], address=unknown.hex()))
    address, id, wake = ben.address, os.urandom(16), os.urandom(150)
    whole = umsgpack.packb([address, id, wake])
    forms = {"an array of two": [address, id], "an array of four": [address, id, wake, b"more"],
             "a wake address of 15 bytes": [address[:15], id, wake], "a wake address of 17 bytes": [address + b"\x00", id, wake],
             "a wake address as hex text": [address.hex(), id, wake], "an id of 15 bytes": [address, id[:15], wake],
             "an id of 17 bytes": [address, id + b"\x00", wake], "the wake as text": [address, id, "a wake"],
             "nil for the wake": [address, id, None], "a map with the three under names": {"wake address": address, "id": id, "wake": wake},
             "an old wake, the map of today": {"receiver": address, "message": os.urandom(32)},
             "bytes that are no msgpack": b"\xc1 no msgpack", "one byte": b"\xc0", "a bin that holds a wake packet packed": umsgpack.packb(whole)}
    results = {name: dropped(bridge, "not a wake packet", value, bytes=len(value if isinstance(value, bytes) else umsgpack.packb(value)))
               for name, value in forms.items()}
    c.check("6.3", f"({label}) a packet at rfed.push that is not [bin(16) wake address, bin(16) id, bin encrypted wake] is dropped with a "
                   f"line in the log and gives no push, though the wake address it names has a token ({len(forms)} forms: "
                   f"{', '.join(forms)})", all(results.values()), [name for name, ok in results.items() if not ok])
    c.check("6.3", f"({label}; where it differs from the stand-in) a wake packet with one more byte behind its array is dropped as well: "
                   f"the bridge takes a packet that is one msgpack value and nothing more, where the stand-in does not look behind the "
                   f"array", dropped(bridge, "not a wake packet", whole + b"\xc0", bytes=len(whole) + 1))
    c.check("6.3", f"({label}) a wake packet is one packet to the address: the same bytes sent on a link to rfed.push are dropped with "
                   f"a line in the log and give no push, as they give none at the stand-in",
            dropped(bridge, "on a link", [address, id, wake], link=True, bytes=len(whole)))
    again_id, again_wake, again_lines = pushed_new(bridge, address, id, wake)
    c.check("6.3", f"({label}) and the same three as one packet to the address give the push",
            again_lines == new_lines(bridge, "ben's token", env, id, wake), again_lines)
    empty_id, empty_wake, empty_lines = pushed_new(bridge, address, wake=b"")
    c.check("6.3", f"({label}) the bridge does not look into the encrypted wake: a wake packet whose third element is an empty bin gives "
                   f"a push with an empty wake, as at the stand-in", empty_lines == new_lines(bridge, "ben's token", env, empty_id, b""),
            empty_lines)

    # ---- a long token
    long = "long-" + os.urandom(400).hex()
    took = bridge.register(cat, long, env)
    long_id, long_wake, long_lines = pushed_new(bridge, cat.address)
    c.check("6.4", f"({label}) a token longer than one packet holds ({len(long)} characters; Reticulum sends such a request as a "
                   f"Resource) is registered and answered [true] all the same, and the push is for that token",
            same(took, [True]) and filed(cat) == [long, bridge.files(env)] and long_lines == new_lines(bridge, long, env, long_id, long_wake),
            [took, long_lines])
    odd = "a/b?c#d%e é"
    took = bridge.register(cat, odd, env)
    odd_id, odd_wake, odd_lines = pushed_new(bridge, cat.address)
    c.check("6.4", f"({label}; how this build reads it) the form of a token is not checked, as at the stand-in: any str is taken. "
                   + ("In the address of Apple's push it is one segment of the path, with every character that could end the segment "
                      "written as %XX" if kind == "apple" else "It is the token of the data message as it was given"),
            same(took, [True]) and odd_lines == new_lines(bridge, odd, env, odd_id, odd_wake)
            and (kind == "google" or [line["url"] for line in odd_lines] == [f"{bridge.PRODUCTION}/3/device/a%2Fb%3Fc%23d%25e%20%C3%A9"]),
            odd_lines)
    for alias in (ben, cat):
        bridge.ask("/unregister", None, alias)


def both_forms(rig, c, bridge):
    """Old and new at one bridge at once: a token of each kind, a wake of each kind, each push in its own form."""
    kind, label = bridge.kind, bridge.label
    env = "production" if kind == "apple" else None
    dan = Alias(rig, "dan's alias")
    both = dan.address      # the same 16 bytes as an old subscriber hash and as a new wake address: the two are filed apart
    message = os.urandom(32)
    if kind == "apple":
        old_token, at, field = os.urandom(32).hex(), "apns.register", "apns_token"
        stored, removed_text = f"apns.register: token stored for {both.hex()} env=production", f"apns.unregister: removed for {both.hex()}"
        skipped, away = f"skipped   receiver={both.hex()} (no APNs token registered)", "apns.unregister"
        old_lines = [apple_line(bridge, bridge.PRODUCTION, old_token, {"receiver": both.hex(), "message": message.hex()}, message.hex())]
        old_table = "SELECT apns_token FROM tokens WHERE subscriber_hash = ?"
    else:
        old_token, at, field = "fcm-" + os.urandom(60).hex(), "fcm.register", "fcm_token"
        stored, removed_text = f"fcm.register: token stored for {both.hex()}", f"fcm.unregister: removed for {both.hex()}"
        skipped, away = f"skipped   receiver={both.hex()} (no FCM token registered)", "fcm.unregister"
        old_lines = [google_line(bridge, old_token, {"receiver": both.hex(), "message": message.hex()})]
        old_table = "SELECT fcm_token FROM tokens WHERE subscriber_hash = ?"
    old_wake = {"receiver": both, "message": message}

    def old_filed():
        return [row[0] for row in bridge.rows(old_table, (both.hex(),))]

    def new_filed():
        return bridge.tokens().get(both.hex())

    took_old = tells(bridge, stored, lambda: bridge.packet(at, {"subscriber_hash": both, field: old_token}))
    took_new = bridge.register(dan, "dan's new token", env)
    c.check("6.4", f"({label}) a token of each kind at one bridge at once, under the same 16 bytes: one registered as today, with the "
                   f"unsigned map at {at}, and one with /register on an identified link. Each is filed in its own table",
            took_old and same(took_new, [True]) and old_filed() == [old_token] and new_filed() == ["dan's new token", bridge.files(env)],
            [took_old, took_new, old_filed(), new_filed()])
    lines = pushed_old(bridge, old_wake)
    id, wake, new = pushed_new(bridge, both)
    c.check("6.4", f"({label}) a wake of each kind, each push in its own form: an old wake at {OLD_WAKES[kind]} gives today's push for "
                   f"the old token, and a wake packet at rfed.push the new push for the new token",
            lines == old_lines and new == new_lines(bridge, "dan's new token", env, id, wake), [lines, new])
    before = len(bridge.pushed())
    crossed = tells(bridge, "[dispatch_wake] cannot parse msgpack map", lambda: bridge.packet(OLD_WAKES[kind], [both, id, wake]))
    other = dropped(bridge, "not a wake packet", old_wake, bytes=len(umsgpack.packb(old_wake)))
    time.sleep(QUIET)
    c.check("6.4", f"({label}) neither address takes the other's wake: a wake packet of the new form at {OLD_WAKES[kind]}, and an old wake "
                   f"at rfed.push, are each dropped with a line in the log, and neither gives a push",
            crossed and other and len(bridge.pushed()) == before, [crossed, other, bridge.pushed()[before:]])
    gone = bridge.ask("/unregister", None, dan)
    lines = pushed_old(bridge, old_wake)
    none = dropped(bridge, "no token for the wake address", [both, os.urandom(16), wake], address=both.hex())
    c.check("6.4", f"({label}) /unregister removes the new form's token and leaves the old form's: the old wake still gives today's push, "
                   f"and a wake packet of the new form is dropped",
            same(gone, [True]) and old_filed() == [old_token] and new_filed() is None and lines == old_lines and none, [gone, lines, none])
    bridge.register(dan, "dan's new token", env)
    away_said = tells(bridge, removed_text, lambda: bridge.packet(away, {"subscriber_hash": both}))
    old_skipped = tells(bridge, skipped, lambda: bridge.packet(OLD_WAKES[kind], old_wake))
    id, wake, new = pushed_new(bridge, both)
    c.check("6.4", f"({label}) and the map at {away} removes the old form's token and leaves the new form's: the old wake is skipped, and "
                   f"a wake packet of the new form still gives its push",
            away_said and old_skipped and old_filed() == [] and new_filed() == ["dan's new token", bridge.files(env)]
            and new == new_lines(bridge, "dan's new token", env, id, wake), [away_said, old_skipped, new])
    bridge.ask("/unregister", None, dan)


def restart_and_year(rig, c, bridge):
    """Tokens kept over a restart, and a token's year (sections 6.4 and 10)."""
    kind, label = bridge.kind, bridge.label
    env = "production" if kind == "apple" else None
    eve, fay = Alias(rig, "eve's alias"), Alias(rig, "fay's alias")
    old_receiver, old_token = os.urandom(16), os.urandom(32).hex() if kind == "apple" else "fcm-" + os.urandom(60).hex()
    if kind == "apple":
        tells(bridge, f"apns.register: token stored for {old_receiver.hex()} env=production",
              lambda: bridge.packet("apns.register", {"subscriber_hash": old_receiver, "apns_token": old_token}))
    else:
        tells(bridge, f"fcm.register: token stored for {old_receiver.hex()}",
              lambda: bridge.packet("fcm.register", {"subscriber_hash": old_receiver, "fcm_token": old_token}))
    bridge.register(eve, "eve's token", env)
    bridge.register(fay, "fay's token", bridge.other)

    def tables():
        return [bridge.rows("SELECT * FROM tokens ORDER BY subscriber_hash"), bridge.rows("SELECT * FROM push_tokens ORDER BY wake_address")]

    def registered(alias):
        rows = bridge.rows("SELECT registered FROM push_tokens WHERE wake_address = ?", (alias.address.hex(),))
        return rows[0][0] if rows else None

    # ---- a restart
    before = tables()
    how = bridge.stop()
    bridge.start()
    after = tables()
    id, wake, lines = pushed_new(bridge, fay.address)
    c.check("6.4", f"({label}) the bridge stops when it is told to; started again it holds every token it held, of both forms "
                   f"({len(before[0])} and {len(before[1])} rows, each as it was), and a wake packet gives the push for a token "
                   f"registered before the restart",
            bridge.stopped(how) and len(before[0]) >= 1 and len(before[1]) >= 2 and after == before
            and lines == new_lines(bridge, "fay's token", bridge.other, id, wake), [how, before, after, lines])

    # ---- the year: the times are moved while the bridge is stopped
    bridge.stop()
    moved = [bridge.change("UPDATE push_tokens SET registered = registered - ? WHERE wake_address = ?", (YEAR - 3600, eve.address.hex())),
             bridge.change("UPDATE push_tokens SET registered = registered - ? WHERE wake_address = ?", (YEAR, fay.address.hex())),
             bridge.change("UPDATE tokens SET registered = registered - ?1, updated = updated - ?1 WHERE subscriber_hash = ?2",
                           (2 * YEAR, old_receiver.hex()))]
    before = tables()
    bridge.start()
    time.sleep(QUIET)
    held = [alias.address.hex() in bridge.tokens() for alias in (eve, fay)]
    id, wake, lines = pushed_new(bridge, eve.address)
    c.check("6.4", f"({label}) a token registered an hour less than a year ago (365 days) still gives its push",
            moved == [1, 1, 1] and lines == new_lines(bridge, "eve's token", env, id, wake), [moved, lines])
    ended = dropped(bridge, "the token ended", [fay.address, os.urandom(16), os.urandom(150)], address=fay.address.hex())
    rows = tables()
    c.check("6.4", f"({label}) a token ends one year after its last /register, and that is looked at when the token is used: the bridge "
                   f"started with the token a year old and still held it, with no timer and nothing at its start that removes it. The "
                   f"wake that then came for it gave no push, the log says why, and the token was removed there and then. The other "
                   f"tokens, of both forms, are as they were",
            held == [True, True] and ended and fay.address.hex() not in bridge.tokens() and rows[0] == before[0]
            and [row[0] for row in rows[1]] == [row[0] for row in before[1] if row[0] != fay.address.hex()], [held, ended, rows])
    c.check("6.4", f"({label}) the next wake for that wake address is dropped as one for an address with no token",
            dropped(bridge, "no token for the wake address", [fay.address, os.urandom(16), os.urandom(150)], address=fay.address.hex()))
    lines = pushed_old(bridge, {"receiver": old_receiver})
    rfed = {"receiver": old_receiver.hex()}
    c.check("6.4", f"({label}) the year is the new form's alone: a token registered as today's apps do, two years ago, is still held, "
                   f"and an old wake for it still gives today's push. A token of today never ends by age",
            lines == ([apple_line(bridge, bridge.PRODUCTION, old_token, rfed)] if kind == "apple" else [google_line(bridge, old_token, rfed)])
            and tables()[0] == before[0], lines)
    was = registered(eve)
    took = [bridge.register(eve, "eve's token", env), bridge.register(fay, "fay's token", bridge.other)]
    now = [registered(eve), registered(fay)]
    id, wake, lines = pushed_new(bridge, fay.address)
    c.check("6.4", f"({label}) /register gives a token a year from then: registered again, the token that had an hour left has its "
                   f"year from now, and the token that had ended is registered anew and pushed to",
            run.all_are(took, [True]) and abs(was - (time.time() - YEAR + 3600)) < 120 and all(abs(each - time.time()) < 60 for each in now)
            and lines == new_lines(bridge, "fay's token", bridge.other, id, wake), [was, now, lines])
    for alias in (eve, fay):
        bridge.ask("/unregister", None, alias)


def new_run(kind):
    """The new form at one bridge: the checks of section 6 that tests/run.py runs against the stand-in,
    with the Rust bridge in its place, and what is added to them."""
    def body(rig, c, cleanup):
        built = RustBridge.built(kind)
        c.check("6.4", f"{RustBridge.LABELS[kind]} is built on this machine, at {RustBridge.program(kind)}", built is not None, built)
        if built is None:
            return
        c.note("6.4", f"{RustBridge.LABELS[kind]} was built from", built)
        # Reticulum's log level 7 at the node, as in the `wakes` run of tests/run.py: there it says when it takes in a path.
        node = Node(rig, f"{kind}-node", run.WAKES, outside=True, loglevel=7)
        cleanup(node.stop)
        node.start()
        mark = len(node.lines)
        bridge = RustBridge(rig, node, kind, f"{kind}-new")
        cleanup(bridge.stop)
        bridge.start()
        its_address(rig, c, bridge)
        introduce(node, c, bridge, mark)

        # ---- the checks of section 6 that run against the stand-in, with this bridge in its place
        run.through_a_bridge(node, c, bridge)
        late = run.no_path(node, c, cleanup, lambda: late_bridge(rig, c, node, kind, cleanup))

        # ---- what is added to them
        added(rig, c, bridge)
        both_forms(rig, c, bridge)
        restart_and_year(rig, c, bridge)
        lost_proof(node, c, late)
        how = late.stop()
        c.check("node", f"the second {late.label.removeprefix('the ')} stops when it is told to", late.stopped(how), how)
        proofs = bridge.proofs()
        new = proofs.pop("rfed.push", [0, 0])
        removal = proofs.pop(REMOVALS[kind], [0, 0])
        c.check("6.4", f"({bridge.label}) rfed.push proves every packet that reaches it and opens there, whatever it holds and whatever "
                       f"the bridge does with it: stock RNS at the rig has the proof of each of the {new[0]} packets it sent there "
                       f"itself in this run, wakes for an address the bridge does not know and packets of other forms among them. "
                       f"Of the bridge's old addresses, its removal address {REMOVALS[kind]} proves all in the same way (section 11): "
                       f"every packet the rig sent straight to it was proved ({removal[0]} of {sum(removal)}). The others prove nothing, "
                       f"as before: of the {sum(sum(each) for each in proofs.values())} packets the rig sent straight to them "
                       f"({', '.join(f'{sum(each)} to {name}' for name, each in proofs.items())}), none was proved",
                new[0] > 0 and new[1] == 0 and removal[0] > 0 and removal[1] == 0 and proofs
                and all(proved == 0 and unproved > 0 for proved, unproved in proofs.values()), [new, removal, proofs])
        sockets = bridge.sockets()
        c.check("6.4", f"({bridge.label}) after all those pushes every network socket the bridge holds is on 127.0.0.1: it contacted "
                       f"neither Apple nor Google", sockets and all("127.0.0.1:" in each and "->127.0.0.1:" in each for each in sockets), sockets)
        panics = [line for line in bridge.lines if "panicked" in line or "PANIC" in line]
        c.check("6.4", f"({bridge.label}) the bridge wrote no panic", not panics, panics[:3])
    return body


def database_run(kind):
    """A database written by the bridge as it is on RFed-rust's main, opened by the bridge with the
    new form, and then by the unchanged bridge again. The unchanged bridge has no setting that keeps
    it from Apple or Google, so it is sent registrations only, and never a wake."""
    def body(rig, c, cleanup):
        label = RustBridge.LABELS[kind]
        was, built = RustBridge.built(kind, unchanged=True), RustBridge.built(kind)
        c.check(OLD, f"{label} is built on this machine twice: as it is on RFed-rust's main, at {RustBridge.program(kind, True)}, and "
                     f"with the new form", was is not None and built is not None, [was, built])
        if was is None or built is None:
            return
        c.note(OLD, f"the unchanged {label.removeprefix('the ')} was built from", was)
        run.take_unstamped(cleanup)
        bridge = RustBridge(rig, None, kind, f"{kind}-db")
        cleanup(bridge.stop)
        apple = kind == "apple"
        at, field, table = ("apns.register", "apns_token", "apns_token") if apple else ("fcm.register", "fcm_token", "fcm_token")

        def token():
            return os.urandom(32).hex() if apple else "fcm-" + os.urandom(60).hex()

        def register(subscriber, mine, env=None, link=False, name=None):
            value = {"subscriber_hash": subscriber, field: mine, **({"env": env} if env else {})}
            said = f"{at}: token stored for {subscriber.hex()}" + (f" env={env or 'production'}" if apple else "")
            return tells(bridge, said, lambda: bridge.packet(name or at, value, link))

        def tables():
            return [row[0] for row in bridge.rows("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")]

        def rows():
            return bridge.rows("SELECT * FROM tokens ORDER BY subscriber_hash")

        # ---- the unchanged bridge writes the database
        bridge.start(unchanged=True)
        names = dict(bridge.addresses)
        one, two, three = (os.urandom(16), token()), (os.urandom(16), token()), (os.urandom(16), token())
        took = [register(*one, env="sandbox" if apple else None), register(*two, link=True),
                register(*three, name="rfed.apns" if apple else None)]
        written = rows()
        c.check(OLD, f"the unchanged bridge has no rfed.push address and no table for the new form; it files three tokens registered as "
                     f"today ({'at apns.register with an environment, on a link, and at rfed.apns' if apple else 'straight, on a link, and straight again'})",
                "rfed.push" not in names and tables() == ["tokens"] and all(took) and len(written) == 3, [list(names), tables(), took])
        how = bridge.stop()

        # ---- the bridge with the new form opens it
        bridge.start()
        same_addresses = all(bridge.addresses.get(name) == address for name, address in names.items())
        opened = rows()
        c.check(OLD, f"the bridge with the new form opens that database and loses nothing: every row of the table tokens is as the "
                     f"unchanged bridge wrote it ({len(written)} rows), the new form's tokens have a table of their own beside it, "
                     f"empty, and the bridge's old addresses are the ones it had",
                bridge.stopped(how) and opened == written and tables() == ["push_tokens", "tokens"]
                and bridge.rows("SELECT COUNT(*) FROM push_tokens")[0][0] == 0 and same_addresses and "rfed.push" in bridge.addresses,
                [how, tables(), same_addresses])
        message = os.urandom(32)
        lines = pushed_old(bridge, {"receiver": two[0], "message": message})
        rfed = {"receiver": two[0].hex(), "message": message.hex()}
        expected = [apple_line(bridge, bridge.PRODUCTION, two[1], rfed, message.hex())] if apple else [google_line(bridge, two[1], rfed)]
        c.check(OLD, "an old wake for a token that the unchanged bridge filed gives today's push at the bridge with the new form",
                lines == expected, lines)
        ann = Alias(rig, "ann's alias")
        four = (os.urandom(16), token())
        took = [bridge.register(ann, "ann's token", "production" if apple else None), register(*four)]
        id, wake, new = pushed_new(bridge, ann.address)
        both = rows()
        c.check(OLD, "at the bridge with the new form a token of the new form and one more of the old are registered beside them, and "
                     "the old rows stay as they were",
                same(took[0], [True]) and took[1] and new == new_lines(bridge, "ann's token", "production" if apple else None, id, wake)
                and len(both) == 4 and [row for row in both if row[0] != four[0].hex()] == written, [took, new])
        bridge.stop()

        # ---- and the unchanged bridge opens it again
        bridge.start(unchanged=True)
        again = rows()
        five = (os.urandom(16), token())
        took = register(*five)
        c.check(OLD, "the unchanged bridge opens the database again after the bridge with the new form has written to it: it holds every "
                     "old token, the one registered meanwhile too, and files another. It does not look at the new form's table, which "
                     "is still there with its token",
                again == both and took and len(rows()) == 5 and tables() == ["push_tokens", "tokens"]
                and bridge.rows("SELECT token FROM push_tokens") == [("ann's token",)], [len(again), took, tables()])
        how = bridge.stop()
        panics = [line for line in bridge.lines if "panicked" in line or "PANIC" in line]
        c.check(OLD, "neither bridge wrote a panic", bridge.stopped(how) and not panics, [how, panics[:3]])
    return body


def real_run(kind):
    """A real old-version node sends its own wake to the bridge with the new form. The node is the
    program RFed-rust built on this machine at an earlier commit (tests/device.py, RealOldNode), with a
    folder of its own. A device of the old protocol registers its token at the bridge and names the
    bridge to the node, as today's apps do, and sleeps; another publishes a post."""
    def body(rig, c, cleanup):
        label, apple = RustBridge.LABELS[kind], kind == "apple"
        built, old = RustBridge.built(kind), RealOldNode.built()
        c.check(OLD, f"{label} and the old-version node are built on this machine, the node at {RealOldNode.PROGRAM}",
                built is not None and old is not None, [built, old])
        if built is None or old is None:
            return
        c.note(OLD, "the old-version node was built from", old)
        run.take_unstamped(cleanup)
        real = RealOldNode(rig, f"{kind}-real-old", listens=0)
        cleanup(real.stop)
        real.start()
        bridge = RustBridge(rig, real, kind, f"{kind}-real", port=real.listens)        # it joins the old node's listener
        cleanup(bridge.stop)
        bridge.start()
        X = channel("bridges/real")
        sleeper = OldDevice(rig, "an old device that sleeps", hosts=False)
        publisher = OldDevice(rig, "an old device that publishes")
        # The old node files a device's relay under the device's lxmf.delivery address, and names that in its wake.
        receiver = RNS.Destination.hash(sleeper.identity, "lxmf", "delivery")
        token = os.urandom(32).hex() if apple else "fcm-" + os.urandom(60).hex()
        at, field = ("apns.register", "apns_token") if apple else ("fcm.register", "fcm_token")
        relay = bridge.addresses[OLD_WAKES[kind]]

        # ---- the device, as today's apps do it
        took = tells(bridge, f"{at}: token stored for {receiver.hex()}" + (" env=production" if apple else ""),
                     lambda: bridge.packet(at, {"subscriber_hash": receiver, field: token}))
        mark = len(real.lines)
        answers = [sleeper.subscribe(real, X), sleeper.notify(real, relay, X)]
        filed = real.wait_lines(f"notify/register stored channel={X.hex()}", 1, mark)
        c.check(OLD, f"(the old protocol, for what follows) a device of the old protocol registers its token at the bridge, with the "
                     f"unsigned map at {at}, subscribes to a channel at the real old-version node, and names the node the bridge's "
                     f"{OLD_WAKES[kind]} to wake it through: /rfed/notify/register, signed, on a link to the node's rfed.notify.register. "
                     f"The node answers true and says in its own log that it filed the relay under the device's lxmf.delivery address",
                took and same(answers, [[True, None], True]) and len(filed) == 1 and f"delivery={receiver.hex()} relay={relay.hex()}" in filed[0],
                [took, answers, run.tails(filed)])

        # ---- the node's own wake
        time.sleep(QUIET)       # the node asked the network for the bridge as it filed the relay: it has the answer by now
        before, mark, at_bridge = len(bridge.pushed()), len(real.lines), len(bridge.lines)
        post = b"a post for a device that sleeps"
        sent = publisher.publish(real, X, post)
        pushed = bool(bridge.wait_lines(f"pushed    receiver={receiver.hex()}" + (" env=production" if apple else ""), 1, at_bridge))
        time.sleep(QUIET)
        lines = bridge.pushed()[before:]
        message = RNS.Identity.full_hash(X + post).hex()        # the network message's hash, which the wake names
        rfed = {"receiver": receiver.hex(), "channel": X.hex(), "message": message}
        expected = [apple_line(bridge, bridge.PRODUCTION, token, rfed, message)] if apple else [google_line(bridge, token, rfed)]
        handed = real.log_lines("[handoff] ", mark) + real.log_lines("[notify", mark)
        c.check(OLD, f"the real old-version node's own wake gives today's push at the bridge with the new form. A post is published at "
                     f"the node for the channel; the node cannot reach the sleeping device, queues the post and sends its wake, one "
                     f"packet {{receiver, channel, message}}, to the bridge's {OLD_WAKES[kind]}. The bridge writes one push for the "
                     f"device's token: " + ("to Apple's production host, aps as the settings have it, under rfed the three as hex, and "
                                            "the message's hash as the apns-collapse-id" if apple else
                                            "today's data message with the three as hex, and today's android block")
                     + ". Nothing in this run but the node sent the bridge a wake",
                sent and pushed and lines == expected, [sent, pushed, run.tails(handed), lines])
        woken = real.log_lines("woken via 1 of 1 notify registration(s)", mark)
        c.check(OLD, "the old-version node says in its own log what it did: the post was queued for the device to pull, and the device "
                     "was woken through its one relay", len(woken) == 1 and "queued for pull" in woken[0], run.tails(handed))

        # ---- and the new form at the same bridge, in the same run
        alias = Alias(rig, "ann's alias")
        took = bridge.register(alias, "ann's token", "production" if apple else None)
        id, wake, new = pushed_new(bridge, alias.address)
        again = pushed_old(bridge, {"receiver": receiver})
        c.check(OLD, "the same bridge, beside it: a token of the new form is registered and a wake packet gives the new push, and a "
                     "scripted old wake for the old device's token still gives today's",
                same(took, [True]) and new == new_lines(bridge, "ann's token", "production" if apple else None, id, wake)
                and again == ([apple_line(bridge, bridge.PRODUCTION, token, {"receiver": receiver.hex()})] if apple
                              else [google_line(bridge, token, {"receiver": receiver.hex()})]), [took, new, again])
        sockets = {"the node": real.sockets(), "the bridge": bridge.sockets()}
        in_folder = real.command()[1:] == ["--config", real.folder] and real.folder.startswith(rig.log.rundir + os.sep)
        c.check(OLD, "the old-version node ran from a folder of its own under the run's folder, named on its command line, and neither "
                     "it nor the bridge holds a socket but on 127.0.0.1",
                in_folder and all(sockets.values()) and all(part.startswith("127.0.0.1:") for held in sockets.values() for each in held
                                                             for part in each.split(" ")[0].split("->")), sockets)
        panics = [line for line in bridge.lines if "panicked" in line or "PANIC" in line]
        c.check(OLD, "the bridge wrote no panic", not panics, panics[:3])
    return body


RUNS = {"apple-old": old_run("apple"), "google-old": old_run("google"), "apple-new": new_run("apple"), "google-new": new_run("google"),
        "apple-db": database_run("apple"), "google-db": database_run("google"), "apple-real": real_run("apple"), "google-real": real_run("google")}


def body(args):
    def run_body(log, c, cleanup):
        rig = Rig(log, args.base_port)
        stops = []

        def stop_all():
            return [stop() for stop in stops]
        cleanup(stop_all)
        for name in args.only or RUNS:
            log.note(f"---- {name}")
            try:
                RUNS[name](rig, c, stops.append)
            except TestFailure as failure:
                c.check("-", f"{name}: the run reached its end", False, str(failure))
            finally:
                stop_all()
    return run_body


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="The two Rust push bridges, checked against their old forms and RFed.md sections 6.3 and 6.4.")
    p.add_argument("--base-port", type=int, default=47160,
                   help="the 127.0.0.1 port the rig listens on; the node's own outside interface takes the next one (default %(default)s)")
    p.add_argument("--only", nargs="+", choices=list(RUNS), metavar="RUN", help="run only these: " + ", ".join(RUNS))
    p.add_argument("--tree", default=RustBridge.TREE, metavar="FOLDER",
                   help="the checkout under push-build whose bridges are run (default %(default)s). Another one holds bridges "
                        "that were broken on purpose, to see that these checks notice")
    args = p.parse_args()
    RustBridge.TREE = args.tree
    code = harness.run("bridges", body(args))
    os._exit(code)
