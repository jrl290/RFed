"""Relay TCP connections from a device on the house network to a listener on 127.0.0.1, byte for
byte, so that a device that cannot use `adb reverse` reaches the rig (tests/apps/rig.sh).

It is run on Apple's own Python (/usr/bin/python3), which macOS's firewall lets take
connections without asking, where the programs built for the rig would wait for someone to
answer the firewall's question. It reads nothing it relays. It writes a line when a device
connects and when it goes, with the bytes each way.

    lan_relay.py --listen <the test computer's address on the house network>:47332 --to 127.0.0.1:47330
"""

import argparse
import socket
import threading
import time


def say(text):
    now = time.time()
    print(f"{time.strftime('%H:%M:%S', time.localtime(now))}.{int(now * 1000) % 1000:03d} {text}", flush=True)


def pipe(source, sink, counts, which):
    try:
        while True:
            data = source.recv(65536)
            if not data:
                break
            sink.sendall(data)
            counts[which] += len(data)
    except OSError:
        pass
    for end in (source, sink):
        try:
            end.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def serve(device, address, to):
    try:
        rig = socket.create_connection(to)
    except OSError as e:
        say(f"{address[0]}:{address[1]} connected; the rig's listener at {to[0]}:{to[1]} refused it: {e}")
        device.close()
        return
    for end in (device, rig):
        end.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    say(f"{address[0]}:{address[1]} connected, relayed to {to[0]}:{to[1]}")
    counts = {"in": 0, "out": 0}
    threads = [threading.Thread(target=pipe, args=(device, rig, counts, "in"), daemon=True),
               threading.Thread(target=pipe, args=(rig, device, counts, "out"), daemon=True)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    device.close()
    rig.close()
    say(f"{address[0]}:{address[1]} gone: {counts['in']} bytes from it, {counts['out']} to it")


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--listen", required=True, help="address:port on the house network")
    p.add_argument("--to", required=True, help="address:port of the rig's listener")
    args = p.parse_args()
    host, port = args.listen.rsplit(":", 1)
    to_host, to_port = args.to.rsplit(":", 1)
    listener = socket.create_server((host, int(port)))
    say(f"relaying {host}:{port} to {to_host}:{to_port}")
    while True:
        device, address = listener.accept()
        threading.Thread(target=serve, args=(device, address, (to_host, int(to_port))), daemon=True).start()


if __name__ == "__main__":
    main()
