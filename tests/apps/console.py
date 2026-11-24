"""Run a command in a terminal of its own and keep what it prints, each line with the time it came.

    console.py <file> <command> [arguments ...]

For an app in a simulator: `xcrun simctl launch --console-pty <simulator> <bundle id> ...` prints
the app's own output for as long as the app runs. An app writes line by line only when its output
is a terminal, so the command gets one here; into a file or a pipe its lines would arrive late, in
blocks, and the times would say nothing.
"""

import os
import pty
import sys
import time


def main():
    path, command = sys.argv[1], sys.argv[2:]
    pid, fd = pty.fork()
    if pid == 0:
        os.execvp(command[0], command)
    pending = b""
    with open(path, "a", buffering=1, encoding="utf-8") as out:
        while True:
            try:
                data = os.read(fd, 65536)
            except OSError:         # the command has ended
                break
            if not data:
                break
            *lines, pending = (pending + data).split(b"\n")
            at = time.time()
            stamp = time.strftime("%m-%d %H:%M:%S", time.localtime(at)) + f".{int(at % 1 * 1000):03d}"
            for line in lines:
                out.write(f"{stamp} {line.decode('utf-8', 'replace').rstrip(chr(13))}\n")
        if pending:
            out.write(f"{pending.decode('utf-8', 'replace')}\n")
    os.waitpid(pid, 0)


if __name__ == "__main__":
    main()
