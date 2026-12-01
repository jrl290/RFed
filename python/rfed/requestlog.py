"""The node's log of the requests devices make of it. Not part of the standard: it is what an
operator reads when a device says a request went unanswered.

Each device request (`Links.serve`) is written with its path, the device, the link, how long after
it arrived it was answered, and the size of the answer. The line's own time is when it was
answered. A refusal is written with its reason. A request that is never answered is written as
such: its link had closed when it arrived, its link closed before the answer could leave, or the
Resource that carries a pulled page failed. Reticulum gives the time the device sent the request,
by the device's own clock, and the line says how long before it arrived that was: where the two
clocks agree, that is the time the request spent on its way.

    Notice  a request answered more than a second after it arrived, a refusal, and a request
            never answered: what a node at its usual level writes
    Info    every other request, one line each

At most 30 Notice lines are written in a minute. Past that they are counted, and the first line
after the minute says how many were left out, so that a node in trouble does not fill its log:
Reticulum keeps 5 MB of it, and one older file.
"""

import functools
import threading
import time
import traceback

import RNS
from RNS.vendor import umsgpack

SLOW = 1.0              # seconds from arriving to being answered, past which a request is written at Notice
NOTICE_LINES = 30       # Notice lines written in a minute, at most
MINUTE = 60.0


def is_refusal(answer):
    """[false, reason] (section 3.3)."""
    return type(answer) is list and len(answer) == 2 and answer[0] is False and type(answer[1]) is str


def size_of(answer):
    """The answer's size as Reticulum sends it: packed with msgpack."""
    try:
        return RNS.prettysize(len(umsgpack.packb(answer)))
    except Exception:
        return "a size not known"


def closed(held):
    """Whether the link has closed. Reticulum sends nothing on a closed link."""
    return held is not None and getattr(held.link, "status", None) == RNS.Link.CLOSED


def never_raises(method):
    """The log never keeps an answer from a device: an error of its own is written, and the request goes on."""
    @functools.wraps(method)
    def guarded(self, *args):
        try:
            method(self, *args)
        except Exception:
            RNS.log(f"The request log met an error of its own:\n{traceback.format_exc()}", RNS.LOG_ERROR)
    return guarded


class RequestLog:
    def __init__(self, clock=time.time):
        self.clock = clock
        self.lock = threading.Lock()
        self.minute = None      # when the minute being counted began
        self.written = 0        # Notice lines written in it
        self.left_out = 0       # Notice lines left out of it

    @never_raises
    def answered(self, path, held, link_id, sent, arrived, answer):
        """The handler of a device request has returned `answer`, which Reticulum sends now. None is
        an answer the handler sends itself, a pulled page: `page_ended` tells how that ends."""
        took = self.clock() - arrived
        head, tail = self._head(path, held, link_id), self._tail(sent, arrived)
        if answer is None:
            self._write(RNS.LOG_INFO, lambda: f"{head}: its answer goes as a Resource of its own, {took:.3f} s after it "
                                              f"arrived{tail}")
        elif closed(held):
            self._write(RNS.LOG_NOTICE, lambda: f"{head}: not answered: its link closed before the answer could leave, "
                                                f"{took:.3f} s after it arrived{tail}")
        elif is_refusal(answer):
            self._write(RNS.LOG_NOTICE, lambda: f"{head}: refused ({answer[1]}) {took:.3f} s after it arrived{tail}")
        else:
            self._write(RNS.LOG_NOTICE if took > SLOW else RNS.LOG_INFO,
                        lambda: f"{head}: answered {took:.3f} s after it arrived, {size_of(answer)}{tail}")

    @never_raises
    def unanswered(self, path, link_id, sent, arrived, why):
        """A device request that no handler will answer."""
        self._write(RNS.LOG_NOTICE, lambda: f"{self._head(path, None, link_id)}: not answered: {why}{self._tail(sent, arrived)}")

    @never_raises
    def page_ended(self, caller, size, complete):
        """Reticulum has concluded the Resource that carries a pulled page (section 3.5)."""
        took = self.clock() - caller.arrived
        head = self._head(caller.path, caller.held, caller.held.id)
        if complete:
            self._write(RNS.LOG_NOTICE if took > SLOW else RNS.LOG_INFO,
                        lambda: f"{head}: its page of {RNS.prettysize(size)} was proven {took:.3f} s after the request arrived")
        else:
            self._write(RNS.LOG_NOTICE, lambda: f"{head}: not answered: the Resource with its page of {RNS.prettysize(size)} "
                                                f"failed, {took:.3f} s after the request arrived. Its items stay queued")

    @staticmethod
    def _head(path, held, link_id):
        who = RNS.prettyhexrep(held.device) if held is not None and held.device is not None else "a caller not yet known"
        return f"Request {path} from {who} on link {RNS.prettyhexrep(link_id) if link_id else '(none)'}"

    @staticmethod
    def _tail(sent, arrived):
        if not isinstance(sent, (int, float)):
            return ""
        return f". It left the device {arrived - sent:.3f} s before it arrived, by the device's clock"

    def _write(self, level, text):
        """Write the line `text()` makes at `level`. A Notice line counts against the minute's
        lines. A line Reticulum would not write is not made."""
        lines = []
        with self.lock:
            now = self.clock()
            if self.minute is None or now - self.minute >= MINUTE:
                if self.left_out:
                    lines.append(f"{self.left_out} more request line(s) were left out in the minute before: at most "
                                 f"{NOTICE_LINES} are written in a minute")
                self.minute, self.written, self.left_out = now, 0, 0
            if level <= RNS.LOG_NOTICE:
                if self.written < NOTICE_LINES:
                    self.written += 1
                else:
                    self.left_out += 1
                    level = None
        for line in lines:
            RNS.log(line, RNS.LOG_NOTICE)
        if level is not None and RNS.loglevel >= level:
            RNS.log(text(), level)
