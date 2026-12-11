#!/usr/bin/env python3
"""Latency of a message across routed hops (design-docs/hierarchical-routing.md).

Usage: server/utils/measure-hop-latency.py SENDER RECEIVER TO FROM [N]
  SENDER, RECEIVER: host:port of the server the message is sent on and of the
                    server that holds the recipient's mailbox (may be the same)
  TO, FROM:         locators; TO must be registered (sub:TO) on RECEIVER, FROM
                    must hold a lease (lease:FROM) on SENDER
Sends N messages (default 200) one at a time as the agent FROM posts them:
a request into req:FROM, which SENDER's router turns into the delivery (or
the routing) of the message (section 12; the connection must be allowed to
write req:FROM: the agent's own user, or the operator), each only after the
previous one arrived, and reports send -> receive latency of a consumer
blocked in XREADGROUP on RECEIVER, plus the PING round trip to each server.
No dependencies beyond python3 (3.8 or later).
"""
import socket, sys, threading, time, uuid


class Conn:
    def __init__(self, addr):
        host, port = addr.rsplit(":", 1)
        self.s = socket.create_connection((host, int(port)))
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.f = self.s.makefile("rb")

    def send(self, *cmds):
        out = []
        for c in cmds:
            out.append(b"*%d\r\n" % len(c))
            for a in c:
                a = a if isinstance(a, bytes) else str(a).encode()
                out.append(b"$%d\r\n%s\r\n" % (len(a), a))
        self.s.sendall(b"".join(out))
        return [self.read() for _ in cmds]

    def cmd(self, *a):
        return self.send(a)[0]

    def read(self):
        line = self.f.readline()
        t, rest = line[:1], line[1:-2]
        if t in (b"+", b"-"):
            return rest.decode()
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            return None if n < 0 else self.f.read(n + 2)[:-2].decode()
        if t == b"*":
            n = int(rest)
            return None if n < 0 else [self.read() for _ in range(n)]
        raise RuntimeError(line)


def pct(v):
    v = sorted(v)
    out = {p: v[min(len(v) - 1, len(v) * p // 100)] for p in (50, 95, 99)}
    out["max"] = v[-1]
    return out


def main():
    sender, receiver, to, frm = sys.argv[1:5]
    n = int(sys.argv[5]) if len(sys.argv) > 5 else 200
    s, r, rr = Conn(sender), Conn(receiver), Conn(receiver)
    mbox = "mbox:" + to
    if s.cmd("EXISTS", "lease:" + frm) != 1:
        sys.exit(f"{frm} holds no lease on {sender}: its posts would be refused")
    r.cmd("XGROUP", "CREATE", mbox, "lat", "$", "MKSTREAM")
    for name, c in (("sender", s), ("receiver", r)):
        lat = []
        for _ in range(100):
            t = time.perf_counter()
            c.cmd("PING")
            lat.append((time.perf_counter() - t) * 1e6)
        print(f"PING {name}: p50 {pct(lat)[50]:.0f} us")
    got = {}
    ev = threading.Event()

    def consumer():
        while len(got) < n:
            rep = rr.cmd("XREADGROUP", "GROUP", "lat", "c", "COUNT", "10", "BLOCK", "10000", "STREAMS", mbox, ">")
            if rep is None:
                continue
            t = time.perf_counter()
            for eid, fields in rep[0][1]:
                f = dict(zip(fields[0::2], fields[1::2]))
                got[f["mid"]] = t
                rr.cmd("XACK", mbox, "lat", eid)
            ev.set()

    th = threading.Thread(target=consumer, daemon=True)
    th.start()
    lat = []
    for i in range(n):
        mid = str(uuid.uuid4())
        ev.clear()
        t0 = time.perf_counter()
        s.cmd("XADD", "req:" + frm, "*", "post_req", mid, "mid", mid, "to", to, "body", "latency")
        while mid not in got:
            if not ev.wait(10):
                sys.exit(f"message {i} not delivered within 10 s")
            ev.clear()
        lat.append((got[mid] - t0) * 1e6)
    p = pct(lat)
    print(f"{n} messages {frm} -> {to}: p50 {p[50]:.0f} us, p95 {p[95]:.0f} us, "
          f"p99 {p[99]:.0f} us, max {p['max']:.0f} us; lost 0")
    r.cmd("XGROUP", "DESTROY", mbox, "lat")


main()
