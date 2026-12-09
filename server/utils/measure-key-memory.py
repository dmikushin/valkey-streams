#!/usr/bin/env python3
"""Bytes of used_memory per idempotency key, for the memory budget of
design-docs/hierarchical-routing.md.

Usage: server/utils/measure-key-memory.py <valkey-server> [N]
Stores N keys (default 200000) of each form with value 1 and PX 7 days on a
fresh server and reports used_memory per key and the cost of 300 messages
per minute over 7 days.
"""
import hashlib, os, shutil, socket, subprocess, sys, tempfile, time

srv = sys.argv[1]
N = int(sys.argv[2]) if len(sys.argv) > 2 else 200000
FORMS = {
    "readable dedup:<to>:<mid>": lambda i: b"dedup:r/site-01/agent-%07d:%08x-0000-4000-8000-%012x" % (i, i, i),
    "fwd: + 32 hex": lambda i: b"fwd:" + hashlib.blake2b(b"%d" % i, digest_size=16).hexdigest().encode(),
    "fwd: + 16 bytes": lambda i: b"fwd:" + hashlib.blake2b(b"%d" % i, digest_size=16).digest(),
}


def enc(*a):
    out = [b"*%d\r\n" % len(a)]
    for x in a:
        x = x if isinstance(x, bytes) else str(x).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(x), x))
    return b"".join(out)


for name, keyf in FORMS.items():
    d = tempfile.mkdtemp()
    sock = os.path.join(d, "s")
    p = subprocess.Popen([srv, "--port", "0", "--unixsocket", sock, "--save", "", "--dir", d],
                         stdout=subprocess.DEVNULL)
    while not os.path.exists(sock):
        time.sleep(0.05)
    s = socket.socket(socket.AF_UNIX)
    s.connect(sock)
    f = s.makefile("rb")

    def used():
        s.sendall(enc("INFO", "memory"))
        n = int(f.readline()[1:])
        body = f.read(n + 2).decode()
        return int([l for l in body.split("\r\n") if l.startswith("used_memory:")][0].split(":")[1])

    before = used()
    for i in range(0, N, 1000):
        s.sendall(b"".join(enc("SET", keyf(i + j), "1", "PX", 604800000) for j in range(1000)))
        for _ in range(1000):
            f.readline()
    per = (used() - before) / N
    keys = 300 * 60 * 24 * 7
    print(f"{name:28s} {per:6.1f} B/key; 300 msg/min x 7 days = {keys} keys = {keys * per / 1048576:.0f} MiB")
    p.terminate()
    p.wait()
    shutil.rmtree(d)
