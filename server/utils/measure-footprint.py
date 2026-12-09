#!/usr/bin/env python3
"""Footprint measurement for a valkey-server binary.

Usage: server/utils/measure-footprint.py [--churn] <valkey-server> [label]
Reports: stripped size, RSS idle after start, RSS after loading
10 000 stream keys x 1 consumer group x 100 entries, idle CPU ticks over 10s.

--churn then runs the mailbox retention pattern on that dataset: 5 rounds of
XTRIM MAXLEN 10 + 90 XADD of varying size on every key, then DEL of half the
keys, and reports RSS after each round. It shows how well the allocator
returns memory under constant trim/append, which the static load hides.
"""
import os, socket, subprocess, sys, tempfile, time, shutil

args = sys.argv[1:]
churn_phase = "--churn" in args
args = [a for a in args if a != "--churn"]
srv = os.path.abspath(args[0])
label = args[1] if len(args) > 1 else srv

def rss_kb(pid):
    with open(f"/proc/{pid}/status") as f:
        for l in f:
            if l.startswith("VmRSS:"):
                return int(l.split()[1])

def cpu_ticks(pid):
    with open(f"/proc/{pid}/stat") as f:
        parts = f.read().rsplit(")", 1)[1].split()
    return int(parts[11]) + int(parts[12])  # utime + stime

def enc(*args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        a = a if isinstance(a, bytes) else str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    return b"".join(out)

def read_replies(sock, n):
    buf = b""; got = 0; errs = 0
    while got < n:
        chunk = sock.recv(1 << 20)
        if not chunk:
            raise RuntimeError("connection closed")
        buf += chunk
        # all replies here are simple lines (+OK, :n, $len\r\n<id>) - count by scanning
        while True:
            if not buf:
                break
            t = buf[:1]
            i = buf.find(b"\r\n")
            if i < 0:
                break
            if t == b"$":
                ln = int(buf[1:i])
                end = i + 2 + ln + 2
                if len(buf) < end:
                    break
                buf = buf[end:]
            else:
                if t == b"-":
                    errs += 1
                    sys.stderr.write(buf[:i].decode() + "\n")
                buf = buf[i + 2:]
            got += 1
    return errs

stripped = tempfile.mktemp(prefix="vs-strip-")
shutil.copy(srv, stripped)
subprocess.check_call(["strip", stripped])
size = os.path.getsize(stripped)

d = tempfile.mkdtemp(prefix="vs-measure-")
sock_path = os.path.join(d, "s.sock")
p = subprocess.Popen([stripped, "--port", "0", "--unixsocket", sock_path,
                      "--save", "", "--appendonly", "no", "--dir", d],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    for _ in range(200):
        if os.path.exists(sock_path):
            break
        time.sleep(0.05)
    time.sleep(1.0)
    idle = rss_kb(p.pid)
    t0 = cpu_ticks(p.pid); time.sleep(10); idle_cpu = cpu_ticks(p.pid) - t0
    s = socket.socket(socket.AF_UNIX); s.connect(sock_path)
    NK, NE = 10000, 100
    errs = 0
    for k in range(NK):
        key = b"mbox:%d" % k
        cmds = [enc("XADD", key, "*", "from", "agent-%d" % (k % 97), "body", "x" * 64) for _ in range(NE)]
        cmds.append(enc("XGROUP", "CREATE", key, "g", "0"))
        s.sendall(b"".join(cmds))
        errs += read_replies(s, NE + 1)
    time.sleep(1.0)
    loaded = rss_kb(p.pid)
    churn = []
    if churn_phase:
        for rnd in range(5):
            for k in range(NK):
                key = b"mbox:%d" % k
                cmds = [enc("XTRIM", key, "MAXLEN", "10")]
                cmds += [enc("XADD", key, "*", "from", "a", "body", "y" * (16 + (k * 7 + rnd * 13) % 200))
                         for _ in range(90)]
                s.sendall(b"".join(cmds))
                errs += read_replies(s, 91)
            time.sleep(1.0)
            churn.append(rss_kb(p.pid))
        for k in range(0, NK, 2):
            s.sendall(enc("DEL", b"mbox:%d" % k))
            errs += read_replies(s, 1)
        time.sleep(1.0)
        churn.append(rss_kb(p.pid))
    s.sendall(enc("DBSIZE")); dbsize = s.recv(100).strip().decode()
    print(f"{label}: stripped={size} B ({size/1048576:.2f} MiB) rss_idle={idle} KiB "
          f"idle_cpu_10s={idle_cpu} ticks rss_10k_streams={loaded} KiB dbsize={dbsize} errors={errs}")
    if churn_phase:
        print(f"{label}: churn rss after each trim+add round, then after DEL of half the keys: "
              f"{' '.join(str(c) for c in churn)} KiB")
finally:
    p.terminate(); p.wait()
    os.unlink(stripped); shutil.rmtree(d)
