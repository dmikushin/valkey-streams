#!/usr/bin/env python3
"""Bytes of used_memory per mailbox message, for the memory budget of
design-docs/hierarchical-routing.md.

Usage: server/utils/measure-message-memory.py <valkey-server> <body bytes>
XADDs 200 000 messages with the routed fields (mid, to, from, body, path,
hops) into 2000 mailboxes on a fresh server and reports used_memory per
message and the cost of keeping 300 messages per minute for 7 days.
"""
import os, socket, subprocess, sys, tempfile, time, shutil, uuid
srv=sys.argv[1]; body=int(sys.argv[2]); N=200000; M=2000
d=tempfile.mkdtemp(); sock=os.path.join(d,"s")
p=subprocess.Popen([srv,"--port","0","--unixsocket",sock,"--save","","--dir",d],stdout=subprocess.DEVNULL)
while not os.path.exists(sock): time.sleep(0.05)
s=socket.socket(socket.AF_UNIX); s.connect(sock); f=s.makefile("rb")
def enc(*a):
    o=[b"*%d\r\n"%len(a)]
    for x in a:
        x=x if isinstance(x,bytes) else str(x).encode(); o.append(b"$%d\r\n%s\r\n"%(len(x),x))
    return b"".join(o)
def used():
    s.sendall(enc("INFO","memory")); n=int(f.readline()[1:]); b=f.read(n+2).decode()
    return int([l for l in b.split("\r\n") if l.startswith("used_memory:")][0].split(":")[1])
b0=used(); B=b"x"*body
for i in range(0,N,1000):
    s.sendall(b"".join(enc("XADD","mbox:r/site-01/agent-%07d"%((i+j)%M),"*","mid",str(uuid.uuid4()),"to","r/site-01/agent-%07d"%((i+j)%M),"from","r/site-02/agent-0000042","body",B,"path","r/site-02,r","hops","2") for j in range(1000)))
    for _ in range(1000): f.readline(); f.readline()
per=(used()-b0)/N
print(f"body {body} B: {per:.0f} B/message; 300 msg/min x 7 days = {per*300*60*24*7/1048576:.0f} MiB")
p.terminate(); p.wait(); shutil.rmtree(d)
