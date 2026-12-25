#!/usr/bin/env python3
"""ptyrun.py OUTFILE CMD...  Run CMD with a pseudo terminal as stdin/stdout/stderr (200x50), save what it writes."""
import os, pty, sys, struct, fcntl, termios, select
out = sys.argv[1]; cmd = sys.argv[2:]
pid, fd = pty.fork()
if pid == 0:
    os.execvp(cmd[0], cmd)
fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", 50, 200, 0, 0))
data = b""
while True:
    try:
        r, _, _ = select.select([fd], [], [], 0.2)
        if r:
            c = os.read(fd, 65536)
            if not c: break
            data += c
    except OSError:
        break
    p, st = os.waitpid(pid, os.WNOHANG)
    if p:
        try:
            while select.select([fd], [], [], 0.05)[0]:
                c = os.read(fd, 65536)
                if not c: break
                data += c
        except OSError: pass
        break
else:
    st = 0
try: _, st = os.waitpid(pid, 0)
except ChildProcessError: pass
open(out, "wb").write(data)
sys.exit(os.waitstatus_to_exitcode(st) if st else 0)
