#!/usr/bin/env python3
"""Start a REPL in a pseudo terminal and report when libjulia-codegen gets loaded (JULIA_DEBUG_CODEGEN_LOAD).
Usage: repl_trig.py JULIA [level]"""
import os, pty, re, select, sys, time, fcntl, termios, struct
julia = sys.argv[1]; level = sys.argv[2] if len(sys.argv) > 2 else "1"
e = dict(os.environ); e.update(JULIA_DEBUG_CODEGEN_LOAD=level, JULIA_OBJCACHE="0", TERM="xterm-256color",
                               JULIA_DEPOT_PATH="/opt/jl/pc/base/none:/opt/jl/depot:")
tmp = sys.argv[3] if len(sys.argv) > 3 else "/tmp/claude-0/s/846713419066/scratchpad/proto/lazycodegen/replhome"
os.makedirs(tmp, exist_ok=True); e["HOME"] = tmp; e["JULIA_DEPOT_PATH"] = f"{tmp}/.julia:" + e["JULIA_DEPOT_PATH"]
pid, fd = pty.fork()
if pid == 0:
    os.execvpe(julia, [julia, "--startup-file=no"], e)
fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", 50, 200, 0, 0))
buf = ""
ANSI = re.compile(r"\x1b\[[0-9;?]*[a-zA-Z]|\x1b\][^\x07]*\x07|\r")
def expect(rx, timeout=60):
    global buf
    end = time.monotonic() + timeout
    while True:
        if re.search(rx, buf): return True
        left = end - time.monotonic()
        if left <= 0: return False
        r, _, _ = select.select([fd], [], [], min(left, 0.5))
        if r:
            try: buf += os.read(fd, 65536).decode(errors="replace")
            except OSError: return False
def report(stage):
    global buf
    txt = ANSI.sub("", buf)
    lines = [l for l in txt.split("\n") if "libjulia-codegen" in l or (level == "2" and (" at " in l or "unknown function" in l))]
    print(f"== {stage}: {len([l for l in lines if 'libjulia-codegen' in l])} load message(s)")
    for l in lines: print("   ", l[:200])
    buf = ""
ok = expect(r"julia> "); time.sleep(1.0); expect(r"\Z", 0.1); report("until the first prompt (+1 s idle)" if ok else "NO PROMPT")
for keys, what in (("1+1\n", "1+1"), ("f(x) = x + 1; f(1)\n", "define and call a function"), ("error(\"boom\")\n", "error")):
    os.write(fd, keys.encode()); expect(r"julia> ", 60); time.sleep(0.5); expect(r"\Z", 0.1); report(what)
os.write(fd, b"exit()\n"); time.sleep(0.5)
try: os.waitpid(pid, 0)
except ChildProcessError: pass
