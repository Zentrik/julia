#!/usr/bin/env python3
"""agtail.py TRANSCRIPT.jsonl [N] [--grep RE] [--width W]: the last N tool calls of an agent with the end of each result."""
import json, re, sys
f = sys.argv[1]; n = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdigit() else 10
rx = re.compile(sys.argv[sys.argv.index("--grep") + 1]) if "--grep" in sys.argv else None
w = int(sys.argv[sys.argv.index("--width") + 1]) if "--width" in sys.argv else 700
calls = {}; order = []
for line in open(f):
    r = json.loads(line); m = r.get("message", {})
    if not isinstance(m.get("content"), list): continue
    for b in m["content"]:
        if b.get("type") == "tool_use":
            i = b.get("input", {}); calls[b["id"]] = [b["name"], i.get("command") or i.get("file_path") or i.get("query") or json.dumps(i)[:200], ""]; order.append(b["id"])
        elif b.get("type") == "tool_result" and b.get("tool_use_id") in calls:
            c = b.get("content")
            if isinstance(c, list): c = "\n".join(x.get("text", "") for x in c if isinstance(x, dict))
            calls[b["tool_use_id"]][2] = c or ""
sel = [k for k in order if not rx or rx.search(calls[k][1] + "\n" + calls[k][2])][-n:]
for k in sel:
    name, cmd, res = calls[k]
    print(">>", name, " ".join(str(cmd).split())[:220]); print(res[-w:].rstrip()); print()
