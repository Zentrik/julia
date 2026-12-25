#!/usr/bin/env python3
"""gen_phased.py WORKLOAD OUT.jl MARKS.bin : the exact script bench.py runs for a ttfx.* benchmark."""
import sys, os
sys.path.insert(0, "/home/user/julia/contrib/jlprof/latency")
import bench, suite
env, sections = suite.parse_workload(os.path.join(suite.WL, sys.argv[1] + ".jl"))
open(sys.argv[2], "w").write(bench.phased_script(sections, sys.argv[3]))
