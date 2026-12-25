#!/bin/bash
# big differential run: unpatched runtime (A) vs patched runtime (B), same system image and libraries
cd /tmp/claude-0/s/846713419066/scratchpad/lens-correctness
export JULIA_OBJCACHE=0
L=/opt/jl/build/usr/lib
A="/opt/jl/build/usr/bin/julia --startup-file=no"
B="/opt/jl/wt/st/usr/bin/julia --startup-file=no -J $L/julia/sys.so"
LA="$L/julia/sys.so sys.big.txt $L/libjulia-internal.so.1.15.0 internal.big.txt $L/libjulia.so.1.15.0 libjulia.txt $L/libunwind.so.8.2.0 unwind.txt $L/libgcc_s.so.1 gcc_s.txt $L/libstdc++.so.6.0.34 stdcxx.txt /usr/lib/x86_64-linux-gnu/libc.so.6 libc.txt $L/libLLVM.so.23.1jl llvm.txt $L/libzstd.so.1.6.0 zstd.txt $L/libccalltest.so ccalltest.txt"
# the patched runtime loads its own copies of the (byte-identical) runtime libraries
LB="${LA//\/opt\/jl\/build\/usr\/lib\/lib/\/opt\/jl\/wt\/st\/usr\/lib\/lib}"
{ time $A look.jl 0 bigA0.txt $LA ; } 2>&1 | grep -E "real|user|ERROR|error"
{ time $B look.jl 0 bigB0.txt $LB ; } 2>&1 | grep -E "real|user|ERROR|error"
{ time $B look.jl 1 bigB1.txt $LB ; } 2>&1 | grep -E "real|user|ERROR|error"
{ time $A look.jl 1 bigA1.txt $LA ; } 2>&1 | grep -E "real|user|ERROR|error"
{ time $B look.jl r0 bigBr0.txt $LB ; } 2>&1 | grep -E "real|user|ERROR|error"
{ time $A look.jl r0 bigAr0.txt $LA ; } 2>&1 | grep -E "real|user|ERROR|error"
wc -l bigA0.txt bigB0.txt bigB1.txt bigA1.txt bigBr0.txt bigAr0.txt
echo "A0 vs B0: $(cmp -s bigA0.txt bigB0.txt && echo identical || echo DIFFERENT)"
echo "Ar0 vs Br0: $(cmp -s bigAr0.txt bigBr0.txt && echo identical || echo DIFFERENT)"
diff bigA0.txt bigB0.txt | head -20
diff bigAr0.txt bigBr0.txt | head -20
echo "A1 vs B1 differing lines by category:"
diff bigA1.txt bigB1.txt | grep '^[<>]' | awk '{print $1, $2, substr($3,1,6)}' | sort | uniq -c | sort -rn | head -20
python3 cmp.py bigB0.txt bigB1.txt
python3 cmp.py bigA0.txt bigB1.txt
echo DONE
