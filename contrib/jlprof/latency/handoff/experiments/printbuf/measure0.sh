#!/bin/bash
# Where does compile time go per sink? (object cache off). usage: measure0.sh JULIA OUTDIR PC [REPS]
# Run the whole batch under ONE lock: /opt/jl/bin/excl ./measure0.sh ...
J=${1:-/opt/jl/build/usr/bin/julia}; D=${2:-m0}; PC=${3:-/opt/jl/pc/base}; REPS=${4:-2}
W=/tmp/claude-0/s/846713419066/scratchpad/proto/printbuf
cd $W; mkdir -p $D
export JULIA_DEPOT_PATH=$PC/none:/opt/jl/depot: JULIA_OBJCACHE=0
for rep in $(seq $REPS); do
$J --startup-file=no --trace-compile=$D/tc_file.$rep.txt --trace-compile-timing bp_sink.jl stdout > $D/o_file.$rep.txt 2> $D/e_file.$rep.txt
sh -c "$J --startup-file=no --trace-compile=$D/tc_pipe.$rep.txt --trace-compile-timing bp_sink.jl stdout 2> $D/e_pipe.$rep.txt | cat > $D/o_pipe.$rep.txt"
python3 ptyrun.py $D/o_tty.$rep.txt $J --startup-file=no --trace-compile=$D/tc_tty.$rep.txt --trace-compile-timing bp_sink.jl stdout
$J --startup-file=no --trace-compile=$D/tc_iobuffer.$rep.txt --trace-compile-timing bp_sink.jl iobuffer > $D/o_iobuffer.$rep.txt 2> $D/e_iobuffer.$rep.txt
$J --startup-file=no --trace-compile=$D/tc_ioctx.$rep.txt --trace-compile-timing bp_sink.jl ioctx > $D/o_ioctx.$rep.txt 2> $D/e_ioctx.$rep.txt
$J --startup-file=no --trace-compile=$D/tc_devnull.$rep.txt --trace-compile-timing bp_sink.jl devnull > $D/o_devnull.$rep.txt 2> $D/e_devnull.$rep.txt
# the harness workload itself (showall to an IOBuffer, then @show/display/println to stdout)
$J --startup-file=no --trace-compile=$D/tc_wl_file.$rep.txt --trace-compile-timing wl_base_print.jl > $D/o_wl_file.$rep.txt 2> $D/e_wl_file.$rep.txt
sh -c "$J --startup-file=no --trace-compile=$D/tc_wl_pipe.$rep.txt --trace-compile-timing wl_base_print.jl 2> $D/e_wl_pipe.$rep.txt | cat > $D/o_wl_pipe.$rep.txt"
python3 ptyrun.py $D/o_wl_tty.$rep.txt $J --startup-file=no --trace-compile=$D/tc_wl_tty.$rep.txt --trace-compile-timing wl_base_print.jl
done
echo done
