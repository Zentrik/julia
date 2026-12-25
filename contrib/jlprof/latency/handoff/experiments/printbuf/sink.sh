#!/bin/bash
# sink.sh JULIA PC SINK SCRIPT [ARGS...]: run SCRIPT (object cache off) with stdout as SINK (file|pipe|tty|null) and
# print the "@@ name value" lines that the script writes to stderr. For abrun; never takes the machine lock itself.
J=$1; PC=$2; SINK=$3; shift 3
W=$(dirname $(readlink -f $0)); T=$(mktemp -d $W/tmp/XXXXXX)
export JULIA_DEPOT_PATH=$PC/none:/opt/jl/depot: JULIA_OBJCACHE=0
case $SINK in
  file) $J --startup-file=no "$@" > $T/out 2> $T/err; rc=$? ;;
  pipe) $J --startup-file=no "$@" 2> $T/err | cat > $T/out; rc=${PIPESTATUS[0]} ;;
  null) $J --startup-file=no "$@" > /dev/null 2> $T/err; rc=$? ;;
  tty)  python3 $W/ptyrun.py $T/out $J --startup-file=no "$@"; rc=$?; tr -d '\r' < $T/out > $T/err ;;
esac
grep -a -o "@@ [a-zA-Z_.0-9]* [-0-9.e]*" $T/err
[ -n "$KEEP" ] && cp $T/out $KEEP
rm -rf $T; exit $rc
