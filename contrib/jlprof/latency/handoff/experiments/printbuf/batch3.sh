#!/bin/bash
# first-call cost per kind of value and sink on one julia (run under excl): batch3.sh JULIA PC OUT
J=$1; PC=$2; OUT=$3; W=$(dirname $(readlink -f $0)); : > $OUT
for kind in expr methods func error disperr struct codeinfo string array dict; do
  for sink in file pipe tty; do
    echo "$kind $sink $($W/sink.sh $J $PC $sink $W/firstcall.jl $kind | tr '\n' ' ')" >> $OUT
  done
done
echo batch3 done
