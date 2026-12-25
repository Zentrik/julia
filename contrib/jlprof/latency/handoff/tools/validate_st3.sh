#!/bin/bash
# The Test stdlib's own tests fail under JULIA_TEST_FAILFAST=1 (they record failures on purpose): check that on the
# base build, then run them on the patched build without that variable.
step() { echo "=== $(date +%T) $*"; }
export JL_VIP=1
step "base build, Test with JULIA_TEST_FAILFAST=1 (expected to fail the same way)"
cd /opt/jl/build && JULIA_TEST_FAILFAST=1 /opt/jl/bin/excl ./usr/bin/julia --startup-file=no test/runtests.jl Test > /opt/jl/logs/st3_base_failfast.log 2>&1; echo "rc=$?"; grep -m3 "Test Failed at\|FailFastError\|SUCCESS" /opt/jl/logs/st3_base_failfast.log
step "st build, Test without failfast"
cd /opt/jl/wt/st && /opt/jl/bin/excl ./usr/bin/julia --startup-file=no test/runtests.jl Test > /opt/jl/logs/st3_st_Test.log 2>&1; echo "rc=$?"; tail -6 /opt/jl/logs/st3_st_Test.log
step done
