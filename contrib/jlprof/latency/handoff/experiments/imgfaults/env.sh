# source me: helpers for ad-hoc runs. usage: jenv ENV  -> prints the environment assignment string for a package environment
jenv() {
  local env=$1
  local s="JULIA_DEPOT_PATH=/opt/jl/pc/base/$env:/opt/jl/depot: JULIA_PKG_OFFLINE=true JULIA_PKG_PRECOMPILE_AUTO=0 JULIA_CONDAPKG_BACKEND=Null GKSwstype=100 JULIA_OBJCACHE_PATH=/tmp/claude-0/s/846713419066/scratchpad/proto/imgfaults/oc/$env"
  if [ "$env" != none ]; then s="$s JULIA_PROJECT=/opt/jl/envs/$env"; fi
  echo "$s"
}
MB=/opt/jl/wt/mb/usr/bin/julia
IF=/opt/jl/wt/imgfaults/usr/bin/julia
