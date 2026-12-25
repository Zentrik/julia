# usage: . env.sh VARIANT_PC ENV   (sets the environment for an ad-hoc run)
export JULIA_DEPOT_PATH=$1/$2:/opt/jl/depot:
export JULIA_PROJECT=/opt/jl/envs/$2
export JULIA_PKG_OFFLINE=true JULIA_PKG_PRECOMPILE_AUTO=0 JULIA_OBJCACHE=0
