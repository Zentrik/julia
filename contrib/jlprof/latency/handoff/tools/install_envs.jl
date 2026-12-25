# usage: julia install_envs.jl  (JULIA_DEPOT_PATH must point at the shared depot)
using Pkg
const ENVS = [
  "plots" => ["Plots"],
  "data" => ["DataFrames", "CSV"],
  "jump" => ["JuMP", "HiGHS"],
  "makie" => ["CairoMakie"],
  "ad" => ["StaticArrays", "ForwardDiff", "Zygote"],
  "ode" => ["OrdinaryDiffEq"],
  "flux" => ["Flux"],
  "stats" => ["Distributions", "StatsBase", "GLM"],
  "sym" => ["Symbolics"],
  "web" => ["HTTP", "JSON"],
  "dev" => ["Revise", "BenchmarkTools", "JET", "Aqua"],
  "sci" => ["LinearSolve", "NonlinearSolve", "Optimization", "OptimizationOptimJL"],
  "tables" => ["Tables", "PrettyTables", "Arrow", "JSON3", "StructTypes"],
  "units" => ["Unitful", "Measurements", "IntervalArithmetic"],
  "mtk" => ["ModelingToolkit"],
]
for (name, pkgs) in ENVS
    dir = joinpath("/opt/jl/envs", name)
    isfile(joinpath(dir, "Manifest.toml")) && (println("have ", name); continue)
    mkpath(dir)
    Pkg.activate(dir; io=devnull)
    try
        t = @elapsed Pkg.add(pkgs; io=devnull)
        println("ok ", name, " ", round(t, digits=1), "s deps=", length(Pkg.dependencies()))
    catch e
        println("FAIL ", name, ": ", first(replace(sprint(showerror, e), '\n' => ' '), 400))
        rm(joinpath(dir, "Manifest.toml"); force=true)
    end
    flush(stdout)
end
