# Run the REPL precompile workload of a source tree in a normal session (stock REPL image),
# to check that the script runs through and to see what it compiles that the images lack.
src = ARGS[1]; out = ARGS[2]
code = read(joinpath(src, "stdlib/REPL/src/precompile.jl"), String)
code = replace(code, "REPL.activate(REPL.Precompile;" => "REPL.activate(@__MODULE__;")
# keep the terminal output, and mark each script line in it
code = replace(code, "    # Check for any unexpected errors in the output\n" =>
    "    write($(repr(out)), take!(copy(debug_output)))\n")
@assert occursin(repr(out), code)
module T
import REPL
end
Base.include_string(T, code, "precompile.jl")
t0 = time()
T.Precompile.repl_workload()
println(stderr, "workload ran in ", round(time() - t0, digits=1), " s")
