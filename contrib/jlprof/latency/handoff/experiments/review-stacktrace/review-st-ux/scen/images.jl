# sysimage code, package-image code, and session-compiled code in one process
using Dates, Random, LinearAlgebra, Printf
macro show_err(ex)
    quote
        try
            $(esc(ex))
        catch
            Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
        end
    end
end
println("in_sysimage: ", [(nameof(m), Base.in_sysimage(Base.PkgId(m))) for m in (Dates, Random, LinearAlgebra, Printf)])
@show_err sort!([3, 1, 2]; lt = (a, b) -> error("lt failed"))          # sysimage + session closure
@show_err parse(Int, "12x")                                             # sysimage only
@show_err Date("not a date")                                            # Dates pkgimage
@show_err rand(MersenneTwister(1), 1:0)                                 # Random pkgimage
@show_err cholesky([1.0 2.0; 2.0 -5.0])                                 # LinearAlgebra
@show_err Printf.format(Printf.Format("%d"), "abc")                     # Printf pkgimage
@show_err Dict{Int,Int}()[1]
@show_err [1, 2, 3][10]
@show_err open("/nonexistent/file")
@show_err map(x -> x ÷ 0, [1, 2])
@show_err reduce(+, Int[])
@show_err string(1:3...)[100]
@show_err Dates.format(now(), dateformat"q")
@show_err convert(Int, 1.5)
@show_err mapreduce(x -> Date(x), max, ["2020-01-01", "bad"])
