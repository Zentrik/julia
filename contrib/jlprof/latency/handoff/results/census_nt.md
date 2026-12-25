| benchmark                          | compiled | recomp |   sum ms | costliest |
| --- | --- | --- | --- | --- |
| load.ad                            |        6 |      0 |      7.5 | 2 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           2.3 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           1.8 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           1.5 ms   Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"}
           0.7 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
           0.7 ms   Tuple{typeof(Base.open), String, String}
| load.data                          |        5 |      0 |      6.3 | 2 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           2.4 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           1.8 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           0.8 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
           0.8 ms   Tuple{typeof(Base.open), String, String}
           0.5 ms   Tuple{typeof(Base.getproperty), Base.GC_Num, Symbol}
| load.dev                           |        9 |      0 |     12.1 | 4 ms Tuple{typeof(Base.CoreLogging.shouldlog), Base.CoreLogging.ConsoleLogger, Base.CoreLogging |
           3.5 ms   Tuple{typeof(Base.CoreLogging.shouldlog), Base.CoreLogging.ConsoleLogger, Base.CoreLogging.LogLevel, Module, Symbol, Symbol}
           2.3 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           1.7 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           1.4 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt8, 1}}
           0.7 ms   Tuple{typeof(Base.string), Module}
| load.flux                          |       20 |      2 |     31.4 | 10 ms Tuple{typeof(XML2_jll.eager_mode)} |
           9.8 ms   Tuple{typeof(XML2_jll.eager_mode)}
           4.4 ms R Tuple{typeof(XML2_jll.__init__)}
           3.3 ms R Tuple{typeof(Libiconv_jll.__init__)}
           2.3 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           1.7 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
| load.jump                          |        7 |      0 |      9.4 | 2 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           2.3 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           2.2 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           1.8 ms   Tuple{typeof(LazyJLLWrappers.get_julia_libpaths)}
           1.1 ms   Tuple{typeof(Base.string), LazyJLLWrappers.LazyArtifactDir}
           0.8 ms   Tuple{typeof(Base.open), String, String}
| load.makie@off                     |       25 |      4 |    212.3 | 32 ms Tuple{typeof(Bzip2_jll.__init__)} |
          32.2 ms R Tuple{typeof(Bzip2_jll.__init__)}
          28.7 ms   Tuple{typeof(Bzip2_jll.eager_mode)}
          26.4 ms R Tuple{typeof(mpg123_jll.__init__)}
          21.6 ms R Tuple{typeof(LAME_jll.__init__)}
          17.0 ms R Tuple{typeof(Libiconv_jll.__init__)}
| load.mtk@off                       |        6 |      0 |     33.9 | 9 ms Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"} |
           9.0 ms   Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"}
           7.4 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           5.9 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           4.5 ms   Tuple{typeof(Base.getproperty), Base.GC_Num, Symbol}
           4.1 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
| load.ode@off                       |        6 |      0 |     32.7 | 8 ms Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"} |
           8.5 ms   Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"}
           7.3 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           5.6 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           4.4 ms   Tuple{typeof(Base.getproperty), Base.GC_Num, Symbol}
           4.1 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
| load.plots@off                     |       21 |      0 |    118.7 | 28 ms Tuple{typeof(Bzip2_jll.eager_mode)} |
          28.2 ms   Tuple{typeof(Bzip2_jll.eager_mode)}
           9.5 ms   Tuple{typeof(JpegTurbo_jll.eager_mode)}
           9.4 ms   Tuple{typeof(Libiconv_jll.eager_mode)}
           8.3 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           7.7 ms   Tuple{typeof(LazyJLLWrappers.get_julia_libpaths)}
| load.sci                           |        6 |      0 |      8.0 | 2 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           2.4 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           1.9 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           1.6 ms   Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"}
           0.8 ms   Tuple{typeof(Base.open), String, String}
           0.7 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
| load.stats                         |        5 |      0 |      6.0 | 2 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           2.2 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           1.8 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           0.8 ms   Tuple{typeof(Base.open), String, String}
           0.7 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
           0.5 ms   Tuple{typeof(Base.getproperty), Base.GC_Num, Symbol}
| load.sym                           |        5 |      0 |      6.7 | 2 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           2.5 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           2.0 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           0.8 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
           0.8 ms   Tuple{typeof(Base.open), String, String}
           0.6 ms   Tuple{typeof(Base.getproperty), Base.GC_Num, Symbol}
| load.tables                        |        5 |      0 |      6.4 | 2 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           2.4 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           1.9 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           0.8 ms   Tuple{typeof(Base.open), String, String}
           0.7 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
           0.6 ms   Tuple{typeof(Base.getproperty), Base.GC_Num, Symbol}
| load.units                         |        5 |      0 |      6.1 | 2 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           2.3 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           1.9 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           0.7 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
           0.7 ms   Tuple{typeof(Base.open), String, String}
           0.5 ms   Tuple{typeof(Base.getproperty), Base.GC_Num, Symbol}
| load.web                           |        5 |      0 |      6.6 | 2 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           2.4 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           2.1 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           0.8 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
           0.8 ms   Tuple{typeof(Base.open), String, String}
           0.5 ms   Tuple{typeof(Base.getproperty), Base.GC_Num, Symbol}
| startup.E                          |        2 |      0 |      2.8 | 2 ms Tuple{typeof(Base.show), Int64} |
           1.7 ms   Tuple{typeof(Base.show), Int64}
           1.1 ms   Tuple{typeof(Base.show), Base.IOStream, Int64}
| startup.script                     |        9 |      1 |     17.6 | 11 ms Tuple{typeof(Main.main)} |
          11.1 ms   Tuple{typeof(Main.main)}
           1.2 ms   Tuple{Core.TypeEgal{Base.Generator{I, F} where F where I}, Main.var"#main##0#main##1", Base.UnitRange{Int64}}
           1.1 ms   Tuple{typeof(Base.print), Base.IOStream, String, Int64, String}
           1.0 ms R Tuple{typeof(Base.should_use_main_entrypoint)}
           1.0 ms   Tuple{typeof(Base.print), Base.IOStream, Int64}
| stdlib.Distributed                 |        1 |      0 |      2.6 | 3 ms Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"} |
           2.6 ms   Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"}
| stdlib.Downloads                   |        1 |      0 |     15.0 | 15 ms Tuple{Downloads.Curl.var"#__init__##0#__init__##1"} |
          15.0 ms   Tuple{Downloads.Curl.var"#__init__##0#__init__##1"}
| stdlib.SharedArrays                |        1 |      0 |      2.7 | 3 ms Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"} |
           2.7 ms   Tuple{Distributed.var"#start_gc_msgs_task##2#start_gc_msgs_task##3"}
| ttfx.ad@off                        |      197 |     18 |   7635.5 | 3337 ms Tuple{typeof(Zygote.gradient), typeof(Main.f), Array{Float64, 1}} |
        3337.2 ms   Tuple{typeof(Zygote.gradient), typeof(Main.f), Array{Float64, 1}}
         702.8 ms R Tuple{typeof(Core.kwcall), NamedTuple{(:varargs, :normalise, :world, :bindings), Tuple{Nothing, Bool, UInt64, Array{GlobalRef, 1}}}, Core.TypeEgal{Zyg
         435.9 ms R Tuple{typeof(Zygote.forward_codeinfo), IRTools.Inner.Meta, IRTools.Inner.IR, Array{GlobalRef, 1}}
         406.8 ms   Tuple{typeof(Zygote._pullback_generator), UInt64, Method, Core.TypeEgal{typeof(ZygoteRules._pullback)}, Core.TypeEgal{Zygote.Context{false}}, Core.Typ
         188.3 ms   Tuple{typeof(ForwardDiff.hessian), typeof(Main.f), Array{Float64, 1}, ForwardDiff.HessianConfig{ForwardDiff.Tag{typeof(Main.f), Float64}, Float64, 3, 
| ttfx.base_dates_toml@off           |       78 |      0 |    669.0 | 78 ms Tuple{typeof(Base.var"+"), Dates.DateTime, Dates.Month, Dates.Day} |
          77.9 ms   Tuple{typeof(Base.var"+"), Dates.DateTime, Dates.Month, Dates.Day}
          69.0 ms   Tuple{typeof(Dates.format), Dates.DateTime, Dates.DateFormat{:var"yyyy-mm-dd HH:MM:SS", Tuple{Dates.DatePart{Char(0x79000000)}, Dates.Delim{Char, 1}, 
          54.6 ms   Tuple{Core.TypeEgal{Dates.DateTime}, String}
          50.0 ms   Tuple{typeof(Dates.canonicalize), Dates.Millisecond}
          30.3 ms   Tuple{typeof(Base.TOML.Printer.printvalue), typeof(Base.identity), Base.GenericIOBuffer{Memory{UInt8}}, Dates.Date, Bool}
| ttfx.base_distributed@off          |      199 |      0 |   2308.2 | 100 ms Tuple{typeof(Distributed.pmap), typeof(Main.sq), Base.UnitRange{Int64}} |
         100.5 ms   Tuple{typeof(Distributed.pmap), typeof(Main.sq), Base.UnitRange{Int64}}
          97.5 ms   Tuple{typeof(Serialization.serialize), Distributed.ClusterSerializer{Sockets.TCPSocket}, Array{Any, 1}}
          81.6 ms   Tuple{typeof(Core.kwcall), NamedTuple{(:exeflags,), Tuple{String}}, typeof(Distributed.addprocs), Int64}
          73.2 ms   Tuple{typeof(Sockets.connect), Distributed.LocalManager, Int64, Distributed.WorkerConfig}
          71.0 ms   Tuple{typeof(Distributed.send_connection_hdr), Sockets.TCPSocket, Bool}
| ttfx.base_error@off                |       57 |      0 |    632.1 | 85 ms Tuple{typeof(Main.report), Base.GenericIOBuffer{Memory{UInt8}}} |
          84.7 ms   Tuple{typeof(Main.report), Base.GenericIOBuffer{Memory{UInt8}}}
          81.4 ms   Tuple{Base.var"##show_processed_backtrace#1051", Bool, Nothing, typeof(Base.show_processed_backtrace), Base.IOContext{Base.GenericIOBuffer{Memory{UInt
          49.3 ms   Tuple{typeof(Base.UndefVarError_hint), Base.GenericIOBuffer{Memory{UInt8}}, UndefVarError}
          47.8 ms   Tuple{typeof(Base.StackTraces.show_spec_sig), Base.IOContext{Base.GenericIOBuffer{Memory{UInt8}}}, Method, Type}
          45.2 ms   Tuple{typeof(Base._UndefVarError_warnfor), Base.GenericIOBuffer{Memory{UInt8}}, Base.Generator{Base.Iterators.Filter{Base.var"#UndefVarError_hint##0#U
| ttfx.base_hello@off                |        6 |      0 |     29.1 | 7 ms Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}} |
           7.3 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           6.5 ms   Tuple{typeof(Base.println), Base.DevNull, String}
           5.0 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
           4.5 ms   Tuple{typeof(Base.getproperty), Base.GC_Num, Symbol}
           4.0 ms   Tuple{typeof(Base.push!), Array{UInt64, 1}, UInt64}
| ttfx.base_io@off                   |       11 |      0 |    224.7 | 120 ms Tuple{typeof(Main.fileio)} |
         120.5 ms   Tuple{typeof(Main.fileio)}
          67.7 ms   Tuple{typeof(Random.XoshiroSimd.xoshiro_bulk_simd), Random.TaskLocalRNG, Ptr{UInt8}, Int64, Core.TypeEgal{UInt8}, Base.Val{8}, typeof(Random.XoshiroSi
           7.8 ms   Tuple{typeof(Random.XoshiroSimd.xoshiro_bulk_nosimd), Random.TaskLocalRNG, Ptr{UInt8}, Int64, Core.TypeEgal{UInt8}, typeof(Random.XoshiroSimd._id)}
           7.3 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           5.3 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
| ttfx.base_meta@off                 |       15 |      0 |     87.2 | 22 ms Tuple{typeof(Base.Compiler.typeinf_code), Base.Compiler.NativeInterpreter, Core.MethodMatc |
          22.0 ms   Tuple{typeof(Base.Compiler.typeinf_code), Base.Compiler.NativeInterpreter, Core.MethodMatch, Bool}
           8.8 ms   Tuple{typeof(Main.frontend)}
           8.2 ms   Tuple{typeof(Base.Compiler.ir_to_codeinf!), Base.Compiler.OptimizationState{Base.Compiler.NativeInterpreter}, Base.Compiler.InferenceState{Base.Compil
           7.4 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           5.1 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
| ttfx.base_numeric@off              |       75 |      0 |   1858.1 | 1084 ms Tuple{typeof(Main.numeric)} |
        1083.8 ms   Tuple{typeof(Main.numeric)}
         112.0 ms   Tuple{typeof(Base.Sort._sort!), Base.ReinterpretArray{UInt64, 1, Float64, Array{Float64, 1}, false}, Base.Sort.RadixSort, Base.Order.ReverseOrdering{B
          69.4 ms   Tuple{typeof(LinearAlgebra._isbanded_impl), Array{Float64, 2}, Int64, Int64}
          63.8 ms   Tuple{typeof(Random.XoshiroSimd.xoshiro_bulk_simd), Random.TaskLocalRNG, Ptr{UInt8}, Int64, Core.TypeEgal{Float64}, Base.Val{8}, typeof(Random.Xoshiro
          37.5 ms   Tuple{typeof(Base._mapreducedim!), typeof(Base.identity), typeof(Base.add_sum), Array{Float64, 2}, Array{Float64, 2}}
| ttfx.base_pkg@off                  |       28 |      0 |    377.3 | 132 ms Tuple{typeof(Core.kwcall), NamedTuple{(:io, :mode), Tuple{Base.DevNull, Pkg.Types.PackageM |
         131.9 ms   Tuple{typeof(Core.kwcall), NamedTuple{(:io, :mode), Tuple{Base.DevNull, Pkg.Types.PackageMode}}, typeof(Pkg.API.status), Array{Pkg.Types.PackageSpec, 
          71.1 ms   Tuple{typeof(Pkg.API.dependencies)}
          47.2 ms   Tuple{typeof(Pkg.API.package_info), Pkg.Types.EnvCache, Pkg.Types.PackageSpec}
          25.1 ms   Tuple{typeof(Core.kwcall), NamedTuple{(:io,), Tuple{Base.DevNull}}, typeof(Pkg.API.status)}
          16.4 ms   Tuple{typeof(Base.rehash!), Base.Dict{Base.UUID, Pkg.API.PackageInfo}, Int64}
| ttfx.base_print@off                |       92 |      0 |   1766.1 | 653 ms Tuple{typeof(Main.showall), Base.GenericIOBuffer{Memory{UInt8}}} |
         653.4 ms   Tuple{typeof(Main.showall), Base.GenericIOBuffer{Memory{UInt8}}}
         163.2 ms   Tuple{typeof(Base._print_matrix), Base.IOContext{Base.GenericIOBuffer{Memory{UInt8}}}, Union{AbstractArray{T, 1}, AbstractArray{T, 2}} where T, String
          97.0 ms   Tuple{typeof(Printf.fmt), Array{UInt8, 1}, Int64, Float64, Printf.Spec{Base.Val{Char(0x65000000)}}}
          65.5 ms   Tuple{typeof(Base.show), Base.IOStream, Base.Multimedia.MIME{:var"text/plain"}, Array{Float64, 2}}
          62.2 ms   Tuple{typeof(Random.XoshiroSimd.xoshiro_bulk_simd), Random.TaskLocalRNG, Ptr{UInt8}, Int64, Core.TypeEgal{Float64}, Base.Val{8}, typeof(Random.Xoshiro
| ttfx.base_script@off               |       55 |      0 |    403.9 | 39 ms Tuple{typeof(Base.collect), Base.Generator{Base.EachLine{Base.GenericIOBuffer{Memory{UInt8 |
          38.9 ms   Tuple{typeof(Base.collect), Base.Generator{Base.EachLine{Base.GenericIOBuffer{Memory{UInt8}}}, Main.var"#3#4"}}
          34.3 ms   Tuple{typeof(Core.kwcall), NamedTuple{(:by, :rev), Tuple{typeof(Base.last), Bool}}, typeof(Base.sort!), Array{Pair{String, Int64}, 1}}
          19.5 ms   Tuple{typeof(Base.join), Base.Generator{Base.UnitRange{Int64}, Main.var"#1#2"}, String}
          16.9 ms   Tuple{typeof(Base.collect), Base.Generator{Array{Array{Base.SubString{String}, 1}, 1}, Main.var"#5#6"}}
          16.8 ms   Tuple{typeof(Base.maximum), Array{Float64, 1}}
| ttfx.base_sparse@off               |       10 |      0 |    159.2 | 113 ms Tuple{typeof(Main.sparsework)} |
         113.3 ms   Tuple{typeof(Main.sparsework)}
          11.3 ms   Tuple{typeof(Base.mapreduce_impl), typeof(Base.identity), typeof(Base.add_sum), Array{Float64, 1}, Int64, Int64, Int64}
           7.5 ms   Tuple{typeof(Base.getindex), Core.TypeEgal{UInt64}}
           5.4 ms   Tuple{typeof(SparseArrays._sprandoverflows), Int64, Int64, Float64}
           5.2 ms   Tuple{typeof(Base.write), Base.IOStream, Array{UInt64, 1}}
| ttfx.base_structs@off              |       81 |      0 |    912.5 | 267 ms Tuple{typeof(Main.simulate), Int64} |
         267.0 ms   Tuple{typeof(Main.simulate), Int64}
          64.9 ms   Tuple{typeof(Random.XoshiroSimd.xoshiro_bulk_simd), Random.TaskLocalRNG, Ptr{UInt8}, Int64, Core.TypeEgal{Float64}, Base.Val{8}, typeof(Random.Xoshiro
          64.0 ms   Tuple{typeof(Base.grow_to!), Base.Dict{typeof(DataType), Float64}, Base.Generator{Array{Main.Shape, 1}, Main.var"#simulate##4#simulate##5"}, Int64}
          42.1 ms   Tuple{typeof(Base.merge!), Base.Dict{typeof(DataType), Real}, Base.Dict{typeof(DataType), Float64}}
          28.2 ms   Tuple{typeof(Base.setindex!), Base.Dict{typeof(DataType), Float64}, Float64, Core.TypeEgal{Main.Circle{Float64}}}
| ttfx.base_tasks@off                |       41 |      0 |    390.3 | 136 ms Tuple{typeof(Main.conc)} |
         136.2 ms   Tuple{typeof(Main.conc)}
          17.8 ms   Tuple{typeof(Base.put_unbuffered), Base.Channel{Any}, Tuple{Int64, Tuple{Int64}}, Base.UseDefaultToken}
          16.1 ms   Tuple{typeof(Base.verify_ntasks), Base.Iterators.Enumerate{Base.Iterators.Zip{Tuple{Base.UnitRange{Int64}}}}, Int64}
          16.0 ms   Tuple{Main.var"#conc##4#conc##5"{Base.Channel{Int64}, Base.ReentrantLock, Array{Int64, 1}}}
          14.8 ms   Tuple{typeof(Base.put_buffered), Base.Channel{Int64}, Int64, Base.UseDefaultToken}
| ttfx.base_test@off                 |       80 |      0 |   1265.9 | 412 ms Tuple{typeof(Test._inferred), Expr, Module} |
         411.6 ms   Tuple{typeof(Test._inferred), Expr, Module}
         176.6 ms   Tuple{Base.RedirectStdStream, Main.var"#1#2", Base.DevNull}
         149.3 ms   Tuple{typeof(Base.isapprox), Array{Int64, 1}, Array{Float64, 1}}
         133.0 ms   Tuple{Base.RedirectStdStream, Main.var"#3#4", Base.DevNull}
          60.8 ms   Tuple{typeof(Test.testset_forloop), Tuple{Expr, Expr}, Expr, LineNumberNode}
| ttfx.data@off                      |       62 |     11 |   3022.2 | 814 ms Tuple{typeof(Core.kwcall), NamedTuple{(:on,), Tuple{Symbol}}, typeof(DataAPI.innerjoin), D |
         814.3 ms   Tuple{typeof(Core.kwcall), NamedTuple{(:on,), Tuple{Symbol}}, typeof(DataAPI.innerjoin), DataFrames.DataFrame, DataFrames.DataFrame}
         445.1 ms R Tuple{typeof(Core.kwcall), NamedTuple{(:is_stdout, :alignment_anchor_fallback, :alignment_anchor_regex, :fit_table_in_display_horizontally, :fit_table
         320.2 ms   Tuple{typeof(CSV.read), Base.GenericIOBuffer{Memory{UInt8}}, Core.TypeEgal{DataFrames.DataFrame}}
         300.0 ms   Tuple{typeof(DataFrames.combine), DataFrames.GroupedDataFrame{DataFrames.DataFrame}, Pair{Symbol, typeof(Base.sum)}, Pair{Symbol, typeof(Base.maximum)
         250.6 ms   Tuple{typeof(CSV._parse), Array{UInt8, 1}, CSV.Dialect, CSV.ValueOpts, Symbol, Nothing, Int64, Bool, Int64, Int64, Symbol, Bool, Bool, Nothing, Nothin
| ttfx.dev@off                       |       50 |      0 |    376.8 | 58 ms Tuple{typeof(Random.XoshiroSimd.xoshiro_bulk_simd), Random.TaskLocalRNG, Ptr{UInt8}, Int64 |
          58.4 ms   Tuple{typeof(Random.XoshiroSimd.xoshiro_bulk_simd), Random.TaskLocalRNG, Ptr{UInt8}, Int64, Core.TypeEgal{Float64}, Base.Val{8}, typeof(Random.Xoshiro
          31.0 ms   Tuple{typeof(Base.rand), Int64}
          20.6 ms   Tuple{typeof(Base.Broadcast.materialize), Base.Broadcast.Broadcasted{Base.Broadcast.DefaultArrayStyle{1}, Nothing, Core.TypeEgal{Expr}, Tuple{Base.Ref
          20.0 ms   Tuple{typeof(BenchmarkTools.prunekwargs), Expr, Expr, Expr}
          19.9 ms   Tuple{typeof(Base.Broadcast.dotview), Array{Int64, 1}, Base.BitArray{1}}
| ttfx.flux@off                      |       74 |      6 |   1640.2 | 996 ms Tuple{typeof(Main.step!)} |
         996.4 ms   Tuple{typeof(Main.step!)}
          79.1 ms R Tuple{typeof(Core.kwcall), NamedTuple{(:varargs, :normalise, :world, :bindings), Tuple{Nothing, Bool, UInt64, Array{GlobalRef, 1}}}, Core.TypeEgal{Zyg
          63.1 ms R Tuple{typeof(Zygote.forward_codeinfo), IRTools.Inner.Meta, IRTools.Inner.IR, Array{GlobalRef, 1}}
          42.1 ms   Tuple{typeof(Zygote._pullback_generator), UInt64, Method, Core.TypeEgal{typeof(ZygoteRules._pullback)}, Core.TypeEgal{Zygote.Context{false}}, Core.Typ
          41.3 ms   Tuple{typeof(Base.map), Functors.var"#recurse#execute##0"{Functors.CachedWalkWithPath{Functors.ExcludeWalkWithKeyPath{Optimisers.TrainableStructWalkWi
| ttfx.jump@off                      |       51 |      2 |    618.3 | 104 ms Tuple{typeof(MathOptInterface.optimize!), MathOptInterface.Utilities.CachingOptimizer{Math |
         104.5 ms   Tuple{typeof(MathOptInterface.optimize!), MathOptInterface.Utilities.CachingOptimizer{MathOptInterface.Bridges.LazyBridgeOptimizer{HiGHS.Optimizer}, M
          66.4 ms   Tuple{typeof(MathOptInterface.Utilities.default_copy_to), MathOptInterface.Bridges.LazyBridgeOptimizer{HiGHS.Optimizer}, MathOptInterface.Utilities.Un
          61.4 ms   Tuple{typeof(MutableArithmetics.operate!!), typeof(MutableArithmetics.add_mul), JuMP.GenericVariableRef{Float64}, JuMP.GenericAffExpr{Float64, JuMP.Ge
          33.8 ms   Tuple{typeof(Base.sum), Array{JuMP.GenericVariableRef{Float64}, 1}}
          30.5 ms   Tuple{typeof(JuMP._moi_add_constraint), MathOptInterface.Utilities.CachingOptimizer{MathOptInterface.Bridges.LazyBridgeOptimizer{HiGHS.Optimizer}, Mat
| ttfx.makie@off                     |      122 |      4 |   1155.2 | 181 ms Tuple{typeof(Core.kwcall), NamedTuple{(:dpi,), Tuple{Float64}}, typeof(PNGFiles.save), Bas |
         181.3 ms   Tuple{typeof(Core.kwcall), NamedTuple{(:dpi,), Tuple{Float64}}, typeof(PNGFiles.save), Base.IOStream, Array{ColorTypes.ARGB32, 2}}
         161.7 ms   Tuple{typeof(Core.kwcall), NamedTuple{(:dpi,), Tuple{Float64}}, typeof(FileIO.save), FileIO.Stream{FileIO.DataFormat{:PNG}, Base.IOStream, Nothing}, B
          50.3 ms   Tuple{typeof(FileIO.save), FileIO.File{FileIO.DataFormat{:PNG}, String}, Makie.FigureAxisPlot}
          45.6 ms   Tuple{typeof(Core.kwcall), NamedTuple{(:dpi,), Tuple{Float64}}, typeof(FileIO.action), Symbol, Array{Union{Base.PkgId, Module}, 1}, FileIO.Formatted{F
          45.4 ms   Tuple{typeof(Base.ntuple), Base.var"#_eachslice##2#_eachslice##3"{Tuple{Int64}}, Int64}
| ttfx.mtk@off                       |       80 |      0 |    648.7 | 140 ms Tuple{typeof(Symbolics.parse_vars), Symbol, Core.TypeEgal{Real}, Tuple{Expr, Expr}} |
         139.6 ms   Tuple{typeof(Symbolics.parse_vars), Symbol, Core.TypeEgal{Real}, Tuple{Expr, Expr}}
          58.2 ms   Tuple{ModelingToolkitBase.MTKParametersReconstructor{Base.ComposedFunction{ModelingToolkitBase.PConstructorApplicator{typeof(Base.identity)}, Modeling
          44.4 ms   Tuple{typeof(SciMLBase.remake), SciMLBase.ODEProblem{Array{Float64, 1}, Tuple{Float64, Float64}, true, ModelingToolkitBase.MTKParameters{Array{Float64
          27.1 ms   Tuple{typeof(Symbolics.parse_vars), Symbol, Core.TypeEgal{Real}, Tuple{Symbol, Symbol}, typeof(ModelingToolkitBase.toparam_validate)}
          24.1 ms   Tuple{SciMLBase.var"##_#kw_body#25", LinearAlgebra.UniformScaling{Bool}, Nothing, Nothing, Nothing, Nothing, Nothing, Nothing, Nothing, Nothing, Nothi
| ttfx.ode@off                       |       18 |      6 |   1769.6 | 980 ms Tuple{typeof(OrdinaryDiffEqCore.perform_step!), OrdinaryDiffEqCore.ODEIntegrator{OrdinaryD |
         980.3 ms R Tuple{typeof(OrdinaryDiffEqCore.perform_step!), OrdinaryDiffEqCore.ODEIntegrator{OrdinaryDiffEqRosenbrock.Rodas5P{ADTypes.AutoForwardDiff{1, ForwardDi
         390.7 ms   Tuple{typeof(CommonSolve.solve), SciMLBase.ODEProblem{Array{Float64, 1}, Tuple{Float64, Float64}, true, SciMLBase.NullParameters, SciMLBase.ODEFunctio
         280.4 ms   Tuple{typeof(CommonSolve.solve), SciMLBase.ODEProblem{Array{Float64, 1}, Tuple{Float64, Float64}, true, SciMLBase.NullParameters, SciMLBase.ODEFunctio
          25.7 ms R Tuple{typeof(SciMLBase.check_error), OrdinaryDiffEqCore.ODEIntegrator{OrdinaryDiffEqRosenbrock.Rodas5P{ADTypes.AutoForwardDiff{1, ForwardDiff.Tag{Diff
          22.5 ms   Tuple{SciMLBase.var"##_#kw_body#25", LinearAlgebra.UniformScaling{Bool}, Nothing, Nothing, Nothing, Nothing, Nothing, Nothing, Nothing, Nothing, Nothi
| ttfx.plots@off                     |       57 |      0 |    227.1 | 28 ms Tuple{typeof(Bzip2_jll.eager_mode)} |
          28.4 ms   Tuple{typeof(Bzip2_jll.eager_mode)}
           9.5 ms   Tuple{typeof(Libiconv_jll.eager_mode)}
           9.4 ms   Tuple{typeof(JpegTurbo_jll.eager_mode)}
           8.0 ms   Tuple{typeof(LazyJLLWrappers.get_julia_libpaths)}
           7.7 ms   Tuple{typeof(LAME_jll.eager_mode)}
| ttfx.sci@off                       |      102 |      2 |   3734.5 | 1444 ms Tuple{typeof(CommonSolve.solve), SciMLBase.NonlinearProblem{Array{Float64, 1}, false, Floa |
        1443.6 ms   Tuple{typeof(CommonSolve.solve), SciMLBase.NonlinearProblem{Array{Float64, 1}, false, Float64, SciMLBase.NonlinearFunction{false, SciMLBase.AutoSpecia
         281.3 ms   Tuple{typeof(CommonSolve.solve), SciMLBase.OptimizationProblem{true, SciMLBase.OptimizationFunction{true, ADTypes.AutoForwardDiff{nothing, Nothing}, t
         260.5 ms   Tuple{typeof(Optim.optimize), NLSolversBase.TwiceDifferentiable{Float64, Array{Float64, 1}, Float64, Array{Float64, 2}, Array{Float64, 1}, Array{Float
         138.9 ms   Tuple{typeof(CommonSolve.solve!), OptimizationBase.OptimizationCache{Optim.LBFGS{Nothing, LineSearches.InitialStatic{Float64}, LineSearches.HagerZhang
         135.1 ms   Tuple{LineSearches.HagerZhang{Float64, Base.RefValue{Bool}}, LineSearches.var"#ϕdϕ#make_ϕdϕ##0"{Optim.ManifoldObjective{Optim.Flat, NLSolversBase.Twic
| ttfx.stats@off                     |      140 |      1 |   2942.6 | 1024 ms Tuple{typeof(Base.show), Base.DevNull, Base.Multimedia.MIME{:var"text/plain"}, GLM.LinearM |
        1024.5 ms   Tuple{typeof(Base.show), Base.DevNull, Base.Multimedia.MIME{:var"text/plain"}, GLM.LinearModel{GLM.LmResp{Array{Float64, 1}}, GLM.DensePredChol{Float6
         392.9 ms   Tuple{typeof(GLM.lm), Array{Float64, 2}, Array{Float64, 1}}
          83.5 ms   Tuple{typeof(Base.rand), Distributions.Gamma{Float64}, Int64}
          73.8 ms   Tuple{Base.var"##sprint#490", Nothing, Int64, typeof(Base.sprint), typeof(Base.show), StatsBase.PValue}
          56.8 ms   Tuple{typeof(Base.inv), LinearAlgebra.CholeskyPivoted{Float64, Array{Float64, 2}, Array{Int64, 1}}}
| ttfx.sym@off                       |       50 |      0 |    777.9 | 104 ms Tuple{typeof(SymbolicUtils._factor_common_trig_term), SymbolicUtils.BasicSymbolicImpl.var" |
         103.8 ms   Tuple{typeof(SymbolicUtils._factor_common_trig_term), SymbolicUtils.BasicSymbolicImpl.var"typeof(BasicSymbolicImpl)"{SymbolicUtils.SymReal}}
          73.2 ms   Tuple{typeof(SymbolicUtils.substitute), Symbolics.Num, Base.Dict{Symbolics.Num, Float64}}
          58.5 ms   Tuple{typeof(SymbolicUtils.metadata_isequal), Tuple{Symbol, Symbol}, Tuple{Symbol, Symbol}}
          48.0 ms   Tuple{typeof(Base.var"^"), Float64, SymbolicUtils.BasicSymbolicImpl.var"typeof(BasicSymbolicImpl)"{SymbolicUtils.SymReal}}
          41.0 ms   Tuple{SymbolicUtils.DefaultSubstituter{false, Base.Dict{Symbolics.Num, Float64}, typeof(SymbolicUtils.default_substitute_filter), Base.IdDict{Symbolic
| ttfx.tables@off                    |       62 |      6 |   1207.9 | 485 ms Tuple{typeof(Core.kwcall), NamedTuple{(:is_stdout,), Tuple{Bool}}, typeof(PrettyTables._pr |
         485.1 ms R Tuple{typeof(Core.kwcall), NamedTuple{(:is_stdout,), Tuple{Bool}}, typeof(PrettyTables._printing_backend), Base.Val{:text}, PrettyTables.PrintingSpec}
          79.5 ms   Tuple{typeof(JSON3.read), String, Core.TypeEgal{Main.Rec}}
          75.4 ms   Tuple{JSON3.var"##parse#kw_body#14", Bool, Base.Pairs{Symbol, Union{}, Nothing, NamedTuple{(), Tuple{}}}, typeof(JSON3.parse), String, Core.TypeEgal{M
          60.9 ms   Tuple{typeof(PrettyTables.pretty_table), Base.DevNull, NamedTuple{(:a, :b, :c), Tuple{Array{Int64, 1}, Array{String, 1}, Array{Float64, 1}}}}
          48.3 ms R Tuple{typeof(PrettyTables._text__render_table), PrettyTables.TableData, PrettyTables.RenderContext, Union{Base.Val{:print}, Base.Val{:show}}, Bool, Ar
| ttfx.units@off                     |      101 |      0 |   1343.6 | 229 ms Tuple{typeof(Base.var"+"), Unitful.Quantity{Int64, Unitful.Dimensions{(Unitful.Dimension{: |
         228.9 ms   Tuple{typeof(Base.var"+"), Unitful.Quantity{Int64, Unitful.Dimensions{(Unitful.Dimension{:Length}(power=Base.Rational{Int64}(num=1, den=1)),)}(), Unit
         122.9 ms   Tuple{typeof(Unitful.lookup_units), Array{Module, 1}, Symbol}
          56.6 ms   Tuple{typeof(Base.string), IntervalArithmetic.Interval{Float64}}
          53.6 ms   Tuple{typeof(IntervalArithmetic._mult), typeof(Base.var"*"), IntervalArithmetic.BareInterval{Float64}, IntervalArithmetic.BareInterval{Float64}}
          45.2 ms   Tuple{typeof(Base.string), Unitful.Quantity{Base.Rational{Int64}, Unitful.Dimensions{(Unitful.Dimension{:Length}(power=Base.Rational{Int64}(num=1, den
| ttfx.web@off                       |       45 |      0 |    986.2 | 317 ms Tuple{typeof(Main.roundtrip), Int64} |
         316.9 ms   Tuple{typeof(Main.roundtrip), Int64}
         198.9 ms   Tuple{typeof(HTTP._serve_h1_conn!), HTTP.Server{typeof(Main.handler)}, HTTP._ServerConn, HTTP._ServerPrefaceConn{Reseau.TCP.Conn}, Bool}
          59.7 ms   Tuple{typeof(HTTP._response_head), HTTP.Response{String}, Bool, Bool}
          56.4 ms   Tuple{typeof(HTTP._fixed_response_head), HTTP.Response{String}}
          36.3 ms   Tuple{JSON.WriteClosure{JSON.WriteOptions{JSON.JSONWriteStyle{Nothing}}, false, Nothing}, String, Array{Int64, 1}}
