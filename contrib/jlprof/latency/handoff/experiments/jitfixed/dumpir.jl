using InteractiveUtils
f_7(x::Int) = x + 7
println("===== unoptimized =====")
code_llvm(stdout, f_7, (Int,); raw=true, dump_module=true, optimize=false, debuginfo=:source)
println("===== optimized =====")
code_llvm(stdout, f_7, (Int,); raw=true, dump_module=true, optimize=true, debuginfo=:source)
println("===== native =====")
code_native(stdout, f_7, (Int,); dump_module=true, debuginfo=:none)
