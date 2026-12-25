tp() = Base.llvmcall(("""
declare ptr @llvm.thread.pointer.p0()
define i64 @entry() {
  %p = call ptr @llvm.thread.pointer.p0()
  %i = ptrtoint ptr %p to i64
  ret i64 %i
}""", "entry"), UInt, Tuple{})
asmtp() = Base.llvmcall("""
  %p = call ptr asm "movq %fs:0, \$0", "=r"()
  %i = ptrtoint ptr %p to i64
  ret i64 %i""", UInt, Tuple{})
println(tp() == asmtp(), " ", repr(tp()))
