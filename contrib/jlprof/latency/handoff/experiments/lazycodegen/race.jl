# Several threads need native code for the first time at once (the task function is not compiled yet when
# the tasks are scheduled), while other threads run collections.
g() = (x = 0; for i in 1:1000; x += i; end; x)
ts = Task[]
for i in 1:8
    t = Task(g); t.sticky = false; push!(ts, t)
end
gs = Task[]
for i in 1:4
    t = Task(GC.gc); t.sticky = false; push!(gs, t)
end
for t in gs; schedule(t); end
for t in ts; schedule(t); end
s = 0
for t in ts; global s += fetch(t); end
for t in gs; wait(t); end
println(s)
