# env: flux
#= load =#
using Flux
#= def =#
loss(m, x, y) = Flux.mse(m(x), y)
function step!()
    model = Chain(Dense(4 => 8, relu), Dense(8 => 2)); x = rand(Float32, 4, 16); y = rand(Float32, 2, 16)
    opt = Flux.setup(Adam(), model); g = Flux.gradient(loss, model, x, y); Flux.update!(opt, model, g[1]); loss(model, x, y)
end
#= first =#
step!()
#= second =#
step!()
