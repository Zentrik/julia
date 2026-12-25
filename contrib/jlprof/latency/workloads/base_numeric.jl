# env: none
#= load =#
using LinearAlgebra, Statistics, Random
#= def =#
function numeric()
    Random.seed!(1); A = rand(60, 60); b = rand(60); x = A \ b; r = norm(A * x - b)
    S = A' * A; e = eigvals(Symmetric(S)); F = lu(A); Q = qr(A); d = det(F)
    v = randn(10_000); m = mean(v); sd = std(v); q = quantile(v, [0.1, 0.5, 0.9]); c = cor(v[1:5000], v[5001:end])
    w = sort(v); p = sortperm(v); idx = findall(>(1.5), v); cs = cumsum(v); mx = maximum(abs, v)
    B = @. sin(A) + 2 * A^2 - exp(-A); t = sum(B; dims = 1); z = [i * j for i in 1:20, j in 1:20]; k = kron(z[1:3, 1:3], [1 2; 3 4])
    return r + sum(e) + d + m + sd + sum(q) + c + w[1] + p[1] + length(idx) + cs[end] + mx + sum(t) + sum(k) + size(Q.R, 1)
end
#= first =#
numeric()
#= second =#
numeric()
