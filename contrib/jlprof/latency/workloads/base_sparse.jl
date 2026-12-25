# env: none
#= load =#
using SparseArrays, LinearAlgebra, Random
#= def =#
function sparsework()
    Random.seed!(2); A = sprand(200, 200, 0.05) + 10I; b = rand(200); x = A \ b; r = norm(A * x - b)
    B = A' * A; C = A[1:50, 1:50]; n = nnz(B); F = cholesky(Symmetric(B)); y = F \ b; I2, J, V = findnz(C); S = sparse(I2, J, V, 50, 50); d = diag(S)
    return r + n + sum(y) + sum(d) + sum(S * ones(50))
end
#= first =#
sparsework()
#= second =#
sparsework()
