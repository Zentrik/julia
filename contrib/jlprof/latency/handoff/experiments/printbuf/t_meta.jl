Base.@nospecializeinfer f(@nospecialize(io::IO), v, a='[', b=']') = 1
for m in methods(f); println(m.sig, " nospec=", m.nospecialize, " nsinfer=", m.nospecializeinfer); end
function g(io::IO, X::AbstractVecOrMat, pre::AbstractString = " ", hmod::Integer = 5)
    @nospecialize io
    Base.@nospecializeinfer
    2
end
for m in methods(g); println(m.sig, " nospec=", m.nospecialize, " nsinfer=", m.nospecializeinfer); end
Base.@nospecializeinfer function h(@nospecialize(io::IO), X::AbstractVecOrMat, pre::AbstractString = " ", hmod::Integer = 5)
    3
end
for m in methods(h); println(m.sig, " nospec=", m.nospecialize, " nsinfer=", m.nospecializeinfer); end
