# env: web
#= load =#
using HTTP, JSON
#= def =#
handler(req) = HTTP.Response(200, JSON.json(Dict("path" => req.target, "n" => [1, 2, 3])))
function roundtrip(port)
    server = HTTP.serve!(handler, "127.0.0.1", port)
    try
        r = HTTP.get("http://127.0.0.1:$port/hello"; proxy = nothing, retry = false, readtimeout = 20)
        return JSON.parse(String(r.body))["n"][3]
    finally
        close(server)
    end
end
#= first =#
roundtrip(18471)
#= second =#
roundtrip(18472)
