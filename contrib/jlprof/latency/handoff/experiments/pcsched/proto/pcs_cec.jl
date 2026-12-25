function create_expr_cache(pkg::PkgId, input::PkgLoadSpec, output::String, output_o::Union{Nothing, String},
                           flags::Cmd=``, cacheflags::CacheFlags=CacheFlags(),
                           internal_stderr::Redirectable = stderr, internal_stdout::Redirectable = stdout, loadable_exts::Union{Vector{PkgId},Nothing}=nothing;
                           report_timing::Bool=false,
                           preresolved::Vector{PreresolvedPkg} = preresolved_entries())
    @nospecialize internal_stderr internal_stdout
    depot_path = String[abspath(x) for x in DEPOT_PATH]
    dl_load_path = String[abspath(x) for x in DL_LOAD_PATH]
    load_path = String[abspath(x) for x in Base.load_path()]
    # if pkg is a stdlib, append its parent Project.toml to the load path
    triggers = get(EXT_PRIMED, pkg, nothing)
    if triggers !== nothing
        parentid = triggers[1]
        for env in load_path
            project_file = env_project_file(env)
            if project_file === true
                _, parent_project_file = entry_point_and_project_file(env, parentid.name)
                if parent_project_file !== nothing
                    parentproj = project_file_name_uuid(parent_project_file, parentid.name)
                    if parentproj == parentid
                        push!(load_path, parent_project_file)
                    end
                end
            end
        end
    end
    path_sep = Sys.iswindows() ? ';' : ':'
    any(path -> path_sep in path, load_path) &&
        error("LOAD_PATH entries cannot contain $(repr(path_sep))")

    if output_o === nothing
        # remove options that make no difference given the other cache options
        cacheflags = CacheFlags(cacheflags, opt_level=0)
    end
    opts = translate_cache_flags(cacheflags, CacheFlags()) # julia_cmd is generated for the running system, and must be fixed if running for precompile instead
    # julia_cmd forwards --code-coverage only for pid-dependent output paths,
    # so request the image's instrumentation explicitly (later options win)
    append!(opts, coverage_cache_options(cacheflags))
    if output_o !== nothing
        @debug "Generating object cache file for $(repr(MIME"text/plain"(), pkg))"
        cpu_target = get(ENV, "JULIA_CPU_TARGET", nothing)
        push!(opts, "--output-o", output_o)
    else
        @debug "Generating cache file for $(repr(MIME"text/plain"(), pkg))"
        cpu_target = nothing
    end
    push!(opts, "--output-ji", output)
    if isassigned(PRECOMPILE_TRACE_COMPILE)
        push!(opts, "--trace-compile=$(PRECOMPILE_TRACE_COMPILE[])")
        push!(opts, "--trace-compile-timing")
    end

    cmd = `$(julia_cmd(;cpu_target)::Cmd)
           $(flags)
           $(opts)
           --output-incremental=yes
           --startup-file=no --history-file=no --warn-overwrite=yes
           $(have_color === nothing ? "--color=auto" : have_color ? "--color=yes" : "--color=no")
           -`
    cmd = addenv(cmd, "OPENBLAS_NUM_THREADS" => 1, "JULIA_NUM_THREADS" => 1,
                 # don't let the worker outlive us if we get killed
                 "JULIA_EXIT_WITH_PARENT_PID" => Int(getpid()))
    # Only request per-package timing reports when explicitly asked for (e.g. by
    # precompilepkgs), so that the marker lines don't leak into normal load logs.
    report_timing && (cmd = addenv(cmd, "JULIA_PRECOMP_REPORT_TIMING" => 1))
    cmd = Base.Precompilation.PCS.wrap_cmd(pkg, cmd)
    io = open(pipeline(cmd, stderr = internal_stderr, stdout = internal_stdout),
              "w", stdout)
    # write data over stdin to avoid the (unlikely) case of exceeding max command line size
    write(io.in, """
        empty!(Base.EXT_DORMITORY) # If we have a custom sysimage with `EXT_DORMITORY` prepopulated
        Base.track_nested_precomp($(_pkg_str(push!(copy(precompilation_stack), pkg))))
        Base.loadable_extensions = $(_pkg_str(loadable_exts))
        Base.precompiling_extension = $(loading_extension)
        Base.include_package_for_output($(_pkg_str(pkg)), $(repr(abspath(input.path))), $(repr(input.julia_edition)), $(repr(depot_path)), $(repr(dl_load_path)),
            $(repr(load_path)), $(repr(source_path(nothing))), $(_preresolved_str(preresolved)))
        """)
    close(io.in)
    return io
end
