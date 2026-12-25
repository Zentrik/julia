function Precompilation.spawn_precompile_tasks!(s::PrecompileSession;
        direct_deps, was_processed, configs, circular_deps,
        requested_pkgids, pkg_names, requested_pkgs, from_loading)
    batch_tasks = Task[]
    sourcespecs = Dict{PkgId,Union{Nothing,Base.PkgLoadSpec}}(pkg => Base.locate_package_load_spec(pkg) for pkg in keys(direct_deps))
    priorities = SchedulePriorities(direct_deps, sourcespecs)
    PCS.setup!(s, direct_deps, priorities)
    @lock s.cache_lock merge!(s.sourcespecs, sourcespecs)
    for (pkg, deps) in direct_deps
        sourcespec = sourcespecs[pkg]
        cachepaths = sourcespec === nothing ? String[] : cachefile_candidates(pkg, sourcespec)
        freshpaths = String[]
        @lock s.cache_lock s.cachepath_cache[pkg] = freshpaths
        single_requested_pkg = length(requested_pkgs) == 1 &&
            (pkg in requested_pkgids || pkg.name in pkg_names)
        for config in configs
            pkg_config = (pkg, config)
            # look up under print_lock (the drainer may insert into s.jobs concurrently)
            job = @lock s.print_lock s.jobs[pkg_config]
            if sourcespec === nothing
                mark_failed!(job, "Error: Missing source file for $(pkg)")
                mark_completed_pkgid!(pkg)
                @lock s.print_lock (s.n_done += 1)
                notify(was_processed[pkg_config])
                continue
            end
            if from_loading && single_requested_pkg && occursin(r"\b__precompile__\(\s*false\s*\)", read(sourcespec.path, String))
                @lock s.print_lock begin
                    Base.@logmsg s.logcalls "Disabled precompiling $(repr(MIME"text/plain"(), pkg)) since the text `__precompile__(false)` was found in file."
                end
                mark_completed_pkgid!(pkg)
                @lock s.print_lock (s.n_done += 1)
                notify(was_processed[pkg_config])
                continue
            end
            @lock BG @lock BG.pkg_done begin
                BG.pending_pkgids[pkg] = get(BG.pending_pkgids, pkg, 0) + 1
                notify(BG.pkg_done)
            end
            flags, cacheflags = config
            task = Threads.@spawn :samepool try
                loaded = s.warn_loaded && (pkg in s.start_loaded_modules)
                for dep in deps
                    wait(was_processed[(dep,config)])
                    if should_stop(s)
                        return
                    end
                end
                circular = pkg in circular_deps
                forced = s.force && !circular && !(@lock s.print_lock pkg in s.unforced) && (s.force_stdlibs || !is_stdlib_source(sourcespec))
                freshpath = @lock s.cache_lock Base.compilecache_freshest_path(pkg; ignore_loaded=s.ignore_loaded,
                    stale_cache=s.stale_cache, cachepath_cache=s.cachepath_cache, cachepaths, sourcespec, flags=cacheflags, unverified=unverified_set(s, from_loading))
                is_stale = forced || freshpath === nothing
                # Loading keeps using the version that is already loaded, so a build of the
                # environment's version could not be used in this session.
                skip_loaded = is_stale && !forced && from_loading && !s.ignore_loaded && pkg in s.start_loaded_modules
                if is_stale && !forced && !circular && !skip_loaded && Base.CACHE_FETCH_HOOK[] !== nothing
                    # a cache-fetch hook gets one chance to materialize a
                    # cachefile before we schedule a local compile; this runs
                    # after the dep waits above, so dependency cachefiles are
                    # in place for the hook to key against
                    if Base.maybe_fetch_cache(pkg, sourcespec.path)
                        local fetched_cachepaths = cachefile_candidates(pkg, sourcespec)
                        freshpath = @lock s.cache_lock Base.compilecache_freshest_path(pkg; ignore_loaded=s.ignore_loaded,
                            stale_cache=s.stale_cache, cachepath_cache=s.cachepath_cache,
                            cachepaths=fetched_cachepaths, sourcespec, flags=cacheflags, unverified=unverified_set(s, from_loading))
                        is_stale = freshpath === nothing
                    end
                end
                if !is_stale
                    @lock s.cache_lock push!(freshpaths, freshpath)
                end
                if !circular && is_stale && !skip_loaded
                    is_serial_dep = pkg in s.serial_deps
                    is_project_dep = pkg in s.project_deps
                    # an extension always loads its parent and triggers, so it can never
                    # be attempted when one of them failed; that is not worth reporting
                    is_ext = haskey(s.ext_to_parent, pkg)
                    root = (s.skip_dependents || is_ext) ? failed_dependency(s, deps, config) : nothing
                    if root !== nothing
                        # loading `root` would fail again, so do not spend a worker on it
                        @lock s.print_lock mark_dep_failed!(job, root)
                        # only project deps get a line; a failure low in the graph would otherwise
                        # list most of the environment, and the count in the summary covers the rest
                        (is_ext || !is_project_dep) && return
                        name = describe_pkg(s, pkg, is_project_dep, is_serial_dep, flags, cacheflags)
                        @lock s.print_lock begin
                            !s.fancyprint && isempty(s.pkg_queue) && BG.monitoring && print_header(s)
                            push!(s.pkg_queue, pkg_config)
                            !s.fancyprint && BG.monitoring && println(s.logio, " "^12,
                                color_string("  ✗ ", Base.error_color(), s.hascolor), name,
                                color_string(" (skipped, $root failed to precompile)", :light_black, s.hascolor))
                        end
                        return
                    end
                    PCS.ready!(pkg)
                    Base.acquire(s.parallel_limiter; priority=PCS.priority(priorities, pkg), cancel=() -> should_stop(s))
                    PCS.decide!(pkg)

                    # The worker gets the write end as a raw handle. Opening it here as well would
                    # bind it to our IOCP on Windows, after which every write in the worker takes a
                    # thread-pool round trip; with output-heavy packages under load that is minutes.
                    std_rd, std_wr = Base.link_pipe(true, true)
                    std_out = try
                        Base.open_pipe!(Base.PipeEndpoint(), std_rd)
                    catch
                        Base.close_pipe_sync(std_rd)
                        Base.close_pipe_sync(std_wr)
                        rethrow()
                    end
                    t_monitor = Threads.@spawn :samepool precompilepkgs_monitor_std(s, pkg_config, job, std_out,
                        single_requested_pkg)

                    name = describe_pkg(s, pkg, is_project_dep, is_serial_dep, flags, cacheflags)
                    try
                        @lock s.print_lock begin
                            !s.fancyprint && isempty(s.pkg_queue) && BG.monitoring && print_header(s)
                            push!(s.pkg_queue, pkg_config)
                        end
                        mark_started!(job)
                        s.fancyprint && notify(s.first_started)
                        if should_stop(s)
                            return
                        end
                        loadable_exts = haskey(s.ext_to_parent, pkg) ? filter((dep)->haskey(s.ext_to_parent, dep), s.triggers[pkg]) : nothing

                        flags_ = if !isempty(deps)
                            `$flags --compiled-modules=strict`
                        else
                            flags
                        end

                        pid_ch = Channel{Int32}(1)
                        if from_loading && pkg in requested_pkgids
                            Base.errormonitor(Threads.@spawn :samepool begin
                                pid = try; take!(pid_ch); catch; Int32(0); end
                                pid > 0 && @lock s.print_lock set_pid!(job, pid)
                                pid > 0 && PCS.set_pid!(pkg, pid)
                            end)
                            t = @elapsed ret = begin
                                Base.compilecache(pkg, sourcespec, std_wr, std_wr, !s.ignore_loaded;
                                                  flags=flags_, cacheflags, loadable_exts, signal_channel=make_signal_channel(),
                                                  pid_channel=pid_ch, report_timing=true,
                                                  preresolved=preresolved_closure(s, pkg))
                            end
                        else
                            fullname = full_name(s.ext_to_parent, pkg)
                            Base.errormonitor(Threads.@spawn :samepool begin
                                pid = try; take!(pid_ch); catch; Int32(0); end
                                pid > 0 && @lock s.print_lock set_pid!(job, pid)
                                pid > 0 && PCS.set_pid!(pkg, pid)
                            end)
                            t = @elapsed ret = precompile_pkgs_maybe_cachefile_lock(s, pkg_config, job, fullname) do
                                if should_stop(s)
                                    return ErrorException("canceled")
                                end
                                local cachepaths = cachefile_candidates(pkg, sourcespec)
                                local freshpath = @lock s.cache_lock Base.compilecache_freshest_path(pkg; ignore_loaded=s.ignore_loaded,
                                    stale_cache=s.stale_cache, cachepath_cache=s.cachepath_cache, cachepaths, sourcespec, flags=cacheflags, unverified=unverified_set(s, from_loading))
                                local is_stale = forced || freshpath === nothing
                                if !is_stale
                                    @lock s.cache_lock push!(freshpaths, freshpath)
                                    return nothing
                                end
                                s.logcalls === CoreLogging.Debug && @lock s.print_lock begin
                                    @debug "Precompiling $(repr(MIME"text/plain"(), pkg))"
                                end
                                Base.compilecache(pkg, sourcespec, std_wr, std_wr, !s.ignore_loaded;
                                                  flags=flags_, cacheflags, loadable_exts, signal_channel=make_signal_channel(),
                                                  pid_channel=pid_ch, report_timing=true,
                                                  preresolved=preresolved_closure(s, pkg))
                            end
                        end
                        if ret isa Exception
                            mark_soft_error!(job)
                            !s.fancyprint && !s.brief && BG.monitoring && @lock s.print_lock begin
                                println(s.logio, timing_string(t), color_string("  ? ", Base.warn_color(), s.hascolor), name)
                            end
                        else
                            cache_bytes = Int64(0)
                            if ret !== nothing
                                cf_jl, cf_so = ret::Tuple{String, Union{Nothing, String}}
                                cache_bytes = _precompile_cache_bytes(cf_jl, cf_so)
                            end
                            !s.fancyprint && !s.brief && BG.monitoring && @lock s.print_lock begin
                                verbose_prefix = BG.verbose ? format_verbose_timing(job.verbose_timing, t, cache_bytes, job.peak_rss_bytes, s.hascolor) : ""
                                println(s.logio, timing_string(t), verbose_prefix, color_string("  ✓ ", loaded ? Base.warn_color() : :green, s.hascolor), name)
                            end
                            if ret !== nothing
                                mark_recompiled!(job)
                                cachefile, _ = ret::Tuple{String, Union{Nothing, String}}
                                build_id, _ = Base.parse_cache_buildid(cachefile)
                                stale_cache_key = (pkg, build_id, sourcespec, cachefile, s.ignore_loaded, cacheflags)::StaleCacheKey
                                @lock s.cache_lock begin
                                    push!(freshpaths, cachefile)
                                    s.stale_cache[stale_cache_key] = false
                                end
                                if loaded && Base.module_build_id(Base.loaded_modules[pkg]) != build_id
                                    @lock s.print_lock begin
                                        s.n_loaded += 1
                                        push!(s.loaded_pkgs, pkg)
                                    end
                                end
                            elseif loaded
                                # another process compiled this package; conservatively warn
                                @lock s.print_lock begin
                                    s.n_loaded += 1
                                    push!(s.loaded_pkgs, pkg)
                                end
                            end
                        end
                    catch err
                        err isa InterruptException && rethrow()
                        # If cancel was requested, this failure is almost certainly the
                        # subprocess being SIGKILL'd by the cancel; don't report it as
                        # a precompile failure.
                        if !(@lock BG BG.cancel_requested)
                            mark_failed!(job, sprint(showerror, err))
                            !s.fancyprint && BG.monitoring && @lock s.print_lock begin
                                println(s.logio, " "^12, color_string("  ✗ ", Base.error_color(), s.hascolor), name)
                            end
                        end
                    finally
                        try
                            Base.close_pipe_sync(std_wr)
                            wait(t_monitor)
                        finally
                            try; close(pid_ch); catch; end
                            @lock s.print_lock clear_pid!(job)
                            PCS.finished!(pkg)
                            Base.release(s.parallel_limiter)
                        end
                    end
                else
                    if !is_stale
                        @lock s.print_lock begin
                            s.n_already_precomp += 1
                            if loaded
                                fresh_build_id, _ = Base.parse_cache_buildid(freshpath)
                                if Base.module_build_id(Base.loaded_modules[pkg]) != fresh_build_id
                                    s.n_loaded += 1
                                    push!(s.loaded_pkgs, pkg)
                                end
                            end
                        end
                    end
                end
            finally
                @lock BG @lock BG.pkg_done begin
                    n = get(BG.pending_pkgids, pkg, 0) - 1
                    if n <= 0
                        delete!(BG.pending_pkgids, pkg)
                        push!(BG.completed_pkgids, pkg)
                    else
                        BG.pending_pkgids[pkg] = n
                    end
                    notify(BG.pkg_done)
                end
                @lock s.print_lock (s.n_done += 1)
                notify(was_processed[pkg_config])
            end
            push!(batch_tasks, task)
        end
    end
    return batch_tasks
end
