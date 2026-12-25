#!/bin/sh
# mktree.sh TREE USRDIR : a shadow install tree whose bin/julia is a wrapper around USRDIR/bin/julia.
# Run julia with JULIA_BINDIR=TREE/bin: Base.julia_cmd() then starts precompile workers through the wrapper,
# which gives each worker (a julia started with --output-ji) its own --trace-compile file with timings,
# $DUPSPEC_TRACE_DIR/<pid>.trace, and saves the worker's command line in <pid>.cmd.
set -e
T=$1; U=$2
rm -rf "$T"; mkdir -p "$T/bin"
for d in etc include lib libexec share manifest tools; do ln -s "$U/$d" "$T/$d"; done
cat > "$T/bin/julia" <<EOS
#!/bin/sh
d="\$DUPSPEC_TRACE_DIR"
if [ -n "\$d" ]; then
  for a in "\$@"; do
    if [ "\$a" = "--output-ji" ]; then
      printf '%s\n' "\$*" > "\$d/\$\$.cmd"
      exec "$U/bin/julia" --trace-compile="\$d/\$\$.trace" --trace-compile-timing "\$@"
    fi
  done
fi
exec "$U/bin/julia" "\$@"
EOS
chmod +x "$T/bin/julia"
