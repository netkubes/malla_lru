#!/bin/sh
# Runs every scenario, or those named, and prints Markdown tables. Leave the machine alone meanwhile.
#
#   mix deps.get && ./run.sh > results/my-machine.md
#   ./run.sh ops limit
cd "$(dirname "$0")" || exit 1
mix compile >&2 || exit 1

table() {
  scenario=$1
  shift
  mix run --no-compile run.exs "$scenario" header
  for cache in "$@"; do mix run --no-compile run.exs "$scenario" "$cache"; done
  echo
}

# The same with all the caches at once, for scenarios of little load and fixed pace
table_at_once() {
  scenario=$1
  shift
  out=$(mktemp -d "${TMPDIR:-/tmp}/bench.XXXXXX") || exit 1
  mix run --no-compile run.exs "$scenario" header
  for cache in "$@"; do mix run --no-compile run.exs "$scenario" "$cache" >"$out/$cache" & done
  wait
  for cache in "$@"; do cat "$out/$cache"; done
  rm -rf "$out"
  echo
}

elixir -e 'IO.puts("OTP #{System.otp_release()}, Elixir #{System.version()}, #{:erlang.system_info(:system_architecture)}, N = #{System.schedulers_online()}\n")'

for scenario in ${*:-ops limit hits scans groups herd}; do
  case $scenario in
    ops) table ops ets malla_lru "malla_lru quiet" "malla_lru strict" "malla_lru sampled" \
      cachex "cachex stats" "cachex lru" nebulex "nebulex quiet" con_cache ;;
    limit) table limit malla_lru "malla_lru sampled" cachex nebulex ;;
    hits | scans) table_at_once "$scenario" "ideal lru" malla_lru "malla_lru sampled" \
      "malla_lru two_hit" cachex "cachex lru" nebulex ;;
    groups) table groups malla_lru cachex nebulex ets ;;
    herd) table herd malla_lru cachex nebulex con_cache ;;
  esac
done
