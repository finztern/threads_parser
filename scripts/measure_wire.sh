#!/usr/bin/env bash
# How much does the parser really move over the network? (the number a VPS plan with a traffic limit depends on). 5 minutes, from the
# project root of the machine that runs the parser (the second container is used when it runs, else the parser of this directory):
#   git fetch origin proxy-quality-scoring && git show origin/proxy-quality-scoring:scripts/measure_wire.sh | bash -s
#
# Idea: the parser's HTTP clients talk to sing-box over 127.0.0.1, and what travels there is what Threads sent (compressed, TLS), so the
# loopback byte counter (/proc/net/dev, tx+rx counts every byte twice) is the page traffic on the wire. The "decoded" figure of the
# parser's log is the same pages after decompression. The main interface of the host is shown too, as an upper bound (it carries everything
# else of the host as well). Settings: WINDOW_S=300 NAME=threads_parser_new
set -uo pipefail
WINDOW_S="${WINDOW_S:-300}"
NAME="${NAME:-threads_parser_new}"
SRC="$PWD"
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
command -v docker >/dev/null || die "docker not found"
CID="$(docker ps -q --filter "label=com.docker.compose.project=$NAME" --filter "label=com.docker.compose.service=parser" | head -1)"
[ -n "$CID" ] || CID="$(docker ps -q --filter "label=com.docker.compose.project.working_dir=$SRC" --filter "label=com.docker.compose.service=parser" | head -1)"
[ -n "$CID" ] || die "no running parser container found"
IFACE="$(ip route show default 2>/dev/null | awk '{for (i = 1; i < NF; i++) if ($i == "dev") {print $(i + 1); exit}}')"

counters() {  # "lo_rx lo_tx if_rx if_tx" in bytes
  awk -v ifc="${IFACE:-none}" '
    { sub(/^ +/, "", $0); split($0, a, ":"); name = a[1]; n = split(a[2], f, " ") }
    name == "lo" { lrx = f[1]; ltx = f[9] }
    name == ifc { irx = f[1]; itx = f[9] }
    END { printf "%.0f %.0f %.0f %.0f\n", lrx, ltx, irx, itx }' /proc/net/dev
}

T0="$(date -u +%Y-%m-%dT%H:%M:%SZ)"; S0=($(counters)); A0=$(date +%s)
echo "[$(date +%H:%M:%S)] measuring ${WINDOW_S} s on ${CID:0:12} (main interface: ${IFACE:-unknown})"
sleep "$WINDOW_S"
S1=($(counters)); A1=$(date +%s); DT=$((A1 - A0))
LINES="$(docker logs --since "$T0" "$CID" 2>&1 | grep -E 'http cycle:|traffic \(decoded\)')"

{
  echo "WIRE REPORT $(date '+%Y-%m-%d %H:%M:%S %Z') window ${DT}s, container ${CID:0:12}"
  echo "$LINES" | awk -v dt="$DT" -v lrx="${S1[0]}" -v ltx="${S1[1]}" -v lrx0="${S0[0]}" -v ltx0="${S0[1]}" -v irx="${S1[2]}" -v itx="${S1[3]}" -v irx0="${S0[2]}" -v itx0="${S0[3]}" '
    /http cycle:/ { if (match($0, /\([0-9.]+ sent\/s, [0-9.]+ req\/s\)/)) { split(substr($0, RSTART + 1, RLENGTH - 2), q, " "); sent += q[1]; req += q[3]; c++ } }
    /traffic \(decoded\)/ { if (match($0, /[0-9.]+ MB\/s/)) { dec += substr($0, RSTART, RLENGTH - 5); d++ } }
    END {
      loop = ((lrx - lrx0) + (ltx - ltx0)) / 2 / dt / 1e6          # MB/s of page traffic on the wire (loopback counts each byte twice)
      nic_in = (irx - irx0) / dt / 1e6; nic_out = (itx - itx0) / dt / 1e6
      sent_s = c ? sent / c : 0; req_s = c ? req / c : 0; dec_s = d ? dec / d : 0
      printf "cycles in the window: %d: %.1f sent/s, %.1f req/s; decoded pages %.1f MB/s\n", c, sent_s, req_s, dec_s
      printf "page traffic on the wire (loopback tx+rx / 2): %.2f MB/s = %.0f Mbit/s", loop, loop * 8
      if (dec_s > 0 && loop > 0) printf "  -> compression x%.1f", dec_s / loop
      printf "\n"
      if (req_s > 0) printf "per request: %.0f KB on the wire, %.0f KB decoded\n", loop * 1000 / req_s, dec_s * 1000 / req_s
      if (sent_s > 0) printf "per sent post: %.0f KB on the wire\n", loop * 1000 / sent_s
      printf "main interface of the host (everything on this machine): in %.2f MB/s, out %.2f MB/s\n", nic_in, nic_out
      printf "at this rate the parser moves about %.1f TB per month (wire, in+out of the pages) and %.1f TB if the host figures are all parser\n", loop * 86400 * 30 / 1e6, (nic_in + nic_out) * 86400 * 30 / 1e6
    }'
} 2>&1 | tee "$(dirname "$SRC")/wire_report.txt"
echo "== saved to $(dirname "$SRC")/wire_report.txt. Paste everything from the WIRE REPORT line."
