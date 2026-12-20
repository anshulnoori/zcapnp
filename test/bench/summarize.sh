#!/usr/bin/env bash
# Summarizes test/bench/run.sh results: the median of each measure over the
# repeats, with the minimum and maximum, as Markdown tables.
#
#   test/bench/summarize.sh RESULTS_FILE
set -euo pipefail
results=$1

# median KEY_PREFIX FIELD: lines "transport peer workload value" sorted by key.
awk '
function field(name,   i, kv) {
  for (i = 4; i <= NF; i++) {
    split($i, kv, "=")
    if (kv[1] == name) return kv[2]
  }
  return ""
}
function add(key, v) {
  n[key]++
  vals[key, n[key]] = v + 0
}
$1 == "syscalls" {
  sys[$2 " " $3, $4] = field("syscalls") / field("calls")
  next
}
{
  key = $1 " " $2 " " $3
  for (f = 4; f <= NF; f++) {
    split($f, kv, "=")
    if (kv[1] ~ /^(p50_ns|p99_ns|calls_per_s|mib_per_s)$/) add(key SUBSEP kv[1], kv[2])
  }
  calls = field("calls") + 1000
  add(key SUBSEP "cpu_us_per_call", (field("client_cpu_s") + field("server_cpu_s")) * 1e6 / calls)
  keys[key] = 1
}
function stat(k,   i, j, t, m, a) {
  m = n[k]
  if (m == 0) return "-"
  for (i = 1; i <= m; i++) a[i] = vals[k, i]
  for (i = 1; i <= m; i++)
    for (j = i + 1; j <= m; j++)
      if (a[j] < a[i]) { t = a[i]; a[i] = a[j]; a[j] = t }
  if (m % 2) med = a[(m + 1) / 2]; else med = (a[m / 2] + a[m / 2 + 1]) / 2
  return sprintf("%s (%s to %s)", fmt(med), fmt(a[1]), fmt(a[m]))
}
function fmt(x) {
  if (x >= 100) return sprintf("%d", x + 0.5)
  return sprintf("%.2g", x)
}
END {
  print "| transport | peer | workload | p50 ns | p99 ns | calls/s | MiB/s | CPU us/call |"
  print "| --- | --- | --- | --- | --- | --- | --- | --- |"
  for (key in keys) order[++count] = key
  for (i = 1; i <= count; i++)
    for (j = i + 1; j <= count; j++)
      if (order[j] < order[i]) { t = order[i]; order[i] = order[j]; order[j] = t }
  for (i = 1; i <= count; i++) {
    key = order[i]
    split(key, p, " ")
    printf "| %s | %s | %s | %s | %s | %s | %s | %s |\n", p[1], p[2], p[3],
      stat(key SUBSEP "p50_ns"), stat(key SUBSEP "p99_ns"), stat(key SUBSEP "calls_per_s"),
      stat(key SUBSEP "mib_per_s"), stat(key SUBSEP "cpu_us_per_call")
  }
  print ""
  print "| peer | client syscalls/call | server syscalls/call |"
  print "| --- | --- | --- |"
  for (k in sys) { split(k, q, SUBSEP); peers[q[1]] = 1 }
  for (pk in peers) printf "| %s | %.2f | %.2f |\n", pk, sys[pk, "client"], sys[pk, "server"]
}
' "$results"
