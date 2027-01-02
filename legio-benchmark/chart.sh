#!/usr/bin/env bash
# Compares the garbage collectors in the smallest pod of the Helm chart: 1 GiB per member, the heap at 70 %,
# and the 0.25 processor the chart requests, here as a cap (the chart sets none). One Linux container holds
# the three members, each in a control group with those limits, and the load process, without limits.
# Needs Docker and a JDK.
# Usage: legio-benchmark/chart.sh [-Dcollector.rate=200 …], the system properties of Collectors.
# LEGIO_BENCH_CPUS changes the processors of a member, LEGIO_BENCH_RESULTS the folder of the results.
set -euo pipefail
cd "$(dirname "$0")/.."
cpus=${LEGIO_BENCH_CPUS:-0.25}
results=${LEGIO_BENCH_RESULTS:-$PWD/legio-benchmark/results}
quota=$(awk -v c="$cpus" 'BEGIN { printf "%d", c * 100000 }')
./gradlew -q :legio-benchmark:collectorsFiles
mkdir -p "$results"
revision=$(git describe --always --dirty)
# Privileged: the container creates the control groups of the members.
exec docker run --rm -i --init --privileged --cgroupns=private -e QUOTA="$quota" \
  -v "$PWD/legio-benchmark/build/collectors:/bench:ro" -v "$results:/results" \
  eclipse-temurin:25-jdk bash -euc '
    cd /sys/fs/cgroup
    mkdir load
    for pid in $(cat cgroup.procs); do echo "$pid" > load/cgroup.procs || true; done
    echo "+cpu +memory" > cgroup.subtree_control
    for i in 0 1 2; do
      mkdir "member-$i"
      echo "$QUOTA 100000" > "member-$i/cpu.max"
      echo 1073741824 > "member-$i/memory.max"
    done
    printf "%s\n" "#!/bin/sh" "echo \$\$ > /sys/fs/cgroup/member-\$1/cgroup.procs" "shift" "exec \"\$@\"" > /launch
    chmod +x /launch
    exec java -Xmx2g -XX:+UseZGC -cp "/bench/classes:/bench/lib/*" \
      -Dbenchmark.results=/results -Dbenchmark.wait=0 -Dcollector.launcher=/launch \
      -Dcollector.jvm=-XX:MaxRAMPercentage=70 -Dcollector.entries=1000000 -Dcollector.accounts=20000 \
      -Dcollector.rate=200 -Dcollector.computations=1 "$@" io.fginc.legio.benchmark.Collectors
  ' bash "-Dbenchmark.revision=$revision, $cpus processor per member" "$@"
