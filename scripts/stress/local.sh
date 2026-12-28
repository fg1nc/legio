#!/usr/bin/env bash
# The load bench on this computer (macOS or Linux), from the image to the report:
#   scripts/stress/local.sh [options of `legio-stress run`]      e.g. --duration 10m --faults none
# Needs Java 25, Vagrant, and VirtualBox 7.1+ or Parallels Desktop with the vagrant-parallels plugin.
# The machines are destroyed at the end; LEGIO_STRESS_KEEP=1 keeps them.
set -euo pipefail
cd "$(dirname "$0")/../.."

fail() { echo "$*" >&2; exit 1; }
command -v vagrant > /dev/null || fail "Vagrant is missing (macOS: brew install --cask vagrant)"
if [[ -z "${VAGRANT_DEFAULT_PROVIDER:-}" ]]; then
  if command -v VBoxManage > /dev/null; then VAGRANT_DEFAULT_PROVIDER=virtualbox
  elif command -v prlctl > /dev/null; then VAGRANT_DEFAULT_PROVIDER=parallels
  else fail "No VirtualBox or Parallels Desktop (macOS: brew install --cask virtualbox)"; fi
fi
if [[ "$VAGRANT_DEFAULT_PROVIDER" == parallels ]]; then
  vagrant plugin list | grep -q vagrant-parallels || fail "Run: vagrant plugin install vagrant-parallels"
fi

# The machines have the processor of this computer (Apple silicon: arm64).
case "$(uname -m)" in
  arm64 | aarch64) platform=linux/arm64 ;;
  x86_64) platform=linux/amd64 ;;
  *) fail "Unsupported processor $(uname -m)" ;;
esac

# Sized on the total memory: what macOS calls free is only what it has not used as a cache.
if [[ "$(uname -s)" == Darwin ]]; then total=$(($(sysctl -n hw.memsize) / 1048576))
else total=$(($(awk '/^MemTotal:/ {print $2}' /proc/meminfo) / 1024)); fi
if ((total >= 48000)); then memory=6144 servers=4 cpus=4
elif ((total >= 24000)); then memory=4096 servers=3 cpus=2
elif ((total >= 16000)); then memory=3072 servers=2 cpus=2
else fail "At least 16 GiB of memory: three machines of 3 GiB"; fi
export VAGRANT_DEFAULT_PROVIDER VAGRANT_CWD="$PWD/legio-stress/vagrant"
export LEGIO_STRESS_VMS=3
export LEGIO_STRESS_MEMORY_MB="${LEGIO_STRESS_MEMORY_MB:-$memory}"
export LEGIO_STRESS_SERVERS="${LEGIO_STRESS_SERVERS:-$servers}"
export LEGIO_STRESS_CPUS="${LEGIO_STRESS_CPUS:-$cpus}"
version=$(sed -n 's/^version=//p' gradle.properties | tr -d '\r')
out="build/stress/$(date +%Y%m%d-%H%M%S)"
echo "Legio $version on 3 $VAGRANT_DEFAULT_PROVIDER machines ($platform): $LEGIO_STRESS_CPUS vCPU," \
  "$LEGIO_STRESS_MEMORY_MB MiB, $LEGIO_STRESS_SERVERS servers each"

./gradlew :legio-server:jibBuildTar "-Djib.from.platforms=$platform" :legio-stress:installDist
finish() {
  code=$?
  if [[ -n "${LEGIO_STRESS_KEEP:-}" ]]; then
    echo "Machines kept. To remove them: VAGRANT_CWD=$VAGRANT_CWD vagrant destroy -f"
  else vagrant destroy --force || true; fi
  exit "$code"
}
trap finish EXIT
vagrant destroy --force
vagrant up
# Later options win: those of the command line replace these.
legio-stress/build/install/legio-stress/bin/legio-stress run --version "$version" \
  --servers "$LEGIO_STRESS_SERVERS" --out "$out" "$@"
