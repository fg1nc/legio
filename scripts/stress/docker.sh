#!/usr/bin/env bash
# The load bench in containers, lighter than virtual machines (macOS, Linux, Git Bash):
#   scripts/stress/docker.sh [options of `legio-stress run`]     e.g. --faults partition --duration 5m
# Needs Java 25 and Docker with about 5 GiB of memory. The containers are removed at the end.
set -euo pipefail
cd "$(dirname "$0")/../.."
docker info > /dev/null 2>&1 || { echo "Docker is not running" >&2; exit 1; }
case "$(docker info --format '{{.Architecture}}')" in
  aarch64 | arm64) platform=linux/arm64 ;;
  *) platform=linux/amd64 ;;
esac
version=$(sed -n 's/^version=//p' gradle.properties | tr -d '\r')
./gradlew :legio-server:jibDockerBuild "-Djib.from.platforms=$platform" :legio-stress:installDist
docker build --quiet --platform "$platform" --tag legio-stress-server legio-stress/docker
# Later options win: those of the command line replace these.
legio-stress/build/install/legio-stress/bin/legio-stress run --provider docker --version "$version" \
  --servers 2 --duration 10m --steps 4,8,16,32 --step-length 30s --fault-length 30s \
  --faults partition,vm-crash,rolling-restart \
  --out "build/stress/docker-$(date +%Y%m%d-%H%M%S)" "$@"
