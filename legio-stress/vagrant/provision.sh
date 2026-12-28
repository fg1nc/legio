#!/bin/bash
# Prepares a machine of the load bench: Docker, the image under test, a data disk of its own.
set -euo pipefail
source=/tmp/legio-stress
[[ -s $source/image.tar ]] || {
  echo "Missing server image: run ./gradlew :legio-server:jibBuildTar, or set LEGIO_STRESS_IMAGE" >&2
  exit 1
}

export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -qy --no-install-recommends docker.io iptables
systemctl enable --now docker

install -d -m 755 /etc/legio-stress
printf 'SERVERS=%s\nNETWORK=%s\n' "${LEGIO_STRESS_SERVERS:-4}" "${LEGIO_STRESS_NETWORK:-192.168.56}" \
  > /etc/legio-stress/machine.env

# A disk of 8 GiB in a file: the disk-full fault fills it without touching the system.
if [[ ! -f /var/lib/legio-stress.img ]]; then
  fallocate -l 8G /var/lib/legio-stress.img
  mkfs.ext4 -q -m 0 /var/lib/legio-stress.img
fi
install -d /srv/legio
grep -q ' /srv/legio ' /etc/fstab || echo '/var/lib/legio-stress.img /srv/legio ext4 loop 0 2' >> /etc/fstab
mountpoint -q /srv/legio || mount /srv/legio

docker load --quiet --input $source/image.tar
docker image inspect legio-server:latest > /dev/null
install -m 755 $source/legio-node $source/legio-stress-ctl /usr/local/sbin/
install -m 644 "$source/legio@.service" /etc/systemd/system/
systemctl daemon-reload
rm -rf $source
