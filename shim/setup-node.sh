#!/usr/bin/env bash
# Prepare the kind node for the disk/ramdisk backends (CRIU checkpoints).
# Idempotent. Uses the host's CRIU, which has to be new enough for the host
# kernel (the node's distro CRIU 4.1.1 fails on kernel 7.x); its libraries and
# loader are copied along, so the node's older glibc does not matter.
#
# CRIU config, like zeropod (cmd/installer): skip-in-flight and
# network-lock skip. Unlike zeropod, tcp-established instead of tcp-close: the
# agent sleeps while a request is in flight, so its connection to the proxy
# has to survive. The shim holds the pod's incoming packets itself (net.go)
# instead of CRIU's iptables lock.
set -euo pipefail
CLUSTER="${CLUSTER:-sandman}"
NODE="$CLUSTER-control-plane"
CRIU="$(command -v criu || true)"
[[ -n "$CRIU" ]] || { echo "criu not found on the host" >&2; exit 1; }
LOADER="$(readlink -f /lib64/ld-linux-x86-64.so.2)"

docker exec "$NODE" mkdir -p /opt/hostcriu/lib /etc/criu
docker cp "$CRIU" "$NODE:/opt/hostcriu/criu"
docker cp "$LOADER" "$NODE:/opt/hostcriu/lib/ld-linux-x86-64.so.2"
for lib in $(ldd "$CRIU" | awk '/=> \//{print $3}'); do
  docker cp -L "$lib" "$NODE:/opt/hostcriu/lib/$(basename "$lib")"
done

docker exec "$NODE" sh -c '
[ -e /usr/sbin/criu.deb ] || cp /usr/sbin/criu /usr/sbin/criu.deb
printf "#!/bin/sh\nexec /opt/hostcriu/lib/ld-linux-x86-64.so.2 --library-path /opt/hostcriu/lib /opt/hostcriu/criu \"\$@\"\n" > /usr/sbin/criu
chmod +x /usr/sbin/criu
printf "tcp-established\nskip-in-flight\nnetwork-lock skip\n" > /etc/criu/runc.conf'
echo "node $NODE: $(docker exec "$NODE" criu --version | head -1), config /etc/criu/runc.conf"
