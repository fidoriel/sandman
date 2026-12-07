#!/usr/bin/env bash
# Limit the kind node (a container sharing the host kernel) to a VM-like size
# and make Kubernetes report that size.
#
#   limit-node.sh [vm_gib=4] [pod_mib=2800]
#
# vm_gib   hard memory limit of the whole node container (docker)
# pod_mib  what the pods may use: the kubelet's allocatable memory
#
# The kubelet reads /proc/meminfo, which still shows the host's RAM inside the
# container, so by itself it reports host memory as capacity and allocatable.
# systemReserved takes the difference away, so allocatable is pod_mib. The
# kubelet also caps the kubepods cgroup to it. Both are what the wake-up gate
# checks. Control plane, kubelet and containerd use the rest of vm_gib.
set -euo pipefail
CLUSTER="${CLUSTER:-sandman}"
NODE="$CLUSTER-control-plane"
VM_GIB="${1:-4}"
POD_MIB="${2:-2800}"

docker update --memory "${VM_GIB}g" --memory-swap "${VM_GIB}g" "$NODE" >/dev/null

capacity_mib=$(docker exec "$NODE" awk '/MemTotal/{printf "%d", $2/1024}' /proc/meminfo)
reserve_mib=$((capacity_mib - POD_MIB))
(( reserve_mib > 0 )) || { echo "pod_mib $POD_MIB is not below the host's $capacity_mib MiB" >&2; exit 1; }

changed=$(docker exec "$NODE" sh -c '
cfg=/var/lib/kubelet/config.yaml
want="  memory: \"'"$reserve_mib"'Mi\""
if grep -qxF "$want" "$cfg" && grep -q "^systemReserved:" "$cfg"; then echo no; exit 0; fi
# drop an old systemReserved block (the key and its indented lines), then add ours
awk "/^systemReserved:/{skip=1; next} skip && /^[ ]/{next} {skip=0; print}" "$cfg" > "$cfg.new"
printf "systemReserved:\n%s\n" "$want" >> "$cfg.new"
mv "$cfg.new" "$cfg"
systemctl restart kubelet
echo yes')

if [[ "$changed" == yes ]]; then
  echo "kubelet reconfigured, waiting for allocatable to follow"
  for _ in $(seq 60); do
    got=$(kubectl --context "kind-$CLUSTER" get node "$NODE" -o jsonpath='{.status.allocatable.memory}' 2>/dev/null || true)
    [[ "$got" == "$((POD_MIB * 1024))Ki" || "$got" == "${POD_MIB}Mi" ]] && break
    sleep 2
  done
fi
echo "node $NODE: vm ${VM_GIB}GiB, allocatable $(kubectl --context "kind-$CLUSTER" get node "$NODE" -o jsonpath='{.status.allocatable.memory}')"
