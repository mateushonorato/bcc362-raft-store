#!/usr/bin/env bash
# cluster.sh — Manage the TP3 Multi-AZ Docker Swarm cluster on Microsoft Azure
# Uses your active Azure CLI session (verified "Azure for Students" recommended).
# Never hardcodes credentials, subscription IDs, or public IPs.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

RG="${TP3_AZURE_RG:-rg-sd2-tp3}"
LOCATION="${TP3_AZURE_LOCATION:-chilecentral}"
ADMIN_USER="${TP3_AZURE_USER:-azureuser}"
SSH_KEY="${TP3_AZURE_SSH_KEY:-$HOME/.ssh/id_rsa_azure_tp3}"
STACK_NAME="${TP3_SWARM_STACK:-tp3}"
VMS=(vm1 vm2 vm3)

SUB_ARGS=()
if [[ -n "${TP3_AZURE_SUBSCRIPTION:-}" ]]; then
  SUB_ARGS=(--subscription "$TP3_AZURE_SUBSCRIPTION")
fi

ssh_opts=(
  -i "$SSH_KEY"
  -o StrictHostKeyChecking=accept-new
  -o ConnectTimeout=10
)

check_sub_safety() {
  local sub_info quota_id name sub_id
  sub_info="$(az account show "${SUB_ARGS[@]}" --query "[name,id]" -o tsv)"
  name="$(echo "$sub_info" | head -n1)"
  sub_id="$(echo "$sub_info" | tail -n1)"
  if [[ "$name" != *"Students"* && "${TP3_ALLOW_NON_STUDENT:-0}" != "1" ]]; then
    echo "ERROR: Active subscription is '$name' ($sub_id), not Azure for Students." >&2
    echo "Run 'az account set --subscription \"Azure for Students\"' or export TP3_AZURE_SUBSCRIPTION." >&2
    exit 1
  fi
}

get_vm_ip() {
  local vm="$1"
  az network public-ip show "${SUB_ARGS[@]}" -g "$RG" -n "pip-$vm" --query ipAddress -o tsv
}

cmd_status() {
  echo "=== Azure VMs ($RG / $LOCATION) ==="
  az vm list "${SUB_ARGS[@]}" -g "$RG" -d \
    --query "[].{VM:name, Zone:zones[0], Size:hardwareProfile.vmSize, PowerState:powerState, PrivateIP:privateIps, PublicIP:publicIps}" \
    -o table
  local ip1
  ip1="$(get_vm_ip vm1 2>/dev/null || true)"
  if [[ -n "$ip1" ]]; then
    echo ""
    echo "Dashboard URL : http://${ip1}:8080"
    echo "Observer Stats: ssh -i $SSH_KEY ${ADMIN_USER}@${ip1} 'curl -s http://localhost:9000/stats'"
  fi
}

cmd_start() {
  check_sub_safety
  echo "Starting vm1, vm2, vm3 in parallel ($RG)..."
  for vm in "${VMS[@]}"; do
    az vm start "${SUB_ARGS[@]}" -g "$RG" -n "$vm" --no-wait
  done
  for vm in "${VMS[@]}"; do
    az vm wait "${SUB_ARGS[@]}" -g "$RG" -n "$vm" --custom "instanceView.statuses[?code=='PowerState/running']"
  done
  echo "All 3 VMs are running."
  cmd_status
}

cmd_stop() {
  echo "Deallocating vm1, vm2, vm3 in parallel (stops compute billing)..."
  for vm in "${VMS[@]}"; do
    az vm deallocate "${SUB_ARGS[@]}" -g "$RG" -n "$vm" --no-wait
  done
  for vm in "${VMS[@]}"; do
    az vm wait "${SUB_ARGS[@]}" -g "$RG" -n "$vm" --custom "instanceView.statuses[?code=='PowerState/deallocated']"
  done
  echo "All 3 VMs deallocated."
  cmd_status
}

cmd_ssh() {
  local target="${1:-vm1}"
  shift || true
  local ip
  ip="$(get_vm_ip "$target")"
  exec ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ip}" "$@"
}

cmd_deploy() {
  check_sub_safety
  local ips=()
  for vm in "${VMS[@]}"; do
    ips+=("$(get_vm_ip "$vm")")
  done

  echo "Syncing repository source to vm1 (${ips[0]}), vm2 (${ips[1]}), vm3 (${ips[2]})..."
  local tar_tmp
  tar_tmp="$(mktemp /tmp/tp3-src-XXXXXX.tar.gz)"
  trap 'rm -f "${tar_tmp:-}"' RETURN
  tar -czf "$tar_tmp" -C "$REPO_DIR" \
    --exclude='.git' \
    --exclude='kevin' \
    --exclude='results' \
    --exclude='__pycache__' \
    --exclude='*.pyc' \
    .

  for ip in "${ips[@]}"; do
    ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ip}" "mkdir -p ~/sd2"
    scp -q "${ssh_opts[@]}" "$tar_tmp" "${ADMIN_USER}@${ip}:~/tp3-src.tar.gz"
    ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ip}" \
      "tar -xzf ~/tp3-src.tar.gz -C ~/sd2 && rm -f ~/tp3-src.tar.gz"
  done

  echo "Building cluster-sync:latest in parallel across vm1, vm2, vm3..."
  local pids=()
  for i in "${!VMS[@]}"; do
    local vm="${VMS[$i]}"
    local ip="${ips[$i]}"
    (
      ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ip}" "cd ~/sd2 && docker build -t cluster-sync:latest ."
    ) &
    pids+=($!)
  done
  for pid in "${pids[@]}"; do
    wait "$pid"
  done

  echo "Building tp3-dashboard:latest on vm1 (${ips[0]})..."
  ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ips[0]}" \
    "cd ~/sd2 && docker build -f dashboard/Dockerfile -t tp3-dashboard:latest ."

  echo "Deploying Docker Swarm stack '$STACK_NAME' + Dashboard on vm1..."
  ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ips[0]}" \
    "cd ~/sd2 && docker stack deploy -c docker-stack.yml '$STACK_NAME' && docker stack deploy -c docker-stack.dashboard.yml '$STACK_NAME'"

  echo "Deployed! Dashboard available shortly at: http://${ips[0]}:8080"
}

cmd_verify() {
  local ip1
  ip1="$(get_vm_ip vm1)"
  ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ip1}" \
    "cd ~/sd2 && python3 verifier.py --observer http://localhost:9000 --stores http://localhost:7001,http://localhost:7002,http://localhost:7003"
}

cmd_destroy() {
  check_sub_safety
  read -r -p "Permanently delete Azure Resource Group '$RG' and ALL VMs/disks/IPs? [y/N] " ans
  if [[ "$ans" =~ ^[Yy]$ ]]; then
    az group delete "${SUB_ARGS[@]}" --name "$RG" --yes --no-wait
    echo "Deletion initiated for Resource Group '$RG'."
  else
    echo "Aborted."
  fi
}

usage() {
  cat <<EOF
Usage: $0 <command> [args]

Commands:
  status           Show VM power states, AZs, IPs, and Dashboard URL
  start            Start vm1, vm2, vm3 in parallel
  stop             Deallocate vm1, vm2, vm3 (stops VM compute charges)
  ssh [vm1|vm2|vm3] Open SSH session (optional command after VM name)
  deploy           Sync code, build Docker images across all 3 AZs, and deploy stack
  verify           Run official TP3 verifier.py against the live Swarm cluster
  destroy          Delete the entire Resource Group ($RG)
EOF
}

case "${1:-}" in
  status)  cmd_status ;;
  start)   cmd_start ;;
  stop)    cmd_stop ;;
  ssh)     shift; cmd_ssh "$@" ;;
  deploy)  cmd_deploy ;;
  verify)  cmd_verify ;;
  destroy) cmd_destroy ;;
  *)       usage; exit 1 ;;
esac
