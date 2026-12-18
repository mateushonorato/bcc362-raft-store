#!/usr/bin/env bash
# scripts/azure/cluster.sh — Gerencia o cluster Docker Swarm Multi-AZ do TP3 na Microsoft Azure
# Utiliza a sessão ativa do Azure CLI (recomendado: assinatura "Azure for Students").
# Nunca grava credenciais, IDs de assinatura ou IPs públicos em código.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"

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
  local sub_info name sub_id
  sub_info="$(az account show "${SUB_ARGS[@]}" --query "[name,id]" -o tsv)"
  IFS=$'\t' read -r name sub_id <<< "$sub_info"
  if [[ "$name" != *"Students"* && "${TP3_ALLOW_NON_STUDENT:-0}" != "1" ]]; then
    echo "ERRO: Assinatura ativa '$name' ($sub_id) não é Azure for Students." >&2
    echo "Execute 'az account set --subscription \"Azure for Students\"' ou exporte TP3_AZURE_SUBSCRIPTION." >&2
    exit 1
  fi
}

get_vm_ip() {
  local vm="$1"
  az network public-ip show "${SUB_ARGS[@]}" -g "$RG" -n "pip-$vm" --query ipAddress -o tsv
}

cmd_status() {
  echo "=== VMs na Azure ($RG / $LOCATION) ==="
  az vm list "${SUB_ARGS[@]}" -g "$RG" -d \
    --query "[].{VM:name, Zona:zones[0], SKU:hardwareProfile.vmSize, Estado:powerState, IPPrivado:privateIps, IPPublico:publicIps}" \
    -o table
  local ip1
  ip1="$(get_vm_ip vm1 2>/dev/null || true)"
  if [[ -n "$ip1" ]]; then
    echo ""
    echo "URL Dashboard : http://${ip1}:8080"
    echo "Stats Observer: ssh -i $SSH_KEY ${ADMIN_USER}@${ip1} 'curl -s --max-time 3 http://127.0.0.1:9000/stats'"
  fi
}

cmd_start() {
  check_sub_safety
  echo "Iniciando vm1, vm2 e vm3 em paralelo ($RG)..."
  for vm in "${VMS[@]}"; do
    az vm start "${SUB_ARGS[@]}" -g "$RG" -n "$vm" --no-wait
  done
  for vm in "${VMS[@]}"; do
    az vm wait "${SUB_ARGS[@]}" -g "$RG" -n "$vm" --custom "instanceView.statuses[?code=='PowerState/running']"
  done
  echo "Todas as 3 VMs estão em execução."
  cmd_status
}

cmd_stop() {
  echo "Desalocando vm1, vm2 e vm3 em paralelo (interrompe cobrança de vCPU)..."
  for vm in "${VMS[@]}"; do
    az vm deallocate "${SUB_ARGS[@]}" -g "$RG" -n "$vm" --no-wait
  done
  for vm in "${VMS[@]}"; do
    az vm wait "${SUB_ARGS[@]}" -g "$RG" -n "$vm" --custom "instanceView.statuses[?code=='PowerState/deallocated']"
  done
  echo "Todas as 3 VMs foram desalocadas."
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

  echo "Sincronizando código-fonte para vm1 (${ips[0]}), vm2 (${ips[1]}) e vm3 (${ips[2]})..."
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

  echo "Construindo cluster-sync:latest em paralelo nas 3 AZs (vm1, vm2, vm3)..."
  local pids=()
  for i in "${!VMS[@]}"; do
    local ip="${ips[$i]}"
    (
      ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ip}" "cd ~/sd2 && docker build -t cluster-sync:latest ."
    ) &
    pids+=($!)
  done
  for pid in "${pids[@]}"; do
    wait "$pid"
  done

  echo "Construindo tp3-dashboard:latest na vm1 (${ips[0]})..."
  ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ips[0]}" \
    "cd ~/sd2 && docker build -f src/dashboard/Dockerfile -t tp3-dashboard:latest ."

  echo "Publicando stack Docker Swarm '$STACK_NAME' + Dashboard na vm1..."
  ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ips[0]}" \
    "cd ~/sd2 && docker stack deploy -c docker-stack.yml '$STACK_NAME' && docker stack deploy -c docker-stack.dashboard.yml '$STACK_NAME'"

  # Força reciclagem dos serviços permanentes para que assumam as imagens locais recém-compiladas
  echo "Atualizando serviços ativos na stack '$STACK_NAME' para usar as novas imagens..."
  ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ips[0]}" \
    "for svc in observer store1 store2 store3 node1 node2 node3 node4 node5 dashboard; do docker service update --force -d \"${STACK_NAME}_\${svc}\" >/dev/null 2>&1 || true; done"

  echo "Deploy concluído! Dashboard disponível em instantes em: http://${ips[0]}:8080"
}

cmd_verify() {
  local ip1
  ip1="$(get_vm_ip vm1)"
  ssh "${ssh_opts[@]}" "${ADMIN_USER}@${ip1}" \
    "cd ~/sd2 && python3 src/cluster/verifier.py --observer http://127.0.0.1:9000 --stores http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003"
}

cmd_destroy() {
  check_sub_safety
  read -r -p "Remover permanentemente o Resource Group '$RG' e TODAS as VMs/discos/IPs? [y/N] " ans
  if [[ "$ans" =~ ^[Yy]$ ]]; then
    az group delete "${SUB_ARGS[@]}" --name "$RG" --yes --no-wait
    echo "Remoção iniciada para o Resource Group '$RG'."
  else
    echo "Operação cancelada."
  fi
}

usage() {
  cat <<EOF
Uso: $0 <comando> [args]

Comandos:
  status            Exibe estados das VMs, zonas, IPs e URL do Dashboard
  start             Liga vm1, vm2 e vm3 em paralelo
  stop              Desaloca vm1, vm2 e vm3 (zera cobrança de vCPU)
  ssh [vm1|vm2|vm3] Abre sessão SSH (comando opcional após o nome da VM)
  deploy            Sincroniza código, compila imagens nas 3 AZs e atualiza a stack Swarm
  verify            Executa src/cluster/verifier.py contra o cluster Swarm em execução
  destroy           Remove todo o Resource Group ($RG) na Azure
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
