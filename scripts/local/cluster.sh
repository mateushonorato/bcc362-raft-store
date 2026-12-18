#!/usr/bin/env bash
# scripts/local/cluster.sh — Gerencia o cluster local (Docker Compose) do TP3 com 3 ou 5 réplicas Raft + Dashboard
# Espelha a ergonomia de scripts/azure/cluster.sh para desenvolvimento e demonstrações locais.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$REPO_DIR"

DASHBOARD_PORT="${DASHBOARD_PORT:-8080}"
DASHBOARD_FILE="docker-compose.dashboard.yml"
BASE_SERVICES=(observer node1 node2 node3 node4 node5)
STORES_3=(store1 store2 store3)
STORES_5=(store1 store2 store3 store4 store5)

validate_replicas() {
  local count="$1"
  if [[ "$count" != "3" && "$count" != "5" ]]; then
    echo "ERRO: Quantidade de réplicas Raft inválida: '$count'. Use 3 ou 5." >&2
    exit 1
  fi
}

compose_files_for() {
  local count="$1"
  if [[ "$count" == "5" ]]; then
    echo "-f docker-compose.yml -f docker-compose.five-stores.yml"
  else
    echo "-f docker-compose.yml"
  fi
}

store_services_for() {
  local count="$1"
  if [[ "$count" == "5" ]]; then
    echo "${STORES_5[*]}"
  else
    echo "${STORES_3[*]}"
  fi
}

detect_running_replicas() {
  local s4 s5
  s4="$(docker compose -f docker-compose.yml -f docker-compose.five-stores.yml ps -a --services 2>/dev/null | grep -E '^store4$' || true)"
  s5="$(docker compose -f docker-compose.yml -f docker-compose.five-stores.yml ps -a --services 2>/dev/null | grep -E '^store5$' || true)"
  if [[ -n "$s4" || -n "$s5" ]]; then
    echo "5"
  else
    echo "3"
  fi
}

wait_for_raft_leader() {
  local count="$1"
  local max_wait="${2:-25}"
  echo "Aguardando eleição de líder Raft (${count} réplicas)..."
  for ((i = 1; i <= max_wait; i++)); do
    local alive=0 leader=""
    for ((s = 1; s <= count; s++)); do
      local port=$((7000 + s))
      local out
      out="$(curl -s --max-time 1 "http://127.0.0.1:${port}/store/status" 2>/dev/null || true)"
      if [[ -n "$out" ]]; then
        alive=$((alive + 1))
        if echo "$out" | grep -q '"role": *"LEADER"'; then
          leader="store${s}"
        fi
      fi
    done
    if [[ -n "$leader" && "$alive" -eq "$count" ]]; then
      echo "Cluster Raft pronto: ${alive}/${count} réplicas ativas (líder: ${leader})."
      return 0
    fi
    sleep 0.5
  done
  echo "AVISO: Tempo limite aguardando ${count}/${count} réplicas com líder; verifique './scripts/local/cluster.sh status'." >&2
  return 0
}

start_dashboard() {
  local do_build="${1:-0}"
  if [[ "$do_build" == "1" ]]; then
    echo "Construindo imagem do Dashboard..."
    docker compose -f "$DASHBOARD_FILE" build
  fi
  echo "Subindo Dashboard Web em http://localhost:${DASHBOARD_PORT}..."
  docker compose -f "$DASHBOARD_FILE" up -d
}

cmd_start() {
  local count="3"
  local do_build="0"
  local with_dashboard="1"

  while [[ $# -gt 0 ]]; do
    case "$1" in
      3|5)
        count="$1"
        ;;
      --build)
        do_build="1"
        ;;
      --no-dashboard)
        with_dashboard="0"
        ;;
      *)
        echo "ERRO: Argumento desconhecido para start: '$1'." >&2
        usage
        exit 1
        ;;
    esac
    shift
  done

  validate_replicas "$count"

  local current
  current="$(detect_running_replicas)"
  local has_existing
  has_existing="$(docker compose -f docker-compose.yml -f docker-compose.five-stores.yml ps -a -q 2>/dev/null || true)"
  if [[ -n "$has_existing" && "$current" != "$count" ]]; then
    echo "Alteração de topologia detectada (${current} -> ${count} réplicas). Limpando estado anterior..."
    docker compose -f docker-compose.yml -f docker-compose.five-stores.yml down -v --remove-orphans
  fi

  local files_arr=()
  if [[ "$count" == "5" ]]; then
    files_arr=(-f docker-compose.yml -f docker-compose.five-stores.yml)
  else
    files_arr=(-f docker-compose.yml)
  fi

  local services=("${BASE_SERVICES[@]}")
  if [[ "$count" == "5" ]]; then
    services+=("${STORES_5[@]}")
  else
    services+=("${STORES_3[@]}")
  fi

  if [[ "$do_build" == "1" ]]; then
    echo "Construindo imagem local do cluster (${count} réplicas)..."
    docker compose "${files_arr[@]}" build "${services[@]}"
  fi

  echo "Subindo cluster local com ${count} réplicas Raft + 5 nós Sync + Observer..."
  docker compose "${files_arr[@]}" up -d --remove-orphans "${services[@]}"

  if [[ "$with_dashboard" == "1" ]]; then
    start_dashboard "$do_build"
  fi

  wait_for_raft_leader "$count"
  cmd_status
}

cmd_scale() {
  if [[ $# -lt 1 ]]; then
    echo "ERRO: Informe a quantidade desejada de réplicas: 3 ou 5." >&2
    echo "Exemplo: $0 scale 5" >&2
    exit 1
  fi
  local target="$1"
  shift
  validate_replicas "$target"

  local do_build="0"
  local with_dashboard="1"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --build) do_build="1" ;;
      --no-dashboard) with_dashboard="0" ;;
      *)
        echo "ERRO: Argumento desconhecido para scale: '$1'." >&2
        usage
        exit 1
        ;;
    esac
    shift
  done

  echo "Escalando cluster local para ${target} réplicas Raft (reinicialização limpa do quorum/WAL)..."
  docker compose -f "$DASHBOARD_FILE" down --remove-orphans >/dev/null 2>&1 || true
  docker compose -f docker-compose.yml -f docker-compose.five-stores.yml down -v --remove-orphans

  local extra_args=()
  [[ "$do_build" == "1" ]] && extra_args+=(--build)
  [[ "$with_dashboard" == "0" ]] && extra_args+=(--no-dashboard)
  cmd_start "$target" "${extra_args[@]}"
}

cmd_stop() {
  local clean_vols="0"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --clean|-v) clean_vols="1" ;;
      *)
        echo "ERRO: Argumento desconhecido para stop: '$1'." >&2
        usage
        exit 1
        ;;
    esac
    shift
  done

  echo "Parando Dashboard Web..."
  docker compose -f "$DASHBOARD_FILE" down --remove-orphans || true

  if [[ "$clean_vols" == "1" ]]; then
    echo "Parando cluster local e removendo volumes WAL..."
    docker compose -f docker-compose.yml -f docker-compose.five-stores.yml down -v --remove-orphans
  else
    echo "Parando containers do cluster local (volumes WAL preservados; use 'stop --clean' ou 'destroy' para zerar)..."
    docker compose -f docker-compose.yml -f docker-compose.five-stores.yml down --remove-orphans
  fi
  echo "Cluster local parado."
}

cmd_destroy() {
  echo "Removendo containers, volumes WAL e órfãos do cluster local e do Dashboard..."
  docker compose -f "$DASHBOARD_FILE" down -v --remove-orphans || true
  docker compose -f docker-compose.yml -f docker-compose.five-stores.yml down -v --remove-orphans
  echo "Ambiente local limpo por completo."
}

cmd_status() {
  local count
  count="$(detect_running_replicas)"
  echo "=== Cluster Local TP3 (Docker Compose · ${count} réplicas Raft) ==="
  docker compose -f docker-compose.yml -f docker-compose.five-stores.yml ps -a
  echo ""
  echo "=== Dashboard ==="
  docker compose -f "$DASHBOARD_FILE" ps -a
  echo ""
  echo "=== Saúde Raft (HTTP) ==="
  python3 - "$count" <<'PY'
import json, sys, urllib.request

count = int(sys.argv[1])
for i in range(1, count + 1):
    url = f"http://127.0.0.1:{7000 + i}/store/status"
    try:
        with urllib.request.urlopen(url, timeout=1.0) as resp:
            st = json.loads(resp.read().decode("utf-8"))
        print(
            f"  store{i}: ALIVE  role={st.get('role'):<9} term={st.get('term')} "
            f"log={st.get('log_length')} commit={st.get('commit_index')} R={st.get('counter')}"
        )
    except Exception:
        print(f"  store{i}: DOWN")
PY
  echo ""
  echo "URL Dashboard : http://localhost:${DASHBOARD_PORT}"
  echo "Stats Observer: curl -s --max-time 3 http://127.0.0.1:9000/stats"
}

cmd_verify() {
  local count="${1:-$(detect_running_replicas)}"
  validate_replicas "$count"
  local stores_csv=""
  for ((s = 1; s <= count; s++)); do
    local url="http://127.0.0.1:$((7000 + s))"
    stores_csv="${stores_csv:+${stores_csv},}${url}"
  done
  echo "Executando verificador oficial contra ${count} réplicas (${stores_csv})..."
  python3 src/cluster/verifier.py --observer http://127.0.0.1:9000 --stores "$stores_csv"
}

cmd_logs() {
  local svc="${1:-}"
  if [[ "$svc" == "dashboard" ]]; then
    exec docker compose -f "$DASHBOARD_FILE" logs -f --tail=100 dashboard
  fi
  local count
  count="$(detect_running_replicas)"
  if [[ "$count" == "5" ]]; then
    if [[ -n "$svc" ]]; then
      exec docker compose -f docker-compose.yml -f docker-compose.five-stores.yml logs -f --tail=100 "$svc"
    else
      exec docker compose -f docker-compose.yml -f docker-compose.five-stores.yml logs -f --tail=100
    fi
  else
    if [[ -n "$svc" ]]; then
      exec docker compose -f docker-compose.yml logs -f --tail=100 "$svc"
    else
      exec docker compose -f docker-compose.yml logs -f --tail=100
    fi
  fi
}

usage() {
  cat <<EOF
Uso: $0 <comando> [args]

Comandos:
  start [3|5] [--build] [--no-dashboard]
                    Sobe o cluster local com 3 (padrão) ou 5 réplicas Raft + 5 nós Sync + Observer + Dashboard
  scale <3|5> [--build] [--no-dashboard]
                    Escala/alterna o cluster local entre 3 e 5 réplicas Raft com reinicialização limpa
  stop [--clean]    Para o cluster local e o Dashboard (com --clean remove também os volumes WAL)
  destroy           Remove containers, volumes WAL e órfãos do cluster local e do Dashboard
  status            Exibe containers, saúde das réplicas Raft (líder/termo/R) e URL do Dashboard
  verify [3|5]      Executa src/cluster/verifier.py contra o cluster local em execução
  logs [serviço]    Acompanha logs do cluster local (ou de um serviço: store1, node1, dashboard...)

Exemplos:
  $0 start          # Sobe 3 réplicas Raft + Dashboard
  $0 start 5        # Sobe 5 réplicas Raft + Dashboard
  $0 scale 5        # Alterna para 5 réplicas Raft
  $0 scale 3        # Volta para 3 réplicas Raft
  $0 stop           # Para tudo
EOF
}

case "${1:-}" in
  start)   shift; cmd_start "$@" ;;
  scale)   shift; cmd_scale "$@" ;;
  stop)    shift; cmd_stop "$@" ;;
  destroy) cmd_destroy ;;
  status)  cmd_status ;;
  verify)  shift; cmd_verify "$@" ;;
  logs)    shift; cmd_logs "$@" ;;
  *)       usage; exit 1 ;;
esac
