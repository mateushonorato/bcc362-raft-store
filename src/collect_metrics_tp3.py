#!/usr/bin/env python3
"""
collect_metrics_tp3.py — Automação de Experimentos, Falhas Controladas e Métricas (TP3)
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Suporta execução tanto local (Docker Compose, `--mode local`) quanto distribuída em nuvem
(Docker Swarm Multi-AZ, `--mode swarm --stack tp3`).

Executa a bateria completa (pelo menos 3 repetições por cenário com sementes distintas):
  - baseline_no_fault            : Referência sem falhas
  - f2_m1_follower_idle          : F2 M1 — Queda de seguidor sem op + verificação read 200 + reintegração
  - f2_m1_leader_idle            : F2 M1 — Queda de líder sem op + eleição + reintegração
  - f2_m2_before_append          : F2 M2a — Queda do líder pré-WAL + reenvio + reintegração
  - f2_m2_before_reply           : F2 M2b — Queda do líder pós-commit/pré-ACK + deduplicação + reintegração
  - f2_m3_replication_conflict   : F2 M3a — Queda pós-WAL (rep=0) + conflito de log determinístico na reintegração
  - f2_m3_replication_partial    : F2 M3b — Queda durante replicação (rep=1) + NOOP commit + deduplicação
  - f2_quorum_loss               : F2 Perda de quórum (2/3 caem) -> bloqueio seguro -> recuperação + catch-up 3ª réplica
  - f2_omission_partition        : F2 Partição/omissão simétrica isolando o líder -> failover maioria -> reconciliação
  - f2_read_consistency_validation : Validação linearizable (líder/ReadIndex) vs local (stale em seguidor isolado)
  - f1_fencing_validation        : Validação de proteção contra escrita atrasada via fencing token (F1)

Exporta JSON completo, CSV consolidado e logs selecionados + relatórios do verifier.py.
"""

import argparse
import csv
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

SRC_DIR = str(Path(__file__).resolve().parent)
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

import verifier as tp3_verifier

OBSERVER_URL = "http://127.0.0.1:9000"
STORE_URLS = {
    "store1": "http://127.0.0.1:7001",
    "store2": "http://127.0.0.1:7002",
    "store3": "http://127.0.0.1:7003",
}
NODE1_URL = "http://127.0.0.1:8001"

INFRA_SERVICES = ["observer", "store1", "store2", "store3", "node1", "node2", "node3", "node4", "node5"]
CLIENT_SERVICES = ["client1", "client2", "client3", "client4", "client5"]


def run_cmd(cmd: str, env: dict | None = None, check: bool = True):
    full_env = os.environ.copy()
    if env:
        full_env.update(env)
    res = subprocess.run(
        cmd, shell=True, env=full_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )
    if check and res.returncode != 0:
        raise RuntimeError(f"Comando falhou ({res.returncode}): {cmd}\nStderr: {res.stderr}")
    return res


def get_json_status(url: str, timeout: float = 1.5) -> tuple[int, dict | None]:
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            data = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            data = {"raw": raw}
        return e.code, data
    except Exception:
        return 0, None


def get_json(url: str, timeout: float = 1.5) -> dict | None:
    code, data = get_json_status(url, timeout=timeout)
    return data if code == 200 else None


def post_json(url: str, payload: dict, timeout: float = 4.0) -> tuple[int, dict]:
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=body, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            data = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            data = {"raw": raw}
        return e.code, data
    except Exception as e:
        return 0, {"error": str(e)}


def wait_for_http(url: str, timeout: float = 45.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        code, _ = get_json_status(url, timeout=1.2)
        if code > 0:
            return True
        time.sleep(0.25)
    return False


def get_cluster_leaders(exclude: set[str] | None = None) -> list[tuple[int, str, dict]]:
    exclude = exclude or set()
    leaders = []
    for sid, url in STORE_URLS.items():
        if sid in exclude:
            continue
        st = get_json(f"{url}/store/status", timeout=0.8)
        if st and st.get("role") == "LEADER":
            leaders.append((int(st.get("term", 0)), sid, st))
    leaders.sort(reverse=True)
    return leaders


def wait_for_leader(
    min_term: int = 1, exclude: set[str] | None = None, timeout: float = 25.0
) -> tuple[str, int]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders = get_cluster_leaders(exclude=exclude)
        if leaders:
            term, sid, _ = leaders[0]
            if term >= min_term:
                return sid, term
        time.sleep(0.1)
    raise TimeoutError(f"Nenhum líder Raft eleito (min_term={min_term}) em {timeout}s")


def get_followers(exclude: set[str] | None = None) -> list[str]:
    exclude = exclude or set()
    out = []
    for sid, url in STORE_URLS.items():
        if sid in exclude:
            continue
        st = get_json(f"{url}/store/status", timeout=0.8)
        if st and st.get("role") == "FOLLOWER":
            out.append(sid)
    return out


def wait_store_down(store_id: str, timeout: float = 30.0) -> float:
    url = STORE_URLS[store_id]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if get_json(f"{url}/store/status", timeout=0.6) is None:
            return time.monotonic()
        time.sleep(0.08)
    raise TimeoutError(f"{store_id} não caiu dentro de {timeout}s")


def wait_store_up_and_caught_up(
    store_id: str, leader_id: str | None = None, min_term: int = 0, timeout: float = 35.0
) -> float:
    url = STORE_URLS[store_id]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st = get_json(f"{url}/store/status", timeout=0.8)
        target_leader = leader_id
        if not target_leader:
            leaders = get_cluster_leaders(exclude={store_id})
            if leaders:
                target_leader = leaders[0][1]
        lst = get_json(f"{STORE_URLS[target_leader]}/store/status", timeout=0.8) if target_leader else None
        if st and lst:
            if (
                int(st.get("term", 0)) >= min_term
                and int(st.get("commit_index", 0)) >= int(lst.get("commit_index", 0))
                and int(st.get("counter", 0)) == int(lst.get("counter", 0))
                and int(st.get("last_applied", 0)) == int(st.get("commit_index", 0))
            ):
                return time.monotonic()
        time.sleep(0.15)
    raise TimeoutError(f"{store_id} não convergiu após reintegração em {timeout}s")


def wait_clients_finished(expected_requests: int, timeout: float = 180.0) -> dict:
    deadline = time.monotonic() + timeout
    last_count = -1
    while time.monotonic() < deadline:
        rep = get_json(f"{OBSERVER_URL}/audit/report", timeout=1.5)
        if rep:
            total = int(rep.get("summary", {}).get("total_requests", 0))
            if total != last_count:
                print(f"    -> Progresso auditoria: {total}/{expected_requests} pedidos finalizados", flush=True)
                last_count = total
            if total >= expected_requests:
                return rep
        time.sleep(0.5)
    raise TimeoutError(f"Timeout aguardando {expected_requests} pedidos finalizados (último={last_count})")


def wait_min_committed(target_count: int, timeout: float = 45.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rep = get_json(f"{OBSERVER_URL}/audit/report", timeout=1.2)
        if rep and int(rep.get("summary", {}).get("committed", 0)) >= target_count:
            return
        time.sleep(0.2)
    raise TimeoutError(f"Timeout aguardando {target_count} pedidos confirmados")


def clear_all_store_faults() -> None:
    for url in STORE_URLS.values():
        post_json(url + "/admin/fault", {"action": "set_omission", "drop_peers": [], "drop_rate": 0.0}, timeout=2.0)
        post_json(url + "/admin/fault", {"action": "clear_hooks"}, timeout=2.0)


def ensure_clients_idle_swarm(stack: str, timeout: float = 45.0) -> None:
    svcs = " ".join(f"{stack}_{c}" for c in CLIENT_SERVICES)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        res = run_cmd(f"docker service ps --filter desired-state=running -q {svcs}", check=False)
        if res.returncode == 0 and not res.stdout.strip():
            return
        time.sleep(0.5)
    raise TimeoutError(f"Clientes Swarm ainda ativos após {timeout}s")


def restart_store(store_id: str, mode: str, stack: str) -> None:
    if mode == "swarm":
        svc = f"{stack}_{store_id}"
        insp = run_cmd(
            f"docker service inspect --format '{{{{.Spec.Mode.Replicated.Replicas}}}}' {svc}",
            check=False,
        )
        desired = insp.stdout.strip() if insp.returncode == 0 else "1"
        if desired == "0":
            run_cmd(f"docker service scale -d {svc}=1")
        else:
            run_cmd(f"docker service update --force -d {svc}")
    else:
        run_cmd(f"docker compose start {store_id}")


def start_infra(env_vars: dict, mode: str, stack: str) -> str:
    """Inicializa ou reinicia de forma limpa os serviços de infraestrutura para uma rodada."""
    since_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if mode == "local":
        run_cmd("docker compose down -v --remove-orphans", check=False)
        infra_str = " ".join(INFRA_SERVICES)
        run_cmd(f"docker compose up -d {infra_str}", env=env_vars)
        if not wait_for_http(f"{OBSERVER_URL}/stats", timeout=45):
            raise RuntimeError("Observer não respondeu")
        for sid, url in STORE_URLS.items():
            if not wait_for_http(f"{url}/store/status", timeout=45):
                raise RuntimeError(f"{sid} não respondeu")
        for i in range(1, 6):
            if not wait_for_http(f"http://127.0.0.1:{8000 + i}/status", timeout=45):
                raise RuntimeError(f"node{i} não respondeu")
        return since_iso

    # Modo Swarm Multi-AZ: reutiliza stack ativa com reset limpo e determinístico
    ensure_clients_idle_swarm(stack, timeout=45.0)
    for sid, url in STORE_URLS.items():
        if get_json(f"{url}/store/status", timeout=1.0) is None:
            restart_store(sid, mode, stack)
    for sid, url in STORE_URLS.items():
        if not wait_for_http(f"{url}/store/status", timeout=45):
            raise RuntimeError(f"{sid} (Swarm) não respondeu")
    if not wait_for_http(f"{OBSERVER_URL}/stats", timeout=30):
        raise RuntimeError("Observer (Swarm) não respondeu")
    for i in range(1, 6):
        if not wait_for_http(f"http://127.0.0.1:{8000 + i}/status", timeout=30):
            raise RuntimeError(f"node{i} (Swarm) não respondeu")

    clear_all_store_faults()
    for sid, url in STORE_URLS.items():
        code, resp = post_json(f"{url}/admin/fault", {"action": "reset"}, timeout=4.0)
        if code != 200:
            raise RuntimeError(f"Falha ao resetar {sid}: {code} {resp}")
    for i in range(1, 6):
        code, _ = post_json(f"http://127.0.0.1:{8000 + i}/reset", {}, timeout=3.0)
        if code != 200:
            raise RuntimeError(f"Falha ao resetar node{i}")
    code_obs, _ = post_json(f"{OBSERVER_URL}/reset", {}, timeout=3.0)
    if code_obs != 200:
        raise RuntimeError("Falha ao resetar observer")

    time.sleep(0.3)
    wait_for_leader(timeout=25.0)
    return since_iso


def start_clients(env_vars: dict, mode: str, stack: str) -> None:
    if mode == "local":
        cli_str = " ".join(CLIENT_SERVICES)
        run_cmd(f"docker compose up -d --no-deps {cli_str}", env=env_vars)
        return

    keys = [
        "NUM_REQUESTS",
        "CLIENT_MIN_SLEEP",
        "CLIENT_MAX_SLEEP",
        "RANDOM_SEED",
        "CLIENT_TIMEOUT",
        "CLIENT_MAX_RETRIES",
        "STORE_WRITE_TIMEOUT",
    ]
    env_flags = " ".join(f"--env-add {k}={env_vars[k]}" for k in keys if k in env_vars)

    def _launch_one(c_name: str):
        run_cmd(f"docker service update --force -d {env_flags} {stack}_{c_name}")

    with ThreadPoolExecutor(max_workers=len(CLIENT_SERVICES)) as pool:
        list(pool.map(_launch_one, CLIENT_SERVICES))


def cleanup_after_run(mode: str, stack: str) -> None:
    if mode == "local":
        run_cmd("docker compose down -v --remove-orphans", check=False)
        return
    try:
        clear_all_store_faults()
        for sid, url in STORE_URLS.items():
            if get_json(f"{url}/store/status", timeout=0.8) is None:
                restart_store(sid, mode, stack)
                wait_for_http(f"{url}/store/status", timeout=35.0)
        ensure_clients_idle_swarm(stack, timeout=20.0)
    except Exception as e:
        print(f"[WARN] Erro na limpeza Swarm pós-rodada: {e}", flush=True)


def save_selected_logs(
    scenario: str,
    rep_idx: int,
    verifier_report: dict,
    mode: str,
    stack: str,
    logs_dir: str,
    since_iso: str,
) -> None:
    if rep_idx != 1:
        return
    os.makedirs(logs_dir, exist_ok=True)
    if mode == "local":
        res = run_cmd(
            "docker compose logs --no-color --timestamps observer store1 store2 store3 node1",
            check=False,
        )
        raw_log = res.stdout
    else:
        chunks = []
        for svc in ("observer", "store1", "store2", "store3", "node1"):
            res = run_cmd(
                f"docker service logs --no-trunc --timestamps --since {since_iso} {stack}_{svc}",
                check=False,
            )
            chunks.append(f"=== {stack}_{svc} ===\n{res.stdout}{res.stderr}\n")
        raw_log = "\n".join(chunks)

    with open(os.path.join(logs_dir, f"{scenario}.log"), "w", encoding="utf-8") as f:
        f.write(raw_log)
    with open(os.path.join(logs_dir, f"{scenario}_verifier.json"), "w", encoding="utf-8") as f:
        json.dump(verifier_report, f, indent=2, ensure_ascii=False)


def _record_observer_write(
    seq: int,
    req_id: str,
    client_id: str,
    outcome: str,
    latency_ms: float,
    r_value=None,
    fencing_token=None,
):
    payload = {
        "event": "FINAL",
        "client_id": client_id,
        "request_id": req_id,
        "seq": seq,
        "outcome": outcome,
        "attempts": 1,
        "latency_ms": latency_ms,
    }
    if r_value is not None:
        payload["r_value"] = r_value
    if fencing_token is not None:
        payload["fencing_token"] = fencing_token
    post_json(f"{OBSERVER_URL}/audit/client", payload)


def run_fencing_validation(rep_idx: int, seed: int, mode: str, stack: str, logs_dir: str) -> dict:
    env_vars = {
        "SYNC_ENABLED": "true",
        "SIMULATE_CS_SLEEP": "false",
        "RANDOM_SEED": str(seed),
    }
    since_iso = ""
    try:
        since_iso = start_infra(env_vars, mode, stack)
        leader_id, term = wait_for_leader()
        t_start = time.monotonic()

        # 3 escritas legítimas via node1 (fencing tokens 1, 2, 3)
        for seq in range(1, 4):
            req_id = f"f1seed-{seq:03d}"
            t0 = time.monotonic()
            code, resp = post_json(
                f"{NODE1_URL}/client/request",
                {"resource": "R", "request_id": req_id, "client_id": "f1seed"},
                timeout=12.0,
            )
            lat = round((time.monotonic() - t0) * 1000.0, 2)
            if code != 200:
                raise RuntimeError(f"Escrita legítima {req_id} falhou: {code} {resp}")
            _record_observer_write(
                seq, req_id, "f1seed", "COMMITTED", lat, resp.get("r_value"), resp.get("fencing_token")
            )

        # Escrita atrasada simulada com token antigo (override_fencing_token=1 < max=3)
        stale_req = "f1stale-001"
        t0 = time.monotonic()
        code_s, resp_s = post_json(
            f"{NODE1_URL}/client/request",
            {
                "resource": "R",
                "request_id": stale_req,
                "client_id": "f1stale",
                "override_fencing_token": 1,
            },
            timeout=12.0,
        )
        lat_s = round((time.monotonic() - t0) * 1000.0, 2)
        if code_s != 409 or resp_s.get("status") != "STALE_FENCING_TOKEN":
            raise RuntimeError(f"Esperado 409 STALE_FENCING_TOKEN, obtido {code_s} {resp_s}")
        _record_observer_write(1, stale_req, "f1stale", "STALE_FENCING_TOKEN", lat_s)

        # 1 escrita legítima posterior mostrando continuidade
        req4 = "f1seed-004"
        t0 = time.monotonic()
        code4, resp4 = post_json(
            f"{NODE1_URL}/client/request",
            {"resource": "R", "request_id": req4, "client_id": "f1seed"},
            timeout=12.0,
        )
        lat4 = round((time.monotonic() - t0) * 1000.0, 2)
        if code4 != 200:
            raise RuntimeError(f"Escrita pós-fencing falhou: {code4} {resp4}")
        _record_observer_write(
            4, req4, "f1seed", "COMMITTED", lat4, resp4.get("r_value"), resp4.get("fencing_token")
        )

        wall_time = round(time.monotonic() - t_start, 2)
        ver = tp3_verifier.collect_and_verify(
            OBSERVER_URL, list(STORE_URLS.values()), wait_converge_s=5.0, require_convergence=True
        )
        if not ver["passed"] or ver["store_metrics"]["fencing_rejections"] < 1:
            raise RuntimeError(f"f1_fencing_validation falhou verificação: {ver}")
        save_selected_logs("f1_fencing_validation", rep_idx, ver, mode, stack, logs_dir, since_iso)

        return {
            "experiment": "f1_fencing_validation",
            "family": "F1",
            "mode": mode,
            "repetition": rep_idx,
            "seed": seed,
            "num_requests": 5,
            "wall_time_s": wall_time,
            "downtime_ms": 0.0,
            "recovery_time_ms": 0.0,
            "reintegration_catchup_ms": 0.0,
            "initial_leader": leader_id,
            "initial_term": term,
            "final_leader": leader_id,
            "final_term": term,
            "stale_read_observed": False,
            "linearizable_blocked_no_quorum": False,
            "verifier": ver,
        }
    finally:
        cleanup_after_run(mode, stack)


def run_read_consistency_validation(
    rep_idx: int, seed: int, mode: str, stack: str, logs_dir: str
) -> dict:
    env_vars = {
        "SYNC_ENABLED": "true",
        "SIMULATE_CS_SLEEP": "false",
        "RANDOM_SEED": str(seed),
    }
    since_iso = ""
    stale_read_observed = False
    linearizable_blocked_follower = False
    try:
        since_iso = start_infra(env_vars, mode, stack)
        leader_id, term = wait_for_leader()
        followers = get_followers(exclude={leader_id})
        if len(followers) < 2:
            raise RuntimeError(f"Esperados 2 followers ativos, encontrados {followers}")
        f1, f2 = followers[0], followers[1]
        t_start = time.monotonic()

        # 5 escritas iniciais sincronizadas entre todas as réplicas
        for seq in range(1, 6):
            req_id = f"rc-{seq:03d}"
            t0 = time.monotonic()
            code, resp = post_json(
                f"{NODE1_URL}/client/request",
                {"resource": "R", "request_id": req_id, "client_id": "rc"},
                timeout=12.0,
            )
            lat = round((time.monotonic() - t0) * 1000.0, 2)
            if code != 200:
                raise RuntimeError(f"Escrita inicial {req_id} falhou: {code} {resp}")
            _record_observer_write(seq, req_id, "rc", "COMMITTED", lat, resp.get("r_value"))

        wait_store_up_and_caught_up(f1, leader_id, min_term=term)

        # Verifica ReadIndex no líder vs 307/stale no seguidor antes da partição
        c_lin, d_lin = get_json_status(f"{STORE_URLS[leader_id]}/store/read?mode=linearizable", timeout=3.0)
        if c_lin != 200 or d_lin.get("counter") != 5 or d_lin.get("acks", 0) < 2:
            raise RuntimeError(f"ReadIndex inválido no líder: {c_lin} {d_lin}")

        c_fol, d_fol = get_json_status(f"{STORE_URLS[f1]}/store/read?mode=linearizable", timeout=3.0)
        if c_fol != 307 or d_fol.get("status") != "NOT_LEADER":
            raise RuntimeError(f"Seguidor deveria retornar 307 para linearizable: {c_fol} {d_fol}")
        linearizable_blocked_follower = True

        # Isola f1 em partição minoritária ({f1} | {leader_id, f2}) e realiza +3 escritas na maioria
        post_json(
            f"{STORE_URLS[f1]}/admin/fault",
            {"action": "set_omission", "drop_peers": [leader_id, f2], "drop_rate": 0.0},
        )
        post_json(
            f"{STORE_URLS[leader_id]}/admin/fault",
            {"action": "set_omission", "drop_peers": [f1], "drop_rate": 0.0},
        )
        post_json(
            f"{STORE_URLS[f2]}/admin/fault",
            {"action": "set_omission", "drop_peers": [f1], "drop_rate": 0.0},
        )

        for seq in range(6, 9):
            req_id = f"rc-{seq:03d}"
            t0 = time.monotonic()
            code, resp = post_json(
                f"{NODE1_URL}/client/request",
                {"resource": "R", "request_id": req_id, "client_id": "rc"},
                timeout=12.0,
            )
            lat = round((time.monotonic() - t0) * 1000.0, 2)
            if code != 200:
                raise RuntimeError(f"Escrita pós-isolamento {req_id} falhou: {code} {resp}")
            _record_observer_write(seq, req_id, "rc", "COMMITTED", lat, resp.get("r_value"))

        # Valida leitura local defasada (stale) em f1 vs ReadIndex atualizado (R=8) no líder
        c_stale, d_stale = get_json_status(f"{STORE_URLS[f1]}/store/read?mode=local", timeout=2.0)
        c_fresh, d_fresh = get_json_status(f"{STORE_URLS[leader_id]}/store/read?mode=linearizable", timeout=3.0)
        if c_stale != 200 or d_stale.get("counter") != 5 or not d_stale.get("may_be_stale"):
            raise RuntimeError(f"Leitura stale esperada em {f1} (=5): {c_stale} {d_stale}")
        if c_fresh != 200 or d_fresh.get("counter") != 8:
            raise RuntimeError(f"Leitura linearizable esperada (=8) no líder: {c_fresh} {d_fresh}")
        stale_read_observed = True

        # Cura partição e mede catch-up de f1 até convergir para R=8
        t_heal = time.monotonic()
        clear_all_store_faults()
        t_up = wait_store_up_and_caught_up(f1, None)
        catchup_ms = round((t_up - t_heal) * 1000.0, 2)
        final_leader, final_term = wait_for_leader()

        c_after, d_after = get_json_status(f"{STORE_URLS[f1]}/store/read?mode=local", timeout=2.0)
        if c_after != 200 or d_after.get("counter") != 8:
            raise RuntimeError(f"Leitura local pós-reconciliação em {f1} != 8: {d_after}")

        wall_time = round(time.monotonic() - t_start, 2)
        ver = tp3_verifier.collect_and_verify(
            OBSERVER_URL, list(STORE_URLS.values()), wait_converge_s=5.0, require_convergence=True
        )
        if not ver["passed"] or not ver["replicas_converged"] or ver["r_counter"] != 8:
            raise RuntimeError(f"f2_read_consistency_validation falhou verificação: {ver}")
        save_selected_logs("f2_read_consistency_validation", rep_idx, ver, mode, stack, logs_dir, since_iso)

        return {
            "experiment": "f2_read_consistency_validation",
            "family": "F2",
            "mode": mode,
            "repetition": rep_idx,
            "seed": seed,
            "num_requests": 8,
            "wall_time_s": wall_time,
            "downtime_ms": 0.0,
            "recovery_time_ms": 0.0,
            "reintegration_catchup_ms": catchup_ms,
            "initial_leader": leader_id,
            "initial_term": term,
            "final_leader": final_leader,
            "final_term": final_term,
            "stale_read_observed": stale_read_observed,
            "linearizable_blocked_no_quorum": linearizable_blocked_follower,
            "verifier": ver,
        }
    finally:
        cleanup_after_run(mode, stack)


def run_single_experiment(
    scenario: str,
    rep_idx: int,
    num_requests: int,
    client_min: float,
    client_max: float,
    mode: str,
    stack: str,
    logs_dir: str,
) -> dict:
    seed = 42 + rep_idx * 10
    if scenario == "f1_fencing_validation":
        return run_fencing_validation(rep_idx, seed, mode, stack, logs_dir)
    if scenario == "f2_read_consistency_validation":
        return run_read_consistency_validation(rep_idx, seed, mode, stack, logs_dir)

    expected_total = 5 * num_requests
    env_vars = {
        "SYNC_ENABLED": "true",
        "SIMULATE_CS_SLEEP": "false",
        "NUM_REQUESTS": str(num_requests),
        "CLIENT_MIN_SLEEP": str(client_min),
        "CLIENT_MAX_SLEEP": str(client_max),
        "RANDOM_SEED": str(seed),
        "CLIENT_TIMEOUT": "8.0",
        "CLIENT_MAX_RETRIES": "14",
        "STORE_WRITE_TIMEOUT": "4.5",
    }

    print("\n" + "=" * 84, flush=True)
    print(f"CENÁRIO: {scenario} | MODE: {mode} | REP: {rep_idx} | SEED: {seed} | REQS: {expected_total}", flush=True)
    print("=" * 84, flush=True)

    downtime_ms = 0.0
    recovery_time_ms = 0.0
    reintegration_catchup_ms = 0.0
    final_leader = None
    final_term = 0
    linearizable_blocked_no_quorum = False
    since_iso = ""

    try:
        since_iso = start_infra(env_vars, mode, stack)
        init_leader, init_term = wait_for_leader()
        print(f"[*] Líder inicial: {init_leader} (term={init_term})", flush=True)

        wall_start = time.monotonic()

        if scenario == "baseline_no_fault":
            start_clients(env_vars, mode, stack)
            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        elif scenario == "f2_m1_follower_idle":
            followers = get_followers()
            target = followers[0]
            print(f"[*] F2 M1 (Follower Idle): derrubando {target} antes da carga...", flush=True)
            post_json(f"{STORE_URLS[target]}/admin/fault", {"action": "crash"})
            wait_store_down(target)

            # Comprova empiricamente disponibilidade linearizable intacta no líder com 2/3 vivos
            code_lin, _ = get_json_status(f"{STORE_URLS[init_leader]}/store/read?mode=linearizable", timeout=2.5)
            if code_lin != 200:
                raise RuntimeError(f"Esperado ReadIndex 200 após queda de seguidor, obtido {code_lin}")
            downtime_ms = 0.0
            recovery_time_ms = 0.0

            start_clients(env_vars, mode, stack)
            wait_min_committed(max(5, expected_total // 2))
            print(f"[*] Reintegrando {target}...", flush=True)
            t_reint = time.monotonic()
            restart_store(target, mode, stack)
            t_up = wait_store_up_and_caught_up(target, init_leader)
            reintegration_catchup_ms = round((t_up - t_reint) * 1000.0, 2)
            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        elif scenario == "f2_m1_leader_idle":
            print(f"[*] F2 M1 (Leader Idle): derrubando {init_leader} antes da carga...", flush=True)
            t_crash = time.monotonic()
            post_json(f"{STORE_URLS[init_leader]}/admin/fault", {"action": "crash"})
            wait_store_down(init_leader)
            new_leader, new_term = wait_for_leader(min_term=init_term + 1, exclude={init_leader})
            t_elected = time.monotonic()
            downtime_ms = round((t_elected - t_crash) * 1000.0, 2)
            recovery_time_ms = downtime_ms
            print(f"[*] Novo líder {new_leader} (term={new_term}) em {recovery_time_ms}ms", flush=True)

            start_clients(env_vars, mode, stack)
            wait_min_committed(max(5, expected_total // 2))
            print(f"[*] Reintegrando antigo líder {init_leader}...", flush=True)
            t_reint = time.monotonic()
            restart_store(init_leader, mode, stack)
            t_up = wait_store_up_and_caught_up(init_leader, new_leader)
            reintegration_catchup_ms = round((t_up - t_reint) * 1000.0, 2)
            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        elif scenario in (
            "f2_m2_before_append",
            "f2_m2_before_reply",
            "f2_m3_replication_conflict",
            "f2_m3_replication_partial",
        ):
            hook_cfg = {
                "f2_m2_before_append": {
                    "action": "set_hook",
                    "hook": "after_receive_before_append",
                    "mode": "crash",
                    "trigger_after": 1,
                },
                "f2_m2_before_reply": {
                    "action": "set_hook",
                    "hook": "after_commit_before_reply",
                    "mode": "crash",
                    "trigger_after": 1,
                },
                "f2_m3_replication_conflict": {
                    "action": "set_hook",
                    "hook": "during_replication",
                    "mode": "crash",
                    "replicate_to_n": 0,
                    "trigger_after": 1,
                },
                "f2_m3_replication_partial": {
                    "action": "set_hook",
                    "hook": "during_replication",
                    "mode": "crash",
                    "replicate_to_n": 1,
                    "trigger_after": 1,
                },
            }[scenario]

            start_clients(env_vars, mode, stack)
            wait_min_committed(5)
            cur_leader, cur_term = wait_for_leader()
            print(f"[*] Armando hook {hook_cfg} em {cur_leader} (term={cur_term})...", flush=True)
            code_h, resp_h = post_json(f"{STORE_URLS[cur_leader]}/admin/fault", hook_cfg)
            if code_h != 200:
                raise RuntimeError(f"Falha ao armar hook: {code_h} {resp_h}")

            t_down = wait_store_down(cur_leader, timeout=30.0)
            new_leader, new_term = wait_for_leader(min_term=cur_term + 1, exclude={cur_leader})
            t_elected = time.monotonic()
            downtime_ms = round((t_elected - t_down) * 1000.0, 2)
            recovery_time_ms = downtime_ms
            print(f"[*] Hook disparou! Novo líder {new_leader} (term={new_term}) em {recovery_time_ms}ms", flush=True)

            wait_min_committed(min(expected_total - 5, 18))
            print(f"[*] Reintegrando antigo líder {cur_leader}...", flush=True)
            t_reint = time.monotonic()
            restart_store(cur_leader, mode, stack)
            t_up = wait_store_up_and_caught_up(cur_leader, new_leader)
            reintegration_catchup_ms = round((t_up - t_reint) * 1000.0, 2)

            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        elif scenario == "f2_quorum_loss":
            start_clients(env_vars, mode, stack)
            wait_min_committed(10)
            cur_leader, cur_term = wait_for_leader()
            followers = get_followers(exclude={cur_leader})
            victim_follower = followers[0]
            survivor = [s for s in STORE_URLS if s not in (victim_follower, cur_leader)][0]

            print(f"[*] Perda de quórum: derrubando {victim_follower} e líder {cur_leader}...", flush=True)
            t_loss = time.monotonic()
            post_json(f"{STORE_URLS[victim_follower]}/admin/fault", {"action": "crash"})
            post_json(f"{STORE_URLS[cur_leader]}/admin/fault", {"action": "crash"})
            wait_store_down(victim_follower)
            wait_store_down(cur_leader)

            time.sleep(5.0)
            if get_cluster_leaders(exclude={victim_follower, cur_leader}):
                raise RuntimeError("Violação: houve líder eleito sem quórum!")

            # Valida bloqueio linearizável e leitura local no sobrevivente 1/3
            c_surv_lin, _ = get_json_status(f"{STORE_URLS[survivor]}/store/read?mode=linearizable", timeout=2.0)
            c_surv_loc, d_surv_loc = get_json_status(f"{STORE_URLS[survivor]}/store/read?mode=local", timeout=2.0)
            if c_surv_lin == 200 or c_surv_loc != 200 or not (d_surv_loc or {}).get("may_be_stale"):
                raise RuntimeError(f"Comportamento inesperado 1/3 vivo: lin={c_surv_lin}, loc={c_surv_loc} {d_surv_loc}")
            linearizable_blocked_no_quorum = True

            print(f"[*] Restaurando quórum via {victim_follower}...", flush=True)
            t_reint = time.monotonic()
            restart_store(victim_follower, mode, stack)
            new_leader, new_term = wait_for_leader(min_term=cur_term + 1)
            t_restored = time.monotonic()
            downtime_ms = round((t_restored - t_loss) * 1000.0, 2)
            recovery_time_ms = round((t_restored - t_reint) * 1000.0, 2)

            print(f"[*] Reintegrando 3ª réplica ({cur_leader})...", flush=True)
            t_reint_3rd = time.monotonic()
            restart_store(cur_leader, mode, stack)
            t_up = wait_store_up_and_caught_up(cur_leader, new_leader)
            reintegration_catchup_ms = round((t_up - t_reint_3rd) * 1000.0, 2)

            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        elif scenario == "f2_omission_partition":
            start_clients(env_vars, mode, stack)
            wait_min_committed(8)
            cur_leader, cur_term = wait_for_leader()
            followers = get_followers(exclude={cur_leader})
            if len(followers) < 2:
                raise RuntimeError(f"Esperados 2 followers ativos, encontrados {followers}")

            print(f"[*] Partição por omissão simétrica: isolando {cur_leader} de {followers}...", flush=True)
            t_part = time.monotonic()
            post_json(
                f"{STORE_URLS[cur_leader]}/admin/fault",
                {"action": "set_omission", "drop_peers": followers, "drop_rate": 0.0},
            )
            for f in followers:
                post_json(
                    f"{STORE_URLS[f]}/admin/fault",
                    {"action": "set_omission", "drop_peers": [cur_leader], "drop_rate": 0.0},
                )

            new_leader, new_term = wait_for_leader(min_term=cur_term + 1, exclude={cur_leader})
            t_elected = time.monotonic()
            downtime_ms = round((t_elected - t_part) * 1000.0, 2)
            recovery_time_ms = downtime_ms
            print(f"[*] Maioria elegeu {new_leader} (term={new_term}) em {recovery_time_ms}ms", flush=True)

            # Líder isolado deve rejeitar ReadIndex (503) sem causar split-brain
            c_part_lin, d_part_lin = get_json_status(
                f"{STORE_URLS[cur_leader]}/store/read?mode=linearizable", timeout=2.5
            )
            if c_part_lin not in (307, 503):
                raise RuntimeError(f"Esperado bloqueio ReadIndex no líder isolado, obtido {c_part_lin} {d_part_lin}")
            linearizable_blocked_no_quorum = True

            # Deixa maioria continuar progredindo enquanto partição está ativa
            wait_min_committed(min(expected_total - 5, 25))

            print(f"[*] Curando partição/omissão de {cur_leader}...", flush=True)
            t_heal = time.monotonic()
            clear_all_store_faults()
            active_leader, active_term = wait_for_leader(min_term=new_term)
            t_up = wait_store_up_and_caught_up(cur_leader, active_leader, min_term=active_term)
            reintegration_catchup_ms = round((t_up - t_heal) * 1000.0, 2)

            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        else:
            raise ValueError(f"Cenário desconhecido: {scenario}")

        wall_time = round(time.monotonic() - wall_start, 2)
        ver = tp3_verifier.collect_and_verify(
            OBSERVER_URL,
            list(STORE_URLS.values()),
            wait_converge_s=6.0,
            require_convergence=True,
        )
        if not ver["passed"]:
            raise RuntimeError(f"Verificador reprovou cenário {scenario} rep={rep_idx}: {ver}")
        save_selected_logs(scenario, rep_idx, ver, mode, stack, logs_dir, since_iso)

        res = {
            "experiment": scenario,
            "family": "Ref" if scenario == "baseline_no_fault" else "F2",
            "mode": mode,
            "repetition": rep_idx,
            "seed": seed,
            "num_requests": expected_total,
            "wall_time_s": wall_time,
            "downtime_ms": downtime_ms,
            "recovery_time_ms": recovery_time_ms,
            "reintegration_catchup_ms": reintegration_catchup_ms,
            "initial_leader": init_leader,
            "initial_term": init_term,
            "final_leader": final_leader,
            "final_term": final_term,
            "stale_read_observed": False,
            "linearizable_blocked_no_quorum": linearizable_blocked_no_quorum,
            "verifier": ver,
        }
        cc = ver["classification_counts"]
        cs = ver["client_summary"]
        sm = ver["store_metrics"]
        print(
            f"[OK] {scenario} rep={rep_idx}: passed={ver['passed']} | R={ver['r_counter']} "
            f"| 1x={cc['applied_once']} dup={cc['applied_multiple']} lost={ver['lost_confirmed_count']} "
            f"| p50={cs['latency_p50_ms']}ms p95={cs['latency_p95_ms']}ms "
            f"| retries={cs['total_retries']} dedup={sm['dedup_hits']} "
            f"| conflicts_res={sm['log_conflicts_resolved']} | conv={ver['replicas_converged']}",
            flush=True,
        )
        return res

    finally:
        cleanup_after_run(mode, stack)


def export_results(all_results: list[dict], json_path: str, csv_path: str) -> None:
    for p in (json_path, csv_path):
        parent = os.path.dirname(p)
        if parent:
            os.makedirs(parent, exist_ok=True)

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(all_results, f, indent=2, ensure_ascii=False)

    fields = [
        "experiment",
        "family",
        "mode",
        "repetition",
        "seed",
        "num_requests",
        "wall_time_s",
        "downtime_ms",
        "recovery_time_ms",
        "reintegration_catchup_ms",
        "initial_term",
        "final_term",
        "r_counter",
        "committed",
        "applied_once",
        "applied_multiple",
        "not_applied",
        "unknown",
        "lost_confirmed_count",
        "overlap_events",
        "replicas_converged",
        "latency_p50_ms",
        "latency_p95_ms",
        "total_retries",
        "dedup_hits",
        "fencing_rejections",
        "log_conflicts_resolved",
        "stale_read_observed",
        "linearizable_blocked_no_quorum",
        "passed",
    ]
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for r in all_results:
            ver = r["verifier"]
            cc = ver["classification_counts"]
            cs = ver["client_summary"]
            sm = ver["store_metrics"]
            sv = ver["sync_verification"]
            writer.writerow(
                {
                    "experiment": r["experiment"],
                    "family": r["family"],
                    "mode": r.get("mode", "local"),
                    "repetition": r["repetition"],
                    "seed": r["seed"],
                    "num_requests": r["num_requests"],
                    "wall_time_s": r["wall_time_s"],
                    "downtime_ms": r["downtime_ms"],
                    "recovery_time_ms": r["recovery_time_ms"],
                    "reintegration_catchup_ms": r["reintegration_catchup_ms"],
                    "initial_term": r["initial_term"],
                    "final_term": r["final_term"],
                    "r_counter": ver["r_counter"],
                    "committed": cs["committed"],
                    "applied_once": cc["applied_once"],
                    "applied_multiple": cc["applied_multiple"],
                    "not_applied": cc["not_applied"],
                    "unknown": cc["unknown"],
                    "lost_confirmed_count": ver["lost_confirmed_count"],
                    "overlap_events": sv["overlap_events"],
                    "replicas_converged": ver["replicas_converged"],
                    "latency_p50_ms": cs["latency_p50_ms"],
                    "latency_p95_ms": cs["latency_p95_ms"],
                    "total_retries": cs["total_retries"],
                    "dedup_hits": sm["dedup_hits"],
                    "fencing_rejections": sm["fencing_rejections"],
                    "log_conflicts_resolved": sm["log_conflicts_resolved"],
                    "stale_read_observed": r.get("stale_read_observed", False),
                    "linearizable_blocked_no_quorum": r.get("linearizable_blocked_no_quorum", False),
                    "passed": ver["passed"],
                }
            )
    print(f"[+] Exportado JSON: {json_path} e CSV: {csv_path}", flush=True)


ALL_SCENARIOS = [
    "baseline_no_fault",
    "f2_m1_follower_idle",
    "f2_m1_leader_idle",
    "f2_m2_before_append",
    "f2_m2_before_reply",
    "f2_m3_replication_conflict",
    "f2_m3_replication_partial",
    "f2_quorum_loss",
    "f2_omission_partition",
    "f2_read_consistency_validation",
    "f1_fencing_validation",
]


def main():
    parser = argparse.ArgumentParser(description="Automação de experimentos TP3 (Raft Store + Sync)")
    parser.add_argument("--mode", choices=["local", "swarm"], default="local")
    parser.add_argument("--stack", default="tp3")
    parser.add_argument("--logs-dir", default="results/logs")
    parser.add_argument(
        "--scenarios",
        nargs="+",
        choices=ALL_SCENARIOS + ["all"],
        default=["all"],
    )
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--requests", type=int, default=10)
    parser.add_argument("--client-min", type=float, default=0.15)
    parser.add_argument("--client-max", type=float, default=0.5)
    parser.add_argument("--json-out", default="results/metrics_tp3_local.json")
    parser.add_argument("--csv-out", default="results/metrics_tp3_local.csv")
    args = parser.parse_args()

    scenarios = ALL_SCENARIOS if "all" in args.scenarios else args.scenarios
    results = []

    for sc in scenarios:
        for rep_idx in range(1, args.repetitions + 1):
            res = run_single_experiment(
                scenario=sc,
                rep_idx=rep_idx,
                num_requests=args.requests,
                client_min=args.client_min,
                client_max=args.client_max,
                mode=args.mode,
                stack=args.stack,
                logs_dir=args.logs_dir,
            )
            results.append(res)
            export_results(results, args.json_out, args.csv_out)


if __name__ == "__main__":
    main()
