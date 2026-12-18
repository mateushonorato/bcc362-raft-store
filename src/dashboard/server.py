"""
src/dashboard/server.py — Dashboard Web do Cluster Sync (Naimi–Tréhel) + Cluster Store (Raft TP3)
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Recebe eventos HTTP dos nós do Sync, do Observador e das réplicas do Cluster Store Raft
e transmite em tempo real via WebSocket. Inclui:
  - Visualização da árvore dinâmica Naimi–Tréhel (father) e fila FIFO (next)
  - Painel em tempo real do Cluster Store Raft (papéis, termo, log, commit, R, histórico)
  - Controles de Falhas F2 (crash de líder/seguidor, reintegração, hooks M2/M3, fencing F1)
  - Execução ao vivo do Verificador Oficial das 4 categorias
  - Player quadro a quadro e gravação/importação de sessões
"""

import asyncio
import json
import os
import random
import re
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

DASHBOARD_DIR = Path(__file__).resolve().parent
SRC_DIR = DASHBOARD_DIR.parent
CLUSTER_DIR = SRC_DIR / "cluster"
ROOT_DIR = SRC_DIR.parent
for p in (str(CLUSTER_DIR), str(SRC_DIR), str(ROOT_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

import verifier as tp3_verifier

SESSIONS_DIR = str(DASHBOARD_DIR / "sessions")
os.makedirs(SESSIONS_DIR, exist_ok=True)

FIXED_SYNC_NODES = 5
current_scale = FIXED_SYNC_NODES
_control_executor = ThreadPoolExecutor(max_workers=12, thread_name_prefix="tp3-ctrl")


async def _run_control(fn, *args):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(_control_executor, fn, *args)


def _parallel_post_best_effort(urls_bodies: list[tuple[str, bytes]], timeout: float = 1.5) -> None:
    if not urls_bodies:
        return
    with ThreadPoolExecutor(max_workers=min(8, len(urls_bodies))) as pool:
        futs = [pool.submit(_send_sync_request, url, body, timeout) for url, body in urls_bodies]
        for fut in futs:
            try:
                fut.result()
            except Exception:
                pass


DEFAULT_STORE_PEERS_RAW = "store1=http://store1:7000,store2=http://store2:7000,store3=http://store3:7000"
STORE_PEERS_CACHE_TTL_S = 2.0
_store_peers_cache_mono: float = 0.0
_store_peers_cache_val: dict[str, str] = {}


def _store_sort_key(store_id: str) -> tuple[int, str]:
    m = re.match(r"^store(\d+)$", str(store_id))
    return (int(m.group(1)), str(store_id)) if m else (10**9, str(store_id))


def _parse_store_peers_string(raw: str, in_docker: bool | None = None) -> dict[str, str]:
    if in_docker is None:
        in_docker = bool(os.environ.get("RUNNING_IN_DOCKER") or os.path.exists("/.dockerenv"))
    mapping: dict[str, str] = {}
    for idx, item in enumerate([x.strip() for x in str(raw or "").split(",") if x.strip()], start=1):
        if "=" in item:
            sid, url = item.split("=", 1)
            sid, url = sid.strip(), url.strip().rstrip("/")
        else:
            sid = f"store{idx}"
            url = item.rstrip("/")
        if not in_docker and sid.startswith("store"):
            try:
                num = int(sid.replace("store", ""))
                url = f"http://localhost:{7000 + num}"
            except ValueError:
                pass
        mapping[sid] = url
    return {sid: mapping[sid] for sid in sorted(mapping.keys(), key=_store_sort_key)}


def parse_store_peers_map() -> dict[str, str]:
    raw = os.environ.get("STORE_PEERS", DEFAULT_STORE_PEERS_RAW)
    return _parse_store_peers_string(raw)


def _store_url_for_id(store_id: str, in_docker: bool) -> str:
    if in_docker:
        return f"http://{store_id}:7000"
    m = re.match(r"^store(\d+)$", store_id)
    if m:
        return f"http://localhost:{7000 + int(m.group(1))}"
    return f"http://{store_id}:7000"


def _discover_store_peers_from_container_env(container_name: str, in_docker: bool) -> dict[str, str]:
    """Lê STORE_PEERS do container de uma réplica ativa/criada para refletir a topologia exata (3 ou 5 stores)."""
    try:
        res = subprocess.run(
            ["docker", "inspect", container_name, "--format", "{{json .Config.Env}}"],
            capture_output=True,
            text=True,
            timeout=3,
        )
        if res.returncode != 0 or not res.stdout.strip():
            return {}
        env_list = json.loads(res.stdout.strip())
        if not isinstance(env_list, list):
            return {}
        for entry in env_list:
            if isinstance(entry, str) and entry.startswith("STORE_PEERS="):
                raw_peers = entry.split("=", 1)[1].strip()
                if raw_peers:
                    return _parse_store_peers_string(raw_peers, in_docker=in_docker)
    except Exception:
        pass
    return {}


def discover_docker_store_peers() -> dict[str, str]:
    """Autodetecta réplicas store1..storeN no Docker Swarm ou Docker Compose (3 ou 5 stores)."""
    if os.environ.get("DASHBOARD_DISABLE_DOCKER_DISCOVERY") == "1":
        return {}
    in_docker = bool(os.environ.get("RUNNING_IN_DOCKER") or os.path.exists("/.dockerenv"))
    try:
        if is_docker_swarm():
            svcs = get_swarm_services_by_prefix("store", 10)
            if svcs:
                return {
                    f"store{i}": _store_url_for_id(f"store{i}", in_docker)
                    for i in sorted(svcs.keys())
                }
            return {}

        res = subprocess.run(
            [
                "docker",
                "ps",
                "-a",
                "--format",
                '{{.Label "com.docker.compose.project"}}\t{{.Label "com.docker.compose.service"}}\t{{.Names}}',
            ],
            capture_output=True,
            text=True,
            timeout=3,
        )
        if res.returncode != 0:
            return {}

        active_project = get_docker_project_name()
        by_project: dict[str, dict[str, str]] = {}
        for line in res.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) < 3:
                continue
            proj, svc, cname = parts[0].strip(), parts[1].strip(), parts[2].strip()
            if not re.match(r"^store\d+$", svc):
                continue
            by_project.setdefault(proj, {})[svc] = cname

        if not by_project:
            return {}

        if active_project and active_project in by_project:
            chosen = by_project[active_project]
        else:
            # Escolhe o projeto com mais réplicas store se não houver node1 para ancorar
            chosen = max(by_project.values(), key=len)

        # Prioriza o STORE_PEERS configurado no container (evita réplicas órfãs de execuções anteriores)
        for sid in sorted(chosen.keys(), key=_store_sort_key):
            from_env = _discover_store_peers_from_container_env(chosen[sid], in_docker=in_docker)
            if from_env:
                return from_env

        return {
            sid: _store_url_for_id(sid, in_docker)
            for sid in sorted(chosen.keys(), key=_store_sort_key)
        }
    except Exception:
        return {}


def get_store_peers(force_refresh: bool = False) -> dict[str, str]:
    global _store_peers_cache_mono, _store_peers_cache_val
    raw_env = os.environ.get("STORE_PEERS", "").strip()
    # Se STORE_PEERS foi explicitamente personalizado (diferente do default de 3 stores), respeita sem sobrescrever
    if raw_env and raw_env != DEFAULT_STORE_PEERS_RAW:
        return _parse_store_peers_string(raw_env)

    now = time.monotonic()
    if not force_refresh and _store_peers_cache_val and (now - _store_peers_cache_mono) < STORE_PEERS_CACHE_TTL_S:
        return dict(_store_peers_cache_val)

    discovered = discover_docker_store_peers()
    peers = discovered if discovered else parse_store_peers_map()
    _store_peers_cache_val = dict(peers)
    _store_peers_cache_mono = now
    return dict(peers)


def get_observer_url() -> str:
    env_obs = os.environ.get("OBSERVER_URL")
    if env_obs and (os.environ.get("RUNNING_IN_DOCKER") or os.path.exists("/.dockerenv")):
        return env_obs.rstrip("/")
    return env_obs.rstrip("/") if env_obs and "localhost" in env_obs else (
        env_obs.rstrip("/")
        if (os.environ.get("RUNNING_IN_DOCKER") or os.path.exists("/.dockerenv")) and env_obs
        else "http://localhost:9000"
    )


def get_host_project_dir() -> str:
    env_dir = os.environ.get("HOST_PROJECT_DIR")
    if env_dir:
        return env_dir
    if os.environ.get("RUNNING_IN_DOCKER"):
        hostname = os.environ.get("HOSTNAME", socket.gethostname())
        try:
            cmd = f'docker inspect {hostname} --format "{{{{ range .Mounts }}}}{{{{ if eq .Destination \\"/app\\" }}}}{{{{ .Source }}}}{{{{ end }}}}{{{{ end }}}}"'
            res = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=5)
            if res.returncode == 0 and res.stdout.strip():
                return res.stdout.strip()
            cmd_label = f'docker inspect {hostname} --format "{{{{ index .Config.Labels \\"com.docker.compose.project.working_dir\\" }}}}"'
            res_label = subprocess.run(cmd_label, shell=True, capture_output=True, text=True, timeout=5)
            if res_label.returncode == 0 and res_label.stdout.strip():
                return res_label.stdout.strip()
        except Exception as e:
            print(f"[WARN] Falha ao autodetectar HOST_PROJECT_DIR: {e}", flush=True)
    return str(ROOT_DIR)


def get_docker_project_name() -> str:
    try:
        cmd = 'docker ps -a --filter "name=node1" --format "{{.Label \\"com.docker.compose.project\\"}}"'
        res = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=5)
        lines = [line.strip() for line in res.stdout.splitlines() if line.strip()]
        if lines:
            return lines[0]
    except Exception:
        pass
    return ""


def is_docker_swarm() -> bool:
    try:
        res = subprocess.run(
            ["docker", "info", "--format", "{{.Swarm.LocalNodeState}}"],
            capture_output=True,
            text=True,
            timeout=3,
        )
        if res.returncode == 0 and res.stdout.strip() == "active":
            res_svc = subprocess.run(
                ["docker", "service", "ls", "-q"],
                capture_output=True,
                text=True,
                timeout=3,
            )
            return res_svc.returncode == 0 and bool(res_svc.stdout.strip())
    except Exception:
        pass
    return False


def get_swarm_services_by_prefix(prefix: str, count_max: int = 10) -> dict[int, str]:
    mapping = {}
    try:
        res = subprocess.run(
            ["docker", "service", "ls", "--format", "{{.Name}}"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if res.returncode == 0:
            for line in res.stdout.splitlines():
                name = line.strip()
                for i in range(1, count_max + 1):
                    if name == f"{prefix}{i}" or name.endswith(f"_{prefix}{i}"):
                        mapping[i] = name
    except Exception as e:
        print(f"[WARN] Erro ao listar serviços Swarm ({prefix}): {e}", flush=True)
    return mapping


def _send_sync_request(url: str, body_bytes: bytes, timeout: float = 300.0):
    req = urllib.request.Request(
        url,
        data=body_bytes,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            data = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            data = {"raw": raw}
        data["_http_code"] = e.code
        return data


def _get_json_sync(url: str, timeout: float = 0.8) -> dict | None:
    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def reset_nodes_and_observer(scale: int):
    nodes = [f"node{i}" for i in range(1, scale + 1)]
    targets = [(f"{resolve_node_url(node_id)}/reset", b"{}") for node_id in nodes]
    obs_url = get_observer_url()
    if obs_url:
        targets.append((f"{obs_url}/reset", b"{}"))
    _parallel_post_best_effort(targets, timeout=2.0)


def reset_all_stores():
    body = json.dumps({"action": "reset"}).encode("utf-8")
    targets = [(f"{url}/admin/fault", body) for url in get_store_peers().values()]
    _parallel_post_best_effort(targets, timeout=2.0)


def set_nodes_sync_enabled(nodes: list, enabled: bool):
    body = json.dumps({"enabled": enabled}).encode("utf-8")
    targets = [(f"{resolve_node_url(node_id)}/sync/set", body) for node_id in nodes]
    _parallel_post_best_effort(targets, timeout=1.5)


def clear_nodes_dashboard_queues_sync(nodes: list[str]):
    targets = [(f"{resolve_node_url(node_id)}/dashboard/clear_queue", b"{}") for node_id in nodes]
    _parallel_post_best_effort(targets, timeout=0.3)


# ---------------------------------------------------------------------------
# Estado global consolidado em memória
# ---------------------------------------------------------------------------
cluster_state = {
    "topology": {
        "edges": {"node2": "node1", "node3": "node1", "node4": "node1", "node5": "node1"},
        "token_holder": "node1",
        "in_cs": [],
        "known_nodes": ["node1", "node2", "node3", "node4", "node5"],
        "next_queues": {},
    },
    "metrics": {
        "total_messages": 0,
        "sync_messages": 0,
        "cs_entries": 0,
        "overlap_count": 0,
        "node_wait_times": {},
        "cs_durations_ms": [],
        "cs_timestamps": [],
    },
    "store": {
        "replicas": {},
        "leader_id": None,
        "term": 0,
        "r_counter": 0,
        "dedup_hits": 0,
        "fencing_rejections": 0,
        "max_fencing_token": 0,
        "converged": False,
        "recent_history": [],
        "last_verifier": None,
    },
    "recent_logs": [],
    "recent_timeline": [],
}

_replica_dedup_prev: dict[str, int] = {}
_replica_fencing_prev: dict[str, int] = {}
_cs_begin_mono: dict[str, float] = {}
_full_wal_cache: dict[str, list[dict]] = {}
_ELECTION_LOG_RE = re.compile(r"^\[([^\]]+)\]\s+ELECTION\s+term=(\d+)")

_LOG_RETENTION_LIMITS = {
    "sync": 120,
    "raft": 120,
    "fault": 120,
    "system": 40,
}


def _classify_log_categories(msg: str, sender: str = "") -> list[str]:
    """Classifica uma linha de log com múltiplas tags para filtros e retenção independente."""
    text = str(msg or "")
    snd = str(sender or "")
    cats: list[str] = []

    is_fault = any(
        kw in text
        for kw in (
            "CRASH",
            "derrubado",
            "FENCING",
            "STALE_FENCING",
            "Fencing F1",
            "UNKNOWN",
            "Muro CP",
            "VIOLACAO",
            "Eleição sem quórum",
            "Hook F2",
            "HOOK_PAUSE",
            "HOOK_CRASH",
            "TRUNCATE_CONFLICT",
        )
    )
    is_raft = snd.startswith("store") or any(
        kw in text
        for kw in (
            "[store",
            "[STORE]",
            "LÍDER",
            "STEP_DOWN",
            "DEDUP",
            "REINTEGRAÇÃO",
            "restauradas",
            "COMMIT R=",
            "TRUNCATE_CONFLICT",
            "Hook F2",
            "HOOK_",
            "Eleição sem quórum",
            "CRASH",
        )
    )
    is_sync = (not snd.startswith("store")) and (
        snd.startswith("node")
        or any(
            kw in text
            for kw in (
                "[node",
                "REV_PATH",
                "TOKEN",
                "REQUEST",
                "ENTER",
                "EXIT",
                "RELEASE",
                "COMMITTED",
            )
        )
    )

    if is_sync:
        cats.append("sync")
    if is_raft:
        cats.append("raft")
    if is_fault:
        cats.append("fault")
    if not cats:
        cats.append("system")
    return cats


def _trim_recent_logs() -> None:
    """Preserva entradas recentes de cada categoria para o flood Sync não apagar Raft/Falhas."""
    counts = {"sync": 0, "raft": 0, "fault": 0, "system": 0}
    kept: list[dict] = []
    for entry in cluster_state["recent_logs"]:
        cats = entry.get("categories") or _classify_log_categories(
            entry.get("msg", ""), entry.get("sender", "")
        )
        entry["categories"] = cats
        # Mantém se ao menos uma categoria relevante ainda tiver quota
        should_keep = False
        for cat in cats:
            if counts.get(cat, 0) < _LOG_RETENTION_LIMITS.get(cat, 40):
                should_keep = True
                break
        if should_keep:
            kept.append(entry)
            for cat in cats:
                counts[cat] = counts.get(cat, 0) + 1
    cluster_state["recent_logs"] = kept


def append_dashboard_log(
    msg: str,
    sender: str = "sistema",
    kw_hint: str | None = None,
    categories: list[str] | None = None,
):
    ts = datetime.now().astimezone().isoformat()
    elec_match = _ELECTION_LOG_RE.match(msg.strip())
    if elec_match:
        elec_store = elec_match.group(1) or sender
        elec_term = int(elec_match.group(2))
        for existing in cluster_state["recent_logs"][:5]:
            if existing.get("election_collapsed") and existing.get("sender") == elec_store:
                first_t = int(existing.get("first_term", elec_term))
                cnt = int(existing.get("count", 1)) + 1
                existing["last_term"] = elec_term
                existing["count"] = cnt
                existing["ts"] = ts
                existing["categories"] = ["raft", "fault"]
                existing["msg"] = (
                    f"[{elec_store}] 🔁 Eleição sem quórum: termos T{first_t} → T{elec_term} (×{cnt})"
                )
                return
        cluster_state["recent_logs"].insert(
            0,
            {
                "ts": ts,
                "msg": f"[{elec_store}] 🔁 Eleição sem quórum: termos T{elec_term} → T{elec_term} (×1)",
                "sender": elec_store,
                "categories": ["raft", "fault"],
                "election_collapsed": True,
                "first_term": elec_term,
                "last_term": elec_term,
                "count": 1,
            },
        )
        _trim_recent_logs()
        return

    cats = list(categories) if categories else _classify_log_categories(msg, sender)
    cluster_state["recent_logs"].insert(
        0,
        {"ts": ts, "msg": msg, "sender": sender, "categories": cats},
    )
    _trim_recent_logs()

    keywords = ["REQUEST", "TOKEN", "REV_PATH", "ENTER", "EXIT", "COMMITTED", "STORE", "LEADER", "CRASH", "FENCING", "TRUNCATE"]
    matched = kw_hint
    if not matched:
        for kw in keywords:
            if kw in msg:
                matched = kw
                break
    if matched:
        cluster_state["recent_timeline"].insert(
            0,
            {
                "type": matched,
                "desc": msg.replace(f"[{matched}]", "").replace(f"[{matched:<9}]", "").strip(),
                "node": sender,
                "time": ts,
            },
        )
        if len(cluster_state["recent_timeline"]) > 25:
            cluster_state["recent_timeline"].pop()


def _is_sync_protocol_event(event_type: str, sender: str | None, msg: str | None) -> bool:
    """Identifica mensagens puras do protocolo Naimi-Tréhel (TP2), isolando telemetria do Raft."""
    if event_type in ("TOPOLOGY", "QUEUE"):
        return True
    if event_type == "LOG" and sender and str(sender).startswith("node") and msg:
        return any(kw in msg for kw in ("REQUEST", "TOKEN", "REV_PATH", "RELEASE"))
    return False


def update_cluster_state(body: dict):
    event_type = body.get("type", "LOG")
    sender = body.get("node_id") or body.get("node")

    if sender and sender.startswith("node"):
        try:
            num = int(sender.replace("node", ""))
            if num <= current_scale and sender not in cluster_state["topology"]["known_nodes"]:
                cluster_state["topology"]["known_nodes"].append(sender)
                cluster_state["topology"]["known_nodes"].sort(key=lambda x: int(x.replace("node", "")))
        except ValueError:
            pass

    cluster_state["metrics"]["total_messages"] += 1
    if _is_sync_protocol_event(event_type, sender, body.get("message")):
        cluster_state["metrics"]["sync_messages"] += 1

    if event_type == "TOPOLOGY":
        if body.get("edges"):
            for e in body["edges"]:
                f = e.get("from")
                t = e.get("to")
                if t is None or t == "":
                    cluster_state["topology"]["edges"].pop(f, None)
                else:
                    cluster_state["topology"]["edges"][f] = t
        if body.get("token_holder"):
            cluster_state["topology"]["token_holder"] = body["token_holder"]
        if "in_cs" in body:
            in_cs_val = body["in_cs"]
            if not isinstance(cluster_state["topology"].get("in_cs"), list):
                cluster_state["topology"]["in_cs"] = []
            if isinstance(in_cs_val, list):
                cluster_state["topology"]["in_cs"] = list(in_cs_val)
            elif in_cs_val is None:
                node_to_remove = body.get("node_id") or sender
                if node_to_remove and node_to_remove in cluster_state["topology"]["in_cs"]:
                    cluster_state["topology"]["in_cs"].remove(node_to_remove)
            elif isinstance(in_cs_val, str) and in_cs_val:
                if in_cs_val not in cluster_state["topology"]["in_cs"]:
                    cluster_state["topology"]["in_cs"].append(in_cs_val)
            body["in_cs"] = list(cluster_state["topology"]["in_cs"])

    elif event_type == "QUEUE":
        node = body.get("node") or body.get("node_id")
        q = body.get("next_queue", [])
        if node:
            if q:
                cluster_state["topology"]["next_queues"][node] = q
            else:
                cluster_state["topology"]["next_queues"].pop(node, None)

    elif event_type == "OBSERVER":
        ev = body.get("event")
        nid = body.get("node_id")
        active_nodes = body.get("active_nodes")
        if not isinstance(cluster_state["topology"].get("in_cs"), list):
            old = cluster_state["topology"].get("in_cs")
            cluster_state["topology"]["in_cs"] = [old] if old else []
        if active_nodes is not None:
            cluster_state["topology"]["in_cs"] = list(active_nodes)
        else:
            if ev == "BEGIN" and nid and nid not in cluster_state["topology"]["in_cs"]:
                cluster_state["topology"]["in_cs"].append(nid)
            elif ev == "END" and nid and nid in cluster_state["topology"]["in_cs"]:
                cluster_state["topology"]["in_cs"].remove(nid)
        body["in_cs"] = list(cluster_state["topology"]["in_cs"])
        if ev == "BEGIN" and nid:
            _cs_begin_mono[nid] = time.monotonic()
        elif ev == "END":
            cluster_state["metrics"]["cs_entries"] += 1
            now_wall = time.time()
            ts_list = cluster_state["metrics"].setdefault("cs_timestamps", [])
            ts_list.append(now_wall)
            cutoff = now_wall - 10.0
            cluster_state["metrics"]["cs_timestamps"] = [t for t in ts_list if t >= cutoff]
            if nid and nid in _cs_begin_mono:
                dur_ms = round(max(0.0, (time.monotonic() - _cs_begin_mono.pop(nid)) * 1000.0), 2)
                durs = cluster_state["metrics"].setdefault("cs_durations_ms", [])
                durs.append(dur_ms)
                if len(durs) > 50:
                    durs.pop(0)
                body["cs_duration_ms"] = dur_ms
        if body.get("overlap"):
            cluster_state["metrics"]["overlap_count"] += 1

    elif event_type == "WAIT_TIME":
        w = body.get("wait_ms")
        if sender and w is not None:
            times = cluster_state["metrics"]["node_wait_times"].setdefault(sender, [])
            times.append(w)
            if len(times) > 50:
                times.pop(0)

    elif event_type == "STORE_STATUS":
        sid = body.get("store_id")
        if sid:
            cluster_state["store"]["replicas"][sid] = {**body, "alive": True}
            _recompute_store_summary()

    elif event_type == "STORE_CRASHED":
        sid = body.get("store_id")
        if sid and sid in cluster_state["store"]["replicas"]:
            cluster_state["store"]["replicas"][sid]["alive"] = False
            cluster_state["store"]["replicas"][sid]["role"] = "CRASHED"

    msg = body.get("message")
    if msg:
        append_dashboard_log(msg, sender=sender or "sistema")


def _recompute_store_summary():
    replicas = cluster_state["store"]["replicas"]
    alive = [r for r in replicas.values() if r.get("alive")]
    leaders = [r for r in alive if r.get("role") == "LEADER"]
    leaders.sort(key=lambda r: int(r.get("term", 0)), reverse=True)
    leader = leaders[0] if leaders else None
    best = leader or (
        max(alive, key=lambda r: (int(r.get("term", 0)), int(r.get("commit_index", 0))))
        if alive
        else None
    )

    cluster_state["store"]["leader_id"] = leader.get("store_id") if leader else None
    if best:
        cluster_state["store"]["term"] = int(best.get("term", 0))
        cluster_state["store"]["r_counter"] = int(best.get("counter", 0))
        cluster_state["store"]["recent_history"] = list(best.get("recent_history", []))

    # Acumuladores monotônicos evitam zerar métricas quando um líder cai ou reinicia
    dedup_total = int(cluster_state["store"].get("dedup_hits", 0))
    fencing_total = int(cluster_state["store"].get("fencing_rejections", 0))
    for sid, r in replicas.items():
        if not r.get("alive"):
            continue
        cur_d = int(r.get("dedup_hits", 0))
        prev_d = _replica_dedup_prev.get(sid, 0)
        dedup_total += (cur_d - prev_d) if cur_d >= prev_d else cur_d
        _replica_dedup_prev[sid] = cur_d

        cur_f = int(r.get("fencing_rejections", 0))
        prev_f = _replica_fencing_prev.get(sid, 0)
        fencing_total += (cur_f - prev_f) if cur_f >= prev_f else cur_f
        _replica_fencing_prev[sid] = cur_f

    cluster_state["store"]["dedup_hits"] = dedup_total
    cluster_state["store"]["fencing_rejections"] = fencing_total
    max_alive = max((int(r.get("max_fencing_token", 0)) for r in alive), default=0)
    prev_max_fence = int(cluster_state["store"].get("max_fencing_token", 0))
    cluster_state["store"]["max_fencing_token"] = max(prev_max_fence, max_alive)

    sigs = {
        (int(r.get("counter", 0)), int(r.get("commit_index", 0)), int(r.get("last_applied", 0)))
        for r in alive
    }
    cluster_state["store"]["converged"] = len(alive) > 0 and len(sigs) == 1


def _normalize_wal_entries(raw_entries: list[dict]) -> list[dict]:
    out: list[dict] = []
    for e in raw_entries or []:
        if not isinstance(e, dict) or e.get("index") is None:
            continue
        out.append(
            {
                "index": int(e["index"]),
                "term": int(e.get("term", 0)),
                "type": e.get("type", "WRITE"),
                "request_id": e.get("request_id"),
                "fencing_token": e.get("fencing_token"),
                "sync_node": e.get("sync_node"),
            }
        )
    return out


def _merge_recent_log_into_cache(sid: str, log_length: int, recent_log: list[dict]) -> list[dict]:
    """Mescla janela recent_log no cache WAL completo da réplica, respeitando truncamentos."""
    cached = _full_wal_cache.get(sid, [])
    by_idx = {int(e["index"]): e for e in cached if int(e.get("index", 0)) <= int(log_length)}
    for entry in _normalize_wal_entries(recent_log):
        idx = entry["index"]
        if idx <= int(log_length):
            by_idx[idx] = entry
    merged = [by_idx[i] for i in sorted(by_idx.keys())]
    _full_wal_cache[sid] = merged
    return merged


def _wal_cache_has_gap(entries: list[dict], log_length: int) -> bool:
    """Retorna True se o cache da réplica não cobrir contiguamente 1..log_length."""
    target_len = int(log_length or 0)
    if target_len <= 0:
        return False
    if len(entries) != target_len:
        return True
    return int(entries[0].get("index", 0)) != 1 or int(entries[-1].get("index", 0)) != target_len


def poll_stores_sync() -> dict:
    peers = get_store_peers()
    for stale_sid in [sid for sid in list(_full_wal_cache.keys()) if sid not in peers]:
        _full_wal_cache.pop(stale_sid, None)
        _replica_dedup_prev.pop(stale_sid, None)
        _replica_fencing_prev.pop(stale_sid, None)
    new_replicas = {}
    with ThreadPoolExecutor(max_workers=max(5, len(peers))) as pool:
        futs = {
            sid: pool.submit(_get_json_sync, f"{url}/store/status", 0.4)
            for sid, url in peers.items()
        }
        statuses = {sid: fut.result() for sid, fut in futs.items()}
    for sid, st in statuses.items():
        prev = cluster_state["store"]["replicas"].get(sid, {})
        if st:
            new_replicas[sid] = {**st, "alive": True}
            log_len = int(st.get("log_length", 0))
            merged = _merge_recent_log_into_cache(sid, log_len, st.get("recent_log", []))
            recovered_now = bool(prev) and not bool(prev.get("alive", True))
            conflicts_changed = int(st.get("log_conflicts_resolved", 0)) != int(prev.get("log_conflicts_resolved", 0))
            if log_len > 0 and (_wal_cache_has_gap(merged, log_len) or recovered_now or conflicts_changed):
                full_st = _get_json_sync(f"{peers[sid]}/store/state", 1.0)
                if isinstance(full_st, dict) and isinstance(full_st.get("log"), list):
                    _full_wal_cache[sid] = _normalize_wal_entries(full_st["log"])
        else:
            new_replicas[sid] = {
                "store_id": sid,
                "role": "CRASHED",
                "term": prev.get("term", 0),
                "log_length": prev.get("log_length", 0),
                "commit_index": prev.get("commit_index", 0),
                "last_applied": prev.get("last_applied", 0),
                "counter": prev.get("counter", 0),
                "dedup_hits": prev.get("dedup_hits", 0),
                "fencing_rejections": prev.get("fencing_rejections", 0),
                "log_conflicts_resolved": prev.get("log_conflicts_resolved", 0),
                "recent_log": prev.get("recent_log", []),
                "active_hooks": [],
                "alive": False,
            }
    cluster_state["store"]["replicas"] = new_replicas
    _recompute_store_summary()
    return json.loads(json.dumps(cluster_state["store"]))


def fetch_full_wal_sync() -> dict:
    """Busca /store/state de todas as réplicas vivas para montar o WAL completo no Raio-X."""
    peers = get_store_peers()
    with ThreadPoolExecutor(max_workers=max(5, len(peers))) as pool:
        futs = {
            sid: pool.submit(_get_json_sync, f"{url}/store/state", 1.2)
            for sid, url in peers.items()
        }
        states = {sid: fut.result() for sid, fut in futs.items()}

    out_replicas: dict[str, dict] = {}
    for sid in sorted(peers.keys(), key=_store_sort_key):
        st = states.get(sid)
        cached_snap = cluster_state["store"]["replicas"].get(sid, {})
        if st and isinstance(st, dict):
            entries = _normalize_wal_entries(st.get("log", []))
            _full_wal_cache[sid] = entries
            out_replicas[sid] = {
                "store_id": sid,
                "alive": True,
                "role": st.get("role", cached_snap.get("role", "FOLLOWER")),
                "term": int(st.get("term", cached_snap.get("term", 0))),
                "log_length": len(entries),
                "commit_index": int(st.get("commit_index", cached_snap.get("commit_index", 0))),
                "counter": int(st.get("counter", cached_snap.get("counter", 0))),
                "log": entries,
            }
        else:
            frozen = list(_full_wal_cache.get(sid) or _normalize_wal_entries(cached_snap.get("recent_log", [])))
            out_replicas[sid] = {
                "store_id": sid,
                "alive": False,
                "role": "CRASHED",
                "term": int(cached_snap.get("term", 0)),
                "log_length": int(cached_snap.get("log_length", len(frozen))),
                "commit_index": int(cached_snap.get("commit_index", 0)),
                "counter": int(cached_snap.get("counter", 0)),
                "log": frozen,
            }
    return {"replicas": out_replicas}


def fetch_full_history_sync(limit: int = 0) -> dict:
    """Busca o histórico completo aplicado de R no líder (ou réplica mais atualizada)."""
    peers = get_store_peers()
    replicas = cluster_state["store"].get("replicas", {})
    leader_id = cluster_state["store"].get("leader_id")
    ordered_ids: list[str] = []
    if leader_id and leader_id in peers:
        ordered_ids.append(leader_id)
    alive_others = [
        sid
        for sid, info in replicas.items()
        if sid in peers and sid not in ordered_ids and info.get("alive")
    ]
    alive_others.sort(
        key=lambda sid: (int(replicas[sid].get("commit_index", 0)), int(replicas[sid].get("term", 0))),
        reverse=True,
    )
    ordered_ids.extend(alive_others)
    for sid in sorted(peers.keys(), key=_store_sort_key):
        if sid not in ordered_ids:
            ordered_ids.append(sid)

    for sid in ordered_ids:
        st = _get_json_sync(f"{peers[sid]}/store/state", 1.5)
        if st and isinstance(st.get("history"), list):
            hist = list(st["history"])
            return {
                "total": len(hist),
                "history": hist[-limit:] if limit > 0 else hist,
                "source": sid,
            }

    fallback = list(cluster_state["store"].get("recent_history", []))
    return {
        "total": max(len(fallback), int(cluster_state["store"].get("r_counter", 0))),
        "history": fallback[-limit:] if limit > 0 else fallback,
        "source": "cache",
    }


# ---------------------------------------------------------------------------
# WebSockets, gravação e ciclo de vida
# ---------------------------------------------------------------------------
class ConnectionManager:
    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast(self, payload: dict):
        text = json.dumps(payload)
        for ws in list(self.active):
            try:
                await ws.send_text(text)
            except Exception:
                if ws in self.active:
                    self.active.remove(ws)


manager = ConnectionManager()

recording_buffer: list[dict] = []
is_recording: bool = False
recording_meta: dict = {}


def record_event(payload: dict):
    if is_recording:
        p = dict(payload)
        p["_ts"] = datetime.now().astimezone().isoformat()
        recording_buffer.append(p)


async def broadcast_and_record(payload: dict):
    await manager.broadcast(payload)
    record_event(payload)


_poller_task: asyncio.Task | None = None


async def _store_poller_loop():
    last_sig = None
    while True:
        try:
            snapshot = await _run_control(poll_stores_sync)
            sig = json.dumps(
                {
                    "leader_id": snapshot.get("leader_id"),
                    "term": snapshot.get("term"),
                    "r_counter": snapshot.get("r_counter"),
                    "converged": snapshot.get("converged"),
                    "replicas": {
                        k: (
                            v.get("alive"),
                            v.get("role"),
                            v.get("term"),
                            v.get("log_length"),
                            v.get("commit_index"),
                            v.get("last_applied"),
                            v.get("counter"),
                            v.get("dedup_hits"),
                            v.get("fencing_rejections"),
                            v.get("log_conflicts_resolved"),
                            v.get("active_hooks"),
                            [
                                (e.get("index"), e.get("term"), e.get("type"), e.get("request_id"))
                                for e in (v.get("recent_log") or [])[-6:]
                            ],
                        )
                        for k, v in snapshot.get("replicas", {}).items()
                    },
                },
                sort_keys=True,
            )
            if sig != last_sig:
                last_sig = sig
                ev = {"type": "STORE_SNAPSHOT", "store": snapshot}
                await broadcast_and_record(ev)
        except Exception:
            pass
        await asyncio.sleep(0.8)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _poller_task
    _poller_task = asyncio.create_task(_store_poller_loop())
    try:
        yield
    finally:
        if _poller_task:
            _poller_task.cancel()


app = FastAPI(title="Cluster Sync + Raft Store Dashboard", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(DASHBOARD_DIR / "static")), name="static")


# ---------------------------------------------------------------------------
# Orquestrador de Carga
# ---------------------------------------------------------------------------
workload_tasks: list[asyncio.Task] = []
workload_run_seq: int = 0
workload_generation: int = 0
workload_status: dict = {
    "running": False,
    "scenario": None,
    "completed": 0,
    "total": 0,
    "unknown": 0,
    "fencing_blocked": 0,
    "message": "Nenhum teste em execução.",
}


def _next_workload_run_tag() -> str:
    global workload_run_seq
    r_cnt = int(cluster_state["store"].get("r_counter", 0) or 0)
    if workload_run_seq == 0 and r_cnt > 0:
        workload_run_seq = r_cnt
    workload_run_seq += 1
    return f"r{workload_run_seq}"


def resolve_node_url(node_id: str) -> str:
    override = os.environ.get(f"{node_id.upper()}_URL")
    if override:
        return override
    if os.environ.get("RUNNING_IN_DOCKER") or os.path.exists("/.dockerenv"):
        return f"http://{node_id}:8000"
    if node_id.startswith("node"):
        try:
            num = int(node_id.replace("node", ""))
            return f"http://localhost:{8000 + num}"
        except ValueError:
            pass
    return f"http://{node_id}:8000"


def _send_observer_audit_sync(record: dict) -> None:
    """Envia evento ATTEMPT/FINAL ao Observer (melhor esforço para não bloquear o Dashboard)."""
    obs_url = get_observer_url()
    if not obs_url:
        return
    try:
        body = json.dumps(record, ensure_ascii=False).encode("utf-8")
        _send_sync_request(f"{obs_url}/audit/client", body, timeout=1.5)
    except Exception:
        pass


def _is_quorum_lost_or_cp(reason: str) -> bool:
    """Identifica se um UNKNOWN decorre de perda de quórum real (Muro CP) e não de timeout transitório."""
    replicas = cluster_state["store"].get("replicas", {})
    if replicas:
        alive = sum(1 for r in replicas.values() if r.get("alive"))
        majority = (len(replicas) // 2) + 1
        if alive < majority:
            return True
    return "NO_QUORUM" in str(reason or "").upper()


async def run_node_workload(node_id: str, client_id: str, num_requests: int, min_sleep: float, max_sleep: float, gen: int | None = None):
    target_url = resolve_node_url(node_id)
    for seq in range(1, num_requests + 1):
        if not workload_status["running"] or (gen is not None and workload_generation != gen):
            return
        req_id = f"{client_id}-{seq:03d}"
        body = json.dumps({"resource": "R", "request_id": req_id, "client_id": client_id}).encode("utf-8")
        req_start = time.monotonic()
        final_sent = False
        last_reason = "WORKLOAD_STOPPED"
        attempts_made = 0

        for attempt in range(1, 5):
            if not workload_status["running"] or (gen is not None and workload_generation != gen):
                return
            attempts_made = attempt
            att_start = time.monotonic()
            resp: dict = {}
            outcome = "UNKNOWN"
            http_code = 0
            try:
                resp = await asyncio.to_thread(_send_sync_request, f"{target_url}/client/request", body, 8.0)
                if not workload_status["running"] or (gen is not None and workload_generation != gen):
                    return
                http_code = int(resp.get("_http_code") or (200 if resp.get("status") == "COMMITTED" else 0))
                if resp.get("status") == "COMMITTED":
                    outcome = "COMMITTED"
                elif http_code == 409 or resp.get("status") == "STALE_FENCING_TOKEN":
                    outcome = "STALE_FENCING_TOKEN"
                    http_code = 409
                else:
                    outcome = "UNKNOWN"
                    last_reason = resp.get("reason") or resp.get("status") or "UNKNOWN"
            except Exception as e:
                if not workload_status["running"] or (gen is not None and workload_generation != gen):
                    return
                outcome = "UNKNOWN"
                last_reason = str(e)

            att_ms = (time.monotonic() - att_start) * 1000.0
            await asyncio.to_thread(
                _send_observer_audit_sync,
                {
                    "event": "ATTEMPT",
                    "client_id": client_id,
                    "request_id": req_id,
                    "seq": seq,
                    "attempt": attempt,
                    "outcome": outcome,
                    "http_code": http_code,
                    "attempt_latency_ms": round(att_ms, 2),
                    "store_leader": resp.get("store_leader"),
                    "term": resp.get("term"),
                    "log_index": resp.get("log_index"),
                    "r_value": resp.get("r_value"),
                    "deduplicated": bool(resp.get("deduplicated", False)),
                    "reason": resp.get("reason"),
                },
            )

            if outcome == "COMMITTED":
                if not workload_status["running"] or (gen is not None and workload_generation != gen):
                    return
                total_ms = (time.monotonic() - req_start) * 1000.0
                await asyncio.to_thread(
                    _send_observer_audit_sync,
                    {
                        "event": "FINAL",
                        "client_id": client_id,
                        "request_id": req_id,
                        "seq": seq,
                        "outcome": "COMMITTED",
                        "attempts": attempt,
                        "latency_ms": round(total_ms, 2),
                        "wait_ms": round(float(resp.get("wait_ms", 0.0)), 2),
                        "fencing_token": resp.get("fencing_token"),
                        "store_leader": resp.get("store_leader"),
                        "term": resp.get("term"),
                        "log_index": resp.get("log_index"),
                        "r_value": resp.get("r_value"),
                        "deduplicated": bool(resp.get("deduplicated", False)),
                        "replicas_acked": resp.get("replicas_acked"),
                    },
                )
                final_sent = True
                if not workload_status["running"] or (gen is not None and workload_generation != gen):
                    return
                workload_status["completed"] += 1
                leader_sid = resp.get("store_leader") or cluster_state["store"].get("leader_id") or "store"
                dedup_suffix = " · ♻️ DEDUP" if resp.get("deduplicated") else ""
                append_dashboard_log(
                    f"[{leader_sid}] ✅ COMMIT R={resp.get('r_value')} (T{resp.get('term')}/idx {resp.get('log_index')} · {node_id} · f={resp.get('fencing_token')}{dedup_suffix})",
                    sender=leader_sid,
                    kw_hint="STORE",
                    categories=["raft"],
                )
                await broadcast_and_record(
                    {
                        "type": "WRITE_OUTCOME",
                        "node_id": node_id,
                        "request_id": req_id,
                        "outcome": "COMMITTED",
                        "fencing_token": resp.get("fencing_token"),
                        "store_leader": resp.get("store_leader"),
                        "term": resp.get("term"),
                        "log_index": resp.get("log_index"),
                        "r_value": resp.get("r_value"),
                        "deduplicated": bool(resp.get("deduplicated", False)),
                        "latency_ms": round(total_ms, 2),
                        "ts": datetime.now().astimezone().isoformat(),
                    }
                )
                await manager.broadcast({"type": "WORKLOAD_PROGRESS", "status": workload_status})
                break

            if outcome == "STALE_FENCING_TOKEN":
                total_ms = (time.monotonic() - req_start) * 1000.0
                await asyncio.to_thread(
                    _send_observer_audit_sync,
                    {
                        "event": "FINAL",
                        "client_id": client_id,
                        "request_id": req_id,
                        "seq": seq,
                        "outcome": "STALE_FENCING_TOKEN",
                        "attempts": attempt,
                        "latency_ms": round(total_ms, 2),
                        "reason": resp.get("reason", "STALE_FENCING_TOKEN"),
                    },
                )
                final_sent = True
                workload_status["fencing_blocked"] += 1
                await broadcast_and_record(
                    {
                        "type": "WRITE_OUTCOME",
                        "node_id": node_id,
                        "request_id": req_id,
                        "outcome": "STALE_FENCING_TOKEN",
                        "fencing_token": resp.get("fencing_token"),
                        "store_leader": cluster_state["store"].get("leader_id"),
                        "reason": resp.get("reason", "STALE_FENCING_TOKEN"),
                        "latency_ms": round(total_ms, 2),
                        "ts": datetime.now().astimezone().isoformat(),
                    }
                )
                break

            await asyncio.sleep(0.5)

        if not final_sent and attempts_made > 0 and workload_status["running"] and (gen is None or workload_generation == gen):
            total_ms = (time.monotonic() - req_start) * 1000.0
            await asyncio.to_thread(
                _send_observer_audit_sync,
                {
                    "event": "FINAL",
                    "client_id": client_id,
                    "request_id": req_id,
                    "seq": seq,
                    "outcome": "UNKNOWN",
                    "attempts": attempts_made,
                    "latency_ms": round(total_ms, 2),
                    "reason": last_reason,
                },
            )
            workload_status["unknown"] += 1
            cp_blocked = _is_quorum_lost_or_cp(last_reason)
            unknown_msg = (
                f"[{node_id}] 🔒 Muro CP → UNKNOWN ({req_id} · {last_reason})"
                if cp_blocked
                else f"[{node_id}] ⚠️ UNKNOWN ({req_id} · {last_reason})"
            )
            append_dashboard_log(
                unknown_msg,
                sender=node_id,
                kw_hint="STORE",
                categories=["fault"],
            )
            await broadcast_and_record(
                {
                    "type": "WRITE_OUTCOME",
                    "node_id": node_id,
                    "request_id": req_id,
                    "outcome": "UNKNOWN",
                    "cp_blocked": cp_blocked,
                    "store_leader": cluster_state["store"].get("leader_id"),
                    "reason": last_reason,
                    "latency_ms": round(total_ms, 2),
                    "ts": datetime.now().astimezone().isoformat(),
                }
            )

        if seq < num_requests and max_sleep > 0 and workload_status["running"] and (gen is None or workload_generation == gen):
            await asyncio.sleep(random.uniform(min_sleep, max_sleep))


# ---------------------------------------------------------------------------
# Endpoints HTTP e WebSocket
# ---------------------------------------------------------------------------
@app.post("/event")
async def receive_event(request: Request):
    body = await request.json()
    event_type = body.get("type", "LOG")
    update_cluster_state(body)
    payload = {"type": event_type, **body}
    payload.setdefault("ts", datetime.now().astimezone().isoformat())
    await broadcast_and_record(payload)
    return {"status": "ok"}


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    await _run_control(poll_stores_sync)
    await ws.send_text(
        json.dumps(
            {
                "type": "INIT",
                "state": cluster_state,
                "workload": workload_status,
                "scale": current_scale,
            }
        )
    )
    try:
        while True:
            data = await ws.receive_text()
            if data == "GET_STATE":
                await _run_control(poll_stores_sync)
                await ws.send_text(
                    json.dumps(
                        {
                            "type": "INIT",
                            "state": cluster_state,
                            "workload": workload_status,
                            "scale": current_scale,
                        }
                    )
                )
    except WebSocketDisconnect:
        manager.disconnect(ws)


@app.get("/")
async def root():
    with open(DASHBOARD_DIR / "static" / "index.html", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.get("/api/state")
async def api_get_state():
    await _run_control(poll_stores_sync)
    return {"state": cluster_state, "workload": workload_status, "scale": current_scale}


@app.get("/api/store/wal")
async def api_get_full_wal():
    return await _run_control(fetch_full_wal_sync)


@app.get("/api/store/history")
async def api_get_full_history(limit: int = 0):
    return await _run_control(fetch_full_history_sync, limit)


# ---------------------------------------------------------------------------
# Endpoints de Controle de Falhas F2 & Verificador (TP3)
# ---------------------------------------------------------------------------
def _docker_container_name_for_store(store_id: str) -> str | None:
    proj = get_docker_project_name()
    if proj:
        res_proj = subprocess.run(
            [
                "docker",
                "ps",
                "-a",
                "--filter",
                f"label=com.docker.compose.project={proj}",
                "--filter",
                f"label=com.docker.compose.service={store_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            timeout=5,
        )
        proj_lines = [ln.strip() for ln in res_proj.stdout.splitlines() if ln.strip()]
        if proj_lines:
            return proj_lines[0]
    res = subprocess.run(
        ["docker", "ps", "-a", "--filter", f"label=com.docker.compose.service={store_id}", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
        timeout=5,
    )
    lines = [ln.strip() for ln in res.stdout.splitlines() if ln.strip()]
    if lines:
        return lines[0]
    res2 = subprocess.run(
        ["docker", "ps", "-a", "--filter", f"name={store_id}", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
        timeout=5,
    )
    lines2 = [ln.strip() for ln in res2.stdout.splitlines() if ln.strip()]
    return lines2[0] if lines2 else None


def crash_store_sync(store_id: str) -> dict:
    peers = get_store_peers()
    url = peers.get(store_id)
    if not url:
        raise ValueError(f"Store desconhecido: {store_id}")
    crashed_cleanly = False
    try:
        resp = _send_sync_request(f"{url}/admin/fault", json.dumps({"action": "crash"}).encode("utf-8"), timeout=1.5)
        crashed_cleanly = isinstance(resp, dict) and resp.get("status") == "crashing"
    except Exception:
        cname = _docker_container_name_for_store(store_id)
        if cname:
            subprocess.run(["docker", "kill", cname], capture_output=True, text=True, timeout=5)
    if crashed_cleanly:
        prev = cluster_state["store"]["replicas"].get(store_id, {})
        cluster_state["store"]["replicas"][store_id] = {
            **prev,
            "store_id": store_id,
            "role": "CRASHED",
            "active_hooks": [],
            "alive": False,
        }
        _recompute_store_summary()
        snap = json.loads(json.dumps(cluster_state["store"]))
    else:
        time.sleep(0.15)
        snap = poll_stores_sync()
    return {"status": "crashed", "store_id": store_id, "store": snap}


def recover_store_sync(store_id: str) -> dict:
    if is_docker_swarm():
        svcs = get_swarm_services_by_prefix("store", 10)
        idx = int(store_id.replace("store", ""))
        if idx in svcs:
            svc = svcs[idx]
            insp = subprocess.run(
                ["docker", "service", "inspect", "--format", "{{.Spec.Mode.Replicated.Replicas}}", svc],
                capture_output=True,
                text=True,
                timeout=10,
            )
            desired = insp.stdout.strip() if insp.returncode == 0 else "1"
            if desired == "0":
                subprocess.run(["docker", "service", "scale", "-d", f"{svc}=1"], capture_output=True, text=True, timeout=10)
            else:
                # Com restart_policy=none, se desired==1 e a tarefa saiu, scale=1 não recria o container;
                # update --force força o Swarm a agendar uma nova tarefa na AZ correspondente.
                subprocess.run(["docker", "service", "update", "--force", "-d", svc], capture_output=True, text=True, timeout=15)
    else:
        cname = _docker_container_name_for_store(store_id)
        if cname:
            subprocess.run(["docker", "start", cname], capture_output=True, text=True, timeout=10)
        else:
            host_project_dir = get_host_project_dir()
            proj = get_docker_project_name()
            proj_arg = f"-p {proj}" if proj else ""
            dir_arg = f"--project-directory {host_project_dir}" if host_project_dir else ""
            f1 = "/app/docker-compose.yml" if os.path.exists("/app/docker-compose.yml") else "docker-compose.yml"
            f5 = "/app/docker-compose.five-stores.yml" if os.path.exists("/app/docker-compose.five-stores.yml") else "docker-compose.five-stores.yml"
            f5_arg = f"-f {f5}" if (os.path.exists(f5) and (store_id not in ("store1", "store2", "store3") or len(get_store_peers()) > 3)) else ""
            subprocess.run(f"docker compose {proj_arg} -f {f1} {f5_arg} {dir_arg} start {store_id}", shell=True, capture_output=True, text=True, timeout=10)

    url = get_store_peers().get(store_id)
    if url:
        for _ in range(25):
            if _get_json_sync(f"{url}/store/status", timeout=0.5):
                break
            time.sleep(0.2)
    snap = poll_stores_sync()
    return {"status": "recovered", "store_id": store_id, "store": snap}


_crash_leader_lock = asyncio.Lock()
_last_leader_crash_mono: float = 0.0
_store_action_locks: dict[str, asyncio.Lock] = {}
_store_action_last_mono: dict[str, float] = {}
_recover_all_lock = asyncio.Lock()
STORE_ACTION_COOLDOWN_S = 1.5


def _get_store_action_lock(store_id: str) -> asyncio.Lock:
    lock = _store_action_locks.get(store_id)
    if lock is None:
        lock = asyncio.Lock()
        _store_action_locks[store_id] = lock
    return lock


async def _run_guarded_store_action(store_id: str, fn):
    """Serializa ações crash/recover por réplica e impõe cooldown contra duplo clique."""
    lock = _get_store_action_lock(store_id)
    if lock.locked() or _recover_all_lock.locked():
        return None, JSONResponse(
            status_code=429,
            content={"error": f"Ação em {store_id} já em andamento; aguarde estabilizar."},
        )
    async with lock:
        if (time.monotonic() - _store_action_last_mono.get(store_id, 0.0)) < STORE_ACTION_COOLDOWN_S:
            return None, JSONResponse(
                status_code=429,
                content={"error": f"Aguarde estabilizar {store_id} antes de clicar novamente."},
            )
        _store_action_last_mono[store_id] = time.monotonic()
        try:
            res = await _run_control(fn, store_id)
            return res, None
        finally:
            _store_action_last_mono[store_id] = time.monotonic()


@app.post("/api/store/crash/{store_id}")
async def api_crash_store(store_id: str):
    try:
        res, err_resp = await _run_guarded_store_action(store_id, crash_store_sync)
        if err_resp is not None:
            return err_resp
        msg = f"[{store_id}] 💀 CRASH F2 provocado via Dashboard"
        append_dashboard_log(msg, sender=store_id, kw_hint="CRASH")
        await broadcast_and_record(
            {
                "type": "LOG",
                "node_id": store_id,
                "message": msg,
                "ts": datetime.now().astimezone().isoformat(),
            }
        )
        await broadcast_and_record({"type": "STORE_SNAPSHOT", "store": res["store"]})
        return res
    except Exception as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


@app.post("/api/store/recover/{store_id}")
async def api_recover_store(store_id: str):
    try:
        res, err_resp = await _run_guarded_store_action(store_id, recover_store_sync)
        if err_resp is not None:
            return err_resp
        msg = f"[{store_id}] 🔄 REINTEGRAÇÃO iniciada via Dashboard (catch-up Raft)"
        append_dashboard_log(msg, sender=store_id, kw_hint="STORE")
        await broadcast_and_record(
            {
                "type": "LOG",
                "node_id": store_id,
                "message": msg,
                "ts": datetime.now().astimezone().isoformat(),
            }
        )
        await broadcast_and_record({"type": "STORE_SNAPSHOT", "store": res["store"]})
        return res
    except Exception as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


def recover_all_stores_sync() -> dict:
    snap = poll_stores_sync()
    crashed = [sid for sid, info in snap.get("replicas", {}).items() if not info.get("alive")]
    for sid in crashed:
        recover_store_sync(sid)
    snap = poll_stores_sync()
    return {"status": "recovered_all", "recovered": crashed, "store": snap}


@app.post("/api/store/recover-all")
async def api_recover_all_stores():
    if _recover_all_lock.locked():
        return JSONResponse(
            status_code=429,
            content={"error": "Restauração de réplicas já em andamento; aguarde concluir."},
        )
    try:
        async with _recover_all_lock:
            res = await _run_control(recover_all_stores_sync)
            now_mono = time.monotonic()
            for sid in res.get("recovered", []):
                _store_action_last_mono[sid] = now_mono
        rec_list = res.get("recovered", [])
        msg = (
            f"[STORE] 🔄 Todas as réplicas restauradas: {', '.join(rec_list)}"
            if rec_list
            else "[STORE] Todas as réplicas Raft já estão ativas."
        )
        append_dashboard_log(msg, sender="sistema", kw_hint="STORE")
        await broadcast_and_record(
            {
                "type": "LOG",
                "node_id": "sistema",
                "message": msg,
                "ts": datetime.now().astimezone().isoformat(),
            }
        )
        await broadcast_and_record({"type": "STORE_SNAPSHOT", "store": res["store"]})
        return res
    except Exception as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


@app.post("/api/store/crash-leader")
async def api_crash_leader():
    global _last_leader_crash_mono
    if _crash_leader_lock.locked():
        return JSONResponse(
            status_code=429,
            content={"error": "Queda de líder já em andamento; aguarde a eleição estabilizar."},
        )
    async with _crash_leader_lock:
        if (time.monotonic() - _last_leader_crash_mono) < STORE_ACTION_COOLDOWN_S:
            return JSONResponse(
                status_code=429,
                content={"error": "Queda de líder já em andamento; aguarde a eleição estabilizar."},
            )
        replicas = cluster_state["store"].get("replicas", {})
        leader_id = cluster_state["store"].get("leader_id")
        if not leader_id or not replicas.get(leader_id, {}).get("alive"):
            snap = await _run_control(poll_stores_sync)
            leader_id = snap.get("leader_id")
        if not leader_id:
            return JSONResponse(status_code=409, content={"error": "Nenhum líder Raft ativo no momento."})
        lock = _get_store_action_lock(leader_id)
        if lock.locked() or _recover_all_lock.locked():
            return JSONResponse(
                status_code=429,
                content={"error": f"Ação em {leader_id} já em andamento; aguarde estabilizar."},
            )
        async with lock:
            now_mono = time.monotonic()
            _last_leader_crash_mono = now_mono
            _store_action_last_mono[leader_id] = now_mono
            try:
                res = await _run_control(crash_store_sync, leader_id)
            finally:
                fin_mono = time.monotonic()
                _last_leader_crash_mono = fin_mono
                _store_action_last_mono[leader_id] = fin_mono
        msg = f"[{leader_id}] 👑💀 Líder Raft derrubado via Dashboard (disparando eleição)"
        append_dashboard_log(msg, sender=leader_id, kw_hint="CRASH")
        await broadcast_and_record(
            {
                "type": "LOG",
                "node_id": leader_id,
                "message": msg,
                "ts": datetime.now().astimezone().isoformat(),
            }
        )
        await broadcast_and_record({"type": "STORE_SNAPSHOT", "store": res["store"]})
        return res


@app.post("/api/store/hook")
async def api_arm_store_hook(request: Request):
    body = await request.json()
    snap = await _run_control(poll_stores_sync)
    target_id = body.get("store_id") or snap.get("leader_id")
    if not target_id:
        return JSONResponse(status_code=409, content={"error": "Nenhum líder Raft ativo para armar hook."})
    url = get_store_peers().get(target_id)
    if not url:
        return JSONResponse(status_code=404, content={"error": f"Store {target_id} não encontrado."})

    payload = {
        "action": "set_hook",
        "hook": body.get("hook", "after_commit_before_reply"),
        "mode": body.get("mode", "crash"),
        "pause_ms": int(body.get("pause_ms", 5000)),
        "replicate_to_n": int(body.get("replicate_to_n", 0)),
        "trigger_after": int(body.get("trigger_after", 1)),
    }
    resp = await _run_control(_send_sync_request, f"{url}/admin/fault", json.dumps(payload).encode("utf-8"), 3.0)
    new_snap = await _run_control(poll_stores_sync)
    msg = f"[{target_id}] 🪝 Hook F2 armado: {payload['hook']} (mode={payload['mode']}, rep_n={payload['replicate_to_n']})"
    append_dashboard_log(msg, sender=target_id, kw_hint="STORE")
    await broadcast_and_record(
        {
            "type": "LOG",
            "node_id": target_id,
            "message": msg,
            "ts": datetime.now().astimezone().isoformat(),
        }
    )
    await broadcast_and_record({"type": "STORE_SNAPSHOT", "store": new_snap})
    return {"status": "ok", "target": target_id, "hook_response": resp, "store": new_snap}


@app.post("/api/store/clear-hooks")
async def api_clear_hooks():
    body = json.dumps({"action": "clear_hooks"}).encode("utf-8")
    targets = [(f"{url}/admin/fault", body) for url in get_store_peers().values()]
    await _run_control(_parallel_post_best_effort, targets, 1.5)
    snap = await _run_control(poll_stores_sync)
    await broadcast_and_record({"type": "STORE_SNAPSHOT", "store": snap})
    return {"status": "ok", "store": snap}


@app.post("/api/store/test-fencing")
async def api_test_fencing():
    snap = await _run_control(poll_stores_sync)
    max_fence = int(snap.get("max_fencing_token", 0))
    node1_url = resolve_node_url("node1")

    # Garante que exista ao menos um token >= 2 antes de simular escrita atrasada com token antigo
    ts_base = int(time.time() * 1000)
    if max_fence < 2:
        for seq_i in range(2 - max_fence):
            seed_req = f"fencing-seed-{ts_base}-{seq_i}"
            t0 = time.monotonic()
            seed_resp = await asyncio.to_thread(
                _send_sync_request,
                f"{node1_url}/client/request",
                json.dumps({"resource": "R", "request_id": seed_req, "client_id": "dashboard"}).encode("utf-8"),
                10.0,
            )
            seed_lat = round((time.monotonic() - t0) * 1000.0, 2)
            if seed_resp.get("status") == "COMMITTED":
                await asyncio.to_thread(
                    _send_observer_audit_sync,
                    {
                        "event": "FINAL",
                        "client_id": "dashboard",
                        "request_id": seed_req,
                        "seq": seq_i + 1,
                        "outcome": "COMMITTED",
                        "attempts": 1,
                        "latency_ms": seed_lat,
                        "fencing_token": seed_resp.get("fencing_token"),
                        "store_leader": seed_resp.get("store_leader"),
                        "term": seed_resp.get("term"),
                        "log_index": seed_resp.get("log_index"),
                        "r_value": seed_resp.get("r_value"),
                    },
                )
        snap = await asyncio.to_thread(poll_stores_sync)
        max_fence = int(snap.get("max_fencing_token", 2))

    stale_token = max(1, max_fence - 1)
    req_id = f"stale-f1-{ts_base}"
    t_stale = time.monotonic()
    resp = await asyncio.to_thread(
        _send_sync_request,
        f"{node1_url}/client/request",
        json.dumps(
            {
                "resource": "R",
                "request_id": req_id,
                "client_id": "fencing-test",
                "override_fencing_token": stale_token,
            }
        ).encode("utf-8"),
        10.0,
    )
    stale_lat = round((time.monotonic() - t_stale) * 1000.0, 2)
    stale_outcome = (
        "STALE_FENCING_TOKEN"
        if resp.get("status") == "STALE_FENCING_TOKEN" or resp.get("_http_code") == 409
        else resp.get("status", "UNKNOWN")
    )
    await asyncio.to_thread(
        _send_observer_audit_sync,
        {
            "event": "FINAL",
            "client_id": "fencing-test",
            "request_id": req_id,
            "seq": 1,
            "outcome": stale_outcome,
            "attempts": 1,
            "latency_ms": stale_lat,
            "reason": resp.get("reason", stale_outcome),
        },
    )
    new_snap = await _run_control(poll_stores_sync)
    msg = f"[node1] 🛡️ Teste Fencing F1 (req={req_id}, token={stale_token} < max={max_fence}) -> {resp.get('status')}"
    append_dashboard_log(msg, sender="node1", kw_hint="FENCING")
    await broadcast_and_record(
        {
            "type": "LOG",
            "node_id": "node1",
            "message": msg,
            "ts": datetime.now().astimezone().isoformat(),
        }
    )
    await broadcast_and_record(
        {
            "type": "WRITE_OUTCOME",
            "node_id": "node1",
            "request_id": req_id,
            "outcome": stale_outcome,
            "fencing_token": stale_token,
            "max_fencing_token": max_fence,
            "store_leader": new_snap.get("leader_id"),
            "reason": resp.get("reason", stale_outcome),
            "latency_ms": stale_lat,
            "ts": datetime.now().astimezone().isoformat(),
        }
    )
    await broadcast_and_record({"type": "STORE_SNAPSHOT", "store": new_snap})
    return {"status": "ok", "stale_token": stale_token, "max_fence": max_fence, "response": resp, "store": new_snap}


@app.get("/api/verifier")
async def api_run_verifier():
    obs_url = get_observer_url()
    store_urls = list(get_store_peers().values())
    report = await _run_control(
        tp3_verifier.collect_and_verify,
        obs_url,
        store_urls,
        0.5,
        False,
    )
    cluster_state["store"]["last_verifier"] = report
    ev = {"type": "VERIFIER_REPORT", "report": report}
    await broadcast_and_record(ev)
    return report


# ---------------------------------------------------------------------------
# Endpoints de Carga e Reset
# ---------------------------------------------------------------------------
@app.post("/api/workload/start")
async def start_workload(request: Request):
    global workload_tasks, workload_status, workload_generation
    if workload_status["running"]:
        return JSONResponse(status_code=400, content={"error": "Um teste já está em execução."})

    body = await request.json()
    scenario = body.get("scenario", "normal")
    scale = FIXED_SYNC_NODES
    num_reqs = int(body.get("num_requests", 5))
    nodes = [f"node{i}" for i in range(1, FIXED_SYNC_NODES + 1)]
    run_tag = _next_workload_run_tag()

    workload_generation += 1
    gen = workload_generation
    workload_tasks.clear()
    workload_status["running"] = True
    workload_status["scenario"] = scenario
    workload_status["completed"] = 0
    workload_status["unknown"] = 0
    workload_status["fencing_blocked"] = 0

    if scenario == "step":
        targets = body.get("nodes") or [body.get("node_id", "node1")]
        workload_status["total"] = len(targets)
        workload_status["message"] = f"Executando escrita: {', '.join(targets)}"
        for target in targets:
            workload_tasks.append(
                asyncio.create_task(run_node_workload(target, f"write-{run_tag}-{target}", 1, 0, 0, gen=gen))
            )
    elif scenario == "disabled":
        await _run_control(set_nodes_sync_enabled, nodes, False)
        workload_status["total"] = len(nodes) * num_reqs
        workload_status["message"] = f"⚠️ Prova de Instrumentação (Sync OFF, {len(nodes)} nós, {num_reqs} reqs/nó)"
        for n in nodes:
            workload_tasks.append(asyncio.create_task(run_node_workload(n, f"disabled-{run_tag}-{n}", num_reqs, 0.0, 0.0, gen=gen)))
    elif scenario == "contention":
        workload_status["total"] = len(nodes) * num_reqs
        workload_status["message"] = f"Alta Contenção ({len(nodes)} nós, {num_reqs} reqs/nó, sleep=0s)"
        for n in nodes:
            workload_tasks.append(asyncio.create_task(run_node_workload(n, f"contention-{run_tag}-{n}", num_reqs, 0.0, 0.05, gen=gen)))
    elif scenario == "skewed":
        workload_status["total"] = len(nodes) * num_reqs
        workload_status["message"] = f"Carga Desigual / Localidade ({len(nodes)} nós)"
        for n in nodes:
            if n in ["node1", "node2"]:
                workload_tasks.append(asyncio.create_task(run_node_workload(n, f"skewed-{run_tag}-{n}", num_reqs, 0.1, 0.3, gen=gen)))
            else:
                workload_tasks.append(asyncio.create_task(run_node_workload(n, f"skewed-{run_tag}-{n}", num_reqs, 2.0, 4.0, gen=gen)))
    else:
        workload_status["total"] = len(nodes) * num_reqs
        workload_status["message"] = f"Carga Normal ({len(nodes)} nós, {num_reqs} reqs/nó, 0.4–1.4s)"
        for n in nodes:
            workload_tasks.append(asyncio.create_task(run_node_workload(n, f"normal-{run_tag}-{n}", num_reqs, 0.4, 1.4, gen=gen)))

    await manager.broadcast({"type": "WORKLOAD_START", "status": workload_status})

    async def _monitor_completion(expected_gen: int, run_scenario: str, run_nodes: list[str]):
        try:
            await asyncio.gather(*list(workload_tasks), return_exceptions=True)
        except asyncio.CancelledError:
            pass
        finally:
            if workload_generation == expected_gen:
                if run_scenario == "disabled":
                    await _run_control(set_nodes_sync_enabled, run_nodes, True)
                workload_status["running"] = False
                if run_scenario == "step":
                    if workload_status["completed"] == 0 and workload_status["unknown"] > 0:
                        workload_status["message"] = (
                            "Escrita bloqueada em modo CP (UNKNOWN — sem quórum Raft). Token Sync liberado sem deadlock."
                        )
                    elif workload_status["completed"] > 0:
                        workload_status["message"] = "Escrita confirmada (COMMITTED no Raft)."
                    else:
                        workload_status["message"] = "Escrita única finalizada."
                else:
                    workload_status["message"] = f"Teste '{run_scenario}' finalizado."
                await manager.broadcast({"type": "WORKLOAD_DONE", "status": workload_status})
                if run_scenario != "step":
                    try:
                        snap = await _run_control(poll_stores_sync)
                        replicas = snap.get("replicas", {})
                        alive = sum(1 for r in replicas.values() if r.get("alive"))
                        majority = (max(len(replicas), 3) // 2) + 1
                        if alive >= majority:
                            report = await _run_control(
                                tp3_verifier.collect_and_verify,
                                get_observer_url(),
                                list(get_store_peers().values()),
                                0.5,
                                False,
                            )
                            cluster_state["store"]["last_verifier"] = report
                            await broadcast_and_record({"type": "VERIFIER_REPORT", "report": report})
                    except Exception:
                        pass

    asyncio.create_task(_monitor_completion(gen, scenario, nodes))
    return {"status": "started", "scenario": scenario, "scale": scale, "total": workload_status["total"]}


@app.post("/api/workload/stop")
async def stop_workload():
    global workload_generation
    workload_generation += 1
    prev_scenario = workload_status.get("scenario")
    workload_status["running"] = False
    for t in list(workload_tasks):
        t.cancel()
    workload_tasks.clear()
    nodes = [f"node{i}" for i in range(1, FIXED_SYNC_NODES + 1)]
    if prev_scenario == "disabled":
        await _run_control(set_nodes_sync_enabled, nodes, True)
    await _run_control(clear_nodes_dashboard_queues_sync, nodes)
    workload_status["message"] = "Teste abortado pelo usuário."
    await manager.broadcast({"type": "WORKLOAD_DONE", "status": workload_status})
    return {"status": "stopped"}


@app.get("/api/workload/status")
async def get_workload_status():
    return workload_status


@app.post("/api/reset")
async def reset_metrics():
    global cluster_state, workload_run_seq, workload_generation
    workload_generation += 1
    workload_status["running"] = False
    workload_status["completed"] = 0
    workload_status["total"] = 0
    workload_status["unknown"] = 0
    workload_status["fencing_blocked"] = 0
    workload_status["message"] = "Pronto"
    for t in list(workload_tasks):
        t.cancel()
    workload_tasks.clear()
    snap = await _run_control(poll_stores_sync)
    if any(not info.get("alive") for info in snap.get("replicas", {}).values()):
        await _run_control(recover_all_stores_sync)
    active_nodes = [f"node{i}" for i in range(1, FIXED_SYNC_NODES + 1)]
    await _run_control(set_nodes_sync_enabled, active_nodes, True)
    await _run_control(reset_nodes_and_observer, FIXED_SYNC_NODES)
    await _run_control(reset_all_stores)
    workload_run_seq = 0
    await asyncio.sleep(0.9)
    _replica_dedup_prev.clear()
    _replica_fencing_prev.clear()
    _cs_begin_mono.clear()
    _full_wal_cache.clear()
    _store_action_last_mono.clear()
    cluster_state["store"]["dedup_hits"] = 0
    cluster_state["store"]["fencing_rejections"] = 0
    cluster_state["store"]["max_fencing_token"] = 0
    await _run_control(poll_stores_sync)

    cluster_state["metrics"] = {
        "total_messages": 0,
        "sync_messages": 0,
        "cs_entries": 0,
        "overlap_count": 0,
        "node_wait_times": {},
        "cs_durations_ms": [],
        "cs_timestamps": [],
    }
    cluster_state["recent_logs"] = []
    cluster_state["recent_timeline"] = []
    cluster_state["topology"]["next_queues"] = {}
    cluster_state["topology"]["in_cs"] = []
    cluster_state["topology"]["token_holder"] = "node1"
    cluster_state["topology"]["known_nodes"] = [f"node{i}" for i in range(1, FIXED_SYNC_NODES + 1)]
    cluster_state["topology"]["edges"] = {f"node{i}": "node1" for i in range(2, FIXED_SYNC_NODES + 1)}
    cluster_state["store"]["last_verifier"] = None
    await manager.broadcast({"type": "RESET", "state": cluster_state, "workload": workload_status})
    return {"status": "ok", "state": cluster_state}


# ---------------------------------------------------------------------------
# Endpoints de Gravação e Replay
# ---------------------------------------------------------------------------
@app.post("/replay/start-recording")
async def start_recording(request: Request):
    global recording_buffer, is_recording, recording_meta
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    name = body.get("name") or f"Sessão {datetime.now().strftime('%d/%m %H:%M:%S')}"
    recording_meta = {
        "name": name,
        "started_at": datetime.now().astimezone().isoformat(),
        "initial_state": json.loads(json.dumps(cluster_state)),
    }
    recording_buffer = []
    is_recording = True
    return {"status": "Gravação iniciada.", "name": name}


@app.post("/replay/stop-recording")
async def stop_recording():
    global is_recording
    if not is_recording:
        return {"status": "Nenhuma gravação ativa."}
    is_recording = False
    session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    session_data = {
        "id": session_id,
        "name": recording_meta.get("name", session_id),
        "started_at": recording_meta.get("started_at"),
        "stopped_at": datetime.now().astimezone().isoformat(),
        "events_count": len(recording_buffer),
        "initial_state": recording_meta.get("initial_state", {}),
        "events": recording_buffer,
    }
    path = f"{SESSIONS_DIR}/{session_id}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(session_data, f, indent=2, ensure_ascii=False)
    return {
        "status": "Sessão salva com sucesso!",
        "session_id": session_id,
        "name": session_data["name"],
        "events": len(recording_buffer),
    }


@app.get("/replay/sessions")
async def list_sessions():
    sessions = []
    for fname in sorted(os.listdir(SESSIONS_DIR), reverse=True):
        if fname.endswith(".json"):
            sid = fname.replace(".json", "")
            path = os.path.join(SESSIONS_DIR, fname)
            try:
                with open(path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    if isinstance(data, dict) and "events" in data:
                        sessions.append(
                            {
                                "id": sid,
                                "name": data.get("name", sid),
                                "date": data.get("started_at", ""),
                                "events_count": data.get("events_count", len(data["events"])),
                            }
                        )
                    elif isinstance(data, list):
                        sessions.append({"id": sid, "name": sid, "date": "", "events_count": len(data)})
            except Exception:
                sessions.append({"id": sid, "name": sid, "date": "", "events_count": 0})
    return {"sessions": sessions}


@app.get("/replay/sessions/{session_id}")
async def get_session(session_id: str):
    path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
    if not os.path.exists(path):
        return JSONResponse(status_code=404, content={"error": "Sessão não encontrada."})
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    return data


@app.delete("/replay/sessions/{session_id}")
async def delete_session(session_id: str):
    path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
    if os.path.exists(path):
        os.remove(path)
        return {"status": "Sessão removida."}
    return JSONResponse(status_code=404, content={"error": "Sessão não encontrada."})


@app.post("/replay/upload")
async def upload_session(request: Request):
    body = await request.json()
    session_id = body.get("id") or datetime.now().strftime("%Y%m%d_%H%M%S_import")
    path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(body, f, indent=2, ensure_ascii=False)
    return {"status": "ok", "id": session_id}


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8080"))
    uvicorn.run(app, host="0.0.0.0", port=port)
