"""
dashboard/server.py — Dashboard Web do Cluster Sync (Naimi–Tréhel) + Cluster Store (Raft TP3)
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
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

ROOT_DIR = str(Path(__file__).resolve().parent.parent)
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

import verifier as tp3_verifier

SESSIONS_DIR = "dashboard/sessions"
os.makedirs(SESSIONS_DIR, exist_ok=True)

current_scale = 5


def parse_store_peers_map() -> dict[str, str]:
    raw = os.environ.get(
        "STORE_PEERS",
        "store1=http://store1:7000,store2=http://store2:7000,store3=http://store3:7000",
    )
    in_docker = bool(os.environ.get("RUNNING_IN_DOCKER") or os.path.exists("/.dockerenv"))
    mapping: dict[str, str] = {}
    for idx, item in enumerate([x.strip() for x in raw.split(",") if x.strip()], start=1):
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
    return mapping


def get_store_peers() -> dict[str, str]:
    return parse_store_peers_map()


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
    return str(Path(__file__).resolve().parent.parent)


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


def get_swarm_node_services() -> dict[int, str]:
    return get_swarm_services_by_prefix("node", 10)


def set_cluster_scale_containers(scale: int):
    if is_docker_swarm():
        swarm_services = get_swarm_node_services()
        targets = [swarm_services[i] for i in range(6, 11) if i in swarm_services]
        if targets:
            rep = 1 if scale == 10 else 0
            scale_args = " ".join([f"{svc}={rep}" for svc in targets])
            subprocess.run(
                f"docker service scale -d {scale_args}",
                shell=True,
                capture_output=True,
                text=True,
                timeout=10,
            )
    else:
        host_project_dir = get_host_project_dir()
        compose_f1 = "/app/docker-compose.yml" if os.path.exists("/app/docker-compose.yml") else "docker-compose.yml"
        compose_f2 = "/app/docker-compose.ten-nodes.yml" if os.path.exists("/app/docker-compose.ten-nodes.yml") else "docker-compose.ten-nodes.yml"
        proj_dir_arg = f"--project-directory {host_project_dir}" if host_project_dir else ""
        proj_name = get_docker_project_name()
        proj_name_arg = f"-p {proj_name}" if proj_name else ""

        if scale == 10:
            cmd = f"docker compose {proj_name_arg} -f {compose_f1} -f {compose_f2} {proj_dir_arg} up -d node6 node7 node8 node9 node10"
        else:
            cmd = f"docker compose {proj_name_arg} -f {compose_f1} -f {compose_f2} {proj_dir_arg} stop -t 1 node6 node7 node8 node9 node10"
        subprocess.run(cmd, shell=True, capture_output=True, text=True)

    if scale == 10:
        for i in range(6, 11):
            url = resolve_node_url(f"node{i}")
            for _ in range(20):
                try:
                    req = urllib.request.Request(f"{url}/status", headers={"Accept": "application/json"})
                    with urllib.request.urlopen(req, timeout=1) as resp:
                        if resp.status == 200:
                            break
                except Exception:
                    time.sleep(0.2)


def sync_cluster_topology_scale(scale: int):
    global cluster_state
    if scale == 10:
        cluster_state["topology"]["known_nodes"] = [f"node{i}" for i in range(1, 11)]
        for i in range(6, 11):
            n_id = f"node{i}"
            if n_id not in cluster_state["topology"]["edges"]:
                cluster_state["topology"]["edges"][n_id] = "node1"
    else:
        cluster_state["topology"]["known_nodes"] = [f"node{i}" for i in range(1, 6)]
        for i in range(6, 11):
            n_id = f"node{i}"
            cluster_state["topology"]["edges"].pop(n_id, None)
            cluster_state["topology"]["next_queues"].pop(n_id, None)
            cluster_state["metrics"]["node_wait_times"].pop(n_id, None)
        for i in range(1, 6):
            n_id = f"node{i}"
            f = cluster_state["topology"]["edges"].get(n_id)
            if f and f in [f"node{k}" for k in range(6, 11)]:
                cluster_state["topology"]["edges"][n_id] = "node1" if n_id != "node1" else None
        if cluster_state["topology"]["token_holder"] in [f"node{k}" for k in range(6, 11)]:
            cluster_state["topology"]["token_holder"] = "node1"
    reset_nodes_and_observer(scale)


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
    for node_id in nodes:
        url = resolve_node_url(node_id)
        try:
            _send_sync_request(f"{url}/reset", b"{}", timeout=2.0)
        except Exception:
            pass
    obs_url = get_observer_url()
    try:
        _send_sync_request(f"{obs_url}/reset", b"{}", timeout=2.0)
    except Exception:
        pass


def reset_all_stores():
    for sid, url in get_store_peers().items():
        try:
            _send_sync_request(f"{url}/admin/fault", json.dumps({"action": "reset"}).encode("utf-8"), timeout=2.0)
        except Exception:
            pass


def set_nodes_sync_enabled(nodes: list, enabled: bool):
    for node_id in nodes:
        url = resolve_node_url(node_id)
        try:
            body = json.dumps({"enabled": enabled}).encode("utf-8")
            _send_sync_request(f"{url}/sync/set", body, timeout=2.0)
        except Exception as e:
            print(f"[WARN] Failed to set sync on {node_id}: {e}", flush=True)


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
        "cs_entries": 0,
        "overlap_count": 0,
        "node_wait_times": {},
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


def append_dashboard_log(msg: str, sender: str = "sistema", kw_hint: str | None = None):
    ts = datetime.now().astimezone().isoformat()
    cluster_state["recent_logs"].insert(0, {"ts": ts, "msg": msg, "sender": sender})
    if len(cluster_state["recent_logs"]) > 100:
        cluster_state["recent_logs"].pop()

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
        if ev == "END":
            cluster_state["metrics"]["cs_entries"] += 1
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
    cluster_state["store"]["term"] = int(best.get("term", 0)) if best else 0
    cluster_state["store"]["r_counter"] = int(best.get("counter", 0)) if best else 0
    cluster_state["store"]["recent_history"] = list(best.get("recent_history", [])) if best else []
    cluster_state["store"]["dedup_hits"] = sum(int(r.get("dedup_hits", 0)) for r in alive)
    cluster_state["store"]["fencing_rejections"] = sum(int(r.get("fencing_rejections", 0)) for r in alive)
    cluster_state["store"]["max_fencing_token"] = max((int(r.get("max_fencing_token", 0)) for r in alive), default=0)

    sigs = {
        (int(r.get("counter", 0)), int(r.get("commit_index", 0)), int(r.get("last_applied", 0)))
        for r in alive
    }
    cluster_state["store"]["converged"] = len(alive) > 0 and len(sigs) == 1


def poll_stores_sync() -> dict:
    peers = get_store_peers()
    new_replicas = {}
    for sid, url in peers.items():
        st = _get_json_sync(f"{url}/store/status", timeout=0.6)
        if st:
            new_replicas[sid] = {**st, "alive": True}
        else:
            prev = cluster_state["store"]["replicas"].get(sid, {})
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
                "active_hooks": [],
                "alive": False,
            }
    cluster_state["store"]["replicas"] = new_replicas
    _recompute_store_summary()
    return json.loads(json.dumps(cluster_state["store"]))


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


_poller_task: asyncio.Task | None = None


async def _store_poller_loop():
    last_sig = None
    while True:
        try:
            snapshot = await asyncio.to_thread(poll_stores_sync)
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
                        )
                        for k, v in snapshot.get("replicas", {}).items()
                    },
                },
                sort_keys=True,
            )
            if sig != last_sig:
                last_sig = sig
                ev = {"type": "STORE_SNAPSHOT", "store": snapshot}
                await manager.broadcast(ev)
                record_event(ev)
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
app.mount("/static", StaticFiles(directory="dashboard/static"), name="static")


# ---------------------------------------------------------------------------
# Orquestrador de Carga
# ---------------------------------------------------------------------------
workload_tasks: list[asyncio.Task] = []
workload_status: dict = {
    "running": False,
    "scenario": None,
    "completed": 0,
    "total": 0,
    "message": "Nenhum teste em execução.",
}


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


async def run_node_workload(node_id: str, client_id: str, num_requests: int, min_sleep: float, max_sleep: float):
    target_url = resolve_node_url(node_id)
    for seq in range(1, num_requests + 1):
        if not workload_status["running"]:
            break
        req_id = f"{client_id}-{seq:03d}"
        body = json.dumps({"resource": "R", "request_id": req_id, "client_id": client_id}).encode("utf-8")
        req_start = time.monotonic()
        final_sent = False
        last_reason = "WORKLOAD_STOPPED"
        attempts_made = 0

        for attempt in range(1, 5):
            if not workload_status["running"]:
                break
            attempts_made = attempt
            att_start = time.monotonic()
            resp: dict = {}
            outcome = "UNKNOWN"
            http_code = 0
            try:
                resp = await asyncio.to_thread(_send_sync_request, f"{target_url}/client/request", body, 12.0)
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
                workload_status["completed"] += 1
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
                break

            await asyncio.sleep(0.5)

        if not final_sent and attempts_made > 0:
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

        if seq < num_requests and max_sleep > 0 and workload_status["running"]:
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
    await manager.broadcast(payload)
    record_event(payload)
    return {"status": "ok"}


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    await asyncio.to_thread(poll_stores_sync)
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
                await asyncio.to_thread(poll_stores_sync)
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
    with open("dashboard/static/index.html", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.post("/api/cluster/scale")
async def change_scale(request: Request):
    global current_scale
    body = await request.json()
    scale = int(body.get("scale", 5))
    if scale not in [5, 10]:
        return JSONResponse(status_code=400, content={"error": "Escala inválida (use 5 ou 10)"})
    try:
        current_scale = scale
        await asyncio.to_thread(set_cluster_scale_containers, scale)
        sync_cluster_topology_scale(scale)
        await manager.broadcast({"type": "SCALE_CHANGED", "scale": scale, "state": cluster_state})
        return {"status": "ok", "scale": scale, "state": cluster_state}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e), "scale": current_scale})


# ---------------------------------------------------------------------------
# Endpoints de Controle de Falhas F2 & Verificador (TP3)
# ---------------------------------------------------------------------------
def _docker_container_name_for_store(store_id: str) -> str | None:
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
    try:
        _send_sync_request(f"{url}/admin/fault", json.dumps({"action": "crash"}).encode("utf-8"), timeout=2.0)
    except Exception:
        cname = _docker_container_name_for_store(store_id)
        if cname:
            subprocess.run(["docker", "kill", cname], capture_output=True, text=True, timeout=5)
    time.sleep(0.15)
    snap = poll_stores_sync()
    return {"status": "crashed", "store_id": store_id, "store": snap}


def recover_store_sync(store_id: str) -> dict:
    if is_docker_swarm():
        svcs = get_swarm_services_by_prefix("store", 5)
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
            subprocess.run(f"docker compose {proj_arg} -f {f1} {dir_arg} start {store_id}", shell=True, capture_output=True, text=True, timeout=10)

    url = get_store_peers().get(store_id)
    if url:
        for _ in range(25):
            if _get_json_sync(f"{url}/store/status", timeout=0.5):
                break
            time.sleep(0.2)
    snap = poll_stores_sync()
    return {"status": "recovered", "store_id": store_id, "store": snap}


@app.post("/api/store/crash/{store_id}")
async def api_crash_store(store_id: str):
    try:
        res = await asyncio.to_thread(crash_store_sync, store_id)
        msg = f"[{store_id}] 💀 CRASH F2 provocado via Dashboard"
        append_dashboard_log(msg, sender=store_id, kw_hint="CRASH")
        await manager.broadcast({"type": "LOG", "node_id": store_id, "message": msg})
        await manager.broadcast({"type": "STORE_SNAPSHOT", "store": res["store"]})
        return res
    except Exception as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


@app.post("/api/store/recover/{store_id}")
async def api_recover_store(store_id: str):
    try:
        res = await asyncio.to_thread(recover_store_sync, store_id)
        msg = f"[{store_id}] 🔄 REINTEGRAÇÃO iniciada via Dashboard (catch-up Raft)"
        append_dashboard_log(msg, sender=store_id, kw_hint="STORE")
        await manager.broadcast({"type": "LOG", "node_id": store_id, "message": msg})
        await manager.broadcast({"type": "STORE_SNAPSHOT", "store": res["store"]})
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
    try:
        res = await asyncio.to_thread(recover_all_stores_sync)
        rec_list = res.get("recovered", [])
        msg = (
            f"[STORE] 🔄 Todas as réplicas restauradas: {', '.join(rec_list)}"
            if rec_list
            else "[STORE] Todas as réplicas Raft já estão ativas."
        )
        append_dashboard_log(msg, sender="sistema", kw_hint="STORE")
        await manager.broadcast({"type": "LOG", "node_id": "sistema", "message": msg})
        await manager.broadcast({"type": "STORE_SNAPSHOT", "store": res["store"]})
        return res
    except Exception as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


@app.post("/api/store/crash-leader")
async def api_crash_leader():
    snap = await asyncio.to_thread(poll_stores_sync)
    leader_id = snap.get("leader_id")
    if not leader_id:
        return JSONResponse(status_code=409, content={"error": "Nenhum líder Raft ativo no momento."})
    res = await asyncio.to_thread(crash_store_sync, leader_id)
    msg = f"[{leader_id}] 👑💀 Líder Raft derrubado via Dashboard (disparando eleição)"
    append_dashboard_log(msg, sender=leader_id, kw_hint="CRASH")
    await manager.broadcast({"type": "LOG", "node_id": leader_id, "message": msg})
    await manager.broadcast({"type": "STORE_SNAPSHOT", "store": res["store"]})
    return res


@app.post("/api/store/hook")
async def api_arm_store_hook(request: Request):
    body = await request.json()
    snap = await asyncio.to_thread(poll_stores_sync)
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
    resp = await asyncio.to_thread(_send_sync_request, f"{url}/admin/fault", json.dumps(payload).encode("utf-8"), 3.0)
    new_snap = await asyncio.to_thread(poll_stores_sync)
    msg = f"[{target_id}] 🪝 Hook F2 armado: {payload['hook']} (mode={payload['mode']}, rep_n={payload['replicate_to_n']})"
    append_dashboard_log(msg, sender=target_id, kw_hint="STORE")
    await manager.broadcast({"type": "LOG", "node_id": target_id, "message": msg})
    await manager.broadcast({"type": "STORE_SNAPSHOT", "store": new_snap})
    return {"status": "ok", "target": target_id, "hook_response": resp, "store": new_snap}


@app.post("/api/store/clear-hooks")
async def api_clear_hooks():
    for sid, url in get_store_peers().items():
        try:
            await asyncio.to_thread(_send_sync_request, f"{url}/admin/fault", json.dumps({"action": "clear_hooks"}).encode("utf-8"), 2.0)
        except Exception:
            pass
    snap = await asyncio.to_thread(poll_stores_sync)
    await manager.broadcast({"type": "STORE_SNAPSHOT", "store": snap})
    return {"status": "ok", "store": snap}


@app.post("/api/store/test-fencing")
async def api_test_fencing():
    snap = await asyncio.to_thread(poll_stores_sync)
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
    new_snap = await asyncio.to_thread(poll_stores_sync)
    msg = f"[node1] 🛡️ Teste Fencing F1 (req={req_id}, token={stale_token} < max={max_fence}) -> {resp.get('status')}"
    append_dashboard_log(msg, sender="node1", kw_hint="FENCING")
    await manager.broadcast({"type": "LOG", "node_id": "node1", "message": msg})
    await manager.broadcast({"type": "STORE_SNAPSHOT", "store": new_snap})
    return {"status": "ok", "stale_token": stale_token, "max_fence": max_fence, "response": resp, "store": new_snap}


@app.get("/api/verifier")
async def api_run_verifier():
    obs_url = get_observer_url()
    store_urls = list(get_store_peers().values())
    report = await asyncio.to_thread(
        tp3_verifier.collect_and_verify,
        obs_url,
        store_urls,
        0.5,
        False,
    )
    cluster_state["store"]["last_verifier"] = report
    ev = {"type": "VERIFIER_REPORT", "report": report}
    await manager.broadcast(ev)
    record_event(ev)
    return report


# ---------------------------------------------------------------------------
# Endpoints de Carga e Reset
# ---------------------------------------------------------------------------
@app.post("/api/workload/start")
async def start_workload(request: Request):
    global workload_tasks, workload_status, current_scale
    if workload_status["running"]:
        return JSONResponse(status_code=400, content={"error": "Um teste já está em execução."})

    body = await request.json()
    scenario = body.get("scenario", "normal")
    scale = int(body.get("scale", current_scale))
    num_reqs = int(body.get("num_requests", 5))

    if scale != current_scale:
        current_scale = scale
        await asyncio.to_thread(set_cluster_scale_containers, scale)
        sync_cluster_topology_scale(scale)

    nodes = [f"node{i}" for i in range(1, scale + 1)]
    workload_tasks.clear()
    workload_status["running"] = True
    workload_status["scenario"] = scenario
    workload_status["completed"] = 0

    if scenario == "step":
        targets = body.get("nodes") or [body.get("node_id", "node1")]
        workload_status["total"] = len(targets)
        workload_status["message"] = f"Executando passo: {', '.join(targets)}"
        for target in targets:
            workload_tasks.append(
                asyncio.create_task(run_node_workload(target, f"demo-{target}-{int(time.time()) % 1000}", 1, 0, 0))
            )
    elif scenario == "disabled":
        await asyncio.to_thread(set_nodes_sync_enabled, nodes, False)
        workload_status["total"] = len(nodes) * num_reqs
        workload_status["message"] = f"⚠️ Prova de Instrumentação (Sync OFF, {len(nodes)} nós, {num_reqs} reqs/nó)"
        for n in nodes:
            workload_tasks.append(asyncio.create_task(run_node_workload(n, f"disabled-{n}", num_reqs, 0.0, 0.0)))
    elif scenario == "contention":
        workload_status["total"] = len(nodes) * num_reqs
        workload_status["message"] = f"Alta Contenção ({len(nodes)} nós, {num_reqs} reqs/nó, sleep=0s)"
        for n in nodes:
            workload_tasks.append(asyncio.create_task(run_node_workload(n, f"contention-{n}", num_reqs, 0.0, 0.05)))
    elif scenario == "skewed":
        workload_status["total"] = len(nodes) * num_reqs
        workload_status["message"] = f"Carga Desigual / Localidade ({len(nodes)} nós)"
        for n in nodes:
            if n in ["node1", "node2"]:
                workload_tasks.append(asyncio.create_task(run_node_workload(n, f"skewed-{n}", num_reqs, 0.1, 0.3)))
            else:
                workload_tasks.append(asyncio.create_task(run_node_workload(n, f"skewed-{n}", num_reqs, 2.0, 4.0)))
    else:
        workload_status["total"] = len(nodes) * num_reqs
        workload_status["message"] = f"Carga Normal ({len(nodes)} nós, {num_reqs} reqs/nó, sleep=1–5s)"
        for n in nodes:
            workload_tasks.append(asyncio.create_task(run_node_workload(n, f"normal-{n}", num_reqs, 1.0, 5.0)))

    await manager.broadcast({"type": "WORKLOAD_START", "status": workload_status})

    async def _monitor_completion():
        try:
            await asyncio.gather(*workload_tasks)
        except asyncio.CancelledError:
            pass
        finally:
            if scenario == "disabled":
                await asyncio.to_thread(set_nodes_sync_enabled, nodes, True)
            workload_status["running"] = False
            workload_status["message"] = f"Teste '{scenario}' finalizado."
            await manager.broadcast({"type": "WORKLOAD_DONE", "status": workload_status})

    asyncio.create_task(_monitor_completion())
    return {"status": "started", "scenario": scenario, "scale": scale, "total": workload_status["total"]}


@app.post("/api/workload/stop")
async def stop_workload():
    workload_status["running"] = False
    for t in workload_tasks:
        t.cancel()
    workload_tasks.clear()
    nodes = [f"node{i}" for i in range(1, current_scale + 1)]
    await asyncio.to_thread(set_nodes_sync_enabled, nodes, True)
    workload_status["message"] = "Teste abortado pelo usuário."
    await manager.broadcast({"type": "WORKLOAD_DONE", "status": workload_status})
    return {"status": "stopped"}


@app.get("/api/workload/status")
async def get_workload_status():
    return workload_status


@app.post("/api/reset")
async def reset_metrics():
    global cluster_state
    active_nodes = [f"node{i}" for i in range(1, current_scale + 1)]
    await asyncio.to_thread(set_nodes_sync_enabled, active_nodes, True)
    await asyncio.to_thread(reset_nodes_and_observer, current_scale)
    await asyncio.to_thread(reset_all_stores)
    await asyncio.sleep(0.3)
    await asyncio.to_thread(poll_stores_sync)

    cluster_state["metrics"] = {
        "total_messages": 0,
        "cs_entries": 0,
        "overlap_count": 0,
        "node_wait_times": {},
    }
    cluster_state["recent_logs"] = []
    cluster_state["recent_timeline"] = []
    cluster_state["topology"]["next_queues"] = {}
    cluster_state["topology"]["in_cs"] = []
    cluster_state["topology"]["token_holder"] = "node1"
    cluster_state["topology"]["edges"] = {f"node{i}": "node1" for i in range(2, current_scale + 1)}
    cluster_state["store"]["last_verifier"] = None
    await manager.broadcast({"type": "RESET", "state": cluster_state})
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
