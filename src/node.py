"""
node.py — Nó do Cluster Sync (Algoritmo de Naimi–Tréhel + Integração Cluster Store TP3)
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Mantém integralmente o protocolo distribuído de exclusão mútua de Naimi–Tréhel
(1996) herdado do TP2 (árvore lógica dinâmica com path reversal, fila FIFO
next_queue e canais FIFO par a par), substituindo o sleep simulado da seção
crítica por uma operação real de escrita no Cluster Store Raft (TP3), com:
  - Encaminhamento/redirecionamento transparente para o líder Raft do Store.
  - Token de fencing monotônico propagado junto ao token do Naimi–Tréhel.
  - Tratamento explícito de timeout / erro como UNKNOWN (nunca confirmando
    COMMITTED sem confirmação do critério de quórum do Store).
  - Garantia de liberação do token do Sync via try/finally mesmo em falhas.
"""

import http.client
import json
import os
import queue
import random
import signal
import socket
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ---------------------------------------------------------------------------
# Configuração via variáveis de ambiente (Docker Compose / Swarm)
# ---------------------------------------------------------------------------
NODE_ID = os.environ.get("NODE_ID", "node1")
PORT = int(os.environ.get("PORT", "8000"))

INITIAL_FATHER = os.environ.get("INITIAL_FATHER", "") or None
HAS_TOKEN_INIT = os.environ.get("HAS_TOKEN", "false").lower() == "true"

OBSERVER_URL = os.environ.get("OBSERVER_URL", "http://observer:9000")
DASHBOARD_URL = os.environ.get("DASHBOARD_URL", "http://dashboard:8080")
SYNC_ENABLED = os.environ.get("SYNC_ENABLED", "true").lower() == "true"

# Fallback opcional para modo legado de sleep simulado (TP2)
SIMULATE_CS_SLEEP = os.environ.get("SIMULATE_CS_SLEEP", "false").lower() == "true"
CS_MIN_SLEEP = float(os.environ.get("CS_MIN_SLEEP", "0.2"))
CS_MAX_SLEEP = float(os.environ.get("CS_MAX_SLEEP", "1.0"))

# Endpoints do Cluster Store Raft
STORE_PEERS_RAW = os.environ.get(
    "STORE_PEERS",
    "http://store1:7000,http://store2:7000,http://store3:7000",
)
STORE_PREFERRED_URL = os.environ.get("STORE_PREFERRED_URL", "").strip().rstrip("/")
STORE_WRITE_TIMEOUT = float(os.environ.get("STORE_WRITE_TIMEOUT", "4.5"))
STORE_MAX_REDIRECTS = int(os.environ.get("STORE_MAX_REDIRECTS", "4"))
OBSERVER_NOTIFY_RETRIES = 3
OBSERVER_NOTIFY_TIMEOUT = 1.5
OBSERVER_NOTIFY_BACKOFF = 0.2

PEERS = {f"node{i}": f"http://node{i}:8000" for i in range(1, 11)}


def parse_store_urls(raw: str) -> list[str]:
    urls: list[str] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" in item:
            _, url = item.split("=", 1)
            urls.append(url.strip().rstrip("/"))
        else:
            urls.append(item.rstrip("/"))
    return urls


STORE_URLS = parse_store_urls(STORE_PEERS_RAW)


# ---------------------------------------------------------------------------
# Classe principal: Naimi–Tréhel + cliente do Cluster Store
# ---------------------------------------------------------------------------
class NaimiTrehelNode:
    """Nó do Cluster Sync coordenado por Naimi–Tréhel e conectado ao Cluster Store."""

    def __init__(self):
        self.state_lock = threading.Lock()
        self.client_entry_lock = threading.Lock()

        self.father = INITIAL_FATHER
        self.next_queue: list[str] = []
        self.requesting = False
        self.has_token = HAS_TOKEN_INIT

        # Fencing token estritamente monotônico herdado com a posse do token.
        self.fencing_token = 0

        self.token_event = threading.Event()
        if self.has_token:
            self.token_event.set()

        # Telemetria
        self.protocol_msgs_sent = 0
        self.acquisitions = 0
        self.wait_times_ms: list[float] = []
        self.store_writes_ok = 0
        self.store_writes_unknown = 0
        self.store_redirects = 0
        self.store_leader_hint: str | None = STORE_PREFERRED_URL or (
            STORE_URLS[0] if STORE_URLS else None
        )
        self.store_cooldown_until: dict[str, float] = {}
        self.recent_committed: dict[str, dict] = {}

        # Canais FIFO par a par por peer
        self.send_queues: dict[str, queue.Queue] = {}
        for peer_id in PEERS:
            if peer_id != NODE_ID:
                q: queue.Queue = queue.Queue()
                self.send_queues[peer_id] = q
                threading.Thread(
                    target=self._sender_worker, args=(peer_id, q), daemon=True
                ).start()

        # Fila assíncrona não-bloqueante para o Dashboard Web (política drop-oldest evita lag acumulado)
        self.dashboard_queue: queue.Queue = queue.Queue(maxsize=40)
        if DASHBOARD_URL:
            threading.Thread(target=self._dashboard_worker, daemon=True).start()
            if self.father:
                self.notify_dashboard(
                    "TOPOLOGY", {"edges": [{"from": NODE_ID, "to": self.father}]}
                )
            if self.has_token:
                self.notify_dashboard("TOPOLOGY", {"token_holder": NODE_ID})
            self.notify_dashboard("QUEUE", {"node": NODE_ID, "next_queue": []})

    def _dashboard_worker(self):
        while True:
            payload = self.dashboard_queue.get()
            try:
                body = json.dumps(payload).encode("utf-8")
                req = urllib.request.Request(
                    f"{DASHBOARD_URL}/event",
                    data=body,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=0.4) as resp:
                    resp.read()
            except Exception:
                pass
            finally:
                self.dashboard_queue.task_done()

    def clear_dashboard_queue(self):
        while True:
            try:
                self.dashboard_queue.get_nowait()
                self.dashboard_queue.task_done()
            except queue.Empty:
                break

    def notify_dashboard(self, event_type, payload):
        if not DASHBOARD_URL:
            return
        item = {"type": event_type, "node_id": NODE_ID, **payload}
        try:
            self.dashboard_queue.put_nowait(item)
        except queue.Full:
            try:
                self.dashboard_queue.get_nowait()
                self.dashboard_queue.task_done()
            except queue.Empty:
                pass
            try:
                self.dashboard_queue.put_nowait(item)
            except queue.Full:
                pass

    def _sender_worker(self, target_id, q):
        while True:
            endpoint, payload = q.get()
            url = f"{PEERS[target_id]}{endpoint}"
            body = json.dumps(payload).encode("utf-8")
            while True:
                try:
                    req = urllib.request.Request(
                        url,
                        data=body,
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        resp.read()
                    break
                except Exception:
                    time.sleep(0.05)
            q.task_done()

    def send_async(self, target_id, endpoint, payload):
        self.protocol_msgs_sent += 1
        self.send_queues[target_id].put((endpoint, payload))

    def notify_observer(self, event_type, request_id):
        body = json.dumps(
            {"event": event_type, "node_id": NODE_ID, "request_id": request_id}
        ).encode("utf-8")
        url = f"{OBSERVER_URL}/event"
        for attempt in range(OBSERVER_NOTIFY_RETRIES):
            try:
                req = urllib.request.Request(
                    url,
                    data=body,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=OBSERVER_NOTIFY_TIMEOUT) as resp:
                    resp.read()
                return
            except Exception:
                if attempt + 1 < OBSERVER_NOTIFY_RETRIES:
                    time.sleep(OBSERVER_NOTIFY_BACKOFF)
        print(
            f"[WARN] Falha ao notificar observer ({event_type}) para {request_id}",
            flush=True,
        )

    def log_event(self, stage, request_id, extra=""):
        print(
            f"[{stage:<9}] node={NODE_ID} | req={request_id} | token={self.has_token} "
            f"| fence={self.fencing_token} | father={self.father} | next={self.next_queue} {extra}",
            flush=True,
        )

    # -----------------------------------------------------------------------
    # Primitivas de sincronização: acquire e release
    # -----------------------------------------------------------------------

    def acquire(self, resource, request_id):
        """Solicita e aguarda posse do token Naimi–Tréhel; retorna (tempo_espera_ms, fencing_token)."""
        start_mono = time.monotonic()

        if not SYNC_ENABLED:
            self.log_event("REQUEST", request_id, "(SYNC_DISABLED)")
            self.log_event("ACQUIRE", request_id, "(SYNC_DISABLED)")
            return (time.monotonic() - start_mono) * 1000.0, None

        with self.state_lock:
            self.requesting = True
            self.log_event("REQUEST", request_id)

            if self.father is not None:
                target = self.father
                self.father = None
                self.token_event.clear()
                self.notify_dashboard(
                    "TOPOLOGY", {"edges": [{"from": NODE_ID, "to": None}]}
                )
                self.notify_dashboard(
                    "LOG",
                    {"message": f"[{NODE_ID}] REQUEST {request_id} -> enviado para {target}"},
                )
                self.send_async(
                    target,
                    "/protocol/request",
                    {"requester": NODE_ID, "request_id": request_id},
                )
            else:
                self.token_event.set()
                self.notify_dashboard(
                    "LOG",
                    {
                        "message": f"[{NODE_ID}] REQUEST {request_id} -> posse local do token (0 msgs)"
                    },
                )

        self.token_event.wait()
        wait_ms = (time.monotonic() - start_mono) * 1000.0

        with self.state_lock:
            self.acquisitions += 1
            self.wait_times_ms.append(wait_ms)
            self.fencing_token += 1
            fence_val = self.fencing_token
            self.log_event(
                "ACQUIRE", request_id, f"| wait_ms={wait_ms:.2f} | fence_issued={fence_val}"
            )
        return wait_ms, fence_val

    def release(self, resource, request_id):
        """Libera seção crítica e envia token, fencing_token e dica de líder ao próximo da fila FIFO."""
        if not SYNC_ENABLED:
            self.log_event("RELEASE", request_id, "(SYNC_DISABLED)")
            return

        with self.state_lock:
            self.requesting = False

            if len(self.next_queue) > 0:
                next_node = self.next_queue.pop(0)
                self.has_token = False
                self.token_event.clear()
                self.notify_dashboard(
                    "QUEUE", {"node": NODE_ID, "next_queue": list(self.next_queue)}
                )
                self.notify_dashboard("TOPOLOGY", {"token_holder": next_node})
                self.notify_dashboard(
                    "LOG",
                    {"message": f"[{NODE_ID}] RELEASE -> token enviado para {next_node}"},
                )
                self.log_event(
                    "RELEASE", request_id, f"-> enviando token para {next_node}"
                )
                self.send_async(
                    next_node,
                    "/protocol/token",
                    {
                        "from": NODE_ID,
                        "request_id": request_id,
                        "fencing_token": self.fencing_token,
                        "store_leader_hint": self.store_leader_hint,
                    },
                )
            else:
                self.notify_dashboard(
                    "LOG", {"message": f"[{NODE_ID}] RELEASE -> mantendo token local"}
                )
                self.log_event("RELEASE", request_id, "-> mantendo token local")

    def on_receive_request(self, requester, request_id):
        with self.state_lock:
            prev_father = self.father

            if self.father is None:
                if self.requesting:
                    self.next_queue.append(requester)
                    self.notify_dashboard(
                        "QUEUE", {"node": NODE_ID, "next_queue": list(self.next_queue)}
                    )
                else:
                    self.has_token = False
                    self.token_event.clear()
                    self.notify_dashboard("TOPOLOGY", {"token_holder": requester})
                    self.send_async(
                        requester,
                        "/protocol/token",
                        {
                            "from": NODE_ID,
                            "request_id": request_id,
                            "fencing_token": self.fencing_token,
                            "store_leader_hint": self.store_leader_hint,
                        },
                    )
            else:
                self.send_async(
                    self.father,
                    "/protocol/request",
                    {"requester": requester, "request_id": request_id},
                )

            self.father = requester
            self.notify_dashboard(
                "TOPOLOGY", {"edges": [{"from": NODE_ID, "to": requester}]}
            )
            self.notify_dashboard(
                "LOG",
                {
                    "message": f"[REV_PATH ] node={NODE_ID} | father: {prev_father} -> {self.father}"
                },
            )
            print(
                f"[REV_PATH ] node={NODE_ID} | req_from={requester} "
                f"| father: {prev_father} -> {self.father} | next={self.next_queue}",
                flush=True,
            )

    def on_receive_token(
        self, sender, request_id, incoming_fencing=None, incoming_leader_hint=None
    ):
        with self.state_lock:
            self.has_token = True
            if incoming_fencing is not None:
                self.fencing_token = max(self.fencing_token, int(incoming_fencing))
            if incoming_leader_hint:
                self.store_leader_hint = incoming_leader_hint
            self.token_event.set()
            self.notify_dashboard("TOPOLOGY", {"token_holder": NODE_ID})
            self.notify_dashboard(
                "LOG", {"message": f"[{NODE_ID}] TOKEN recebido de {sender}"}
            )
            self.log_event("TOKEN_RECV", request_id, f"<- recebido de {sender}")

    # -----------------------------------------------------------------------
    # Acesso ao Cluster Store Raft (substitui o sleep da seção crítica)
    # -----------------------------------------------------------------------

    def _ordered_store_candidates(self) -> list[str]:
        now = time.monotonic()
        healthy: list[str] = []
        cooling: list[str] = []
        with self.state_lock:
            hint = self.store_leader_hint
            cooldowns = dict(self.store_cooldown_until)

        base: list[str] = []
        if hint:
            base.append(hint)
        if STORE_PREFERRED_URL and STORE_PREFERRED_URL not in base:
            base.append(STORE_PREFERRED_URL)
        for u in STORE_URLS:
            if u not in base:
                base.append(u)

        for u in base:
            if cooldowns.get(u, 0.0) > now:
                cooling.append(u)
            else:
                healthy.append(u)
        return healthy + cooling

    def write_to_store(
        self,
        resource: str,
        request_id: str,
        client_id: str,
        fencing_token: int | None,
    ) -> tuple[int, dict]:
        if SIMULATE_CS_SLEEP:
            time.sleep(random.uniform(CS_MIN_SLEEP, CS_MAX_SLEEP))
            return 200, {
                "status": "COMMITTED",
                "request_id": request_id,
                "simulated": True,
                "r_value": None,
            }

        payload = json.dumps(
            {
                "resource": resource,
                "request_id": request_id,
                "client_id": client_id,
                "sync_node": NODE_ID,
                "fencing_token": fencing_token,
            }
        ).encode("utf-8")

        deadline = time.monotonic() + STORE_WRITE_TIMEOUT
        last_reason = "NO_STORE_REACHABLE"
        redirects = 0
        tried_this_round: set[str] = set()

        while time.monotonic() < deadline:
            candidates = self._ordered_store_candidates()
            target_url = None
            for cand in candidates:
                if cand not in tried_this_round:
                    target_url = cand
                    break
            if target_url is None:
                tried_this_round.clear()
                time.sleep(min(0.15, max(0.01, deadline - time.monotonic())))
                continue

            tried_this_round.add(target_url)
            rem = deadline - time.monotonic()
            if rem <= 0:
                break

            req = urllib.request.Request(
                f"{target_url}/store/write",
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=min(rem, 2.0)) as resp:
                    resp_data = json.loads(resp.read().decode("utf-8"))
                with self.state_lock:
                    self.store_leader_hint = target_url
                    self.store_cooldown_until.pop(target_url, None)
                    self.store_writes_ok += 1
                return 200, resp_data

            except urllib.error.HTTPError as e:
                try:
                    raw_body = e.read().decode("utf-8", errors="replace")
                finally:
                    e.close()
                try:
                    parsed = json.loads(raw_body) if raw_body else {}
                    err_data = parsed if isinstance(parsed, dict) else {"raw": raw_body}
                except json.JSONDecodeError:
                    err_data = {"raw": raw_body}

                if e.code == 307:
                    leader_url = err_data.get("leader_url")
                    with self.state_lock:
                        self.store_redirects += 1
                        self.store_cooldown_until.pop(target_url, None)
                        if leader_url:
                            self.store_leader_hint = leader_url.rstrip("/")
                    if leader_url and redirects < STORE_MAX_REDIRECTS:
                        redirects += 1
                        tried_this_round.discard(leader_url.rstrip("/"))
                        self.notify_dashboard(
                            "LOG",
                            {
                                "message": f"[{NODE_ID}] STORE_REDIR {target_url} -> {leader_url} ({request_id})"
                            },
                        )
                    last_reason = f"NOT_LEADER({target_url})"
                    continue

                if e.code == 409:
                    # Fencing token rejeitado definitivamente
                    self.notify_dashboard(
                        "LOG",
                        {
                            "message": f"[{NODE_ID}] 🛡️ FENCING REJEITADO ({request_id}): {err_data}"
                        },
                    )
                    return 409, err_data

                last_reason = err_data.get("reason", f"HTTP_{e.code}")
                # Aplica cooldown de 4,0 s em HTTP 503 (ou erro de rede abaixo) para priorizar pares saudáveis
                with self.state_lock:
                    if e.code == 503:
                        self.store_cooldown_until[target_url] = time.monotonic() + 4.0
                    if self.store_leader_hint == target_url:
                        self.store_leader_hint = None

            except Exception as e:
                last_reason = str(e)
                with self.state_lock:
                    self.store_cooldown_until[target_url] = time.monotonic() + 4.0
                    if self.store_leader_hint == target_url:
                        self.store_leader_hint = None

                is_mid_request_ambiguous = isinstance(
                    e,
                    (
                        http.client.RemoteDisconnected,
                        ConnectionResetError,
                        TimeoutError,
                        socket.timeout,
                    ),
                ) or (
                    "timed out" in last_reason.lower()
                    or "remote end closed" in last_reason.lower()
                    or "connection reset" in last_reason.lower()
                )
                if is_mid_request_ambiguous:
                    with self.state_lock:
                        self.store_writes_unknown += 1
                    return 504, {
                        "status": "UNKNOWN",
                        "node_id": NODE_ID,
                        "request_id": request_id,
                        "reason": last_reason,
                    }

        with self.state_lock:
            self.store_writes_unknown += 1
        return 504, {
            "status": "UNKNOWN",
            "node_id": NODE_ID,
            "request_id": request_id,
            "reason": last_reason,
        }

    # -----------------------------------------------------------------------
    # Ponto de entrada para requisições dos clientes
    # -----------------------------------------------------------------------

    def handle_client_write(
        self,
        resource: str,
        request_id: str,
        client_id: str | None = None,
        override_fencing_token: int | None = None,
    ) -> tuple[int, dict]:
        c_id = client_id or (request_id.split("-")[0] if "-" in request_id else "client")
        with self.client_entry_lock:
            if override_fencing_token is None:
                with self.state_lock:
                    cached = self.recent_committed.get(request_id)
                if cached is not None:
                    self.log_event("DEDUP_LOCAL", request_id, f"| R={cached.get('r_value')}")
                    return 200, {**cached, "deduplicated": True, "local_dedup": True}

            wait_ms, issued_fence = self.acquire(resource, request_id)
            effective_fence = (
                int(override_fencing_token)
                if override_fencing_token is not None
                else issued_fence
            )
            http_code = 500
            store_resp: dict = {"status": "UNKNOWN"}
            try:
                self.log_event("ENTER", request_id, f"| fence_used={effective_fence}")
                self.notify_observer("BEGIN", request_id)
                self.notify_dashboard("TOPOLOGY", {"in_cs": NODE_ID})
                self.notify_dashboard(
                    "LOG",
                    {
                        "message": f"[{NODE_ID}] ENTER seção crítica ({request_id}, fence={effective_fence})"
                    },
                )

                http_code, store_resp = self.write_to_store(
                    resource, request_id, c_id, effective_fence
                )
            finally:
                # Sempre encerra intervalo no Observer antes de liberar o mutex para nunca acusar falsa sobreposição
                try:
                    self.notify_observer("END", request_id)
                    self.log_event(
                        "EXIT",
                        request_id,
                        f"| store_status={store_resp.get('status')} r={store_resp.get('r_value')}",
                    )
                    self.notify_dashboard("TOPOLOGY", {"in_cs": None})
                    self.notify_dashboard(
                        "LOG",
                        {
                            "message": f"[{NODE_ID}] EXIT seção crítica ({request_id} -> {store_resp.get('status')})"
                        },
                    )
                finally:
                    self.release(resource, request_id)

            if http_code == 200 and store_resp.get("status") == "COMMITTED":
                self.log_event(
                    "COMMITTED",
                    request_id,
                    f"| R={store_resp.get('r_value')} term={store_resp.get('term')} idx={store_resp.get('log_index')}",
                )
                self.notify_dashboard(
                    "LOG",
                    {
                        "message": (
                            f"[{NODE_ID}] COMMITTED {request_id} "
                            f"(R={store_resp.get('r_value')}, espera={wait_ms:.2f}ms)"
                        )
                    },
                )
                self.notify_dashboard("WAIT_TIME", {"wait_ms": wait_ms})
                ok_payload = {
                    "status": "COMMITTED",
                    "node_id": NODE_ID,
                    "request_id": request_id,
                    "wait_ms": wait_ms,
                    "fencing_token": effective_fence,
                    "store_leader": store_resp.get("served_by") or store_resp.get("store_id"),
                    "term": store_resp.get("term"),
                    "log_index": store_resp.get("log_index"),
                    "r_value": store_resp.get("r_value"),
                    "deduplicated": bool(store_resp.get("deduplicated", False)),
                    "replicas_acked": store_resp.get("replicas_acked"),
                    "cluster_size": store_resp.get("cluster_size"),
                }
                if override_fencing_token is None:
                    with self.state_lock:
                        self.recent_committed[request_id] = dict(ok_payload)
                        if len(self.recent_committed) > 512:
                            self.recent_committed.pop(next(iter(self.recent_committed)))
                return 200, ok_payload

            if http_code == 409:
                self.log_event("FENCING_REJ", request_id, f"| {store_resp}")
                return 409, {
                    **store_resp,
                    "node_id": NODE_ID,
                    "wait_ms": wait_ms,
                }

            self.log_event("UNKNOWN", request_id, f"| reason={store_resp.get('reason')}")
            self.notify_dashboard(
                "LOG",
                {
                    "message": f"[{NODE_ID}] ⚠️ UNKNOWN {request_id} ({store_resp.get('reason')})"
                },
            )
            return http_code, {
                "status": "UNKNOWN",
                "node_id": NODE_ID,
                "request_id": request_id,
                "wait_ms": wait_ms,
                "fencing_token": effective_fence,
                "reason": store_resp.get("reason", "STORE_TIMEOUT"),
            }


# ---------------------------------------------------------------------------
# Instância global e Servidor HTTP
# ---------------------------------------------------------------------------
node = NaimiTrehelNode()


class NodeHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _write_json(self, code: int, payload: dict):
        body = json.dumps(payload).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        data = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}

        if self.path == "/client/request":
            code, resp = node.handle_client_write(
                data.get("resource", "R"),
                data["request_id"],
                client_id=data.get("client_id"),
                override_fencing_token=data.get("override_fencing_token"),
            )
            self._write_json(code, resp)
            return
        elif self.path == "/protocol/request":
            node.on_receive_request(data["requester"], data["request_id"])
            resp = {"status": "OK"}
        elif self.path == "/protocol/token":
            node.on_receive_token(
                data["from"],
                data["request_id"],
                incoming_fencing=data.get("fencing_token"),
                incoming_leader_hint=data.get("store_leader_hint"),
            )
            resp = {"status": "OK"}
        elif self.path == "/sync/set":
            global SYNC_ENABLED
            SYNC_ENABLED = bool(data.get("enabled", True))
            print(f"[SYNC_SET] node={NODE_ID} | sync_enabled={SYNC_ENABLED}", flush=True)
            resp = {"status": "OK", "node_id": NODE_ID, "sync_enabled": SYNC_ENABLED}
        elif self.path == "/reset":
            with node.state_lock:
                node.father = None if NODE_ID == "node1" else "node1"
                node.has_token = NODE_ID == "node1"
                if node.has_token:
                    node.token_event.set()
                else:
                    node.token_event.clear()
                node.next_queue = []
                node.requesting = False
                node.fencing_token = 0
                node.protocol_msgs_sent = 0
                node.acquisitions = 0
                node.wait_times_ms.clear()
                node.store_writes_ok = 0
                node.store_writes_unknown = 0
                node.store_redirects = 0
                node.store_leader_hint = STORE_PREFERRED_URL or (
                    STORE_URLS[0] if STORE_URLS else None
                )
                node.store_cooldown_until.clear()
                node.recent_committed.clear()
            for q in node.send_queues.values():
                while not q.empty():
                    try:
                        q.get_nowait()
                        q.task_done()
                    except Exception:
                        break
            node.clear_dashboard_queue()
            print(
                f"[RESET] node={NODE_ID} | father={node.father} | has_token={node.has_token}",
                flush=True,
            )
            resp = {
                "status": "OK",
                "node_id": NODE_ID,
                "has_token": node.has_token,
                "father": node.father,
            }
        elif self.path == "/dashboard/clear_queue":
            node.clear_dashboard_queue()
            resp = {"status": "ok"}
        else:
            self.send_response(404)
            self.end_headers()
            return

        self._write_json(200, resp)

    def do_GET(self):
        if self.path == "/status":
            with node.state_lock:
                sorted_waits = sorted(node.wait_times_ms)
                median_wait = (
                    sorted_waits[len(sorted_waits) // 2] if sorted_waits else 0.0
                )
                payload = {
                    "node_id": NODE_ID,
                    "father": node.father,
                    "next_queue": node.next_queue,
                    "requesting": node.requesting,
                    "has_token": node.has_token,
                    "fencing_token": node.fencing_token,
                    "protocol_msgs_sent": node.protocol_msgs_sent,
                    "acquisitions": node.acquisitions,
                    "median_wait_ms": round(median_wait, 2),
                    "sync_enabled": SYNC_ENABLED,
                    "store_leader_hint": node.store_leader_hint,
                    "store_writes_ok": node.store_writes_ok,
                    "store_writes_unknown": node.store_writes_unknown,
                    "store_redirects": node.store_redirects,
                }
            self._write_json(200, payload)
        else:
            self.send_response(404)
            self.end_headers()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
    print(
        f"[INIT] {NODE_ID} iniciado | father={node.father} | token={node.has_token} "
        f"| sync={SYNC_ENABLED} | store_peers={STORE_URLS}",
        flush=True,
    )
    server = ThreadingHTTPServer(("0.0.0.0", PORT), NodeHandler)
    server.serve_forever()
