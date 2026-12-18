"""
store.py — Nó do Cluster Store Replicado com Consenso Raft (Trilha A — A4)
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Implementa uma réplica do Cluster Store usando o protocolo Raft (Ongaro &
Ousterhout, 2014):
  - Eleição de líder com termos monotônicos, persistência de voto e restrição
    de log atualizado (Seção 5.4.1).
  - Replicação de log com AppendEntries, detecção/resolução de conflitos por
    termo, fast-backup de next_index e commit somente no termo atual (Seção 5.4.2)
    + NOOP inicial ao assumir liderança (Seção 8).
  - Persistência durável em disco (meta.json + log.jsonl com fsync) ANTES de
    responder RPCs relevantes ou confirmar escritas.
  - Máquina de estados determinística sobre o recurso R (contador + histórico
    observável de operações), com deduplicação atômica por request_id e
    validação de fencing token monotônico.
  - Leitura linearizável (Seção 8 / algoritmo ReadIndex, Ongaro, 2014, §6.4:
    confirmação de maioria + NOOP do termo atual commitado) e leitura local
    para inspeção (sempre sinalizada como potencialmente defasada).
  - Hooks de falha controlada e omissão documentados para a Família F2.
"""

import json
import os
import queue
import random
import signal
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


# ---------------------------------------------------------------------------
# Configuração via variáveis de ambiente
# ---------------------------------------------------------------------------
STORE_ID = os.environ.get("STORE_ID", "store1")
PORT = int(os.environ.get("PORT", "7000"))
DATA_DIR = os.environ.get("DATA_DIR", "/data/raft")

HEARTBEAT_INTERVAL_MS = int(os.environ.get("HEARTBEAT_INTERVAL_MS", "120"))
ELECTION_TIMEOUT_MIN_MS = int(os.environ.get("ELECTION_TIMEOUT_MIN_MS", "450"))
ELECTION_TIMEOUT_MAX_MS = int(os.environ.get("ELECTION_TIMEOUT_MAX_MS", "900"))
RPC_TIMEOUT_MS = int(os.environ.get("RPC_TIMEOUT_MS", "300"))
STORE_COMMIT_TIMEOUT_S = float(os.environ.get("STORE_COMMIT_TIMEOUT_S", "4.0"))
DASHBOARD_URL = os.environ.get("DASHBOARD_URL", "http://dashboard:8080")


def parse_store_peers(raw: str, self_id: str, self_port: int) -> dict[str, str]:
    """Faz o parsing de STORE_PEERS no formato 'id=url,id2=url2' ou lista de URLs."""
    peers: dict[str, str] = {}
    items = [p.strip() for p in raw.split(",") if p.strip()]
    for idx, item in enumerate(items, start=1):
        if "=" in item:
            pid, url = item.split("=", 1)
            peers[pid.strip()] = url.strip().rstrip("/")
        else:
            url = item.rstrip("/")
            parsed = urllib.parse.urlparse(url)
            host = parsed.hostname or f"store{idx}"
            pid = host.split(".")[0]
            if pid in ("localhost", "127.0.0.1"):
                pid = f"store{idx}"
            peers[pid] = url
    if self_id not in peers:
        peers[self_id] = f"http://{self_id}:{self_port}"
    return peers


DEFAULT_PEERS_RAW = (
    "store1=http://store1:7000,"
    "store2=http://store2:7000,"
    "store3=http://store3:7000"
)
ALL_PEERS = parse_store_peers(
    os.environ.get("STORE_PEERS", DEFAULT_PEERS_RAW), STORE_ID, PORT
)


# ---------------------------------------------------------------------------
# Persistência Atômica em Disco
# ---------------------------------------------------------------------------
def _fsync_dir(dir_path: str) -> None:
    try:
        fd = os.open(dir_path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def atomic_write_json(path: str, payload: dict) -> None:
    tmp_path = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    with open(tmp_path, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)
    _fsync_dir(os.path.dirname(path))


def atomic_rewrite_jsonl(path: str, entries: list[dict]) -> None:
    tmp_path = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    with open(tmp_path, "wb") as f:
        for entry in entries:
            line = (json.dumps(entry, ensure_ascii=False) + "\n").encode("utf-8")
            f.write(line)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)
    _fsync_dir(os.path.dirname(path))


def append_jsonl(path: str, entries: list[dict]) -> None:
    """Anexa entradas no WAL com fsync; sincroniza o diretório pai se o arquivo for novo."""
    if not entries:
        return
    is_new = not os.path.exists(path)
    with open(path, "ab") as f:
        for entry in entries:
            line = (json.dumps(entry, ensure_ascii=False) + "\n").encode("utf-8")
            f.write(line)
        f.flush()
        os.fsync(f.fileno())
    # Garante durabilidade da entrada de diretório quando log.jsonl é criado pela 1ª vez
    if is_new:
        _fsync_dir(os.path.dirname(path))


# ---------------------------------------------------------------------------
# Classe Principal: RaftStoreNode
# ---------------------------------------------------------------------------
class RaftStoreNode:
    """Implementa uma réplica Raft e a máquina de estados determinística de R."""

    def __init__(
        self,
        store_id: str | None = None,
        port: int | None = None,
        data_dir: str | None = None,
        peers: dict[str, str] | None = None,
        dashboard_url: str | None = None,
        heartbeat_ms: int | None = None,
        election_min_ms: int | None = None,
        election_max_ms: int | None = None,
        rpc_timeout_ms: int | None = None,
        commit_timeout_s: float | None = None,
    ):
        self.store_id = store_id or STORE_ID
        self.port = port if port is not None else PORT
        self.data_dir = os.path.join(data_dir or DATA_DIR, self.store_id)
        os.makedirs(self.data_dir, exist_ok=True)

        self.all_peers = dict(peers) if peers is not None else dict(ALL_PEERS)
        if self.store_id not in self.all_peers:
            self.all_peers[self.store_id] = f"http://{self.store_id}:{self.port}"
        self.remote_peers = {
            pid: url for pid, url in self.all_peers.items() if pid != self.store_id
        }
        self.cluster_size = len(self.all_peers)
        self.majority = (self.cluster_size // 2) + 1

        self.heartbeat_s = (heartbeat_ms if heartbeat_ms is not None else HEARTBEAT_INTERVAL_MS) / 1000.0
        self.election_min_s = (election_min_ms if election_min_ms is not None else ELECTION_TIMEOUT_MIN_MS) / 1000.0
        self.election_max_s = (election_max_ms if election_max_ms is not None else ELECTION_TIMEOUT_MAX_MS) / 1000.0
        self.rpc_timeout_s = (rpc_timeout_ms if rpc_timeout_ms is not None else RPC_TIMEOUT_MS) / 1000.0
        self.commit_timeout_s = commit_timeout_s if commit_timeout_s is not None else STORE_COMMIT_TIMEOUT_S
        self.dashboard_url = DASHBOARD_URL if dashboard_url is None else dashboard_url

        self.meta_path = os.path.join(self.data_dir, "meta.json")
        self.log_path = os.path.join(self.data_dir, "log.jsonl")

        self.lock = threading.RLock()
        self.running = True
        self._rng = random.Random(f"{self.store_id}-{time.monotonic_ns()}")

        # Estado persistente (recarregado do disco se existir)
        self.current_term: int = 0
        self.voted_for: str | None = None
        self.log: list[dict] = []  # 0-based em Python, index 1-based no protocolo Raft

        # Estado volátil Raft (Fig. 2)
        self.role: str = "FOLLOWER"  # FOLLOWER | CANDIDATE | LEADER
        self.leader_id: str | None = None
        self.commit_index: int = 0
        self.last_applied: int = 0

        # Estado volátil do líder
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.noop_index: int = 0

        # Temporização de eleição
        self.last_heartbeat_mono = time.monotonic()
        self.election_timeout_s = self._next_election_timeout()

        # Máquina de estados determinística do recurso R
        self.counter: int = 0
        self.history: list[dict] = []
        self.applied_requests: dict[str, dict] = {}
        self.max_fencing_token: int = 0
        self.dedup_hits: int = 0
        self.edge_dedup_hits: int = 0
        self.applied_dedup_hits: int = 0
        self.fencing_rejections: int = 0
        self.edge_fencing_rejections: int = 0
        self.applied_fencing_rejections: int = 0
        self.resolved_conflicts: list[dict] = []
        self.log_conflicts_detected: int = 0
        self.log_conflicts_resolved: int = 0

        # Waiters de commits pendentes: log_index -> {"event": Event, "error": str|None, "result": dict|None}
        self.pending_commits: dict[int, dict] = {}
        self.peer_wakeups: dict[str, threading.Event] = {
            pid: threading.Event() for pid in self.remote_peers
        }

        # Métricas internas do protocolo
        self.elections_started: int = 0
        self.elections_won: int = 0
        self.rpcs_sent: int = 0
        self.rpcs_received: int = 0
        self.peer_reachable: dict[str, bool] = {p: True for p in self.remote_peers}

        # Hooks de falha controlada e omissão (Família F2)
        self.hooks: dict[str, dict] = {}
        self.omission_config: dict = {"drop_peers": set(), "drop_rate": 0.0}
        self.replication_paused: bool = False

        # Carrega estado persistido em disco
        self._load_persisted_state()

        # Pool para ReadIndex e replicação pontual de hooks (RequestVote usa threads por peer)
        self.rpc_pool = ThreadPoolExecutor(max_workers=max(6, len(self.remote_peers) * 4))

        # Telemetria assíncrona para Dashboard (drop-oldest evita atraso acumulado)
        self.dashboard_queue: queue.Queue = queue.Queue(maxsize=40)
        if self.dashboard_url:
            threading.Thread(target=self._dashboard_worker, daemon=True).start()

        # Threads em background do protocolo Raft
        self._threads_started = False

    # -----------------------------------------------------------------------
    # Helpers de log (indexação 1-based) e persistência
    # -----------------------------------------------------------------------

    def _next_election_timeout(self) -> float:
        return self._rng.uniform(self.election_min_s, self.election_max_s)

    def _last_log_index_locked(self) -> int:
        return len(self.log)

    def _last_log_term_locked(self) -> int:
        return self.log[-1]["term"] if self.log else 0

    def _term_at_locked(self, idx: int) -> int:
        if idx <= 0 or idx > len(self.log):
            return 0
        return self.log[idx - 1]["term"]

    def _persist_meta_locked(self) -> None:
        atomic_write_json(
            self.meta_path,
            {"current_term": self.current_term, "voted_for": self.voted_for},
        )

    def _load_persisted_state(self) -> None:
        if os.path.exists(self.meta_path):
            try:
                with open(self.meta_path, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                self.current_term = int(meta.get("current_term", 0))
                self.voted_for = meta.get("voted_for")
            except Exception as e:
                print(f"[WARN] [{self.store_id}] Falha ao carregar meta.json: {e}", flush=True)

        if os.path.exists(self.log_path):
            loaded: list[dict] = []
            had_corrupt_tail = False
            try:
                with open(self.log_path, "rb") as f:
                    raw_bytes = f.read()
                if raw_bytes and not raw_bytes.endswith(b"\n"):
                    had_corrupt_tail = True
                for raw_line in raw_bytes.decode("utf-8", errors="replace").splitlines():
                    line = raw_line.strip()
                    if not line:
                        continue
                    try:
                        entry = json.loads(line)
                        loaded.append(entry)
                    except json.JSONDecodeError:
                        # Proteção contra linha parcial no fim após queda abrupta
                        had_corrupt_tail = True
                        break
                # Garante coerência 1-based sequencial
                valid: list[dict] = []
                for expected_idx, entry in enumerate(loaded, start=1):
                    if int(entry.get("index", expected_idx)) == expected_idx:
                        entry["index"] = expected_idx
                        valid.append(entry)
                    else:
                        had_corrupt_tail = True
                        break
                self.log = valid
                # Remove cauda parcial/corrompida de crash antes de anexar novas entradas
                if had_corrupt_tail:
                    atomic_rewrite_jsonl(self.log_path, valid)
            except Exception as e:
                print(f"[WARN] [{self.store_id}] Falha ao carregar log.jsonl: {e}", flush=True)

        print(
            f"[INIT] {self.store_id} carregou disco | term={self.current_term} "
            f"| voted_for={self.voted_for} | log_len={len(self.log)}",
            flush=True,
        )

    def reset_state(self) -> None:
        """Zera todo o estado persistido e em memória (para reset limpo entre testes)."""
        with self.lock:
            self._fail_all_pending_locked("STORE_RESET")
            self.current_term = 0
            self.voted_for = None
            self.log = []
            self.role = "FOLLOWER"
            self.leader_id = None
            self.commit_index = 0
            self.last_applied = 0
            self.next_index = {}
            self.match_index = {}
            self.noop_index = 0
            self.counter = 0
            self.history = []
            self.applied_requests = {}
            self.max_fencing_token = 0
            self.dedup_hits = 0
            self.edge_dedup_hits = 0
            self.applied_dedup_hits = 0
            self.fencing_rejections = 0
            self.edge_fencing_rejections = 0
            self.applied_fencing_rejections = 0
            self.resolved_conflicts = []
            self.log_conflicts_detected = 0
            self.log_conflicts_resolved = 0
            self.elections_started = 0
            self.elections_won = 0
            self.rpcs_sent = 0
            self.rpcs_received = 0
            self.hooks = {}
            self.omission_config = {"drop_peers": set(), "drop_rate": 0.0}
            self.replication_paused = False
            self.last_heartbeat_mono = time.monotonic()
            self.election_timeout_s = self._next_election_timeout()
            self._persist_meta_locked()
            atomic_rewrite_jsonl(self.log_path, [])
        self.notify_dashboard("STORE_STATUS", self.get_status_snapshot())
        print(f"[RESET] {self.store_id} estado e WAL reinicializados.", flush=True)

    # -----------------------------------------------------------------------
    # Telemetria / Dashboard
    # -----------------------------------------------------------------------

    def _dashboard_worker(self) -> None:
        while self.running:
            try:
                item = self.dashboard_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                body = json.dumps(item).encode("utf-8")
                req = urllib.request.Request(
                    f"{self.dashboard_url}/event",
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

    def notify_dashboard(self, event_type: str, payload: dict) -> None:
        if not self.dashboard_url:
            return
        item = {"type": event_type, "store_id": self.store_id, "node_id": self.store_id, **payload}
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

    def log_raft(self, stage: str, msg: str) -> None:
        print(
            f"[{stage:<11}] {self.store_id} | term={self.current_term} role={self.role} "
            f"commit={self.commit_index} app={self.last_applied} R={self.counter} | {msg}",
            flush=True,
        )

    # -----------------------------------------------------------------------
    # Threads de ciclo de vida Raft
    # -----------------------------------------------------------------------

    def start(self) -> None:
        if self._threads_started:
            return
        self._threads_started = True
        threading.Thread(target=self._election_loop, daemon=True, name=f"{self.store_id}-election").start()
        for pid in self.remote_peers:
            threading.Thread(
                target=self._peer_replicator_loop,
                args=(pid,),
                daemon=True,
                name=f"{self.store_id}-repl-{pid}",
            ).start()

    def stop(self) -> None:
        self.running = False
        self._wakeup_all_replicators()
        with self.lock:
            self._fail_all_pending_locked("STORE_STOPPED")
        self.rpc_pool.shutdown(wait=False)

    def _wakeup_all_replicators(self) -> None:
        for ev in self.peer_wakeups.values():
            ev.set()

    def _election_loop(self) -> None:
        while self.running:
            time.sleep(0.05)
            should_start_election = False
            with self.lock:
                if self.role != "LEADER":
                    elapsed = time.monotonic() - self.last_heartbeat_mono
                    if elapsed >= self.election_timeout_s:
                        should_start_election = True
            if should_start_election:
                self._run_election()

    def _peer_replicator_loop(self, peer_id: str) -> None:
        """Thread dedicada por seguidor para replicação e heartbeats sem head-of-line blocking."""
        ev = self.peer_wakeups[peer_id]
        consecutive_failures = 0
        while self.running:
            wait_s = self.heartbeat_s if consecutive_failures == 0 else min(0.4, 0.25 + 0.05 * consecutive_failures)
            ev.wait(timeout=wait_s)
            ev.clear()
            if not self.running:
                break
            with self.lock:
                if self.role != "LEADER":
                    consecutive_failures = 0
                    continue
                term = self.current_term

            ok = self._replicate_to_peer(peer_id, term)
            if ok:
                consecutive_failures = 0
                # Se ainda houver entradas para enviar (catch-up), continua sem dormir
                with self.lock:
                    if self.role == "LEADER" and self.current_term == term:
                        if self.next_index.get(peer_id, len(self.log) + 1) <= len(self.log):
                            ev.set()
            else:
                with self.lock:
                    is_reachable = self.peer_reachable.get(peer_id, False)
                    still_leader = self.role == "LEADER"
                if still_leader and not is_reachable:
                    consecutive_failures = min(10, consecutive_failures + 1)
                else:
                    consecutive_failures = 0

    # -----------------------------------------------------------------------
    # Transições de estado e máquina de estados
    # -----------------------------------------------------------------------

    def _fail_all_pending_locked(self, reason: str) -> None:
        for waiter in self.pending_commits.values():
            waiter["error"] = reason
            waiter["event"].set()
        self.pending_commits.clear()

    def _become_follower_locked(self, new_term: int, leader_id: str | None = None) -> None:
        prev_role = self.role
        term_changed = new_term > self.current_term
        if term_changed:
            self.current_term = new_term
            self.voted_for = None
            self._persist_meta_locked()
        self.role = "FOLLOWER"
        if leader_id is not None:
            self.leader_id = leader_id
        elif term_changed:
            self.leader_id = None
        if prev_role == "LEADER":
            self._fail_all_pending_locked("STEPPED_DOWN")
            self.log_raft("STEP_DOWN", f"Deixou liderança para term={self.current_term} leader={self.leader_id}")
            self.notify_dashboard(
                "LOG",
                {"message": f"[{self.store_id}] STEP_DOWN -> FOLLOWER (term={self.current_term}, leader={self.leader_id})"},
            )

    def _apply_committed_locked(self) -> None:
        """Aplica entradas commitadas em ordem estrita e com deduplicação atômica."""
        while self.last_applied < self.commit_index:
            next_idx = self.last_applied + 1
            if next_idx > len(self.log):
                break
            entry = self.log[next_idx - 1]
            entry_type = entry.get("type", "WRITE")
            entry_term = int(entry.get("term", 0))

            if entry_type == "WRITE":
                req_id = entry["request_id"]
                fencing = entry.get("fencing_token")

                if req_id in self.applied_requests:
                    # Deduplicação atômica no caminho de atualização de R:
                    # um pedido repetido (inclusive em novo índice/termo) nunca produz dois incrementos.
                    self.applied_dedup_hits += 1
                    self.dedup_hits += 1
                    orig = self.applied_requests[req_id]
                    result = {
                        **orig,
                        "deduplicated": True,
                        "served_log_index": next_idx,
                        "served_term": entry_term,
                    }
                elif fencing is not None and int(fencing) < self.max_fencing_token:
                    # Proteção contra escrita atrasada com fencing token obsoleto
                    self.applied_fencing_rejections += 1
                    self.fencing_rejections += 1
                    result = {
                        "status": "STALE_FENCING_TOKEN",
                        "request_id": req_id,
                        "fencing_token": int(fencing),
                        "max_fencing_token": self.max_fencing_token,
                        "log_index": next_idx,
                        "term": entry_term,
                        "r_value": self.counter,
                    }
                else:
                    self.counter += 1
                    if fencing is not None:
                        self.max_fencing_token = max(self.max_fencing_token, int(fencing))
                    record = {
                        "seq_applied": len(self.history) + 1,
                        "log_index": next_idx,
                        "term": entry_term,
                        "request_id": req_id,
                        "client_id": entry.get("client_id"),
                        "sync_node": entry.get("sync_node"),
                        "fencing_token": fencing,
                        "value_after": self.counter,
                        "leader_id": entry.get("leader_id", self.leader_id),
                    }
                    self.history.append(record)
                    result = {
                        "status": "COMMITTED",
                        "request_id": req_id,
                        "log_index": next_idx,
                        "term": entry_term,
                        "r_value": self.counter,
                        "seq_applied": record["seq_applied"],
                        "deduplicated": False,
                        "max_fencing_token": self.max_fencing_token,
                    }
                    self.applied_requests[req_id] = result
            else:
                result = {
                    "status": "NOOP",
                    "log_index": next_idx,
                    "term": entry_term,
                    "r_value": self.counter,
                }

            self.last_applied = next_idx
            waiter = self.pending_commits.pop(next_idx, None)
            if waiter is not None:
                waiter["result"] = result
                waiter["event"].set()

    def _advance_commit_index_locked(self) -> None:
        """Avança commit_index apenas para entradas replicadas à maioria NO TERMO ATUAL (Seção 5.4.2)."""
        if self.role != "LEADER":
            return
        last_idx = len(self.log)
        for n in range(last_idx, self.commit_index, -1):
            if self.log[n - 1]["term"] != self.current_term:
                continue
            acks = 1  # o próprio líder possui a entrada
            for pid in self.remote_peers:
                if self.match_index.get(pid, 0) >= n:
                    acks += 1
            if acks >= self.majority:
                self.commit_index = n
                self._apply_committed_locked()
                break

    def _count_replicated_for_index_locked(self, idx: int) -> int:
        count = 1 if len(self.log) >= idx else 0
        for pid in self.remote_peers:
            if self.match_index.get(pid, 0) >= idx:
                count += 1
        return count

    # -----------------------------------------------------------------------
    # Transporte RPC HTTP com simulação opcional de omissão
    # -----------------------------------------------------------------------

    def _should_drop_to_peer(self, peer_id: str) -> bool:
        with self.lock:
            drop_peers = self.omission_config.get("drop_peers", set())
            drop_rate = float(self.omission_config.get("drop_rate", 0.0))
        if peer_id in drop_peers:
            return True
        if drop_rate > 0.0 and self._rng.random() < drop_rate:
            return True
        return False

    def _send_rpc(self, peer_id: str, path: str, payload: dict) -> dict | None:
        if self._should_drop_to_peer(peer_id):
            with self.lock:
                self.peer_reachable[peer_id] = False
            return None

        url = f"{self.all_peers[peer_id]}{path}"
        body = json.dumps(payload).encode("utf-8")
        with self.lock:
            self.rpcs_sent += 1
        try:
            req = urllib.request.Request(
                url,
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=self.rpc_timeout_s) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            with self.lock:
                self.peer_reachable[peer_id] = True
            return data
        except Exception:
            with self.lock:
                self.peer_reachable[peer_id] = False
            return None

    # -----------------------------------------------------------------------
    # Eleição (RequestVote)
    # -----------------------------------------------------------------------

    def _run_election(self) -> None:
        with self.lock:
            if not self.running or self.role == "LEADER":
                return
            self.role = "CANDIDATE"
            self.current_term += 1
            self.voted_for = self.store_id
            self.leader_id = None
            self.elections_started += 1
            self.last_heartbeat_mono = time.monotonic()
            self.election_timeout_s = self._next_election_timeout()
            self._persist_meta_locked()

            term = self.current_term
            last_idx = self._last_log_index_locked()
            last_term = self._last_log_term_locked()
            peers = list(self.remote_peers.keys())

        self.log_raft("ELECTION", f"Iniciando eleição para term={term} (last_idx={last_idx}, last_term={last_term})")
        self.notify_dashboard(
            "LOG",
            {"message": f"[{self.store_id}] ELECTION term={term} (last_idx={last_idx}, last_term={last_term})"},
        )
        self.notify_dashboard("STORE_STATUS", self.get_status_snapshot())

        votes = 1  # voto próprio
        if votes >= self.majority:
            self._become_leader(term)
            return

        req_payload = {
            "term": term,
            "candidate_id": self.store_id,
            "last_log_index": last_idx,
            "last_log_term": last_term,
        }
        resp_q: queue.Queue = queue.Queue()
        for pid in peers:
            def _ask(p=pid):
                resp_q.put((p, self._send_rpc(p, "/raft/request_vote", req_payload)))
            threading.Thread(target=_ask, daemon=True).start()

        # Nunca bloqueia _election_loop esperando DNS timeout de peer morto:
        # coleta votos dentro de uma janela curta e preserva jitter de eleição.
        vote_window_s = min(0.35, self.election_min_s * 0.75)
        deadline = time.monotonic() + vote_window_s
        received = 0
        while received < len(peers):
            rem = deadline - time.monotonic()
            if rem <= 0:
                break
            try:
                _pid, resp = resp_q.get(timeout=rem)
            except queue.Empty:
                break
            received += 1
            if not resp:
                continue
            with self.lock:
                if self.role != "CANDIDATE" or self.current_term != term:
                    return
                resp_term = int(resp.get("term", 0))
                if resp_term > self.current_term:
                    self._become_follower_locked(resp_term)
                    self.last_heartbeat_mono = time.monotonic()
                    self.election_timeout_s = self._next_election_timeout()
                    return
                if resp.get("vote_granted"):
                    votes += 1
                    if votes >= self.majority:
                        break

        won = False
        with self.lock:
            if self.role == "CANDIDATE" and self.current_term == term:
                if votes >= self.majority:
                    won = True
                else:
                    # Reseta timer com novo jitter ao final da tentativa frustrada
                    # para que sobreviventes não sincronizem em split votes repetidos.
                    self.last_heartbeat_mono = time.monotonic()
                    self.election_timeout_s = self._next_election_timeout()
        if won:
            self._become_leader(term)

    def _become_leader(self, expected_term: int) -> None:
        with self.lock:
            if self.role != "CANDIDATE" or self.current_term != expected_term:
                return
            self.role = "LEADER"
            self.leader_id = self.store_id
            self.elections_won += 1
            next_idx = len(self.log) + 1
            self.next_index = {pid: next_idx for pid in self.remote_peers}
            self.match_index = {pid: 0 for pid in self.remote_peers}

            # Entrada NOOP no termo atual (Seção 5.4.2 / Seção 8 do paper):
            # garante que entradas anteriores ainda não confirmadas sejam commitadas
            # assim que a maioria confirmar o NOOP no termo atual.
            noop_idx = len(self.log) + 1
            noop_entry = {
                "index": noop_idx,
                "term": self.current_term,
                "type": "NOOP",
                "leader_id": self.store_id,
            }
            self.log.append(noop_entry)
            append_jsonl(self.log_path, [noop_entry])
            self.noop_index = noop_idx
            self._advance_commit_index_locked()

        self.log_raft("LEADER", f"Eleito LÍDER no term={expected_term} | noop_idx={noop_idx}")
        self.notify_dashboard(
            "LOG",
            {"message": f"[{self.store_id}] 👑 LÍDER ELEITO (term={expected_term}, noop_idx={noop_idx})"},
        )
        self.notify_dashboard("STORE_STATUS", self.get_status_snapshot())
        self._wakeup_all_replicators()

    def handle_request_vote(self, data: dict) -> dict:
        """Processa RequestVote aplicando voto único por termo e restrição de log atualizado (Seção 5.4.1)."""
        term = int(data.get("term", 0))
        candidate_id = data.get("candidate_id")
        cand_last_idx = int(data.get("last_log_index", 0))
        cand_last_term = int(data.get("last_log_term", 0))

        with self.lock:
            self.rpcs_received += 1
            if term < self.current_term:
                return {"term": self.current_term, "vote_granted": False}

            if term > self.current_term:
                self._become_follower_locked(term)

            my_last_term = self._last_log_term_locked()
            my_last_idx = self._last_log_index_locked()
            log_ok = (cand_last_term > my_last_term) or (
                cand_last_term == my_last_term and cand_last_idx >= my_last_idx
            )
            can_vote = self.voted_for in (None, candidate_id)

            if can_vote and log_ok:
                self.voted_for = candidate_id
                self._persist_meta_locked()
                self.last_heartbeat_mono = time.monotonic()
                self.election_timeout_s = self._next_election_timeout()
                self.log_raft("VOTE_GRANT", f"Votou em {candidate_id} para term={self.current_term}")
                return {"term": self.current_term, "vote_granted": True}

            return {"term": self.current_term, "vote_granted": False}

    # -----------------------------------------------------------------------
    # Replicação e Heartbeats (AppendEntries)
    # -----------------------------------------------------------------------

    def _replicate_to_peer(self, peer_id: str, term: int, bypass_pause: bool = False) -> bool:
        with self.lock:
            if (
                self.role != "LEADER"
                or self.current_term != term
                or (self.replication_paused and not bypass_pause)
            ):
                return False
            next_idx = max(1, self.next_index.get(peer_id, len(self.log) + 1))
            prev_idx = next_idx - 1
            prev_term = self._term_at_locked(prev_idx)
            entries = list(self.log[next_idx - 1 :])
            leader_commit = self.commit_index

        payload = {
            "term": term,
            "leader_id": self.store_id,
            "prev_log_index": prev_idx,
            "prev_log_term": prev_term,
            "entries": entries,
            "leader_commit": leader_commit,
        }
        resp = self._send_rpc(peer_id, "/raft/append_entries", payload)
        if not resp:
            return False

        with self.lock:
            if self.role != "LEADER" or self.current_term != term:
                return False
            resp_term = int(resp.get("term", 0))
            if resp_term > self.current_term:
                self._become_follower_locked(resp_term)
                self.last_heartbeat_mono = time.monotonic()
                return False

            if resp.get("success"):
                matched = prev_idx + len(entries)
                if matched > self.match_index.get(peer_id, 0):
                    self.match_index[peer_id] = matched
                self.next_index[peer_id] = max(self.next_index.get(peer_id, 1), matched + 1)
                self._advance_commit_index_locked()
                return True

            # Fast backup (Seção 5.3) com proteção contra corrida entre replicador e ReadIndex
            c_term = int(resp.get("conflict_term", 0))
            c_idx = int(resp.get("conflict_index", 1))
            if c_term == 0:
                new_next = max(1, c_idx)
            else:
                last_with_term = None
                for idx in range(len(self.log), 0, -1):
                    if self.log[idx - 1]["term"] == c_term:
                        last_with_term = idx
                        break
                if last_with_term is not None:
                    new_next = last_with_term + 1
                else:
                    new_next = max(1, c_idx)

            min_valid_next = self.match_index.get(peer_id, 0) + 1
            if self.next_index.get(peer_id, next_idx) == next_idx:
                self.next_index[peer_id] = max(min_valid_next, new_next)
            return False

    def _replicate_to_all_peers(
        self,
        term: int,
        peer_subset: list[str] | None = None,
        bypass_pause: bool = False,
    ) -> int:
        if not self.running:
            return 1
        peers = list(peer_subset) if peer_subset is not None else list(self.remote_peers.keys())
        if not peers:
            with self.lock:
                self._advance_commit_index_locked()
            return 1

        try:
            futures = [
                self.rpc_pool.submit(self._replicate_to_peer, pid, term, bypass_pause)
                for pid in peers
            ]
        except RuntimeError:
            return 1
        acks = 1
        for fut in as_completed(futures):
            try:
                if fut.result():
                    acks += 1
                    if acks >= self.majority and peer_subset is None:
                        break
            except Exception:
                pass
        return acks

    def handle_append_entries(self, data: dict) -> dict:
        term = int(data.get("term", 0))
        leader_id = data.get("leader_id")
        prev_idx = int(data.get("prev_log_index", 0))
        prev_term = int(data.get("prev_log_term", 0))
        entries = data.get("entries", [])
        leader_commit = int(data.get("leader_commit", 0))

        status_changed = False
        with self.lock:
            self.rpcs_received += 1
            if term < self.current_term:
                return {"term": self.current_term, "success": False}

            prev_commit = self.commit_index
            prev_len = len(self.log)
            prev_leader = self.leader_id
            prev_role = self.role

            self._become_follower_locked(term, leader_id=leader_id)
            self.last_heartbeat_mono = time.monotonic()

            if prev_idx > len(self.log):
                return {
                    "term": self.current_term,
                    "success": False,
                    "conflict_index": len(self.log) + 1,
                    "conflict_term": 0,
                }

            if prev_idx > 0 and self.log[prev_idx - 1]["term"] != prev_term:
                c_term = self.log[prev_idx - 1]["term"]
                c_idx = prev_idx
                while c_idx > 1 and self.log[c_idx - 2]["term"] == c_term:
                    c_idx -= 1
                self.log_conflicts_detected += 1
                self.log_raft(
                    "CONFLICT",
                    f"Conflito em prev_idx={prev_idx} (meu termo={c_term} != líder={prev_term}); backup -> {c_idx}",
                )
                return {
                    "term": self.current_term,
                    "success": False,
                    "conflict_index": c_idx,
                    "conflict_term": c_term,
                }

            # Resolução de conflitos e anexo atômico ao WAL
            to_append: list[dict] = []
            truncated = False
            for offset, new_entry in enumerate(entries):
                idx = prev_idx + 1 + offset
                if idx <= len(self.log):
                    if self.log[idx - 1]["term"] != int(new_entry["term"]):
                        # Trunca sufixo conflitante não-commitado
                        for dropped in self.log[idx - 1 :]:
                            self.log_conflicts_resolved += 1
                            conflict_rec = {
                                "index": dropped.get("index"),
                                "old_term": dropped.get("term"),
                                "new_term": int(new_entry["term"]),
                                "old_type": dropped.get("type"),
                                "old_request_id": dropped.get("request_id"),
                                "resolved_at_term": self.current_term,
                            }
                            self.resolved_conflicts.append(conflict_rec)
                            self.log_raft(
                                "TRUNCATE",
                                f"Resolvido conflito idx={dropped.get('index')} old_term={dropped.get('term')} "
                                f"req={dropped.get('request_id')} -> novo term={new_entry['term']}",
                            )
                            self.notify_dashboard(
                                "LOG",
                                {
                                    "message": (
                                        f"[{self.store_id}] TRUNCATE_CONFLICT idx={dropped.get('index')} "
                                        f"old_term={dropped.get('term')} req={dropped.get('request_id')} -> term={new_entry['term']}"
                                    )
                                },
                            )
                        self.log = self.log[: idx - 1]
                        truncated = True
                        entry_copy = dict(new_entry)
                        entry_copy["index"] = idx
                        self.log.append(entry_copy)
                        # Demais entradas seguintes serão anexadas direto
                        for rem in entries[offset + 1 :]:
                            next_i = len(self.log) + 1
                            rem_copy = dict(rem)
                            rem_copy["index"] = next_i
                            self.log.append(rem_copy)
                        break
                else:
                    entry_copy = dict(new_entry)
                    entry_copy["index"] = idx
                    self.log.append(entry_copy)
                    to_append.append(entry_copy)

            if truncated:
                atomic_rewrite_jsonl(self.log_path, self.log)
            elif to_append:
                append_jsonl(self.log_path, to_append)

            if leader_commit > self.commit_index:
                # Regra #5 da Figura 2 do Raft: avanço monotônico limitado ao último índice verificado neste RPC
                last_verified_idx = prev_idx + len(entries)
                new_commit = min(leader_commit, last_verified_idx, len(self.log))
                if new_commit > self.commit_index:
                    self.commit_index = new_commit
                    self._apply_committed_locked()

            status_changed = (
                self.commit_index != prev_commit
                or len(self.log) != prev_len
                or self.leader_id != prev_leader
                or self.role != prev_role
            )
            matched_idx = len(self.log)
            cur_term = self.current_term

        if status_changed:
            self.notify_dashboard("STORE_STATUS", self.get_status_snapshot())
        return {"term": cur_term, "success": True, "match_index": matched_idx}

    # -----------------------------------------------------------------------
    # Hooks de Falha Controlada (Família F2)
    # -----------------------------------------------------------------------

    def _consume_hook_locked(self, hook_name: str) -> dict | None:
        cfg = self.hooks.get(hook_name)
        if not cfg:
            return None
        remaining = int(cfg.get("trigger_after", 1)) - 1
        if remaining > 0:
            cfg["trigger_after"] = remaining
            return None
        return self.hooks.pop(hook_name)

    def _consume_hook(self, hook_name: str) -> dict | None:
        with self.lock:
            return self._consume_hook_locked(hook_name)

    def _execute_hook_action(self, hook_name: str, cfg: dict, context: str) -> None:
        mode = cfg.get("mode", "crash")
        if mode == "pause":
            pause_ms = int(cfg.get("pause_ms", 6000))
            self.log_raft("HOOK_PAUSE", f"{hook_name} ({context}) pausando por {pause_ms}ms")
            self.notify_dashboard(
                "LOG",
                {"message": f"[{self.store_id}] HOOK_PAUSE {hook_name} ({context}) {pause_ms}ms"},
            )
            time.sleep(pause_ms / 1000.0)
        elif mode == "crash":
            self.log_raft("HOOK_CRASH", f"{hook_name} ({context}) encerrando processo (os._exit(1))")
            self.notify_dashboard(
                "STORE_CRASHED",
                {
                    "hook": hook_name,
                    "context": context,
                    "message": f"[{self.store_id}] 💀 CRASH CONTROLADO em {hook_name} ({context})",
                },
            )
            time.sleep(0.05)  # breve janela apenas para flush do evento ao dashboard se houver
            os._exit(1)

    # -----------------------------------------------------------------------
    # API do Cliente/Sync: Write e Read
    # -----------------------------------------------------------------------

    def handle_write(self, data: dict) -> tuple[int, dict]:
        request_id = data["request_id"]
        client_id = data.get("client_id") or (request_id.split("-")[0] if "-" in request_id else "client")
        sync_node = data.get("sync_node", "unknown")
        fencing_token = data.get("fencing_token")
        if fencing_token is not None:
            fencing_token = int(fencing_token)

        with self.lock:
            if self.role != "LEADER":
                leader_url = self.all_peers.get(self.leader_id) if self.leader_id else None
                return 307, {
                    "status": "NOT_LEADER",
                    "store_id": self.store_id,
                    "term": self.current_term,
                    "leader_id": self.leader_id,
                    "leader_url": leader_url,
                }

            # Fast-path idempotente: pedido já foi commitado e aplicado anteriormente.
            # Como entradas aplicadas no log commitado do Raft são irreversíveis,
            # retornar o resultado original é sempre seguro e preserva linearizabilidade.
            if request_id in self.applied_requests:
                self.edge_dedup_hits += 1
                self.dedup_hits += 1
                orig = self.applied_requests[request_id]
                self.log_raft("DEDUP_HIT", f"req={request_id} já aplicado em R={orig['r_value']} (0 novo incremento)")
                self.notify_dashboard(
                    "LOG",
                    {"message": f"[{self.store_id}] DEDUP_HIT req={request_id} (R={orig['r_value']})"},
                )
                return 200, {
                    **orig,
                    "deduplicated": True,
                    "served_by": self.store_id,
                    "replicas_acked": self.majority,
                    "cluster_size": self.cluster_size,
                }

            # Validação antecipada de fencing token obsoleto
            if fencing_token is not None and fencing_token < self.max_fencing_token:
                self.edge_fencing_rejections += 1
                self.fencing_rejections += 1
                self.log_raft(
                    "FENCING_REJ",
                    f"Rejeitado req={request_id} fencing={fencing_token} < max={self.max_fencing_token}",
                )
                self.notify_dashboard(
                    "FENCING_REJECTED",
                    {
                        "request_id": request_id,
                        "fencing_token": fencing_token,
                        "max_fencing_token": self.max_fencing_token,
                        "message": f"[{self.store_id}] 🛡️ STALE_FENCING_TOKEN req={request_id} ({fencing_token} < {self.max_fencing_token})",
                    },
                )
                return 409, {
                    "status": "STALE_FENCING_TOKEN",
                    "store_id": self.store_id,
                    "request_id": request_id,
                    "fencing_token": fencing_token,
                    "max_fencing_token": self.max_fencing_token,
                    "r_value": self.counter,
                }

        # Hook F2 Momento 2a: após receber o pedido no líder, ANTES de anexar ao WAL
        hook_before = self._consume_hook("after_receive_before_append")
        if hook_before:
            self._execute_hook_action("after_receive_before_append", hook_before, f"req={request_id}")

        # Anexa entrada ao log/WAL (ou reutiliza entrada pendente com mesmo request_id)
        with self.lock:
            if self.role != "LEADER":
                leader_url = self.all_peers.get(self.leader_id) if self.leader_id else None
                return 307, {
                    "status": "NOT_LEADER",
                    "store_id": self.store_id,
                    "term": self.current_term,
                    "leader_id": self.leader_id,
                    "leader_url": leader_url,
                }

            if request_id in self.applied_requests:
                self.edge_dedup_hits += 1
                self.dedup_hits += 1
                orig = self.applied_requests[request_id]
                return 200, {
                    **orig,
                    "deduplicated": True,
                    "served_by": self.store_id,
                    "replicas_acked": self.majority,
                    "cluster_size": self.cluster_size,
                }

            existing_waiter = None
            for i in range(self.commit_index + 1, len(self.log) + 1):
                if self.log[i - 1].get("request_id") == request_id and i in self.pending_commits:
                    existing_waiter = self.pending_commits[i]
                    entry_idx = i
                    entry_term = self.log[i - 1]["term"]
                    break

            if existing_waiter is None:
                entry_idx = len(self.log) + 1
                entry_term = self.current_term
                new_entry = {
                    "index": entry_idx,
                    "term": entry_term,
                    "type": "WRITE",
                    "request_id": request_id,
                    "client_id": client_id,
                    "sync_node": sync_node,
                    "fencing_token": fencing_token,
                    "leader_id": self.store_id,
                }
                self.log.append(new_entry)
                append_jsonl(self.log_path, [new_entry])
                # Contagem de referências impede que o timeout de um chamador remova waiter ainda aguardado
                waiter = {"event": threading.Event(), "error": None, "result": None, "refs": 1}
                self.pending_commits[entry_idx] = waiter
            else:
                waiter = existing_waiter
                waiter["refs"] = waiter.get("refs", 1) + 1

            remote_list = list(self.remote_peers.keys())
            hook_repl = self._consume_hook_locked("during_replication")
            if hook_repl:
                # Impede replicação em background enquanto o hook M3 estiver em execução (pause ou pre-exit)
                self.replication_paused = True

        # Hook F2 Momento 3: durante a replicação às réplicas (após WAL local do líder)
        if hook_repl:
            try:
                rep_n = max(0, min(int(hook_repl.get("replicate_to_n", 0)), len(remote_list)))
                if rep_n > 0:
                    chosen = remote_list[:rep_n]
                    self._replicate_to_all_peers(entry_term, peer_subset=chosen, bypass_pause=True)
                self._execute_hook_action(
                    "during_replication",
                    hook_repl,
                    f"req={request_id}, idx={entry_idx}, replicate_to_n={rep_n}",
                )
            finally:
                with self.lock:
                    self.replication_paused = False

        # Dispara replicação imediata nas threads dedicadas sem esperar tick do heartbeat
        self._wakeup_all_replicators()

        deadline = time.monotonic() + self.commit_timeout_s
        while not waiter["event"].is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            waiter["event"].wait(timeout=min(remaining, self.heartbeat_s))
            if not waiter["event"].is_set():
                with self.lock:
                    if self.role != "LEADER":
                        break
                self._wakeup_all_replicators()

        if not waiter["event"].is_set() or waiter.get("error"):
            err = waiter.get("error") or "COMMIT_TIMEOUT_NO_QUORUM"
            with self.lock:
                waiter["refs"] = max(0, waiter.get("refs", 1) - 1)
                if waiter["refs"] <= 0 and self.pending_commits.get(entry_idx) is waiter:
                    self.pending_commits.pop(entry_idx, None)
            self.log_raft("UNKNOWN", f"req={request_id} idx={entry_idx} sem confirmação: {err}")
            return 503, {
                "status": "UNKNOWN",
                "store_id": self.store_id,
                "request_id": request_id,
                "reason": err,
                "term": entry_term,
                "log_index": entry_idx,
            }

        result = dict(waiter["result"])

        # Hook F2 Momento 2b: após commit em quórum e aplicação em R, ANTES do ACK ao cliente
        hook_after = self._consume_hook("after_commit_before_reply")
        if hook_after:
            self._execute_hook_action(
                "after_commit_before_reply",
                hook_after,
                f"req={request_id}, idx={entry_idx}, R={result.get('r_value')}",
            )

        if result.get("status") == "STALE_FENCING_TOKEN":
            return 409, {**result, "store_id": self.store_id}

        with self.lock:
            acks = self._count_replicated_for_index_locked(entry_idx)

        payload = {
            **result,
            "store_id": self.store_id,
            "served_by": self.store_id,
            "replicas_acked": acks,
            "cluster_size": self.cluster_size,
        }
        self.notify_dashboard("STORE_STATUS", self.get_status_snapshot())
        return 200, payload

    def handle_read(self, mode: str = "linearizable") -> tuple[int, dict]:
        """Atende leituras linearizáveis (Seção 8 / ReadIndex no líder com maioria) ou locais."""
        if mode == "local":
            with self.lock:
                # Sem rodada de quórum, até um líder isolado por partição pode servir estado defasado (Seção 8).
                return 200, {
                    "mode": "local",
                    "store_id": self.store_id,
                    "role": self.role,
                    "term": self.current_term,
                    "leader_id": self.leader_id,
                    "commit_index": self.commit_index,
                    "last_applied": self.last_applied,
                    "counter": self.counter,
                    "history_len": len(self.history),
                    "may_be_stale": True,
                    "history": list(self.history[-20:]),
                }

        # Leitura linearizável (Seção 8 do artigo / ReadIndex — Ongaro, 2014, §6.4)
        with self.lock:
            if self.role != "LEADER":
                leader_url = self.all_peers.get(self.leader_id) if self.leader_id else None
                return 307, {
                    "status": "NOT_LEADER",
                    "store_id": self.store_id,
                    "term": self.current_term,
                    "leader_id": self.leader_id,
                    "leader_url": leader_url,
                }
            term = self.current_term
            noop_idx = self.noop_index

        acks = self._replicate_to_all_peers(term)

        with self.lock:
            if self.role != "LEADER" or self.current_term != term:
                leader_url = self.all_peers.get(self.leader_id) if self.leader_id else None
                return 307, {
                    "status": "NOT_LEADER",
                    "store_id": self.store_id,
                    "term": self.current_term,
                    "leader_id": self.leader_id,
                    "leader_url": leader_url,
                }
            if acks < self.majority:
                return 503, {
                    "status": "UNKNOWN",
                    "store_id": self.store_id,
                    "reason": "READ_INDEX_QUORUM_FAILED",
                    "acks": acks,
                    "majority": self.majority,
                }
            # Requisito #1 da Seção 8: líder só responde após commitar uma entrada (NOOP) do termo atual
            if noop_idx > 0 and self.commit_index < noop_idx:
                return 503, {
                    "status": "UNKNOWN",
                    "store_id": self.store_id,
                    "reason": "READ_INDEX_NOOP_NOT_COMMITTED",
                    "noop_index": noop_idx,
                    "commit_index": self.commit_index,
                }
            read_index = self.commit_index
            self._apply_committed_locked()
            return 200, {
                "mode": "linearizable",
                "store_id": self.store_id,
                "role": self.role,
                "term": self.current_term,
                "read_index": read_index,
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "counter": self.counter,
                "history_len": len(self.history),
                "acks": acks,
                "history": list(self.history[-20:]),
            }

    def get_status_snapshot(self) -> dict:
        with self.lock:
            return {
                "store_id": self.store_id,
                "role": self.role,
                "term": self.current_term,
                "voted_for": self.voted_for,
                "leader_id": self.leader_id,
                "log_length": len(self.log),
                "last_log_term": self._last_log_term_locked(),
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "counter": self.counter,
                "history_len": len(self.history),
                "dedup_hits": self.dedup_hits,
                "edge_dedup_hits": self.edge_dedup_hits,
                "applied_dedup_hits": self.applied_dedup_hits,
                "fencing_rejections": self.fencing_rejections,
                "edge_fencing_rejections": self.edge_fencing_rejections,
                "applied_fencing_rejections": self.applied_fencing_rejections,
                "max_fencing_token": self.max_fencing_token,
                "log_conflicts_detected": self.log_conflicts_detected,
                "log_conflicts_resolved": self.log_conflicts_resolved,
                "resolved_conflicts": list(self.resolved_conflicts),
                "elections_started": self.elections_started,
                "elections_won": self.elections_won,
                "rpcs_sent": self.rpcs_sent,
                "rpcs_received": self.rpcs_received,
                "match_index": dict(self.match_index),
                "next_index": dict(self.next_index),
                "active_hooks": list(self.hooks.keys()),
                "omission": {
                    "drop_peers": sorted(self.omission_config.get("drop_peers", set())),
                    "drop_rate": self.omission_config.get("drop_rate", 0.0),
                },
                "recent_history": list(self.history[-10:]),
                "recent_log": [
                    {
                        "index": e.get("index"),
                        "term": e.get("term"),
                        "type": e.get("type", "WRITE"),
                        "request_id": e.get("request_id"),
                        "fencing_token": e.get("fencing_token"),
                        "sync_node": e.get("sync_node"),
                    }
                    for e in self.log[-16:]
                ],
            }

    def get_full_state(self) -> dict:
        with self.lock:
            return {
                "store_id": self.store_id,
                "role": self.role,
                "term": self.current_term,
                "voted_for": self.voted_for,
                "leader_id": self.leader_id,
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "counter": self.counter,
                "max_fencing_token": self.max_fencing_token,
                "dedup_hits": self.dedup_hits,
                "edge_dedup_hits": self.edge_dedup_hits,
                "applied_dedup_hits": self.applied_dedup_hits,
                "fencing_rejections": self.fencing_rejections,
                "edge_fencing_rejections": self.edge_fencing_rejections,
                "applied_fencing_rejections": self.applied_fencing_rejections,
                "log_conflicts_detected": self.log_conflicts_detected,
                "log_conflicts_resolved": self.log_conflicts_resolved,
                "resolved_conflicts": list(self.resolved_conflicts),
                "history": list(self.history),
                "applied_requests": dict(self.applied_requests),
                "log": list(self.log),
            }

    def handle_fault_admin(self, data: dict) -> dict:
        action = data.get("action")
        if action == "set_hook":
            hook_name = data["hook"]
            valid = {
                "after_receive_before_append",
                "after_commit_before_reply",
                "during_replication",
            }
            if hook_name not in valid:
                return {"status": "error", "error": f"Hook inválido: {hook_name}"}
            cfg = {
                "mode": data.get("mode", "crash"),
                "pause_ms": int(data.get("pause_ms", 6000)),
                "replicate_to_n": int(data.get("replicate_to_n", 0)),
                "trigger_after": int(data.get("trigger_after", 1)),
            }
            with self.lock:
                self.hooks[hook_name] = cfg
            self.log_raft("HOOK_ARMED", f"{hook_name}={cfg}")
            return {"status": "ok", "hook": hook_name, "config": cfg}

        if action == "clear_hooks":
            with self.lock:
                self.hooks.clear()
                self.replication_paused = False
            return {"status": "ok", "hooks": []}

        if action == "set_omission":
            drop_peers = set(data.get("drop_peers", []))
            drop_rate = float(data.get("drop_rate", 0.0))
            with self.lock:
                self.omission_config = {"drop_peers": drop_peers, "drop_rate": drop_rate}
            self.log_raft("OMISSION", f"drop_peers={sorted(drop_peers)} drop_rate={drop_rate}")
            return {
                "status": "ok",
                "drop_peers": sorted(drop_peers),
                "drop_rate": drop_rate,
            }

        if action == "reset":
            self.reset_state()
            return {"status": "ok", "store_id": self.store_id}

        if action == "crash":
            self.log_raft("ADMIN_CRASH", "Crash controlado solicitado via /admin/fault")
            self.notify_dashboard(
                "STORE_CRASHED",
                {"message": f"[{self.store_id}] 💀 CRASH CONTROLADO via /admin/fault"},
            )
            threading.Timer(0.05, lambda: os._exit(1)).start()
            return {"status": "crashing", "store_id": self.store_id}

        return {"status": "error", "error": f"Ação desconhecida: {action}"}


# ---------------------------------------------------------------------------
# Servidor HTTP do Cluster Store
# ---------------------------------------------------------------------------
def make_store_handler(store_node: RaftStoreNode):
    class StoreHTTPHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def _send_json(self, code: int, payload: dict) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                data = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                self._send_json(400, {"error": "JSON inválido"})
                return

            if self.path == "/raft/request_vote":
                self._send_json(200, store_node.handle_request_vote(data))
            elif self.path == "/raft/append_entries":
                self._send_json(200, store_node.handle_append_entries(data))
            elif self.path == "/store/write":
                code, resp = store_node.handle_write(data)
                self._send_json(code, resp)
            elif self.path == "/admin/fault":
                resp = store_node.handle_fault_admin(data)
                code = 400 if resp.get("status") == "error" else 200
                self._send_json(code, resp)
            else:
                self._send_json(404, {"error": "Endpoint não encontrado"})

        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path == "/store/status":
                self._send_json(200, store_node.get_status_snapshot())
            elif parsed.path == "/store/state":
                self._send_json(200, store_node.get_full_state())
            elif parsed.path == "/store/read":
                qs = urllib.parse.parse_qs(parsed.query)
                mode = qs.get("mode", ["linearizable"])[0]
                code, resp = store_node.handle_read(mode=mode)
                self._send_json(code, resp)
            else:
                self._send_json(404, {"error": "Endpoint não encontrado"})

    return StoreHTTPHandler


def run_store_server() -> None:
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
    node = RaftStoreNode()
    node.start()
    server = ThreadingHTTPServer(("0.0.0.0", node.port), make_store_handler(node))
    print(
        f"[INIT] Store Raft {node.store_id} ouvindo na porta {node.port} "
        f"| peers={sorted(node.all_peers.keys())} | data_dir={node.data_dir}",
        flush=True,
    )
    server.serve_forever()


if __name__ == "__main__":
    run_store_server()
