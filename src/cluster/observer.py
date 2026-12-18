"""
observer.py — Verificador Passivo de Exclusão Mútua e Coletor de Auditoria (TP3)
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Mantém o papel passivo de instrumentação do TP2:
  - Recebe BEGIN e END dos nós do Cluster Sync para acusar sobreposições na SC.
  - Consolida eventos de auditoria enviados pelos clientes (ATTEMPT / FINAL)
    em /audit/client e expõe /audit/report para verificação cruzada pelo
    verifier.py e coleta de latências p50/p95.
"""

import json
import os
import queue
import signal
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DASHBOARD_URL = os.environ.get("DASHBOARD_URL", "http://dashboard:8080")

_dashboard_queue: queue.Queue = queue.Queue(maxsize=40)
_dashboard_worker_lock = threading.Lock()
_dashboard_worker_started = False


def _dashboard_worker_loop():
    while True:
        payload = _dashboard_queue.get()
        try:
            url = DASHBOARD_URL
            if url:
                body = json.dumps(payload).encode("utf-8")
                req = urllib.request.Request(
                    f"{url}/event",
                    data=body,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=0.4) as resp:
                    resp.read()
        except Exception:
            pass
        finally:
            _dashboard_queue.task_done()


def _ensure_dashboard_worker():
    global _dashboard_worker_started
    if _dashboard_worker_started:
        return
    with _dashboard_worker_lock:
        if not _dashboard_worker_started:
            threading.Thread(target=_dashboard_worker_loop, daemon=True).start()
            _dashboard_worker_started = True


def notify_dashboard(payload):
    if not DASHBOARD_URL:
        return
    _ensure_dashboard_worker()
    try:
        _dashboard_queue.put_nowait(payload)
    except queue.Full:
        try:
            _dashboard_queue.get_nowait()
            _dashboard_queue.task_done()
        except queue.Empty:
            pass
        try:
            _dashboard_queue.put_nowait(payload)
        except queue.Full:
            pass


# ---------------------------------------------------------------------------
# Estado global do observador (thread-safe)
# ---------------------------------------------------------------------------
lock = threading.Lock()

active_entries: set[tuple[str, str]] = set()
total_completed = 0
overlap_events = 0
max_concurrent = 0

history: list[dict] = []
MAX_HISTORY = 1000

# Auditoria TP3 dos clientes
client_attempts: list[dict] = []
client_finals: dict[str, dict] = {}


class ObserverHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _write_json(self, code: int, payload: dict):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        global total_completed, overlap_events, max_concurrent

        length = int(self.headers.get("Content-Length", 0))
        data = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}

        if self.path == "/reset":
            with lock:
                active_entries.clear()
                total_completed = 0
                overlap_events = 0
                max_concurrent = 0
                history.clear()
                client_attempts.clear()
                client_finals.clear()
            self._write_json(200, {"status": "ok"})
            return

        if self.path == "/audit/client":
            ev_kind = data.get("event", "ATTEMPT")
            req_id = data.get("request_id")
            with lock:
                rec = dict(data)
                rec.setdefault("ts", time.time())
                if ev_kind == "ATTEMPT":
                    client_attempts.append(rec)
                elif ev_kind == "FINAL" and req_id:
                    client_finals[req_id] = rec
            self._write_json(200, {"status": "ok"})
            return

        if self.path != "/event":
            self._write_json(404, {"error": "Endpoint não encontrado"})
            return

        event_type = data["event"]  # "BEGIN" ou "END"
        node_id = data["node_id"]
        req_id = data["request_id"]
        ts = time.time()

        with lock:
            # Garante exclusão mútua verificando sobreposição de intervalos BEGIN/END em active_entries
            current_count = len(active_entries)
            if event_type == "BEGIN":
                active_entries.add((node_id, req_id))
                current_count = len(active_entries)
                if current_count > max_concurrent:
                    max_concurrent = current_count
                active_nodes_list = [n for n, _ in active_entries]
                if current_count > 1:
                    overlap_events += 1
                    print(
                        f"[VIOLACAO] Sobreposicao detectada! Ativos: {active_nodes_list} | req={req_id}",
                        flush=True,
                    )
                else:
                    print(
                        f"[OBSERVER] BEGIN | node={node_id} | req={req_id} | ativos={current_count}",
                        flush=True,
                    )
            elif event_type == "END":
                active_entries.discard((node_id, req_id))
                total_completed += 1
                print(
                    f"[OBSERVER] END   | node={node_id} | req={req_id} | ativos={len(active_entries)}",
                    flush=True,
                )

            if len(history) >= MAX_HISTORY:
                history.pop(0)
            history.append(
                {
                    "ts": ts,
                    "event": event_type,
                    "node": node_id,
                    "req_id": req_id,
                    "active": len(active_entries),
                }
            )
            is_overlap = event_type == "BEGIN" and current_count > 1
            active_cnt = len(active_entries)
            active_nodes_now = sorted(list(set(n for n, _ in active_entries)))

        notify_dashboard(
            {
                "type": "OBSERVER",
                "event": event_type,
                "node_id": node_id,
                "request_id": req_id,
                "overlap": is_overlap,
                "active_count": active_cnt,
                "active_nodes": active_nodes_now,
            }
        )
        self._write_json(200, {"status": "ok"})

    def do_GET(self):
        if self.path == "/stats":
            with lock:
                payload = {
                    "active_now": [n for n, _ in active_entries],
                    "total_completed": total_completed,
                    "overlap_events": overlap_events,
                    "max_concurrent": max_concurrent,
                }
            self._write_json(200, payload)
        elif self.path == "/audit/report":
            with lock:
                finals = dict(client_finals)
                attempts = list(client_attempts)
            committed = sum(1 for v in finals.values() if v.get("outcome") == "COMMITTED")
            unknown = sum(1 for v in finals.values() if v.get("outcome") == "UNKNOWN")
            stale_fencing = sum(
                1 for v in finals.values() if v.get("outcome") == "STALE_FENCING_TOKEN"
            )
            not_applied = sum(
                1 for v in finals.values() if v.get("outcome") == "NOT_APPLIED"
            )
            total_retries = sum(max(0, int(v.get("attempts", 1)) - 1) for v in finals.values())
            dedup_hits = sum(1 for v in finals.values() if v.get("deduplicated"))
            self._write_json(
                200,
                {
                    "summary": {
                        "total_requests": len(finals),
                        "committed": committed,
                        "unknown": unknown,
                        "stale_fencing": stale_fencing,
                        "not_applied": not_applied,
                        "total_attempts": len(attempts),
                        "total_retries": total_retries,
                        "client_dedup_hits": dedup_hits,
                    },
                    "final_by_request": finals,
                    "attempts": attempts,
                },
            )
        else:
            self.send_response(404)
            self.end_headers()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
    print("[OBSERVER] Iniciando na porta 9000...", flush=True)
    server = ThreadingHTTPServer(("0.0.0.0", 9000), ObserverHandler)
    server.serve_forever()
