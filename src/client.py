"""
client.py — Gerador de Carga do Cluster Sync + Rastreamento TP3
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Envia de 10 a 50 pedidos sequenciais identificados por request_id = (CLIENT_ID, seq).
Diferenciais do TP3:
  - Timeout configurável (CLIENT_TIMEOUT, padrão 8.0s) para distinguir respostas
    lenta/perdida e classificar resultado desconhecido (UNKNOWN).
  - Reenvios preservam estritamente o MESMO request_id para acionar e comprovar
    a deduplicação atômica no Cluster Store Raft.
  - Medição de latência total por pedido com relógio monotônico (p50/p95).
  - Registro estruturado de tentativas e resultados finais no Observer e em JSONL.
"""

import json
import os
import random
import signal
import time
import urllib.error
import urllib.request

# ---------------------------------------------------------------------------
# Configuração via variáveis de ambiente
# ---------------------------------------------------------------------------
CLIENT_ID = os.environ.get("CLIENT_ID", "client1")
TARGET_URL = os.environ.get("TARGET_URL", "http://node1:8000").rstrip("/")
OBSERVER_URL = os.environ.get("OBSERVER_URL", "http://observer:9000").rstrip("/")
NUM_REQUESTS = int(os.environ.get("NUM_REQUESTS", "10"))
MIN_SLEEP = float(os.environ.get("CLIENT_MIN_SLEEP", "1.0"))
MAX_SLEEP = float(os.environ.get("CLIENT_MAX_SLEEP", "5.0"))
RANDOM_SEED = int(os.environ.get("RANDOM_SEED", "42"))

CLIENT_TIMEOUT = float(os.environ.get("CLIENT_TIMEOUT", "8.0"))
CLIENT_MAX_RETRIES = int(os.environ.get("CLIENT_MAX_RETRIES", "12"))
RETRY_BASE_DELAY = float(os.environ.get("RETRY_BASE_DELAY", "0.5"))
RETRY_MAX_DELAY = float(os.environ.get("RETRY_MAX_DELAY", "2.0"))
CLIENT_LOG_DIR = os.environ.get("CLIENT_LOG_DIR", "/data/clients")

rng = random.Random(f"{RANDOM_SEED}-{CLIENT_ID}")


def append_local_log(record: dict) -> None:
    if not CLIENT_LOG_DIR:
        return
    try:
        os.makedirs(CLIENT_LOG_DIR, exist_ok=True)
        path = os.path.join(CLIENT_LOG_DIR, f"{CLIENT_ID}.jsonl")
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    except OSError:
        pass


def send_audit(record: dict) -> None:
    append_local_log(record)
    if not OBSERVER_URL:
        return
    body = json.dumps(record, ensure_ascii=False).encode("utf-8")
    for _ in range(3):
        try:
            req = urllib.request.Request(
                f"{OBSERVER_URL}/audit/client",
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                resp.read()
            return
        except Exception:
            time.sleep(0.2)


def send_once(url: str, body: bytes, timeout_s: float) -> tuple[str, int, dict]:
    """Executa uma tentativa HTTP POST e classifica o desfecho."""
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            if resp.status == 200 and data.get("status") == "COMMITTED":
                return "COMMITTED", 200, data
            return data.get("status", "UNKNOWN"), resp.status, data
    except urllib.error.HTTPError as e:
        try:
            raw = e.read().decode("utf-8", errors="replace")
        finally:
            e.close()
        try:
            parsed = json.loads(raw) if raw else {}
            data = parsed if isinstance(parsed, dict) else {"raw": raw}
        except json.JSONDecodeError:
            data = {"raw": raw}
        if e.code == 409:
            return "STALE_FENCING_TOKEN", 409, data
        return "UNKNOWN_HTTP", e.code, data
    except TimeoutError:
        return "UNKNOWN_TIMEOUT", 0, {"reason": "CLIENT_HTTP_TIMEOUT"}
    except Exception as e:
        msg = str(e)
        if "timed out" in msg.lower():
            return "UNKNOWN_TIMEOUT", 0, {"reason": msg}
        return "CONNECT_ERROR", 0, {"reason": msg}


def execute_request_with_retries(seq: int) -> dict:
    """Envia uma operação mantendo request_id idempotente e registra tentativas/resultado no Observer."""
    req_id = f"{CLIENT_ID}-{seq:03d}"
    body = json.dumps(
        {"resource": "R", "request_id": req_id, "client_id": CLIENT_ID}
    ).encode("utf-8")

    req_start = time.monotonic()
    saw_unknown = False
    last_data: dict = {}

    max_attempts = 1 + max(0, CLIENT_MAX_RETRIES)
    for attempt in range(1, max_attempts + 1):
        att_start = time.monotonic()
        outcome, http_code, data = send_once(
            f"{TARGET_URL}/client/request", body, CLIENT_TIMEOUT
        )
        att_ms = (time.monotonic() - att_start) * 1000.0
        last_data = data

        send_audit(
            {
                "event": "ATTEMPT",
                "client_id": CLIENT_ID,
                "request_id": req_id,
                "seq": seq,
                "attempt": attempt,
                "outcome": outcome,
                "http_code": http_code,
                "attempt_latency_ms": round(att_ms, 2),
                "store_leader": data.get("store_leader"),
                "term": data.get("term"),
                "log_index": data.get("log_index"),
                "r_value": data.get("r_value"),
                "deduplicated": bool(data.get("deduplicated", False)),
                "reason": data.get("reason"),
            }
        )

        if outcome == "COMMITTED":
            total_ms = (time.monotonic() - req_start) * 1000.0
            final_rec = {
                "event": "FINAL",
                "client_id": CLIENT_ID,
                "request_id": req_id,
                "seq": seq,
                "outcome": "COMMITTED",
                "attempts": attempt,
                "latency_ms": round(total_ms, 2),
                "wait_ms": round(float(data.get("wait_ms", 0.0)), 2),
                "fencing_token": data.get("fencing_token"),
                "store_leader": data.get("store_leader"),
                "term": data.get("term"),
                "log_index": data.get("log_index"),
                "r_value": data.get("r_value"),
                "deduplicated": bool(data.get("deduplicated", False)),
                "replicas_acked": data.get("replicas_acked"),
            }
            send_audit(final_rec)
            return final_rec

        if outcome == "STALE_FENCING_TOKEN":
            total_ms = (time.monotonic() - req_start) * 1000.0
            final_rec = {
                "event": "FINAL",
                "client_id": CLIENT_ID,
                "request_id": req_id,
                "seq": seq,
                "outcome": "STALE_FENCING_TOKEN",
                "attempts": attempt,
                "latency_ms": round(total_ms, 2),
                "reason": data.get("reason", "STALE_FENCING_TOKEN"),
            }
            send_audit(final_rec)
            return final_rec

        # Inclui respostas HTTP 200 com status="UNKNOWN" para nunca rebaixar indeterminado a NOT_APPLIED
        if "UNKNOWN" in outcome:
            saw_unknown = True

        print(
            f"[{CLIENT_ID}] {req_id} tentativa {attempt}/{max_attempts} -> {outcome} "
            f"({data.get('reason', '')}); reenviando com mesmo request_id...",
            flush=True,
        )
        if attempt < max_attempts:
            delay = min(
                RETRY_MAX_DELAY,
                RETRY_BASE_DELAY * (1.4 ** (attempt - 1)),
            ) + rng.uniform(0.0, 0.2)
            time.sleep(delay)

    total_ms = (time.monotonic() - req_start) * 1000.0
    final_outcome = "UNKNOWN" if saw_unknown else "NOT_APPLIED"
    final_rec = {
        "event": "FINAL",
        "client_id": CLIENT_ID,
        "request_id": req_id,
        "seq": seq,
        "outcome": final_outcome,
        "attempts": max_attempts,
        "latency_ms": round(total_ms, 2),
        "reason": last_data.get("reason", final_outcome),
    }
    send_audit(final_rec)
    return final_rec


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
    print(
        f"[{CLIENT_ID}] Iniciando {NUM_REQUESTS} pedidos para {TARGET_URL} "
        f"(timeout={CLIENT_TIMEOUT}s, max_retries={CLIENT_MAX_RETRIES})",
        flush=True,
    )

    for seq in range(1, NUM_REQUESTS + 1):
        res = execute_request_with_retries(seq)
        print(
            f"[{CLIENT_ID}] {res['request_id']} -> {res['outcome']} "
            f"| att={res['attempts']} | lat={res['latency_ms']:.2f}ms "
            f"| R={res.get('r_value')} | dedup={res.get('deduplicated', False)} "
            f"| leader={res.get('store_leader')}",
            flush=True,
        )

        if seq < NUM_REQUESTS and MAX_SLEEP > 0:
            time.sleep(rng.uniform(MIN_SLEEP, MAX_SLEEP))

    print(f"[{CLIENT_ID}] Concluiu todos os {NUM_REQUESTS} pedidos.", flush=True)
