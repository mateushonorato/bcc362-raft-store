#!/usr/bin/env python3
"""
verifier.py — Verificador Oficial de Replicação, Deduplicação e Segurança (TP3)
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Cruza os registros de auditoria dos clientes (via Observer /audit/report ou JSONL)
com o estado reconstruído das réplicas do Cluster Store Raft (/store/state).

Classifica cada pedido único em exatamente uma das 4 categorias da Seção 8:
  1. applied_once     — aplicado exatamente 1 vez no histórico de R
  2. applied_multiple — aplicado > 1 vez (DEVE ser 0; acusa falha de deduplicação)
  3. not_applied      — não consta em R e não terminou como UNKNOWN
  4. unknown          — cliente encerrou em estado UNKNOWN (ou sem quórum legível),
                        informando ainda se consta ou não no histórico de R

Verifica também:
  - Perdas de pedidos confirmados (lost_confirmed == 0)
  - Exclusão mútua no Cluster Sync (overlap_events == 0)
  - Integridade counter == len(history) == len(unique(history.request_id))
  - Convergência entre todas as réplicas vivas do Cluster Store
  - Latências p50 e p95, reenvios, deduplicações, fencing e conflitos de log
"""

import argparse
import json
import math
import sys
import time
import urllib.request
from collections import Counter


def fetch_json(url: str, timeout: float = 2.0) -> dict | None:
    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    k = (len(sorted_vals) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return float(sorted_vals[int(k)])
    return float(sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f))


def _pick_authoritative_replica(replica_states: dict[str, dict]) -> dict | None:
    """Seleciona a réplica autoritativa pelo maior commit_index (State Machine Safety, Fig. 3).

    Evita que uma réplica isolada em minoria que apenas inflou `term` em eleições
    frustradas supere a maioria saudável quando há divergência não-convergida.
    """
    if not replica_states:
        return None
    candidates = list(replica_states.values())
    candidates.sort(
        key=lambda s: (
            int(s.get("commit_index", 0)),
            int(s.get("last_applied", 0)),
            int(s.get("term", 0)),
            1 if s.get("role") == "LEADER" else 0,
        ),
        reverse=True,
    )
    return candidates[0]


def verify_from_snapshots(
    observer_stats: dict | None,
    audit_report: dict | None,
    replica_states: dict[str, dict],
    total_cluster_replicas: int = 3,
    require_convergence: bool = True,
) -> dict:
    """Executa toda a lógica de verificação a partir de snapshots já coletados."""
    obs_stats = observer_stats or {}
    audit = audit_report or {}
    final_by_request: dict[str, dict] = audit.get("final_by_request", {}) or {}
    attempts: list[dict] = audit.get("attempts", []) or []

    majority = (total_cluster_replicas // 2) + 1
    alive_count = len(replica_states)
    quorum_readable = alive_count >= majority

    auth_state = _pick_authoritative_replica(replica_states)
    auth_history = auth_state.get("history", []) if auth_state else []
    auth_req_counts = Counter(
        h.get("request_id") for h in auth_history if h.get("request_id")
    )

    # Checa também todas as réplicas individualmente quanto a duplicação ou divergência
    per_replica_summary: dict[str, dict] = {}
    all_replicas_integrity_ok = True
    signatures: set[tuple] = set()

    for sid, st in sorted(replica_states.items()):
        hist = st.get("history", [])
        req_ids = [h.get("request_id") for h in hist if h.get("request_id")]
        counts = Counter(req_ids)
        dup_ids = sorted(rid for rid, cnt in counts.items() if cnt > 1)
        counter_val = int(st.get("counter", 0))
        integrity_ok = (
            len(dup_ids) == 0
            and counter_val == len(hist)
            and counter_val == len(set(req_ids))
        )
        if not integrity_ok:
            all_replicas_integrity_ok = False

        signatures.add((counter_val, tuple(req_ids), int(st.get("commit_index", 0))))
        per_replica_summary[sid] = {
            "role": st.get("role"),
            "term": st.get("term"),
            "commit_index": st.get("commit_index"),
            "last_applied": st.get("last_applied"),
            "counter": counter_val,
            "history_len": len(hist),
            "duplicate_request_ids": dup_ids,
            "integrity_ok": integrity_ok,
            "dedup_hits": int(st.get("dedup_hits", 0)),
            "fencing_rejections": int(st.get("fencing_rejections", 0)),
            "log_conflicts_detected": int(st.get("log_conflicts_detected", 0)),
            "log_conflicts_resolved": int(st.get("log_conflicts_resolved", 0)),
        }

    replicas_converged = alive_count > 0 and len(signatures) == 1

    # Classificação nas 4 categorias exigidas pela Seção 8
    classified: dict[str, list[str]] = {
        "applied_once": [],
        "applied_multiple": [],
        "not_applied": [],
        "unknown": [],
    }
    lost_confirmed: list[str] = []
    unknown_present_in_r: list[str] = []
    unknown_absent_in_r: list[str] = []

    all_request_ids = sorted(set(final_by_request.keys()) | set(auth_req_counts.keys()))

    for rid in all_request_ids:
        cnt = auth_req_counts.get(rid, 0)
        # Se qualquer réplica tiver > 1 entrada para rid, acusa imediatamente
        max_cnt_any = max(
            (
                Counter(
                    h.get("request_id") for h in st.get("history", []) if h.get("request_id")
                ).get(rid, 0)
                for st in replica_states.values()
            ),
            default=cnt,
        )
        final_info = final_by_request.get(rid)
        outcome = final_info.get("outcome") if final_info else None

        if max_cnt_any > 1:
            classified["applied_multiple"].append(rid)
        # Sem quórum legível, ausência no estado minoritário é tratada como 'unknown' e não perda confirmada
        elif not quorum_readable and (outcome != "COMMITTED" or cnt == 0):
            classified["unknown"].append(rid)
            if cnt == 1:
                unknown_present_in_r.append(rid)
            else:
                unknown_absent_in_r.append(rid)
        elif outcome == "UNKNOWN":
            classified["unknown"].append(rid)
            if cnt == 1:
                unknown_present_in_r.append(rid)
            else:
                unknown_absent_in_r.append(rid)
        elif cnt == 1:
            classified["applied_once"].append(rid)
        else:
            classified["not_applied"].append(rid)
            if outcome == "COMMITTED":
                lost_confirmed.append(rid)

    # Latências p50 e p95 (pedidos confirmados)
    latencies = sorted(
        float(v["latency_ms"])
        for v in final_by_request.values()
        if v.get("outcome") == "COMMITTED" and v.get("latency_ms") is not None
    )
    latency_p50_ms = round(percentile(latencies, 50.0), 2)
    latency_p95_ms = round(percentile(latencies, 95.0), 2)

    committed_count = sum(
        1 for v in final_by_request.values() if v.get("outcome") == "COMMITTED"
    )
    total_retries = sum(
        max(0, int(v.get("attempts", 1)) - 1) for v in final_by_request.values()
    )
    client_dedup_hits = sum(
        1 for v in final_by_request.values() if v.get("deduplicated")
    )
    edge_dedup_sum = 0
    applied_dedup_max = 0
    edge_fencing_sum = 0
    applied_fencing_max = 0
    for st in replica_states.values():
        if "edge_dedup_hits" in st or "applied_dedup_hits" in st:
            edge_dedup_sum += int(st.get("edge_dedup_hits", 0))
            applied_dedup_max = max(applied_dedup_max, int(st.get("applied_dedup_hits", 0)))
        else:
            edge_dedup_sum += int(st.get("dedup_hits", 0))

        if "edge_fencing_rejections" in st or "applied_fencing_rejections" in st:
            edge_fencing_sum += int(st.get("edge_fencing_rejections", 0))
            applied_fencing_max = max(
                applied_fencing_max, int(st.get("applied_fencing_rejections", 0))
            )
        else:
            edge_fencing_sum += int(st.get("fencing_rejections", 0))

    store_dedup_hits = edge_dedup_sum + applied_dedup_max
    fencing_rejections = edge_fencing_sum + applied_fencing_max
    log_conflicts_detected = sum(
        int(st.get("log_conflicts_detected", 0)) for st in replica_states.values()
    )
    log_conflicts_resolved = sum(
        int(st.get("log_conflicts_resolved", 0)) for st in replica_states.values()
    )

    overlap_events = int(obs_stats.get("overlap_events", 0))
    max_concurrent = int(obs_stats.get("max_concurrent", 0))

    safety_passed = (
        len(classified["applied_multiple"]) == 0
        and len(lost_confirmed) == 0
        and overlap_events == 0
        and all_replicas_integrity_ok
        and (replicas_converged or not require_convergence)
    )

    return {
        "passed": safety_passed,
        "authoritative_store": auth_state.get("store_id") if auth_state else None,
        "quorum_readable": quorum_readable,
        "alive_replicas": alive_count,
        "total_cluster_replicas": total_cluster_replicas,
        "replicas_converged": replicas_converged,
        "all_replicas_integrity_ok": all_replicas_integrity_ok,
        "r_counter": int(auth_state.get("counter", 0)) if auth_state else 0,
        "r_history_len": len(auth_history),
        "sync_verification": {
            "total_completed": int(obs_stats.get("total_completed", 0)),
            "overlap_events": overlap_events,
            "max_concurrent": max_concurrent,
        },
        "client_summary": {
            "total_unique_requests": len(final_by_request),
            "committed": committed_count,
            "unknown_final": sum(
                1 for v in final_by_request.values() if v.get("outcome") == "UNKNOWN"
            ),
            "stale_fencing": sum(
                1
                for v in final_by_request.values()
                if v.get("outcome") == "STALE_FENCING_TOKEN"
            ),
            "not_applied_final": sum(
                1
                for v in final_by_request.values()
                if v.get("outcome") == "NOT_APPLIED"
            ),
            "total_attempts": len(attempts),
            "total_retries": total_retries,
            "client_dedup_hits": client_dedup_hits,
            "latency_p50_ms": latency_p50_ms,
            "latency_p95_ms": latency_p95_ms,
        },
        "classification_counts": {
            "applied_once": len(classified["applied_once"]),
            "applied_multiple": len(classified["applied_multiple"]),
            "not_applied": len(classified["not_applied"]),
            "unknown": len(classified["unknown"]),
        },
        "classification": classified,
        "unknown_breakdown": {
            "present_in_r": len(unknown_present_in_r),
            "absent_in_r": len(unknown_absent_in_r),
            "present_ids": unknown_present_in_r,
            "absent_ids": unknown_absent_in_r,
        },
        "lost_confirmed_count": len(lost_confirmed),
        "lost_confirmed": lost_confirmed,
        "store_metrics": {
            "dedup_hits": max(store_dedup_hits, client_dedup_hits),
            "store_dedup_hits_sum": store_dedup_hits,
            "fencing_rejections": fencing_rejections,
            "log_conflicts_detected": log_conflicts_detected,
            "log_conflicts_resolved": log_conflicts_resolved,
        },
        "replicas": per_replica_summary,
    }


def collect_and_verify(
    observer_url: str,
    store_urls: list[str],
    wait_converge_s: float = 0.0,
    require_convergence: bool = True,
) -> dict:
    """Coleta snapshots via HTTP e executa a verificação completa."""
    obs_stats = fetch_json(f"{observer_url.rstrip('/')}/stats")
    audit_report = fetch_json(f"{observer_url.rstrip('/')}/audit/report")

    deadline = time.monotonic() + max(0.0, wait_converge_s)
    replica_states: dict[str, dict] = {}
    report: dict = {}

    while True:
        replica_states = {}
        for url in store_urls:
            st = fetch_json(f"{url.rstrip('/')}/store/state", timeout=2.5)
            if st and st.get("store_id"):
                replica_states[st["store_id"]] = st

        report = verify_from_snapshots(
            observer_stats=obs_stats,
            audit_report=audit_report,
            replica_states=replica_states,
            total_cluster_replicas=len(store_urls),
            require_convergence=require_convergence,
        )
        if report["replicas_converged"] or time.monotonic() >= deadline:
            break
        time.sleep(0.25)
        obs_stats = fetch_json(f"{observer_url.rstrip('/')}/stats") or obs_stats
        audit_report = (
            fetch_json(f"{observer_url.rstrip('/')}/audit/report") or audit_report
        )

    return report


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Verificador oficial do TP3 (Cluster Sync + Cluster Store Raft)"
    )
    parser.add_argument(
        "--observer",
        default="http://localhost:9000",
        help="URL base do Observer (default: http://localhost:9000)",
    )
    parser.add_argument(
        "--stores",
        default="http://localhost:7001,http://localhost:7002,http://localhost:7003",
        help="Lista separada por vírgula das URLs das réplicas do Store",
    )
    parser.add_argument(
        "--wait-converge",
        type=float,
        default=3.0,
        help="Tempo máximo (s) para aguardar convergência entre réplicas vivas",
    )
    parser.add_argument(
        "--no-require-convergence",
        action="store_true",
        help="Não falhar se uma réplica estiver propositalmente isolada/atrasada",
    )
    parser.add_argument("--out", default=None, help="Arquivo JSON para salvar relatório")
    args = parser.parse_args()

    store_urls = [u.strip() for u in args.stores.split(",") if u.strip()]
    report = collect_and_verify(
        observer_url=args.observer,
        store_urls=store_urls,
        wait_converge_s=args.wait_converge,
        require_convergence=not args.no_require_convergence,
    )

    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)

    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
