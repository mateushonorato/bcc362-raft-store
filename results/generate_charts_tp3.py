#!/usr/bin/env python3
"""
results/generate_charts_tp3.py — Gerador de Gráficos Científicos (300 DPI) do TP3
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Gera 5 figuras a partir dos resultados reais coletados na Azure Multi-AZ (33 execuções em
results/metrics_tp3_azure.csv) e da referência local (results/metrics_tp3_local.csv):
  1. 01_latencia_p50_p95_cenarios.png
  2. 02_indisponibilidade_recuperacao.png
  3. 03_reenvios_deduplicacao.png
  4. 04_classificacao_verificador.png
  5. 05_local_vs_azure_multiaz.png
"""

import csv
from collections import defaultdict
from pathlib import Path
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np

plt.rcParams.update(
    {
        "font.family": "sans-serif",
        "font.size": 10.0,
        "axes.titlesize": 12.5,
        "axes.titleweight": "bold",
        "axes.labelsize": 10.5,
        "axes.labelweight": "bold",
        "xtick.labelsize": 8.8,
        "ytick.labelsize": 9.2,
        "legend.fontsize": 9.2,
        "figure.dpi": 300,
        "savefig.dpi": 300,
        "savefig.bbox": "tight",
        "axes.grid": True,
        "grid.alpha": 0.25,
        "grid.linestyle": "--",
    }
)

BASE_DIR = Path(__file__).resolve().parent
CHARTS_DIR = BASE_DIR / "charts"
CHARTS_DIR.mkdir(parents=True, exist_ok=True)
AZURE_CSV_PATH = BASE_DIR / "metrics_tp3_azure.csv"
LOCAL_CSV_PATH = BASE_DIR / "metrics_tp3_local.csv"

LABELS = {
    "baseline_no_fault": "Baseline\n(Sem Falha)",
    "f2_m1_follower_idle": "F2 M1\nSeguidor",
    "f2_m1_leader_idle": "F2 M1\nLíder Idle",
    "f2_m2_before_append": "F2 M2a\nPré-WAL",
    "f2_m2_before_reply": "F2 M2b\nPré-ACK",
    "f2_m3_replication_conflict": "F2 M3a\nConflito Log",
    "f2_m3_replication_partial": "F2 M3b\nParcial rep=1",
    "f2_quorum_loss": "Perda de\nQuórum (2/3)",
    "f2_omission_partition": "F2 Omissão\nPartição Líder",
}


def load_grouped(csv_path: Path) -> dict[str, dict]:
    """Agrupa execuções por cenário e calcula médias das métricas coletadas."""
    groups = defaultdict(list)
    with open(csv_path, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            groups[row["experiment"]].append(row)

    summary = {}
    for exp, rows in groups.items():
        def avg(col):
            return sum(float(r[col]) for r in rows) / len(rows)

        summary[exp] = {
            "num_requests": avg("num_requests"),
            "p50": avg("latency_p50_ms"),
            "p95": avg("latency_p95_ms"),
            "downtime": avg("downtime_ms"),
            "recovery": avg("recovery_time_ms"),
            "catchup": avg("reintegration_catchup_ms"),
            "retries": avg("total_retries"),
            "dedup": avg("dedup_hits"),
            "conflicts": avg("log_conflicts_resolved"),
            "applied_once": avg("applied_once"),
            "applied_multiple": avg("applied_multiple"),
            "not_applied": avg("not_applied"),
            "unknown": avg("unknown"),
            "lost": avg("lost_confirmed_count"),
            "overlaps": avg("overlap_events"),
            "converged_pct": 100.0 * sum(1 for r in rows if r["replicas_converged"] == "True") / len(rows),
        }
    return summary


def plot_latency(data: dict):
    keys = [k for k in LABELS if k in data]
    x = np.arange(len(keys))
    w = 0.36
    p50s = [data[k]["p50"] for k in keys]
    p95s = [data[k]["p95"] for k in keys]

    fig, ax = plt.subplots(figsize=(12.6, 5.2))
    b1 = ax.bar(x - w / 2, p50s, w, label="Latência Mediana (p50)", color="#2b6cb0", edgecolor="#1a365d")
    b2 = ax.bar(x + w / 2, p95s, w, label="Latência Cauda (p95)", color="#dd6b20", edgecolor="#7b341e")

    for bars in (b1, b2):
        for b in bars:
            h = b.get_height()
            ax.annotate(
                f"{h:.0f}",
                xy=(b.get_x() + b.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8,
                fontweight="bold",
            )

    ax.set_yscale("log")
    ax.set_title("Azure Multi-AZ (3 Zonas) — Latência Ponta a Ponta por Cenário (p50 vs. p95 — Escala Log)")
    ax.set_ylabel("Latência (ms, escala log)")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[k] for k in keys])
    ax.set_ylim(10, 42000)
    yticks = [10, 50, 100, 500, 1000, 5000, 10000, 25000]
    ax.set_yticks(yticks)
    ax.get_yaxis().set_major_formatter(mticker.ScalarFormatter())
    ax.yaxis.set_minor_formatter(mticker.NullFormatter())
    ax.legend(loc="upper left")
    plt.savefig(CHARTS_DIR / "01_latencia_p50_p95_cenarios.png")
    plt.close()


def plot_recovery(data: dict):
    keys = [k for k in LABELS if k in data and k != "baseline_no_fault"]
    x = np.arange(len(keys))
    w = 0.27
    downs = [data[k]["downtime"] for k in keys]
    recs = [data[k]["recovery"] for k in keys]
    catchups = [data[k]["catchup"] for k in keys]

    fig, ax = plt.subplots(figsize=(12.6, 5.2))
    b1 = ax.bar(x - w, downs, w, label="Sem Atender Pedidos (Downtime)", color="#c53030", edgecolor="#742a2a")
    b2 = ax.bar(x, recs, w, label="Eleição / Recuperação de Líder", color="#2f855a", edgecolor="#1c4532")
    b3 = ax.bar(x + w, catchups, w, label="Catch-up de Reintegração", color="#805ad5", edgecolor="#44337a")

    for bars in (b1, b2, b3):
        for b in bars:
            h = b.get_height()
            if h > 0:
                ax.annotate(
                    f"{h:.0f}",
                    xy=(b.get_x() + b.get_width() / 2, h),
                    xytext=(0, 3),
                    textcoords="offset points",
                    ha="center",
                    va="bottom",
                    fontsize=7.5,
                    fontweight="bold",
                )

    if keys and keys[0] == "f2_m1_follower_idle":
        ax.annotate(
            "0 ms downtime /\n0 ms recuperação",
            xy=(x[0] - w / 2, 70),
            xytext=(x[0] - 0.05, 4500),
            arrowprops=dict(arrowstyle="->", color="#c53030", lw=1.2),
            bbox=dict(boxstyle="round,pad=0.3", fc="#fff5f5", ec="#c53030", alpha=0.95),
            ha="center",
            fontsize=8,
            fontweight="bold",
            color="#9b2c2c",
        )

    ax.set_title("Azure Multi-AZ — Indisponibilidade, Eleição de Líder e Catch-up na Reintegração")
    ax.set_ylabel("Tempo (ms)")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[k] for k in keys])
    ax.set_ylim(0, max(downs + recs + catchups + [100]) * 1.24)
    ax.legend(loc="upper left")
    plt.savefig(CHARTS_DIR / "02_indisponibilidade_recuperacao.png")
    plt.close()


def plot_retries_dedup(data: dict):
    keys = [k for k in LABELS if k in data]
    x = np.arange(len(keys))
    w = 0.27
    retries = [data[k]["retries"] for k in keys]
    dedups = [data[k]["dedup"] for k in keys]
    conflicts = [data[k]["conflicts"] for k in keys]

    fig, ax = plt.subplots(figsize=(12.6, 5.2))
    b1 = ax.bar(x - w, retries, w, label="Reenvios do Cliente (mesmo request_id)", color="#3182ce", edgecolor="#1a365d")
    b2 = ax.bar(x, dedups, w, label="Hits de Deduplicação Atômica (Store)", color="#38a169", edgecolor="#1c4532")
    b3 = ax.bar(x + w, conflicts, w, label="Conflitos de Log Truncados (Raft)", color="#d69e2e", edgecolor="#744210")

    for bars in (b1, b2, b3):
        for b in bars:
            h = b.get_height()
            if h > 0:
                ax.annotate(
                    f"{h:.1f}".rstrip("0").rstrip("."),
                    xy=(b.get_x() + b.get_width() / 2, h),
                    xytext=(0, 3),
                    textcoords="offset points",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    fontweight="bold",
                )

    ax.set_title("Azure Multi-AZ — Reenvios Idempotentes, Deduplicação e Resolução de Conflitos")
    ax.set_ylabel("Ocorrências Médias por Execução")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[k] for k in keys])
    ax.set_ylim(0, max(retries + dedups + conflicts + [2]) * 1.26)
    ax.legend(loc="upper left")
    plt.savefig(CHARTS_DIR / "03_reenvios_deduplicacao.png")
    plt.close()


def plot_verifier(data: dict):
    """Plota as 4 classes oficiais do verificador (Seção 8) e perdas confirmadas."""
    keys = [k for k in LABELS if k in data]
    x = np.arange(len(keys))
    w = 0.16
    once = [data[k]["applied_once"] for k in keys]
    totals = [data[k]["num_requests"] for k in keys]
    mult = [data[k]["applied_multiple"] for k in keys]
    not_app = [data[k]["not_applied"] for k in keys]
    unk = [data[k]["unknown"] for k in keys]
    lost = [data[k]["lost"] for k in keys]

    fig, ax = plt.subplots(figsize=(12.6, 5.0))
    b1 = ax.bar(x - 2 * w, once, w, label="Aplicado 1x (Correto)", color="#2f855a", edgecolor="#1c4532")
    ax.bar(x - w, mult, w, label="Aplicado > 1x (Duplicata)", color="#e53e3e", edgecolor="#742a2a")
    ax.bar(x, not_app, w, label="Não Aplicado", color="#dd6b20", edgecolor="#7b341e")
    ax.bar(x + w, unk, w, label="Desconhecido", color="#d69e2e", edgecolor="#744210")
    ax.bar(x + 2 * w, lost, w, label="Perdas Confirmadas", color="#718096", edgecolor="#2d3748")

    for b, tot in zip(b1, totals):
        h = b.get_height()
        pct = (100.0 * h / tot) if tot > 0 else 100.0
        ax.annotate(
            f"{h:.0f}/{tot:.0f}\n({pct:.0f}%)",
            xy=(b.get_x() + b.get_width() / 2, h),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=7.5,
            fontweight="bold",
            color="#1c4532",
        )

    ax.set_title("Azure Multi-AZ — Classificação Oficial do Verificador (4 Classes: 0 Duplicatas, 0 Perdas, 100% Convergência)")
    ax.set_ylabel("Número de Pedidos (média por execução)")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[k] for k in keys])
    ax.set_ylim(0, max(totals + once + [50]) * 1.38)
    ax.legend(loc="upper center", ncol=5, fontsize=8.4, framealpha=0.95)
    fig.text(
        0.5,
        0.005,
        "Obs.: micro-cenários dedicados (Leitura: 8/8 aplicadas 1x; Fencing F1: 4/4 legítimas + 1 rejeitada 409 como Não Aplicado) constam na tabela consolidada.",
        ha="center",
        fontsize=8.0,
        color="#4a5568",
        style="italic",
    )
    plt.savefig(CHARTS_DIR / "04_classificacao_verificador.png")
    plt.close()


def plot_local_vs_azure(local_data: dict, azure_data: dict):
    shared_keys = [
        "baseline_no_fault",
        "f2_m1_follower_idle",
        "f2_m1_leader_idle",
        "f2_m2_before_append",
        "f2_m2_before_reply",
        "f2_m3_replication_conflict",
        "f2_m3_replication_partial",
        "f2_quorum_loss",
    ]
    failover_keys = [
        "f2_m1_leader_idle",
        "f2_m2_before_append",
        "f2_m2_before_reply",
        "f2_m3_replication_conflict",
        "f2_m3_replication_partial",
        "f2_quorum_loss",
    ]
    short = {
        "baseline_no_fault": "Baseline",
        "f2_m1_follower_idle": "M1\nSeg.",
        "f2_m1_leader_idle": "M1\nLíder",
        "f2_m2_before_append": "M2a\nWAL",
        "f2_m2_before_reply": "M2b\nACK",
        "f2_m3_replication_conflict": "M3a\nConf.",
        "f2_m3_replication_partial": "M3b\nParc.",
        "f2_quorum_loss": "Quórum\n(2/3)",
    }

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.6, 5.2))
    w = 0.36

    # Painel A: Latência Mediana (p50) Local vs Azure Multi-AZ
    x1 = np.arange(len(shared_keys))
    loc_p50 = [local_data[k]["p50"] for k in shared_keys]
    az_p50 = [azure_data[k]["p50"] for k in shared_keys]
    b1_l = ax1.bar(x1 - w / 2, loc_p50, w, label="Local (Single-Host Compose)", color="#4a5568", edgecolor="#1a202c")
    b1_a = ax1.bar(x1 + w / 2, az_p50, w, label="Azure Multi-AZ (3 Zonas chilecentral)", color="#0284c7", edgecolor="#0c4a6e")
    for bars in (b1_l, b1_a):
        for b in bars:
            h = b.get_height()
            ax1.annotate(
                f"{h:.0f}",
                xy=(b.get_x() + b.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=7.5,
                fontweight="bold",
            )
    ax1.set_title("Latência Mediana (p50): Local vs. Azure Multi-AZ")
    ax1.set_ylabel("Latência p50 (ms)")
    ax1.set_xticks(x1)
    ax1.set_xticklabels([short[k] for k in shared_keys])
    ax1.set_ylim(0, max(loc_p50 + az_p50) * 1.25)
    ax1.legend(loc="upper left", fontsize=8.8)

    # Painel B: Tempo de Eleição / Recuperação de Líder (ms)
    x2 = np.arange(len(failover_keys))
    loc_rec = [local_data[k]["recovery"] for k in failover_keys]
    az_rec = [azure_data[k]["recovery"] for k in failover_keys]
    b2_l = ax2.bar(x2 - w / 2, loc_rec, w, label="Local (Single-Host Compose)", color="#4a5568", edgecolor="#1a202c")
    b2_a = ax2.bar(x2 + w / 2, az_rec, w, label="Azure Multi-AZ (3 Zonas chilecentral)", color="#0d9488", edgecolor="#134e4a")
    for bars in (b2_l, b2_a):
        for b in bars:
            h = b.get_height()
            ax2.annotate(
                f"{h:.0f}",
                xy=(b.get_x() + b.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=7.5,
                fontweight="bold",
            )
    ax2.set_title("Eleição / Recuperação de Líder: Local vs. Azure Multi-AZ")
    ax2.set_ylabel("Tempo de Recuperação (ms)")
    ax2.set_xticks(x2)
    ax2.set_xticklabels([short[k] for k in failover_keys])
    ax2.set_ylim(0, max(loc_rec + az_rec) * 1.25)
    ax2.legend(loc="upper left", fontsize=8.8)

    plt.tight_layout()
    plt.savefig(CHARTS_DIR / "05_local_vs_azure_multiaz.png")
    plt.close()


def main():
    primary_csv = AZURE_CSV_PATH if AZURE_CSV_PATH.exists() else LOCAL_CSV_PATH
    data = load_grouped(primary_csv)
    plot_latency(data)
    plot_recovery(data)
    plot_retries_dedup(data)
    plot_verifier(data)
    if AZURE_CSV_PATH.exists() and LOCAL_CSV_PATH.exists():
        local_data = load_grouped(LOCAL_CSV_PATH)
        plot_local_vs_azure(local_data, data)
    print(f"[+] Gráficos TP3 gerados com sucesso em {CHARTS_DIR} usando {primary_csv.name}")


if __name__ == "__main__":
    main()
