#!/usr/bin/env python3
"""
results/generate_architecture_diagram.py — Gerador do Diagrama de Arquitetura Geral do TP3
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Gera a figura em alta resolução (300 DPI) `results/charts/00_arquitetura_tp3.png`
substituindo o diagrama Mermaid compacto por uma visão legível dos componentes,
fluxo de escrita/consenso, instrumentação e posicionamento Azure Multi-AZ.
"""

from pathlib import Path
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

BASE_DIR = Path(__file__).resolve().parent
OUT_PATH = BASE_DIR / "charts" / "00_arquitetura_tp3.png"
OUT_PATH.parent.mkdir(parents=True, exist_ok=True)


def draw_card(
    ax,
    x: float,
    y: float,
    w: float,
    h: float,
    *,
    title: str,
    subtitle: str | None = None,
    lines: list[str] | None = None,
    fc: str = "#FFFFFF",
    ec: str = "#334155",
    header_fc: str = "#0F172A",
    header_text: str = "#FFFFFF",
    lw: float = 1.8,
    header_h: float = 0.54,
    body_size: float = 9.0,
    title_size: float = 10.5,
) -> None:
    box = FancyBboxPatch(
        (x, y),
        w,
        h,
        boxstyle="round,pad=0.04,rounding_size=0.14",
        facecolor=fc,
        edgecolor=ec,
        linewidth=lw,
        zorder=2,
    )
    ax.add_patch(box)

    header = FancyBboxPatch(
        (x, y + h - header_h),
        w,
        header_h,
        boxstyle="round,pad=0.04,rounding_size=0.12",
        facecolor=header_fc,
        edgecolor=ec,
        linewidth=1.0,
        zorder=3,
    )
    ax.add_patch(header)

    if subtitle:
        ax.text(
            x + w / 2,
            y + h - header_h * 0.36,
            title,
            ha="center",
            va="center",
            fontsize=title_size,
            fontweight="bold",
            color=header_text,
            zorder=4,
        )
        ax.text(
            x + w / 2,
            y + h - header_h * 0.76,
            subtitle,
            ha="center",
            va="center",
            fontsize=8.2,
            color="#E2E8F0",
            zorder=4,
        )
    else:
        ax.text(
            x + w / 2,
            y + h - header_h / 2,
            title,
            ha="center",
            va="center",
            fontsize=title_size,
            fontweight="bold",
            color=header_text,
            zorder=4,
        )

    if lines:
        body_text = "\n".join(lines)
        ax.text(
            x + 0.16,
            y + h - header_h - 0.16,
            body_text,
            ha="left",
            va="top",
            fontsize=body_size,
            color="#0F172A",
            linespacing=1.42,
            zorder=4,
        )


def draw_arrow(
    ax,
    x1: float,
    y1: float,
    x2: float,
    y2: float,
    *,
    label: str = "",
    color: str = "#1E293B",
    style: str = "->",
    ls: str = "-",
    lw: float = 1.7,
    rad: float = 0.0,
    lx: float | None = None,
    ly: float | None = None,
    label_fc: str = "#FFFFFF",
) -> None:
    ax.annotate(
        "",
        xy=(x2, y2),
        xytext=(x1, y1),
        arrowprops=dict(
            arrowstyle=style,
            color=color,
            lw=lw,
            linestyle=ls,
            connectionstyle=f"arc3,rad={rad}",
            shrinkA=2,
            shrinkB=2,
        ),
        zorder=5,
    )
    if label:
        mx = lx if lx is not None else (x1 + x2) / 2
        my = ly if ly is not None else (y1 + y2) / 2
        ax.text(
            mx,
            my,
            label,
            ha="center",
            va="center",
            fontsize=8.1,
            fontweight="bold",
            color=color,
            bbox=dict(
                boxstyle="round,pad=0.22",
                fc=label_fc,
                ec=color,
                lw=0.9,
                alpha=0.96,
            ),
            zorder=6,
        )


def main() -> None:
    fig, ax = plt.subplots(figsize=(15.0, 9.0), dpi=300)
    fig.patch.set_facecolor("#F8FAFC")
    ax.set_facecolor("#F8FAFC")
    ax.set_xlim(0, 15.0)
    ax.set_ylim(0, 9.0)
    ax.axis("off")

    # Cabeçalho geral
    ax.text(
        7.5,
        8.66,
        "Arquitetura Geral do TP3 — Cluster Sync (Naimi–Tréhel) + Cluster Store (Raft A4)",
        ha="center",
        va="center",
        fontsize=15.0,
        fontweight="bold",
        color="#0F172A",
    )
    ax.text(
        7.5,
        8.30,
        "Separação estrita: exclusão mútua e fencing token no Sync (TP2)  |  consenso por maioria, WAL fsync e deduplicação no Store (TP3)",
        ha="center",
        va="center",
        fontsize=10.2,
        color="#334155",
    )

    # 1) Bloco Clientes (Esquerda)
    draw_card(
        ax,
        0.30,
        4.45,
        2.70,
        3.35,
        title="Clientes",
        subtitle="client.py (5 ou 10 instâncias)",
        lines=[
            "• 10–50 reqs concorrentes",
            "• ID estável: <client>-<seq>",
            "• Backoff em UNKNOWN",
            "• Registra ATTEMPT/FINAL",
            "  no /audit/client",
            "• Mantém request_id nos",
            "  reenvios idempotentes",
        ],
        fc="#EFF6FF",
        ec="#2563EB",
        header_fc="#1D4ED8",
        header_h=0.62,
        body_size=8.8,
    )

    # 2) Bloco Cluster Sync (Centro)
    draw_card(
        ax,
        4.30,
        4.45,
        3.38,
        3.35,
        title="Cluster Sync (TP2 — A7)",
        subtitle="node.py • Naimi–Tréhel (:8000)",
        lines=[
            "• Exclusão mútua P2P sem coordenador",
            "• Caminho (father / next_queue FIFO)",
            "• Emite fencing_token crescente (1, 2...)",
            "• Redirect 307 → Líder + cooldown 4,0 s",
            "• Liberação garantida em finally",
            "• Não armazena nem replica o estado R",
        ],
        fc="#ECFDF5",
        ec="#059669",
        header_fc="#047857",
        header_h=0.62,
        body_size=8.8,
    )

    # 3) Bloco Cluster Store Raft (Direita)
    store_container = FancyBboxPatch(
        (9.18, 4.10),
        5.52,
        3.75,
        boxstyle="round,pad=0.04,rounding_size=0.16",
        facecolor="#EEF2FF",
        edgecolor="#4338CA",
        linewidth=2.0,
        zorder=2,
    )
    ax.add_patch(store_container)
    store_hdr = FancyBboxPatch(
        (9.18, 7.23),
        5.52,
        0.62,
        boxstyle="round,pad=0.04,rounding_size=0.12",
        facecolor="#312E81",
        edgecolor="#4338CA",
        linewidth=1.0,
        zorder=3,
    )
    ax.add_patch(store_hdr)
    ax.text(
        11.94,
        7.63,
        "Cluster Store (TP3 — Consenso Raft A4)",
        ha="center",
        va="center",
        fontsize=10.6,
        fontweight="bold",
        color="#FFFFFF",
        zorder=4,
    )
    ax.text(
        11.94,
        7.38,
        "store.py • porta interna :7000 (host :7001–:7003 | overlay até 5 réplicas)",
        ha="center",
        va="center",
        fontsize=8.2,
        color="#E0E7FF",
        zorder=4,
    )

    # Caixas das 3 réplicas Raft
    replicas = [
        ("store1 (AZ1)", "host :7001\nWAL + meta.json", 9.35, "#1E40AF"),
        ("store2 (AZ2)", "host :7002\nWAL + meta.json", 11.19, "#1E40AF"),
        ("store3 (AZ3)", "host :7003\nWAL + meta.json", 13.03, "#1E40AF"),
    ]
    for name, detail, rx, hdr_c in replicas:
        draw_card(
            ax,
            rx,
            5.95,
            1.48,
            1.10,
            title=name,
            lines=detail.splitlines(),
            fc="#FFFFFF",
            ec="#3730A3",
            header_fc=hdr_c,
            header_h=0.34,
            lw=1.3,
            title_size=9.1,
            body_size=8.0,
        )

    # Setas Raft entre réplicas
    ax.annotate(
        "",
        xy=(11.13, 6.50),
        xytext=(10.89, 6.50),
        arrowprops=dict(arrowstyle="<->", color="#312E81", lw=1.7),
        zorder=6,
    )
    ax.annotate(
        "",
        xy=(12.97, 6.50),
        xytext=(12.73, 6.50),
        arrowprops=dict(arrowstyle="<->", color="#312E81", lw=1.7),
        zorder=6,
    )
    ax.text(
        11.94,
        5.73,
        "RequestVote (Seção 5.4.1)  •  AppendEntries em threads dedicadas + NOOP (5.4.2)",
        ha="center",
        va="center",
        fontsize=8.1,
        fontweight="bold",
        color="#312E81",
        zorder=5,
    )

    # Caixa da Máquina de Estados R
    draw_card(
        ax,
        9.35,
        4.25,
        5.18,
        1.28,
        title="Máquina de Estados Determinística & Estado Persistido R",
        lines=[
            "• WAL durável em log.jsonl + meta.json (fsync + reparo de cauda no startup)",
            "• _apply_committed_locked(): aplica R com deduplicação atômica por request_id",
            "• Fencing 409 STALE_FENCING_TOKEN  |  Leituras: linearizable (ReadIndex) vs. local",
        ],
        fc="#FFFFFF",
        ec="#4F46E5",
        header_fc="#4338CA",
        header_h=0.33,
        lw=1.3,
        title_size=9.1,
        body_size=8.0,
    )

    # Setas principais entre Clientes -> Sync -> Store
    draw_arrow(
        ax,
        3.05,
        5.90,
        4.25,
        5.90,
        label="POST\n/client/request",
        color="#1D4ED8",
        lx=3.65,
        ly=6.42,
    )
    draw_arrow(
        ax,
        7.73,
        5.90,
        9.13,
        5.90,
        label="POST\n/store/write\n(fencing)",
        color="#047857",
        lx=8.43,
        ly=6.48,
    )

    # 4) Linha Inferior — Instrumentação & Auditoria
    draw_card(
        ax,
        0.35,
        1.45,
        4.35,
        1.95,
        title="Observador Passivo",
        subtitle="observer.py • :9000",
        lines=[
            "• Audita BEGIN / END da SC (overlap_events = 0)",
            "• Recebe tentativas e desfechos dos clientes",
            "• Consolida trilha completa em GET /audit/report",
        ],
        fc="#FFFBEB",
        ec="#D97706",
        header_fc="#B45309",
        header_h=0.52,
    )

    draw_card(
        ax,
        5.25,
        1.45,
        4.50,
        1.95,
        title="Verificador Oficial",
        subtitle="verifier.py (pós-execução e ao vivo)",
        lines=[
            "• Cruza /audit/report com /store/state das réplicas",
            "• Classifica 4 classes: applied_once, >1x, not_applied, unknown",
            "• Exige 0 perdas confirmadas e 100% de convergência",
        ],
        fc="#F5F3FF",
        ec="#7C3AED",
        header_fc="#6D28D9",
        header_h=0.52,
    )

    draw_card(
        ax,
        10.30,
        1.45,
        4.35,
        1.95,
        title="Dashboard Web em Tempo Real",
        subtitle="dashboard/server.py • :8080 (WebSocket)",
        lines=[
            "• Visualiza árvore Naimi–Tréhel + cluster Raft",
            "• Injeta falhas F2 (Crash, hooks M2/M3, omissão)",
            "• Executa Teste Fencing (F1) e Auditar 4 Classes",
        ],
        fc="#F1F5F9",
        ec="#475569",
        header_fc="#334155",
        header_h=0.52,
    )

    # Setas de telemetria / verificação (tracejadas, sem cruzar caixas)
    draw_arrow(
        ax,
        1.75,
        4.41,
        1.75,
        3.45,
        label="ATTEMPT / FINAL",
        color="#B45309",
        ls="--",
        lw=1.4,
        lx=1.75,
        ly=3.92,
    )
    draw_arrow(
        ax,
        5.45,
        4.41,
        3.60,
        3.45,
        label="BEGIN / END",
        color="#B45309",
        ls="--",
        lw=1.4,
        lx=4.85,
        ly=3.95,
    )
    draw_arrow(
        ax,
        4.74,
        2.40,
        5.21,
        2.40,
        color="#6D28D9",
        ls="-",
        lw=1.6,
    )
    draw_arrow(
        ax,
        10.50,
        4.06,
        8.25,
        3.45,
        label="/store/state",
        color="#6D28D9",
        ls="--",
        lw=1.4,
        lx=9.30,
        ly=3.80,
    )
    draw_arrow(
        ax,
        12.45,
        4.06,
        12.45,
        3.45,
        label="Status / Faults",
        color="#334155",
        ls="--",
        lw=1.4,
        lx=12.45,
        ly=3.77,
    )

    # 5) Rodapé — Infraestrutura Azure Multi-AZ
    footer = FancyBboxPatch(
        (0.35, 0.30),
        14.30,
        0.78,
        boxstyle="round,pad=0.03,rounding_size=0.12",
        facecolor="#0F172A",
        edgecolor="#1E293B",
        linewidth=1.5,
        zorder=2,
    )
    ax.add_patch(footer)
    ax.text(
        7.50,
        0.82,
        "Implantação em Nuvem Real: Microsoft Azure Docker Swarm Multi-AZ (região chilecentral • 3 Managers • overlay VXLAN syncnet • RTT 0,9–1,2 ms)",
        ha="center",
        va="center",
        fontsize=9.3,
        fontweight="bold",
        color="#F8FAFC",
        zorder=3,
    )
    ax.text(
        7.50,
        0.50,
        "vm1 (Zona 1): store1, observer, dashboard, node1, client1   |   vm2 (Zona 2): store2, node2, node3, client2, client3   |   vm3 (Zona 3): store3, node4, node5, client4, client5",
        ha="center",
        va="center",
        fontsize=8.6,
        color="#CBD5E1",
        zorder=3,
    )

    plt.tight_layout(pad=0.4)
    plt.savefig(OUT_PATH, dpi=300, facecolor=fig.get_facecolor())
    plt.close(fig)
    print(f"[+] Diagrama salvo em {OUT_PATH}")


if __name__ == "__main__":
    main()
