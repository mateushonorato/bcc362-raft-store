# AGENTS.md — Guia de Navegação do Repositório TP3

Repositório do **Trabalho Prático 3 (BCC362 — Sistemas Distribuídos, UFOP)**: **Cluster Sync** (exclusão mútua distribuída Naimi–Tréhel + *fencing token*) integrado a um **Cluster Store** replicado via consenso **Raft** em Python puro (biblioteca padrão).

## Mapa Rápido de Arquivos

- **Núcleo do Sistema (`src/cluster/`):**
  - `src/cluster/store.py` — Réplica Raft do Cluster Store (`RaftStoreNode`): eleição, WAL em `log.jsonl`/`meta.json` com `fsync`, máquina de estados de R, deduplicação atômica (`_apply_committed_locked`), proteção por *fencing token*, leituras (`linearizable` via *ReadIndex* e `local`) e hooks F2 (`/admin/fault`).
  - `src/cluster/node.py` — Nó do Cluster Sync (`NaimiTrehelNode`): protocolo Naimi–Tréhel, geração de `fencing_token`, descoberta do líder Raft (`307 NOT_LEADER` + *cooldown* em `503`/falha) e liberação garantida em `finally`.
  - `src/cluster/client.py` — Gerador de carga com `request_id` estável entre reenvios, *backoff* exponencial e auditoria de tentativas/resultados.
  - `src/cluster/observer.py` — Observador passivo (`BEGIN`/`END` para `overlap=0`) e consolidador `/audit/report`.
  - `src/cluster/verifier.py` — Verificador oficial pós-execução (4 classes, perdas confirmadas e convergência de réplicas).
- **Automação, Gráficos e Dashboard:**
  - `src/cluster/collect_metrics_tp3.py` — Orquestrador dos 11 cenários experimentais em Docker Compose (`--mode local`) e Docker Swarm (`--mode swarm`).
  - `results/generate_architecture_diagram.py` — Gera o diagrama de arquitetura em alta resolução (`results/charts/00_arquitetura_tp3.png`).
  - `results/generate_charts_tp3.py` — Gera os 5 gráficos experimentais (`results/charts/01..05*.png`) a partir dos CSVs.
  - `src/dashboard/` — Interface Web FastAPI/WebSocket em tempo real (`src/dashboard/server.py`, `src/dashboard/static/index.html`).
  - `scripts/local/cluster.sh` — Gerenciamento do cluster local Docker Compose + Dashboard com 3 ou 5 réplicas Raft (`start`, `scale`, `status`, `verify`, `logs`, `stop`, `destroy`).
  - `scripts/azure/cluster.sh` — Gerenciamento da stack Multi-AZ na Azure via Azure CLI (`start`, `deploy`, `verify`, `status`, `stop`, `destroy`).
- **Testes e Documentação:**
  - `src/tests/test_raft.py`, `src/tests/test_sync_client_observer.py` e `src/tests/test_dashboard_metrics.py` — Suíte `unittest` sem dependência de Docker.
  - [docs/GLOSSARY.md](docs/GLOSSARY.md) — Definições canônicas dos termos de domínio do TP3.
  - [docs/adr/](docs/adr/) — Registros de decisão arquitetural (ADRs).
  - [docs/SLIDES.pdf](docs/SLIDES.pdf) — Apresentação do seminário (16 slides).

## Comandos Essenciais

```bash
# Testes unitários e de integração locais (sem Docker)
python3 -m unittest discover -s src/tests -v

# Gerenciamento do cluster local Docker Compose + Dashboard (3 ou 5 réplicas Raft)
./scripts/local/cluster.sh start 3    # ou ./scripts/local/cluster.sh start 5
./scripts/local/cluster.sh scale 5    # alterna entre 3 e 5 réplicas com reinicialização limpa
./scripts/local/cluster.sh verify
./scripts/local/cluster.sh stop

# Regerar diagrama e gráficos a partir dos CSVs
python3 results/generate_architecture_diagram.py
python3 results/generate_charts_tp3.py

# Gerenciamento do cluster Docker Swarm Multi-AZ na Azure (requer Azure CLI autenticada)
./scripts/azure/cluster.sh start
./scripts/azure/cluster.sh deploy
./scripts/azure/cluster.sh verify
./scripts/azure/cluster.sh stop
```

## Invariantes Obrigatórias

1. **Idioma:** Toda documentação, comentários de código, mensagens de log/CLI novas e diagramas/slides devem ser escritos em **Português do Brasil (pt-BR)**.
2. **Sigilo de Credenciais:** Nunca versionar IPs públicos reais, IDs de assinatura da Azure ou chaves SSH privadas no repositório.
3. **Custos em Nuvem:** Sempre executar `./scripts/azure/cluster.sh stop` imediatamente após concluir experimentos ou ensaios na Azure para desalocar `vm1`, `vm2` e `vm3`.
4. **Separação TP2 vs. TP3:** Este repositório contém exclusivamente o TP3 (`main`); não alterar o repositório irmão do TP2.
