# BCC362 — TP3: Replicação e Tolerância a Falhas em Sistemas Distribuídos (Cluster Sync + Cluster Store Raft)

**Disciplina:** BCC362 — Sistemas Distribuídos (UFOP)  
**Professor:** Joubert Lima  
**Equipe:** Kevin e Mateus  
**Branch do TP3:** `tp3` *(a branch `main` preserva intacto o código e relatório originais do TP2)*  
**Opção Escolhida:**
- **Cluster Sync (herdado do TP2):** Trilha A — A7: Algoritmo de **Naimi–Tréhel** (1996)
- **Cluster Store (TP3):** Trilha A — A4: **Consenso Raft** aplicado ao Cluster Store (3 réplicas padrão, com overlay para 5 réplicas)
- **Família de Falhas Experimentada:** **F2 — Elemento do Cluster Store** (Momentos 1, 2 e 3 completos, distinguindo líder vs. seguidor, reintegração e perda de quórum), acompanhada de demonstração prática de proteção via **Fencing Tokens** para a Família **F1** e análise teórica comparativa das limitações de F1.

---

## 1. Visão Geral e Continuidade TP2 → TP3

No **TP2**, o sistema sincronizava acessos concorrentes de clientes a um recurso $R$ simulado por `sleep(0.2..1.0)`. No **TP3**, mantemos integralmente os **clientes (`client1..5/10`)**, o **Cluster Sync (`node1..5/10`)** e o **Observador Passivo (`observer`)**, e substituímos o `sleep` da seção crítica por uma operação real de escrita em um **Cluster Store replicado via Raft (`store1..3/5`)**:

```mermaid
flowchart LR
    subgraph Clientes
        C1["client1..5 (10–50 reqs)<br/>request_id = client_id-seq<br/>retry idempotente"]
    end

    subgraph "Cluster Sync (TP2 — Naimi–Tréhel)"
        N1["node1..5<br/>acquire() / release()<br/>Fencing Token monotônico"]
    end

    subgraph "Instrumentação Passiva"
        OBS["observer :9000<br/>BEGIN/END (overlap=0)<br/>/audit/report"]
        DASH["dashboard :8080<br/>Árvore Sync + Raft + F2"]
    end

    subgraph "Cluster Store (TP3 — Raft A4)"
        S1["store1 :7001<br/>WAL + meta.json (fsync)"]
        S2["store2 :7002<br/>WAL + meta.json (fsync)"]
        S3["store3 :7003<br/>WAL + meta.json (fsync)"]
        S1 <-->|"RequestVote / AppendEntries"| S2
        S2 <-->|"RequestVote / AppendEntries"| S3
        S1 <-->|"RequestVote / AppendEntries"| S3
    end

    C1 -->|"POST /client/request"| N1
    N1 -->|"BEGIN / END"| OBS
    C1 -.->|"ATTEMPT / FINAL"| OBS
    N1 -->|"POST /store/write<br/>307 redirect → Leader"| S1
    N1 -.->|"Telemetria HTTP"| DASH
    S1 -.->|"Status Raft"| DASH
    OBS -.->|"Eventos"| DASH
```

### Separação Estrita de Responsabilidades
1. **Cluster Sync (`node.py` — Naimi–Tréhel):** garante **exclusão mútua distribuída** (no máximo 1 nó Sync dentro da seção crítica a qualquer instante), **ordenação posicional** via `next_queue` FIFO e emissão de um **fencing token** estritamente crescente (`1, 2, 3, ...`) propagado junto à passagem do token. Não armazena nem replica $R$.
2. **Cluster Store (`store.py` — Raft):** garante **durabilidade, replicação por consenso de maioria e deduplicação atômica** do recurso $R$ (um contador inteiro `counter` acompanhado de um histórico completo `history` identificando cada `request_id`, `client_id`, `sync_node`, `fencing_token`, `term` e `log_index`), tolerando até $\lfloor (N-1)/2 \rfloor$ falhas por queda ou omissão.

### Localização do Líder pelo Cliente/Sync
Cada nó do Sync recebe `STORE_PEERS` (lista de endpoints do Store) e um `STORE_PREFERRED_URL` distribuído entre `store1`, `store2` e `store3` (além de herdar `store_leader_hint` na transferência do token). Ao enviar `POST /store/write` a um seguidor Raft, o seguidor responde **HTTP `307 Temporary Redirect`** contendo `{"status": "NOT_LEADER", "leader_id": ..., "leader_url": ...}`. O nó Sync atualiza seu cache `store_leader_hint` e redireciona imediatamente ao líder. Caso o endpoint contactado esteja inacessível (ex.: queda do líder anterior), o nó Sync aplica um *cooldown* local (`4.0s`) ao endpoint caído e consulta os demais membros do Store até localizar o novo líder eleito.

---

## 2. Protocolo Raft Implementado (`store.py`) e Garantias de $R$

O módulo [store.py](store.py) implementa o consenso Raft (Ongaro & Ousterhout, 2014) sobre HTTP/JSON sem dependências externas:

- **Persistência Durável (WAL antes dos RPCs):** Cada réplica mantém em `{DATA_DIR}/{STORE_ID}/`:
  - `meta.json`: `current_term` e `voted_for`, gravados atomicamente via arquivo temporário + `flush()` + `os.fsync()` + `os.replace()`.
  - `log.jsonl`: log replicado 1-indexado contendo entradas `WRITE` e `NOOP`, persistido com `flush()` + `os.fsync()` antes de responder a `AppendEntries`, iniciar replicação no líder ou confirmar `COMMITTED`. Truncamentos por conflito reescrevem o log atomicamente.
- **Eleição Segura e Restrição de Log Atualizado (Seção 5.4.1):**
  - `RequestVote` (`POST /raft/request_vote`) rejeita candidatos com `term < current_term`, garante no máximo 1 voto por termo e exige que o log do candidato seja ao menos tão atualizado quanto o do votante: `(cand_last_term > my_last_term) or (cand_last_term == my_last_term and cand_last_idx >= my_last_idx)`.
  - Ao vencer a eleição, o novo líder anexa imediatamente uma entrada **`NOOP`** no termo atual (Seção 5.4.2) para estabelecer autoridade e permitir o commit de entradas de termos anteriores já presentes na maioria.
  - A coleta de votos utiliza fila não-bloqueante com janela limitada (`<= 0.35s`) para que timeouts de DNS/TCP em réplicas caídas nunca sincronizem os timers aleatórios dos sobreviventes.
- **Replicação por Threads Dedicadas e Resolução de Conflitos:**
  - O líder mantém uma **thread replicadora dedicada por seguidor** (`_peer_replicator_loop`), eliminando *head-of-line blocking* quando uma réplica secundária está caída.
  - `AppendEntries` (`POST /raft/append_entries`) implementa *fast backup* (`conflict_index`, `conflict_term`), truncando entradas conflitantes não-commitadas (`TRUNCATE_CONFLICT`) quando uma réplica antiga com entradas órfãs se reintegra.
  - `commit_index` só avança no líder para entradas do `current_term` replicadas em $\ge \lfloor N/2 \rfloor + 1$ réplicas.
- **Máquina de Estados Determinística, Deduplicação Atômica e Fencing:**
  - `apply_committed()` processa `log[1..commit_index]` em ordem estrita e atualiza `counter`, `history` e `applied_requests`.
  - **Deduplicação atômica no caminho de atualização de $R$:** se `request_id` já consta em `applied_requests` (tanto no *fast-path* do líder quanto dentro de `apply_committed()`, caso uma entrada reenviada apareça em outro índice/termo), $R$ **não é incrementado novamente**, `dedup_hits` é incrementado e o resultado original é devolvido com `deduplicated=True`.
  - **Proteção de Fencing:** se um pedido inédito chegar com `fencing_token < max_fencing_token`, é rejeitado com **HTTP `409 STALE_FENCING_TOKEN`** sem alterar $R$. Reenvios idempotentes de um `request_id` já aplicado continuam retornando `COMMITTED (deduplicated=True)`.
- **Leituras (`GET /store/read?mode=linearizable|local`):**
  - `linearizable` (padrão): aceito apenas no líder após confirmação de quórum via rodada de `AppendEntries` (*ReadIndex*, Seção 8 do paper).
  - `local`: retorna o estado local da réplica consultada (incluindo `may_be_stale=true` em seguidores), permitindo observar diferenças de versão/commit em réplicas defasadas.

---

## 3. Contrato de `COMMITTED`, `UNKNOWN`, Timers e Hooks F2

### 3.1. Contrato de Confirmação
- **`COMMITTED` (HTTP 200):** Somente retornado ao nó Sync (e deste ao cliente) após a entrada estar **persistida em disco (`fsync`) no líder e em maioria de réplicas** (`>= 2` de 3 réplicas, ou `>= 3` de 5 réplicas), o `commit_index` ter avançado e a máquina de estados ter aplicado a operação em $R$. **Garantia:** sob o modelo sem falhas bizantinas e com no máximo $\lfloor(N-1)/2\rfloor$ falhas simultâneas, uma operação `COMMITTED` **nunca desaparece** após troca de líder ou reintegração.
- **`UNKNOWN` (HTTP 503/504 ou timeout TCP/HTTP):** Ocorre quando o líder cai durante o processamento, há perda de quórum ou a resposta se perde. Indica **resultado indeterminado** — a operação pode não ter sido gravada (ex.: crash pré-WAL em M2a) ou já ter sido commitada pela maioria (ex.: crash pós-commit/pré-ACK em M2b). O cliente preserva o mesmo `request_id` e reenvia com *backoff* exponencial; a deduplicação atômica no Store garante semântica *at-most-once* / *effectively-once*.

### 3.2. Temporizadores Declarados e Limitações

| Parâmetro | Valor Padrão | Papel no Sistema | Limitação Declarada |
| :--- | :---: | :--- | :--- |
| `HEARTBEAT_INTERVAL_MS` | `120 ms` | Intervalo de heartbeats `AppendEntries` do líder | Valores muito baixos aumentam tráfego ocioso; valores altos atrasam detecção de reintegração |
| `ELECTION_TIMEOUT_MIN_MS` / `MAX_MS` | `450–900 ms` | Janela aleatória para disparo de `RequestVote` | Deve ser $> 3 \times \text{HEARTBEAT}$ para evitar eleições espúrias sob jitter de rede (ex.: VXLAN na nuvem) |
| `RPC_TIMEOUT_MS` | `300 ms` | Timeout de cada chamada RPC interna do Raft | Em redes com RTT alto pode exigir ajuste proporcional para não descartar votos/ACKs válidos |
| `STORE_COMMIT_TIMEOUT_S` | `4.0 s` | Prazo máximo no líder para confirmar maioria | Em perda de quórum, libera o handler retornando `503 UNKNOWN` antes de prender indefinidamente o Sync |
| `STORE_WRITE_TIMEOUT` | `4.5 s` | Orçamento do nó Sync para escrever no Store | Garante que o nó Sync sempre execute `release()` no `finally` mesmo com Store indisponível |
| `CLIENT_TIMEOUT` | `8.0 s` | Timeout HTTP por tentativa do cliente | Permite detectar resposta lenta/perdida e disparar reenvios com o mesmo `request_id` |
| `CLIENT_MAX_RETRIES` | `12` (`14` no benchmark) | Máximo de reenvios idempotentes por pedido | Se uma indisponibilidade ultrapassar toda a janela de backoff (~25s), o pedido encerra como `UNKNOWN` |

> **Nota sobre Detecção de Falhas e Omissão:** O Raft detecta inatividade do líder exclusivamente pela ausência de `AppendEntries` dentro do `election_timeout`. Como o timeout não prova que um processo antigo realmente parou (ex.: pausa de GC ou partição isolando o antigo líder), o **contrato de quórum** do Raft impede o antigo líder isolado de commitar novas escritas (ele não obtém maioria de `match_index`), e o **fencing token** bloqueia escritas atrasadas na camada de aplicação.

### 3.3. Documentação dos Hooks de Falha Controlada (`POST /admin/fault`)

Para observar momentos curtos da **Família F2** de forma reproduzível, `store.py` expõe hooks controlados via `POST /admin/fault`:

| Hook | Momento F2 | Modos Suportados | Efeito Observado |
| :--- | :--- | :--- | :--- |
| `after_receive_before_append` | **M2a:** Após receber `POST /store/write` no líder, **antes** de gravar no WAL | `crash` (`os._exit(1)`) ou `pause` (`pause_ms`) | Líder morre antes de persistir; cliente recebe `UNKNOWN` e reenvia ao novo líder, que aplica a operação pela 1ª vez (`dedup=0`). |
| `after_commit_before_reply` | **M2b:** Após commitar em maioria e aplicar em $R$, **antes** de enviar HTTP 200 | `crash` (`os._exit(1)`) ou `pause` (`pause_ms`) | Resposta perdida! Novo líder já herda a operação commitada; reenvio do cliente aciona **deduplicação atômica (`dedup=1`)** sem incrementar $R$ novamente. |
| `during_replication` (`replicate_to_n=0`) | **M3a:** Líder grava apenas no próprio WAL e cai **antes** de replicar | `crash` (`os._exit(1)`) ou `pause` | Entrada órfã fica só no líder antigo; novo líder comita `NOOP` + escritas no novo termo; na reintegração o antigo líder detecta e **trunca o conflito de log**. |
| `during_replication` (`replicate_to_n=1`) | **M3b:** Líder grava no WAL, replica para **1 seguidor** e cai | `crash` (`os._exit(1)`) ou `pause` | Pela restrição da Seção 5.4.1, apenas o seguidor atualizado vence a eleição, commita via `NOOP` (Seção 5.4.2) e deduplica o retry do cliente. |
| `set_omission` | Falha por omissão de rede | `drop_peers`, `drop_rate` | Descarta envios RPC seletivos/probabilísticos entre réplicas Raft para simular omissões de canal. |
| `crash` / `reset` | Queda imediata / Limpeza | `os._exit(1)` / limpa disco | Simula crash-stop imediato (M1 ou perda de quórum) ou reinicializa WAL/`meta.json`. |

---

## 4. Análise da Família Não Escolhida (F1 — Cluster Sync) e Validação de Fencing

A família principal experimentada foi **F2 (Cluster Store)**, pois o foco do TP3 é replicação e tolerância a falhas no armazenamento persistente de $R$. Caso uma falha de queda atingisse diretamente um elemento do **Cluster Sync (F1 — Naimi–Tréhel)** sem extensões de recuperação:

1. **Momento 1 (Sem pedido pendente):** se o nó caído não for o portador do token e não estiver no caminho `father` de outros nós, o restante do Sync continua operando; porém, qualquer nó cujo ponteiro `father` aponte para o nó caído terá sua cadeia de `REQUEST` bloqueada até reconstrução da árvore.
2. **Momento 2 (Com pedido aguardando autorização):** o `REQUEST` em trânsito ou na `next_queue` do nó caído é perdido; sem protocolo de eleição/regeneração de token e reconstrução de árvore acíclica, os demais nós permanecem bloqueados (**bloqueio seguro** preservando exclusão mútua, em vez de violar *safety*).
3. **Momento 3 (Durante a seção crítica acessando o Store):** se o portador do token cair dentro da SC, o token único do Naimi–Tréhel se perde (exigindo algoritmo de detecção + regeneração de token único com nova época). Além disso, se um nó Sync sofrer apenas uma **pausa longa (timeout falso)** enquanto outro processo recebe um novo token, uma **escrita atrasada** do processo antigo poderia corromper $R$.

Para mitigar o risco do Momento 3 de F1, o projeto implementa **proteção explícita por Fencing Token monotônico**: cada entrada na SC recebe um `fencing_token` crescente; no experimento `f1_fencing_validation` (e no botão **"🛡️ Testar Fencing F1"** do Dashboard), demonstramos que uma escrita atrasada tentando usar `fencing_token = 1` após o Store já ter registrado `max_fencing_token = 3` é imediatamente bloqueada com **HTTP `409 STALE_FENCING_TOKEN`**, mantendo $R$ íntegro.

---

## 5. Dependências, Versões Fixadas e Estrutura do Repositório

### Dependências e Versões Verificadas
- **Runtime dos Contêineres:** `python:3.12-alpine` (`Python 3.12.16`, utilizando exclusivamente bibliotecas padrão: `http.server`, `http.client`, `urllib`, `threading`, `queue`, `socket`, `signal`, `json`, `os`, `time`, `concurrent.futures`).
- **Dashboard Web (`dashboard/Dockerfile`):** `fastapi 0.166.0`, `uvicorn 0.56.0`, `websockets 17.4`, `docker-cli`, `docker-cli-compose`.
- **Host / Orquestração e Gráficos:** `Python 3.14.10`, `Docker 29.10.1`, `Docker Compose 5.8.1`, `matplotlib 3.11.2`, `numpy 2.5.5`.

### Arquivos do Projeto (Branch `tp3`)
```text
.
├── store.py                        # Réplica Raft do Cluster Store (eleição, WAL+fsync, R, dedup, fencing, hooks F2)
├── node.py                         # Nó do Cluster Sync (Naimi–Tréhel + cliente Store com redirect 307 e fencing)
├── client.py                       # Gerador de carga com preservação de request_id, retries, p50/p95 e auditoria
├── observer.py                     # Verificador passivo de exclusão mútua (BEGIN/END) e consolidador /audit/report
├── verifier.py                     # Verificador oficial das 4 classes, perdas confirmadas e convergência de réplicas
├── collect_metrics_tp3.py          # Orquestrador de benchmarks (9 cenários × 3 repetições, logs e CSV/JSON)
├── tests/test_raft.py              # Suíte de testes unitários e de integração local Raft + Verificador
├── dashboard/                      # Dashboard Web em tempo real (Sync Naimi–Tréhel + Store Raft + Controles F2/F1)
├── results/
│   ├── generate_charts_tp3.py      # Script gerador dos 4 gráficos científicos em 300 DPI
│   ├── metrics_tp3_local.csv       # Tabela CSV consolidada das 25 rodadas experimentais
│   ├── metrics_tp3_local.json      # Base JSON completa com detalhamento por réplica e verificador
│   ├── logs/                       # Logs selecionados e relatórios do verificador por cenário
│   └── charts/                     # Gráficos PNG de análise (latência, recuperação, dedup, classificação)
├── Dockerfile                      # Imagem unificada dos serviços de aplicação (store, node, client, observer)
├── docker-compose.yml              # Orquestração base: 3 Stores Raft + 5 Nós Sync + 5 Clientes + Observer
├── docker-compose.five-stores.yml  # Overlay opcional para 5 réplicas Raft no Cluster Store (tolera 2 falhas)
├── docker-compose.ten-nodes.yml    # Overlay opcional para 10 nós Sync + 10 clientes
├── docker-compose.unequal.yml      # Overlay de carga desigual (client1 em rajada)
├── docker-compose.dashboard.yml    # Orquestração do Dashboard Web conectado à rede tp3-net
├── docker-stack.yml                # Stack Docker Swarm Multi-AZ (Azure chilecentral: vm1/vm2/vm3 em Zonas 1/2/3)
├── docker-stack.ten-nodes.yml      # Extensão Swarm para 10 nós Sync
├── docker-stack.unequal.yml        # Override Swarm de carga desigual
├── docker-stack.dashboard.yml      # Stack Swarm do Dashboard Web (:8080)
├── azure/
│   └── cluster.sh                  # Automação Multi-AZ na Azure (deploy, start, stop, verify, destroy)
├── SLIDES_OUTLINE.md               # Roteiro completo dos 13 slides + script da demonstração de 8 minutos
└── README.md                       # Documentação completa do TP3
```

---

## 6. Instalação, Execução e Reprodução

### 6.1. Testes Unitários e de Integração (Sem Docker)
```bash
python3 -m unittest discover -s tests -v
```

### 6.2. Build e Execução Local (Docker Compose)
```bash
# Build das imagens
docker compose build
docker compose -f docker-compose.dashboard.yml build

# Subir infraestrutura (3 Stores Raft + 5 Nós Sync + Observer) + Dashboard Web
docker compose up -d observer store1 store2 store3 node1 node2 node3 node4 node5
docker compose -f docker-compose.dashboard.yml up -d
# Acesse o Dashboard Web em: http://localhost:8080

# (Opcional) Subir execução completa automática com os 5 clientes:
docker compose up --build

# (Opcional) Escalar o Cluster Store para 5 réplicas Raft (tolera 2 falhas simultâneas):
docker compose -f docker-compose.yml -f docker-compose.five-stores.yml up -d observer store1 store2 store3 store4 store5 node1 node2 node3 node4 node5

# (Opcional) Escalar Cluster Sync para 10 nós:
docker compose -f docker-compose.yml -f docker-compose.ten-nodes.yml up --build

# Encerrar e limpar containers + volumes WAL:
docker compose -f docker-compose.dashboard.yml down
docker compose down -v --remove-orphans
```

### 6.3. Inspeção Manual, Injeção de Falhas e Verificador CLI
```bash
# Status individual das réplicas Raft (portas 7001, 7002, 7003)
for p in 7001 7002 7003; do curl -s http://localhost:$p/store/status; echo ""; done

# Leitura linearizável (requer líder) vs leitura local em qualquer réplica
curl -s "http://localhost:7001/store/read?mode=linearizable"
curl -s "http://localhost:7002/store/read?mode=local"

# Executar Verificador Oficial manualmente
python3 verifier.py --observer http://localhost:9000 --stores http://localhost:7001,http://localhost:7002,http://localhost:7003
```

### 6.4. Execução Distribuída na Microsoft Azure (Docker Swarm Multi-AZ — 3 Zonas)
Em vez de um único plano de controle isolado, a implantação em nuvem do TP3 utiliza **3 Managers Swarm distribuídos em 3 Availability Zones distintas** na região `chilecentral` (Santiago — menor latência até o Brasil entre as regiões permitidas na assinatura acadêmica, dentro da cota de **6 vCPUs**), garantindo tolerância real a falhas de host e de datacenter tanto no Cluster Store quanto no orquestrador:

| Nó / AZ | IP Privado (`vnet-tp3`) | SKU & Disco (`chilecentral`) | Papel no Swarm | Serviços Posicionados ([docker-stack.yml](docker-stack.yml)) |
| :--- | :---: | :--- | :--- | :--- |
| `vm1` (Zone 1) | `10.30.1.11` | `Standard_B2als_v2` (2 vCPU, 4 GB RAM, `StandardSSD_LRS` 30 GB) | Manager Leader | `store1`, `observer`, `dashboard` (`:8080`), `node1`, `client1` |
| `vm2` (Zone 2) | `10.30.1.12` | `Standard_B2ats_v2` (2 vCPU, 1 GB RAM + 1 GB swap, `StandardSSD_LRS` 30 GB) | Manager | `store2`, `node2`, `node3`, `client2`, `client3` |
| `vm3` (Zone 3) | `10.30.1.13` | `Standard_B2ats_v2` (2 vCPU, 1 GB RAM + 1 GB swap, `StandardSSD_LRS` 30 GB) | Manager | `store3`, `node4`, `node5`, `client4`, `client5` |

- **Segurança de Rede e Custos:** O Network Security Group (`nsg-tp3`) expõe externamente apenas `22/tcp` (SSH) e `8080/tcp` (Dashboard, restrito ao IP interno `10.30.1.11` da `vm1`); toda a comunicação Raft (`7000`), Sync (`8000`) e Observer (`9000`) trafega exclusivamente pela rede privada `10.30.1.0/24` / overlay VXLAN `syncnet`. Custo de computação em execução é de ~US$ 0,079/h (~US$ 0,094/h com 3 IPs Públicos Standard).
- **Resultados Observados Multi-AZ:** RTT médio inter-AZ medido entre zonas `0,87–1,21 ms` (`vm1↔vm2 = 1,213 ms`, `vm1↔vm3 = 0,871 ms`, `vm2↔vm3 = 0,944 ms`); após os 50 pedidos iniciais dos clientes distribuídos nas 3 zonas, `verifier.py` confirmou `passed=true`, `applied_once=50`, `applied_multiple=0`, `lost_confirmed_count=0`, `overlap_events=0`, `replicas_converged=true`, além de failover real do líder entre zonas (`store1` Zona 1 → `store3` Zona 3) e recuperação automática via `docker service update --force`.

```bash
# 1. Provisionar infraestrutura (ou usar VMs existentes na assinatura Azure for Students)
# 2. Enviar código, construir imagens em paralelo nas 3 AZs e subir a stack:
./azure/cluster.sh deploy
./azure/cluster.sh verify          # executa verifier.py no cluster distribuído
./azure/cluster.sh status          # mostra IPs, estados e http://<VM1_PUBLIC_IP>:8080

# 3. Controle de créditos entre testes e seminário (desalocar zera custo de vCPU):
./azure/cluster.sh stop            # az vm deallocate em vm1, vm2, vm3
./azure/cluster.sh start           # religa as 3 VMs em paralelo
./azure/cluster.sh destroy         # remove todo o Resource Group ao fim do curso
```

### 6.5. Reproduzir Todos os Experimentos e Gráficos do TP3
```bash
python3 collect_metrics_tp3.py --mode local --repetitions 3 --requests 10
python3 results/generate_charts_tp3.py
```

---

## 7. Resultados Experimentais e Análise (25 Rodadas Reais)

Todos os cenários F2 foram executados com **3 repetições independentes** (`seeds = 52, 62, 72`), 5 clientes × 10 pedidos (**50 pedidos por rodada**, intervalo `0.15–0.50 s`), mais a validação explícita de *fencing* F1 (`f1_fencing_validation`, 5 pedidos). Os arquivos completos estão em [metrics_tp3_local.csv](results/metrics_tp3_local.csv), [metrics_tp3_local.json](results/metrics_tp3_local.json) e [results/logs/](results/logs/).

### 7.1. Resumo Consolidado por Cenário (Médias das Repetições)

| Cenário | Família | Reps | $R$ Final | Aplicado 1x | Duplicado (>1x) | Perdas Conf. | Violações Mutex | Convergência | Downtime Médio (ms) | Recup. Líder (ms) | Catch-up (ms) | p50 (ms) | p95 (ms) | Retries (Total) | Dedup Hits (Total) | Conflitos Log (Total) | Fencing Rej. (Total) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `baseline_no_fault` | Ref | 3 | 50.0 | 50 | **0** | **0** | **0** | **100%** | 0.00 | 0.00 | 0.00 | 14.72 | 56.38 | 0 | 0 | 0 | 0 |
| `f2_m1_follower_idle` | F2 M1 | 3 | 50.0 | 50 | **0** | **0** | **0** | **100%** | 0.00 | 0.00 | 1709.19 | 16.46 | 1321.20 | 0 | 0 | 0 | 0 |
| `f2_m1_leader_idle` | F2 M1 | 3 | 50.0 | 50 | **0** | **0** | **0** | **100%** | 817.20 | 817.20 | 1571.52 | 18.95 | 1298.24 | 0 | 0 | 0 | 0 |
| `f2_m2_before_append` | F2 M2a | 3 | 50.0 | 50 | **0** | **0** | **0** | **100%** | 523.37 | 523.37 | 1535.37 | 17.54 | 3885.39 | 4 | 0 | 0 | 0 |
| `f2_m2_before_reply` | F2 M2b | 3 | 50.0 | 50 | **0** | **0** | **0** | **100%** | 699.27 | 699.27 | 1892.02 | 14.27 | 3315.13 | 3 | **3** | 0 | 0 |
| `f2_m3_replication_conflict` | F2 M3a | 3 | 50.0 | 50 | **0** | **0** | **0** | **100%** | 624.57 | 624.57 | 2339.90 | 14.32 | 3398.96 | 3 | 2 | **2** | 0 |
| `f2_m3_replication_partial` | F2 M3b | 3 | 50.0 | 50 | **0** | **0** | **0** | **100%** | 664.36 | 664.36 | 2396.13 | 13.94 | 3494.16 | 3 | **4** | 0 | 0 |
| `f2_quorum_loss` | F2 Q | 3 | 50.0 | 50 | **0** | **0** | **0** | **100%** | 6259.16 | 1169.69 | 3422.07 | 13.45 | 7064.04 | 4 | 0 | 0 | 0 |
| `f1_fencing_validation` | F1 | 1 | 4.0 | 4 | **0** | **0** | **0** | **100%** | 0.00 | 0.00 | 0.00 | 9.79 | 17.77 | 0 | 0 | 0 | **1** |

### 7.2. Tabela Completa das 25 Execuções (`metrics_tp3_local.csv`)

| Cenário | Rep | Seed | Term (Ini→Fim) | $R$ | 1x / Dup / Lost | Overlap | Conv. | Downtime (ms) | Recup. (ms) | Catch-up (ms) | p50 (ms) | p95 (ms) | Retries | Dedup | Confl. | Fence |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `baseline_no_fault` | 1 | 52 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 0.00 | 14.36 | 60.48 | 0 | 0 | 0 | 0 |
| `baseline_no_fault` | 2 | 62 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 0.00 | 15.96 | 55.96 | 0 | 0 | 0 | 0 |
| `baseline_no_fault` | 3 | 72 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 0.00 | 13.85 | 52.71 | 0 | 0 | 0 | 0 |
| `f2_m1_follower_idle` | 1 | 52 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 1200.49 | 14.71 | 2007.87 | 0 | 0 | 0 | 0 |
| `f2_m1_follower_idle` | 2 | 62 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 1469.41 | 17.39 | 1903.70 | 0 | 0 | 0 | 0 |
| `f2_m1_follower_idle` | 3 | 72 | 1 → 5 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 2457.68 | 17.27 | 52.02 | 0 | 0 | 0 | 0 |
| `f2_m1_leader_idle` | 1 | 52 | 1 → 4 | 50 | 50 / 0 / 0 | 0 | True | 920.26 | 920.26 | 2479.77 | 22.81 | 62.93 | 0 | 0 | 0 | 0 |
| `f2_m1_leader_idle` | 2 | 62 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 609.72 | 609.72 | 1581.13 | 18.87 | 2483.88 | 0 | 0 | 0 | 0 |
| `f2_m1_leader_idle` | 3 | 72 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 921.63 | 921.63 | 653.66 | 15.18 | 1347.91 | 0 | 0 | 0 | 0 |
| `f2_m2_before_append` | 1 | 52 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 523.09 | 523.09 | 2255.94 | 13.66 | 3350.62 | 1 | 0 | 0 | 0 |
| `f2_m2_before_append` | 2 | 62 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 625.33 | 625.33 | 1787.86 | 23.66 | 3428.49 | 1 | 0 | 0 | 0 |
| `f2_m2_before_append` | 3 | 72 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 421.69 | 421.69 | 562.31 | 15.30 | 4877.05 | 2 | 0 | 0 | 0 |
| `f2_m2_before_reply` | 1 | 52 | 1 → 4 | 50 | 50 / 0 / 0 | 0 | True | 626.91 | 626.91 | 1997.86 | 14.22 | 3362.20 | 1 | 1 | 0 | 0 |
| `f2_m2_before_reply` | 2 | 62 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 735.72 | 735.72 | 1799.25 | 13.90 | 3372.13 | 1 | 1 | 0 | 0 |
| `f2_m2_before_reply` | 3 | 72 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 735.19 | 735.19 | 1878.94 | 14.70 | 3211.06 | 1 | 1 | 0 | 0 |
| `f2_m3_replication_conflict` | 1 | 52 | 1 → 4 | 50 | 50 / 0 / 0 | 0 | True | 625.81 | 625.81 | 2261.11 | 16.23 | 3382.47 | 1 | 1 | 1 | 0 |
| `f2_m3_replication_conflict` | 2 | 62 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 623.79 | 623.79 | 2376.74 | 13.43 | 3411.57 | 1 | 0 | 1 | 0 |
| `f2_m3_replication_conflict` | 3 | 72 | 1 → 4 | 50 | 50 / 0 / 0 | 0 | True | 624.12 | 624.12 | 2381.85 | 13.29 | 3402.83 | 1 | 1 | 0 | 0 |
| `f2_m3_replication_partial` | 1 | 52 | 1 → 4 | 50 | 50 / 0 / 0 | 0 | True | 627.23 | 627.23 | 2160.69 | 13.87 | 3492.29 | 1 | 2 | 0 | 0 |
| `f2_m3_replication_partial` | 2 | 62 | 1 → 5 | 50 | 50 / 0 / 0 | 0 | True | 832.48 | 832.48 | 2381.23 | 13.79 | 3484.21 | 1 | 1 | 0 | 0 |
| `f2_m3_replication_partial` | 3 | 72 | 1 → 4 | 50 | 50 / 0 / 0 | 0 | True | 533.38 | 533.38 | 2646.47 | 14.16 | 3505.98 | 1 | 1 | 0 | 0 |
| `f2_quorum_loss` | 1 | 52 | 1 → 9 | 50 | 50 / 0 / 0 | 0 | True | 6606.41 | 1517.46 | 4272.59 | 12.89 | 7368.63 | 2 | 0 | 0 | 0 |
| `f2_quorum_loss` | 2 | 62 | 1 → 7 | 50 | 50 / 0 / 0 | 0 | True | 5983.27 | 893.32 | 4002.78 | 13.24 | 7179.21 | 1 | 0 | 0 | 0 |
| `f2_quorum_loss` | 3 | 72 | 1 → 7 | 50 | 50 / 0 / 0 | 0 | True | 6187.79 | 1098.29 | 1990.83 | 14.22 | 6644.27 | 1 | 0 | 0 | 0 |
| `f1_fencing_validation` | 1 | 52 | 1 → 1 | 4 | 4 / 0 / 0 *(+1 stale)* | 0 | True | 0.00 | 0.00 | 0.00 | 9.79 | 17.77 | 0 | 0 | 0 | 1 |

### 7.3. Gráficos e Interpretação dos Resultados

<p align="center">
  <img src="results/charts/01_latencia_p50_p95_cenarios.png" alt="Latência p50 vs p95 por Cenário" width="850">
</p>

<p align="center">
  <img src="results/charts/02_indisponibilidade_recuperacao.png" alt="Indisponibilidade, Recuperação e Catch-up" width="850">
</p>

<p align="center">
  <img src="results/charts/03_reenvios_deduplicacao.png" alt="Reenvios, Deduplicação e Conflitos de Log" width="850">
</p>

<p align="center">
  <img src="results/charts/04_classificacao_verificador.png" alt="Classificação Oficial do Verificador" width="850">
</p>

1. **Segurança Absoluta e Integridade (`applied_multiple = 0`, `lost_confirmed = 0`, `overlap = 0`):** Em todas as **25 rodadas** (totalizando **1.204 operações legítimas** sobre $R$), o verificador oficial confirmou **100% aplicados exatamente uma vez**, zero duplicações, zero perdas confirmadas, zero violações de exclusão mútua no Cluster Sync e 100% de convergência após reintegração.
2. **Distinção Líder vs. Seguidor (Momento 1):** A queda de um seguidor ocioso (`f2_m1_follower_idle`) produziu **0,00 ms** de indisponibilidade, pois as threads replicadoras dedicadas por peer isolam o atraso de rede/DNS do seguidor morto enquanto o líder continua comitando com o segundo seguidor. Já a queda do líder (`f2_m1_leader_idle`) gerou **817,20 ms** médios de indisponibilidade, refletindo diretamente o intervalo `ELECTION_TIMEOUT` (`450–900 ms`).
3. **Diferença Precisa entre Momento 2a (`dedup = 0`) e Momento 2b (`dedup = 3`):**
   - Em `f2_m2_before_append` (crash antes do WAL), o pedido não havia sido persistido em lugar algum; os **4 reenvios** foram aplicados pela primeira vez pelo novo líder (`dedup_hits = 0`).
   - Em `f2_m2_before_reply` (crash após commit em maioria e antes do ACK), a resposta HTTP foi perdida, mas o novo líder já possuía a entrada no histórico; todos os **3 reenvios** acionaram a deduplicação atômica (`dedup_hits = 1` por repetição), devolvendo `COMMITTED` sem incrementar $R$ duas vezes.
4. **Conflitos de Log e Restrição de Eleição no Momento 3:**
   - Em `f2_m3_replication_conflict`, o antigo líder gravou uma entrada órfã em seu WAL com `replicate_to_n=0` antes de cair; ao ser reintegrado, detectou e truncou o conflito de termo (`log_conflicts_resolved = 1` nas reps 1 e 2; na rep 3 o heartbeat periódico paralelo de 120ms replicou a entrada milissegundos antes do `os._exit(1)`, convertendo o reenvio em `dedup=1` — em ambos os casos, $R=50$ convergiu perfeitamente).
   - Em `f2_m3_replication_partial` (`replicate_to_n=1`), apenas o seguidor que recebeu a entrada venceu a eleição (regra da Seção 5.4.1), confirmou a entrada via `NOOP` no novo termo (Seção 5.4.2) e deduplicou todos os reenvios (`dedup_hits = 4`).
5. **Bloqueio Seguro na Perda de Quórum (`f2_quorum_loss`):** Com 2 de 3 réplicas fora do ar (apenas 1/3 viva), o sistema bloqueou novas escritas com segurança durante toda a janela de falha (`downtime = 6.259 ms` médios) sem eleger líder ilegítimo nem corromper $R$, recuperando automaticamente em `1.169 ms` médios após o retorno da 2ª réplica.

---

## 8. Respostas às Questões para Discussão no Seminário (Seção 8 do TP3)

1. **Quando uma operação pode ser confirmada (`COMMITTED`)?**  
   No Raft, apenas quando o líder atual grava a entrada em seu WAL persistente (`fsync`), replica via `AppendEntries` para uma **maioria de réplicas** ($\ge \lfloor N/2 \rfloor + 1$, ou seja, 2 de 3 ou 3 de 5), avança `commit_index` para uma entrada do termo corrente e a máquina de estados determinística aplica a entrada em $R$.
2. **Qual réplica pode responder a uma leitura?**  
   - **Leitura linearizável (`?mode=linearizable`):** somente o **líder atual**, após confirmar via rodada de `AppendEntries` (*ReadIndex*) que ainda detém maioria e após `last_applied >= read_index`.
   - **Leitura local (`?mode=local`):** qualquer réplica responde com seu estado local aplicado, podendo retornar dados defasados (*stale*) caso um seguidor ainda não tenha recebido ou aplicado os últimos commits.
3. **Uma escrita confirmada pode desaparecer?**  
   **Não**, dentro do contrato declarado (sem falhas bizantinas e com no máximo $\lfloor(N-1)/2\rfloor$ quedas simultâneas, e armazenamento durável em `fsync`). Como toda entrada `COMMITTED` está persistida em uma maioria de réplicas e a restrição de `RequestVote` (Seção 5.4.1) impede que qualquer candidato com log menos atualizado receba votos de uma maioria, todo futuro líder obrigatoriamente conterá a entrada confirmada em seu log.
4. **Como distinguir pedido perdido de resposta perdida?**  
   Do ponto de vista do cliente após um timeout (`UNKNOWN`), **não é possível distinguir** pela rede se o pacote caiu antes de chegar ao WAL (M2a) ou se a resposta `COMMITTED` se perdeu após o commit (M2b). Por isso o cliente reenvia mantendo o mesmo `request_id`, deixando para a camada de atualização atômica do Store a distinção exata via histórico `applied_requests`.
5. **O que impede um pedido repetido de produzir dois efeitos?**  
   A **deduplicação atômica por `request_id` dentro da máquina de estados `apply_committed()`** (e no *fast-path* de entradas já aplicadas). Mesmo que um pedido chegue múltiplas vezes por reenvio ou apareça em índices distintos de termos diferentes, `request_id in applied_requests` impede um segundo incremento em `counter`, retornando o resultado original (`deduplicated=True`).
6. **Quem está autorizado a escrever após a troca de líder?**  
   Apenas o **novo líder eleito com maioria de votos no novo `term`**, cuja eleição é restringida pelo log mais atualizado. Se o antigo líder ainda estiver ativo em uma partição minoritária, ele nunca alcança maioria em `AppendEntries` (não consegue avançar `commit_index`), e assim que recebe qualquer RPC com `term` maior faz `STEP_DOWN` para `FOLLOWER`. Na camada do Cluster Sync, o **fencing token** monotônico rejeita também escritas atrasadas vindas de processos Sync obsoletos (`409 STALE_FENCING_TOKEN`).
7. **Qual é o efeito de perder uma réplica, o primário ou a maioria?**  
   - **1 réplica seguidora (de 3):** impacto **nulo na disponibilidade** (`0 ms` de downtime); o líder continua operando normalmente com a outra réplica e depois envia as entradas faltantes na reintegração.
   - **O primário/líder (de 3):** indisponibilidade temporária limitada ao `ELECTION_TIMEOUT` (`~500–900 ms`) até a eleição do novo líder, preservando todas as escritas já confirmadas e truncando eventuais entradas não replicadas do líder antigo na reintegração.
   - **A maioria (2 de 3 ou 3 de 5):** **indisponibilidade total para novas escritas e leituras linearizáveis (bloqueio seguro)** até que a maioria seja restaurada; nenhuma escrita é confirmada nem há risco de *split-brain*.

---

## 9. Referências

1. **Ongaro, D., & Ousterhout, J. (2014).** *In Search of an Understandable Consensus Algorithm (Extended Version).* USENIX ATC. https://raft.github.io/raft.pdf
2. **Naimi, M., Tréhel, M., & Arnold, A. (1996).** *A Log(N) Distributed Mutual Exclusion Algorithm Based on Path Reversal.* Journal of Parallel and Distributed Computing, 34(1), 1–13.
3. **Kleppmann, M. (2016).** *How to do distributed locking.* (Fencing tokens e proteção contra atrasos de processo).
4. **Apache ZooKeeper.** *Recipes and Solutions (referência de fencing e bloqueio cooperativo).* https://zookeeper.apache.org/doc/r3.9.2/recipes.html
