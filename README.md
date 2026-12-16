# BCC362 — TP3: Replicação e Tolerância a Falhas em Sistemas Distribuídos (Cluster Sync + Cluster Store Raft)

**Disciplina:** BCC362 — Sistemas Distribuídos (UFOP)  
**Professor:** Joubert Lima  
**Equipe:** Kevin e Mateus  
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
        S1["store1 :7000 (host :7001)<br/>WAL + meta.json (fsync)"]
        S2["store2 :7000 (host :7002)<br/>WAL + meta.json (fsync)"]
        S3["store3 :7000 (host :7003)<br/>WAL + meta.json (fsync)"]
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
Cada nó do Sync recebe `STORE_PEERS` (lista de endpoints do Store) e um `STORE_PREFERRED_URL` distribuído entre `store1`, `store2` e `store3` (além de herdar `store_leader_hint` na transferência do token). Ao enviar `POST /store/write` a um seguidor Raft, o seguidor responde **HTTP `307 Temporary Redirect`** contendo `{"status": "NOT_LEADER", "leader_id": ..., "leader_url": ...}`. O nó Sync atualiza seu cache `store_leader_hint` e redireciona imediatamente ao líder. Caso o endpoint contactado esteja inacessível ou retorne HTTP 503 (ex.: queda do líder anterior ou líder antigo isolado em partição minoritária), o nó Sync aplica um *cooldown* local (`4.0s`) ao endpoint afetado e consulta os demais membros do Store até localizar o novo líder eleito.

---

## 2. Protocolo Raft Implementado (`store.py`) e Garantias de $R$

O módulo [store.py](store.py) implementa o consenso Raft (Ongaro & Ousterhout, 2014) sobre HTTP/JSON sem dependências externas:

- **Persistência Durável (WAL antes dos RPCs):** Cada réplica mantém em `{DATA_DIR}/{STORE_ID}/`:
  - `meta.json`: `current_term` e `voted_for`, gravados atomicamente via arquivo temporário + `flush()` + `os.fsync()` + `os.replace()`.
  - `log.jsonl`: log replicado 1-indexado contendo entradas `WRITE` e `NOOP`, persistido com `flush()` + `os.fsync()` (incluindo `fsync` do diretório ao criar o arquivo) antes de responder a `AppendEntries`, iniciar replicação no líder ou confirmar `COMMITTED`. Truncamentos por conflito e reparos de cauda parcial pós-crash no startup reescrevem o log atomicamente (`atomic_rewrite_jsonl()`).
- **Eleição Segura e Restrição de Log Atualizado (Seção 5.4.1):**
  - `RequestVote` (`POST /raft/request_vote`) rejeita candidatos com `term < current_term`, garante no máximo 1 voto por termo e exige que o log do candidato seja ao menos tão atualizado quanto o do votante: `(cand_last_term > my_last_term) or (cand_last_term == my_last_term and cand_last_idx >= my_last_idx)`.
  - Ao vencer a eleição, o novo líder anexa imediatamente uma entrada **`NOOP`** no termo atual (Seção 5.4.2) para estabelecer autoridade e permitir o commit de entradas de termos anteriores já presentes na maioria.
  - A coleta de votos utiliza fila não-bloqueante com janela limitada (`<= 0.35s`) para que timeouts de DNS/TCP em réplicas caídas nunca sincronizem os timers aleatórios dos sobreviventes.
- **Replicação por Threads Dedicadas e Resolução de Conflitos:**
  - O líder mantém uma **thread replicadora dedicada por seguidor** (`_peer_replicator_loop`), eliminando *head-of-line blocking* quando uma réplica secundária está caída.
  - `AppendEntries` (`POST /raft/append_entries`) implementa *fast backup* (`conflict_index`, `conflict_term`), truncando entradas conflitantes não-commitadas (`TRUNCATE_CONFLICT`) quando uma réplica antiga com entradas órfãs se reintegra.
  - `commit_index` só avança no líder para entradas do `current_term` replicadas em $\ge \lfloor N/2 \rfloor + 1$ réplicas.
- **Máquina de Estados Determinística, Deduplicação Atômica e Fencing:**
  - `_apply_committed_locked()` processa `log[1..commit_index]` em ordem estrita e atualiza `counter`, `history` e `applied_requests`.
  - **Deduplicação atômica no caminho de atualização de $R$:** se `request_id` já consta em `applied_requests` (tanto no *fast-path* do líder quanto dentro de `_apply_committed_locked()`, caso uma entrada reenviada apareça em outro índice/termo), $R$ **não é incrementado novamente**, `dedup_hits` é incrementado e o resultado original é devolvido com `deduplicated=True`.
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
| `STORE_COMMIT_TIMEOUT_S` | `4.0 s` | Prazo máximo no líder para confirmar maioria | Em perda de quórum, libera o handler retornando `503 UNKNOWN` antes de prender indefinidamente (obs.: `node.py` usa timeout HTTP de `2.0 s` por tentativa dentro do orçamento `STORE_WRITE_TIMEOUT`) |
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

Para mitigar o risco do Momento 3 de F1, o projeto implementa **proteção explícita por Fencing Token monotônico**: cada entrada na SC recebe um `fencing_token` crescente; no experimento `f1_fencing_validation` (e no botão **"🛡️ Testar Fencing (F1)"** do Dashboard), demonstramos que uma escrita atrasada tentando usar `fencing_token = 1` após o Store já ter registrado `max_fencing_token = 3` é imediatamente bloqueada com **HTTP `409 STALE_FENCING_TOKEN`**, mantendo $R$ íntegro.

---

## 5. Dependências, Ambiente Verificado e Estrutura do Repositório

### Dependências e Versões Verificadas
- **Runtime dos Contêineres (`Dockerfile`):** `python:3.12-alpine` (utilizando exclusivamente bibliotecas padrão: `http.server`, `http.client`, `urllib`, `threading`, `queue`, `socket`, `signal`, `json`, `os`, `time`, `concurrent.futures`).
- **Dashboard Web (`dashboard/Dockerfile`):** `python:3.12-alpine` com `fastapi`, `uvicorn` e `websockets` (instalados via `pip install --no-cache-dir` sem pinagem explícita de versão no Dockerfile), além de `docker-cli` e `docker-cli-compose`.
- **Host / Orquestração e Gráficos:** `Python 3.14.10`, `Docker 29.10.2`, `Docker Compose 5.8.1`, `matplotlib 3.11.2`, `numpy 2.5.5`.

### Arquivos do Projeto
```text
.
├── store.py                        # Réplica Raft do Cluster Store (eleição, WAL+fsync, R, dedup, fencing, hooks F2)
├── node.py                         # Nó do Cluster Sync (Naimi–Tréhel + cliente Store com redirect 307 e fencing)
├── client.py                       # Gerador de carga com preservação de request_id, retries, p50/p95 e auditoria
├── observer.py                     # Verificador passivo de exclusão mútua (BEGIN/END) e consolidador /audit/report
├── verifier.py                     # Verificador oficial das 4 classes, perdas confirmadas e convergência de réplicas
├── collect_metrics_tp3.py          # Orquestrador de benchmarks Local e Azure Swarm Multi-AZ (11 cenários × 3 reps)
├── tests/                          # Suíte unittest (test_raft.py + test_sync_client_observer.py)
├── dashboard/                      # Dashboard Web em tempo real (Sync Naimi–Tréhel + Store Raft + Controles F2/F1)
├── results/
│   ├── generate_charts_tp3.py      # Script gerador dos 5 gráficos científicos em 300 DPI
│   ├── metrics_tp3_azure.csv       # Tabela CSV consolidada das 33 rodadas Multi-AZ na Azure
│   ├── metrics_tp3_azure.json      # Base JSON completa das 33 rodadas Multi-AZ na Azure
│   ├── metrics_tp3_local.csv       # Tabela CSV de referência single-host (25 rodadas Docker Compose)
│   ├── metrics_tp3_local.json      # Base JSON de referência single-host (Docker Compose)
│   ├── logs_azure/                 # Logs selecionados e relatórios do verificador na Azure Multi-AZ
│   ├── logs/                       # Logs selecionados e relatórios do verificador em execução local
│   └── charts/                     # Gráficos PNG de análise (latência, recuperação, dedup, verificador, local vs nuvem)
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
├── SLIDES_OUTLINE.md               # Roteiro completo dos 16 slides + script da demonstração de 8 minutos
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
# Bateria completa distribuída na nuvem (via SSH na vm1 do Docker Swarm Multi-AZ — 33 execuções):
python3 collect_metrics_tp3.py --mode swarm --stack tp3 --repetitions 3 --requests 10 \
  --json-out results/metrics_tp3_azure.json --csv-out results/metrics_tp3_azure.csv \
  --logs-dir results/logs_azure

# Bateria local equivalente em Docker Compose:
python3 collect_metrics_tp3.py --mode local --repetitions 3 --requests 10

# Regenerar os 5 gráficos comparativos em 300 DPI:
python3 results/generate_charts_tp3.py
```

---

## 7. Resultados Experimentais e Análise (33 Rodadas Reais na Azure Multi-AZ)

Todos os **11 cenários** foram executados com **3 repetições independentes** (`seeds = 52, 62, 72`) diretamente sobre o cluster **Microsoft Azure Docker Swarm Multi-AZ** (`chilecentral`, Zonas 1/2/3 — 50 pedidos por rodada nos cenários de carga concorrente, 8 pedidos na validação de leitura linearizável vs. local e 5 pedidos na validação de *fencing* F1), totalizando **33 rodadas reais** e **1.386 operações legítimas confirmadas**. Os artefatos completos estão em [metrics_tp3_azure.csv](results/metrics_tp3_azure.csv), [metrics_tp3_azure.json](results/metrics_tp3_azure.json) e [results/logs_azure/](results/logs_azure/), preservando também a base single-host anterior para comparação direta em [metrics_tp3_local.csv](results/metrics_tp3_local.csv).

### 7.1. Resumo Consolidado por Cenário — Azure Multi-AZ (Médias das 3 Repetições)

| Cenário | Família | Reps | $R$ Final | Aplicado 1x | Duplicado (>1x) | Perdas Conf. | Violações Mutex | Convergência | Downtime Médio (ms) | Recup. Líder (ms) | Catch-up (ms) | p50 (ms) | p95 (ms) | Retries (Total) | Dedup Hits (Total) | Conflitos Log (Total) | Fencing Rej. (Total) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `baseline_no_fault` | Ref | 3 | 50.0 | 150 | **0** | **0** | **0** | **100%** | 0.00 | 0.00 | 0.00 | 35.14 | 118.26 | 0 | 0 | 0 | 0 |
| `f2_m1_follower_idle` | F2 M1 | 3 | 50.0 | 150 | **0** | **0** | **0** | **100%** | 0.00 | 0.00 | 2993.59 | 40.52 | 393.73 | 0 | 0 | 0 | 0 |
| `f2_m1_leader_idle` | F2 M1 | 3 | 50.0 | 150 | **0** | **0** | **0** | **100%** | 748.73 | 748.73 | 3011.27 | 37.27 | 232.38 | 0 | 0 | 0 | 0 |
| `f2_m2_before_append` | F2 M2a | 3 | 50.0 | 150 | **0** | **0** | **0** | **100%** | 592.14 | 592.14 | 2731.53 | 42.75 | 1499.37 | 3 | 0 | 0 | 0 |
| `f2_m2_before_reply` | F2 M2b | 3 | 50.0 | 150 | **0** | **0** | **0** | **100%** | 599.48 | 599.48 | 3141.74 | 47.38 | 1765.80 | 5 | **3** | 0 | 0 |
| `f2_m3_replication_conflict` | F2 M3a | 3 | 50.0 | 150 | **0** | **0** | **0** | **100%** | 441.79 | 441.79 | 2857.46 | 41.55 | 1573.72 | 5 | 0 | **3** | 0 |
| `f2_m3_replication_partial` | F2 M3b | 3 | 50.0 | 150 | **0** | **0** | **0** | **100%** | 667.54 | 667.54 | 3082.16 | 45.52 | 603.65 | 3 | **3** | 0 | 0 |
| `f2_quorum_loss` | F2 Q | 3 | 50.0 | 150 | **0** | **0** | **0** | **100%** | 7457.73 | 2360.78 | 3190.67 | 43.91 | 7251.51 | 5 | 0 | 0 | 0 |
| `f2_omission_partition` | F2 Omissão | 3 | 50.0 | 150 | **0** | **0** | **0** | **100%** | 715.97 | 715.97 | 2093.49 | 38.95 | 10650.10 | 16 | 0 | **16** | 0 |
| `f2_read_consistency_validation` | F2 Leitura | 3 | 8.0 | 24 | **0** | **0** | **0** | **100%** | 0.00 | 0.00 | 497.44 | 21.98 | 25.71 | 0 | 0 | 0 | 0 |
| `f1_fencing_validation` | F1 | 3 | 4.0 | 12 | **0** | **0** | **0** | **100%** | 0.00 | 0.00 | 0.00 | 22.70 | 24.86 | 0 | 0 | 0 | **3** |

### 7.2. Tabela Completa das 33 Execuções (`metrics_tp3_azure.csv`)

| Cenário | Rep | Seed | Term (Ini→Fim) | $R$ | 1x / Dup / Lost | Overlap | Conv. | Downtime (ms) | Recup. (ms) | Catch-up (ms) | p50 (ms) | p95 (ms) | Retries | Dedup | Confl. | Fence |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `baseline_no_fault` | 1 | 52 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 0.00 | 34.14 | 77.81 | 0 | 0 | 0 | 0 |
| `baseline_no_fault` | 2 | 62 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 0.00 | 34.60 | 81.52 | 0 | 0 | 0 | 0 |
| `baseline_no_fault` | 3 | 72 | 2 → 2 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 0.00 | 36.69 | 195.46 | 0 | 0 | 0 | 0 |
| `f2_m1_follower_idle` | 1 | 52 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 2778.79 | 45.80 | 956.58 | 0 | 0 | 0 | 0 |
| `f2_m1_follower_idle` | 2 | 62 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 3166.83 | 38.80 | 134.56 | 0 | 0 | 0 | 0 |
| `f2_m1_follower_idle` | 3 | 72 | 1 → 1 | 50 | 50 / 0 / 0 | 0 | True | 0.00 | 0.00 | 3035.16 | 36.95 | 90.04 | 0 | 0 | 0 | 0 |
| `f2_m1_leader_idle` | 1 | 52 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 813.49 | 813.49 | 3205.64 | 36.87 | 258.61 | 0 | 0 | 0 | 0 |
| `f2_m1_leader_idle` | 2 | 62 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 716.73 | 716.73 | 2826.32 | 38.12 | 308.22 | 0 | 0 | 0 | 0 |
| `f2_m1_leader_idle` | 3 | 72 | 3 → 4 | 50 | 50 / 0 / 0 | 0 | True | 715.98 | 715.98 | 3001.84 | 36.83 | 130.32 | 0 | 0 | 0 | 0 |
| `f2_m2_before_append` | 1 | 52 | 5 → 6 | 50 | 50 / 0 / 0 | 0 | True | 528.24 | 528.24 | 2829.55 | 38.84 | 700.55 | 1 | 0 | 0 | 0 |
| `f2_m2_before_append` | 2 | 62 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 519.58 | 519.58 | 2860.95 | 45.92 | 601.26 | 1 | 0 | 0 | 0 |
| `f2_m2_before_append` | 3 | 72 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 728.61 | 728.61 | 2504.10 | 43.49 | 3196.29 | 1 | 0 | 0 | 0 |
| `f2_m2_before_reply` | 1 | 52 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 729.22 | 729.22 | 3070.97 | 56.92 | 954.57 | 1 | 1 | 0 | 0 |
| `f2_m2_before_reply` | 2 | 62 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 532.42 | 532.42 | 3187.02 | 41.31 | 2093.34 | 2 | 1 | 0 | 0 |
| `f2_m2_before_reply` | 3 | 72 | 3 → 4 | 50 | 50 / 0 / 0 | 0 | True | 536.80 | 536.80 | 3167.23 | 43.91 | 2249.50 | 2 | 1 | 0 | 0 |
| `f2_m3_replication_conflict` | 1 | 52 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 558.39 | 558.39 | 2382.66 | 41.41 | 2333.72 | 2 | 0 | 1 | 0 |
| `f2_m3_replication_conflict` | 2 | 62 | 3 → 4 | 50 | 50 / 0 / 0 | 0 | True | 430.05 | 430.05 | 3121.56 | 42.38 | 2063.46 | 2 | 0 | 1 | 0 |
| `f2_m3_replication_conflict` | 3 | 72 | 5 → 6 | 50 | 50 / 0 / 0 | 0 | True | 336.93 | 336.93 | 3068.17 | 40.86 | 323.98 | 1 | 0 | 1 | 0 |
| `f2_m3_replication_partial` | 1 | 52 | 7 → 9 | 50 | 50 / 0 / 0 | 0 | True | 750.00 | 750.00 | 3160.71 | 43.32 | 679.37 | 1 | 1 | 0 | 0 |
| `f2_m3_replication_partial` | 2 | 62 | 1 → 3 | 50 | 50 / 0 / 0 | 0 | True | 730.54 | 730.54 | 3178.91 | 50.77 | 769.50 | 1 | 1 | 0 | 0 |
| `f2_m3_replication_partial` | 3 | 72 | 1 → 3 | 50 | 50 / 0 / 0 | 0 | True | 522.09 | 522.09 | 2906.85 | 42.47 | 362.09 | 1 | 1 | 0 | 0 |
| `f2_quorum_loss` | 1 | 52 | 1 → 11 | 50 | 50 / 0 / 0 | 0 | True | 7316.29 | 2221.34 | 3209.24 | 41.02 | 7166.90 | 2 | 0 | 0 | 0 |
| `f2_quorum_loss` | 2 | 62 | 12 → 23 | 50 | 50 / 0 / 0 | 0 | True | 7525.69 | 2426.11 | 3235.31 | 44.06 | 7202.50 | 2 | 0 | 0 | 0 |
| `f2_quorum_loss` | 3 | 72 | 1 → 12 | 50 | 50 / 0 / 0 | 0 | True | 7531.22 | 2434.88 | 3127.46 | 46.66 | 7385.12 | 1 | 0 | 0 | 0 |
| `f2_omission_partition` | 1 | 52 | 1 → 3 | 50 | 50 / 0 / 0 | 0 | True | 1160.14 | 1160.14 | 2020.84 | 40.50 | 11964.89 | 6 | 0 | 6 | 0 |
| `f2_omission_partition` | 2 | 62 | 4 → 5 | 50 | 50 / 0 / 0 | 0 | True | 433.80 | 433.80 | 2008.30 | 38.93 | 9994.73 | 5 | 0 | 5 | 0 |
| `f2_omission_partition` | 3 | 72 | 1 → 2 | 50 | 50 / 0 / 0 | 0 | True | 553.97 | 553.97 | 2251.32 | 37.43 | 9990.69 | 5 | 0 | 5 | 0 |
| `f2_read_consistency_validation` | 1 | 52 | 3 → 3 | 8 | 8 / 0 / 0 | 0 | True | 0.00 | 0.00 | 492.41 | 21.74 | 27.43 | 0 | 0 | 0 | 0 |
| `f2_read_consistency_validation` | 2 | 62 | 1 → 1 | 8 | 8 / 0 / 0 | 0 | True | 0.00 | 0.00 | 500.70 | 21.48 | 24.26 | 0 | 0 | 0 | 0 |
| `f2_read_consistency_validation` | 3 | 72 | 1 → 1 | 8 | 8 / 0 / 0 | 0 | True | 0.00 | 0.00 | 499.20 | 22.73 | 25.44 | 0 | 0 | 0 | 0 |
| `f1_fencing_validation` | 1 | 52 | 1 → 1 | 4 | 4 / 0 / 0 *(+1 stale)* | 0 | True | 0.00 | 0.00 | 0.00 | 23.16 | 24.85 | 0 | 0 | 0 | 1 |
| `f1_fencing_validation` | 2 | 62 | 1 → 1 | 4 | 4 / 0 / 0 *(+1 stale)* | 0 | True | 0.00 | 0.00 | 0.00 | 22.80 | 24.75 | 0 | 0 | 0 | 1 |
| `f1_fencing_validation` | 3 | 72 | 1 → 1 | 4 | 4 / 0 / 0 *(+1 stale)* | 0 | True | 0.00 | 0.00 | 0.00 | 22.14 | 24.98 | 0 | 0 | 0 | 1 |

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

<p align="center">
  <img src="results/charts/05_local_vs_azure_multiaz.png" alt="Local Single-Host vs Azure Multi-AZ" width="850">
</p>

1. **Segurança Absoluta e Integridade (`applied_multiple = 0`, `lost_confirmed = 0`, `overlap = 0`):** Em todas as **33 rodadas na Azure Multi-AZ** (totalizando **1.386 operações legítimas** sobre $R$), o verificador oficial confirmou **100% aplicados exatamente uma vez**, zero duplicações, zero perdas confirmadas, zero violações de exclusão mútua no Cluster Sync e 100% de convergência, além de **3/3 rejeições** de escrita obsoleta (`409 STALE_FENCING_TOKEN`) em `f1_fencing_validation`.
2. **Distinção Líder vs. Seguidor (Momento 1):** A queda de um seguidor ocioso (`f2_m1_follower_idle`) produziu **0,00 ms** de indisponibilidade, validada empiricamente por sonda imediata de `GET /store/read?mode=linearizable` retornando `HTTP 200` logo após o crash do seguidor; já a queda do líder (`f2_m1_leader_idle`) gerou **748,73 ms** médios de indisponibilidade até a eleição do novo líder em outra Zona de Disponibilidade.
3. **Diferença Precisa entre Momento 2a (`dedup = 0`) e Momento 2b (`dedup = 3`):** Em `f2_m2_before_append` (crash antes do WAL), os **3 reenvios** foram aplicados pela primeira vez pelo novo líder (`dedup_hits = 0`). Já em `f2_m2_before_reply` (crash após commit em maioria e antes do ACK), os **5 reenvios** (incluindo tentativas antes da estabilização do novo líder) acionaram exatamente **1 hit de deduplicação por repetição (`dedup_hits = 3`)**, devolvendo `COMMITTED` sem incrementar $R$ duas vezes.
4. **Momento 3 Determinístico (`M3a confl = 3/3` e `M3b dedup = 3/3`):** Após corrigir a condição de corrida em `store.py` (flag atômica `replication_paused` sob `self.lock` durante o hook `during_replication`), `f2_m3_replication_conflict` reproduziu de forma **100% determinística** a entrada órfã e o truncamento de conflito na reintegração (`log_conflicts_resolved = 1` em 3/3 reps, `dedup = 0`), enquanto `f2_m3_replication_partial` (`replicate_to_n=1`) validou a restrição da Seção 5.4.1 e o commit via `NOOP` (Seção 5.4.2) com `dedup_hits = 3/3`.
5. **Falha por Omissão / Partição Simétrica sem Crash (`f2_omission_partition`):** Ao isolar bidirecionalmente o líder via `set_omission` sem derrubar o contêiner, o líder antigo bloqueou leituras linearizáveis (`503 READ_INDEX_QUORUM_FAILED` em **3/3 reps**), a maioria nas outras duas AZs elegeu um novo líder em **715,97 ms** médios e o *cooldown* em HTTP `503` em `node.py` redirecionou o Sync ao novo líder; após o reparo da partição, o líder antigo realizou `STEP_DOWN` automático e truncou **16 entradas especulativas órfãs** (`6 + 5 + 5`), convergindo perfeitamente para $R=50$.
6. **Leitura Linearizável vs. Local (`f2_read_consistency_validation`) e Perda de Quórum (`f2_quorum_loss`):** Ao isolar um seguidor após 5 commits enquanto a maioria avançava até $R=8$, a leitura `?mode=local` no seguidor devolveu dado defasado (`counter=5`, `may_be_stale=True`) enquanto `?mode=linearizable` no líder devolveu `counter=8` em **3/3 reps** (catch-up médio de **497,44 ms** após o reparo). Já em `f2_quorum_loss`, com 2/3 réplicas caídas, leituras linearizáveis e novas escritas foram bloqueadas com segurança (`linearizable_blocked_no_quorum = True` em **3/3 reps**) enquanto `?mode=local` seguiu respondendo; restaurada a 2ª réplica, o quórum recuperou em **2.360,78 ms** médios e a 3ª réplica sincronizou em **3.190,67 ms** (cronometragem corrigida a partir do reinício da 3ª réplica).
7. **Comparação Local (Single-Host) vs. Nuvem Azure Multi-AZ:** Como mostra o Gráfico 5 (`05_local_vs_azure_multiaz.png`), nos cenários de 50 requisições a latência mediana média por cenário (`p50`) passou de `~13,6–19,0 ms` no ambiente local (`12,89–23,66 ms` por execução em `metrics_tp3_local.csv`) para `~35,1–47,4 ms` na Azure Multi-AZ (`~22,0–22,7 ms` médios nos micro-cenários de leitura e fencing) devido ao túnel VXLAN inter-AZ (`0,87–1,21 ms` RTT) e ao `fsync` em disco gerenciado `StandardSSD_LRS`. A recuperação de líder permaneceu equivalente (`~442–749 ms` médios na Azure vs. `~523–817 ms` nas quedas simples locais, dominada pelo `ELECTION_TIMEOUT` de `450–900 ms`), e o *catch-up* pós-crash de 1 réplica passou de `~1,54–2,40 s` médios no restart local Compose (ou `~3,42 s` após restauração em `f2_quorum_loss`) para `~2,73–3,19 s` no reagendamento distribuído pelo Docker Swarm (`docker service update --force`; `~2,09 s` após reparo de partição em `f2_omission_partition`).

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
   A **deduplicação atômica por `request_id` dentro da máquina de estados `_apply_committed_locked()`** (e no *fast-path* de entradas já aplicadas). Mesmo que um pedido chegue múltiplas vezes por reenvio ou apareça em índices distintos de termos diferentes, `request_id in applied_requests` impede um segundo incremento em `counter`, retornando o resultado original (`deduplicated=True`).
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
