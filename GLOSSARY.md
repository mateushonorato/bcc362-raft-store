# Glossário de Domínio — TP3 (Cluster Sync + Cluster Store Raft)

Este documento define de forma canônica os termos utilizados em código, métricas, documentação e seminário do TP3.

---

## Componentes e Responsabilidades

- **Cluster Sync (`node.py`):** Conjunto de 5 ou 10 nós executando o algoritmo distribuído de exclusão mútua **Naimi–Tréhel (1996)** com reversão de caminhos (`father` e `next_queue`). Garante no máximo 1 nó dentro da seção crítica por vez e emite um *fencing token* crescente, mas **não armazena nem replica R**.
- **Cluster Store (`store.py`):** Conjunto de 3 ou 5 réplicas executando o consenso **Raft (Trilha A — A4)**. Garante replicação por maioria, persistência em WAL (`fsync`), deduplicação idempotente e aplicação determinística sobre R.
- **Recurso R:** Estado compartilhado gerenciado pela máquina de estados determinística do Store (`_apply_committed_locked()`). É composto por um contador inteiro (`counter`), `max_fencing_token`, o mapa de deduplicação (`applied_requests`) e o histórico ordenado (`history`) com metadados de cada operação aplicada.
- **Observador Passivo (`observer.py`):** Serviço passivo de instrumentação que recebe eventos `BEGIN`/`END` dos nós Sync para detectar violações de exclusão mútua (`overlap_events == 0`) e relatórios de tentativas/resultados dos clientes (`/audit/client`).
- **Verificador Oficial (`verifier.py`):** Auditor pós-execução (ou sob demanda) que cruza `/audit/report` do Observador com `/store/state` das réplicas vivas, classificando cada `request_id` único nas 4 classes exigidas e validando convergência total e ausência de perdas.

---

## Estados de Consenso, Execução e Segurança

- **Termo (*Term*):** Época lógica monotônica do protocolo Raft mantida em `meta.json` (`current_term`), incrementada a cada eleição. Serve para detectar líderes obsoletos e ordenar precedência de autoridade no cluster. Não deve ser confundido com o *fencing token*.
- ***Fencing Token* (`fencing_token`):** Inteiro monotônico crescente (`1, 2, 3, ...`) emitido e propagado pelo **Cluster Sync** a cada aquisição/passagem do token de exclusão mútua. Protege R contra escritas tardias vindas de um nó Sync pausado (Família F1 — Momento 3): qualquer requisição inédita com `fencing_token < max_fencing_token` é rejeitada com **HTTP `409 STALE_FENCING_TOKEN`**.
- **Quórum / Maioria:** Número mínimo de réplicas necessário para eleger líder, avançar `commit_index` e confirmar leituras linearizáveis: ⌊N/2⌋ + 1 (`2` de `3` réplicas, ou `3` de `5` réplicas).
- **`COMMITTED` vs. Aplicado (`last_applied`):** Uma entrada está **`COMMITTED`** quando foi persistida com `fsync` no WAL do líder e de uma maioria de réplicas no `current_term`, fazendo `commit_index` avançar. Ela se torna **Aplicada** (`last_applied`) quando `_apply_committed_locked()` executa a transição em R (`counter`, `history`, `applied_requests`). O cliente só recebe `HTTP 200 COMMITTED` após o avanço de `commit_index` e a aplicação em R.
- **`UNKNOWN` vs. Rejeitado (`409`):** `UNKNOWN` (`HTTP 503`, `504` ou falha/timeout TCP) indica **desfecho indeterminado**: o pedido pode ter sido perdido antes do WAL (M2a) ou já ter sido commitado em maioria com perda apenas da resposta (M2b). Por isso o cliente reenvia mantendo o mesmo `request_id`. Já `409 STALE_FENCING_TOKEN` é uma **rejeição determinística** de escrita obsoleta e não altera R.
- **Deduplicação Atômica (`applied_requests`):** Verificação por `request_id` dentro de `_apply_committed_locked()` (além do atalho rápido no líder). Impede que um mesmo `request_id` incremente R mais de uma vez mesmo quando reenviado após troca de líder em índices ou termos distintos (`dedup_hits` incrementado, `deduplicated=True`).

---

## Modelos de Falha, Consistência de Leitura e Métricas

- **Falha por Queda (*Crash-Stop*) vs. Falha por Omissão / Partição:** Na queda (*crash-stop*, ex.: `os._exit(1)`), a réplica para imediatamente e precisa reiniciar/reintegrar para voltar a responder. Na omissão/partição (`set_omission`), a réplica continua executando em memória, porém descarta envios RPC (saída) para pares bloqueados (nos experimentos de partição simétrica, `collect_metrics_tp3.py` configura `set_omission` nos dois lados); sem quórum, leituras linearizáveis retornam `503` e, ao desfazer a partição, entradas especulativas não confirmadas são truncadas (`TRUNCATE_CONFLICT`).
- **Leitura Linearizável (`?mode=linearizable`) vs. Leitura Local (`?mode=local`):** A leitura linearizável só é atendida pelo **líder atual** após confirmar maioria via troca de `AppendEntries` e verificar `commit_index >= noop_index` (Seção 8 do artigo / algoritmo *ReadIndex* da tese de Ongaro, 2014, §6.4), aplicando sincronamente até `commit_index` (`last_applied == commit_index >= read_index`) e retornando `503` sem quórum/NOOP ou `307` em *step-down*. A leitura local lê diretamente o estado em memória da réplica consultada, sinalizando sempre `may_be_stale=True` (pois sem rodada de quórum até um líder isolado em partição pode retornar dados defasados).
- **As 4 Classes do Verificador:**
  - `applied_once`: requisições aplicadas exatamente 1 vez no histórico autoritativo de R.
  - `applied_multiple`: requisições aplicadas mais de 1 vez (deve ser sempre `0`).
  - `not_applied`: requisições que o cliente não viu confirmadas e que não constam em R (esperado apenas para rejeições explícitas `409 STALE_FENCING_TOKEN` em `f1_fencing_validation`).
  - `unknown`: requisições encerradas com resultado indeterminado (ou sem quórum legível) para as quais não há confirmação fechada.
- **Métricas Temporais dos Experimentos:**
  - **Downtime (`downtime_ms`):** Intervalo em que o Cluster Store rejeita/falha novas operações até conseguir atender novamente.
  - **Recuperação de Líder (`recovery_time_ms`):** Tempo desde a injeção de falha no líder (ou retorno da maioria em perda de quórum) até um líder válido responder com quórum.
  - **Catch-up de Reintegração (`reintegration_catchup_ms`):** Tempo desde o reinício da réplica caída (ou reparo de partição) até ela igualar `commit_index` e `counter` ao estado autoritativo do líder.
- **Famílias e Momentos de Falha:**
  - **Família F1 / F2:** Falha em elemento do **Cluster Sync (F1)** vs. falha em réplica do **Cluster Store (F2)** — foco principal de experimentação do TP3.
  - **M1:** Falha com o Store ocioso (sem operação em curso), comparando seguidor (`0 ms` de indisponibilidade) vs. líder (tempo de eleição).
  - **M2a (`after_receive_before_append`):** Queda do líder após receber `POST /store/write`, **antes** de gravar no WAL (`dedup=0` no reenvio).
  - **M2b (`after_commit_before_reply`):** Queda do líder após commit em maioria, **antes** de responder ao cliente (`dedup >= 1` no reenvio).
  - **M3a (`during_replication`, `replicate_to_n=0`):** Queda do líder após gravar no próprio WAL e antes de replicar; na reintegração o antigo líder trunca a entrada órfã (`TRUNCATE_CONFLICT`).
  - **M3b (`during_replication`, `replicate_to_n=1`):** Queda após replicar a apenas 1 seguidor; restrição da Seção 5.4.1 garante vitória do seguidor atualizado e commit indireto via `NOOP` (Seções 5.4.2 e 8), com deduplicação do reenvio.
