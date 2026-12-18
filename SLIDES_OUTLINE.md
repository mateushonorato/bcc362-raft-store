# Roteiro da Apresentação — BCC362 (TP3)
**Tema:** Replicação e Tolerância a Falhas com Raft (Trilha A — A4) sobre Cluster Sync Naimi–Tréhel  
**Equipe:** Kevin e Mateus  
**Apresentação Google Slides:** `1CNeCeO3ty9MBkv6JVDWjVnfqwWfdY0dQvJJQFCsZttE` (15 slides de conteúdo + 1 slide de referências/encerramento, em Português do Brasil)  
**Duração:** 25 minutos (Arquitetura 4 min | Replicação 5 min | Demonstração 8 min | Resultados 3 min | Discussão 5 min)

---

## Estrutura dos 16 Slides (15 de Conteúdo + 1 de Referências)

1. **Capa:** Título do TP3, disciplina BCC362 (UFOP), integrantes, Trilha A (Sync Naimi–Tréhel A7 + Store Raft A4), Azure Multi-AZ (3 Zonas) e resumo das **33 rodadas (1.386 ops 1x)**.
2. **Da Sincronização à Replicação (TP2 → TP3):** Separação estrita de responsabilidades entre Cluster Sync (exclusão mútua + fencing token) e Cluster Store (replicação + persistência + deduplicação). Diagrama completo da arquitetura.
3. **Modelo de R e Contrato de Confirmação:** Estrutura de R reconstruída deterministicamente a partir do WAL (`counter` + `history` com `request_id`, `term`, `log_index`, `fencing_token`), critério exato de `COMMITTED` (WAL `fsync` + maioria Raft + `commit_index` + aplicação) e tratamento de `UNKNOWN` (timeout, queda, partição ou perda de quórum).
4. **Arquitetura Interna do Raft (`store.py`):** Papéis (`FOLLOWER`, `CANDIDATE`, `LEADER`), persistência durável em `meta.json` (`os.replace` atômico) e `log.jsonl` (`fsync` + reparo/truncamento atômico), eleição com restrição de log atualizado (Seção 5.4.1), fila não-bloqueante (`<= 0,35 s`), regra de commit no termo atual (Seção 5.4.2) + `NOOP` inicial (Seção 8), threads replicadoras dedicadas por seguidor (`_peer_replicator_loop`) e Regra #5 monotônica do seguidor.
5. **Escrita, Redirecionamento 307 e Leituras:** Fluxo ponta a ponta em 5 etapas, descoberta do líder via `307 NOT_LEADER`, cooldown de `4,0 s` (sondando pares em queda/`503` e retornando `504 UNKNOWN` imediato em timeout TCP de `2,0 s` para retry no novo líder), e política de leitura (`?mode=linearizable` via Seção 8 / *ReadIndex* — tese de Ongaro §6.4 — checando maioria + `NOOP` commitado vs. `?mode=local` com `may_be_stale=True`, validada 3/3 na Azure com `R=5` defasado vs. `R=8` no líder e sincronização em `491 ms`).
6. **Deduplicação Atômica e Fencing Tokens:** Deduplicação por `request_id` dentro de `_apply_committed_locked()` (evitando duplicidade em M2b/M3b após troca de líder) e proteção de *fencing* monotônico (`409 STALE_FENCING_TOKEN`), validada 3/3 na Azure (`4` válidas + `3/3` obsoletas bloqueadas).
7. **Família de Falhas F2 — Os 3 Momentos no Store:**
   - **M1 (Sem op.):** Seguidor caído = `0,00 ms` de indisponibilidade (comprovado via sonda `ReadIndex` HTTP 200; catch-up `2.802 ms`) vs. Líder caído = `759,3 ms` médios entre AZs (`3.050 ms` catch-up).
   - **M2 (Pré-ACK):** `after_receive_before_append` (`4 reenvios, dedup=0`) vs. `after_commit_before_reply` (`10 reenvios, dedup=8`).
   - **M3 (Durante replicação):** `during_replication rep=0` com flag atômica `replication_paused` garantindo entrada órfã e `TRUNCATE_CONFLICT` determinístico em **3/3 repetições**; `rep=1` validando restrição 5.4.1 + `NOOP` (5.4.2 / §8) + `dedup=3/3`.
8. **Quórum, Omissão (F2) e Análise da Família F1:**
   - Perda de quórum (`f2_quorum_loss`, 1/3 viva): bloqueio seguro CP de escritas e `ReadIndex` (3/3), `7.843 ms` de indisponibilidade e `2.749 ms` de recuperação após retorno da 2ª réplica.
   - Partição simétrica por omissão sem crash (`f2_omission_partition`, ação `set_omission` em `/admin/fault`): `ReadIndex` retorna `503` no líder isolado (3/3), maioria elege novo líder em `635 ms` e líder antigo faz `STEP_DOWN` + trunca **16 entradas órfãs (`5+6+5`)** na reconciliação.
   - Análise teórica da família não escolhida (F1 — Sync Naimi–Tréhel) e mitigação via fencing token.
9. **Temporizadores, Hooks F2 e Verificador Oficial:** Tabela completa dos timeouts e limitações declaradas, documentação dos hooks em `/admin/fault`, as 4 categorias + convergência no `verifier.py` e validação de leituras/quórum por `collect_metrics_tp3.py`.
10. **Panorama Experimental (33 Rodadas — Azure):** KPIs consolidados (`1.386` ops 1x, `0` duplicatas/perdas, `0` violações de mutex, `100%` convergência) e tabela resumo dos 11 cenários (3x cada) com arredondamento uniforme e distinção explícita entre métricas por repetição vs. totais 3x.
11. **Resultados — Latência e Recuperação (Gráficos 1/3):** Análise dos gráficos `01_latencia_p50_p95_cenarios.png` e `02_indisponibilidade_recuperacao.png` (`p50` estável em `36,0–47,5 ms`, `p95` até `10,64 s`, eleição `494–887 ms`).
12. **Resultados — Deduplicação e Verificador (Gráficos 2/3):** Análise dos gráficos `03_reenvios_deduplicacao.png` (médias por execução) e `04_classificacao_verificador.png` frente aos totais acumulados das 3 repetições (contraste M2a/M2b, M3a 3/3, 16 conflitos por omissão, `50/50` aplicados 1x nas rodadas concorrentes e `4` legítimas + `1` obsoleta 409 em F1).
13. **Azure Multi-AZ: Local vs. Nuvem Real (Gráficos 3/3):** Topologia em 3 AZs (`chilecentral`, RTT inter-AZ `0,87–1,21 ms`) e gráfico `05_local_vs_azure_multiaz.png` comparando ambiente local Docker Compose vs. Azure Swarm Multi-AZ (catch-up pós-crash `2,80–3,39 s`; `1,85 s` na partição sem crash).
14. **Demonstração ao Vivo (Roteiro de 8 min):** Checklist no Dashboard Web (`:8080`, local ou Azure Swarm) + inspeção de logs reais da Azure.
15. **Questões do Seminário e Limitações:** Respostas objetivas às 7 questões da Seção 8 do TP3 e escopo declarado (sem tolerância bizantina, sistema CP sob perda de maioria, local vs. 3 VMs Azure Multi-AZ).
16. **Referências e Encerramento:** Bibliografia técnica (USENIX ATC '14 + Tech Report Raft, tese de doutorado de Ongaro §6.4, Naimi–Tréhel, Kleppmann com URL e ZooKeeper) e fechamento.

---

## Roteiro da Demonstração ao Vivo (8 Minutos)

1. **Minuto 0–2 — Cena 1: Normal (TP2+TP3) & Dashboard:**
   - Abrir o Dashboard web (`:8080`, Azure Multi-AZ via `azure/cluster.sh` ou Docker Compose local) no modo **🎬 Demo 4 Cenas**, exibindo o **Palco Arquitetural Vivo** (Sync Naimi–Tréhel `N1–N5` → Ponte Sync→Store → Triângulo Multi-AZ Raft `store1..3`) e o **Raio-X do WAL**.
   - Clicar diretamente nos nós **`N2`** e **`N4`** do anel Sync (`+1 escrita`) e executar **📊 Carga Normal** (**▶️ Iniciar**), observando `R.counter` avançar com `overlap=0`, `Convergido` e commits alinhados nas 3 réplicas.
2. **Minuto 2–4 — Cena 2: Quedas M1 & Muro CP:**
   - Clicar em **👑 Derrubar Líder** e observar a eleição automática em `< 1 s` para um novo termo e escrita confirmada com quórum `2/3` (**✍️ +1 Escrita**).
   - Clicar em **💀 Derrubar 2ª Réplica (Forçar 1/3 CP)** e disparar **✍️ +1 Escrita (Testar Muro CP)**: mostrar a ponte em **🔒 MURO CP (1/3)** devolvendo `UNKNOWN` enquanto o Sync entra e libera o token sem deadlock. Clicar em **🔄 Restaurar Quórum** e acompanhar o catch-up automático no WAL.
3. **Minuto 4–6 — Cena 3: Hooks M2b (Dedup) & M3a (Conflito):**
   - Clicar em **⚡ Rodar M2b (Dedup)**: mostrar queda pós-commit/pré-ACK, troca de termo e aumento de **Dedup Hits** (`♻️ DEDUP`) sem duplicar `R`; restaurar a réplica caída.
   - Clicar em **⚡ Rodar M3a (Conflito)**, clicar em **`N3`** no anel Sync para confirmar escrita no novo termo e clicar em **🔄 Restaurar Todas**, exibindo `TRUNCATE_CONFLICT` (`Confl.: 1`) ao vivo no Raio-X do WAL (e complementar com [f2_m3_replication_conflict.log](results/logs_azure/f2_m3_replication_conflict.log) e [metrics_tp3_azure.csv](results/metrics_tp3_azure.csv)).
4. **Minuto 6–8 — Cena 4: Fencing F1 & Auditoria Final:**
   - Clicar em **🛡️ Testar Fencing (F1 · 409)** mostrando a ponte em **🛡️ ESCUDO 409** (`STALE_FENCING_TOKEN`) com `R.counter` preservado.
   - Clicar em **✅ Auditar 4 Classes** finalizando com `0` duplicatas, `0` perdas confirmadas, `0` violações de mutex e `100%` de convergência (mantendo as 4 sessões gravadas no **Replay Player** como backup offline/passo a passo).
