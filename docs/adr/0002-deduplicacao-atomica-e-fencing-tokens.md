# ADR 0002 — Deduplicação Atômica na Máquina de Estados e Fencing Tokens

- **Status:** Aceito
- **Data:** 2026-12-13
- **Escopo:** [src/cluster/store.py](../../src/cluster/store.py) (`_apply_committed_locked`, `handle_write`) e [src/cluster/node.py](../../src/cluster/node.py) (`acquire`, `release`, `write_to_store`)

## Contexto

Na arquitetura TP3 existem duas classes distintas de risco quando há atrasos de rede ou quedas durante uma seção crítica:

1. **Reenvios idempotentes pós-falha F2 (M2b / M3b):** O cliente (`client.py`) recebeu `UNKNOWN` (ex.: líder caiu após commitar em maioria, antes de enviar o ACK HTTP 200) e reenvia com o mesmo `request_id`. Se uma réplica verificar duplicidade apenas na memória do líder antes do WAL — e não na máquina de estados determinística —, um reenvio após troca de líder ou uma entrada reescrita em outro termo/índice pode aplicar o incremento em R duas vezes.
2. **Escrita atrasada do Cluster Sync (F1 — Momento 3):** Um nó Sync adquire o token, sofre pausa longa / falsa suspeita, e outro nó Sync adquire uma nova época de token e avança R; ao acordar, o nó atrasado poderia tentar aplicar uma escrita antiga.

## Decisão

1. **Deduplicação atômica dentro de `_apply_committed_locked()`:** Ao processar cada entrada `WRITE` em ordem estrita de `log_index`, o Store verifica `request_id in self.applied_requests`. Se já foi aplicado anteriormente, `R.counter` **não é incrementado novamente**, `dedup_hits` é contabilizado e o resultado original é preservado e devolvido com `deduplicated=True` (além de *fast-path* em `handle_write` quando já aplicado).
2. **Proteção por *Fencing Token* monotônico:** O Cluster Sync mantém e propaga um contador inteiro crescente `fencing_token` junto à passagem do token Naimi–Tréhel. Cada entrada `WRITE` gravada no WAL (`log.jsonl`) registra seu `fencing_token`, e o Store reconstrói deterministicamente em memória o `max_fencing_token` ao aplicar cada operação em `_apply_committed_locked()`, rejeitando requisições **inéditas** com `fencing_token < max_fencing_token` via **HTTP `409 STALE_FENCING_TOKEN`** e mantendo prioridade para idempotência caso um `request_id` já aplicado chegue novamente.

## Alternativas Consideradas

1. **Deduplicar apenas na borda HTTP do líder:** Não protege caso duas entradas diferentes com o mesmo `request_id` acabem sendo commitadas após troca de líder ou *replay* pós-crash.
2. **Usar `term` do Raft no lugar de *fencing token* do Sync:** Incorreto — `term` ordena autoridade entre réplicas do **Store**, enquanto `fencing_token` ordena entradas sucessivas na seção crítica do **Sync**.

## Consequências

- **Positivas:** Separação clara entre segurança *at-most-once* de reenvios no Store e proteção contra processos zumbis no Sync; validado empiricamente em `f2_m2_before_reply`, `f2_m3_replication_partial` e `f1_fencing_validation` (`409 STALE_FENCING_TOKEN`).
- **Negativas / Limitações:** `applied_requests` cresce linearmente com o histórico de requisições da execução (adequado ao escopo experimental de dezenas a centenas de operações por bateria; em produção exigiria janela/TTL e *snapshotting*).
