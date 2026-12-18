# ADR 0001 — Threads Replicadoras Dedicadas por Seguidor no Raft

- **Status:** Aceito
- **Data:** 2026-12-13
- **Escopo:** [src/cluster/store.py](../../src/cluster/store.py) (`RaftStoreNode._peer_replicator_loop`)

## Contexto

No modelo Raft, um líder envia `AppendEntries` periodicamente (heartbeats) e sempre que novas entradas são gravadas no WAL local. Se o líder replicar para todos os seguidores de forma sequencial na mesma thread — ou aguardar todos os pares numa única barreira síncrona —, a queda de um único seguidor transforma timeouts TCP/HTTP (`RPC_TIMEOUT_MS = 300 ms`) em bloqueio de linha (*head-of-line blocking*), degradando a latência de escrita e até impedindo que o quórum majoritário confirme a operação dentro do orçamento de resposta.

## Decisão

O líder mantém uma **thread replicadora dedicada e independente para cada par remoto** (`_peer_replicator_loop` + `threading.Event` por peer em `self.peer_wakeups`), acordada imediatamente ao anexar entradas (`_wakeup_all_replicators`) e nos ticks de `HEARTBEAT_INTERVAL_MS` (`120 ms`).

Adicionalmente, a coleta de votos em eleições (`_run_election`) dispara `RequestVote` em paralelo através de `queue.Queue` com janela limitada a `<= 0,35 s`, evitando que timeouts em nós mortos sincronizem os timers aleatórios dos candidatos sobreviventes.

## Alternativas Consideradas

1. **Loop único síncrono sequencial sobre todos os peers:** Simples, porém um único seguidor offline adiciona centenas de milissegundos em toda rodada de escrita ou heartbeat.
2. **ThreadPool criado a cada heartbeat/escrita:** Aumentaria criação repetida de threads e dificultaria controle individual de `next_index` / *backpressure* por seguidor durante *catch-up*.

## Consequências

- **Positivas:** A queda de 1 seguidor (em 3 réplicas) ou até 2 seguidores (em 5 réplicas) produz **`0,00 ms` de indisponibilidade** e não atrasa o commit pela maioria viva; réplicas que voltam do crash recebem lotes atrasados em seu próprio ritmo sem afetar o caminho crítico.
- **Negativas / Cuidados:** Exige sincronização explícita via `self.lock` ao ler `self.log`/`next_index`/`match_index`, além do booleano atômico `replication_paused` para tornar o hook M3 (`during_replication`) determinístico nos experimentos.
