# ADR 0003 — Implantação em Azure Multi-AZ com 3 Managers Docker Swarm

- **Status:** Aceito
- **Data:** 2026-12-13
- **Escopo:** [docker-stack.yml](../../docker-stack.yml) e [scripts/azure/cluster.sh](../../scripts/azure/cluster.sh)

## Contexto

Após esgotamento do *Free Tier* na Oracle Cloud do TP2, foi necessário validar o sistema distribuído do TP3 em infraestrutura real na nuvem utilizando a assinatura acadêmica **Azure for Students**, que impõe um teto de **6 vCPUs** por região e créditos limitados. Além disso, o foco do TP3 é tolerar falhas reais de réplica/host sem perder quórum nem perder o plano de controle em caso de queda de uma máquina.

## Decisão

Provisionar **3 VMs distribuídas em 3 Zonas de Disponibilidade distintas** (`Zone 1`, `Zone 2`, `Zone 3`) na região `chilecentral` (menor RTT até o Brasil disponível dentro das regiões habilitadas na assinatura acadêmica), somando exatamente **6 vCPUs** (`vm1`: `Standard_B2als_v2`; `vm2` e `vm3`: `Standard_B2ats_v2` com 2 vCPUs cada, discos gerenciados `StandardSSD_LRS` e rede privada/VXLAN `syncnet`):

- **Todos os 3 nós atuam como Managers no Docker Swarm (`3 Managers`)**, evitando ponto único de falha no orquestrador quando uma zona cai.
- Cada réplica Raft (`store1`, `store2`, `store3`) e seu volume persistente ficam fixados via *placement constraint* em sua respectiva zona (`vm1`→AZ1, `vm2`→AZ2, `vm3`→AZ3), distribuindo também os 5 nós Sync e clientes pelas 3 zonas.
- Exposição externa no NSG restringida às portas `22/tcp` e `8080/tcp`, enquanto todo tráfego Raft (`7000`), Sync (`8000`) e Observer (`9000`) permanece isolado na overlay network VXLAN.
- Automação explícita em [scripts/azure/cluster.sh](../../scripts/azure/cluster.sh) com `./scripts/azure/cluster.sh stop` para desalocar VMs entre sessões e zerar cobrança de vCPU.

## Alternativas Consideradas

1. **1 VM grande com Docker Compose:** Não valida latência real inter-datacenter (VXLAN entre AZs), I/O real em disco remoto gerenciado nem failover distribuído de serviços Swarm.
2. **Cluster em `1 Manager + 2 Workers`:** Se o nó Manager cair, comandos `docker service` e reconciliação de serviços do Swarm deixam de responder, inviabilizando testes de queda ou manutenção com a Zona 1 indisponível.

## Consequências

- **Positivas:** Experimentos reais em 3 zonas físicas independentes (RTT inter-AZ `~0,87–1,21 ms`), mantendo quórum tanto no consenso Raft (2/3) quanto no plano de controle do Docker Swarm (2/3), cabendo na cota acadêmica de 6 vCPUs.
- **Negativas / Trade-offs:** Imagens Docker são construídas localmente nas 3 VMs em paralelo (`scripts/azure/cluster.sh deploy`) e exigem refresh dos serviços em execução (`docker service update --force`) ao publicar alterações de código sem trocar tags; `vm2` e `vm3` com 1 GB de RAM dependem de swap de 1 GB durante builds paralelos.
