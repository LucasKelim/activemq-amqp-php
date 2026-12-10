# Roteiro de Gravação — Demonstração do Sistema (ActiveMQ + AMQP 1.0 + PHP)

**Disciplina:** Desenvolvimento Web II — IFC Campus Rio do Sul  
**Duração estimada:** ~4 a 5 minutos  
**Objetivo:** Demonstrar na prática o ambiente containerizado com Apache ActiveMQ Classic, cliente AMQP 1.0 nativo em PHP e os três cenários avaliados no relatório (Fila *Point-to-Point*, Tópico *Fan-out* e Persistência KahaDB vs. Volátil).

---

## Preparação antes de gravar

1. **Suba o broker limpo** (opcionalmente zerando o volume para iniciar com contadores zerados no console):
   ```zsh
   docker compose down -v
   docker compose up -d activemq
   ```
2. **Organize a tela:**
   - **Terminal 1 (esquerda):** Consumidores
   - **Terminal 2 (direita):** Produtor / comandos Docker
   - **Navegador:** `http://localhost:8161/admin` (usuário `admin`, senha `admin`) já autenticado na aba **Queues**
3. Aumente a fonte dos terminais para facilitar a leitura no vídeo.

---

## Cena 1 — Abertura e Arquitetura (~35s)

**Na tela:** Editor com `docker-compose.yml` e a estrutura de pastas do projeto aberta.

**Fala sugerida:**
> "Olá! Neste vídeo vou demonstrar o trabalho prático de mensageria assíncrona da disciplina de Desenvolvimento Web II, utilizando **Apache ActiveMQ Classic** em **Docker** e clientes em **PHP** comunicando-se via protocolo **AMQP 1.0**.
>
> Aqui no `docker-compose.yml` temos dois serviços: o broker ActiveMQ expondo a porta `5672` para AMQP 1.0 e `8161` para o console web, com um volume dedicado para persistência no **KahaDB**; e o container PHP para rodar o produtor e os consumidores sem depender de instalação local."

---

## Cena 2 — Visão Rápida do Código (~40s)

**Na tela:** Passar brevemente por `src/Amqp10Client.php`, `src/producer.php` e `src/consumer.php`.

**Fala sugerida:**
> "Como bibliotecas PHP mais comuns como a `php-amqplib` usam AMQP 0-9-1 e o ActiveMQ utiliza **AMQP 1.0**, implementei o cliente nativo `Amqp10Client.php` diretamente sobre sockets TCP. Ele realiza autenticação SASL PLAIN, controle de fluxo com **`link-credit = 1`** — garantindo que cada instância consumidora leia exatamente uma mensagem e encerre — e envia **heartbeats** a cada 10 segundos para evitar o timeout de 30 segundos do ActiveMQ em conexões ociosas.
>
> Agora vamos ver os três cenários funcionando na prática."

---

## Cena 3 — Cenário 1: Fila *Point-to-Point* com 5 Consumidores (~1m15s)

**Na tela:** Os dois terminais lado a lado.

### Comandos

1. **Terminal 1 (esquerda):** Iniciar as 5 instâncias consumidoras:
   ```zsh
   ./run_consumers.sh
   ```
   *(Mostrar no output que as 5 instâncias conectaram em `queue://dw2.mensagens` e aguardam com `link-credit=1`.)*

2. **Terminal 2 (direita):** Executar o produtor:
   - **Opção A (fiel ao intervalo de 60s — recomendado acelerar/cortar na edição):**
     ```zsh
     docker compose run --rm php src/producer.php
     ```
   - **Opção B (sem edição de vídeo):**
     ```zsh
     docker compose run --rm php src/producer.php --interval=5
     ```
     *(Mencionar que o padrão do script é `--interval=60`, conforme documentado no relatório, e que o intervalo foi reduzido apenas para agilizar a gravação.)*

3. **Navegador:** Atualizar a aba **Queues** (`http://localhost:8161/admin/queues.jsp`) e apontar para `dw2.mensagens`.

**Fala sugerida:**
> "No Cenário 1, temos o modelo *Point-to-Point*. Iniciei 5 instâncias consumidoras simultâneas na fila `dw2.mensagens` com o script `run_consumers.sh`, e agora o produtor publica 5 mensagens persistentes com QoS *unsettle*.
>
> Reparem que, a cada mensagem publicada, apenas **uma** das instâncias recebe, envia o ACK e encerra — sem duplicidade. No console do ActiveMQ, confirmamos na fila `dw2.mensagens` que todas as mensagens foram enfileiradas e desenfileiradas, com **0 pendentes**."

---

## Cena 4 — Cenário 2: Difusão *Fan-out* via Tópico (~45s)

**Na tela:** Os dois terminais lado a lado.

### Comandos

1. **Terminal 1 (esquerda):** Iniciar os 5 consumidores no modo tópico:
   ```zsh
   ./run_consumers.sh fanout
   ```

2. **Terminal 2 (direita):** Publicar **1 única mensagem** no tópico:
   ```zsh
   docker compose run --rm php src/producer.php --mode=fanout --count=1 --interval=0
   ```

3. **Navegador:** Abrir a aba **Topics** (`http://localhost:8161/admin/topics.jsp`) e destacar `dw2.fanout`.

**Fala sugerida:**
> "No Cenário 2, testamos o padrão *Publish/Subscribe* com difusão *fan-out*. As 5 instâncias se inscrevem agora em `topic://dw2.fanout` e o produtor publica apenas **uma única mensagem**.
>
> Como dá para ver no terminal da esquerda, **todas as 5 instâncias** receberam cópias idênticas da mesma mensagem no mesmo instante. Na aba *Topics* do ActiveMQ, isso fica comprovado: **1 mensagem enfileirada** (`Messages Enqueued = 1`) e **5 entregues** (`Messages Dequeued = 5`)."

---

## Cena 5 — Cenário 3: Persistência (KahaDB) vs. Mensagens Voláteis (~1m)

**Na tela:** Terminal 2 + Navegador na aba **Queues**.

### Comandos

1. **Sem consumidores ativos**, publicar 5 mensagens persistentes e 5 voláteis:
   ```zsh
   docker compose run --rm php src/producer.php --dest=queue://dw2.persistente --persistent=true --count=5 --interval=0
   docker compose run --rm php src/producer.php --dest=queue://dw2.volatil --persistent=false --count=5 --interval=0
   ```
2. **Navegador:** Atualizar a aba **Queues** e mostrar `dw2.persistente` (5 pendentes) e `dw2.volatil` (5 pendentes). Destacar no terminal o menor tempo de publicação das mensagens voláteis.
3. **Terminal 2:** Reiniciar o broker:
   ```zsh
   docker compose restart activemq
   ```
4. Aguardar ~5 segundos e **atualizar a aba Queues** no navegador.

**Fala sugerida:**
> "Por fim, no Cenário 3, avaliamos a persistência do AMQP 1.0 (`Header.durable`). Sem nenhum consumidor ativo, publico 5 mensagens persistentes na fila `dw2.persistente` e 5 mensagens voláteis na fila `dw2.volatil`. Notem também no log que as mensagens voláteis são publicadas mais rápido por não exigirem escrita em disco.
>
> No console do ActiveMQ, ambas aparecem com 5 mensagens pendentes. Agora vou simular uma reinicialização do broker com `docker compose restart activemq`.
>
> Atualizando o console após o reinício: a fila `dw2.persistente` manteve intactas as **5 mensagens**, recuperadas do KahaDB no volume Docker, enquanto a fila `dw2.volatil` perdeu todas e caiu para **0**."

---

## Cena 6 — Encerramento (~15s)

**Na tela:** Console do ActiveMQ ou repositório do projeto.

**Fala sugerida:**
> "Com isso, validamos os três cenários — fila *Point-to-Point*, tópico *Fan-out* e persistência versus volatilidade — sobre Apache ActiveMQ com AMQP 1.0 em PHP containerizado. Todo o código e o relatório estão no repositório do projeto. Obrigado!"

---

## Checklist rápido de comandos (Cola)

```zsh
# Preparação
docker compose down -v && docker compose up -d activemq

# Cenário 1 (Fila Point-to-Point)
./run_consumers.sh
docker compose run --rm php src/producer.php                  # ou --interval=5

# Cenário 2 (Fan-out / Tópico)
./run_consumers.sh fanout
docker compose run --rm php src/producer.php --mode=fanout --count=1 --interval=0

# Cenário 3 (Persistente vs. Volátil)
docker compose run --rm php src/producer.php --dest=queue://dw2.persistente --persistent=true --count=5 --interval=0
docker compose run --rm php src/producer.php --dest=queue://dw2.volatil --persistent=false --count=5 --interval=0
docker compose restart activemq
```
