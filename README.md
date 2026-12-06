# Atividade 02 — Airflow Distribuído (CeleryExecutor e autoscaling de workers)

Orquestração de Workflows · Pós-graduação em IA  
Aluna: **Regiane Nogueira Lopes** · Data: 06/12/2026

---

## 1. Contexto

A Calango Investimentos é uma fintech que compra e vende créditos de pequenas bandeiras de cartão. Ela comprou
70% de um marketplace e quer que o projeto MVP consiga crescer. Na primeira Black Friday depois da compra, as
vendas foram 8 vezes maiores que o normal, entre 20h e 23h. Com 2 workers fixos, as tasks ficaram mais de 1 hora na
fila e os relatórios chegaram atrasados. Deixar 5 workers ligados o dia todo resolveria, mas eles ficariam parados
quase o tempo inteiro e isso é custo à toa. A diretoria pediu que a capacidade acompanhe a demanda.

O que eu tinha que entregar:

- um pipeline no Airflow que pega **Users, Products e Carts** da FakeStore API ao mesmo tempo e salva no banco;
- o Airflow distribuído com **CeleryExecutor**: primeiro 3 workers fixos e depois workers dinâmicos (5 e depois 2,
  sem derrubar os serviços);
- um jeito de a capacidade **subir no pico e descer depois, sozinha**, entre 1 e 5 workers, sem perder task.

## 2. Arquitetura

```
 MÁQUINA 1 (airflow-scheduler/)                        MÁQUINA 2 (airflow-workers/)
┌──────────────────────────────────────────┐          ┌──────────────────────────────┐
│ scheduler ──publica task──▶ Redis (fila) │◀──pega───│ worker-1 … worker-N (Celery) │
│ webserver · triggerer · Flower           │          │   executam as tasks          │
│ Postgres (metadados Airflow + marketplace)◀─grava───│                              │
└──────────────────────────────────────────┘          └──────────────────────────────┘
```

A Máquina 1 tem o Postgres, o Redis (a fila), o scheduler, o webserver, o triggerer, o Flower e o Redis
Commander. O scheduler só decide o que roda e coloca a task na fila `default` do Redis. Ele não executa nada. A
Máquina 2 tem os workers: eles pegam as tasks da fila, executam e gravam o resultado no Postgres. No laboratório as
duas "máquinas" são dois projetos Docker Compose no mesmo computador, na mesma rede Docker.

O scheduler e os workers só se falam pelo Redis e pelo Postgres. Por isso dá para ligar e desligar workers sem mexer
no scheduler. É isso que faz o autoscaling ser possível.

A capacidade total é **workers × concorrência**. O padrão é 16 tasks por worker, mas eu coloquei **2**
(`AIRFLOW__CELERY__WORKER_CONCURRENCY`). Com 16, três workers teriam 48 vagas e nunca ia formar fila, e eu precisava
da fila para testar. Quando tem mais task do que vaga, as que sobram esperam na fila. Então **a fila mostra que está
faltando capacidade**, e foi nisso que baseei o autoscaler.

Para acompanhar eu usei três telas: **Airflow UI** (porta 8080), **Flower** (5555, mostra workers e tasks) e **Redis
Commander** (8081, mostra a fila).

## 3. Estrutura do projeto

```
atividade-02-airflow-distribuido/
├── README.md
├── airflow-scheduler/                 # Máquina 1
│   ├── docker-compose-scheduler.yaml
│   ├── .env
│   ├── dags/atividade02_marketplace.py
│   └── plugins/                       # vazia (o compose monta a pasta)
├── airflow-workers/                   # Máquina 2
│   ├── docker-compose-workers.yaml        # 3 workers fixos
│   ├── docker-compose-workers-dynamic.yaml# workers dinâmicos (--scale)
│   └── .env
├── autoscaler/                        # autoscaler.py, disparar_pico.sh, grafico.py, log e CSV
├── sql/init_marketplace.sql           # banco de destino
└── evidencias/                        # prints e saídas de cada etapa
```

A pasta `airflow-scheduler/logs/` o próprio Airflow cria quando sobe. Ela é grande e não faz parte do trabalho,
por isso está no `.gitignore`.

## 4. Como executar

Essa foi a ordem que eu segui, a partir da raiz da atividade:

```bash
# 1) Máquina 1
cd airflow-scheduler && mkdir -p logs && chmod -R 777 logs
docker compose -f docker-compose-scheduler.yaml up -d
docker compose -f docker-compose-scheduler.yaml ps -a

# 2) Banco de destino
cd ..
docker exec -i airflow-postgres psql -U airflow -d postgres -c "CREATE DATABASE marketplace;"
docker exec -i airflow-postgres psql -U airflow -d marketplace < sql/init_marketplace.sql
docker exec -i airflow-postgres psql -U airflow -d marketplace -c "\dt bronze.*"

# 3) Máquina 2 com 3 workers fixos, pico de 6 execuções e depois destruir
cd airflow-workers
docker compose -f docker-compose-workers.yaml up -d
cd ../autoscaler && ./disparar_pico.sh 6
cd ../airflow-workers
docker compose -f docker-compose-workers.yaml stop && docker compose -f docker-compose-workers.yaml down

# 4) Workers dinâmicos: 5 e depois 2, sem derrubar os serviços
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=2

# 5) Autoscaling: com 1 worker, primeiro o cenário A (sem autoscaler) e depois o B (com autoscaler)
cd ../autoscaler
./disparar_pico.sh 6                                  # cenário A
python3 autoscaler.py 2>&1 | tee autoscaler.log       # terminal A (cenário B)
./disparar_pico.sh 6                                  # terminal B (cenário B)
```

## 5. O pipeline (DAG `atividade02_marketplace`)

| O que o enunciado pede | O que eu fiz (`airflow-scheduler/dags/atividade02_marketplace.py`) |
|---|---|
| TaskFlow API (`@dag` / `@task`) | 4 tasks com `@task` dentro de uma função com `@dag`. A dependência vem da chamada: `resumo(capturar_users(), capturar_products(), capturar_carts())` |
| Capturar Users, Products e Carts | uma task para cada, chamando `https://fakestoreapi.com/<entidade>` |
| Capturar em paralelo | as 3 não dependem uma da outra (não tem `>>` entre elas), então vão para a fila juntas |
| XCom automático com dado pequeno | cada task devolve só um dicionário curto (`entidade`, `registros`, `worker`). O JSON da API não passa pelo XCom |
| Timezone `America/Sao_Paulo` com pendulum, `start_date` e `catchup=False` | `start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")` e `catchup=False` |
| Simular processamento (~20 s) | `time.sleep(20)` em cada captura |
| Guardar em banco | banco `marketplace` (separado do banco do Airflow), tabela `bronze.api_raw` com o registro cru em JSONB |

### 5.1 O que cada parte do código faz

- **`_capturar(entidade, run_id)`**: as três tasks usam essa função. Ela pega o nome do worker (`socket.gethostname()`)
  para o log mostrar quem executou, faz o `GET` na API, espera 20 s, salva cada registro no Postgres e devolve um
  dicionário pequeno, que o Airflow guarda como XCom.
- **`UPSERT`**: `INSERT ... ON CONFLICT (entidade, id) DO UPDATE`. Se o registro já existe, só atualiza. Assim posso
  rodar a DAG várias vezes, até várias ao mesmo tempo, sem duplicar linha.
- **`PostgresHook(postgres_conn_id="marketplace_db")`**: usa a conexão que criei como variável de ambiente
  (`AIRFLOW_CONN_MARKETPLACE_DB`) no compose dos workers, porque quem executa a task é o worker.
- **`@dag(...)`**: `schedule="0 6 * * *"` (todo dia às 6h), `max_active_runs=10` (para deixar várias execuções
  juntas no pico) e `retries=2` com espera de 15 s (se um worker cair no meio, o Airflow tenta de novo).
- **`resumo`**: recebe o retorno das três capturas, imprime uma linha para cada e devolve o total. Só começa
  quando as três terminam.

### 5.2 Decisões que tomei

- **Banco separado e camada bronze em JSONB.** O enunciado pede outra estrutura de armazenamento e fala em
  esteira medalhão. Eu guardo o dado cru, do jeito que veio da API. Silver e gold dá para fazer depois, sem chamar
  a API de novo.
- **Tabela criada fora da DAG** (`sql/init_marketplace.sql`). Com várias execuções ao mesmo tempo, vários
  `CREATE TABLE` juntos poderiam dar erro. Criei uma vez só, antes.
- **Conexão por variável de ambiente nos workers.** Assim todo worker novo, inclusive os que o autoscaler cria, já
  nasce com a conexão.
- **Concorrência 2 por worker**, pelo motivo que expliquei na seção 2.

## 6. Execução das etapas

### 6.1 Máquina 1

Subi a Máquina 1 sozinha com `docker compose -f docker-compose-scheduler.yaml up -d` e conferi com `ps -a`.

![ps da Máquina 1](evidencias/01-maquina1/ps-maquina1.png)

Aparecem os 8 containers. O `airflow-dist-init` está `Exited (0)`, e isso está certo, porque ele só cria as
tabelas e o usuário da interface e termina. Os outros estão `Up (healthy)`. O triggerer só aparece `Up` porque não
tem healthcheck. Na coluna PORTS dá para ver 8080, 5555, 8081, 5432 e 6379.

![Airflow UI](evidencias/01-maquina1/airflow-login.png)

A interface do Airflow em `localhost:8080` (versão 2.10.3). A lista de DAGs está vazia porque a pasta `dags/` ainda
estava vazia. O relógio da interface mostra 21:26 e o do Windows 18:26. É só o fuso: a interface mostra UTC e eu
configurei `America/Sao_Paulo` na DAG. Quando olho horário de log, lembro que Brasília é UTC−3.

![Flower sem workers](evidencias/01-maquina1/flower-sem-workers.png)

O Flower (`localhost:5555`) sem nenhum worker. Isso mostra que, sem worker, o scheduler só agenda e põe na fila.
Nada é executado.

### 6.2 Banco de destino e DAG

Criei o banco `marketplace` no mesmo Postgres da Máquina 1, com o schema `bronze` e a tabela `api_raw`
(`sql/init_marketplace.sql`). Primeiro rodei o `CREATE DATABASE` conectado no banco `postgres`, porque não dá para
criar um banco estando conectado nele. Depois rodei o arquivo SQL e por fim o `\dt bronze.*`.

![Banco criado](evidencias/02-dag/banco-criado.png)

A saída mostra `CREATE DATABASE`, `CREATE SCHEMA`, `CREATE TABLE` e a tabela `api_raw` no schema `bronze`. Com o
`\d bronze.api_raw` conferi as colunas (`entidade`, `id`, `payload` jsonb, `dag_run_id`, `ingerido_em`) e a chave
primária `(entidade, id)`, que é o que deixa fazer o upsert.

Também editei o `docker-compose-workers.yaml` para colocar a concorrência 2 e a conexão
`AIRFLOW_CONN_MARKETPLACE_DB`, e validei com `docker compose -f docker-compose-workers.yaml config -q`. Depois de
salvar a DAG, o `airflow dags list-import-errors` respondeu `No data found` e o `airflow dags list` mostrou a
`atividade02_marketplace`, pausada. Deixei pausada de propósito: sem worker, a execução ficaria parada na fila. O
`FutureWarning` do `sql_alchemy_conn` que aparece nesses comandos é do próprio Airflow 2.10 e não atrapalha.

![Lista de DAGs](evidencias/02-dag/lista-de-dags.png)

A DAG apareceu sozinha na interface, porque o scheduler lê a pasta `dags/`. Está pausada, com as tags
`atividade02`, `bronze` e `celery` e o schedule `0 6 * * *`. O "Next Run" mostra 09:00 porque a interface está em
UTC: 09:00 UTC são 06:00 em Brasília.

![Graph da DAG](evidencias/02-dag/graph-da-dag.png)

No Graph as três capturas ficam lado a lado, sem seta entre elas, e todas ligadas ao `resumo`. Esse é o paralelismo
que o enunciado pede. Como uma não depende da outra, o scheduler manda as três para a fila juntas, e o `resumo` só
roda quando as três terminam.

![Código da DAG](evidencias/02-dag/codigo-da-dag.png)

O código da DAG no VS Code, com o `@dag(...)` marcado: `start_date` com `pendulum` e `America/Sao_Paulo`,
`schedule`, `catchup=False`, `max_active_runs=10` e `retries=2`. Mais embaixo aparecem as tasks com `@task`.

### 6.3 CeleryExecutor com 3 workers fixos

Subi a Máquina 2 separada, com 3 workers fixos (`worker-1`, `worker-2`, `worker-3`) e 2 vagas cada, 6 no total.
Com o `printenv` conferi que o worker enxerga a conexão com o banco `marketplace`.

![ps com 3 workers](evidencias/03-workers-fixos/ps-3-workers.png)

Os 3 containers de pé. Ainda aparecem como `health: starting` porque tirei o print mais ou menos 1 minuto depois do
`up`. No final do comando, o `printenv` mostra a connection string do `marketplace`.

![Flower com 3 workers](evidencias/03-workers-fixos/flower-3-workers.png)

No Flower, `celery@worker-1`, `-2` e `-3` estão **Online**. Quer dizer que eles conseguiram falar com o Redis da
Máquina 1.

Disparei a DAG pela interface (Trigger DAG). As três capturas rodaram juntas e a execução levou uns **27 s**. Se
fosse em sequência seriam uns 60 s (3 × 20 s), então o tempo mostra o paralelismo.

![Grid em paralelo](evidencias/03-workers-fixos/grid-paralelo.png)

O Grid da execução já terminada: duração `00:00:27` e as 4 tasks verdes. O print não pegou as tasks rodando, mas
o paralelismo aparece na duração e no horário de início (milissegundos de diferença entre as três).

![Graph com sucesso](evidencias/03-workers-fixos/graph-sucesso.png)

O Graph da mesma execução, com as 3 capturas em paralelo e todas com a borda verde (success).

![Log de uma task](evidencias/03-workers-fixos/log-da-task.png)

O log de uma captura. Começa com "iniciando no worker ..." e termina com "gravado no banco pelo worker ...", com o
nome de quem executou.

![Flower Tasks](evidencias/03-workers-fixos/flower-tasks.png)

A aba Tasks do Flower, na coluna Worker: cada captura foi para um worker diferente (`capturar_users` no `worker-3`,
`capturar_products` no `worker-1` e `capturar_carts` no `worker-2`). O `resumo` somou 37 registros.

![Dados no banco](evidencias/03-workers-fixos/select-no-banco.png)

O `SELECT` em `bronze.api_raw`: **carts 7**, **products 20** e **users 10**, que é o que a FakeStore API devolve.
Mesmo rodando mais de uma vez, a contagem não dobrou, por causa do upsert.

**Limite da capacidade fixa (pico de 6 execuções).** Para formar fila, disparei **6 execuções ao mesmo tempo** com
`./disparar_pico.sh 6`. São 6 × 3 = **18 tasks** para só **6 vagas**. Antes conferi que não tinha nada rodando.

![Terminal do disparo](evidencias/03-workers-fixos/pico-terminal.png)

O terminal com `disparando 6 execuções simultâneas` às 15:19:13 e `disparo concluído` às 15:19:23, sem erro (só os
`FutureWarning`).

![Fila no Redis](evidencias/03-workers-fixos/pico-redis.png)

O Redis Commander na mesma hora. A chave `default (10)` é a fila, com 10 tasks esperando, e `unacked_index (6)` são
as 6 que os workers já pegaram. As chaves `_kombu.binding.*` são só rotas do Celery, não contam como fila. No print
aparecem 16 das 18 tasks, porque as 2 últimas só foram para a fila às 15:19:44.

![Flower com 2 tasks ativas por worker](evidencias/03-workers-fixos/pico-flower.png)

O Flower às 15:20 com **Active = 2** nos 3 workers (total 6) e `Failed = 0`. Todas as vagas ocupadas.

![SQL: quando cada task entrou na fila e começou](evidencias/03-workers-fixos/pico-sql-ondas.png)

Essa consulta em `task_instance` mostra só esta rodada. As 18 tasks rodaram em **3 ondas de 6**:

| Onda | Começou | Tasks |
|---|---|---|
| 1ª | 15:19:22 – 15:19:24 | 6 |
| 2ª | 15:19:44 – 15:19:47 | 6 |
| 3ª | 15:20:03 – 15:20:07 | 6 |

Cada onda espera uns 20 s pela anterior. A primeira task começou às 15:19:22 e a última terminou às 15:20:26, ou
seja, uns **64 s** no total, e a última task ficou uns 45 s esperando na fila. Esse é o limite de ter capacidade
fixa.

### 6.4 Interromper e destruir os workers

Com a fila vazia, parei os 3 workers com `stop` e depois destruí com `down`, no mesmo terminal. Rodei um `date`
antes para registrar a hora (15:38:58).

![stop e down](evidencias/04-destruir/stop-e-down.png)

O `stop` parou os 3 containers e o `ps -a` mostrou os três em `Exited (0)`: desligados, mas ainda existindo. Depois
o `down` **removeu** (`Removed`) e o `docker ps -a --filter "name=airflow-worker"` voltou vazio. A Máquina 1
continuou `Up` e `healthy`.

![Flower offline](evidencias/04-destruir/flower-offline.png)

No Flower os três ficaram **Offline**. O Flower guarda o histórico, e dá para ver que eles processaram **100 tasks,
100 com sucesso e 0 falhas**.

### 6.5 Workers dinâmicos (`--scale`)

Antes de subir, editei o `docker-compose-workers-dynamic.yaml` para ficar igual ao dos fixos (concorrência 2 e a
conexão `AIRFLOW_CONN_MARKETPLACE_DB`). Acrescentei também `DUMB_INIT_SETSID: "0"` e `stop_grace_period: 120s`, que
uso no autoscaling. Conferi que o Compose leu o valor com `config | grep stop_grace_period` (deu `2m0s`).

Nesse arquivo tem um único serviço, `airflow-worker`, e a quantidade eu escolho na hora com `--scale`, sem editar
o YAML. Subi com 5. Os containers se chamam `airflow-workers-airflow-worker-1` até `-5` e cada worker usa o id do
container como hostname (`celery@<id>`).

![scale 5](evidencias/05-dinamico/scale-5-ps.png)

O `up -d --scale airflow-worker=5` às 15:58:07 e o `ps` com os 5 containers. Logo depois do `sleep 45` eles ainda
estavam em `health: starting`. Esperei mais um pouco e o segundo `ps` mostra os 5 `Up 2 minutes (healthy)`. O
`printenv` confirma a conexão com o `marketplace`.

![Flower com 5 workers](evidencias/05-dinamico/flower-5-workers.png)

O Flower com **5 workers Online**, com o id do container no nome, todos com `Active 0` porque ainda não tinha
disparado nada. Os 3 fixos antigos continuam na lista como Offline, é o histórico.

**Memória com 5 workers** (medi às 16:06, com eles parados, usando `docker stats --no-stream`):

| Grupo | Memória |
|---|---|
| 5 workers dinâmicos | 2.443 MiB (≈ 489 MiB cada) |
| Máquina 1 (scheduler, webserver, Flower, Redis, Postgres etc.) | 2.404 MiB |
| **Total dos containers** | **4.847 MiB ≈ 4,7 GiB** de 9,7 GiB (≈ 49%) |

Cada worker gasta uns 490 MiB parado. Por isso o limite de **5 workers** serve bem para este computador: sobra
margem, mas mais que isso já ia ficar apertado.

Com os 5 no ar e a fila vazia, disparei **3 execuções ao mesmo tempo** (`./disparar_pico.sh 3`): 9 tasks para 10
vagas, então todas começaram na hora.

![Flower: workers ativos](evidencias/05-dinamico/flower-5-ativos.png)

Os 5 workers **Online** e a coluna **Active** somando **9** (2, 2, 1, 2 e 2). São as 9 tasks rodando ao mesmo
tempo, espalhadas entre os workers, com `Failed` em 0.

![Flower: tasks distribuídas](evidencias/05-dinamico/flower-tasks-5-workers.png)

A aba Tasks com 9 tasks `STARTED` em 5 workers diferentes. Todas começaram com menos de 0,4 s de diferença, ou
seja, a carga se espalhou na hora, sem fila.

**Reduzir de 5 para 2 sem derrubar os serviços.** Esperei as 3 execuções terminarem (Flower com `Active 0`) e rodei
`up -d --scale airflow-worker=2`, sem `down`. O Compose mantém o que já existe e remove só o que passou do número.

![scale 2](evidencias/05-dinamico/scale-2-ps.png)

Às 16:18:50, `worker-1` e `worker-2` continuam `Running` e os workers 3, 4 e 5 aparecem `Removed` (uns 12 s cada,
que é o tempo de o Celery desligar com calma). No `ps` ficaram só os 2 primeiros, `Up 20 minutes (healthy)`. É o
mesmo tempo de antes, então **não reiniciaram**. A Máquina 1 inteira continuou de pé. Nessa hora os workers estavam
parados, então esse passo não testa remover worker com task rodando. Isso ficou para o autoscaler.

![Flower depois de reduzir](evidencias/05-dinamico/flower-2-workers.png)

O Flower com **2 workers Online** e os outros Offline (os 3 removidos e os 3 fixos antigos). O total é **112 tasks
processadas, 112 com sucesso, 0 falhas e 0 retentativas** (12 desta rodada mais as 100 dos workers fixos).

O `--scale` é **manual**: eu é que escolho quantos workers. Isso leva ao desafio da próxima seção.

## 7. Desafio: capacidade acompanhando a demanda

### 7.1 Pesquisa e alternativas

| Alternativa | Como funciona | O que achei |
|---|---|---|
| Autoscaler próprio pela fila (**a que escolhi**) | um script olha o tamanho da fila no Redis e chama `docker compose --scale` | funciona no Docker Compose do laboratório, é fácil de entender e a regra fica clara |
| Celery `--autoscale=max,min` | um único worker aumenta ou diminui seus **processos** (CELERY PROJECT, [s. d.]) | escala dentro de 1 container, só no mesmo computador, não cria workers que aparecem no Flower e não cumpre "mín. 1 e máx. 5 workers" |
| KEDA + Kubernetes | escala pods pelo tamanho de uma lista no Redis (KEDA, [s. d.]) | é o que se usa em produção, mas precisa de um cluster Kubernetes, que a atividade não tem |
| Autoscaling de nuvem (ECS, ASG etc.) | uma métrica de fila dispara a escala (AMAZON WEB SERVICES, [s. d.]) | é o mesmo princípio, mas depende de conta e infraestrutura de nuvem |
| Escala agendada (cron) | 5 workers só das 20h às 23h | não reage à demanda de verdade, e a Black Friday foi um pico que ninguém previu |
| 5 workers fixos | capacidade máxima sempre ligada | resolve o pico, mas paga a ociosidade, que a diretoria quer evitar |
| KubernetesExecutor | um pod por task | escala bem, mas troca o executor, e o enunciado pede CeleryExecutor |

As fontes estão na seção 9.

### 7.2 Abordagem escolhida

Escolhi decidir pelo tamanho da **fila do Redis** (tasks esperando + tasks rodando), que é a mesma ideia do KEDA e
da AWS (KEDA, [s. d.]; AMAZON WEB SERVICES, [s. d.]). O `--autoscale` do Celery só aumenta processos dentro de um
worker, por isso usei o `docker compose --scale` (CELERY PROJECT, [s. d.]). Para não perder task, desligo o worker
com calma e uso o `stop_grace_period`, porque senão o Docker mata o container depois de 10 s (DOCKER INC., [s. d.]).

**Em que informação ele se baseia.** Na fila do Redis:

```
demanda  = tasks esperando (LLEN default) + tasks rodando (ZCARD unacked_index)
desejado = demanda / 2, arredondado para cima, entre 1 e 5   (2 = vagas por worker)
```

Task esperando na fila significa que falta capacidade. Não usei CPU nem memória porque uma task que está só
esperando (como o meu `sleep`) ocupa a vaga e atrasa as outras sem gastar CPU. A fila mostra o atraso direto.

**Quando aumenta.** A cada 10 s o autoscaler confere a demanda. Se o `desejado` for maior que o número de workers,
ele sobe na hora, até 5, com `up -d --no-recreate --scale airflow-worker=N`. O `--no-recreate` serve para não
reiniciar os workers que já estão trabalhando.

**Quando diminui.** Só depois de 60 s seguidos com o `desejado` menor que o atual. Ele tira um worker por vez e
nunca passa de 1. Fiz assim de propósito: subir é urgente, descer não. Se descesse logo, ele ficava subindo e
descendo a cada variação pequena.

**Como evita perder trabalho.**

1. Escolhe para remover o worker com **menos tasks rodando**, consultando a tabela `task_instance` no Postgres.
2. Remove com `docker stop`, e o worker desliga com calma: `DUMB_INIT_SETSID=0` e `stop_grace_period: 120s` no
   compose dinâmico. Ele para de pegar task nova e termina as que já estão rodando. No laboratório da aula, sem
   isso, as tasks em andamento falhavam.
3. A DAG tem `retries=2`, como segurança.

O código está em `autoscaler/autoscaler.py`.

### 7.3 Simulação do pico

Disparei **6 execuções ao mesmo tempo** (`./disparar_pico.sh 6`). Cada uma tem 3 capturas de 20 s, então são 18
tasks de captura, e comecei com 1 worker (2 vagas). Fiz dois cenários com a mesma carga:

| Cenário | Workers | Tempo até a última execução terminar | Custo (worker·minuto) |
|---|---|---|---|
| A. 1 worker fixo, sem autoscaler | 1 | **3 min 09 s** | ≈ **3,2** (1 × 3,16 min) |
| B. Com autoscaler (1 a 5) | 1 → **5** → 1 | **2 min 29 s** | ≈ **17,8** (do pico até voltar a 1 worker) |

As evidências estão em `evidencias/06-autoscaling/`: `premissas/` (testes antes do autoscaler), `cenario-A/` e
`cenario-B/`. O log e o CSV do autoscaler ficam em `autoscaler/`.

#### Antes do autoscaler: duas coisas que precisei conferir

O autoscaler parte de duas suposições, então testei as duas antes de confiar nele. Deixei 2 workers no ar,
disparei 2 execuções (6 tasks para 4 vagas) e olhei o Redis e o banco enquanto rodavam.

![Fila e execução no Redis](evidencias/06-autoscaling/premissas/redis-fila-2-workers.png)

**Suposição 1: a demanda é `LLEN default` + `ZCARD unacked_index`.** O print mostra 2 workers `Up`,
`fila (esperando) = 2` e `em execução = 4`, que é o esperado (6 tasks, 4 vagas). A consulta de hostnames que aparece
no mesmo print deu `(0 rows)`, porque rodei logo depois do disparo, antes de as tasks aparecerem como `running` no
banco. Refiz pelo histórico (abaixo).

![Flower com 2 workers ativos](evidencias/06-autoscaling/premissas/flower-2-workers-ativos.png)

O Flower na mesma hora: 2 workers **Online** com **Active = 2** cada (total 4), chamados `celery@34f4751e47bf` e
`celery@455202c4e81c`, os mesmos ids do `docker ps`.

**Suposição 2: o hostname da task é o id do container.** Consultei a `task_instance` do período do teste. Os dois
hostnames foram `34f4751e47bf` e `455202c4e81c`, **iguais aos ids do `docker ps`**, com 4 tasks cada. Com isso o
autoscaler sabe quantas tasks cada worker está rodando e escolhe o mais parado para remover. Repeti a consulta
no fim e salvei a saída em `evidencias/06-autoscaling/premissas/hostname-igual-id.txt`: o worker que estava no ar
(`468c32a36080`) aparece com o mesmo id nas duas listas.

#### Cenário A: 1 worker fixo, sem autoscaler

Voltei para 1 worker (`up -d --scale airflow-worker=1`), conferi que a fila estava vazia e disparei as 6
execuções. O início foi `INICIO_A = 2026-12-06 20:32:22+00` (17:32 em São Paulo).

![Disparo do cenário A](evidencias/06-autoscaling/cenario-A/disparo-cenario-A.png)

Aparece o `INICIO_A`, o `disparando 6 execuções simultâneas` (17:32:26) e o `disparo concluído` (17:32:45), sem
erro. A linha `cd: no such file or directory: /autoscaler` é só porque a variável `$R` estava vazia nesse
terminal. Eu já estava dentro da pasta `autoscaler`, então o script rodou normal.

![Fila no Redis, cenário A](evidencias/06-autoscaling/cenario-A/redis-fila.png)

O Redis às 17:33: `default (14)` tasks esperando e `unacked_index (2)` rodando. É a fila que se forma quando 1
worker (2 vagas) recebe 18 tasks.

![Flower com 1 worker](evidencias/06-autoscaling/cenario-A/flower-1-worker.png)

O Flower com um único worker **Online** (`celery@34f4751e47bf`) e **Active = 2**.

![Grid com execuções em andamento](evidencias/06-autoscaling/cenario-A/grid-running-queued.png)

O Grid às 17:34, com 6 execuções em `running` (verde-claro) e tasks `queued` (cinza). No gráfico de duração, as 6
barras **altas** (uns 3 min) são da rodada anterior do mesmo cenário, que já tinha terminado. As barras **curtas**
da direita são as 6 execuções desta rodada, ainda em andamento.

**Resultado do cenário A.** As 6 execuções terminaram em `success`. O tempo total foi de **3 min 09 s**
(20:32:41 → 20:35:50 UTC), medido na tabela `dag_run` (resultado em `evidencias/06-autoscaling/cenario-A/tempo-cenario-A.txt`):

```
 execucoes |            inicio             |              fim              |  duracao_total
-----------+-------------------------------+-------------------------------+-----------------
         6 | 2026-12-06 20:32:41.505189+00 | 2026-12-06 20:35:50.981777+00 | 00:03:09.476588
```

A conta bate: 18 tasks de 20 s em 2 vagas são 9 rodadas × 20 s, uns 3 min. Numa rodada anterior igual deu 3 min
10 s, então o valor é estável. O custo é 1 worker × 3,16 min ≈ **3,2 worker·min**.

Também consultei a `task_instance` para ver quando cada captura começou e em qual worker
(`evidencias/06-autoscaling/cenario-A/sql-rodadas.txt`). As 18 tasks rodaram no **mesmo worker** (`34f4751e47bf`), de
2 em 2, com uns 20 s entre as rodadas, de 17:32:44 até 17:35:27 (9 rodadas). Isso mostra o gargalo: com 1 worker o
trabalho só anda 2 tasks por vez.

#### Cenário B: com o autoscaler

Deixei 1 worker, conferi que a fila estava vazia, iniciei o `autoscaler.py` num terminal e, em outro, disparei as 6
execuções.

![Antes do pico](evidencias/06-autoscaling/cenario-B/antes-1-worker.png)

Antes do pico: 1 worker ativo e o autoscaler parado esperando (`fila=0`, `workers=1`).

![Disparo do pico](evidencias/06-autoscaling/cenario-B/disparo-6-execucoes.png)

O `./disparar_pico.sh 6` criou as 6 execuções ao mesmo tempo às 18:47:22 (21:47 UTC, o `INICIO_B` que usei nas
consultas SQL).

![Fila no Redis durante o pico](evidencias/06-autoscaling/cenario-B/pico-redis.png)
![Log do autoscaler subindo](evidencias/06-autoscaling/cenario-B/scale-up-log.png)

Logo depois do disparo a fila `default` tinha 12 tasks esperando. O autoscaler mediu
`fila=14 executando=2 demanda=16`, calculou `desejado=5` e subiu (`SCALE UP -> 5 workers`, 18:47:50).

![Flower logo depois de subir](evidencias/06-autoscaling/cenario-B/flower-logo-apos-subir.png)
![Flower com 5 workers](evidencias/06-autoscaling/cenario-B/flower-5-workers.png)
![Flower no fim do trabalho](evidencias/06-autoscaling/cenario-B/flower-5-workers-fim.png)

Logo depois da decisão (18:47:59), o Flower ainda mostrava só o worker original, porque os containers novos demoram
para aparecer. Às 18:50 os 5 estavam `Online`, com 2 tasks ativas cada. No fim todos ficaram com `Active = 0` e
`Failed = 0`.

![Log do autoscaler descendo](evidencias/06-autoscaling/cenario-B/scale-down-log.png)
![Depois do pico, 1 worker](evidencias/06-autoscaling/cenario-B/depois-1-worker.png)

A demanda zerou às 18:50:11 e, depois dos 60 s de espera, o autoscaler tirou um worker de cada vez (todos com 0
tasks rodando) até sobrar 1. O Flower final mostra só 1 worker `Online`.

![Gráfico do autoscaling](evidencias/06-autoscaling/cenario-B/grafico-autoscaling.png)

O gráfico eu fiz com o `autoscaler/grafico.py`, a partir do `autoscaler_metrics.csv`. A área roxa é a demanda
(tasks esperando + rodando): começa em 16 e zera perto de 18:50. A linha laranja é o número de workers que o
autoscaler queria e a azul é o que existia de verdade. A linha verde marca o `SCALE UP` (1 → 5) e as quatro vermelhas
os `SCALE DOWN` (5 → 1). A demanda zerou às 18:50 e os workers só começaram a descer às 18:51, por causa da espera
de 60 s.

![Grid sem falhas](evidencias/06-autoscaling/cenario-B/grid-sem-falhas.png)

O Grid com todas as execuções e as 4 tasks em verde, sem nenhuma `failed`. O gráfico *Task Instance Duration* ao
lado mostra em cinza o tempo que cada task ficou na fila: nas execuções do pico passa de 140 s. Ele também inclui
as execuções de outros testes do dia.

![SQL de estados](evidencias/06-autoscaling/cenario-B/sql-estados.png)

A consulta na `task_instance` desde o início do teste: **24 tasks, todas `success`, `max_tentativas = 1`**.
Nenhuma falhou nem precisou ser refeita. A duração total veio da `dag_run`: 6 execuções, de 21:47:40 até 21:50:10
UTC, **2 min 29 s** (`evidencias/06-autoscaling/cenario-B/tempo-cenario-B.txt`).

Um pedaço do `autoscaler/autoscaler.log` (subida e descida):

```text
18:47:40 | fila=0 executando=0 demanda=0 | workers=1 desejado=1
18:47:50 | fila=14 executando=2 demanda=16 | workers=1 desejado=5
18:47:50 | SCALE UP -> 5 workers
18:47:53 | workers no ar: 34f4751e47bf(1), 2c4a001519f7(2), 3f4226e3258e(3), 514566eb6a87(4), 468c32a36080(5)
18:48:04 | fila=14 executando=2 demanda=16 | workers=5 desejado=5
18:50:51 | fila=0 executando=0 demanda=0 | workers=5 desejado=1
18:51:20 | fila=0 executando=0 demanda=0 | workers=5 desejado=1
18:51:21 | SCALE DOWN: removendo airflow-workers-airflow-worker-1 id=34f4751e47bf (tasks rodando nele: 0)
18:51:41 | SCALE DOWN: removendo airflow-workers-airflow-worker-2 id=2c4a001519f7 (tasks rodando nele: 0)
18:51:56 | SCALE DOWN: removendo airflow-workers-airflow-worker-3 id=3f4226e3258e (tasks rodando nele: 0)
18:52:09 | SCALE DOWN: removendo airflow-workers-airflow-worker-4 id=514566eb6a87 (tasks rodando nele: 0)
18:52:24 | fila=0 executando=0 demanda=0 | workers=1 desejado=1
```

A demanda de 16 daria 8 workers (16 ÷ 2), mas o limite é 5, por isso `desejado=5`.

#### Comparando A e B

Com a mesma carga, o autoscaler terminou em **2 min 29 s** e o worker fixo em **3 min 09 s**. Foi uns **20% mais
rápido**. Esperava mais: com 5 workers (10 vagas) as 18 tasks acabariam em uns 40 s. O que atrapalhou foi o **tempo
dos containers para subir**. O autoscaler decidiu subir às 18:47:50, mas os 4 workers novos só começaram a
processar às 18:49:35, **1 min 45 s depois**. Nessa hora o worker original já tinha feito boa parte do trabalho.
Para um pico curto isso pesa. Para um pico longo, como o da Black Friday (3 horas), esses 2 min quase não contam.

Nenhuma task se perdeu: as 24 terminaram em `success`, sem nova tentativa.

O **custo** foi maior no B: ≈ 17,8 contra ≈ 3,2 worker·min. Calculei com o `autoscaler_metrics.csv`, somando
`workers × 10 s` de 18:47:40 (começo do pico) até 18:52:30 (de volta a 1 worker). Só durante o trabalho (até 18:50:20)
são 10,3, e o arquivo inteiro dá 49,8 porque inclui os minutos parados antes e depois. Ou seja, o autoscaler
gastou mais capacidade para ganhar velocidade, e uma parte ficou parada nos 60 s de espera e na descida. Deixei a
descida devagar de propósito, para não tirar worker que ainda pudesse receber trabalho.

### 7.4 Limitações

- **Demora para reagir.** O autoscaler confere a cada 10 s e os workers novos levaram uns 1 min 45 s para começar
  a consumir (pedi às 18:47:50 e as primeiras tasks nos novos foram às 18:49:35). Por isso o ganho foi só de 20%.
  Em pico curto esse é o maior problema. Uma melhoria seria deixar workers já ligados ou usar uma imagem mais leve.
- **Custo maior** que o do worker fixo neste pico curto (≈ 17,8 contra ≈ 3,2 worker·min).
- **Não testei remover um worker ocupado.** Em todos os `SCALE DOWN` o worker removido estava com 0 tasks. O
  desligamento com calma (`stop_grace_period: 120s`) foi configurado, mas não vi funcionando com task rodando.
- O autoscaler é um script só: se ele cair, ninguém escala. Também só escala neste computador, e a memória limita.
- Entre ver que o worker está parado e desligá-lo, ele ainda pode pegar uma task. É por isso que existem o
  desligamento com calma e os retries.
- Em produção eu trocaria o script por KEDA/HPA (Kubernetes) ou pelo autoscaling de uma nuvem, mantendo a mesma
  regra (tamanho da fila).

## 8. Dificuldades e aprendizados

**Disparar várias execuções juntas falhava em parte.** Meu primeiro `disparar_pico.sh` chamava
`airflow dags trigger` várias vezes ao mesmo tempo. Pedi 5 execuções e só 3 foram criadas. O erro estava escondido
porque eu mandava a saída para `/dev/null`. Quando tirei, apareceu `DagRunAlreadyExists` /
`UniqueViolation (dag_run_dag_id_execution_date_key)`. O Airflow monta o `run_id` e a data lógica com precisão de
**1 segundo**, então disparos no mesmo segundo batem um no outro. Passei um `--run-id` único, mas ainda falhou,
porque o Airflow **ignora os microssegundos** da data lógica. Só funcionou quando cada disparo recebeu uma
**data lógica diferente** (agora menos `i` minutos), que para esta DAG não muda o resultado. Aprendi a não esconder
a saída de erro e a conferir se o número de execuções criadas é o que eu pedi.

**O autoscaler ganhou menos do que eu esperava.** Pelas minhas contas, 5 workers fariam as 18 tasks em menos de
1 min, mas deu 2 min 29 s contra 3 min 09 s. Só entendi olhando o banco: os workers novos levaram uns 1 min 45 s
para começar. Aprendi que o tempo para subir entra na conta e que o ganho depende de quanto dura o pico. Se eu
fosse melhorar, deixaria 2 workers como mínimo nos horários de pico conhecidos ou usaria uma imagem mais leve.

**Variáveis de shell vazias.** Várias vezes o `$R` e o `$INICIO_B` estavam vazios em outro terminal. Isso deu
erros como `tee: /evidencias/...` e `invalid input syntax for type timestamp`, e um `tee` com erro chegou a zerar
um arquivo de evidência. Passei a gravar o `R` no `~/.zshrc` e a conferir o valor antes de rodar.

**Sobrescrevi o log do autoscaler sem querer.** Depois do teste reiniciei o `autoscaler.py` com
`tee autoscaler.log`, e o `tee` sem `-a` **apagou** o log do pico. O CSV não foi afetado, porque o script abre ele
para acrescentar no fim. Reconstruí o `autoscaler.log` a partir do CSV, que tem todas as medições, e das linhas de
`SCALE UP` e `SCALE DOWN` que eu tinha nos prints. Conferi que todas as linhas que eu já tinha visto estão lá. Os
prints `scale-up-log.png` e `scale-down-log.png` são o registro original. Aprendi a usar `tee -a` e a guardar uma
cópia da evidência antes de reiniciar qualquer processo.

## 9. Referências

Em ordem alfabética (ABNT NBR 6023). Data de acesso: 6 dez. 2026.

AMAZON WEB SERVICES. **Scaling policy based on Amazon SQS**. Amazon EC2 Auto Scaling User Guide. [S. l.], [s. d.]. Disponível em: <https://docs.aws.amazon.com/autoscaling/ec2/userguide/as-using-sqs-queue.html>. Acesso em: 6 dez. 2026.

APACHE SOFTWARE FOUNDATION. **Celery Executor**. Apache Airflow Providers: Celery. [S. l.], [s. d.]. Disponível em: <https://airflow.apache.org/docs/apache-airflow-providers-celery/stable/celery_executor.html>. Acesso em: 6 dez. 2026.

CELERY PROJECT. **Using Redis**. Celery Documentation. [S. l.], [s. d.]. Disponível em: <https://docs.celeryq.dev/en/main/getting-started/backends-and-brokers/redis.html>. Acesso em: 6 dez. 2026.

CELERY PROJECT. **Workers Guide**. Celery Documentation. [S. l.], [s. d.]. Disponível em: <https://docs.celeryq.dev/en/stable/userguide/workers.html>. Acesso em: 6 dez. 2026.

DOCKER INC. **docker compose up**. Docker Docs. [S. l.], [s. d.]. Disponível em: <https://docs.docker.com/compose/reference/scale/>. Acesso em: 6 dez. 2026.

DOCKER INC. **docker container stop**. Docker Docs. [S. l.], [s. d.]. Disponível em: <https://docs.docker.com/reference/cli/docker/container/stop/>. Acesso em: 6 dez. 2026.

FAKE STORE API. **Documentação (Swagger)**. [S. l.], [s. d.]. Disponível em: <https://fakestoreapi.com/docs>. Acesso em: 6 dez. 2026.

KEDA. **Redis Lists**. KEDA Documentation. [S. l.], [s. d.]. Disponível em: <https://keda.sh/docs/2.21/scalers/redis-lists/>. Acesso em: 6 dez. 2026.

- Material da aula: Laboratório Encontro 04 — Airflow Distribuído
- Enunciado: Atividade 02 — Airflow Distribuído
