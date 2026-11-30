# Atividade 02 - Airflow Distribuído

**Disciplina:** Orquestração de Workflows  
**Aluno:** Igor Yuri Joseph da Silva  

Este repositório contém a implementação da **Atividade 02 - Airflow Distribuído**, utilizando **Apache Airflow 2.10.3**, **CeleryExecutor**, **Redis**, **PostgreSQL**, **Flower**, **Docker Compose** e um mecanismo próprio de **autoscaling entre 1 e 5 Celery Workers**.

---

# 1. Objetivo

O objetivo da atividade é construir uma arquitetura distribuída do Apache Airflow capaz de:

- utilizar `CeleryExecutor`;
- capturar dados de **Users**, **Products** e **Carts** da FakeStore API;
- executar as três capturas em paralelo;
- persistir os dados capturados no PostgreSQL;
- utilizar TaskFlow API com `@dag` e `@task`;
- iniciar com **3 workers fixos**;
- remover os workers fixos;
- criar workers replicáveis por `docker compose --scale`;
- subir **5 workers**;
- reduzir de **5 para 2 workers** sem derrubar os serviços centrais;
- implementar autoscaling automático entre **1 e 5 workers**;
- simular um pico com múltiplas DAG Runs;
- reduzir capacidade sem interromper tasks em execução.

---

# 2. Arquitetura

A solução utiliza os seguintes componentes:

| Componente | Função |
|---|---|
| Airflow Scheduler | Identifica tasks prontas para execução |
| CeleryExecutor | Distribui as tasks para workers Celery |
| Redis | Broker utilizado como fila de mensagens |
| Celery Workers | Executam efetivamente as tasks |
| PostgreSQL | Banco de metadados do Airflow e armazenamento dos dados capturados |
| Flower | Monitoramento dos workers Celery |
| Redis Commander | Visualização do Redis |
| Docker Compose | Criação e escalabilidade dos containers |
| PowerShell Autoscaler | Ajuste automático da quantidade de workers |

Fluxo simplificado:

```text
                     +------------------+
                     | Airflow Scheduler|
                     +--------+---------+
                              |
                              v
                         +---------+
                         |  Redis  |
                         +----+----+
                              |
                 +------------+------------+
                 |            |            |
                 v            v            v
              Worker       Worker       Worker
                 |            |            |
                 +------------+------------+
                              |
                              v
                       +-------------+
                       | PostgreSQL  |
                       +-------------+
```

O **Scheduler não executa as tasks**. Com o `CeleryExecutor`, o trabalho é encaminhado para os workers através do Redis.

---

# 3. Estrutura do projeto

```text
.
├── airflow-scheduler/
│   ├── .env.example
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── docker-compose-scheduler.yaml
│   └── dags/
│       └── fakestore_pipeline.py
│
├── airflow-workers/
│   ├── .env.example
│   ├── docker-compose-workers.yaml
│   └── docker-compose-workers-dynamic.yaml
│
├── autoscaler/
│   └── autoscaler.ps1
│
├── Evidências/
│   ├── EVIDENCIA_01_AMBIENTE_LIMPO.png
│   ├── ...
│   └── EVIDENCIA_19_AIRFLOW_GRAPH_PICO_SUCCESS.png
│
├── .gitignore
└── README.md
```

> Os arquivos `.env` reais não são versionados. O repositório contém apenas `.env.example`.

---

# 4. Pré-requisitos

Ambiente utilizado durante os testes:

- Docker Desktop;
- Docker Engine 29.9.2;
- Docker Compose v5.6.1;
- containers Linux através de WSL2;
- PowerShell 5.1;
- arquitetura x86_64;
- 16 CPUs disponíveis;
- aproximadamente 62 GiB de memória disponíveis ao Docker.

Portas utilizadas:

| Porta | Serviço |
|---:|---|
| 8080 | Airflow Web UI |
| 5555 | Flower |
| 8081 | Redis Commander |
| 5432 | PostgreSQL |
| 6379 | Redis |

## Evidência 01 - Ambiente inicial

Antes da implantação foi confirmado que não havia containers ativos ou conflitos nas portas utilizadas.

![Evidência 01 - Ambiente limpo](./Evidências/EVIDENCIA_01_AMBIENTE_LIMPO.png)

---

# 5. Imagem customizada do Airflow

Foi utilizada como base:

```dockerfile
apache/airflow:2.10.3
```

Dependências adicionais:

```text
requests==2.32.3
psycopg2-binary==2.9.10
```

Build:

```powershell
cd airflow-scheduler

docker build -t atividade02-airflow:2.10.3 .
```

Validação:

```powershell
docker run --rm atividade02-airflow:2.10.3 `
python -c "import requests; import psycopg2; print('requests:', requests.__version__); print('psycopg2:', psycopg2.__version__)"
```

## Evidência 02 - Imagem e dependências

![Evidência 02 - Imagem Airflow](./Evidências/EVIDENCIA_02_IMAGEM_AIRFLOW_DEPENDENCIAS.png)

---

# 6. Serviços centrais

Os serviços centrais são iniciados separadamente dos workers:

```powershell
cd airflow-scheduler

docker compose -f docker-compose-scheduler.yaml up -d
```

Validação:

```powershell
docker compose -f docker-compose-scheduler.yaml ps -a
```

Serviços:

- PostgreSQL;
- Redis;
- Redis Commander;
- Airflow Webserver;
- Airflow Scheduler;
- Airflow Triggerer;
- Flower;
- Airflow Init.

O `airflow-init` executar e terminar como `Exited (0)` é comportamento esperado.

## Evidência 03 - Serviços centrais

![Evidência 03 - Serviços centrais](./Evidências/EVIDENCIA_03_SERVICOS_CENTRAIS.png)

---

# 7. Validação do CeleryExecutor

O executor pode ser confirmado através do próprio Airflow:

```powershell
docker exec airflow-scheduler airflow config get-value core executor
```

Resultado esperado:

```text
CeleryExecutor
```

Também pode ser validada a DAG:

```powershell
docker exec airflow-scheduler airflow dags list
```

e possíveis erros:

```powershell
docker exec airflow-scheduler airflow dags list-import-errors
```

Resultado esperado:

```text
No data found
```

---

# 8. DAG FakeStore

A DAG implementada é:

```text
atividade02_fakestore_distributed
```

Ela utiliza **TaskFlow API** com:

```python
@dag
@task
```

As três capturas são independentes:

```text
                 capture_users
                       \
                        \
                 capture_products ----> consolidate_results
                        /
                       /
                 capture_carts
```

No código:

```python
users_result = capture_users()
products_result = capture_products()
carts_result = capture_carts()

consolidate_results(
    users=users_result,
    products=products_result,
    carts=carts_result,
)
```

Como as três funções de captura não dependem umas das outras, o Airflow pode executá-las em paralelo.

Também foi utilizado:

```python
pendulum.timezone("America/Sao_Paulo")
```

com:

```python
catchup=False
```

---

# 9. Uso do XCom

Os datasets completos **não são trafegados através do XCom**.

Os registros completos são gravados diretamente no PostgreSQL.

As tasks retornam somente pequenos metadados:

```python
{
    "endpoint": endpoint,
    "table": table_name,
    "records": persisted,
    "worker": hostname,
    "started_at": started_at,
    "finished_at": finished_at,
}
```

Isso permite utilizar o XCom automático da TaskFlow API sem armazenar grandes volumes de dados no banco de metadados.

---

# 10. Três Workers fixos

A primeira arquitetura utiliza três workers definidos explicitamente:

```text
worker-1
worker-2
worker-3
```

Inicialização:

```powershell
cd airflow-workers

docker compose -f docker-compose-workers.yaml up -d
```

Validação:

```powershell
docker compose -f docker-compose-workers.yaml ps
```

Também foi utilizado:

```powershell
docker exec airflow-worker-1 celery `
--app airflow.providers.celery.executors.celery_executor.app `
inspect ping
```

Resultado observado:

```text
celery@worker-1: OK
celery@worker-2: OK
celery@worker-3: OK

3 nodes online.
```

## Evidência 04 - Flower com 3 workers

![Evidência 04 - Flower 3 Workers](./Evidências/EVIDENCIA_04_FLOWER_3_WORKERS_FIXOS.png)

## Evidência 05 - 3 workers no terminal

![Evidência 05 - Terminal 3 Workers](./Evidências/EVIDENCIA_05_TERMINAL_3_WORKERS_FIXOS.png)

---

# 11. Capturas paralelas

A DAG foi disparada com:

```powershell
docker exec airflow-scheduler airflow dags unpause atividade02_fakestore_distributed

docker exec airflow-scheduler airflow dags trigger atividade02_fakestore_distributed
```

As tasks:

```text
capture_users
capture_products
capture_carts
```

entraram em execução paralela.

## Evidência 06 - Paralelismo

![Evidência 06 - Capturas paralelas](./Evidências/EVIDENCIA_06_GRAPH_CAPTURAS_PARALELAS.png)

Após a conclusão, as três capturas convergem para:

```text
consolidate_results
```

## Evidência 07 - Execução concluída

![Evidência 07 - Execução sucesso](./Evidências/EVIDENCIA_07_GRAPH_EXECUCAO_SUCESSO.png)

---

# 12. Persistência no PostgreSQL

Foi criado o schema:

```text
marketplace
```

com as tabelas:

```text
marketplace.users
marketplace.products
marketplace.carts
```

Validação:

```powershell
docker exec airflow-postgres psql -U airflow -d airflow -c "\dt marketplace.*"
```

Contagem:

```powershell
docker exec airflow-postgres psql -U airflow -d airflow -c "SELECT 'users' AS tabela, COUNT(*) AS registros FROM marketplace.users UNION ALL SELECT 'products', COUNT(*) FROM marketplace.products UNION ALL SELECT 'carts', COUNT(*) FROM marketplace.carts;"
```

## Evidência 08 - Dados armazenados

![Evidência 08 - PostgreSQL](./Evidências/EVIDENCIA_08_POSTGRES_DADOS_FAKESTORE.png)

> Os totais de 20 users, 40 products e 14 carts apresentados nessa evidência correspondem a **duas DAG Runs realizadas durante a etapa de validação**.

A execução individual observada retornou:

- 10 users;
- 20 products;
- 7 carts.

---

# 13. Distribuição entre Workers

O worker responsável pela captura também foi armazenado.

Em uma das execuções foi observada a seguinte distribuição:

```text
carts     -> worker-1
products  -> worker-2
users     -> worker-3
```

Em outra execução:

```text
carts     -> worker-1
products  -> worker-3
users     -> worker-2
```

Isso demonstra que a DAG não determina qual worker executará cada task.

Essa decisão é feita dinamicamente pelo **CeleryExecutor**.

---

# 14. Remoção dos Workers fixos

Antes da remoção foi confirmado que não existiam tasks aguardando ou executando:

```sql
state IN ('running', 'queued')
```

Resultado:

```text
0 rows
```

Depois:

```powershell
docker compose -f docker-compose-workers.yaml down
```

Os três workers foram removidos enquanto os serviços centrais permaneceram ativos.

## Evidência 09 - Destruição dos Workers fixos

![Evidência 09 - Destruição Workers](./Evidências/EVIDENCIA_09_DESTRUICAO_WORKERS_FIXOS.png)

---

# 15. Workers dinâmicos

A segunda arquitetura utiliza somente um serviço:

```yaml
airflow-worker:
```

A quantidade de containers é determinada pelo `--scale`.

---

# 16. Escala para 5 Workers

Comando:

```powershell
docker compose `
-f docker-compose-workers-dynamic.yaml `
up -d `
--scale airflow-worker=5
```

## Evidência 10 - Flower com 5 workers

![Evidência 10 - Flower 5 Workers](./Evidências/EVIDENCIA_10_FLOWER_5_WORKERS_DINAMICOS.png)

## Evidência 11 - Terminal com 5 workers

![Evidência 11 - Terminal 5 Workers](./Evidências/EVIDENCIA_11_TERMINAL_5_WORKERS_DINAMICOS.png)

O Celery também confirmou:

```text
5 nodes online.
```

---

# 17. Scale-down de 5 para 2

Sem executar `docker compose down`, a capacidade foi reduzida diretamente:

```powershell
docker compose `
-f docker-compose-workers-dynamic.yaml `
up -d `
--scale airflow-worker=2
```

Durante essa operação:

- três workers foram removidos;
- dois permaneceram em execução;
- os serviços centrais não foram reiniciados.

O Celery confirmou:

```text
2 nodes online.
```

## Evidência 12 - Flower após Scale-down

![Evidência 12 - Flower 2 Workers](./Evidências/EVIDENCIA_12_FLOWER_SCALE_DOWN_5_PARA_2.png)

## Evidência 13 - Terminal com 2 Workers

![Evidência 13 - Terminal 2 Workers](./Evidências/EVIDENCIA_13_TERMINAL_2_WORKERS_DINAMICOS.png)

---

# 18. Autoscaling

Foi desenvolvido:

```text
autoscaler/autoscaler.ps1
```

Limites:

```text
Mínimo: 1 worker
Máximo: 5 workers
```

Cada worker foi configurado com:

```text
AIRFLOW_CELERY_WORKER_CONCURRENCY = 2
```

Consequentemente, a capacidade desejada é calculada aproximadamente como:

```text
ceil(tasks_ativas / 2)
```

limitada entre `1` e `5`.

Tabela:

| Tasks ativas | Workers desejados |
|---:|---:|
| 0 - 2 | 1 |
| 3 - 4 | 2 |
| 5 - 6 | 3 |
| 7 - 8 | 4 |
| 9 ou mais | 5 |

---

# 19. Métrica utilizada pelo Autoscaler

Inicialmente foi avaliado:

```powershell
redis-cli LLEN default
```

Durante os testes foi observado que o Redis podia informar:

```text
LLEN default = 0
```

ao mesmo tempo em que o Airflow mostrava várias TaskInstances ativas.

Isso ocorre porque mensagens já podem ter sido consumidas ou reservadas pelo Celery.

Por esse motivo, a implementação final utiliza:

```text
queued + running
```

consultados diretamente na tabela `task_instance` do banco de metadados do Airflow.

A leitura da fila Redis foi mantida no log como informação adicional de observabilidade.

---

# 20. Regra de Scale-out

Quando a demanda calculada é maior que a capacidade atual:

```text
desired_workers > current_workers
```

o controlador adiciona um worker por ciclo.

Exemplo observado:

```text
1 -> 2
2 -> 3
3 -> 4
4 -> 5
```

---

# 21. Regra de Scale-in seguro

A redução é mais conservadora.

Um worker **não é removido enquanto existir qualquer TaskInstance**:

```text
queued
```

ou:

```text
running
```

Quando:

```text
queued = 0
running = 0
```

o autoscaler espera:

```text
3 ciclos x 5 segundos
```

aproximadamente 15 segundos de estabilidade.

Antes da remoção é feita uma nova consulta.

Somente se continuar:

```text
queued = 0
running = 0
```

o worker é removido.

Assim, tasks em execução podem terminar normalmente.

---

# 22. Estado inicial do Autoscaling

O teste começa com:

```text
workers = 1
queued = 0
running = 0
```

## Evidência 14 - Estado inicial

![Evidência 14 - Estado inicial autoscaling](./Evidências/EVIDENCIA_14_AUTOSCALING_ESTADO_INICIAL_1_WORKER.png)

---

# 23. Simulação de pico

Para a evidência oficial foram disparadas **5 DAG Runs**.

Exemplo:

```powershell
1..5 | ForEach-Object {

    $runId = "evidencia_pico_$($_)_$(Get-Date -Format 'yyyyMMdd_HHmmssfff')"

    docker exec airflow-scheduler airflow dags trigger `
        atividade02_fakestore_distributed `
        --run-id $runId
}
```

Cada DAG Run possui três capturas independentes.

Cada captura possui uma espera aproximada de:

```python
time.sleep(20)
```

Portanto, cinco DAG Runs podem produzir até:

```text
5 DAG Runs x 3 capturas = 15 tasks de captura
```

concorrendo por capacidade.

---

# 24. Scale-out automático

Durante o pico foi observado:

```text
active=3
workers=1
desired=2

SCALE OUT: 1 -> 2
```

Depois:

```text
active=9
workers=2
desired=5

SCALE OUT: 2 -> 3
```

até:

```text
SCALE OUT: 4 -> 5
```

## Evidência 15 - Scale-out automático

![Evidência 15 - Scale Out](./Evidências/EVIDENCIA_15_AUTOSCALER_SCALE_OUT_1_PARA_5.png)

---

# 25. Flower durante o Autoscaling

Durante o pico, o Flower confirmou cinco workers simultaneamente Online.

## Evidência 16 - 5 workers Online

![Evidência 16 - Flower Autoscaling](./Evidências/EVIDENCIA_16_FLOWER_AUTOSCALING_5_WORKERS.png)

---

# 26. Proteção contra perda de trabalho

Durante a redução de demanda foi observado um cenário como:

```text
active=4
workers=5
desired=2
```

Mesmo assim o autoscaler manteve a capacidade:

```text
Existem 4 task(s) ativa(s). Capacidade mantida.
```

Portanto, o sistema **não reduz diretamente de 5 para 2 apenas porque a demanda calculada caiu**. Enquanto existir qualquer task `queued` ou `running`, todos os workers são mantidos.

---

# 27. Scale-in automático

Depois que todas as tasks terminaram:

```text
queued = 0
running = 0
```

o autoscaler aguardou 3 ciclos ociosos, fez a verificação final e removeu um worker por vez:

```text
13:01:35  SCALE IN: 5 -> 4
13:01:54  SCALE IN: 4 -> 3
13:02:13  SCALE IN: 3 -> 2
13:02:32  SCALE IN: 2 -> 1
13:02:40  Ambiente ocioso e capacidade ja esta no minimo.
```

## Evidência 17 - Scale-in seguro de 5 para 1

![Evidência 17 - Scale In](./Evidências/EVIDENCIA_17_AUTOSCALER_SCALE_IN_5_PARA_1.png)

---

# 28. Validação das DAG Runs do pico

```powershell
docker exec airflow-postgres psql -U airflow -d airflow -c "SELECT run_id, state FROM dag_run WHERE dag_id = 'atividade02_fakestore_distributed' AND run_id LIKE 'evidencia_pico_%' ORDER BY run_id;"
```

Resultado:

```text
evidencia_pico_1 ... success
evidencia_pico_2 ... success
evidencia_pico_3 ... success
evidencia_pico_4 ... success
evidencia_pico_5 ... success
```

## Evidência 18 - Cinco DAG Runs em Success

![Evidência 18 - DAG Runs Success](./Evidências/EVIDENCIA_18_5_DAGRUNS_SUCCESS.png)

---

# 29. Graph final

O Graph do Airflow confirma:

```text
capture_users       -> success
capture_products    -> success
capture_carts       -> success
consolidate_results -> success
```

## Evidência 19 - Graph final

![Evidência 19 - Graph final](./Evidências/EVIDENCIA_19_AIRFLOW_GRAPH_PICO_SUCCESS.png)

---

# 30. Como executar o projeto do zero

## 30.1 Clonar

```powershell
git clone https://github.com/igoryuri/igoryuri-Atividade-02-Airflow-Distribuido.git

cd igoryuri-Atividade-02-Airflow-Distribuido
```

---

## 30.2 Criar os arquivos `.env`

Copiar:

```text
airflow-scheduler/.env.example
```

para:

```text
airflow-scheduler/.env
```

e:

```text
airflow-workers/.env.example
```

para:

```text
airflow-workers/.env
```

Gerar Fernet Key:

```powershell
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Gerar Secret Key:

```powershell
python -c "import secrets; print(secrets.token_hex(16))"
```

As mesmas chaves devem ser utilizadas nos dois `.env`.

---

## 30.3 Build

```powershell
cd airflow-scheduler

docker build -t atividade02-airflow:2.10.3 .
```

---

## 30.4 Serviços centrais

```powershell
docker compose -f docker-compose-scheduler.yaml up -d
```

Validar:

```powershell
docker compose -f docker-compose-scheduler.yaml ps -a
```

---

## 30.5 Três Workers fixos

```powershell
cd ..\airflow-workers

docker compose -f docker-compose-workers.yaml up -d
```

---

## 30.6 Disparar a DAG

```powershell
docker exec airflow-scheduler airflow dags unpause atividade02_fakestore_distributed

docker exec airflow-scheduler airflow dags trigger atividade02_fakestore_distributed
```

---

## 30.7 Remover Workers fixos

Após confirmar que não existem tasks `queued` ou `running`:

```powershell
docker compose -f docker-compose-workers.yaml down
```

---

## 30.8 Subir Workers dinâmicos

Cinco:

```powershell
docker compose `
-f docker-compose-workers-dynamic.yaml `
up -d `
--scale airflow-worker=5
```

Reduzir para dois:

```powershell
docker compose `
-f docker-compose-workers-dynamic.yaml `
up -d `
--scale airflow-worker=2
```

---

## 30.9 Preparar Autoscaling

Reduzir inicialmente para um:

```powershell
docker compose `
-f docker-compose-workers-dynamic.yaml `
up -d `
--scale airflow-worker=1
```

Na raiz do projeto:

```powershell
powershell -ExecutionPolicy Bypass `
-File ".\autoscaler\autoscaler.ps1"
```

---

## 30.10 Gerar pico

Em outro PowerShell:

```powershell
1..5 | ForEach-Object {

    $runId = "teste_$($_)_$(Get-Date -Format 'yyyyMMdd_HHmmssfff')"

    docker exec airflow-scheduler airflow dags trigger `
        atividade02_fakestore_distributed `
        --run-id $runId
}
```

Acompanhar o autoscaler.

O comportamento esperado é:

```text
1 -> 2 -> 3 -> 4 -> 5
```

Durante o processamento e, depois de toda a carga terminar:

```text
5 -> 4 -> 3 -> 2 -> 1
```

---

# 31. Interfaces

Após os serviços centrais estarem ativos:

### Airflow

```text
http://localhost:8080
```

Credenciais de laboratório:

```text
Usuário: airflow
Senha: airflow
```

### Flower

```text
http://localhost:5555
```

### Redis Commander

```text
http://localhost:8081
```

---

# 32. Conclusão

A atividade demonstrou a evolução de uma arquitetura Airflow distribuída em três etapas.

### Workers fixos

```text
3 workers definidos individualmente
```

### Escala dinâmica manual

```text
1 serviço airflow-worker
        +
docker compose --scale
```

permitindo:

```text
5 workers -> 2 workers
```

sem interromper os serviços centrais.

### Autoscaling

Por fim foi implementado um controlador capaz de ajustar automaticamente a capacidade entre:

```text
1 e 5 workers
```

de acordo com a quantidade de TaskInstances ativas.

O teste de pico demonstrou:

- crescimento automático até 5 workers;
- distribuição das tasks;
- manutenção dos workers enquanto ainda existia trabalho;
- redução gradual somente após todas as tasks terminarem;
- retorno automático para o mínimo de 1 worker;
- cinco DAG Runs oficiais concluídas com `success`;
- ausência de falhas no Graph final.

A estratégia final evita remover workers durante a execução das tasks, atendendo ao requisito de **não causar perda de trabalho durante a redução de capacidade**.

---

# 33. Evidências

Todas as evidências utilizadas neste relatório estão disponíveis na pasta:

```text
Evidências/
```

O relatório completo em PDF está em `Relatorio_Atividade_02_Airflow_Distribuido.pdf`.

Foram registradas **19 evidências**, cobrindo desde a preparação inicial do ambiente até o Graph final do teste de autoscaling.