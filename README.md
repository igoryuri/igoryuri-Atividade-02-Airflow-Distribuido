# Atividade 02 - Airflow Distribuido

Projeto da disciplina **Orquestracao de Workflows**. A solucao captura dados da FakeStore API (`users`, `products` e `carts`), executa as capturas em paralelo com Apache Airflow + CeleryExecutor, persiste os dados no PostgreSQL e demonstra escala fixa, escala dinamica manual e autoscaling entre **1 e 5 workers**.

## Arquitetura

```text
FakeStore API
   |-- users
   |-- products
   `-- carts
        |
        v
Airflow Scheduler -> Redis/Celery -> Celery Workers (1..5)
        |                                |
        `---------- PostgreSQL <---------'
                     |
              schema marketplace
              users / products / carts

Flower: monitoramento dos workers
Redis Commander: observabilidade do broker
```

## Estrutura esperada do repositorio

```text
.
|-- airflow-scheduler/
|   |-- .env.example
|   |-- Dockerfile
|   |-- requirements.txt
|   |-- docker-compose-scheduler.yaml
|   `-- dags/
|       `-- fakestore_pipeline.py
|-- airflow-workers/
|   |-- .env.example
|   |-- docker-compose-workers.yaml
|   `-- docker-compose-workers-dynamic.yaml
|-- autoscaler/
|   `-- autoscaler.ps1
|-- evidencias/
|   `-- EVIDENCIA_01_...png ... EVIDENCIA_19_...png
`-- README.md
```

> **Seguranca:** nao publique `.env` com segredos reais. Para o Git, prefira `.env.example` com valores de laboratorio ou placeholders.

## Pre-requisitos

- Docker Desktop com containers Linux/WSL2
- Docker Compose
- PowerShell 5.1+ para o autoscaler
- Portas livres: `8080`, `5555`, `8081`, `5432`, `6379`

## 1. Construir a imagem do Airflow

Na pasta `airflow-scheduler`:

```powershell
docker build -t atividade02-airflow:2.10.3 .
docker image ls atividade02-airflow
docker run --rm atividade02-airflow:2.10.3 python -c "import requests; import psycopg2; print('requests:', requests.__version__); print('psycopg2:', psycopg2.__version__)"
```

## 2. Subir os servicos centrais

```powershell
cd airflow-scheduler
docker compose -f docker-compose-scheduler.yaml up -d
docker compose -f docker-compose-scheduler.yaml ps -a
```

Interfaces:

- Airflow: http://localhost:8080
- Flower: http://localhost:5555
- Redis Commander: http://localhost:8081

Configuracao utilizada no laboratorio: usuario `airflow`, senha `airflow`.

Validacoes:

```powershell
docker exec airflow-scheduler airflow dags list
docker exec airflow-scheduler airflow dags list-import-errors
docker exec airflow-scheduler airflow config get-value core executor
```

O executor esperado e `CeleryExecutor`.

## 3. Teste com 3 workers fixos

```powershell
cd ..\airflow-workers
docker compose -f docker-compose-workers.yaml up -d
docker compose -f docker-compose-workers.yaml ps
```

Validar o Celery:

```powershell
docker exec airflow-worker-1 celery --app airflow.providers.celery.executors.celery_executor.app inspect ping
```

Esperado: `3 nodes online`.

Habilitar e disparar a DAG:

```powershell
docker exec airflow-scheduler airflow dags unpause atividade02_fakestore_distributed
docker exec airflow-scheduler airflow dags trigger atividade02_fakestore_distributed
```

Validar persistencia:

```powershell
docker exec airflow-postgres psql -U airflow -d airflow -c "\dt marketplace.*"
docker exec airflow-postgres psql -U airflow -d airflow -c "SELECT 'users' AS tabela, COUNT(*) AS registros FROM marketplace.users UNION ALL SELECT 'products', COUNT(*) FROM marketplace.products UNION ALL SELECT 'carts', COUNT(*) FROM marketplace.carts;"
```

## 4. Destruir os workers fixos

Antes, confirme que nao existe trabalho em andamento:

```powershell
docker exec airflow-postgres psql -U airflow -d airflow -c "SELECT task_id, state, COUNT(*) FROM task_instance WHERE dag_id = 'atividade02_fakestore_distributed' AND state IN ('running','queued') GROUP BY task_id, state;"
```

Depois:

```powershell
docker compose -f docker-compose-workers.yaml down
```

Os servicos centrais devem continuar ativos.

## 5. Workers dinamicos: 5 e depois 2

```powershell
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5
docker compose -f docker-compose-workers-dynamic.yaml ps
```

Reduzir sem derrubar os servicos centrais:

```powershell
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=2
docker compose -f docker-compose-workers-dynamic.yaml ps
```

## 6. Autoscaling automatico de 1 a 5

Comece com um worker:

```powershell
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=1
```

Na raiz do projeto, em um terminal:

```powershell
powershell -ExecutionPolicy Bypass -File ".\autoscaler\autoscaler.ps1"
```

Em outro terminal, simule o pico com pelo menos 5 DAG Runs:

```powershell
1..5 | ForEach-Object {
    $runId = "evidencia_pico_$($_)_$(Get-Date -Format 'yyyyMMdd_HHmmssfff')"
    docker exec airflow-scheduler airflow dags trigger atividade02_fakestore_distributed --run-id $runId
}
```

### Logica do autoscaler

- Cada worker tem `concurrency = 2`.
- Demanda = quantidade de TaskInstances `queued + running` no banco de metadados do Airflow.
- Capacidade desejada = `ceil(tasks_ativas / 2)`, limitada entre **1 e 5**.
- Scale-out cresce gradualmente em um worker por ciclo.
- Scale-in **nao ocorre** enquanto existir qualquer task `queued` ou `running`.
- Quando o ambiente fica ocioso, o controlador espera 3 ciclos de 5 segundos e faz uma verificacao final antes de remover um worker.

A leitura `LLEN default` do Redis foi mantida no log como observabilidade, mas nao e o unico gatilho de crescimento: durante os testes ela podia estar `0` enquanto o Airflow ainda registrava varias TaskInstances ativas.

## 7. Validar o pico

DAG Runs oficiais:

```powershell
docker exec airflow-postgres psql -U airflow -d airflow -c "SELECT run_id, state FROM dag_run WHERE dag_id = 'atividade02_fakestore_distributed' AND run_id LIKE 'evidencia_pico_%' ORDER BY run_id;"
```

Esperado: 5 linhas em `success`.

## Evidencias

| # | Arquivo | O que comprova |
|---|---|---|
| 01 | `EVIDENCIA_01_AMBIENTE_LIMPO.png` | Ambiente inicial sem containers/portas em conflito |
| 02 | `EVIDENCIA_02_IMAGEM_AIRFLOW_DEPENDENCIAS.png` | Imagem customizada e dependencias |
| 03 | `EVIDENCIA_03_SERVICOS_CENTRAIS.png` | Servicos centrais do Airflow |
| 04 | `EVIDENCIA_04_FLOWER_3_WORKERS_FIXOS.png` | 3 workers fixos Online |
| 05 | `EVIDENCIA_05_TERMINAL_3_WORKERS_FIXOS.png` | 3 workers fixos healthy |
| 06 | `EVIDENCIA_06_GRAPH_CAPTURAS_PARALELAS.png` | Users, Products e Carts em paralelo |
| 07 | `EVIDENCIA_07_GRAPH_EXECUCAO_SUCESSO.png` | Pipeline concluido |
| 08 | `EVIDENCIA_08_POSTGRES_DADOS_FAKESTORE.png` | Dados persistidos no PostgreSQL |
| 09 | `EVIDENCIA_09_DESTRUICAO_WORKERS_FIXOS.png` | Remocao dos workers sem derrubar o plano central |
| 10 | `EVIDENCIA_10_FLOWER_5_WORKERS_DINAMICOS.png` | 5 workers dinamicos Online |
| 11 | `EVIDENCIA_11_TERMINAL_5_WORKERS_DINAMICOS.png` | 5 replicas healthy |
| 12 | `EVIDENCIA_12_FLOWER_SCALE_DOWN_5_PARA_2.png` | Scale-down para 2 no Flower |
| 13 | `EVIDENCIA_13_TERMINAL_2_WORKERS_DINAMICOS.png` | 2 replicas healthy |
| 14 | `EVIDENCIA_14_AUTOSCALING_ESTADO_INICIAL_1_WORKER.png` | Estado inicial do autoscaling |
| 15 | `EVIDENCIA_15_AUTOSCALER_SCALE_OUT_1_PARA_5.png` | Scale-out automatico 1 -> 5 |
| 16 | `EVIDENCIA_16_FLOWER_AUTOSCALING_5_WORKERS.png` | 5 workers Online no pico automatico |
| 17 | `EVIDENCIA_17_AUTOSCALER_SCALE_IN_5_PARA_1.png` | Scale-in seguro 5 -> 1 |
| 18 | `EVIDENCIA_18_5_DAGRUNS_SUCCESS.png` | 5 DAG Runs oficiais em success |
| 19 | `EVIDENCIA_19_AIRFLOW_GRAPH_PICO_SUCCESS.png` | Graph final sem falhas |

## Observacao sobre a Evidencia 08

Os totais `20 users`, `40 products` e `14 carts` correspondem a **duas DAG Runs** realizadas naquela fase. Uma captura individual observada retornou 10 users, 20 products e 7 carts.

## Entrega no Git

Antes de enviar o link ao professor:

```powershell
git status
git add .
git commit -m "Atividade 02 - Airflow distribuido com autoscaling"
git push
```

Verifique no GitHub/GitLab se o repositorio contem codigo, README e pasta `evidencias/` e se nenhum segredo real foi publicado.
