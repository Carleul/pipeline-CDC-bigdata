# Pipeline CDC: PostgreSQL → Debezium → Kafka → PyFlink → Data Lake (Alarik)

Trabalho da disciplina de Big Data (Prof. Me. Fahad Kalil).

## Integrantes

| Carlo Brugali Guterres - 1136239 |

## Visão geral

O pipeline captura as alterações (INSERT, UPDATE, DELETE) da tabela
`public.clientes_lake` no PostgreSQL, publica os eventos no Kafka via
Debezium e, com um job PyFlink, grava esses eventos em Parquet (snappy) na
camada **bronze** do data lake (Alarik, compatível com S3). Um script Python
reconstrói o estado atual da tabela na camada **silver**.

```
PostgreSQL ──► Debezium (Kafka Connect) ──► Kafka ──► PyFlink ──► Alarik/bronze
                                                                      │
                                                    silver_clientes.py ▼
                                                                 Alarik/silver
```

## Componentes

| Componente | Função |
|---|---|
| PostgreSQL | Origem dos dados (replicação lógica, `wal_level=logical`) |
| Debezium / Kafka Connect | Captura as mudanças e publica no Kafka |
| Kafka | Broker de mensagens (tópico `cdc.public.clientes_lake`) |
| Flink (PyFlink + boto3 + pyarrow) | Processa o stream e grava Parquet |
| Alarik | Object storage S3 (bucket `datalake`) |
| KafBat UI, Flink Dashboard, Alarik Console | Monitoramento |

## Estrutura do repositório

```
.
├── README.md
├── requirements.txt
├── gerar_dados.py          # carga inicial com Faker
├── g1_pipeline.py          # camada bronze
├── silver_clientes.py      # camada silver
├── operacoes_teste.py
├── debezium/
│   └── connector.json      # configuração (senha deve ser preenchida localmente)
├── sql/
│   ├── 01_criacao.sql
│   ├── 02_replicacao.sql
│   └── 03_operacoes.sql
└── outputs/                # evidências
```

## Pré-requisitos

- Docker Desktop em execução
- Python 3.10+ e Git
- Repositórios clonados:
  - https://github.com/fahadkalil/bigdata_docker
  - https://github.com/fahadkalil/bigdata_datalake_docker

## Como executar

### 1. Subir os ambientes (nesta ordem)

```bash
cd bigdata_docker && docker compose up -d
cd ../bigdata_datalake_docker && docker compose up -d
```

### 2. Configurar o Alarik

1. Acesse http://localhost:3000 usando as credenciais configuradas no ambiente local.
2. Crie o bucket `datalake` e gere a Access Key / Secret Key.
3. Crie um arquivo `.env` (não versionado) em `bigdata_docker/`:
   ```
   ALARIK_ACCESS_KEY=<sua_access_key>
   ALARIK_SECRET_KEY=<sua_secret_key>
   ```
4. No `docker-compose.yml`, serviço `flink-taskmanager`, adicione
   `env_file: - .env` e recrie: `docker compose up -d --force-recreate flink-taskmanager`.
5. Instale o boto3 nos dois containers do Flink:
   ```bash
   docker exec -it flink-jobmanager pip install boto3
   docker exec -it flink-taskmanager pip install boto3
   ```

### 3. Instalar dependências locais

```bash
python -m venv .venv
.venv\Scripts\Activate.ps1          # Windows (PowerShell)
pip install -r requirements.txt
```

### 4. Criar a tabela e carregar os dados

```powershell
$env:PG_PASSWORD="<senha configurada localmente>"
Get-Content sql\01_criacao.sql | docker exec -i postgres psql -U admin -d bigdata
python gerar_dados.py
```

### 5. Replicação e conector Debezium

```powershell
Get-Content sql\02_replicacao.sql | docker exec -i postgres psql -v replicator_password="$env:PG_PASSWORD" -U admin -d bigdata
```

No KafBat UI (Kafka Connect → Create connector), use a configuração de
`debezium/connector.json` e substitua o marcador de `database.password` pela
senha configurada no ambiente local.

### 6. Submeter o job Flink (bronze)

```powershell
docker cp g1_pipeline.py flink-jobmanager:/opt/flink/g1_pipeline.py
docker exec -it flink-jobmanager flink run -d -py /opt/flink/g1_pipeline.py
```

Confirme o status `RUNNING` em http://localhost:8081.

### 7. Gerar a silver

```powershell
$env:ALARIK_ACCESS_KEY="<access_key>"; $env:ALARIK_SECRET_KEY="<secret_key>"
python silver_clientes.py
```

### 8. Operações de teste e nova validação

```powershell
Get-Content sql\03_operacoes.sql | docker exec -i postgres psql -U admin -d bigdata
# aguarde ~60 s e rode novamente
python silver_clientes.py
```

### 9. Validação

Compare a saída do script com o resultado no PostgreSQL:

```sql
SELECT COUNT(*), SUM(total_gasto) FROM public.clientes_lake;
```