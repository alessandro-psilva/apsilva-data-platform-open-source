# apsilva-data-platform-open-source

**Repositório**: https://github.com/alessandro-psilva/apsilva-data-platform-open-source

Plataforma de dados open source construída para o **Desafio Final do Bootcamp de Engenharia de
Dados**: um pipeline ETL em camadas **Bronze / Silver / Gold**, com **Kafka Connect** (JDBC source
do Postgres + sink no S3) e **Apache Spark SQL**, orquestrado ponta a ponta por uma DAG do
**Apache Airflow** — tudo em Docker Compose, sem notebooks.

Evidências completas do desafio (com screenshots): [docs/EVIDENCIAS.md](docs/EVIDENCIAS.md).

## Arquitetura

Postgres é **puramente transacional** (a fonte que o Kafka Connect lê) — a arquitetura medallion
(bronze/silver/gold) inteira vive no data lake em S3/MinIO, não no Postgres.

```mermaid
flowchart TD
    CSV["CSV Tesouro Direto<br/>(portal CKAN)"] -->|"ingest_transactional"| PG[("Postgres<br/>transactional.*<br/>(OLTP)")]
    PG -->|"Kafka Connect<br/>JDBC source"| TOPICS(["Tópicos Kafka"])
    TOPICS -->|"Kafka Connect<br/>S3 sink"| BRONZE[("S3 / MinIO<br/>raw-data/<br/>Bronze")]
    BRONZE -->|"Spark SQL<br/>etl_silver"| SILVER[("S3 / MinIO<br/>processed-data/silver/tipo=...<br/>Silver")]
    SILVER -->|"Spark SQL<br/>etl_gold"| GOLD[("S3 / MinIO<br/>analytics/gold/tipo=...<br/>Gold")]

    classDef postgres fill:#4c6ef5,stroke:#364fc7,color:#fff
    classDef bronze fill:#cd8b4f,stroke:#8a5a2e,color:#fff
    classDef silver fill:#9aa4ae,stroke:#5c646c,color:#fff
    classDef gold fill:#d4a83d,stroke:#a8802a,color:#fff
    classDef kafka fill:#2b2d42,stroke:#1a1b2b,color:#fff

    class PG postgres
    class TOPICS kafka
    class BRONZE bronze
    class SILVER silver
    class GOLD gold
```

Tudo isso é orquestrado por uma única DAG do Airflow (`dags/tesouro_direto_pipeline.py`):

```mermaid
flowchart LR
    A["create_topics"] --> B["register_connectors"]
    B --> C["ingest_transactional"]
    C --> D["wait_for_bronze_in_s3"]
    D --> E["etl_silver"]
    E --> F["etl_gold"]

    classDef task fill:#2b6cb0,stroke:#1a4971,color:#fff
    class A,B,C,D,E,F task
```

## Stack (100% open source)

Kafka + Zookeeper + Schema Registry + Kafka Connect (Confluent, imagens `cp-*`), PostgreSQL, MinIO
(S3 compatível), Apache Spark, Apache Airflow — nenhuma dependência paga para rodar localmente.

## Antes de começar: segurança de credenciais

Nunca commite o arquivo `.env`. Ele já está no `.gitignore`. Copie o template:

```bash
cp .env.example .env
```

`.env` guarda: senha do Postgres, credenciais S3/AWS, e as chaves do Airflow (fernet/secret key,
usuário admin). Para o Airflow, gere uma fernet key real em vez de deixar vazio:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

## MinIO (dev local) ↔ AWS S3 real (entregável do desafio)

Por padrão, `S3_ENDPOINT_URL=http://minio:9000` no `.env` — a stack sobe um MinIO local, gratuito,
sem precisar de conta AWS, para desenvolver e testar o pipeline.

Quando for gerar os prints finais exigidos pelo desafio (dados no Amazon S3 real):
1. Comente/esvazie `S3_ENDPOINT_URL` no `.env`.
2. Troque `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` pelas credenciais reais da sua conta AWS
   (crie um usuário IAM dedicado com permissão apenas nos buckets do projeto).
3. Crie os buckets (`S3_BUCKET_RAW`, `S3_BUCKET_PROCESSED`) manualmente no console da AWS, na região
   configurada em `S3_REGION`.
4. Rode `make down && make up` e dispare a DAG de novo.

## Como rodar

```bash
cp .env.example .env          # ajuste conforme a seção acima
make up                       # sobe toda a stack (build das imagens customizadas incluso)
```

A DAG já sobe **despausada** (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=false`), então não precisa
ativar nada manualmente. Depois:

1. Abra o Airflow em **http://localhost:8090** (usuário/senha em `AIRFLOW_ADMIN_USER`/
   `AIRFLOW_ADMIN_PASSWORD`, padrão `admin`/`admin`).
2. Dispare a DAG `tesouro_direto_pipeline` pela UI, ou:
   ```bash
   make trigger-dag       # espera Airflow + Kafka Connect responderem antes de disparar
   ```
3. Acompanhe as tasks na UI do Airflow (Graph view), ou via terminal com `make dag-status`. A
   última task (`etl_gold`) marca o pipeline completo — a primeira execução demora uns 5-6 minutos
   porque o `etl_silver` baixa os pacotes Maven (`hadoop-aws`) na primeira vez.

### Restart limpo para coletar evidências

Para garantir que os prints do checklist abaixo reflitam uma única execução limpa (sem dados
acumulados de testes anteriores):

```bash
make demo
```

Isso executa `reset` (derruba tudo e **apaga os volumes** — Postgres, MinIO e metadados do Airflow
zerados) → sobe a stack de novo → espera Airflow e Kafka Connect ficarem prontos → dispara a DAG.
Acompanhe com `make dag-status` até o `state` virar `success`, depois colete os prints.

Outros alvos úteis:
- `make restart` — reinicia os containers sem apagar dados (útil após mudar `docker-compose.yml`).
- `make reset` — só a parte de derrubar+recriar do `demo`, sem disparar a DAG.
- Console do MinIO: **http://localhost:9001** (mesmas credenciais `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`).
- UI do Spark master: **http://localhost:8080**.
- REST do Kafka Connect: **http://localhost:8083/connectors**.
- `make psql` — abre um `psql` dentro do container do Postgres.
- `make logs-connect` / `make logs-airflow` — segue os logs desses serviços.

### Debug pontual sem o Airflow

```bash
docker compose run --rm etl-runner python -m data_platform.ingest_transactional
docker compose run --rm etl-runner python -m data_platform.kafka_setup
```

## Estrutura do repositório

```
docker-compose.yml          # toda a stack: kafka, postgres, minio, spark, airflow
docker/
  kafka-connect/Dockerfile  # imagem custom com os plugins jdbc + s3
  postgres/init.sql         # cria a database do airflow + schema transactional
  airflow/Dockerfile        # imagem custom com o provider do Spark + deps do projeto
  etl-runner/Dockerfile     # utilitário opcional para debug manual
dags/
  tesouro_direto_pipeline.py
src/data_platform/
  config.py                 # settings via variáveis de ambiente
  kafka_setup.py            # cria tópicos + registra conectores (idempotente)
  ingest_transactional.py   # baixa o CSV do Tesouro Direto -> Postgres transactional.*
  etl_silver.py             # Spark: bronze (S3) -> silver (S3, particionado)
  etl_gold.py               # Spark: silver (S3) -> gold (S3, particionado)
  spark_session.py          # SparkSession com S3A configurado (MinIO ou AWS)
docs/screenshots/           # coloque aqui os prints pedidos como entregável
```

## Onde cada camada mora

| Camada | Onde | Observação |
|---|---|---|
| Transacional | Postgres `transactional.dadostesouroipca` / `dadostesouropre` | Fonte OLTP, não é uma camada medallion — é o que o Kafka Connect lê |
| Bronze | S3/MinIO `raw-data/{ipca,pre}/kafka/` | JSON bruto, exatamente como o Kafka Connect grava |
| Silver | S3/MinIO `processed-data/silver/tipo=.../` | Parquet limpo/deduplicado, particionado por tipo |
| Gold | S3/MinIO `analytics/gold/tipo=.../` | Parquet agregado, particionado por tipo |

**Nota**: o enunciado do desafio pede para salvar Silver/Gold "em um banco de dados (por exemplo,
PostgreSQL)" — esta implementação optou deliberadamente por manter o Postgres só transacional e o
medallion inteiro no S3. Se o critério de avaliação exigir tabelas Silver/Gold no Postgres, isso é
uma divergência intencional do texto literal do PDF, não um bug.

## Entregáveis do desafio

O documento **[docs/EVIDENCIAS.md](docs/EVIDENCIAS.md)** reúne os três entregáveis pedidos no
enunciado (tabelas no Postgres, código/logs do Spark, dados particionados no S3), com o comando
exato para gerar cada print e um espaço reservado para a imagem. Salve os arquivos em
`docs/screenshots/` com os nomes referenciados no documento — a pasta já está fora do `.gitignore`,
os prints são versionados junto com o código.

## Notas de design (por que este projeto é diferente do notebook original)

- **Sem notebooks** — todo o ETL é código Python versionável (`src/data_platform/`), executado via
  scripts/spark-submit, não células de Jupyter.
- **Um único `docker-compose.yml`** — evita os erros de rede/conflito de container do setup original
  (3 arquivos de compose com uma rede externa compartilhada).
- **Nenhum `.jar` versionado** — o conector do Spark com S3 (`hadoop-aws`) é resolvido em runtime
  via Maven (`spark-submit --packages`), não binário de ~280MB no git.
- **Credenciais só em `.env`** (gitignored) — nunca hardcoded em JSON/YAML.
- **Postgres só transacional** — nenhuma tabela medallion (bronze/silver/gold) é criada no Postgres;
  o schema `transactional` é só a fonte que o Kafka Connect replica para o data lake em S3.
- **Orquestração real com Airflow** — em vez de passos manuais/`make`, uma DAG idempotente cobre o
  pipeline inteiro e é re-executável com segurança. O desafio não exige um orquestrador; a escolha
  foi para aprofundar conhecimento prático na ferramenta mais usada do mercado.
- **MinIO em vez de S3 real** — mesma API/protocolo S3, projeto roda 100% open source e sem custo;
  ver [docs/EVIDENCIAS.md](docs/EVIDENCIAS.md) para o detalhamento dessa decisão.
