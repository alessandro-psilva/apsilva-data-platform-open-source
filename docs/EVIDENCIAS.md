# Evidências — Desafio Final de Engenharia de Dados

**Repositório**: https://github.com/alessandro-psilva/apsilva-data-platform-open-source

Este documento reúne as evidências exigidas pelo enunciado do desafio (tabelas no Postgres, código
e logs do Spark, dados particionados no S3) e serve também como guia rápido para reproduzir cada
print do zero. Para a documentação completa do projeto, veja o [README.md](../README.md).

## Notas de arquitetura

**MinIO no lugar do Amazon S3.** Esta implementação usa MinIO (armazenamento de objetos compatível
com a API S3) em vez do Amazon S3 real. A decisão foi deliberada, não uma limitação: o objetivo era
montar um projeto **inteiramente open source**, sem exigir conta AWS nem custo para rodar. Como o
MinIO fala o mesmo protocolo S3 (mesmo SDK, mesmos comandos `s3a://`, mesmo Kafka Connect S3 Sink
Connector), a arquitetura e o código são **idênticos** aos que rodariam contra o S3 real — só troca
a URL do endpoint no `.env` (`S3_ENDPOINT_URL`). Ou seja, o objetivo do desafio (ingestão → Bronze →
Silver → Gold em um data lake baseado em S3, particionado) foi cumprido integralmente; a troca de
provedor de storage não altera nenhuma etapa do pipeline.

**Apache Airflow para orquestração.** O enunciado do desafio não exige um orquestrador — daria para
rodar tudo com passos manuais/scripts. A escolha de introduzir o Airflow (DAG única cobrindo
tópicos → conectores → ingestão → Spark Silver → Spark Gold) foi para aprofundar conhecimento
prático na ferramenta mais usada do mercado para orquestração de pipelines de dados, indo além do
mínimo pedido.

## Arquitetura

Postgres é puramente transacional (fonte que o Kafka Connect lê); a arquitetura medallion
(bronze/silver/gold) vive inteira no data lake em S3/MinIO.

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

Orquestrado ponta a ponta por uma DAG única do Airflow:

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

---

## Entregável 1 — Tabelas carregadas no Postgres

> *"Screenshots que comprovem as tabelas carregadas no Postgres."*

Postgres guarda a camada transacional (`transactional.dadostesouroipca` e
`transactional.dadostesouropre`) — a fonte que o Kafka Connect replica para o data lake. Print
gerado com `make psql` + `\dt transactional.*` + `SELECT ... LIMIT 10` em cada tabela:

![Tabelas e dados em transactional.*](screenshots/01-postgres-tabelas-e-dados.png)

---

## Entregável 2 — Código e logs do Spark (pipelines Silver e Gold)

> *"Screenshots ou logs que comprovem os Código Spark para os pipelines (incluindo consultas Spark
> SQL)."*

### Código — `etl_silver.py`

Lê o JSON bruto que o Kafka Connect gravou no S3 (Bronze), limpa/deduplica/normaliza e grava Parquet
particionado por `tipo`:

```python
def _to_silver(bronze: DataFrame) -> DataFrame:
    silver = bronze.dropDuplicates()
    for source_col, target_col in RENAME_MAP.items():
        silver = silver.withColumnRenamed(source_col, target_col)

    silver = (
        silver.withColumn("Data_Vencimento", (col("Data_Vencimento") / 1000).cast("timestamp").cast("date"))
        .withColumn("Data_Base", (col("Data_Base") / 1000).cast("timestamp").cast("date"))
        .withColumn("dt_update", (col("dt_update") / 1000).cast("timestamp"))
        .withColumnRenamed("Data_Vencimento", "data_vencimento")
        .withColumnRenamed("Data_Base", "data_base")
        .fillna({"pu_compra_manha": 0, "pu_venda_manha": 0, "pu_base_manha": 0})
    )
    return silver.select(
        "tipo", "data_vencimento", "data_base", "compra_manha", "venda_manha",
        "pu_compra_manha", "pu_venda_manha", "pu_base_manha", "dt_update",
    )
```

Código completo: [`src/data_platform/etl_silver.py`](../src/data_platform/etl_silver.py).

### Código — `etl_gold.py`

Agrega a Silver (Spark SQL: `groupBy` + `agg`) em métricas por tipo de título e ano de vencimento:

```python
gold = (
    silver.withColumn("ano_vencimento", year("data_vencimento"))
    .groupBy("tipo", "ano_vencimento")
    .agg(
        avg("pu_compra_manha").alias("media_pu_compra_manha"),
        avg("pu_venda_manha").alias("media_pu_venda_manha"),
        count("*").alias("total_registros"),
    )
)
```

Código completo: [`src/data_platform/etl_gold.py`](../src/data_platform/etl_gold.py).

### Graph view — pipeline completo (Airflow)

Todas as 6 tasks da DAG `tesouro_direto_pipeline` em uma única execução, todas `success`:

![Graph view da DAG completa](screenshots/02-airflow-dag-graph.png)

### Logs de cada task da execução

**`create_topics`** — cria os tópicos Kafka:

![Log create_topics](screenshots/03-airflow-log-create-topics.png)

**`register_connectors`** — registra os 4 conectores (2 JDBC source + 2 S3 sink):

![Log register_connectors](screenshots/04-airflow-log-register-connectors.png)

**`ingest_transactional`** — baixa o CSV e carrega no Postgres:

![Log ingest_transactional](screenshots/05-airflow-log-ingest-transactional.png)

**`wait_for_bronze_in_s3`** — sensor aguardando o Kafka Connect materializar os dados no S3:

![Log wait_for_bronze_in_s3](screenshots/06-airflow-log-wait-bronze-s3.png)

**`etl_silver`** — execução completa do Spark, com `Silver parquet written to s3a://...` no fim:

![Log etl_silver](screenshots/07-airflow-log-etl-silver.png)

**`etl_gold`** — execução completa do Spark, com `Gold parquet written to s3a://...` no fim:

![Log etl_gold](screenshots/08-airflow-log-etl-gold.png)

---

## Entregável 3 — Dados processados no S3 (MinIO), organizados e particionados

> *"Screenshots ou logs que comprovem os Dados processados no Amazon S3, organizados e
> particionados."* (ver nota sobre MinIO no topo deste documento)

### Bronze — `raw-data/` (JSON bruto do Kafka Connect)

![Bronze - raw-data/ipca](screenshots/09-s3-bronze-raw-ipca.png)

![Bronze - raw-data/pre](screenshots/10-s3-bronze-raw-pre.png)

### Silver — `processed-data/silver/` (Parquet particionado por `tipo`)

![Silver particionado por tipo](screenshots/11-s3-silver-particionado.png)

![Silver - tipo=IPCA](screenshots/12-s3-silver-tipo-ipca.png)

![Silver - tipo=PRE-FIXADOS](screenshots/13-s3-silver-tipo-pre.png)

### Gold — `analytics/gold/` (Parquet agregado, particionado por `tipo`)

![Gold particionado por tipo](screenshots/14-s3-gold-particionado.png)

![Gold - tipo=IPCA](screenshots/15-s3-gold-tipo-ipca.png)

![Gold - tipo=PRE-FIXADOS](screenshots/16-s3-gold-tipo-pre.png)

---

## Como reproduzir esta evidência do zero

```bash
git clone https://github.com/alessandro-psilva/apsilva-data-platform-open-source.git
cd apsilva-data-platform-open-source
cp .env.example .env
make demo          # reset completo + sobe a stack + espera ficar pronta + dispara a DAG
make dag-status     # repita até o "state" da última run virar "success"
```

Detalhes completos, variáveis de ambiente e como trocar MinIO por AWS S3 real estão no
[README.md](../README.md).

## Nota sobre divergência do enunciado

O texto do desafio pede Silver/Gold também "em um banco de dados (por exemplo, PostgreSQL)". Esta
implementação optou por manter o Postgres só transacional e todo o medallion (bronze/silver/gold) no
S3 — decisão de arquitetura deliberada, não uma omissão. Ver seção "Onde cada camada mora" no
[README.md](../README.md) para o raciocínio completo.
