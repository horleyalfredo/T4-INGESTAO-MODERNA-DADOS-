# Databricks notebook source
# MAGIC %md
# MAGIC # Primeira carga genérica na Bronze
# MAGIC
# MAGIC Execute as células na ordem. Esta etapa carrega `users` pelo mesmo componente
# MAGIC que poderá carregar as outras coleções full. A configuração continua externa.
# MAGIC
# MAGIC Fluxo: MongoDB -> arquivos JSONL no Volume -> validação -> Delta -> log.
# MAGIC
# MAGIC **Escopo desta entrega:** carga full, preservação BSON em payload, metadados,
# MAGIC qualidade, quarentena e idempotência. O modo incremental de `comments` será
# MAGIC implementado na próxima etapa, com watermark persistida; mantenha seu JSON.
# MAGIC

# COMMAND ----------

# MAGIC %pip install pymongo==4.20.3
# MAGIC

# COMMAND ----------

dbutils.widgets.text(
    "project_root",
    "/Workspace/Users/horleyalfre@gmail.com/trabalho-ingestao-mflix",
    "Pasta do projeto no Workspace",
)


# COMMAND ----------

import sys
from pathlib import Path

project_root = Path(dbutils.widgets.get("project_root").strip())

if not (project_root / "src" / "pipeline.py").is_file():
    raise FileNotFoundError(
        "Copie os módulos do pacote para a pasta src do projeto. "
        "Confira também o parâmetro project_root no topo do notebook."
    )

if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.pipeline import read_config, run_collections

config = read_config(project_root / "config" / "collections.example.json")
print("Configuração carregada.")
print("Coleções:", [item["collection"] for item in config["collections"]])


# COMMAND ----------

# MAGIC %md
# MAGIC ## Primeira execução
# MAGIC
# MAGIC O cliente MongoDB é criado a partir do segredo indicado no JSON. A leitura usa
# MAGIC cursor, preserva o documento inteiro e não reúne a coleção numa lista Python.
# MAGIC
# MAGIC Os dados originais de `users` ficam no payload e podem conter campos sensíveis.
# MAGIC As verificações abaixo exibem somente metadados e contagens.
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F

primeira_execucao = run_collections(spark, dbutils, config, ["users"])[0]

print("Execução:", primeira_execucao["run_id"])
print("Status:", primeira_execucao["status"])
print("Lidos:", primeira_execucao.get("read_count"))
print("Novas versões:", primeira_execucao.get("written_count"))

display(
    spark.table(config["control"]["log_table"])
    .filter(F.col("_ingestion_id") == primeira_execucao["run_id"])
)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificar a Bronze
# MAGIC
# MAGIC A tabela deve conter a contagem esperada de documentos e as colunas técnicas.
# MAGIC `_source_id` usa Extended JSON para preservar o tipo da chave MongoDB.
# MAGIC

# COMMAND ----------

destino_users = next(
    item["destino"] for item in config["collections"]
    if item["collection"] == "users"
)

bronze_users = spark.table(destino_users)
bronze_users.printSchema()

display(bronze_users.agg(
    F.count("*").alias("versoes_bronze"),
    F.countDistinct("_source_id").alias("ids_unicos"),
))

display(bronze_users.select(
    "_source_id", "_ingestion_id", "_ingestion_timestamp",
    "_source_path", "_load_type", "_ingestion_date",
).limit(5))


# COMMAND ----------

# MAGIC %md
# MAGIC ## Repetir para conferir idempotência
# MAGIC
# MAGIC Esta célula executa outra leitura full de `users`. Se a origem estiver igual,
# MAGIC o resultado esperado é `SUCCESS`, zero novas versões e o mesmo total na Bronze.
# MAGIC A segunda execução também deve aparecer na tabela de controle.
# MAGIC

# COMMAND ----------

repeticao = run_collections(spark, dbutils, config, ["users"])[0]

print("Execução:", repeticao["run_id"])
print("Status:", repeticao["status"])
print("Lidos:", repeticao.get("read_count"))
print("Novas versões:", repeticao.get("written_count"))
print("Versões já existentes:", repeticao.get("already_present_count"))

display(
    spark.table(config["control"]["log_table"])
    .filter(F.col("_ingestion_id").isin(
        primeira_execucao["run_id"], repeticao["run_id"]
    ))
    .orderBy("start_time")
)


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_versoes,
# MAGIC     COUNT(DISTINCT _source_id) AS total_ids
# MAGIC FROM t4_ingestao.bronze.sample_mflix_users;

# COMMAND ----------

resultados = run_collections(
    spark,
    dbutils,
    config,
    ["theaters", "sessions", "movies", "embedded_movies"],
)

for resultado in resultados:
    print(
        resultado["collection"],
        resultado["status"],
        "Lidos:", resultado.get("read_count"),
        "Gravados:", resultado.get("written_count"),
    )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     collection,
# MAGIC     start_time,
# MAGIC     status,
# MAGIC     qtd_lida_origem,
# MAGIC     qtd_gravada_destino,
# MAGIC     qtd_ja_existente_destino,
# MAGIC     perc_divergencia_contagem,
# MAGIC     qtd_quarentena,
# MAGIC     mensagem_erro
# MAGIC FROM t4_ingestao.bronze.control_ingestion_log
# MAGIC WHERE collection IN (
# MAGIC     'users', 'theaters', 'sessions',
# MAGIC     'movies', 'embedded_movies'
# MAGIC )
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC     PARTITION BY collection
# MAGIC     ORDER BY start_time DESC, _ingestion_id DESC
# MAGIC ) = 1
# MAGIC ORDER BY collection;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'users' AS colecao,
# MAGIC        COUNT(*) AS total_versoes,
# MAGIC        COUNT(DISTINCT _source_id) AS ids_unicos
# MAGIC FROM t4_ingestao.bronze.sample_mflix_users
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'theaters', COUNT(*), COUNT(DISTINCT _source_id)
# MAGIC FROM t4_ingestao.bronze.sample_mflix_theaters
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'sessions', COUNT(*), COUNT(DISTINCT _source_id)
# MAGIC FROM t4_ingestao.bronze.sample_mflix_sessions
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'movies', COUNT(*), COUNT(DISTINCT _source_id)
# MAGIC FROM t4_ingestao.bronze.sample_mflix_movies
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'embedded_movies', COUNT(*), COUNT(DISTINCT _source_id)
# MAGIC FROM t4_ingestao.bronze.sample_mflix_embedded_movies;