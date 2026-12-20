# Databricks notebook source
# MAGIC %md
# MAGIC # Comments: execução depois de novidades na origem
# MAGIC
# MAGIC
# MAGIC
# MAGIC Este notebook não insere nem altera dados na origem. Ele executa a ingestão
# MAGIC incremental e apresenta o log. Se a origem não tiver novidades, novas versões
# MAGIC gravadas continuará zero.
# MAGIC

# COMMAND ----------

dbutils.widgets.text("project_root", "/Workspace/Users/horleyalfre@gmail.com/trabalho-ingestao-mflix", "Pasta do projeto no Workspace")


# COMMAND ----------

import ast
import sys
from pathlib import Path
from pyspark.sql import functions as F

project_root = Path(dbutils.widgets.get("project_root").strip())
required = {
    "control.py": {"ensure_control_table", "write_log"},
    "state.py": {"ensure_state_view", "read_watermark"},
    "watermark.py": {"plan_window", "normalize_watermark"},
    "extract.py": {"extract_to_landing"},
    "load.py": {"load_bronze"},
    "transform.py": {"to_envelope"},
    "pipeline.py": {"read_config", "run_collections"},
}
for name, expected in required.items():
    path = project_root / "src" / name
    if not path.is_file():
        raise FileNotFoundError(f"Falta {name}. Execute 00_atualizar_modulos_incremental.")
    tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=name)
    found = {node.name for node in tree.body if isinstance(node, ast.FunctionDef)}
    missing = expected - found
    if missing:
        raise RuntimeError(f"{name} está incompleto: {sorted(missing)}. Execute o atualizador.")

if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.pipeline import read_config, run_collections

config = read_config(project_root / "config" / "collections.example.json")
comments_config = next(item for item in config["collections"] if item["collection"] == "comments")
if comments_config["modo_carga"] != "incremental" or comments_config["campo_watermark"] != "date":
    raise ValueError("Mantenha comments configurada como incremental por date no JSON.")
print("Módulos e configuração conferidos.")


# COMMAND ----------

novidades = run_collections(spark, dbutils, config, ["comments"])[0]
print("Execução:", novidades["run_id"])
print("Status:", novidades["status"])
print("Lidos na janela:", novidades.get("read_count"))
print("Novas versões:", novidades.get("written_count"))
print("Versões já existentes:", novidades.get("already_present_count"))
print("Watermark inicial:", novidades.get("watermark_inicial"))
print("Watermark final:", novidades.get("watermark_final"))

display(
    spark.table(config["control"]["log_table"])
    .filter(F.col("_ingestion_id") == novidades["run_id"])
)


# COMMAND ----------

display(
    spark.table(config["control"]["state_table"])
    .filter(F.col("collection") == "comments")
)
display(
    spark.table(config["control"]["log_table"])
    .filter(F.col("collection") == "comments")
    .orderBy(F.col("start_time").desc())
    .limit(10)
    .select(
        "_ingestion_id", "collection", "is_bootstrap", "watermark_inicial",
        "watermark_final", "qtd_lida_origem", "qtd_gravada_destino",
        "qtd_ja_existente_destino", "status", "mensagem_erro",
    )
)


# COMMAND ----------

from datetime import timedelta
from bson import ObjectId
from pymongo import MongoClient
from src.state import read_watermark

# Identificador fixo deste teste.
# Repetir a célula procura o mesmo documento.
ID_TESTE = ObjectId("cd0f714882b049628c52fbae")

marcador = read_watermark(
    spark,
    config,
    comments_config,
)

if marcador is None:
    raise ValueError(
        "Execute primeiro a carga inicial de comments."
    )

# Data posterior à watermark, com precisão de milissegundos.
data_teste = marcador + timedelta(milliseconds=1)

mongo_uri = dbutils.secrets.get(**config["secret"])

with MongoClient(
    mongo_uri,
    tz_aware=True,
    serverSelectionTimeoutMS=5000,
    connectTimeoutMS=5000,
    socketTimeoutMS=20000,
) as cliente:
    banco = cliente[config["database"]]

    filme = banco["movies"].find_one({}, {"_id": 1})

    if filme is None:
        raise ValueError("Nenhum filme encontrado para o teste.")

    resultado = banco["comments"].update_one(
        {"_id": ID_TESTE},
        {
            "$setOnInsert": {
                "name": "Teste incremental T4",
                "email": "teste.t4@example.invalid",
                "movie_id": filme["_id"],
                "text": "Comentário de teste da carga incremental.",
                "date": data_teste,
            }
        },
        upsert=True,
    )

    documento = banco["comments"].find_one(
        {"_id": ID_TESTE},
        {"_id": 1, "date": 1},
    )

print("Documentos inseridos:", int(resultado.upserted_id is not None))
print("ID do teste:", documento["_id"])
print("Data armazenada:", documento["date"])

# COMMAND ----------

novidades = run_collections(
    spark,
    dbutils,
    config,
    ["comments"],
)[0]

print("Status:", novidades["status"])
print("Lidos:", novidades["read_count"])
print("Novas versões:", novidades["written_count"])
print("Watermark inicial:", novidades["watermark_inicial"])
print("Watermark final:", novidades["watermark_final"])

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     _ingestion_id,
# MAGIC     start_time,
# MAGIC     watermark_inicial,
# MAGIC     watermark_final,
# MAGIC     qtd_lida_origem,
# MAGIC     qtd_gravada_destino,
# MAGIC     status,
# MAGIC     mensagem_erro
# MAGIC FROM t4_ingestao.bronze.control_ingestion_log
# MAGIC WHERE collection = 'comments'
# MAGIC ORDER BY start_time DESC
# MAGIC LIMIT 5;