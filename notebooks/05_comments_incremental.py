# Databricks notebook source
# MAGIC %md
# MAGIC # Comments: carga inicial e repetição sem novidades
# MAGIC
# MAGIC Execute primeiro `00_atualizar_modulos_incremental`. Depois execute as células
# MAGIC deste notebook na ordem, incluindo a reinicialização do Python antes dos imports.
# MAGIC
# MAGIC O modo de `comments` continua `incremental` no JSON. Sem marcador anterior,
# MAGIC a primeira janela captura todo o universo elegível até a maior data observada.
# MAGIC As seguintes começam cinco minutos antes do último marcador, conforme o JSON.
# MAGIC
# MAGIC Uma nova execução pode reler documentos antigos por causa da sobreposição.
# MAGIC O critério de ausência de novidades é **zero novas versões**, não zero leituras.
# MAGIC

# COMMAND ----------

# MAGIC %pip install pymongo==4.20.3
# MAGIC

# COMMAND ----------

dbutils.library.restartPython()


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

# MAGIC %md
# MAGIC ## Execução 1: inicial
# MAGIC
# MAGIC O runner prepara a evolução aditiva do log e a view de estado. Depois extrai,
# MAGIC grava e valida. A watermark só passa a valer após o log SUCCESS ser persistido.
# MAGIC Se você já executou comments com esta versão, esta execução usa o estado salvo.
# MAGIC

# COMMAND ----------

inicial = run_collections(spark, dbutils, config, ["comments"])[0]
print("Execução:", inicial["run_id"])
print("Status:", inicial["status"])
print("Lidos na janela:", inicial.get("read_count"))
print("Novas versões:", inicial.get("written_count"))
print("Versões já existentes:", inicial.get("already_present_count"))
print("Watermark inicial:", inicial.get("watermark_inicial"))
print("Watermark final:", inicial.get("watermark_final"))

display(
    spark.table(config["control"]["log_table"])
    .filter(F.col("_ingestion_id") == inicial["run_id"])
)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Execução 2: repetir sem alterar a origem
# MAGIC
# MAGIC Com origem inalterada: SUCCESS, zero novas versões e watermark final igual à
# MAGIC anterior. A sobreposição pode produzir leituras e versões já existentes.
# MAGIC

# COMMAND ----------

repeticao = run_collections(spark, dbutils, config, ["comments"])[0]
print("Execução:", repeticao["run_id"])
print("Status:", repeticao["status"])
print("Lidos na janela:", repeticao.get("read_count"))
print("Novas versões:", repeticao.get("written_count"))
print("Versões já existentes:", repeticao.get("already_present_count"))
print("Watermark inicial:", repeticao.get("watermark_inicial"))
print("Watermark final:", repeticao.get("watermark_final"))

display(
    spark.table(config["control"]["log_table"])
    .filter(F.col("_ingestion_id") == repeticao["run_id"])
)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferir o estado persistente e as duas execuções
# MAGIC
# MAGIC `control_ingestion_state` é uma view derivada dos logs SUCCESS em Delta.
# MAGIC Escolher a maior watermark evita regressão. FAILED/PARTIAL não avançam o estado.
# MAGIC

# COMMAND ----------

display(
    spark.table(config["control"]["state_table"])
    .filter(F.col("collection") == "comments")
)
display(
    spark.table(config["control"]["log_table"])
    .filter(F.col("_ingestion_id").isin(inicial["run_id"], repeticao["run_id"]))
    .orderBy("start_time")
    .select(
        "_ingestion_id", "collection", "load_type", "is_bootstrap",
        "watermark_inicial", "watermark_final", "qtd_lida_origem",
        "qtd_gravada_destino", "qtd_ja_existente_destino", "status",
        "perc_divergencia_contagem", "perc_divergencia_acumulada", "mensagem_erro",
    )
)


# COMMAND ----------

