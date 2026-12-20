# Databricks notebook source
# MAGIC %md
# MAGIC # Executa ingestão
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

import json

config_path = (
    "/Workspace/Users/horleyalfre@gmail.com/"
    "trabalho-ingestao-mflix/config/collections.example.json"
)

with open(config_path, "r", encoding="utf-8-sig") as arquivo:
    config = json.load(arquivo)

configuracoes_colecoes = [
    {
        **config["defaults"],
        "database": config["database"],
        **colecao,
    }
    for colecao in config["collections"]
]

for item in configuracoes_colecoes:
    print(
        f"Coleção: {item['collection']} | "
        f"Modo: {item['modo_carga']} | "
        f"Lote: {item['batch_size']} | "
        f"Destino: {item['destino']}"
    )

print("Configuração carregada com sucesso.")

# COMMAND ----------

