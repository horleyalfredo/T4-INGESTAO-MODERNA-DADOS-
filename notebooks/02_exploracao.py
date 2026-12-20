# Databricks notebook source
# MAGIC %md
# MAGIC # Análise exploratória
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %pip install pymongo

# COMMAND ----------

# MAGIC  %restart_python

# COMMAND ----------

mongo_uri = dbutils.secrets.get(
    catalog="t4_ingestao",
    schema="segredos_ingestao",
    key="mongo_uri",
)

print("Segredo carregado com sucesso.")

# COMMAND ----------

from pymongo import MongoClient

mongo_uri = dbutils.secrets.get(
    catalog="t4_ingestao",
    schema="segredos_ingestao",
    key="mongo_uri",
)

mongo_client = MongoClient(
    mongo_uri,
    serverSelectionTimeoutMS=5000,
    connectTimeoutMS=5000,
    socketTimeoutMS=20000,
    tz_aware=True,
)

mongo_client.admin.command("ping")

db = mongo_client["sample_mflix"]

print("Conexão com o MongoDB validada.")


# COMMAND ----------

colecoes_esperadas = [
    "movies",
    "comments",
    "users",
    "theaters",
    "sessions",
    "embedded_movies",
]

colecoes_existentes = set(db.list_collection_names())
resumo = []

for nome in colecoes_esperadas:
    existe = nome in colecoes_existentes

    quantidade = (
        db[nome].count_documents({}, maxTimeMS=15000)
        if existe
        else None
    )

    resumo.append((nome, existe, quantidade))

df_resumo = spark.createDataFrame(
    resumo,
    schema="colecao string, existe boolean, quantidade long",
)

display(df_resumo)

# COMMAND ----------

from pprint import pprint

campos = {
    "_id": 1,
    "year": 1,
    "imdb.rating": 1,
    "imdb.votes": 1,
    "runtime": 1,
    "languages": 1,
}

for documento in db["movies"].find({}, campos).limit(5):
    pprint(documento)

# COMMAND ----------

for documento in db["comments"].find(
    {},
    {"_id": 1, "date": 1},
).limit(5):
    valor = documento.get("date")

    print({
        "_id": str(documento["_id"]),
        "date": valor,
        "tipo_python": type(valor).__name__,
    })

# COMMAND ----------

mongo_client.close()