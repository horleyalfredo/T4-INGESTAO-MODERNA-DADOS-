# Databricks notebook source
# MAGIC %md
# MAGIC # Validadando os resultados
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     _ingestion_id,
# MAGIC     start_time,
# MAGIC     is_bootstrap,
# MAGIC     watermark_inicial,
# MAGIC     watermark_final,
# MAGIC     qtd_lida_origem,
# MAGIC     qtd_gravada_destino,
# MAGIC     status,
# MAGIC     mensagem_erro
# MAGIC FROM t4_ingestao.bronze.control_ingestion_log
# MAGIC WHERE collection = 'comments'
# MAGIC ORDER BY start_time;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM t4_ingestao.bronze.control_ingestion_log
# MAGIC ORDER BY start_time;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     _ingestion_id,
# MAGIC     status,
# MAGIC     watermark_inicial,
# MAGIC     watermark_final,
# MAGIC     qtd_lida_origem,
# MAGIC     qtd_gravada_destino
# MAGIC FROM t4_ingestao.bronze.control_ingestion_log
# MAGIC WHERE collection = 'comments'
# MAGIC ORDER BY start_time;