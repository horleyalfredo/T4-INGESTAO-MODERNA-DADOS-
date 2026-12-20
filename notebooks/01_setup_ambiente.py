# Databricks notebook source
# MAGIC %md
# MAGIC # Criação dos catálogos
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS t4_ingestao
# MAGIC COMMENT 'Projeto final de ingestão moderna de dados';

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG t4_ingestao;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS landing
# MAGIC COMMENT 'Arquivos extraídos do MongoDB';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS bronze
# MAGIC COMMENT 'Dados brutos e tabelas de controle';
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS landing.landing_mflix
# MAGIC COMMENT 'Arquivos intermediários da ingestão';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN t4_ingestao;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN t4_ingestao.landing;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS t4_ingestao.segredos_ingestao;