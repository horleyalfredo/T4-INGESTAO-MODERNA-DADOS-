# Databricks notebook source
# MAGIC %md
# MAGIC # Preparação e verificação do segredo MongoDB
# MAGIC
# MAGIC Este notebook prepara o catálogo e o schema indicados no JSON, documenta o
# MAGIC cadastro do segredo e verifica sua leitura. Ele pode ser versionado porque
# MAGIC não contém o valor da URI.
# MAGIC
# MAGIC
# MAGIC Referências: [Secrets no Unity Catalog](https://docs.databricks.com/aws/en/security/secrets/unity-catalog-secrets)
# MAGIC e [dbutils.secrets](https://docs.databricks.com/aws/en/dev-tools/databricks-utils/#secrets-utility-dbutilssecrets).

# COMMAND ----------

dbutils.widgets.text(
    "project_root",
    "/Workspace/Users/horleyalfre@gmail.com/trabalho-ingestao-mflix",
    "Pasta do projeto no Workspace",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Ler a referência ao segredo
# MAGIC
# MAGIC O JSON contém somente `catalog`, `schema` e `key`. A senha e a URI completa
# MAGIC são cadastradas no gerenciador de segredos, na etapa 3.

# COMMAND ----------

import json
from pathlib import Path

project_root_text = dbutils.widgets.get("project_root").strip()
if not project_root_text:
    raise ValueError("Preencha project_root com a pasta do projeto no Workspace.")

project_root = Path(project_root_text)
if not project_root.is_absolute():
    raise ValueError("O caminho de project_root deve ser absoluto.")

config_path = project_root / "config" / "collections.example.json"
if not config_path.is_file():
    raise FileNotFoundError(
        "Configuração não encontrada. Confira project_root e a pasta config."
    )

config = json.loads(config_path.read_text(encoding="utf-8-sig"))
secret_config = config.get("secret")
required_keys = {"catalog", "schema", "key"}
if not isinstance(secret_config, dict) or set(secret_config) != required_keys:
    raise ValueError(
        "No JSON, secret deve conter somente catalog, schema e key."
    )
if any(
    not isinstance(secret_config[name], str) or not secret_config[name].strip()
    for name in required_keys
):
    raise ValueError("Preencha catalog, schema e key com nomes não vazios.")

secret_ref = {name: secret_config[name].strip() for name in required_keys}
print("Referência ao segredo conferida no arquivo de configuração.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Preparar o catálogo e o schema
# MAGIC
# MAGIC A célula usa `IF NOT EXISTS`: objetos já existentes são preservados.
# MAGIC É necessário ter permissão para criar objetos que ainda não existem.
# MAGIC O notebook `01_setup_ambiente` prepara o restante do ambiente de ingestão.

# COMMAND ----------

def quote_identifier(value):
    return "`" + value.replace("`", "``") + "`"


catalog_sql = quote_identifier(secret_ref["catalog"])
schema_sql = quote_identifier(secret_ref["schema"])

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog_sql}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_sql}.{schema_sql}")
print("Catálogo e schema preparados.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Cadastrar o valor pela interface, se necessário
# MAGIC
# MAGIC Para a configuração deste projeto:
# MAGIC
# MAGIC 1. Abra **Catalog** na barra lateral do Databricks.
# MAGIC 2. Entre em **t4_ingestao → segredos_ingestao**.
# MAGIC 3. Se `mongo_uri` já existe e está funcionando, siga para a etapa 4.
# MAGIC 4. Caso contrário, escolha **Create → Secret**.
# MAGIC 5. Em **Name**, informe `mongo_uri`; em **Value**, informe a URI completa
# MAGIC    recebida para a atividade. Clique em **Create**.
# MAGIC
# MAGIC Se você alterou o JSON, use os nomes de `catalog`, `schema` e `key` definidos
# MAGIC nele. Não cole a URI em uma célula, widget ou arquivo do repositório.
# MAGIC Para ler o valor, a conta deve ser proprietária do segredo ou ter a
# MAGIC permissão `READ SECRET`, além do acesso ao catálogo e ao schema.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Verificar a leitura sem exibir a URI
# MAGIC
# MAGIC O teste abaixo apenas recupera o segredo e confere seu formato inicial.
# MAGIC Ele não testa a conexão com o MongoDB. Essa conferência fica no notebook
# MAGIC `02_exploracao`.

# COMMAND ----------

def verificar_segredo_mongodb(reference):
    try:
        uri = dbutils.secrets.get(**reference)
    except Exception:
        raise RuntimeError(
            "Não foi possível ler o segredo. Confira os nomes em secret no JSON, "
            "o cadastro no Catalog e a permissão de leitura. "
            "Após corrigir, execute novamente somente esta célula."
        ) from None

    if not isinstance(uri, str) or not uri.strip():
        raise ValueError("O segredo existe, mas seu valor está vazio.")
    if not uri.startswith(("mongodb://", "mongodb+srv://")):
        raise ValueError(
            "O valor cadastrado deve começar com mongodb:// ou mongodb+srv://. "
            "Confira o valor pela interface de segredos."
        )


verificar_segredo_mongodb(secret_ref)
print("Segredo carregado com sucesso. O valor não foi exibido.")
