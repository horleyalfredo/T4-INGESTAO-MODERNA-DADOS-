"""Watermark persistente derivada exclusivamente dos SUCCESS do log Delta.

A view não contém um segundo estado a atualizar: a gravação do registro
SUCCESS, após a Bronze ser validada, é o commit de progresso. Se a gravação
do log falhar, a próxima execução relê a janela e o MERGE de inserção evita
cópias das versões que eventualmente já chegaram ao destino.

O runner executa coleções sequencialmente. A ordenação pela maior watermark
evita regressão do marcador; ela não substitui a coordenação de execuções
simultâneas nem um snapshot transacional da origem.
"""

from datetime import datetime, timezone

from .load import qualified_name


def ensure_state_view(spark, config):
    """Cria a view de progresso sem substituir uma tabela materializada.

    O chamador deve executar ensure_control_table antes, para garantir a
    presença das novas colunas nullable no log já existente.
    """
    state_name = config["control"]["state_table"]
    state_sql = qualified_name(state_name)
    log_sql = qualified_name(config["control"]["log_table"])

    if spark.catalog.tableExists(state_name):
        obj = spark.catalog.getTable(state_name)
        if str(obj.tableType).upper() != "VIEW":
            raise ValueError(
                "control.state_table já existe como tabela. Esta versão usa "
                "uma view de progresso sobre o log. Preserve a tabela existente "
                "e configure outro nome para state_table antes de executar."
            )

    spark.sql(f"""
        CREATE OR REPLACE VIEW {state_sql} AS
        SELECT
            `source_path`,
            `database`,
            `collection`,
            `destino`,
            `campo_watermark`,
            `watermark`,
            `_ingestion_id`,
            `end_time` AS `last_success_at`
        FROM (
            SELECT
                `source_path`, `database`, `collection`, `destino`,
                `campo_watermark`, `_ingestion_id`, `end_time`,
                TRY_CAST(`watermark_final` AS TIMESTAMP) AS `watermark`
            FROM {log_sql}
            WHERE `status` = 'SUCCESS'
              AND `load_type` = 'incremental'
              AND `watermark_final` IS NOT NULL
        ) AS `successful_runs`
        WHERE `watermark` IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY
                `source_path`, `database`, `collection`, `destino`, `campo_watermark`
            ORDER BY
                `watermark` DESC, `end_time` DESC, `_ingestion_id` DESC
        ) = 1
    """)


def read_watermark(spark, config, collection_config):
    """Lê um único marcador UTC da view para a identidade completa da fonte.

    A comparação de valores é feita por expressões de DataFrame, evitando
    interpolar banco, coleção ou origem em uma cláusula SQL textual.
    A única linha trazida ao driver é um pequeno registro de controle.
    """
    if collection_config["modo_carga"] != "incremental":
        return None
    field = collection_config.get("campo_watermark")
    if not field:
        raise ValueError("Uma coleção incremental precisa de campo_watermark.")

    from pyspark.sql import functions as F

    keys = {
        "source_path": config["source_path"],
        "database": collection_config.get("database", config["database"]),
        "collection": collection_config["collection"],
        "destino": collection_config["destino"],
        "campo_watermark": field,
    }
    state_name = config["control"]["state_table"]
    qualified_name(state_name)
    dataframe = spark.table(state_name)
    for name, value in keys.items():
        dataframe = dataframe.filter(F.col(name) == F.lit(value))
    row = dataframe.select("watermark").first()
    if row is None or row["watermark"] is None:
        return None
    marker = row["watermark"]
    if not isinstance(marker, datetime):
        raise TypeError("A view de estado retornou uma watermark que não é timestamp.")
    if marker.tzinfo is None:
        return marker.replace(tzinfo=timezone.utc)
    return marker.astimezone(timezone.utc)
