"""Tabela Delta de controle de execuções e registro de falhas sem credenciais."""

from datetime import datetime, timezone
import re

try:
    from .load import qualified_name
except ImportError:
    from load import qualified_name


_FIELDS = (
    ("_ingestion_id", "string"),
    ("collection", "string"),
    ("load_type", "string"),
    ("watermark_inicial", "string"),
    ("watermark_final", "string"),
    ("qtd_lida_origem", "long"),
    ("qtd_gravada_destino", "long"),
    ("start_time", "timestamp"),
    ("end_time", "timestamp"),
    ("duracao_seg", "double"),
    ("status", "string"),
    ("mensagem_erro", "string"),
    ("database", "string"),
    ("destino", "string"),
    ("extraction_path", "string"),
    ("qtd_esperada_origem", "long"),
    ("qtd_ja_existente_destino", "long"),
    ("qtd_reconciliada_destino", "long"),
    ("qtd_acumulada_destino", "long"),
    ("qtd_ids_unicos_destino", "long"),
    ("perc_chave_nula", "double"),
    ("perc_duplicidade_lote", "double"),
    ("perc_divergencia_contagem", "double"),
    ("qtd_quarentena", "long"),
    ("tentativas_extracao", "integer"),
)


def sanitize_error(error):
    """Remove strings de conexão e valores comuns de credenciais do log."""
    if error is None:
        return None
    message = str(error)
    message = re.sub(
        r"mongodb(?:\+srv)?://[^\s\"'<>]+",
        "[URI_MONGODB_REMOVIDA]", message, flags=re.IGNORECASE,
    )
    message = re.sub(
        r"(?i)\b(password|passwd|pwd|token|secret|authorization)\b(\s*[:=]\s*)[^\s,;]+",
        r"\1\2[REMOVIDO]", message,
    )
    return message[:4000]


def ensure_control_table(spark, config):
    """Cria o log. A tabela de watermark pertence à próxima etapa incremental."""
    table = qualified_name(config["control"]["log_table"])
    sql_types = {"long": "BIGINT", "integer": "INT"}
    columns = ",\n".join(
        f"`{name}` {sql_types.get(kind, kind.upper())}"
        for name, kind in _FIELDS
    )
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} ({columns})
        USING DELTA
        TBLPROPERTIES ('delta.appendOnly' = 'true')
    """)


def _utc(value):
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise TypeError("start_time e end_time devem ser datetime.")
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def write_log(spark, config, record):
    """Insere um registro com schema explícito, inclusive quando há valores None.

    O chamador fornece as colunas obrigatórias em português. Também são
    aceitas as métricas retornadas por load_bronze, mapeadas abaixo. Chamar
    uma vez no finally de cada execução mantém SUCCESS/FAILED/PARTIAL no log.
    """
    from pyspark.sql.types import (
        DoubleType, IntegerType, LongType, StringType,
        StructField, StructType, TimestampType,
    )

    if record.get("status") not in {"SUCCESS", "FAILED", "PARTIAL"}:
        raise ValueError("Status de execução inválido.")
    aliases = {
        "_ingestion_id": "run_id",
        "qtd_lida_origem": "read_count",
        "qtd_gravada_destino": "written_count",
        "qtd_esperada_origem": "source_count",
        "qtd_ja_existente_destino": "already_present_count",
        "qtd_reconciliada_destino": "reconciled_count",
        "qtd_acumulada_destino": "total_rows",
        "qtd_ids_unicos_destino": "total_source_ids",
        "perc_chave_nula": "null_source_id_pct",
        "perc_duplicidade_lote": "duplicate_source_id_pct",
        "perc_divergencia_contagem": "count_divergence_pct",
        "qtd_quarentena": "quarantine_count",
        "tentativas_extracao": "attempts",
        "mensagem_erro": "message",
    }
    values = {
        name: record.get(name, record.get(aliases.get(name)))
        for name, _ in _FIELDS
    }
    values["database"] = values["database"] or config["database"]
    values["start_time"] = _utc(values["start_time"])
    values["end_time"] = _utc(values["end_time"])
    if values["duracao_seg"] is None and values["start_time"] and values["end_time"]:
        values["duracao_seg"] = (
            values["end_time"] - values["start_time"]
        ).total_seconds()
    values["mensagem_erro"] = sanitize_error(values["mensagem_erro"])
    if not values["_ingestion_id"] or not values["collection"]:
        raise ValueError("O log precisa de _ingestion_id e collection.")

    types = {
        "string": StringType, "long": LongType, "integer": IntegerType,
        "timestamp": TimestampType, "double": DoubleType,
    }
    schema = StructType([
        StructField(name, types[kind](), True) for name, kind in _FIELDS
    ])
    # Só um pequeno registro de controle é criado no driver.
    for name, kind in _FIELDS:
        if values[name] is not None and kind in {"long", "integer"}:
            values[name] = int(values[name])
        elif values[name] is not None and kind == "double":
            values[name] = float(values[name])
    ensure_control_table(spark, config)
    row = tuple(values[name] for name, _ in _FIELDS)
    (
        spark.createDataFrame([row], schema).coalesce(1)
        .write.format("delta").mode("append")
        .saveAsTable(config["control"]["log_table"])
    )
