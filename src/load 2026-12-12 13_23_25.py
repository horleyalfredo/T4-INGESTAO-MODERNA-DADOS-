"""Publica uma extração completa em Delta, preservando versões da Bronze.

Este módulo usa apenas DataFrames/SQL compatíveis com Spark Connect. As
operações ``count`` retornam escalares, nunca documentos ao driver. O destino
guarda versões distintas observadas, não um histórico completo de eventos CDC.
"""

from datetime import datetime, timezone
from math import ceil
from pathlib import Path
import re
from uuid import uuid4


_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_COLUMNS = (
    "_source_id", "payload", "_payload_hash", "_ingestion_id",
    "_source_path", "_load_type", "_schema_version",
    "_ingestion_timestamp", "_ingestion_date", "_rescued_data",
    "_quarantine_reason", "_quarantined_at",
)


def qualified_name(name):
    """Valida e protege o nome catalog.schema.table usado nas consultas SQL."""
    parts = name.split(".")
    if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(p) for p in parts):
        raise ValueError("O destino deve usar catalog.schema.table, com letras, números e _. ")
    return ".".join(f"`{p}`" for p in parts)


def _schema():
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType([
        StructField(name, StringType(), True)
        for name in (
            "_source_id", "payload", "_payload_hash", "_ingestion_id",
            "_source_path", "_load_type", "_schema_version", "_rescued_data",
        )
    ])


def _ensure_table(spark, table_name):
    target = qualified_name(table_name)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target} (
            _source_id STRING,
            payload STRING,
            _payload_hash STRING,
            _ingestion_id STRING,
            _source_path STRING,
            _load_type STRING,
            _schema_version STRING,
            _ingestion_timestamp TIMESTAMP,
            _ingestion_date DATE,
            _rescued_data STRING,
            _quarantine_reason STRING,
            _quarantined_at TIMESTAMP
        ) USING DELTA
        PARTITIONED BY (_ingestion_date)
        TBLPROPERTIES ('delta.appendOnly' = 'true')
    """)


def _merge_insert_only(spark, dataframe, table_name, quarantine=False):
    """Uma única publicação por tabela; nunca atualiza ou remove versões."""
    view = f"stg_ingestion_{uuid4().hex}"
    dataframe.select(*_COLUMNS).createOrReplaceTempView(view)
    source_id_match = (
        "t._source_id <=> s._source_id"
        if quarantine else "t._source_id = s._source_id"
    )
    reason_match = (
        " AND t._quarantine_reason <=> s._quarantine_reason"
        if quarantine else ""
    )
    try:
        spark.sql(f"""
            MERGE INTO {qualified_name(table_name)} AS t
            USING `{view}` AS s
            ON {source_id_match}
               AND t._payload_hash = s._payload_hash
               {reason_match}
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView(view)


def _percentage(numerator, denominator):
    return 100.0 * numerator / denominator if denominator else 0.0


def _totals(spark, destination):
    df = spark.table(destination)
    return {
        "total_rows": df.count(),
        "total_source_ids": df.select("_source_id").distinct().count(),
    }


def load_bronze(spark, config, collection_config, extraction, run_id):
    """Valida a Landing e insere versões inéditas no destino configurado.

    ``run_id`` deve ser um UUID novo por execução/coleção. Coleções vazias
    criam a tabela e produzem uma execução SUCCESS de zero registros.
    Registros inválidos vão para ``<destino>_quarantine`` com o payload e
    motivo. Quando um limiar é ultrapassado, a Bronze não recebe esse lote.

    A origem deve ficar estável durante a demonstração FULL: count_documents
    e o cursor não formam um snapshot transacional do MongoDB.
    """
    from pyspark.sql import functions as F

    destination = collection_config["destino"]
    qualified_name(destination)
    quarantine_table = f"{destination}_quarantine"
    defaults = {**config.get("defaults", {}), **collection_config}
    if defaults.get("format", "delta").lower() != "delta":
        raise ValueError("Esta etapa implementa somente o formato Delta.")
    if defaults.get("partition_by", ["_ingestion_date"]) != ["_ingestion_date"]:
        raise ValueError("Esta etapa usa partição por _ingestion_date.")
    if collection_config["modo_carga"] != "full":
        raise NotImplementedError("Esta etapa publica somente cargas full.")

    source_count = int(extraction["source_count"])
    extracted_count = int(extraction["extracted_count"])
    result = {
        "status": "SUCCESS",
        "source_count": source_count,
        "read_count": extracted_count,
        "written_count": 0,
        "already_present_count": 0,
        "reconciled_count": 0,
        "total_rows": 0,
        "total_source_ids": 0,
        "null_source_id_pct": 0.0,
        "duplicate_source_id_pct": 0.0,
        "count_divergence_pct": 0.0,
        "quarantine_count": 0,
        "quarantine_table": quarantine_table,
        "message": None,
    }
    _ensure_table(spark, destination)
    _ensure_table(spark, quarantine_table)

    files = extraction["files"]
    if not files:
        result.update(_totals(spark, destination))
        if source_count or extracted_count:
            result.update(
                status="FAILED", count_divergence_pct=100.0,
                message="A extração declarou documentos, mas não produziu arquivos completos.",
            )
        return result

    now = datetime.now(timezone.utc)
    dataframe = (
        spark.read.schema(_schema())
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_rescued_data")
        .json(files)
        .withColumn("_ingestion_id", F.lit(run_id))
        .withColumn(
            "_source_path",
            F.coalesce(
                F.col("_source_path"),
                F.lit(
                    f"{config['source_path']}/{config['database']}/"
                    f"{collection_config['collection']}"
                ),
            ),
        )
        .withColumn("_load_type", F.lit(collection_config["modo_carga"]))
        .withColumn(
            "_schema_version",
            F.coalesce(F.col("_schema_version"), F.lit(config.get("schema_version", "1.0"))),
        )
        .withColumn("_ingestion_timestamp", F.lit(now).cast("timestamp"))
        .withColumn("_ingestion_date", F.lit(now.date()).cast("date"))
        .withColumn("_quarantined_at", F.lit(None).cast("timestamp"))
    )
    # Um envelope malformado continua recuperável na coluna _rescued_data.
    dataframe = dataframe.withColumn(
        "_payload_hash",
        F.coalesce(
            F.col("_payload_hash"),
            F.sha2(F.coalesce("payload", "_rescued_data", F.lit("")), 256),
        ),
    )
    row_count = dataframe.count()
    null_condition = (
        F.col("_source_id").isNull()
        | (F.length(F.trim(F.col("_source_id"))) == 0)
    )
    null_count = dataframe.filter(null_condition).count()
    duplicates = (
        dataframe.filter(~null_condition)
        .groupBy("_source_id").count()
        .filter(F.col("count") > 1)
    )
    # Só uma linha agregada é trazida ao driver; nunca a coleção de origem.
    duplicate_excess = (
        duplicates.select(
            F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("extra")
        ).first()["extra"]
    )
    duplicate_keys = duplicates.select("_source_id").withColumn(
        "_duplicated_in_batch", F.lit(True)
    )
    dataframe = dataframe.join(duplicate_keys, "_source_id", "left")
    dataframe = dataframe.withColumn(
        "_quarantine_reason",
        F.concat_ws(
            "; ",
            F.when(null_condition, F.lit("_source_id ausente ou vazio")),
            F.when(F.col("payload").isNull(), F.lit("payload ausente")),
            F.when(F.col("_rescued_data").isNotNull(), F.lit("envelope JSON inválido")),
            F.when(F.col("_duplicated_in_batch"), F.lit("_source_id repetido no lote")),
        ),
    ).drop("_duplicated_in_batch")
    invalid = (
        dataframe.filter(F.col("_quarantine_reason") != "")
        .withColumn("_quarantined_at", F.lit(now).cast("timestamp"))
    )
    quarantine_count = invalid.count()
    if quarantine_count:
        quarantine_versions = invalid.dropDuplicates(
            ["_source_id", "_payload_hash", "_quarantine_reason"]
        ).coalesce(1)
        _merge_insert_only(
            spark, quarantine_versions, quarantine_table, quarantine=True
        )

    count_delta = max(
        abs(source_count - extracted_count),
        abs(extracted_count - row_count),
    )
    divergence_pct = _percentage(count_delta, max(source_count, extracted_count, row_count, 1))
    result.update(
        read_count=row_count,
        null_source_id_pct=_percentage(null_count, row_count),
        duplicate_source_id_pct=_percentage(duplicate_excess, row_count),
        count_divergence_pct=divergence_pct,
        quarantine_count=quarantine_count,
    )
    quality = config["quality"]
    breaches = []
    if result["null_source_id_pct"] > quality["max_null_source_id_pct"]:
        breaches.append("chaves nulas")
    if result["duplicate_source_id_pct"] > quality["max_duplicate_source_id_pct"]:
        breaches.append("chaves repetidas")
    if divergence_pct > quality["max_count_divergence_pct"]:
        breaches.append("divergência de contagem")
    invalid_envelope_count = dataframe.filter(
        F.col("payload").isNull() | F.col("_rescued_data").isNotNull()
    ).count()
    # Os limiares configurados cobrem chaves/contagem. JSON ilegível sempre
    # exige revisão; o arquivo original e a coluna rescue ficam preservados.
    if invalid_envelope_count:
        breaches.append("envelope inválido preservado em quarentena")
    if source_count != extracted_count or extracted_count != row_count:
        result.update(status="FAILED")
    elif breaches:
        result.update(status="PARTIAL")
    if result["status"] != "SUCCESS":
        result.update(_totals(spark, destination))
        result["message"] = (
            "Lote não publicado na Bronze: " + ", ".join(breaches or ["contagem inconsistente"])
            + ". Os arquivos completos permanecem na Landing."
        )
        return result

    valid = (
        dataframe.filter(F.col("_quarantine_reason") == "")
        .withColumn("_quarantine_reason", F.lit(None).cast("string"))
        .select(*_COLUMNS)
        .dropDuplicates(["_source_id", "_payload_hash"])
    )
    expected_keys = valid.select("_source_id", "_payload_hash")
    expected_count = expected_keys.count()
    before_keys = spark.table(destination).select("_source_id", "_payload_hash").distinct()
    already_present = expected_keys.join(
        before_keys, ["_source_id", "_payload_hash"], "inner"
    ).count()

    # Controla os arquivos de saída pelo volume de entrada, sem usar RDD APIs.
    total_bytes = sum(Path(path).stat().st_size for path in files)
    target_bytes = max(1, int(float(defaults.get("max_file_size_mb", 32)) * 1024 * 1024))
    partitions = max(1, ceil(total_bytes / target_bytes))
    if expected_count:
        _merge_insert_only(spark, valid.repartition(partitions), destination)

    after = spark.table(destination)
    after_keys = after.select("_source_id", "_payload_hash").distinct()
    reconciled_count = expected_keys.join(
        after_keys, ["_source_id", "_payload_hash"], "inner"
    ).count()
    written_count = after.filter(F.col("_ingestion_id") == run_id).count()
    result.update(
        written_count=written_count,
        already_present_count=already_present,
        reconciled_count=reconciled_count,
        **_totals(spark, destination),
    )
    if reconciled_count != expected_count or written_count + already_present != expected_count:
        result.update(
            status="PARTIAL",
            count_divergence_pct=_percentage(
                max(abs(expected_count - reconciled_count),
                    abs(expected_count - written_count - already_present)),
                max(expected_count, 1),
            ),
            message="Reconciliação após a publicação encontrou uma divergência; revisar o log e a Landing.",
        )
    elif quarantine_count:
        result.update(
            status="PARTIAL",
            message=(
                "Registros válidos publicados; registros com problemas de chave "
                "dentro dos limiares configurados foram preservados em quarentena."
            ),
        )
    return result
