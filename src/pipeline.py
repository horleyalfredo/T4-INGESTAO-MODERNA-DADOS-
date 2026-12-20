"""Coordenação de cargas full e incrementais com progresso persistido no log.

Uma janela incremental é fixada antes da extração e reutilizada nos retries.
Somente o log SUCCESS publicado após validação pode avançar a watermark.
A view de estado é derivada desse log e não requer uma segunda gravação.
"""

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from pymongo import MongoClient

from .control import ensure_control_table, sanitize_error, write_log
from .extract import ExtractionError, extract_to_landing
from .load import load_bronze, qualified_name
from .state import ensure_state_view, read_watermark
from .watermark import plan_window


def read_config(path):
    """Lê o JSON externo e verifica os campos usados nesta etapa."""
    path = Path(path)
    if not path.is_absolute():
        raise ValueError("Informe o caminho absoluto do arquivo de configuração.")
    with path.open("r", encoding="utf-8-sig") as source:
        config = json.load(source)
    for key in ("database", "source_path", "secret", "landing_path", "control", "defaults", "quality", "collections"):
        if key not in config:
            raise ValueError(f"Campo obrigatório ausente no JSON: {key}.")
    for key in ("catalog", "schema", "key"):
        if not config["secret"].get(key):
            raise ValueError(f"Referência ao segredo incompleta: {key}.")
    qualified_name(config["control"]["log_table"])
    qualified_name(config["control"]["state_table"])
    for key in ("max_null_source_id_pct", "max_duplicate_source_id_pct", "max_count_divergence_pct"):
        value = config["quality"].get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 100:
            raise ValueError(f"{key} deve ser uma porcentagem de 0 a 100.")
    if not config["collections"]:
        raise ValueError("Configure pelo menos uma coleção.")
    names = []
    for item in config["collections"]:
        for key in ("collection", "modo_carga", "campo_watermark", "destino"):
            if key not in item:
                raise ValueError(f"Coleção com configuração incompleta: falta {key}.")
        if item["modo_carga"] not in ("full", "incremental"):
            raise ValueError("modo_carga deve ser full ou incremental.")
        if item["modo_carga"] == "incremental" and not item["campo_watermark"]:
            raise ValueError("Uma coleção incremental precisa de campo_watermark.")
        if item["modo_carga"] == "incremental":
            lookback = item.get("lookback_seconds", config["defaults"].get("lookback_seconds", 300))
            if isinstance(lookback, bool) or not isinstance(lookback, int) or lookback < 0:
                raise ValueError("lookback_seconds deve ser inteiro não negativo.")
        qualified_name(item["destino"])
        options = {**config["defaults"], **item}
        for key, default in (("batch_size", 500), ("max_attempts", 3), ("max_file_size_mb", 32)):
            value = options.get(key, default)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{key} deve ser inteiro positivo.")
        if str(options.get("format", "delta")).lower() != "delta":
            raise ValueError("Esta etapa implementa somente o formato Delta.")
        if options.get("partition_by", ["_ingestion_date"]) != ["_ingestion_date"]:
            raise ValueError("Esta etapa particiona por _ingestion_date.")
        names.append(item["collection"])
    if len(names) != len(set(names)):
        raise ValueError("Cada coleção deve aparecer uma única vez no JSON.")
    return config


def collection_options(config, collection_name):
    """Combina os defaults com as opções específicas de uma coleção."""
    item = next(
        (item for item in config["collections"] if item["collection"] == collection_name),
        None,
    )
    if item is None:
        raise ValueError(f"Coleção não encontrada na configuração: {collection_name}.")
    return {
        **config["defaults"],
        "database": config["database"],
        **item,
    }


class IngestionPipeline:
    """Executa coleções em sequência, com conexão reutilizada e log por execução."""

    def __init__(self, spark, dbutils, config):
        self.spark = spark
        self.dbutils = dbutils
        self.config = config
        self._client = None
        self._mongo_uri = None
        self.spark.conf.set("spark.sql.session.timeZone", "UTC")
        ensure_control_table(spark, config)
        ensure_state_view(spark, config)

    def _get_client(self):
        if self._client is None:
            ref = self.config["secret"]
            self._mongo_uri = self.dbutils.secrets.get(
                catalog=ref["catalog"], schema=ref["schema"], key=ref["key"]
            )
            self._client = MongoClient(
                self._mongo_uri,
                serverSelectionTimeoutMS=5000,
                connectTimeoutMS=5000,
                socketTimeoutMS=20000,
                maxPoolSize=5,
                tz_aware=True,
            )
        return self._client

    def _safe_message(self, error):
        message = str(error)
        if self._mongo_uri:
            message = message.replace(self._mongo_uri, "[URI_OCULTA]")
        # Também cobre uma URI que o driver tenha reformulado numa exceção.
        message = re.sub(r"mongodb(?:\+srv)?://[^\s\"'<>]+", "[URI_OCULTA]", message)
        return sanitize_error(message)

    def run(self, collection_name, *, force_bootstrap=False):
        """Executa o modo do JSON; backfill relê tudo sem regredir a watermark."""
        options = collection_options(self.config, collection_name)

        run_id = str(uuid4())
        started = datetime.now(timezone.utc)
        timer = perf_counter()
        stage = "conexao"
        record = {
            "run_id": run_id,
            "_ingestion_id": run_id,
            "database": options["database"],
            "collection": options["collection"],
            "destino": options["destino"],
            "load_type": options["modo_carga"],
            "source_path": self.config["source_path"],
            "campo_watermark": options["campo_watermark"],
            "is_bootstrap": False,
            "watermark_inicial": None,
            "watermark_final": None,
            "watermark_planejada": None,
            "start_time": started,
        }

        try:
            client = self._get_client()
            stage = "planejamento_watermark"
            previous = (
                read_watermark(self.spark, self.config, options)
                if options["modo_carga"] == "incremental" else None
            )
            record["watermark_inicial"] = previous
            record["watermark_final"] = previous
            window = plan_window(
                client, self.config, options, previous,
                force_bootstrap=force_bootstrap,
            )
            record["watermark_planejada"] = window["watermark_final"]
            record["is_bootstrap"] = window["is_bootstrap"]
            stage = "extracao"
            extraction = extract_to_landing(
                client, self.config, options, run_id, window=window
            )
            record.update({
                "source_count": extraction["source_count"],
                "source_total_count": extraction.get("source_total_count", extraction["source_count"]),
                "read_count": extraction["extracted_count"],
                "attempts": extraction["attempts"],
                "extraction_path": extraction["path"],
            })
            stage = "validacao_e_gravacao"
            result = load_bronze(
                self.spark, self.config, options, extraction, run_id
            )
            record.update(result)
            if result["status"] == "SUCCESS":
                record["watermark_final"] = window["watermark_final"]
            message = result.get("message")
            record["mensagem_erro"] = (
                None if result["status"] == "SUCCESS" else self._safe_message(message or "Falha na validação.")
            )
        except Exception as error:
            if isinstance(error, ExtractionError):
                record.update({
                    "source_count": error.source_count,
                    "source_total_count": getattr(error, "source_total_count", None),
                    "read_count": error.extracted_count,
                    "attempts": error.attempts,
                    "extraction_path": error.path,
                })
            record["status"] = "FAILED"
            record["mensagem_erro"] = f"Etapa {stage}: {self._safe_message(error)}"

        record["end_time"] = datetime.now(timezone.utc)
        record["duracao_seg"] = perf_counter() - timer
        try:
            write_log(self.spark, self.config, record)
        except Exception as error:
            raise RuntimeError(
                f"Execução {run_id}: falha ao gravar o controle. "
                "Verifique as permissões e consulte a Bronze antes de repetir. "
                f"Detalhe: {self._safe_message(error)}"
            ) from None

        if record["status"] != "SUCCESS":
            raise RuntimeError(
                f"Execução {run_id}: {record['status']}. "
                f"{record['mensagem_erro']} Consulte a control_ingestion_log."
            ) from None
        return record

    def close(self):
        if self._client is not None:
            self._client.close()
            self._client = None
        self._mongo_uri = None


# Compatibilidade com eventuais imports da primeira etapa.
FullIngestionPipeline = IngestionPipeline


def run_collections(spark, dbutils, config, collection_names, *, force_bootstrap=False):
    """Executa o modo configurado; force_bootstrap permite backfill incremental."""
    if not collection_names:
        raise ValueError("Informe quais coleções devem ser executadas.")
    for name in collection_names:
        collection_options(config, name)
    pipeline = IngestionPipeline(spark, dbutils, config)
    try:
        return [pipeline.run(name, force_bootstrap=force_bootstrap) for name in collection_names]
    finally:
        pipeline.close()
