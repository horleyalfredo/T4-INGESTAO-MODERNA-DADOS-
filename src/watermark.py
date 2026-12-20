"""Planeja uma janela incremental fixa com datas BSON escalares.

A consulta usa ``$expr/$type`` para distinguir uma data escalar de arrays que
contenham datas. Documentos sem uma data válida também são buscados para que
possam ser preservados em quarentena, em vez de desaparecerem do incremento.
"""

from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
import math
import time

from pymongo.errors import ConnectionFailure


def normalize_watermark(value):
    """Normaliza datetime para UTC e para a precisão de milissegundos do BSON."""
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise ValueError("A watermark persistida precisa ser datetime ou None.")
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.replace(microsecond=(value.microsecond // 1000) * 1000)


def _field_name(value):
    if (
        not isinstance(value, str)
        or not value
        or "\x00" in value
        or any(not part or part.startswith("$") for part in value.split("."))
    ):
        raise ValueError("campo_watermark deve ser um nome de campo MongoDB válido.")
    return value


def document_field(document, field):
    """Lê um campo simples ou aninhado sem interpretar arrays como datas."""
    current = document
    for part in _field_name(field).split("."):
        if not isinstance(current, Mapping) or part not in current:
            return None
        current = current[part]
    return current


def _retry_options(options):
    attempts = options.get("max_attempts", 3)
    backoff = options.get("backoff_seconds", 2)
    if isinstance(attempts, bool) or not isinstance(attempts, int) or attempts < 1:
        raise ValueError("max_attempts deve ser inteiro positivo.")
    if (
        isinstance(backoff, bool)
        or not isinstance(backoff, (int, float))
        or not math.isfinite(backoff)
        or backoff < 0
    ):
        raise ValueError("backoff_seconds deve ser um número não negativo.")
    return attempts, backoff


def plan_window(
    client,
    config,
    collection_config,
    previous_watermark,
    force_bootstrap=False,
):
    """Captura o limite superior uma vez; não recalcula a janela no retry de leitura.

    Na primeira execução (ou em um backfill explícito), a leitura cobre todo
    o universo elegível até o limite superior capturado, sem limite inferior.
    Nas seguintes, a janela é inclusiva e começa em
    ``watermark_anterior - lookback_seconds``. A deduplicação no Delta torna
    segura essa releitura. A janela também inclui documentos com data inválida.

    ``cumulative_query`` cobre o universo elegível acumulado até esse mesmo
    limite superior. Assim, documentos com datas maiores, que chegaram depois
    do planejamento, ficam para a próxima execução e não provocam uma falsa
    divergência na reconciliação acumulada desta execução.

    O plano não grava estado. O chamador só torna o marcador final elegível
    para a próxima execução depois que gravação, validação e log tiverem sucesso.
    """
    options = {**config.get("defaults", {}), **collection_config}
    mode = options.get("modo_carga")
    if mode == "full":
        return {
            "query": {},
            "cumulative_query": {},
            "watermark_initial": None,
            "watermark_final": None,
            "is_bootstrap": False,
            "invalid_date_query": {},
        }
    if mode != "incremental":
        raise ValueError("modo_carga deve ser full ou incremental.")
    if not isinstance(force_bootstrap, bool):
        raise ValueError("force_bootstrap deve ser booleano.")

    field = _field_name(options.get("campo_watermark"))
    previous = normalize_watermark(previous_watermark)
    lookback = options.get("lookback_seconds", 300)
    if (
        isinstance(lookback, bool)
        or not isinstance(lookback, (int, float))
        or not math.isfinite(lookback)
        or lookback < 0
    ):
        raise ValueError("lookback_seconds deve ser um número não negativo.")
    max_attempts, backoff = _retry_options(options)
    database = options.get("database", config.get("database"))
    source = client[database][options["collection"]]

    scalar_type = {"$type": f"${field}"}
    valid_date = {"$expr": {"$eq": [scalar_type, "date"]}}
    invalid_date = {"$expr": {"$ne": [scalar_type, "date"]}}

    observed = None
    for attempt in range(1, max_attempts + 1):
        try:
            latest = source.find_one(
                valid_date,
                projection={"_id": 0, field: 1},
                sort=[(field, -1)],
            )
            if latest is not None:
                value = document_field(latest, field)
                if not isinstance(value, datetime):
                    raise ValueError("A origem retornou uma watermark com tipo inesperado.")
                observed = normalize_watermark(value)
            break
        except ConnectionFailure as error:
            if attempt == max_attempts:
                raise RuntimeError(
                    "Falha de rede ao planejar a janela incremental "
                    f"após {attempt} tentativa(s), tipo {type(error).__name__}."
                ) from None
            time.sleep(backoff * (2 ** (attempt - 1)))

    candidates = [value for value in (previous, observed) if value is not None]
    final = max(candidates) if candidates else None
    bootstrap = previous is None or force_bootstrap

    if final is None:
        # Não existiam datas válidas quando planejamos. Novos documentos com
        # datas válidas ficam para a próxima janela; inválidos são preservados.
        cumulative_query = invalid_date
    else:
        cumulative_query = {
            "$or": [
                {"$and": [valid_date, {field: {"$lte": final}}]},
                invalid_date,
            ]
        }

    if bootstrap:
        query = cumulative_query
    else:
        try:
            lower = previous - timedelta(seconds=lookback)
        except OverflowError:
            lower = datetime.min.replace(tzinfo=timezone.utc)
        query = {
            "$or": [
                {
                    "$and": [
                        valid_date,
                        {field: {"$gte": lower, "$lte": final}},
                    ]
                },
                invalid_date,
            ]
        }

    return {
        "query": query,
        "cumulative_query": cumulative_query,
        "watermark_initial": previous,
        "watermark_final": final,
        "is_bootstrap": bootstrap,
        "invalid_date_query": invalid_date,
    }
