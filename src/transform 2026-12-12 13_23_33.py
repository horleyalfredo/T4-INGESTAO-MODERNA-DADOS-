"""Envelope técnico da Bronze sem transformar os campos de negócio.

O modo canônico do Extended JSON mantém os tipos BSON. Chaves de objetos
são ordenadas somente na representação textual: a ordem dos arrays permanece
intacta. Os metadados de execução não participam do hash do documento.
"""

from hashlib import sha256
from typing import Any, Mapping

from bson import json_util


def canonical_json(value: Any) -> str:
    """Converte um valor BSON para uma representação estável e sem perda de tipo."""
    return json_util.dumps(
        value,
        json_options=json_util.CANONICAL_JSON_OPTIONS,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )


def to_envelope(
    document: Mapping[str, Any],
    run_id: str,
    database: str,
    collection: str,
    source_path: str,
    schema_version: str,
    load_type: str,
) -> dict[str, Any]:
    """Preserva o documento completo e acrescenta sua identidade técnica.

    ``_source_id`` é texto em Extended JSON canônico, inclusive para ObjectId.
    Assim um ObjectId e uma string com o mesmo texto continuam sendo chaves
    distintas. Ausência de ``_id`` ou ``_id=None`` resulta em chave técnica nula,
    preservando o payload para que a etapa de qualidade detecte o problema.

    ``source_path`` deve ser um rótulo lógico, como ``mongodb_curso``. A URI
    autenticada deve permanecer no segredo, nunca nos metadados da Bronze.
    O timestamp e a data de ingestão são acrescentados na publicação em Delta.
    """
    if load_type not in {"full", "incremental"}:
        raise ValueError("O modo de carga deve ser full ou incremental.")
    if not isinstance(source_path, str) or not source_path.strip():
        raise ValueError("Configure source_path como um rótulo lógico da origem.")
    if "://" in source_path or "@" in source_path or "?" in source_path:
        raise ValueError("source_path deve ser um rótulo lógico, sem URI ou credenciais.")

    payload = canonical_json(document)
    source_id = document.get("_id")

    return {
        "_source_id": None if source_id is None else canonical_json(source_id),
        "payload": payload,
        "_payload_hash": sha256(payload.encode("utf-8")).hexdigest(),
        "_ingestion_id": str(run_id),
        "_source_path": "/".join((source_path.rstrip("/"), database, collection)),
        "_load_type": load_type,
        "_schema_version": str(schema_version),
    }
