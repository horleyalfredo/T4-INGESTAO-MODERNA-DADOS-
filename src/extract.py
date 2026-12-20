"""Extração full ou incremental do MongoDB para JSONL no Volume da Landing.

Somente um documento é convertido por vez; o cursor controla o lote de rede.
Cada tentativa usa uma pasta nova. Arquivos de uma leitura interrompida não
são entregues à publicação da Bronze e ficam disponíveis para diagnóstico.
"""

import json
import math
import time
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from typing import Any, BinaryIO
from uuid import uuid4

from pymongo.errors import ConnectionFailure, PyMongoError

from .transform import to_envelope
from .watermark import document_field


class ExtractionError(RuntimeError):
    """Erro seguro para registrar no log sem reproduzir a URI da conexão."""

    def __init__(
        self,
        message: str,
        *,
        source_count: int = 0,
        source_total_count: int = 0,
        extracted_count: int = 0,
        attempts: int = 0,
        path: str | None = None,
        error_type: str | None = None,
    ) -> None:
        super().__init__(message)
        self.source_count = source_count
        self.source_total_count = source_total_count
        self.extracted_count = extracted_count
        self.attempts = attempts
        self.path = path
        self.error_type = error_type


def _path_component(value: Any, field_name: str) -> str:
    """Impede que um nome de configuração escape da pasta da execução."""
    if (
        not isinstance(value, str)
        or not value
        or value in {".", ".."}
        or any(character in value for character in ("/", "\\", "\x00", ":"))
    ):
        raise ValueError(f"Nome inválido no parâmetro {field_name}.")
    return value


def _positive_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"O parâmetro {field_name} deve ser inteiro positivo.")
    return value


class _JsonlWriter:
    """Rotaciona arquivos sem acumular uma lista de documentos em memória."""

    def __init__(self, folder: Path, target_bytes: int) -> None:
        self.folder = folder
        self.target_bytes = target_bytes
        self.files: list[str] = []
        self.handle: BinaryIO | None = None
        self.size = 0

    def write(self, envelope: dict[str, Any]) -> None:
        line = (
            json.dumps(
                envelope,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            )
            + "\n"
        ).encode("utf-8")

        if self.handle is None or (
            self.size > 0 and self.size + len(line) > self.target_bytes
        ):
            self.close()
            filename = self.folder / f"part-{len(self.files):05d}.jsonl"
            self.handle = filename.open("xb")
            self.files.append(str(filename))
            self.size = 0

        # Um único documento maior que o alvo fica inteiro em um arquivo.
        # max_file_size_mb é alvo de rotação, não um motivo para descartar dados.
        self.handle.write(line)
        self.size += len(line)

    def close(self) -> None:
        if self.handle is not None:
            handle = self.handle
            self.handle = None
            handle.close()


def extract_to_landing(
    client: Any,
    config: dict[str, Any],
    collection_config: dict[str, Any],
    run_id: str,
    *,
    window: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Extrai uma coleção, usando o mesmo código para todos os modos e coleções.

    As opções da coleção prevalecem sobre ``defaults``. O cliente é criado e
    fechado pelo chamador, possibilitando reutilização de seu pool de conexões.
    Uma carga incremental exige o plano de janela recebido em ``window``.
    Seus limites são fixos e não são recalculados ao repetir uma leitura.

    ``source_count`` e ``extracted_count`` devem ser reconciliados na carga.
    No incremental, ``source_total_count`` conta o universo acumulado elegível
    até o limite superior fixo, recebido em ``window['cumulative_query']``.
    Sem snapshot MongoDB, alterações simultâneas na origem podem divergir entre
    a contagem e a leitura. Nenhum dado é publicado nesta função.
    """
    options = {**config.get("defaults", {}), **collection_config}
    mode = options.get("modo_carga")
    if mode not in {"full", "incremental"}:
        raise ValueError("modo_carga deve ser full ou incremental.")
    if mode == "incremental":
        if window is None or not isinstance(window.get("query"), dict):
            raise ValueError("A carga incremental exige uma janela previamente planejada.")
        if not isinstance(window.get("cumulative_query"), dict):
            raise ValueError("A janela incremental precisa definir cumulative_query.")
        watermark_field = options.get("campo_watermark")
        # Valida o caminho sem depender de um documento real da origem.
        document_field({}, watermark_field)
    else:
        if window is not None and window.get("query"):
            raise ValueError("Uma carga full deve usar consulta vazia.")
        watermark_field = None
    query = deepcopy(window["query"]) if window is not None else {}
    cumulative_query = (
        deepcopy(window["cumulative_query"])
        if window is not None and mode == "incremental"
        else {}
    )
    window = window or {
        "watermark_initial": None, "watermark_final": None,
        "is_bootstrap": False,
    }

    database = _path_component(
        options.get("database", config.get("database")), "database"
    )
    collection_name = _path_component(options.get("collection"), "collection")
    run_component = _path_component(run_id, "run_id")
    batch_size = _positive_int(options.get("batch_size", 500), "batch_size")
    max_attempts = _positive_int(options.get("max_attempts", 3), "max_attempts")
    max_file_size_mb = _positive_int(
        options.get("max_file_size_mb", 32), "max_file_size_mb"
    )
    backoff = options.get("backoff_seconds", 2)
    if (
        isinstance(backoff, bool)
        or not isinstance(backoff, (int, float))
        or not math.isfinite(backoff)
        or backoff < 0
    ):
        raise ValueError("backoff_seconds deve ser um número não negativo.")

    landing_root = Path(config["landing_path"])
    if not landing_root.is_absolute() or not landing_root.is_dir():
        raise ValueError("O Volume informado em landing_path precisa existir.")

    run_folder = landing_root / database / collection_name / run_component
    database_handle = client[database]

    for attempt in range(1, max_attempts + 1):
        source_count = 0
        source_total_count = 0
        extracted_count = 0
        cursor = None
        writer = None
        attempt_folder = run_folder / f"attempt-{attempt:02d}-{uuid4()}"

        try:
            if collection_name not in database_handle.list_collection_names():
                raise ValueError("A coleção configurada não existe na origem.")

            source = database_handle[collection_name]
            source_count = source.count_documents(query)
            source_total_count = (
                source_count
                if mode == "full" or query == cumulative_query
                else source.count_documents(cumulative_query)
            )
            attempt_folder.mkdir(parents=True, exist_ok=False)
            writer = _JsonlWriter(attempt_folder, max_file_size_mb * 1024 * 1024)
            cursor = source.find(query).batch_size(batch_size)

            for document in cursor:
                envelope = to_envelope(
                    document=document,
                    run_id=run_id,
                    database=database,
                    collection=collection_name,
                    source_path=config["source_path"],
                    schema_version=config.get("schema_version", "1.0"),
                    load_type=mode,
                )
                if mode == "incremental":
                    value = document_field(document, watermark_field)
                    envelope["_watermark_error"] = (
                        None if isinstance(value, datetime)
                        else f"{watermark_field} deve conter uma data BSON escalar"
                    )
                writer.write(envelope)
                extracted_count += 1

            writer.close()

            return {
                "path": str(attempt_folder),
                "files": writer.files,
                "source_count": source_count,
                "source_total_count": source_total_count,
                "extracted_count": extracted_count,
                "attempts": attempt,
                "watermark_initial": window.get("watermark_initial"),
                "watermark_final": window.get("watermark_final"),
                "is_bootstrap": bool(window.get("is_bootstrap", False)),
            }

        except ConnectionFailure as error:
            if attempt == max_attempts:
                raise ExtractionError(
                    f"Falha de rede na extração após {attempt} tentativa(s).",
                    source_count=source_count,
                    source_total_count=source_total_count,
                    extracted_count=extracted_count,
                    attempts=attempt,
                    path=str(attempt_folder),
                    error_type=type(error).__name__,
                ) from None
            # A próxima tentativa relê a coleção em outra pasta; nenhum arquivo
            # parcial da tentativa anterior será considerado pelo carregamento.

        except Exception as error:
            # Uma falha de autenticação, configuração ou escrita não melhora
            # repetindo a leitura. Preservamos contagens, sem propagar a URI.
            raise ExtractionError(
                f"Extração interrompida ({type(error).__name__}).",
                source_count=source_count,
                source_total_count=source_total_count,
                extracted_count=extracted_count,
                attempts=attempt,
                path=str(attempt_folder),
                error_type=type(error).__name__,
            ) from None

        finally:
            if writer is not None:
                try:
                    writer.close()
                except OSError:
                    # A falha principal já interrompeu a extração. O fechamento
                    # explícito no caminho de sucesso é validado dentro do try.
                    pass
            if cursor is not None:
                try:
                    cursor.close()
                except PyMongoError:
                    # Falha ao liberar cursor não deve mascarar a causa original.
                    pass

        # Liberamos arquivo e cursor antes de esperar por uma nova tentativa.
        time.sleep(backoff * (2 ** (attempt - 1)))

    raise AssertionError("Fluxo de tentativas terminou sem resultado.")
