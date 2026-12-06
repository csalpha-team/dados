"""Atestação R6.1: o que alguém afirma ter produzido, e a conferência disso.

O dump nasce fora do CI. A única coisa que liga esses bytes a quem os produziu
é uma afirmação humana; a atestação é essa afirmação escrita num formato que a
máquina sabe recusar.

``SHA256SUMS`` sai no formato do coreutils (``<sha256>  <nome>``) de propósito:
é conferível com ``sha256sum -c SHA256SUMS`` por quem baixa o release, sem
ferramenta nossa e sem ler documentação nenhuma.
"""

from __future__ import annotations

import hashlib
import json
import socket
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

SCHEMA_VERSION = 1
ATTESTATION_NAME = "attestation.json"
SHA256SUMS_NAME = "SHA256SUMS"

_CHUNK = 1024 * 1024


class AttestationError(Exception):
    """A atestação não confere, está incompleta ou não cobre os bytes recebidos."""


def sha256_file(path: Path) -> str:
    """sha256 de um arquivo, lido em blocos — o dump tem ~158 MB."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


@dataclass(frozen=True)
class Asset:
    name: str
    size_bytes: int
    sha256: str

    def to_dict(self) -> dict:
        return {"name": self.name, "size_bytes": self.size_bytes, "sha256": self.sha256}

    @staticmethod
    def from_dict(raw: dict) -> "Asset":
        faltando = {"name", "size_bytes", "sha256"} - set(raw)
        if faltando:
            raise AttestationError(
                f"asset sem campo obrigatório: {', '.join(sorted(faltando))} em {raw!r}"
            )
        return Asset(
            str(raw["name"]), int(raw["size_bytes"]), str(raw["sha256"]).lower()
        )


def build(
    release: str, paths: list[Path], author: str, host: str | None = None
) -> dict:
    """Monta a atestação para ``paths``, calculando o sha256 de cada um."""
    if not paths:
        raise AttestationError("atestação sem assets: nada a afirmar")
    assets = [
        Asset(p.name, p.stat().st_size, sha256_file(p)).to_dict() for p in sorted(paths)
    ]
    return {
        "schema_version": SCHEMA_VERSION,
        "release": release,
        "produced_by": {
            "author": author,
            "host": host or socket.gethostname(),
            "produced_at": datetime.now(timezone.utc)
            .isoformat(timespec="seconds")
            .replace("+00:00", "Z"),
        },
        "assets": assets,
    }


def load(path: Path) -> dict:
    """Lê e valida a forma da atestação (não os bytes — isso é ``verify``)."""
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise AttestationError(
            f"atestação ausente: {path.name} não veio com o release. "
            "R6.1 exige atestação para todo asset produzido fora do CI."
        ) from None
    except json.JSONDecodeError as exc:
        raise AttestationError(f"atestação ilegível ({path.name}): {exc}") from None

    if not isinstance(doc, dict):
        raise AttestationError(
            f"atestação deve ser um objeto JSON, veio {type(doc).__name__}"
        )

    versao = doc.get("schema_version")
    if versao != SCHEMA_VERSION:
        raise AttestationError(
            f"schema_version {versao!r} desconhecida; este leitor entende "
            f"{SCHEMA_VERSION}. Um leitor antigo recusa schema novo em vez de adivinhar."
        )
    for campo in ("release", "produced_by", "assets"):
        if campo not in doc:
            raise AttestationError(f"atestação sem campo obrigatório: {campo}")
    for campo in ("author", "host", "produced_at"):
        if campo not in doc["produced_by"]:
            raise AttestationError(f"atestação sem produced_by.{campo} (R6.1)")
    if not doc["assets"]:
        raise AttestationError("atestação sem assets: nada a conferir")
    return doc


def verify(
    attestation: dict, directory: Path, ignorar: frozenset[str] | set[str] = frozenset()
) -> list[Asset]:
    """Confere o sha256 afirmado contra os bytes em ``directory``.

    Recusa, nesta ordem: asset afirmado que não chegou; sha256 divergente; e
    asset recebido que **ninguém** afirmou — o último fecha a porta de anexar
    bytes a um release sem passar pela atestação.

    ``ignorar`` são os arquivos que o próprio ferramental gera e que portanto
    não são assets atestados. Quem chama diz quais são: o conjunto cresce com
    o ferramental, e deixar essa lista aqui faria ``verify`` recusar um
    artefato novo até alguém lembrar de atualizá-la nos dois lugares.
    """
    afirmados = [Asset.from_dict(a) for a in attestation["assets"]]
    problemas: list[str] = []

    for asset in afirmados:
        caminho = directory / asset.name
        if not caminho.is_file():
            problemas.append(f"{asset.name}: afirmado na atestação, mas não chegou")
            continue
        real = sha256_file(caminho)
        if real != asset.sha256:
            problemas.append(
                f"{asset.name}: sha256 diverge\n"
                f"    afirmado: {asset.sha256}\n"
                f"    recebido: {real}"
            )
            continue
        tamanho = caminho.stat().st_size
        if tamanho != asset.size_bytes:
            problemas.append(
                f"{asset.name}: tamanho diverge — "
                f"afirmado {asset.size_bytes} B, recebido {tamanho} B"
            )

    nomes = {a.name for a in afirmados}
    ignorados = {ATTESTATION_NAME, SHA256SUMS_NAME} | set(ignorar)
    for recebido in sorted(directory.iterdir()):
        if recebido.is_file() and recebido.name not in nomes | ignorados:
            problemas.append(f"{recebido.name}: chegou sem atestação (R6.1)")

    if problemas:
        raise AttestationError(
            "atestação recusada — o release não é publicado:\n  - "
            + "\n  - ".join(problemas)
        )
    return afirmados


def sha256sums(assets: list[Asset]) -> str:
    """``SHA256SUMS`` no formato do coreutils, conferível com ``sha256sum -c``."""
    return "".join(
        f"{a.sha256}  {a.name}\n" for a in sorted(assets, key=lambda a: a.name)
    )
