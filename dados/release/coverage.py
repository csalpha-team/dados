"""Manifesto de cobertura (dados#38): o que um release contém, sem baixá-lo.

Duas naturezas, e **misturá-las é o erro a evitar**:

tabela
    série temporal. O que importa é a *extensão*: ``ano_min``, ``ano_max`` e o
    número de observações.
documento
    arquivo que não é série. O que importa é a *identidade*: nome e sha256.

O manifesto **descreve, não julga**. Nenhuma comparação com o release anterior
entra aqui: a §8 do épico removeu essa classe inteira, porque o universo de um
release pode diferir legitimamente do anterior. "``min(ano)`` não sobe" e
"contagem de linhas não cai" são afirmações falsas sobre dados revistos pelo
IBGE — e um portão que mente é pior do que portão nenhum.

A cobertura é lida **dos próprios zips**, não do Postgres. É o que permite
conferir um release já publicado sem ter o banco carregado — e é o que torna o
critério de aceite de #38 verificável: o manifesto bate com o conteúdo real dos
arquivos, não com outra cópia do manifesto.
"""

from __future__ import annotations

import csv
import io
import json
import re
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from dados.release.attestation import sha256_file

SCHEMA_VERSION = 1
COVERAGE_NAME = "coverage.json"

#: Chave de ano numa série aninhada. Casa 1900–2099; o acervo começa em 1974.
_ANO = re.compile(r"^(19|20)\d{2}$")

#: Extensões lidas como série. O resto é documento.
_SERIE_SUFFIXES = {".json", ".csv"}


def _anos_de_json(doc: object) -> list[int]:
    """Todo ano que aparece como chave, em qualquer profundidade.

    Os artefatos têm formas diferentes — ``regiao→produto→ano→float`` nos
    arquivos planos, ``vetores_producao_rural→…→ano→{4 métricas}`` no
    autoconsumo. Percorrer por chave de ano, e não por forma, cobre as duas sem
    um leitor por artefato.
    """
    anos: list[int] = []
    pilha: list[object] = [doc]
    while pilha:
        atual = pilha.pop()
        if isinstance(atual, dict):
            for chave, valor in atual.items():
                if isinstance(chave, str) and _ANO.match(chave):
                    anos.append(int(chave))
                pilha.append(valor)
        elif isinstance(atual, list):
            pilha.extend(atual)
    return anos


def _anos_de_csv(texto: str) -> tuple[list[int], int]:
    """Anos e número de linhas de um CSV, pela coluna ``ano`` se existir."""
    leitor = csv.DictReader(io.StringIO(texto))
    coluna = next(
        (c for c in (leitor.fieldnames or []) if c.strip().lower() == "ano"), None
    )
    anos: list[int] = []
    linhas = 0
    for registro in leitor:
        linhas += 1
        if coluna:
            bruto = (registro.get(coluna) or "").strip()
            if _ANO.match(bruto):
                anos.append(int(bruto))
    return anos, linhas


def _descreve(nome: str, bytes_: bytes) -> dict:
    """Classifica um arquivo do zip numa das duas naturezas."""
    sufixo = Path(nome).suffix.lower()

    if sufixo == ".json":
        try:
            doc = json.loads(bytes_.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return {"natureza": "documento", "arquivo": nome}
        anos = _anos_de_json(doc)
        if not anos:
            return {"natureza": "documento", "arquivo": nome}
        return {
            "natureza": "tabela",
            "arquivo": nome,
            "ano_min": min(anos),
            "ano_max": max(anos),
            "observacoes": len(anos),
        }

    if sufixo == ".csv":
        try:
            anos, linhas = _anos_de_csv(bytes_.decode("utf-8"))
        except UnicodeDecodeError:
            return {"natureza": "documento", "arquivo": nome}
        entrada = {"natureza": "tabela", "arquivo": nome, "observacoes": linhas}
        if anos:
            entrada["ano_min"] = min(anos)
            entrada["ano_max"] = max(anos)
        return entrada

    return {"natureza": "documento", "arquivo": nome}


def _sha256_bytes(bytes_: bytes) -> str:
    import hashlib

    return hashlib.sha256(bytes_).hexdigest()


def descreve_zip(zip_path: Path) -> list[dict]:
    """Descreve cada membro de um zip, já com o asset de origem."""
    entradas: list[dict] = []
    with zipfile.ZipFile(zip_path) as zf:
        for membro in sorted(zf.namelist()):
            if membro.endswith("/"):
                continue
            bytes_ = zf.read(membro)
            entrada = _descreve(membro, bytes_)
            entrada["asset"] = zip_path.name
            if entrada["natureza"] == "documento":
                entrada["sha256"] = _sha256_bytes(bytes_)
            entradas.append(entrada)
    return entradas


def build(release: str, paths: list[Path]) -> dict:
    """Manifesto de cobertura do release.

    Um asset que não é zip entra como **documento** — é o caso do dump do
    Postgres, que é um arquivo só e cuja cobertura é a sua identidade.
    """
    tabelas: list[dict] = []
    documentos: list[dict] = []

    for caminho in sorted(paths):
        if zipfile.is_zipfile(caminho):
            entradas = descreve_zip(caminho)
        else:
            entradas = [
                {
                    "natureza": "documento",
                    "arquivo": caminho.name,
                    "asset": caminho.name,
                    "sha256": sha256_file(caminho),
                }
            ]
        for entrada in entradas:
            natureza = entrada.pop("natureza")
            (tabelas if natureza == "tabela" else documentos).append(entrada)

    return {
        "schema_version": SCHEMA_VERSION,
        "release": release,
        "generated_at": datetime.now(timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z"),
        "tabelas": sorted(tabelas, key=lambda e: (e["asset"], e["arquivo"])),
        "documentos": sorted(documentos, key=lambda e: (e["asset"], e["arquivo"])),
    }
