"""Recusa asset de release que carregue credencial.

Nasceu de um quase-acidente real: o primeiro `pg_dumpall` do `dump/v2026.0`
saiu com

    ALTER ROLE postgres WITH SUPERUSER ... PASSWORD 'SCRAM-SHA-256$...';

— o hash da senha do superusuário. Este repositório é **público** e release
publicado não é apagado (**R3.3**): publicar aquilo seria irreversível.

A correção de processo foi `--no-role-passwords`, documentada em
`docs/release.md`. Mas documentação não impede: impede quem lê. Por isso a
conferência vive no **portão**, junto da atestação — o mesmo lugar que já
recusa sha256 divergente.

Varre o conteúdo, não o nome do arquivo: um `.zst` é descomprimido em fluxo e
um `.zip` é lido membro a membro. O custo é o de ler os bytes uma vez, e o
portão já os lê para calcular sha256.
"""

from __future__ import annotations

import re
import subprocess
import zipfile
from pathlib import Path

#: Padrões de credencial. Deliberadamente poucos e específicos: um padrão
#: largo demais vira ruído, o time aprende a ignorar o portão, e aí ele não
#: serve para nada.
PADROES: tuple[tuple[str, re.Pattern[bytes]], ...] = (
    (
        "hash de senha de ROLE do Postgres",
        re.compile(rb"PASSWORD\s+'(SCRAM-SHA-256|md5)"),
    ),
    ("chave privada", re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    ("AWS access key", re.compile(rb"AKIA[0-9A-Z]{16}")),
    ("token do GitHub", re.compile(rb"gh[pousr]_[A-Za-z0-9]{36}")),
)

_CHUNK = 4 * 1024 * 1024
#: Sobreposição entre blocos, para não partir um padrão na fronteira.
_OVERLAP = 256


class SecretFound(Exception):
    """Um asset carrega credencial e não pode ser publicado."""


def _varre_fluxo(nome: str, leia) -> list[str]:
    achados: list[str] = []
    resto = b""
    while bloco := leia(_CHUNK):
        janela = resto + bloco
        for rotulo, padrao in PADROES:
            if padrao.search(janela):
                achado = f"{nome}: {rotulo}"
                if achado not in achados:
                    achados.append(achado)
        resto = janela[-_OVERLAP:]
    return achados


def varre(path: Path) -> list[str]:
    """Credenciais encontradas em ``path``. Lista vazia é o caso bom."""
    sufixo = path.suffix.lower()

    if sufixo == ".zst":
        proc = subprocess.Popen(
            ["zstd", "-dc", str(path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        assert proc.stdout is not None
        try:
            achados = _varre_fluxo(path.name, proc.stdout.read)
        finally:
            proc.stdout.close()
            proc.wait()
        if proc.returncode not in (0, None):
            raise SecretFound(
                f"{path.name}: não foi possível descomprimir para varrer. "
                "Um asset que não dá para inspecionar não é publicado."
            )
        return achados

    if zipfile.is_zipfile(path):
        achados = []
        with zipfile.ZipFile(path) as zf:
            for membro in sorted(zf.namelist()):
                if membro.endswith("/"):
                    continue
                with zf.open(membro) as fh:
                    achados += _varre_fluxo(f"{path.name}:{membro}", fh.read)
        return achados

    with path.open("rb") as fh:
        return _varre_fluxo(path.name, fh.read)


def exige_limpo(paths: list[Path]) -> None:
    """Levanta se qualquer asset carregar credencial."""
    achados: list[str] = []
    for path in sorted(paths):
        achados += varre(path)
    if achados:
        raise SecretFound(
            "asset com credencial — o release NÃO é publicado:\n  - "
            + "\n  - ".join(achados)
            + "\n\nRelease publicado não é apagado (R3.3). Regere o asset sem o "
            "segredo; para o dump do Postgres, use --no-role-passwords."
        )
