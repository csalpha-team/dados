"""O portão recusa asset com credencial (R3.3 torna publicar irreversível)."""

from __future__ import annotations

import subprocess
import zipfile
from pathlib import Path

import pytest

from dados.release import secrets
from dados.release.cli import main

#: A linha real que o primeiro pg_dumpall do dump/v2026.0 produziu.
LINHA_REAL = (
    b"ALTER ROLE postgres WITH SUPERUSER INHERIT CREATEROLE CREATEDB LOGIN "
    b"REPLICATION BYPASSRLS PASSWORD 'SCRAM-SHA-256$4096:abc$def:ghi';\n"
)


def test_hash_de_senha_do_postgres_e_detectado(tmp_path: Path):
    alvo = tmp_path / "dump.sql"
    alvo.write_bytes(b"CREATE DATABASE x;\n" + LINHA_REAL)
    assert "hash de senha de ROLE do Postgres" in secrets.varre(alvo)[0]


def test_dump_sem_senha_passa(tmp_path: Path):
    """É o que --no-role-passwords produz: ROLE sem PASSWORD."""
    alvo = tmp_path / "dump.sql"
    alvo.write_bytes(
        b"CREATE ROLE postgres;\nALTER ROLE postgres WITH SUPERUSER LOGIN;\n"
    )
    assert secrets.varre(alvo) == []


def test_padrao_partido_entre_blocos_ainda_e_achado(tmp_path: Path, monkeypatch):
    """Sem sobreposição, um segredo na fronteira de bloco escaparia."""
    monkeypatch.setattr(secrets, "_CHUNK", 64)
    alvo = tmp_path / "dump.sql"
    alvo.write_bytes(b"x" * 50 + LINHA_REAL + b"y" * 200)
    assert secrets.varre(alvo) != []


def test_credencial_dentro_de_zip_e_achada(tmp_path: Path):
    alvo = tmp_path / "pacote.zip"
    with zipfile.ZipFile(alvo, "w") as zf:
        zf.writestr("dados.json", b'{"ok": 1}')
        zf.writestr("globals.sql", LINHA_REAL)
    achados = secrets.varre(alvo)
    assert len(achados) == 1 and "globals.sql" in achados[0]


@pytest.mark.skipif(
    subprocess.run(["which", "zstd"], capture_output=True).returncode != 0,
    reason="zstd não instalado",
)
def test_credencial_dentro_de_zst_e_achada(tmp_path: Path):
    """O dump é .zst: varrer só os bytes comprimidos não acharia nada."""
    plano = tmp_path / "dump.sql"
    plano.write_bytes(b"CREATE DATABASE x;\n" + LINHA_REAL)
    subprocess.run(
        ["zstd", "-q", "-o", str(tmp_path / "dump.sql.zst"), str(plano)], check=True
    )
    assert secrets.varre(tmp_path / "dump.sql.zst") != []


def test_chave_privada_e_token_sao_detectados(tmp_path: Path):
    # Montado em tempo de execução: a string literal faria o hook
    # `detect-private-key` do próprio repositório reprovar este arquivo.
    marcador = b"-----BEGIN RSA " + b"PRIVATE KEY" + b"-----\n"
    a = tmp_path / "a.txt"
    a.write_bytes(marcador)
    assert "chave privada" in secrets.varre(a)[0]
    b = tmp_path / "b.txt"
    b.write_bytes(b"AKIAIOSFODNN7EXAMPLE\n")
    assert "AWS access key" in secrets.varre(b)[0]


def test_verify_recusa_e_nao_grava_sha256sums(tmp_path: Path, capsys):
    """O portão para antes de publicar, como no sha256 divergente."""
    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / "dump.sql").write_bytes(LINHA_REAL)

    main(["attest", "--release", "dump/v2026.0", "--dir", str(dist), "--author", "F"])
    assert main(["verify", "--release", "dump/v2026.0", "--dir", str(dist)]) == 1

    erro = capsys.readouterr().err
    assert "credencial" in erro and "dump.sql" in erro
    assert "--no-role-passwords" in erro, "a mensagem precisa dizer como corrigir"
    assert not (dist / "SHA256SUMS").exists()
