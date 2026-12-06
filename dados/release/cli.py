"""CLI do release. Somente stdlib — roda sem sincronizar o ambiente do ETL.

    uv run --no-project python -m dados.release.cli attest   --release dados/v2026.0 --dir dist --author "Nome"
    uv run --no-project python -m dados.release.cli verify   --release dados/v2026.0 --dir dist
    uv run --no-project python -m dados.release.cli coverage --release dados/v2026.0 --dir dist
    uv run --no-project python -m dados.release.cli notes    --release dados/v2026.0 --commit <sha>

``verify`` sai com **código 1** e diz *qual* asset divergiu e em quê. É o portão
de R6.1: o workflow para aí e o release não é publicado.

``notes`` tem o portão irmão (dados#49): sai com **código 1** se o texto ainda
contiver ``[PREENCHER:``. Um placeholder já atravessou até as notas de um
release público uma vez; as notas se editam, mas o portão é que devia ter
olhado.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from dados.release import attestation, coverage, notes, secrets

#: Arquivos que o próprio ferramental gera — nunca são assets atestados.
#: ``verify`` precisa ignorá-los, ou rodar o job duas vezes acusaria de
#: "chegou sem atestação" justamente o que o job anterior produziu.
NOTAS_NAME = "RELEASE_NOTES.md"
GERADOS = {
    attestation.ATTESTATION_NAME,
    attestation.SHA256SUMS_NAME,
    coverage.COVERAGE_NAME,
    NOTAS_NAME,
}


def _assets(directory: Path) -> list[Path]:
    return sorted(
        p for p in directory.iterdir() if p.is_file() and p.name not in GERADOS
    )


def _escreve(path: Path, texto: str) -> None:
    path.write_text(texto, encoding="utf-8")
    print(f"escrito: {path}")


def cmd_attest(args: argparse.Namespace) -> int:
    directory = Path(args.dir)
    doc = attestation.build(
        args.release, _assets(directory), author=args.author, host=args.host
    )
    _escreve(
        directory / attestation.ATTESTATION_NAME,
        json.dumps(doc, indent=2, ensure_ascii=False) + "\n",
    )
    for asset in doc["assets"]:
        print(f"  {asset['sha256']}  {asset['name']}")
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    directory = Path(args.dir)
    try:
        doc = attestation.load(directory / attestation.ATTESTATION_NAME)
        assets = attestation.verify(doc, directory, ignorar=GERADOS)
    except attestation.AttestationError as exc:
        print(f"ERRO: {exc}", file=sys.stderr)
        return 1

    try:
        secrets.exige_limpo(_assets(directory))
    except secrets.SecretFound as exc:
        print(f"ERRO: {exc}", file=sys.stderr)
        return 1

    if args.release and doc["release"] != args.release:
        print(
            f"ERRO: a atestação é do release {doc['release']!r}, "
            f"mas a tag é {args.release!r}",
            file=sys.stderr,
        )
        return 1

    _escreve(directory / attestation.SHA256SUMS_NAME, attestation.sha256sums(assets))
    print(
        f"atestação conferida: {len(assets)} asset(s), sha256 bate com os bytes recebidos"
    )
    return 0


def cmd_coverage(args: argparse.Namespace) -> int:
    directory = Path(args.dir)
    doc = coverage.build(args.release, _assets(directory))
    _escreve(
        directory / coverage.COVERAGE_NAME,
        json.dumps(doc, indent=2, ensure_ascii=False) + "\n",
    )
    print(f"  {len(doc['tabelas'])} tabela(s), {len(doc['documentos'])} documento(s)")
    return 0


def cmd_notes(args: argparse.Namespace) -> int:
    if args.mudancas_de == "-":
        mudancas_texto = sys.stdin.read()
    elif args.mudancas_de:
        mudancas_texto = Path(args.mudancas_de).read_text(encoding="utf-8")
    else:
        mudancas_texto = None

    texto = notes.render(
        args.release,
        args.commit,
        dump_release=args.dump_release,
        white_paper=args.white_paper,
        mudancas=args.mudanca or None,
        mudancas_texto=mudancas_texto,
        acumulado_desde=args.acumulado_desde,
        substitui=args.substitui,
        substituido_por=args.substituido_por,
        motivo_substituicao=args.motivo,
    )
    try:
        notes.recusa_placeholder(texto)
    except ValueError as exc:
        print(f"ERRO: {exc}", file=sys.stderr)
        return 1
    if args.out:
        _escreve(Path(args.out), texto)
    else:
        print(texto)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dados.release", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("attest", help="calcula o sha256 dos assets e grava a atestação")
    p.add_argument("--release", required=True)
    p.add_argument("--dir", default="dist")
    p.add_argument("--author", required=True)
    p.add_argument("--host", default=None)
    p.set_defaults(func=cmd_attest)

    p = sub.add_parser("verify", help="confere a atestação e grava SHA256SUMS")
    p.add_argument("--release", default=None)
    p.add_argument("--dir", default="dist")
    p.set_defaults(func=cmd_verify)

    p = sub.add_parser("coverage", help="gera o manifesto de cobertura")
    p.add_argument("--release", required=True)
    p.add_argument("--dir", default="dist")
    p.set_defaults(func=cmd_coverage)

    p = sub.add_parser("notes", help="gera as notas de release")
    p.add_argument("--release", required=True)
    p.add_argument("--commit", required=True)
    p.add_argument("--dump-release", default=None)
    p.add_argument("--white-paper", default=notes.WHITE_PAPER_PENDENTE)
    p.add_argument(
        "--mudanca",
        action="append",
        default=[],
        help="um item de 'o que mudou'; repita para vários",
    )
    p.add_argument(
        "--mudancas-de",
        default=None,
        help="arquivo com a seção 'o que mudou' já escrita ('-' lê da entrada padrão)",
    )
    p.add_argument("--acumulado-desde", default=None)
    p.add_argument("--substitui", default=None)
    p.add_argument("--substituido-por", default=None)
    p.add_argument("--motivo", default=None)
    p.add_argument("--out", default=None)
    p.set_defaults(func=cmd_notes)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
