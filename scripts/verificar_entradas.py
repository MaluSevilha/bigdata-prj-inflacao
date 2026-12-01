"""Verifica a presença e o formato básico dos arquivos brutos esperados"""

from __future__ import annotations
import csv
import sys
from pathlib import Path
from typing import Any
import yaml

RAIZ_PROJETO = Path(__file__).resolve().parents[1]
CONFIGURACAO = RAIZ_PROJETO / "config.yaml"
COLUNAS_ANP_ESPERADAS = {
    "Estado - Sigla",
    "Municipio",
    "CNPJ da Revenda",
    "Produto",
    "Data da Coleta",
    "Valor de Venda",
    "Unidade de Medida",
}

def carregar_configuracao() -> dict[str, Any]:
    """Carrega a configuração central do projeto"""
    with CONFIGURACAO.open(encoding="utf-8") as arquivo:
        configuracao = yaml.safe_load(arquivo)

    if not isinstance(configuracao, dict):
        raise ValueError("config.yaml não contém um objeto de configuração válido")
    
    return configuracao

def tamanho_legivel(numero_bytes: int) -> str:
    """Formata um tamanho em bytes para exibição"""
    valor = float(numero_bytes)

    for unidade in ("B", "KiB", "MiB", "GiB"):
        if valor < 1024 or unidade == "GiB":
            return f"{valor:.1f} {unidade}"
        valor /= 1024
    
    raise AssertionError("unidade de tamanho não alcançada")

def ler_cabecalho_csv(caminho: Path, separador: str, codificacao: str) -> list[str]:
    """Lê somente o cabeçalho de um CSV, respeitando aspas e codificação"""
    with caminho.open(encoding=codificacao, newline="") as arquivo:
        leitor = csv.reader(arquivo, delimiter=separador)
        return next(leitor)

def verificar_anp(configuracao: dict[str, Any]) -> list[str]:
    """Verifica os seis arquivos semestrais da ANP"""
    erros: list[str] = []
    anp = configuracao["entradas"]["anp"]
    diretorio = RAIZ_PROJETO / anp["diretorio"]
    arquivos_esperados = anp["arquivos"]

    if len(arquivos_esperados) != 6:
        erros.append(
            f"A configuração lista {len(arquivos_esperados)} arquivos da ANP; eram esperados 6"
        )

    print("ANP — arquivos semestrais")

    for nome in arquivos_esperados:
        caminho = diretorio / nome

        if not caminho.is_file():
            erros.append(f"Arquivo ausente: {caminho.relative_to(RAIZ_PROJETO)}")
            print(f"  [FALHA] {nome}: ausente")
            continue

        if caminho.stat().st_size == 0:
            erros.append(f"Arquivo vazio: {caminho.relative_to(RAIZ_PROJETO)}")
            print(f"  [FALHA] {nome}: vazio")
            continue

        try:
            cabecalho = ler_cabecalho_csv(
                caminho,
                separador=anp["separador"],
                codificacao=anp["codificacao"],
            )
        except (OSError, UnicodeError, csv.Error, StopIteration) as exc:
            erros.append(f"Não foi possível ler {nome}: {exc}")
            print(f"  [FALHA] {nome}: cabeçalho ilegível")
            continue

        ausentes = sorted(COLUNAS_ANP_ESPERADAS.difference(cabecalho))
        if ausentes:
            erros.append(f"{nome} não contém as colunas: {', '.join(ausentes)}")
            print(f"  [FALHA] {nome}: colunas essenciais ausentes")
            continue

        print(f"  [OK] {nome} ({tamanho_legivel(caminho.stat().st_size)})")

    return erros


def verificar_ibge(configuracao: dict[str, Any]) -> list[str]:
    """Verifica a presença e a identificação básica da tabela do IPCA"""
    erros: list[str] = []
    ibge = configuracao["entradas"]["ibge"]
    caminho = RAIZ_PROJETO / ibge["arquivo"]

    print("IBGE — IPCA")
    if not caminho.is_file():
        erros.append(f"Arquivo ausente: {caminho.relative_to(RAIZ_PROJETO)}")
        print(f"  [FALHA] {caminho.name}: ausente")
        return erros

    if caminho.stat().st_size == 0:
        erros.append(f"Arquivo vazio: {caminho.relative_to(RAIZ_PROJETO)}")
        print(f"  [FALHA] {caminho.name}: vazio")
        return erros

    try:
        inicio = caminho.read_text(encoding=ibge["codificacao"])[:4096]
    except (OSError, UnicodeError) as exc:
        erros.append(f"Não foi possível ler {caminho.name}: {exc}")
        print(f"  [FALHA] {caminho.name}: conteúdo ilegível")
        return erros

    marcadores = ("Tabela 1737", "IPCA", "janeiro 2023", "dezembro 2025")
    faltantes = [marcador for marcador in marcadores if marcador not in inicio]
    if faltantes:
        erros.append(
            f"{caminho.name} não contém os marcadores esperados: {', '.join(faltantes)}"
        )
        print(f"  [FALHA] {caminho.name}: conteúdo inesperado")
        return erros

    print(f"  [OK] {caminho.name} ({tamanho_legivel(caminho.stat().st_size)})")
    return erros


def main() -> int:
    """Executa todas as verificações e retorna código diferente de zero em falhas"""
    try:
        configuracao = carregar_configuracao()
        erros = verificar_anp(configuracao) + verificar_ibge(configuracao)
    except (KeyError, OSError, TypeError, ValueError, yaml.YAMLError) as exc:
        print(f"[FALHA] Configuração inválida: {exc}", file=sys.stderr)
        return 1

    if erros:
        print("\nVerificação concluída com falhas:")
        for erro in erros:
            print(f"- {erro}")
        return 1

    print("\nVerificação concluída: os sete arquivos esperados estão disponíveis.")
    print("Nenhum arquivo foi modificado.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
