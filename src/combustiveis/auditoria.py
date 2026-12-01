"""Auditoria reproduzível dos arquivos brutos da ANP e do IBGE"""

from __future__ import annotations
import csv
import hashlib
import re
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable
import dask
import dask.dataframe as dd
import pandas as pd
from .configuracao import RAIZ_PROJETO, resolver_caminho

COLUNAS_ESSENCIAIS = [
    "Estado - Sigla",
    "Municipio",
    "CNPJ da Revenda",
    "Produto",
    "Data da Coleta",
    "Valor de Venda",
    "Unidade de Medida",
]

COLUNAS_CHAVE = ["cnpj_normalizado", "Produto", "Data da Coleta"]

MESES_PORTUGUES = {
    "janeiro": 1,
    "fevereiro": 2,
    "março": 3,
    "abril": 4,
    "maio": 5,
    "junho": 6,
    "julho": 7,
    "agosto": 8,
    "setembro": 9,
    "outubro": 10,
    "novembro": 11,
    "dezembro": 12,
}

@dataclass(frozen=True)
class ResultadoAuditoria:
    """Caminhos dos artefatos produzidos pela auditoria"""

    diretorio: Path
    arquivos: tuple[Path, ...]


def sha256_arquivo(caminho: Path, tamanho_bloco: int = 1024 * 1024) -> str:
    """Calcula SHA-256 sem carregar o arquivo inteiro em memória"""

    resumo = hashlib.sha256()
    with caminho.open("rb") as arquivo:
        for bloco in iter(lambda: arquivo.read(tamanho_bloco), b""):
            resumo.update(bloco)
    return resumo.hexdigest()


def _serie_contagem(serie: pd.Series, nome_arquivo: str, coluna_saida: str) -> pd.DataFrame:
    """Converte uma série de contagens em tabela estável para exportação"""

    tabela = serie.rename("quantidade").reset_index()
    tabela.columns = [coluna_saida, "quantidade"]
    tabela.insert(0, "arquivo", nome_arquivo)
    tabela[coluna_saida] = tabela[coluna_saida].astype("string").fillna("<AUSENTE>")
    return tabela.sort_values([coluna_saida], kind="stable").reset_index(drop=True)


def _ler_anp(caminho: Path, anp: dict[str, Any]) -> dd.DataFrame:
    """Lê um arquivo ANP como texto, sem inferência destrutiva de tipos"""

    return dd.read_csv(
        caminho,
        sep=anp["separador"],
        encoding=anp["codificacao"],
        dtype=str,
        blocksize="32 MiB",
        keep_default_na=True,
    )


def auditar_arquivo_anp(caminho: Path, anp: dict[str, Any]) -> tuple[dict[str, Any], pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Calcula métricas de estrutura, categorias, ausentes e conversões de um CSV"""
    quadro = _ler_anp(caminho, anp)
    colunas_ausentes = sorted(set(COLUNAS_ESSENCIAIS).difference(quadro.columns))
    if colunas_ausentes:
        raise ValueError(
            f"{caminho.name} não contém colunas essenciais: {', '.join(colunas_ausentes)}"
        )

    data_original = quadro["Data da Coleta"]
    preco_original = quadro["Valor de Venda"]
    cnpj_original = quadro["CNPJ da Revenda"]

    data_convertida = dd.to_datetime(data_original, format="%d/%m/%Y", errors="coerce")
    preco_convertido = dd.to_numeric(preco_original.str.replace(",", ".", regex=False), errors="coerce")
    cnpj_normalizado = cnpj_original.str.replace(r"\D", "", regex=True)

    linha_vazia = quadro.isna().all(axis=1)
    data_informada = data_original.notnull() & data_original.str.strip().ne("")
    preco_informado = preco_original.notnull() & preco_original.str.strip().ne("")
    cnpj_informado = cnpj_original.notnull() & cnpj_original.str.strip().ne("")

    tarefas = [
        quadro.shape[0],
        linha_vazia.sum(),
        quadro[COLUNAS_ESSENCIAIS].isna().sum(),
        (
            data_informada.astype("object")
            & data_convertida.isna().astype("object")
        ).sum(),
        (
            preco_informado.astype("object")
            & preco_convertido.isna().astype("object")
        ).sum(),
        (preco_convertido.notnull() & (preco_convertido <= 0)).sum(),
        (
            cnpj_informado.astype("object")
            & cnpj_normalizado.str.len().ne(14).astype("object")
        ).sum(),
        data_convertida.min(),
        data_convertida.max(),
        quadro["Produto"].value_counts(dropna=False),
        quadro["Estado - Sigla"].value_counts(dropna=False),
        quadro["Unidade de Medida"].value_counts(dropna=False),
    ]
    (
        linhas,
        linhas_vazias,
        ausentes,
        falhas_data,
        falhas_preco,
        precos_nao_positivos,
        cnpjs_tamanho_invalido,
        data_minima,
        data_maxima,
        produtos,
        ufs,
        unidades,
    ) = dask.compute(*tarefas)

    resumo = {
        "arquivo": caminho.name,
        "linhas_lidas": int(linhas),
        "linhas_totalmente_vazias": int(linhas_vazias),
        "linhas_nao_vazias": int(linhas - linhas_vazias),
        "colunas": len(quadro.columns),
        "data_minima_valida": _data_iso(data_minima),
        "data_maxima_valida": _data_iso(data_maxima),
        "falhas_conversao_data_informada": int(falhas_data),
        "falhas_conversao_preco_informado": int(falhas_preco),
        "precos_validos_nao_positivos": int(precos_nao_positivos),
        "cnpjs_informados_tamanho_diferente_14": int(cnpjs_tamanho_invalido),
    }

    tabela_ausentes = pd.DataFrame(
        {
            "arquivo": caminho.name,
            "campo": ausentes.index,
            "quantidade_ausente": ausentes.astype("int64").values,
            "percentual_sobre_linhas_lidas": (
                ausentes.astype("float64").values / max(int(linhas), 1) * 100
            ),
        }
    )
    return (
        resumo,
        tabela_ausentes,
        _serie_contagem(produtos, caminho.name, "produto"),
        _serie_contagem(ufs, caminho.name, "uf"),
        _serie_contagem(unidades, caminho.name, "unidade"),
    )


def _data_iso(valor: Any) -> str | None:
    """Converte timestamp válido em data ISO para serialização"""
    if pd.isna(valor):
        return None
    return pd.Timestamp(valor).date().isoformat()


def _carregar_anp_consolidada(caminhos: Iterable[Path], anp: dict[str, Any]) -> dd.DataFrame:
    """Concatena arquivos e acrescenta origem para auditoria entre semestres"""
    quadros: list[dd.DataFrame] = []
    for caminho in caminhos:
        quadro = _ler_anp(caminho, anp)
        quadro["arquivo_origem"] = caminho.name
        quadros.append(quadro)
    return dd.concat(quadros, interleave_partitions=True)


def auditar_duplicatas(caminhos: list[Path], anp: dict[str, Any], projeto: dict[str, Any]) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Conta duplicatas exatas e investiga repetições da chave CNPJ-produto-data"""
    quadro = _carregar_anp_consolidada(caminhos, anp)
    colunas_originais = [coluna for coluna in quadro.columns if coluna != "arquivo_origem"]
    nao_vazio = quadro[~quadro[colunas_originais].isna().all(axis=1)]

    linhas_nao_vazias, linhas_unicas = dask.compute(
        nao_vazio.shape[0],
        nao_vazio[colunas_originais].drop_duplicates().shape[0],
    )

    com_chave = nao_vazio.assign(
        cnpj_normalizado=nao_vazio["CNPJ da Revenda"].str.replace(
            r"\D", "", regex=True
        )
    )
    com_chave = com_chave.dropna(subset=["cnpj_normalizado", "Produto", "Data da Coleta"])
    com_chave = com_chave[com_chave["cnpj_normalizado"].str.len() == 14]

    contagens = com_chave.groupby(COLUNAS_CHAVE).size(split_out=16)
    repetidas = contagens[contagens > 1].compute().rename("quantidade").reset_index()
    repetidas = repetidas.sort_values(
        ["quantidade", *COLUNAS_CHAVE], ascending=[False, True, True, True]
    ).reset_index(drop=True)

    if repetidas.empty:
        detalhes = pd.DataFrame(
            columns=[
                *COLUNAS_CHAVE,
                "arquivo_origem",
                "Estado - Sigla",
                "Municipio",
                "Revenda",
                "Valor de Venda",
                "Unidade de Medida",
                "no_recorte_principal",
            ]
        )
    else:
        chaves = dd.from_pandas(repetidas[COLUNAS_CHAVE], npartitions=1)
        detalhes_completos = com_chave.merge(chaves, on=COLUNAS_CHAVE, how="inner").compute()
        detalhes = detalhes_completos[
            [
                *COLUNAS_CHAVE,
                "arquivo_origem",
                "Estado - Sigla",
                "Municipio",
                "Revenda",
                "Valor de Venda",
                "Unidade de Medida",
            ]
        ].copy()
        estados_recorte = set(projeto["estados"])
        produtos_recorte = set(projeto["produtos_anp"].values())
        detalhes["no_recorte_principal"] = (
            detalhes["Estado - Sigla"].isin(estados_recorte)
            & detalhes["Produto"].isin(produtos_recorte)
            & detalhes["Unidade de Medida"].eq(projeto["unidade"])
        )
        detalhes = detalhes.sort_values([*COLUNAS_CHAVE, "arquivo_origem", "Valor de Venda"], kind="stable").reset_index(drop=True)

        grupos = []
        for chave, grupo in detalhes_completos.groupby(COLUNAS_CHAVE, dropna=False):
            linhas_distintas = grupo[colunas_originais].drop_duplicates().shape[0]
            uf = grupo["Estado - Sigla"].dropna().iloc[0]
            produto = grupo["Produto"].dropna().iloc[0]
            unidade = grupo["Unidade de Medida"].dropna().iloc[0]
            grupos.append(
                {
                    **dict(zip(COLUNAS_CHAVE, chave)),
                    "uf": uf,
                    "municipio": grupo["Municipio"].dropna().iloc[0],
                    "linhas": len(grupo),
                    "registros_distintos": linhas_distintas,
                    "precos_distintos": grupo["Valor de Venda"].nunique(dropna=True),
                    "classificacao": (
                        "duplicata_exata"
                        if linhas_distintas == 1
                        else "registros_distintos_na_mesma_chave"
                    ),
                    "no_recorte_principal": bool(
                        uf in estados_recorte
                        and produto in produtos_recorte
                        and unidade == projeto["unidade"]
                    ),
                }
            )
        grupos = pd.DataFrame(grupos).sort_values(
            ["no_recorte_principal", "classificacao", *COLUNAS_CHAVE],
            ascending=[False, True, True, True, True],
        ).reset_index(drop=True)

    if repetidas.empty:
        grupos = pd.DataFrame(
            columns=[
                *COLUNAS_CHAVE,
                "uf",
                "municipio",
                "linhas",
                "registros_distintos",
                "precos_distintos",
                "classificacao",
                "no_recorte_principal",
            ]
        )

    grupos_repetidos = len(repetidas)
    linhas_em_grupos_repetidos = int(repetidas["quantidade"].sum())
    resumo = pd.DataFrame(
        [
            {
                "metrica": "linhas_nao_vazias",
                "quantidade": int(linhas_nao_vazias),
            },
            {
                "metrica": "duplicatas_exatas_excedentes",
                "quantidade": int(linhas_nao_vazias - linhas_unicas),
            },
            {
                "metrica": "grupos_repetidos_cnpj_produto_data",
                "quantidade": grupos_repetidos,
            },
            {
                "metrica": "linhas_em_grupos_repetidos",
                "quantidade": linhas_em_grupos_repetidos,
            },
            {
                "metrica": "linhas_excedentes_na_chave",
                "quantidade": int((repetidas["quantidade"] - 1).sum()),
            },
        ]
    )
    return resumo, grupos, detalhes


def auditar_ipca(caminho: Path, ibge: dict[str, Any]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Lê a exportação ampla do SIDRA e valida seus meses e valores"""
    with caminho.open(encoding=ibge["codificacao"], newline="") as arquivo:
        linhas = list(csv.reader(arquivo, delimiter=ibge["separador"]))

    linha_meses = next(
        (linha for linha in linhas if len(linha) > 1 and linha[0] == "" and "janeiro 2023" in linha),
        None,
    )
    linha_brasil = next(
        (linha for linha in linhas if len(linha) > 1 and linha[0] == "Brasil"),
        None,
    )
    if linha_meses is None or linha_brasil is None:
        raise ValueError("Não foi possível localizar meses e valores do Brasil no IPCA.")

    meses_texto = linha_meses[1:]
    valores_texto = linha_brasil[1:]
    if len(meses_texto) != len(valores_texto):
        raise ValueError("A quantidade de meses do IPCA difere da quantidade de valores.")

    registros = []
    falhas_mes = 0
    falhas_valor = 0
    for mes_texto, valor_texto in zip(meses_texto, valores_texto):
        correspondencia = re.fullmatch(r"([a-zç]+)\s+(\d{4})", mes_texto.strip().lower())
        if not correspondencia or correspondencia.group(1) not in MESES_PORTUGUES:
            falhas_mes += 1
            ano_mes = None
        else:
            nome_mes, ano = correspondencia.groups()
            ano_mes = f"{ano}-{MESES_PORTUGUES[nome_mes]:02d}"
        try:
            valor = float(valor_texto.replace(".", "").replace(",", "."))
        except ValueError:
            falhas_valor += 1
            valor = float("nan")
        registros.append(
            {"mes_original": mes_texto, "ano_mes": ano_mes, "ipca_indice": valor}
        )

    meses = pd.DataFrame(registros)
    resumo = pd.DataFrame(
        [
            {"metrica": "observacoes", "valor": len(meses)},
            {"metrica": "meses_unicos", "valor": meses["ano_mes"].nunique(dropna=True)},
            {"metrica": "falhas_conversao_mes", "valor": falhas_mes},
            {"metrica": "falhas_conversao_valor", "valor": falhas_valor},
            {
                "metrica": "indices_ausentes_ou_nao_positivos",
                "valor": int((meses["ipca_indice"].isna() | (meses["ipca_indice"] <= 0)).sum()),
            },
            {"metrica": "primeiro_mes", "valor": meses["ano_mes"].min()},
            {"metrica": "ultimo_mes", "valor": meses["ano_mes"].max()},
        ]
    )
    return resumo, meses


def _inventario(caminhos_anp: list[Path], caminho_ibge: Path) -> pd.DataFrame:
    """Produz inventário local com origem, tamanho e integridade."""
    registros = []
    for instituicao, caminho in [
        *[("ANP", caminho) for caminho in caminhos_anp],
        ("IBGE", caminho_ibge),
    ]:
        registros.append(
            {
                "arquivo": caminho.relative_to(RAIZ_PROJETO).as_posix(),
                "instituicao": instituicao,
                "origem_local": "Fornecido pela autora",
                "data_original_download": "Não informada",
                "tamanho_bytes": caminho.stat().st_size,
                "sha256": sha256_arquivo(caminho),
            }
        )
    return pd.DataFrame(registros)


def _esquema(caminho: Path, anp: dict[str, Any]) -> pd.DataFrame:
    """Registra nomes originais e tipo conservador usado na leitura."""
    quadro = _ler_anp(caminho, anp)
    return pd.DataFrame(
        {
            "ordem": range(1, len(quadro.columns) + 1),
            "coluna_original": list(quadro.columns),
            "tipo_leitura_auditoria": "texto",
        }
    )


def _agregar_categorias(tabela: pd.DataFrame, coluna: str) -> pd.DataFrame:
    """Acrescenta a contagem consolidada sem apagar o detalhe por arquivo."""
    total = (
        tabela.groupby(coluna, as_index=False, dropna=False)["quantidade"]
        .sum()
        .assign(arquivo="TOTAL")
    )
    return pd.concat([tabela, total[tabela.columns]], ignore_index=True)


def _escrever_resumo(caminho: Path, arquivos: pd.DataFrame, duplicatas: pd.DataFrame, ipca: pd.DataFrame) -> None:
    """Escreve uma síntese legível com fatos, sem decidir regras de limpeza"""
    total_lidas = int(arquivos["linhas_lidas"].sum())
    total_vazias = int(arquivos["linhas_totalmente_vazias"].sum())
    total_nao_vazias = int(arquivos["linhas_nao_vazias"].sum())
    metricas_dup = dict(zip(duplicatas["metrica"], duplicatas["quantidade"]))
    metricas_ipca = dict(zip(ipca["metrica"], ipca["valor"]))
    texto = f"""# Resumo da auditoria dos dados brutos

                Execução: {datetime.now().astimezone().isoformat(timespec="seconds")}

                ## ANP

                - Arquivos semestrais: {len(arquivos)}.
                - Linhas lidas: {total_lidas:,}.
                - Linhas não vazias: {total_nao_vazias:,}.
                - Linhas totalmente vazias: {total_vazias:,}.
                - Período observado: {arquivos["data_minima_valida"].min()} a {arquivos["data_maxima_valida"].max()}.
                - Duplicatas exatas excedentes entre linhas não vazias: {int(metricas_dup["duplicatas_exatas_excedentes"]):,}.
                - Grupos repetidos por CNPJ normalizado, produto e data: {int(metricas_dup["grupos_repetidos_cnpj_produto_data"]):,}.

                ## IBGE

                - Observações mensais: {metricas_ipca["observacoes"]}.
                - Meses únicos: {metricas_ipca["meses_unicos"]}.
                - Cobertura: {metricas_ipca["primeiro_mes"]} a {metricas_ipca["ultimo_mes"]}.
                - Falhas de conversão de valor: {metricas_ipca["falhas_conversao_valor"]}.

                ## Limite desta entrega

                Esta etapa descreve os arquivos brutos. Nenhuma linha foi excluída, corrigida ou imputada. As regras de limpeza serão decididas após a revisão das tabelas e dos registros repetidos.
    """

    caminho.write_text(texto, encoding="utf-8")


def executar_auditoria(configuracao: dict[str, Any]) -> ResultadoAuditoria:
    """Executa a auditoria completa e grava seus resultados em CSV e Markdown"""
    anp = configuracao["entradas"]["anp"]
    ibge = configuracao["entradas"]["ibge"]
    diretorio_anp = resolver_caminho(anp["diretorio"])
    caminhos_anp = [diretorio_anp / nome for nome in anp["arquivos"]]
    caminho_ibge = resolver_caminho(ibge["arquivo"])
    diretorio_saida = resolver_caminho(configuracao["saidas"]["qualidade"])
    diretorio_saida.mkdir(parents=True, exist_ok=True)

    resumos = []
    ausentes = []
    produtos = []
    ufs = []
    unidades = []
    for caminho in caminhos_anp:
        resultado = auditar_arquivo_anp(caminho, anp)
        resumo, ausente, produto, uf, unidade = resultado
        resumos.append(resumo)
        ausentes.append(ausente)
        produtos.append(produto)
        ufs.append(uf)
        unidades.append(unidade)

    tabela_arquivos = pd.DataFrame(resumos)
    tabela_ausentes = pd.concat(ausentes, ignore_index=True)
    tabela_produtos = _agregar_categorias(pd.concat(produtos, ignore_index=True), "produto")
    tabela_ufs = _agregar_categorias(pd.concat(ufs, ignore_index=True), "uf")
    tabela_unidades = _agregar_categorias(pd.concat(unidades, ignore_index=True), "unidade")
    tabela_duplicatas, grupos_repetidos, detalhes_repeticoes = auditar_duplicatas(
        caminhos_anp, anp, configuracao["projeto"]
    )
    resumo_ipca, meses_ipca = auditar_ipca(caminho_ibge, ibge)
    inventario = _inventario(caminhos_anp, caminho_ibge)
    esquema = pd.concat(
        [
            _esquema(caminho, anp).assign(arquivo=caminho.name)
            for caminho in caminhos_anp
        ],
        ignore_index=True,
    )[["arquivo", "ordem", "coluna_original", "tipo_leitura_auditoria"]]

    tabelas = {
        "inventario_fontes.csv": inventario,
        "auditoria_arquivos_anp.csv": tabela_arquivos,
        "esquema_anp.csv": esquema,
        "ausentes_campos_essenciais.csv": tabela_ausentes,
        "categorias_produto.csv": tabela_produtos,
        "categorias_uf.csv": tabela_ufs,
        "categorias_unidade.csv": tabela_unidades,
        "duplicatas_resumo.csv": tabela_duplicatas,
        "repeticoes_grupos.csv": grupos_repetidos,
        "repeticoes_cnpj_produto_data.csv": detalhes_repeticoes,
        "auditoria_ipca.csv": resumo_ipca,
        "ipca_meses_auditados.csv": meses_ipca,
    }
    caminhos_gerados = []
    for nome, tabela in tabelas.items():
        destino = diretorio_saida / nome
        tabela.to_csv(destino, index=False, encoding="utf-8")
        caminhos_gerados.append(destino)

    resumo_markdown = diretorio_saida / "resumo_auditoria.md"
    _escrever_resumo(
        resumo_markdown, tabela_arquivos, tabela_duplicatas, resumo_ipca
    )
    caminhos_gerados.append(resumo_markdown)
    return ResultadoAuditoria(diretorio_saida, tuple(caminhos_gerados))
