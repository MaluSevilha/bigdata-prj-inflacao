# Preços de combustíveis e inflação no Sudeste

Projeto individual da eletiva Big Data para Dados Públicos, lecionada no Insper.

## Pergunta de pesquisa

Entre janeiro de 2023 e dezembro de 2025, como os preços da gasolina comum e do etanol evoluíram em relação à inflação, e como essa evolução variou entre os estados do Sudeste?

O projeto utiliza preços de revenda por estabelecimento da Agência Nacional do Petróleo, Gás Natural e Biocombustíveis (ANP) e o número-índice mensal do IPCA, produzido pelo IBGE.

## Estado atual

A estrutura e o ambiente do projeto estão preparados. Os arquivos brutos foram fornecidos baixados e são preservados em `dados/`. O acesso aos dados brutos podem ser obtidos nas seguintes fontes:
- IPCA: [IBGE](https://sidra.ibge.gov.br/tabela/1737)
- Preço dos Combustíveis: [gov.br](https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/serie-historica-de-precos-de-combustiveis)

## Stack principal

- Python 3.10.
- Dask DataFrame para leitura e tratamento dos arquivos grandes da ANP
- PyArrow e Parquet para armazenamento dos dados tratados
- DuckDB e SQL para consultas sobre os dados tratados
- pandas para tabelas agregadas
- Matplotlib e Seaborn para visualizações
- Jupyter para a entrega acadêmica
- pytest para testes automatizados

A pipeline terá uma única rota principal. pandas não será usado para carregar integralmente os arquivos brutos antes da conversão para Dask.

## Estrutura

```text
.
├── config.yaml                 # recorte e localização das entradas
├── dados/                      # baixados direto das fontes base
│   ├── ca/                     # seis semestres da ANP
│   └── tabela1737.csv          # IPCA do IBGE
├── data/processed/             # dados tratados
├── docs/                       # fontes e metodologia
├── notebooks/                  # notebook acadêmico final
├── outputs/
│   ├── figures/                # figuras exportadas
│   ├── quality/                # relatórios de qualidade
│   └── tables/                 # tabelas de resultados
├── scripts/                    # comandos de verificação e execução
├── src/combustiveis/           # código reutilizável da análise
└── tests/                      # testes automatizados
```

## Preparação do ambiente

Na raiz do repositório:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

## Verificação das entradas

```bash
python3 scripts/verificar_entradas.py
```

O comando verifica os nomes, a presença, o tamanho e o cabeçalho básico dos seis arquivos da ANP e confirma a presença da tabela do IPCA. Ele não modifica os arquivos.

## Auditoria dos dados brutos

```bash
python3 scripts/executar_auditoria.py
```

O comando lê os arquivos grandes com Dask e recria as tabelas em `outputs/quality/`. A auditoria registra inventário e hashes, esquema, linhas, cobertura temporal, categorias, ausentes, conversões, duplicatas e repetições da chave CNPJ–produto–data. Nenhuma linha bruta é modificada ou excluída.

O notebook executado está em `notebooks/projeto_combustiveis.ipynb`. Para executá-lo novamente:

```bash
jupyter nbconvert --to notebook --execute --inplace notebooks/projeto_combustiveis.ipynb --ExecutePreprocessor.timeout=300
```

## Configuração

O arquivo `config.yaml` centraliza:

- período da análise;
- estados do Sudeste;
- produtos selecionados;
- unidade aceita;
- localização e nomes esperados dos arquivos brutos;
- diretórios de dados processados e resultados.

Alterações de recorte devem ser feitas na configuração, e não espalhadas pelo código.

## Reprodução planejada

Ao final da implementação, a reprodução seguirá esta ordem:

1. verificar as entradas;
2. executar a auditoria;
3. executar a pipeline de tratamento;
4. executar os testes;
5. executar o notebook do início ao fim.