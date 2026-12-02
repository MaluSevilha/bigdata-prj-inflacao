# Projeto final — Big Data para Dados Públicos

## Instrução para o Codex

Implemente neste repositório um projeto acadêmico completo, reproduzível e executado, seguindo esta especificação. Não entregue apenas planejamento, esqueleto ou notebook com células vazias. Inspecione primeiro o repositório e suas instruções locais, preserve arquivos existentes e adapte a organização quando necessário.

Trabalhe autonomamente nas decisões rotineiras. Se faltarem dados, tente obtê-los das fontes oficiais. Caso acesso à rede ou outra dependência impeça a execução completa, implemente tudo o que for possível e relate precisamente o bloqueio. Nunca invente dados, resultados, gráficos, fontes, datas de coleta ou execuções.

O trabalho será realizado individualmente por Maria Luiza Sevilha Seraphico de Assis Carvalho. O objetivo é produzir uma entrega excelente segundo a rubrica abaixo, com código que a autora consiga compreender e explicar. Não é possível garantir uma nota.

## 1. Tema e pergunta

**Título provisório:** Além do preço na bomba: evolução real e diferenças nos preços da gasolina e do etanol no Sudeste, de 2023 a 2025.

**Pergunta principal:** Entre janeiro de 2023 e dezembro de 2025, como os preços da gasolina comum e do etanol hidratado evoluíram em relação à inflação, e como essa evolução variou entre os estados do Sudeste?

**Recorte obrigatório:**

- Período: 2023-01-01 a 2025-12-31.
- Estados: São Paulo, Rio de Janeiro, Minas Gerais e Espírito Santo.
- Produtos: gasolina comum e etanol hidratado, conforme categorias efetivamente encontradas e documentadas na ANP.
- Excluir gasolina aditivada das comparações principais; não misturar produtos.
- Preços de revenda ao consumidor em R$/litro.
- IPCA nacional como deflator comum.
- Unidade bruta: observação de preço de um produto em um estabelecimento e uma data de coleta; verificar a granularidade real antes de impor unicidade.

O título é provisório: ajuste-o se necessário para refletir exatamente as análises concluídas.

## 2. Enunciado e avaliação

Disciplina: Big Data para Dados Públicos, Insper. Professor: Michel Fornaciali.

O projeto deve extrair, tratar e analisar dados públicos, apresentando gráficos, indicadores e conclusões que respondam a uma pergunta concreta. Fontes abertas são permitidas. Cruzamento de bases é fortemente valorizado. ML é opcional.

| Critério | Peso | Evidência esperada neste projeto |
| --- | ---: | --- |
| Relevância do tema e clareza da pergunta | 2 | Pergunta delimitada e relação com custo de vida e informação ao consumidor |
| Tratamento e integração de dados | 3 | Limpeza auditável, integração ANP–IBGE e validação do cruzamento |
| Análises e visualizações | 3 | Indicadores corretos, comparações consistentes e gráficos interpretados |
| Conclusões e comunicação | 2 | Resposta baseada em resultados, limitações e documentação |

O enunciado valoriza complexidade de obtenção, limpeza ou integração e uso consistente de ferramentas como Dask, Databricks e SQL. A expectativa de profundidade aumenta com o tamanho do grupo. A entrega exigida é um Jupyter notebook com identificação, explicações em Markdown e códigos executados, enviado pelo Blackboard.

Não há exigência informada de dashboard, aplicação, site, apresentação separada, modelo preditivo ou volume mínimo de dados. Não adicione esses itens ao escopo principal.

## 3. Fontes e aquisição

### 3.1. ANP: preços por estabelecimento

Fonte oficial:
https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/serie-historica-de-precos-de-combustiveis

Na seção “Dados semanais agrupados por semestre”, categoria “Combustíveis automotivos”, obter:

| Ano | Períodos |
| --- | --- |
| 2023 | 1º e 2º semestres |
| 2024 | 1º e 2º semestres |
| 2025 | 1º e 2º semestres |

Usar os seis arquivos semestrais como fonte preferencial. Se não estiverem acessíveis, os arquivos mensais de “Etanol Hidratado + Gasolina C” são uma alternativa, desde que cubram os 36 meses. Não concatenar arquivos mensais e semestrais sobrepostos.

Obter também os metadados/dicionário disponibilizados nessa página e consultar a metodologia da pesquisa. Resolver os links reais na página oficial; não inventar URLs de download.

Manter os arquivos originais em `data/raw/anp/`. Esperam-se campos equivalentes a UF, município, estabelecimento, CNPJ, produto, data de coleta, valor de venda, unidade e bandeira, mas o esquema efetivo deve ser inspecionado. Não presumir que todas as colunas existam ou tenham nomes idênticos entre arquivos.

### 3.2. IBGE: IPCA

Tabela oficial do SIDRA:
https://sidra.ibge.gov.br/tabela/1737

Página de referência:
https://www.ibge.gov.br/estatisticas/economicas/precos-e-custos/9256-indice-de-precos-ao-consumidor-amplo.html

- Território: Brasil.
- Variável obrigatória: IPCA — Número-índice, base dezembro de 1993 = 100.
- Período obrigatório: janeiro de 2023 a dezembro de 2025, 36 observações mensais.
- Variação mensal é opcional; não é necessária para corrigir os preços se o número-índice estiver disponível.
- É permitido obter os dados por API oficial do IBGE, verificando antes os identificadores e o esquema da resposta.
- Salvar a resposta original em `data/raw/ibge/` e produzir uma tabela limpa com `ano_mes` e `ipca_indice`.
- Não confundir IPCA com IPCA-15, INPC ou inflação apenas do subitem gasolina.

### 3.3. Proveniência

Criar um manifesto legível contendo arquivo, instituição, URL efetivamente usada, data/hora real de aquisição, tamanho, SHA-256 e período observado no conteúdo. Diferenciar arquivos fornecidos pela usuária de arquivos baixados pelo projeto. Para arquivos fornecidos, não inventar a data original de download.

Priorizar arquivos já existentes em `data/raw/`. Downloads devem ter timeout, tentativas limitadas e verificação de conteúdo para não salvar páginas HTML como CSV. Permitir executar a análise sem rede depois de obter as bases.

## 4. Stack e organização

Para um repositório local novo, a preferência é **Python, Dask DataFrame, Parquet, DuckDB/SQL, pandas e Matplotlib/Seaborn**. Dask trata os arquivos brutos; DuckDB consulta os dados tratados; pandas é apropriado para tabelas agregadas e gráficos. Não carregar toda a base em pandas apenas para convertê-la depois em Dask.

Se o repositório já estiver preparado para PySpark/Databricks, manter essa stack como alternativa válida, substituindo Dask e DuckDB por PySpark e Spark SQL. Escolher uma rota principal e documentá-la; não implementar duas pipelines redundantes. Não introduzir infraestrutura distribuída apenas para aumentar a complexidade.

Estrutura sugerida, adaptável ao repositório:

```text
README.md
PROJETO_COMBUSTIVEIS.md
pyproject.toml ou requirements.txt
.gitignore
config.yaml
notebooks/projeto_combustiveis.ipynb
src/combustiveis/
scripts/download_data.py
scripts/run_pipeline.py
tests/
data/raw/anp/
data/raw/ibge/
data/processed/
outputs/figures/
outputs/tables/
outputs/quality/
docs/fontes_e_metodologia.md
```

- Código e texto em português quando isso ajudar a leitura; nomes consistentes.
- Caminhos relativos à raiz do projeto, sem caminhos pessoais absolutos.
- Dependências compatíveis e ambiente reproduzível; registrar versões efetivamente usadas.
- Ignorar dados volumosos, ambientes virtuais, caches e segredos no Git.
- Versionar código, documentação, pequenos resultados e o notebook executado, observando limites do repositório.
- Não adicionar Git LFS, Docker, serviços pagos ou credenciais sem necessidade.
- Notebook com acesso às funções do projeto, mas com etapas e decisões metodológicas visíveis e explicadas.

## 5. Tratamento e auditoria

### 5.1. Inspeção

Relatar por arquivo e no total: linhas, colunas, tipos, intervalo temporal, UFs, categorias de produto, unidades e ausentes nos campos essenciais. Conferir separador e codificação reais. Tratar vírgula decimal e datas brasileiras explicitamente.

### 5.2. Limpeza

- Normalizar nomes das colunas e categorias, preservando rastreabilidade do valor original quando relevante.
- Preservar CNPJ como texto, inclusive zeros à esquerda. Padronizar sem pontuação para pareamento e verificar consistência.
- Converter datas e valores com contagem de falhas de conversão.
- Identificar arquivos sobrepostos e duplicatas exatas antes da análise.
- Investigar repetições em CNPJ + produto + data. Só remover ou agregar após entender sua origem; registrar regra e quantidade afetada.
- Aplicar os filtros de período, estados, produto e unidade no processamento.
- Excluir preços inválidos, não numéricos ou não positivos das análises de preço, com contagem e motivo.
- Investigar extremos sem apagar automaticamente preços legítimos. Evitar cortes arbitrários ou winsorização silenciosa.
- Não imputar preço ou CNPJ para fabricar observações ou continuidade.
- Não excluir linhas por ausentes em colunas que a análise não utiliza.
- Gerar relatório de qualidade com contagens por etapa e regras de exclusão mutuamente claras, evitando dupla contagem.

### 5.3. Integração

Derivar `ano_mes` da data da ANP e integrar ao IPCA por essa chave. Exigir uma única linha de IPCA por mês, índices positivos e cobertura dos 36 meses. Validar cardinalidade muitos-para-um, contagem antes/depois e ausência de registros sem correspondência no recorte.

### 5.4. Correção monetária

Expressar os preços em reais de dezembro de 2025:

```text
preco_real_dez2025 = preco_nominal_mes × (ipca_dez2025 / ipca_mes)
```

Explicar que o IPCA nacional é uma referência geral de poder de compra, aplicada igualmente aos quatro estados; não mede a inflação específica de cada UF nem isola causas econômicas do preço dos combustíveis.

## 6. Agregação e comparabilidade

Para a comparação principal:

1. Calcular a média dos preços coletados por CNPJ + produto + mês.
2. Calcular a média desses preços mensais dos postos por UF + produto + mês, dando peso igual a cada posto observado naquele mês.
3. Reportar também número de postos, número de coletas e medidas de dispersão.

Explicar que se trata de médias dos estabelecimentos pesquisados, sem ponderação por volume vendido. Não apresentá-las como reprodução automática da média oficial da ANP nem como censo de todos os postos. Se a metodologia oficial sugerir outra regra adequada, documentar a escolha e manter consistência.

Nas comparações municipais, definir cobertura mínima transparente e verificar sua sensibilidade. Evitar rankings de municípios baseados em uma única coleta.

Para a razão etanol/gasolina, preferir pareamento por posto e mesma data de coleta. Usar apenas pares com os dois produtos e preços válidos. Se a cobertura exigir pareamento mensal, explicar a mudança e suas limitações. Nunca misturar gasolina comum e aditivada.

## 7. Perguntas analíticas e figuras

Produzir aproximadamente seis figuras centrais; painéis por produto ou estado são permitidos. Cada figura deve ter pergunta, título informativo, período, unidades, legenda, fonte e interpretação em Markdown baseada nos resultados reais.

### A. Evolução nominal e real

Como evoluíram os preços mensais de cada combustível nos quatro estados? Apresentar séries nominais e corrigidas. Calcular variações entre janeiro de 2023 e dezembro de 2025, identificando claramente os meses comparados.

### B. Combustíveis versus inflação

Comparar as séries de preços nominais e o IPCA com base comum janeiro de 2023 = 100. Identificar produtos/estados cuja variação acumulada ficou acima ou abaixo da inflação no intervalo. Não escolher apenas meses favoráveis a uma narrativa.

### C. Diferenças entre estados

Medir diferenças absolutas e percentuais entre estados ao longo do tempo, usando a mesma definição de preço. Verificar se a ordenação é estável ou se muda. Evitar uma conclusão permanente baseada em um único mês.

### D. Dispersão dos preços

Investigar a distribuição dos preços entre postos dentro de cada estado, com desvio-padrão, intervalo interquartil e/ou coeficiente de variação. Comparar meses equivalentes ou distribuições de preços mensais dos postos. Não misturar toda a variação temporal com dispersão espacial sem explicar.

### E. Relação etanol/gasolina

Analisar a distribuição da razão de preços de pares válidos, sua evolução e diferenças entre estados. Se usar a referência de 70%, apresentá-la como cenário simplificado de eficiência relativa, não como regra universal. Uma sensibilidade com 65%, 70% e 75% é um complemento possível. Explicar que a escolha econômica depende do consumo específico do veículo.

### F. Mudança da amostra de postos

Comparar a evolução observada com todos os postos disponíveis à de um painel de postos com cobertura comparável, por UF e produto. Primeiro medir quantos aparecem nos 36 meses. Se a exigência for inviável, adotar cobertura alta explicitamente definida e/ou comparação com postos presentes nos dois meses extremos; não chamar um painel incompleto de balanceado. Exibir cobertura e perda de amostra.

O objetivo é verificar a sensibilidade dos resultados à composição dos estabelecimentos observados. O painel não elimina todos os vieses e pode selecionar postos com presença mais estável na pesquisa.

Uma análise municipal pode entrar como complemento se não prejudicar a conclusão das seis análises principais.

## 8. Rigor das conclusões

- Responder à pergunta principal com números calculados e referências às figuras/tabelas.
- Diferenciar associação, descrição e causalidade. O desenho não permite atribuir mudanças a impostos, governos, petróleo ou políticas sem análise adicional.
- Discutir cobertura geográfica e temporal, composição da amostra, frequência das coletas e ausentes.
- Os quatro estados não necessariamente terão a mesma cobertura; quantificar isso.
- Não tratar observações semanais repetidas do mesmo posto como estabelecimentos independentes.
- Não acrescentar testes estatísticos apenas para parecer sofisticado. Se houver intervalos ou testes, justificar a unidade amostral e a dependência temporal.
- Resultados pequenos, nulos ou diferentes do esperado são válidos. Não ajustar o método para obter uma conclusão desejada.

## 9. Notebook final

Organizar com narrativa legível nesta ordem:

1. Título, autora e disciplina.
2. Resumo dos resultados, escrito somente depois da execução.
3. Problema público, pergunta e recorte.
4. Fontes, metodologia, dicionário resumido e proveniência.
5. Ambiente e carregamento.
6. Auditoria e tratamento dos dados.
7. Integração e correção monetária.
8. Cobertura e definição dos indicadores.
9. Análises A–F, com interpretação após cada figura.
10. Verificações de robustez e limitações.
11. Conclusão objetiva, com três a cinco achados quantitativos se os dados os sustentarem.
12. Referências e instruções de reprodução.

Usar português formal, objetivo e natural. Como o trabalho é individual, evitar “nós fizemos” e atribuições a um grupo. Preferir construções como “A análise considera...”. Não preencher interpretações com frases genéricas.

O notebook deve executar do início ao fim em kernel limpo, a partir dos arquivos brutos disponíveis e do ambiente documentado, gerando os dados tratados quando necessário. Não depender de execução manual anterior de células ou de resultados antigos em cache. Downloads podem ser uma etapa anterior explícita.

## 10. Validação e entrega

Implementar poucos testes significativos, cobrindo:

- Conversão de valores monetários brasileiros e datas.
- Correção pelo IPCA, inclusive fator 1 em dezembro de 2025.
- Unicidade do IPCA e preservação das linhas no cruzamento.
- Peso igual por posto na agregação mensal.
- Pareamento correto de produtos sem multiplicação de linhas.
- Comportamento explícito diante de dados inválidos ou ausentes.

Dados sintéticos são permitidos exclusivamente em testes identificados como tal; nunca na análise final.

Critérios de conclusão:

- [ ] Fontes reais obtidas e documentadas; nenhuma URL ou execução inventada.
- [ ] Cobertura dos seis semestres e 36 meses de IPCA validada no conteúdo.
- [ ] Limpeza e perdas quantificadas.
- [ ] Cruzamento ANP–IBGE validado.
- [ ] Indicadores e unidades consistentes.
- [ ] Análises A–F concluídas, ou inviabilidade de alguma delas demonstrada com evidência.
- [ ] Figuras e tabelas exportadas com nomes claros.
- [ ] Conclusões escritas a partir dos resultados executados.
- [ ] Testes relevantes aprovados.
- [ ] Notebook executado em kernel limpo e salvo com saídas, sem erros.
- [ ] README com comandos reais para instalar, obter dados, processar e executar o notebook.
- [ ] Autora consegue acompanhar o raciocínio pelo notebook, sem precisar ler toda a biblioteca auxiliar.
- [ ] Nenhuma credencial, arquivo bruto volumoso ou caminho pessoal incluído indevidamente no Git.

Ao finalizar, informe os arquivos principais, os comandos executados, os resultados das validações, três a cinco achados reais e eventuais limitações ou bloqueios. Se o notebook não tiver sido executado integralmente, diga isso explicitamente e não apresente a entrega como concluída.
