# Lakehouse da economia latino-americana: crescimento, inflação e desemprego

Projeto final do curso *Da API ao Lakehouse, no Databricks*. O dado vai da API do Banco Mundial até a Gold, no
Databricks Free Edition, com arquitetura medalhão, Unity Catalog, MERGE idempotente e um Job descrito em `databricks.yml`.

## A API

**World Bank Indicators API v2**: `https://api.worldbank.org/v2/country/{países}/indicator/{indicador}?format=json&date=2000:2024&per_page=200&page=N`

- **Sem chave**, então o requisito 10 não se aplica e não há segredo nenhum no repositório.
- **Por que essa API:** antes de escolher, testei várias APIs de dentro do Free Edition, que só deixa sair para alguns domínios. As do Banco Central (SGS e Olinda), do IBGE e da Câmara foram bloqueadas (`NameResolutionError`). A do Banco Mundial respondeu.
- **Formato:** um array com dois elementos, `[metadados, registros]`.
  - Os metadados trazem `page`, `pages`, `per_page`, `total` e `lastupdated`.
  - Cada registro traz `indicator`, `country`, `countryiso3code`, `date` (o ano, como texto) e `value` (número ou `null`).
- **Paginação:** com `per_page = 200` e 500 registros por indicador, cada indicador vem em 3 páginas.
- **Fatia:** o **indicador**, que vira o parâmetro da Bronze.

| Indicador | O que mede |
|---|---|
| `NY.GDP.MKTP.KD.ZG` | Crescimento do PIB (% anual) |
| `FP.CPI.TOTL.ZG` | Inflação, preços ao consumidor (% anual) |
| `SL.UEM.TOTL.ZS` | Desemprego (% da força de trabalho) |
| `NY.GDP.PCAP.CD` | PIB per capita (US$ correntes) |

**Recorte:** 20 países da América Latina, de 2000 a 2024. São 4 × 20 × 25 = 2.000 registros na API, e 1.936 com valor na Silver.

## A pergunta de negócio

> De 2000 a 2024, quais países da América Latina conseguiram crescer com a inflação sob controle, e em quais anos o Brasil foi melhor ou pior que a região?

## Mapa de evidências (requisitos da entrega)

| # | Requisito | Onde conferir |
|---|---|---|
| 1 | Catálogo `economia` com `bronze`, `silver`, `gold` e o volume `landing` | [notebooks/00_setup.sql](notebooks/00_setup.sql) |
| 2 | Extração para a landing, em pastas, conferida contra a API | [notebooks/01_extract.py](notebooks/01_extract.py): soma das páginas = `total` da API = 500 por indicador ([Conferências](#conferências-entre-camadas)) |
| 3 | Bronze parametrizada pelo widget `indicador` | [notebooks/02_bronze.py](notebooks/02_bronze.py): landing, tabela e checkpoint saem do parâmetro. No Job, 4 tasks com o mesmo notebook |
| 4 | Silver com contrato, `COMMENT`, grão, tipos, escopo contado e `MERGE` com versão | [notebooks/03_silver.py](notebooks/03_silver.py) e [As decisões](#as-decisões): o 2º `MERGE` mexe em 0 linhas |
| 5 | Pelo menos 3 regras de data quality a partir do dado | [notebooks/03_silver.py](notebooks/03_silver.py) e [Data quality](#data-quality-silver): 4 regras, com a contagem de violações e a ação de cada uma |
| 6 | Pelo menos 2 tabelas Gold em SQL, com `COMMENT` e conferência contra a Silver | [notebooks/04_gold.sql](notebooks/04_gold.sql): `desempenho_paises` e `brasil_vs_regiao`, e um `raise_error` que falha o Job se a soma divergir |
| 7 | Repositório no GitHub, pelo Git folder, com commits ao longo do trabalho | histórico da branch `main`, com um commit por etapa |
| 8 | Job no bundle, com parâmetros do Job e da task, `depends_on` e execução completa | [databricks.yml](databricks.yml) e [Job](#job) |
| 9 | README com a API, a pergunta, as camadas e as decisões | este arquivo |
| 10 | Chave de API fora do repositório | a API do Banco Mundial não usa chave. O host do workspace também fica fora (perfil da CLI e `.gitignore`) |

## O desenho das camadas

```
API Banco Mundial ──► 01_extract ──► landing ──► 02_bronze ──► bronze.wb_<indicador> ──► 03_silver ──► silver.indicadores_pais_ano ──► 04_gold ──► gold.desempenho_paises
                                                                                                                                                   gold.brasil_vs_regiao
```

| Camada | Objeto | Grão | Conferência |
|---|---|---|---|
| landing | `/Volumes/economia/bronze/landing/worldbank/indicador=<id>/lastupdated=<data>/pagina_NNN.json` | 1 arquivo = 1 página da resposta | soma das páginas = `total` da API = países × anos |
| bronze | `economia.bronze.wb_<indicador>`, via Auto Loader `binaryFile` | 1 linha = 1 página, com o JSON inteiro em `conteudo` | arquivos e registros na Bronze = na landing |
| silver | `economia.silver.indicadores_pais_ano` | 1 linha = 1 indicador de 1 país em 1 ano | linhas na Silver = Bronze explodida − escopo − regras 2 e 3 |
| gold | `economia.gold.desempenho_paises`, `economia.gold.brasil_vs_regiao` | país; indicador × ano | contagem e soma dos valores = Silver |

## As decisões

- **Bronze guarda o JSON inteiro:** a resposta é um array misto (`[objeto, array]`), que o leitor JSON não separa em linhas de forma confiável. Guardar a página inteira como texto é a forma mais fiel de "como veio". Quem abre o array, com um schema explícito, é a Silver.
- **Grão da Silver:** 1 linha = 1 indicador de 1 país em 1 ano, o grão que a API entrega.
- **Chave do MERGE:** `(indicador_id, pais_iso3, ano)`. O código ISO3 do país é estável. O nome não é.
- **Versão:** o campo `lastupdated` que a própria API devolve, ou seja, a data em que o Banco Mundial publicou a base.
  - Uma publicação nova vira uma pasta nova na landing, com `lastupdated=<data>`. O Auto Loader lê só essa pasta, e o MERGE atualiza porque `s.versao > t.versao`.
  - A mesma publicação lida de novo mexe em **0 linhas**.
  - Detalhe: `lastupdated` vale para a base inteira, não para cada registro. Quando ela muda, todas as linhas do indicador ganham versão nova, o que é correto, porque o Banco Mundial pode revisar qualquer ano.
- **Escopo:** só os indicadores do parâmetro, só de 2000 a 2024, e **só linhas com valor**.
  - A API devolve uma linha para todo país-ano, mesmo sem dado (`"value": null`). Essa linha não é uma observação.
  - Contagens:

| Etapa | Linhas |
|---|---|
| Registros explodidos da Bronze | 2.000 |
| Indicadores do parâmetro, dentro do período | 2.000 |
| Com valor (sai quem veio com `value: null`) | 1.936 |
| Após manter só a versão mais nova por chave | 1.936 |
| Na Silver, depois das regras 2 e 3 | **1.936** |

  As 64 linhas sem valor são 60 de inflação (a Silver tem inflação para 19 dos 20 países) e 4 de PIB per capita.
- **Tipos:** `date` passa de texto para `INT` (`ano`), `value` para `DOUBLE` e `lastupdated` para `DATE`.
- **Idempotência em cada camada:**
  - Landing: a pasta leva o `lastupdated`, e se a pasta já existe nada é baixado. A extração grava numa pasta temporária e só move para a landing depois da conferência.
  - Bronze: o checkpoint do Auto Loader.
  - Silver: o MERGE com versão.
  - Gold: o `CREATE OR REPLACE`.

## Data quality (Silver)

| # | Regra | Linhas que violam | O que acontece |
|---|---|---|---|
| 1 | chave `(indicador_id, pais_iso3, ano)` sem nulo e sem repetição | 0 | Job falha |
| 2 | ano não está no futuro | 0 | sai da Silver |
| 3 | valor dentro do limite possível (desemprego entre 0 e 100%, PIB per capita > 0, inflação > -100%) | 0 | sai da Silver |
| 4 | valor dentro da faixa típica (inflação entre -5% e 50%; crescimento do PIB entre -15% e 15%) | 17 (9 de inflação, 8 de PIB) | fica, com `dq_valor_extremo = true` |

Olhei o dado antes de escrever as regras (seção 4 do `03_silver`). As 17 linhas que a regra 4 marca são **história, não erro**:

| Indicador | Linhas marcadas | O que aconteceu |
|---|---|---|
| Inflação | Argentina 2019, 2022, 2023, 2024 (até 219,9%) | crise cambial e inflacionária argentina |
| Inflação | Venezuela 2014–2016 (até 254,9%) | hiperinflação venezuelana |
| Inflação | Equador 2000 (96,1%) | crise que levou à dolarização |
| Inflação | República Dominicana 2004 (51,5%) | crise bancária de 2003–2004 |
| PIB | Venezuela 2004 (+18,2%) e 2016–2020 (até -29,8%) | boom do petróleo e depois o colapso econômico |
| PIB | Panamá 2020 (-17,8%) e 2021 (+16,5%) | pandemia e a recuperação seguinte |

Por isso a regra 4 só marca a linha em vez de tirá-la, e a Gold usa a **mediana** da inflação, não a média.

**Idempotência:** o primeiro MERGE inseriu 1.936 linhas. O segundo, com a mesma Bronze, mexeu em **0** (`num_affected_rows = 0`).

## Limitações conhecidas

- **`lastupdated` é da base inteira, não do registro.** Quando o Banco Mundial republica a base, todas as linhas do indicador ganham versão nova, mesmo as que não mudaram. O `MERGE` atualiza todas, o que é correto, mas não diz quais valores de fato foram revisados.
- **Dados faltantes da fonte.** Cuba não tem inflação na API, e por isso aparece como `cresceu_com_inflacao_controlada = false`. A Argentina e a Venezuela têm anos de inflação sem dado. A Gold não inventa valor: usa o que existe e mostra a contagem.
- **Critério da Gold.** "Inflação controlada" (mediana <= 6%) e "crescimento" (média >= 3%) são cortes escolhidos para responder à pergunta, e não uma definição oficial. O Brasil fica fora por pouco nos dois.
- **Juntar países pela mediana** esconde o tamanho de cada economia: o Brasil e o Haiti pesam igual na mediana da região.
- **Recorte fixo de 20 países**, definido em `PAISES` no `01_extract.py`. Para incluir outro país, é preciso mudar o código e baixar de novo.

## Como rodar

### Pré-requisitos
- Uma conta no [Databricks Free Edition](https://login.databricks.com) (Personal, não o trial).
- A [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) instalada (versão 0.218 ou mais nova, que tem o `bundle`).
- Git.

### Passo a passo

1. Clone o repositório:

   ```bash
   git clone https://github.com/Surmani/lakehouse-economia.git
   cd lakehouse-economia
   ```

2. Autentique a CLI no seu workspace. O comando abre o navegador para o login e grava um perfil local em `~/.databrickscfg`, fora do repositório:

   ```bash
   databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse
   ```

3. Crie o catálogo, os schemas e os volumes uma vez só: rode o notebook `notebooks/00_setup.sql` no workspace, ou cole os comandos dele no SQL Editor.

4. Valide e faça o deploy do bundle. Ele cria o Job `pipeline-economia` no workspace. Também dá para fazer o deploy sem terminal: abra o `databricks.yml` no Git folder do workspace e use o painel de deploy, ao lado do arquivo.
   O host do workspace fica no perfil da CLI e não no `databricks.yml`, para o endereço não ir para o repositório público.

   ```bash
   databricks bundle validate --profile lakehouse
   databricks bundle deploy --profile lakehouse
   ```

5. Rode o Job pela CLI, ou em **Jobs & Pipelines › [dev seu_usuario] pipeline-economia › Run now**:

   ```bash
   databricks bundle run pipeline_economia --profile lakehouse
   ```

O Job roda em computação serverless e não precisa de cluster. Uma execução completa baixa os 4 indicadores, atualiza as 4 Bronzes, faz o MERGE na Silver e recria as 2 tabelas Gold:

```
extract_<indicador> (×4) ──► bronze_<indicador> (×4) ──► silver ──► gold
```

| Parâmetro | Nível | Padrão | Para que serve |
|---|---|---|---|
| `ano_inicio` | Job | `2000` | primeiro ano pedido à API |
| `ano_fim` | Job | `2024` | último ano pedido à API |
| `indicadores` | Job | os 4 códigos | indicadores que a Silver junta |
| `indicador` | task | um código por task | a fatia da extração e da Bronze |

Rodar o Job de novo não duplica nada. A extração vê que a pasta `lastupdated=` já existe, o Auto Loader não relê arquivo, o MERGE mexe em 0 linhas e a Gold é recriada igual.

### Estrutura

```
lakehouse-economia/
├── databricks.yml                       # bundle: o Job, os parâmetros, as dependências, o agendamento e o retry
├── notebooks/
│   ├── 00_setup.sql                     # catálogo economia, schemas bronze/silver/gold e volumes
│   ├── 01_extract.py                    # API → landing, com conferência contra o total da API
│   ├── 02_bronze.py                     # Auto Loader, parametrizado por indicador
│   ├── 03_silver.py                     # contrato, data quality e MERGE com versão
│   └── 04_gold.sql                      # 2 tabelas Gold em SQL, com conferência contra a Silver
├── Economia América Latina.lvdash.json  # dashboard AI/BI (extra) em cima da Gold
├── docs/images/                         # prints do run do Job e do dashboard
├── .gitignore                           # ignora .databricks/ (estado local do bundle)
└── README.md
```

## Resultados

### Conferências entre camadas

| Camada | PIB | Inflação | Desemprego | PIB per capita | Total | Como confere |
|---|---:|---:|---:|---:|---:|---|
| API (`total` informado) | 500 | 500 | 500 | 500 | 2.000 | metadados da resposta |
| Landing (soma das páginas) | 500 | 500 | 500 | 500 | 2.000 | = `total` e = 20 países × 25 anos |
| Bronze (registros nas páginas) | 500 | 500 | 500 | 500 | 2.000 | = landing; 3 arquivos por indicador |
| Silver (com valor) | 500 | 440 | 500 | 496 | 1.936 | = Bronze − 64 `value: null`; 2º `MERGE` = 0 linhas |
| Gold (`observacoes`, `paises_com_dado`) | | | | | 1.936 | contagem e soma dos valores = Silver nas duas tabelas |

### Quem cresceu com inflação controlada? (`gold.desempenho_paises`)

O critério é crescimento médio do PIB >= 3% ao ano e inflação mediana <= 6%. **12 dos 20 países** passam.

| # | País | Crescimento médio | Inflação mediana | Anos com inflação > 10% | PIB per capita 2000 → 2024 (US$) |
|---|---|---|---|---|---|
| 1 | Panamá | 5,79% | 1,50% | 0 | 3.975 → 19.161 |
| 2 | República Dominicana | 4,71% | 4,83% | 3 | 2.831 → 10.876 |
| 3 | Peru | 4,16% | 2,94% | 0 | 1.945 → 8.526 |
| … | | | | | |
| 14 | **Brasil** | **2,38%** | **6,20%** | 1 | 3.767 → 10.311 |
| 17 | Argentina | 1,72% | 53,55% | 7 | 7.637 → 13.970 |
| 19 | Haiti | 0,87% | 11,50% | 15 | 821 → 2.060 |
| 20 | Venezuela | -2,10% | 34,41% | 8 | 4.776 → 4.244 |

- O **Panamá** foi o melhor caso: o maior crescimento com a menor inflação.
- O **Peru** cresceu acima de 4% sem nenhum ano de inflação acima de 10%.
- A **Venezuela** é o único país que terminou o período mais pobre do que começou.
- O **Brasil** ficou fora por pouco nos dois critérios: cresceu 2,38% (o critério é 3%) e teve inflação mediana de 6,20% (o critério é 6%).
- **Cuba** aparece como `false` porque a API não tem inflação para ela. Sem o dado, o critério não é avaliado.

### Brasil contra a região (`gold.brasil_vs_regiao`)

- **Crescimento:** o Brasil cresceu acima da mediana latino-americana em só **9 dos 25 anos**. O pior momento foi a recessão de 2015–2016 (-3,55% e -3,28%), quando a mediana da região ainda crescia cerca de 3% e 2,3%.
  - Em 2020 o Brasil caiu menos que a região (-3,28% contra -7,91%), mas em 2021 a recuperação foi menor (4,76% contra 9,73%).
- **Inflação:** a inflação brasileira ficou acima da mediana da região em **18 dos 25 anos**. Ficou bem abaixo em 2007–2008 e em 2023.

**Resposta à pergunta:** Panamá, Peru e República Dominicana foram os que mais cresceram com inflação sob controle. O Brasil cresceu menos que a região na maior parte do período e quase sempre com inflação um pouco maior.

### Job

Deploy feito pela CLI (`databricks bundle validate`, `deploy` e `run` com `--profile lakehouse`). O run completo do Job `[dev] pipeline-economia` terminou com **TERMINATED SUCCESS** e as 10 tasks verdes em cerca de 2 minutos.

Esse run aconteceu com a landing já preenchida e serve como prova de idempotência do pipeline inteiro:

- os 4 extracts terminaram com `sem novidade`, porque o `lastupdated` da API já estava na landing;
- as bronzes não encontraram arquivos novos (checkpoint do Auto Loader);
- o MERGE da Silver afetou 0 linhas;
- a Gold foi recriada e a conferência com a Silver passou.

![Run do Job com todas as tasks verdes](docs/images/job_run.png)

O Job também tem **agendamento diário às 06:00** (horário de Brasília), deixado **pausado** de propósito para não consumir a cota da Free Edition, e **retry** nas 4 extrações (2 tentativas, com 1 minuto de intervalo), porque a API do Banco Mundial às vezes dá timeout. Os dois estão no `databricks.yml`.

### Dashboard (extra)

Dashboard AI/BI no próprio Databricks, salvo no repositório como [`Economia América Latina.lvdash.json`](Economia%20Am%C3%A9rica%20Latina.lvdash.json). Ele lê só as tabelas Gold, e os contadores da Silver servem de conferência.

- **KPIs**: o Brasil é o 14º de 20 em crescimento, ficou acima da mediana do PIB em 9 de 25 anos e acima da mediana da inflação em 18 de 25; 12 países cresceram com inflação controlada; a Silver tem 1.936 observações, com 17 valores extremos sinalizados.
- **Ranking de crescimento**: barras por país, com o Brasil destacado.
- **Crescimento × inflação**: dispersão que separa os países que atingiram o critério.
- **Brasil × mediana da região**: linhas por ano, com filtro de indicador.
- **Detalhe por país**: tabela com todos os indicadores.

![Dashboard: título, KPIs e ranking de crescimento](docs/images/dashboard_1.png)

![Dashboard: crescimento × inflação e Brasil × mediana da região](docs/images/dashboard_2.png)

![Dashboard: detalhe por país](docs/images/dashboard_3.png)