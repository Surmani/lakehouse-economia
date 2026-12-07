# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 · Gold: uma pergunta por tabela (requisito 6)
# MAGIC
# MAGIC **Pergunta de negócio:** *de 2000 a 2024, quais países da América Latina conseguiram crescer com a inflação sob
# MAGIC controle, e em quais anos o Brasil foi melhor ou pior que a região?* É a pergunta de quem decide onde investir ou
# MAGIC abrir operação na região.
# MAGIC
# MAGIC | Tabela | Pergunta | Grão |
# MAGIC |---|---|---|
# MAGIC | `gold.desempenho_paises` | Quais países cresceram mais, com inflação controlada? | país |
# MAGIC | `gold.brasil_vs_regiao` | Em cada ano e indicador, o Brasil ficou acima ou abaixo da mediana da região? | indicador × ano |
# MAGIC
# MAGIC Para a inflação, a Gold usa a **mediana**, e não a média. As hiperinflações marcadas na Silver (`dq_valor_extremo`)
# MAGIC são reais, mas uma só delas puxaria a média para cima. As linhas marcadas **entram** nas tabelas, e as colunas
# MAGIC `obs_valor_extremo` mostram quantas são.

# COMMAND ----------

SILVER = "economia.silver.indicadores_pais_ano"
PIB, INFLACAO, DESEMPREGO, PIB_PC = "NY.GDP.MKTP.KD.ZG", "FP.CPI.TOTL.ZG", "SL.UEM.TOTL.ZS", "NY.GDP.PCAP.CD"

def comentar_colunas(tabela, comentarios):
    for coluna, texto in comentarios.items():
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {coluna} COMMENT '{texto}'")

# COMMAND ----------

# MAGIC %md ## Tabela 1 · desempenho_paises

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE economia.gold.desempenho_paises
COMMENT 'Quais países da América Latina cresceram mais com inflação controlada, de 2000 a 2024? 1 linha = país. Fonte: silver.indicadores_pais_ano'
AS
WITH por_pais AS (
  SELECT
    pais_iso3,
    any_value(pais_nome)                                                    AS pais_nome,
    count(*)                                                                AS observacoes,
    sum(valor)                                                              AS soma_valor,
    count_if(dq_valor_extremo)                                              AS obs_valor_extremo,
    avg(valor)          FILTER (WHERE indicador_id = '{PIB}')               AS crescimento_medio_pct,
    median(valor)       FILTER (WHERE indicador_id = '{INFLACAO}')          AS inflacao_mediana_pct,
    count_if(indicador_id = '{INFLACAO}' AND valor > 10)                    AS anos_inflacao_acima_10pct,
    avg(valor)          FILTER (WHERE indicador_id = '{DESEMPREGO}')        AS desemprego_medio_pct,
    min_by(valor, ano)  FILTER (WHERE indicador_id = '{PIB_PC}')            AS pib_per_capita_inicio_usd,
    max_by(valor, ano)  FILTER (WHERE indicador_id = '{PIB_PC}')            AS pib_per_capita_fim_usd
  FROM {SILVER}
  GROUP BY pais_iso3
)
SELECT
  rank() OVER (ORDER BY crescimento_medio_pct DESC NULLS LAST)              AS ranking_crescimento,
  pais_iso3,
  pais_nome,
  round(crescimento_medio_pct, 2)                                           AS crescimento_medio_pct,
  round(inflacao_mediana_pct, 2)                                            AS inflacao_mediana_pct,
  anos_inflacao_acima_10pct,
  round(desemprego_medio_pct, 2)                                            AS desemprego_medio_pct,
  round(pib_per_capita_inicio_usd, 0)                                       AS pib_per_capita_inicio_usd,
  round(pib_per_capita_fim_usd, 0)                                          AS pib_per_capita_fim_usd,
  coalesce(crescimento_medio_pct >= 3 AND inflacao_mediana_pct <= 6, false) AS cresceu_com_inflacao_controlada,
  observacoes,
  soma_valor,
  obs_valor_extremo
FROM por_pais
""")

comentar_colunas("economia.gold.desempenho_paises", {
    "ranking_crescimento": "Posição pelo crescimento médio do PIB (1 = maior)",
    "crescimento_medio_pct": "Média do crescimento anual do PIB no período, em %",
    "inflacao_mediana_pct": "Mediana da inflação anual no período, em % (mediana por causa das hiperinflações)",
    "anos_inflacao_acima_10pct": "Anos com inflação acima de 10%",
    "desemprego_medio_pct": "Média do desemprego no período, em % da força de trabalho",
    "pib_per_capita_inicio_usd": "PIB per capita no primeiro ano com dado, em US$ correntes",
    "pib_per_capita_fim_usd": "PIB per capita no último ano com dado, em US$ correntes",
    "cresceu_com_inflacao_controlada": "true se crescimento médio >= 3% e inflação mediana <= 6%",
    "observacoes": "Linhas da Silver usadas (todos os indicadores); usada na conferência",
    "soma_valor": "Soma dos valores da Silver do país; usada na conferência",
    "obs_valor_extremo": "Linhas com dq_valor_extremo na Silver",
})

display(spark.sql("SELECT * EXCEPT (soma_valor) FROM economia.gold.desempenho_paises ORDER BY ranking_crescimento"))

# COMMAND ----------

# MAGIC %md ## Tabela 2 · brasil_vs_regiao

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE economia.gold.brasil_vs_regiao
COMMENT 'Em cada ano e indicador, o Brasil ficou acima ou abaixo da mediana da América Latina? 1 linha = indicador x ano. Fonte: silver.indicadores_pais_ano'
AS
WITH por_ano AS (
  SELECT
    indicador_id,
    any_value(indicador_nome)                              AS indicador_nome,
    ano,
    count(*)                                               AS paises_com_dado,
    sum(valor)                                             AS soma_valor,
    max(valor) FILTER (WHERE pais_iso3 = 'BRA')            AS valor_brasil,
    median(valor)                                          AS mediana_regiao,
    count_if(dq_valor_extremo)                             AS obs_valor_extremo
  FROM {SILVER}
  GROUP BY indicador_id, ano
)
SELECT
  indicador_id,
  indicador_nome,
  ano,
  round(valor_brasil, 2)                                  AS valor_brasil,
  round(mediana_regiao, 2)                                AS mediana_regiao,
  round(valor_brasil - mediana_regiao, 2)                 AS diferenca_brasil_mediana,
  valor_brasil > mediana_regiao                           AS brasil_acima_da_mediana,
  paises_com_dado,
  soma_valor,
  obs_valor_extremo
FROM por_ano
""")

comentar_colunas("economia.gold.brasil_vs_regiao", {
    "valor_brasil": "Valor do Brasil no indicador e ano (null se o Brasil não tem dado)",
    "mediana_regiao": "Mediana dos países da América Latina com dado no ano",
    "diferenca_brasil_mediana": "valor_brasil - mediana_regiao",
    "brasil_acima_da_mediana": "true se o Brasil ficou acima da mediana (bom para PIB, ruim para inflação e desemprego)",
    "paises_com_dado": "Países com valor na Silver; usada na conferência",
    "soma_valor": "Soma dos valores da Silver no indicador e ano; usada na conferência",
    "obs_valor_extremo": "Linhas com dq_valor_extremo na Silver",
})

display(spark.sql(f"""
  SELECT ano,
         max(valor_brasil)   FILTER (WHERE indicador_id = '{PIB}')      AS pib_brasil,
         max(mediana_regiao) FILTER (WHERE indicador_id = '{PIB}')      AS pib_mediana,
         max(valor_brasil)   FILTER (WHERE indicador_id = '{INFLACAO}') AS inflacao_brasil,
         max(mediana_regiao) FILTER (WHERE indicador_id = '{INFLACAO}') AS inflacao_mediana
  FROM economia.gold.brasil_vs_regiao GROUP BY ano ORDER BY ano
"""))

# COMMAND ----------

# MAGIC %md ## Conferência: Gold contra a Silver

# COMMAND ----------

conf = spark.sql(f"""
WITH s  AS (SELECT count(*) AS linhas, sum(valor) AS soma FROM {SILVER}),
     g1 AS (SELECT sum(observacoes) AS linhas, sum(soma_valor) AS soma FROM economia.gold.desempenho_paises),
     g2 AS (SELECT sum(paises_com_dado) AS linhas, sum(soma_valor) AS soma FROM economia.gold.brasil_vs_regiao)
SELECT 'desempenho_paises: linhas'    AS conferencia, CAST(s.linhas AS DOUBLE) AS silver, CAST(g1.linhas AS DOUBLE) AS gold FROM s, g1 UNION ALL
SELECT 'desempenho_paises: soma valor',              s.soma,                           g1.soma                          FROM s, g1 UNION ALL
SELECT 'brasil_vs_regiao: linhas',                   s.linhas,                         g2.linhas                        FROM s, g2 UNION ALL
SELECT 'brasil_vs_regiao: soma valor',               s.soma,                           g2.soma                          FROM s, g2
""")
display(conf)

# soma de DOUBLE em ordens diferentes pode diferir na última casa: tolerância relativa de 1e-9
divergentes = conf.where("gold IS NULL OR abs(silver - gold) > 1e-9 * greatest(abs(silver), 1)").count()
assert divergentes == 0, f"{divergentes} conferências da Gold não batem com a Silver"
print("Gold confere com a Silver ✔")