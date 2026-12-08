-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Gold: uma pergunta por tabela (requisito 6)
-- MAGIC
-- MAGIC **Pergunta de negócio:** *de 2000 a 2024, quais países da América Latina conseguiram crescer com a inflação sob
-- MAGIC controle, e em quais anos o Brasil foi melhor ou pior que a região?* É a pergunta de quem decide onde investir ou
-- MAGIC abrir operação na região.
-- MAGIC
-- MAGIC | Tabela | Pergunta | Grão |
-- MAGIC |---|---|---|
-- MAGIC | `gold.desempenho_paises` | Quais países cresceram mais, com inflação controlada? | país |
-- MAGIC | `gold.brasil_vs_regiao` | Em cada ano e indicador, o Brasil ficou acima ou abaixo da mediana da região? | indicador × ano |
-- MAGIC
-- MAGIC Para a inflação, a Gold usa a **mediana**, e não a média. As hiperinflações marcadas na Silver (`dq_valor_extremo`)
-- MAGIC são reais, mas uma só delas puxaria a média para cima. As linhas marcadas **entram** nas tabelas, e as colunas
-- MAGIC `obs_valor_extremo` mostram quantas são.
-- MAGIC
-- MAGIC Indicadores: `NY.GDP.MKTP.KD.ZG` (crescimento do PIB), `FP.CPI.TOTL.ZG` (inflação), `SL.UEM.TOTL.ZS` (desemprego),
-- MAGIC `NY.GDP.PCAP.CD` (PIB per capita).

-- COMMAND ----------

-- MAGIC %md ## Tabela 1 · desempenho_paises

-- COMMAND ----------

CREATE OR REPLACE TABLE economia.gold.desempenho_paises
COMMENT 'Quais países da América Latina cresceram mais com inflação controlada, de 2000 a 2024? 1 linha = país. Fonte: silver.indicadores_pais_ano'
AS
WITH por_pais AS (
  SELECT
    pais_iso3,
    any_value(pais_nome)                                                         AS pais_nome,
    count(*)                                                                     AS observacoes,
    sum(valor)                                                                   AS soma_valor,
    count_if(dq_valor_extremo)                                                   AS obs_valor_extremo,
    avg(valor)         FILTER (WHERE indicador_id = 'NY.GDP.MKTP.KD.ZG')         AS crescimento_medio_pct,
    median(valor)      FILTER (WHERE indicador_id = 'FP.CPI.TOTL.ZG')            AS inflacao_mediana_pct,
    count_if(indicador_id = 'FP.CPI.TOTL.ZG' AND valor > 10)                     AS anos_inflacao_acima_10pct,
    avg(valor)         FILTER (WHERE indicador_id = 'SL.UEM.TOTL.ZS')            AS desemprego_medio_pct,
    min_by(valor, ano) FILTER (WHERE indicador_id = 'NY.GDP.PCAP.CD')            AS pib_per_capita_inicio_usd,
    max_by(valor, ano) FILTER (WHERE indicador_id = 'NY.GDP.PCAP.CD')            AS pib_per_capita_fim_usd
  FROM economia.silver.indicadores_pais_ano
  GROUP BY pais_iso3
)
SELECT
  rank() OVER (ORDER BY crescimento_medio_pct DESC NULLS LAST)                 AS ranking_crescimento,
  pais_iso3,
  pais_nome,
  round(crescimento_medio_pct, 2)                                                AS crescimento_medio_pct,
  round(inflacao_mediana_pct, 2)                                                 AS inflacao_mediana_pct,
  anos_inflacao_acima_10pct,
  round(desemprego_medio_pct, 2)                                                 AS desemprego_medio_pct,
  round(pib_per_capita_inicio_usd, 0)                                            AS pib_per_capita_inicio_usd,
  round(pib_per_capita_fim_usd, 0)                                               AS pib_per_capita_fim_usd,
  coalesce(crescimento_medio_pct >= 3 AND inflacao_mediana_pct <= 6, false)      AS cresceu_com_inflacao_controlada,
  observacoes,
  soma_valor,
  obs_valor_extremo
FROM por_pais;

-- COMMAND ----------

-- COMMENT em cada coluna
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN ranking_crescimento COMMENT 'Posição pelo crescimento médio do PIB (1 = maior)';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN pais_iso3 COMMENT 'Código ISO 3166 alfa-3 do país';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN pais_nome COMMENT 'Nome do país como a API devolve (em inglês)';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN crescimento_medio_pct COMMENT 'Média do crescimento anual do PIB no período, em %';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN inflacao_mediana_pct COMMENT 'Mediana da inflação anual no período, em % (mediana por causa das hiperinflações)';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN anos_inflacao_acima_10pct COMMENT 'Anos com inflação acima de 10%';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN desemprego_medio_pct COMMENT 'Média do desemprego no período, em % da força de trabalho';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN pib_per_capita_inicio_usd COMMENT 'PIB per capita no primeiro ano com dado, em US$ correntes';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN pib_per_capita_fim_usd COMMENT 'PIB per capita no último ano com dado, em US$ correntes';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN cresceu_com_inflacao_controlada COMMENT 'true se crescimento médio >= 3% e inflação mediana <= 6%; false também quando falta inflação';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN observacoes COMMENT 'Linhas da Silver usadas (todos os indicadores); usada na conferência';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN soma_valor COMMENT 'Soma dos valores da Silver do país; usada na conferência';
ALTER TABLE economia.gold.desempenho_paises ALTER COLUMN obs_valor_extremo COMMENT 'Linhas com dq_valor_extremo na Silver';

-- COMMAND ----------

SELECT * EXCEPT (soma_valor)
FROM economia.gold.desempenho_paises
ORDER BY ranking_crescimento;

-- COMMAND ----------

-- MAGIC %md ## Tabela 2 · brasil_vs_regiao

-- COMMAND ----------

CREATE OR REPLACE TABLE economia.gold.brasil_vs_regiao
COMMENT 'Em cada ano e indicador, o Brasil ficou acima ou abaixo da mediana da América Latina? 1 linha = indicador x ano. Fonte: silver.indicadores_pais_ano'
AS
WITH por_ano AS (
  SELECT
    indicador_id,
    any_value(indicador_nome)                      AS indicador_nome,
    ano,
    count(*)                                       AS paises_com_dado,
    sum(valor)                                     AS soma_valor,
    max(valor) FILTER (WHERE pais_iso3 = 'BRA')    AS valor_brasil,
    median(valor)                                  AS mediana_regiao,
    count_if(dq_valor_extremo)                     AS obs_valor_extremo
  FROM economia.silver.indicadores_pais_ano
  GROUP BY indicador_id, ano
)
SELECT
  indicador_id,
  indicador_nome,
  ano,
  round(valor_brasil, 2)                           AS valor_brasil,
  round(mediana_regiao, 2)                         AS mediana_regiao,
  round(valor_brasil - mediana_regiao, 2)          AS diferenca_brasil_mediana,
  valor_brasil > mediana_regiao                    AS brasil_acima_da_mediana,
  paises_com_dado,
  soma_valor,
  obs_valor_extremo
FROM por_ano;

-- COMMAND ----------

-- COMMENT em cada coluna
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN indicador_id COMMENT 'Código do indicador no Banco Mundial';
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN indicador_nome COMMENT 'Nome do indicador como a API devolve (em inglês)';
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN ano COMMENT 'Ano de referência';
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN valor_brasil COMMENT 'Valor do Brasil no indicador e ano (null se o Brasil não tem dado)';
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN mediana_regiao COMMENT 'Mediana dos países da América Latina com dado no ano';
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN diferenca_brasil_mediana COMMENT 'valor_brasil - mediana_regiao';
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN brasil_acima_da_mediana COMMENT 'true se o Brasil ficou acima da mediana (bom para PIB, ruim para inflação e desemprego)';
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN paises_com_dado COMMENT 'Países com valor na Silver; usada na conferência';
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN soma_valor COMMENT 'Soma dos valores da Silver no indicador e ano; usada na conferência';
ALTER TABLE economia.gold.brasil_vs_regiao ALTER COLUMN obs_valor_extremo COMMENT 'Linhas com dq_valor_extremo na Silver';

-- COMMAND ----------

SELECT
  ano,
  max(valor_brasil)   FILTER (WHERE indicador_id = 'NY.GDP.MKTP.KD.ZG') AS pib_brasil,
  max(mediana_regiao) FILTER (WHERE indicador_id = 'NY.GDP.MKTP.KD.ZG') AS pib_mediana,
  max(valor_brasil)   FILTER (WHERE indicador_id = 'FP.CPI.TOTL.ZG')    AS inflacao_brasil,
  max(mediana_regiao) FILTER (WHERE indicador_id = 'FP.CPI.TOTL.ZG')    AS inflacao_mediana
FROM economia.gold.brasil_vs_regiao
GROUP BY ano
ORDER BY ano;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Conferência: Gold contra a Silver
-- MAGIC A contagem e a soma dos valores de cada tabela Gold têm que bater com a Silver.
-- MAGIC Soma de `DOUBLE` em ordens diferentes pode diferir na última casa decimal, então a tolerância é relativa (1e-9).

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW conferencia_gold AS
WITH s  AS (SELECT count(*) AS linhas, sum(valor) AS soma FROM economia.silver.indicadores_pais_ano),
     g1 AS (SELECT sum(observacoes) AS linhas, sum(soma_valor) AS soma FROM economia.gold.desempenho_paises),
     g2 AS (SELECT sum(paises_com_dado) AS linhas, sum(soma_valor) AS soma FROM economia.gold.brasil_vs_regiao)
SELECT 'desempenho_paises: linhas'    AS conferencia, CAST(s.linhas AS DOUBLE) AS silver, CAST(g1.linhas AS DOUBLE) AS gold FROM s, g1
UNION ALL SELECT 'desempenho_paises: soma valor', s.soma,                  g1.soma                  FROM s, g1
UNION ALL SELECT 'brasil_vs_regiao: linhas',      CAST(s.linhas AS DOUBLE), CAST(g2.linhas AS DOUBLE) FROM s, g2
UNION ALL SELECT 'brasil_vs_regiao: soma valor',  s.soma,                  g2.soma                  FROM s, g2;

SELECT *, abs(silver - gold) <= 1e-9 * greatest(abs(silver), 1) AS confere
FROM conferencia_gold;

-- COMMAND ----------

-- Se alguma conferência não bater, o notebook (e o Job) falha aqui
SELECT
  CASE
    WHEN count_if(gold IS NULL OR abs(silver - gold) > 1e-9 * greatest(abs(silver), 1)) > 0
      THEN raise_error('Gold não confere com a Silver')
    ELSE 'Gold confere com a Silver ✔'
  END AS resultado
FROM conferencia_gold;