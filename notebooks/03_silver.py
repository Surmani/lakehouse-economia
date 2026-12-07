# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 · Silver com contrato, data quality e MERGE (requisitos 4 e 5)
# MAGIC
# MAGIC | Decisão | Escolha |
# MAGIC |---|---|
# MAGIC | **Grão** | 1 linha = 1 indicador de 1 país em 1 ano |
# MAGIC | **Chave do MERGE** | `(indicador_id, pais_iso3, ano)` |
# MAGIC | **Versão** | `versao` = campo `lastupdated` que a própria API devolve nos metadados de cada resposta: a data em que o Banco Mundial publicou a base. Uma publicação mais nova atualiza a linha; a mesma publicação, lida de novo, não mexe em nada. |
# MAGIC | **Escopo** | Só os indicadores do parâmetro `indicadores`, só os anos entre `ano_inicio` e `ano_fim`, e só as linhas **com valor**. A API devolve uma linha para todo país-ano, mesmo quando não há dado (`"value": null`); essa linha não é uma observação. As contagens de cada etapa ficam abaixo. |
# MAGIC
# MAGIC Na Bronze, cada linha é uma página com o JSON inteiro. Aqui o array de registros (`$[1]`) é aberto com um schema
# MAGIC explícito e explodido: cada item vira uma linha. O `date` chega como texto (`"2024"`) e vira `INT`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("indicadores", "NY.GDP.MKTP.KD.ZG,FP.CPI.TOTL.ZG,SL.UEM.TOTL.ZS,NY.GDP.PCAP.CD")
dbutils.widgets.text("ano_inicio", "2000")
dbutils.widgets.text("ano_fim", "2024")

indicadores = [i.strip().upper() for i in dbutils.widgets.get("indicadores").split(",") if i.strip()]
ano_inicio = int(dbutils.widgets.get("ano_inicio"))
ano_fim = int(dbutils.widgets.get("ano_fim"))
SILVER = "economia.silver.indicadores_pais_ano"

# Limites por indicador, usados nas regras de DQ 3 e 4 (seção 5). Saíram do perfil do dado (seção 4).
#   possivel: fora disso o valor é impossível  → sai da Silver
#   tipica:   fora disso o valor é extremo     → fica, com marca
LIMITES = {
    "NY.GDP.MKTP.KD.ZG": {"possivel": (-100.0, 1000.0), "tipica": (-15.0, 15.0)},
    "FP.CPI.TOTL.ZG":    {"possivel": (-100.0, 1e7),    "tipica": (-5.0, 50.0)},
    "SL.UEM.TOTL.ZS":    {"possivel": (0.0, 100.0),     "tipica": (0.0, 30.0)},
    "NY.GDP.PCAP.CD":    {"possivel": (0.0, 1e6),       "tipica": (300.0, 50000.0)},
}
print(indicadores, ano_inicio, ano_fim)

# COMMAND ----------

# MAGIC %md ## 1. Contrato da tabela

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  indicador_id      STRING    NOT NULL COMMENT 'Código do indicador no Banco Mundial (ex.: FP.CPI.TOTL.ZG). Parte da chave.',
  pais_iso3         STRING    NOT NULL COMMENT 'Código ISO 3166 alfa-3 do país (ex.: BRA). Parte da chave.',
  ano               INT       NOT NULL COMMENT 'Ano de referência do valor. Parte da chave.',
  indicador_nome    STRING             COMMENT 'Nome do indicador como a API devolve (em inglês)',
  pais_nome         STRING             COMMENT 'Nome do país como a API devolve (em inglês)',
  valor             DOUBLE             COMMENT 'Valor do indicador no país e ano, na unidade do indicador (% ou US$)',
  dq_valor_extremo  BOOLEAN            COMMENT 'Regra DQ 4: true se o valor está fora da faixa típica do indicador (ex.: hiperinflação)',
  versao            DATE               COMMENT 'Versão: campo lastupdated da API, data em que o Banco Mundial publicou a base',
  arquivo_origem    STRING             COMMENT 'Arquivo (página) da landing de onde a linha veio (linhagem)',
  atualizado_em     TIMESTAMP          COMMENT 'Quando o MERGE gravou esta versão na Silver'
)
COMMENT 'Indicadores do Banco Mundial para a América Latina. Grão: 1 linha = 1 indicador de 1 país em 1 ano. Chave: (indicador_id, pais_iso3, ano). Versão: versao (lastupdated da API).'
""")

# COMMAND ----------

# MAGIC %md ## 2. Ler a Bronze, abrir o JSON e explodir

# COMMAND ----------

SCHEMA_REGISTROS = """
array<struct<
  indicator: struct<id: string, value: string>,
  country: struct<id: string, value: string>,
  countryiso3code: string,
  date: string,
  value: double,
  unit: string,
  obs_status: string,
  decimal: int
>>
"""

bronze = None
for ind in indicadores:
    df = spark.table("economia.bronze.wb_" + ind.lower().replace(".", "_")).select(
        "conteudo", "_lastupdated", "_arquivo", "_arquivo_modificado_em"
    )
    bronze = df if bronze is None else bronze.unionByName(df)

explodido = (
    bronze
    .select(
        F.explode(F.from_json(F.get_json_object("conteudo", "$[1]"), SCHEMA_REGISTROS)).alias("r"),
        F.to_date("_lastupdated").alias("versao"),
        F.col("_arquivo").alias("arquivo_origem"),
        F.col("_arquivo_modificado_em"),
    )
    .select(
        F.col("r.indicator.id").alias("indicador_id"),
        F.col("r.countryiso3code").alias("pais_iso3"),
        F.expr("try_cast(r.date AS INT)").alias("ano"),
        F.col("r.indicator.value").alias("indicador_nome"),
        F.col("r.country.value").alias("pais_nome"),
        F.col("r.value").cast("double").alias("valor"),
        "versao", "arquivo_origem", "_arquivo_modificado_em",
    )
)
n_explodido = explodido.count()

# COMMAND ----------

# MAGIC %md ## 3. Escopo e versão

# COMMAND ----------

periodo = explodido.where(
    F.col("indicador_id").isin(indicadores)
    & (F.col("ano").between(ano_inicio, ano_fim) | F.col("ano").isNull())  # ano nulo segue para a regra 1
)
n_periodo = periodo.count()

com_valor = periodo.where(F.col("valor").isNotNull())
n_com_valor = com_valor.count()

# Se o mesmo indicador-país-ano veio em mais de uma publicação, fica a mais nova (e, no empate, a extração mais nova)
w = Window.partitionBy("indicador_id", "pais_iso3", "ano").orderBy(
    F.col("versao").desc(), F.col("_arquivo_modificado_em").desc()
)
dedup = (
    com_valor.withColumn("_rn", F.row_number().over(w))
    .where("_rn = 1 OR ano IS NULL OR pais_iso3 IS NULL")
    .drop("_rn", "_arquivo_modificado_em")
)
n_dedup = dedup.count()

display(spark.createDataFrame([
    ("1. registros explodidos da Bronze", n_explodido),
    ("2. indicadores do parâmetro, dentro do período", n_periodo),
    ("3. com valor (a API devolve país-ano sem dado como null)", n_com_valor),
    ("4. após manter só a versão mais nova por chave", n_dedup),
], "etapa string, linhas long"))

# COMMAND ----------

# MAGIC %md ## 4. Olhar o dado antes de escrever as regras

# COMMAND ----------

display(dedup.groupBy("indicador_id").agg(
    F.count("*").alias("linhas"),
    F.countDistinct("pais_iso3").alias("paises"),
    F.min("ano").alias("primeiro_ano"), F.max("ano").alias("ultimo_ano"),
    F.min("valor").alias("menor"), F.expr("percentile(valor, 0.01)").alias("p01"),
    F.expr("percentile(valor, 0.5)").alias("mediana"),
    F.expr("percentile(valor, 0.99)").alias("p99"), F.max("valor").alias("maior"),
).orderBy("indicador_id"))

# COMMAND ----------

# Os 10 valores mais altos de cada indicador: são erro ou são história?
w_top = Window.partitionBy("indicador_id").orderBy(F.col("valor").desc())
display(dedup.withColumn("pos", F.row_number().over(w_top)).where("pos <= 10")
        .select("indicador_id", "pos", "pais_nome", "ano", "valor").orderBy("indicador_id", "pos"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Regras de data quality
# MAGIC
# MAGIC Escritas a partir do perfil acima. **Confira o seu perfil e ajuste `LIMITES` se precisar.**
# MAGIC
# MAGIC | # | Regra | O que acontece com quem viola | Por quê |
# MAGIC |---|---|---|---|
# MAGIC | 1 | Chave `(indicador_id, pais_iso3, ano)` sem nulo e sem repetição | **Job falha** | Sem chave única o MERGE duplica ou erra a linha. É erro de pipeline, e alguém precisa olhar. |
# MAGIC | 2 | `ano` não está no futuro | **Sai da Silver** | O Banco Mundial publica valor realizado. Ano futuro é dado errado. |
# MAGIC | 3 | `valor` dentro do limite possível do indicador (desemprego entre 0 e 100%, PIB per capita positivo, inflação acima de -100%) | **Sai da Silver** | Fora disso o número é impossível, não só raro. |
# MAGIC | 4 | `valor` dentro da faixa típica do indicador (ex.: inflação entre -5% e 50% ao ano) | **Fica, com a marca `dq_valor_extremo`** | A hiperinflação da Venezuela e a da Argentina são **dado bom**: aconteceram. A marca avisa quem for calcular média. |

# COMMAND ----------

lim = spark.createDataFrame(
    [(k, *v["possivel"], *v["tipica"]) for k, v in LIMITES.items()],
    "indicador_id string, possivel_min double, possivel_max double, tipica_min double, tipica_max double",
)
avaliado = dedup.join(F.broadcast(lim), "indicador_id", "left")

regra1_nulos = avaliado.where(
    F.col("indicador_id").isNull() | F.col("pais_iso3").isNull() | (F.col("pais_iso3") == "") | F.col("ano").isNull()
).count()
regra1_repetidos = avaliado.groupBy("indicador_id", "pais_iso3", "ano").count().where("count > 1").count()
regra2 = avaliado.where(F.col("ano") > F.year(F.current_date())).count()
fora_possivel = ~F.coalesce(F.col("valor").between(F.col("possivel_min"), F.col("possivel_max")), F.lit(False))
regra3 = avaliado.where(fora_possivel).count()

validos = avaliado.where((F.col("ano") <= F.year(F.current_date())) & ~fora_possivel)
com_marcas = (
    validos
    .withColumn("dq_valor_extremo", ~F.col("valor").between(F.col("tipica_min"), F.col("tipica_max")))
    .withColumn("atualizado_em", F.current_timestamp())
)
regra4 = com_marcas.where("dq_valor_extremo").count()

display(spark.createDataFrame([
    ("1a. chave com nulo", regra1_nulos, "Job falha"),
    ("1b. chave repetida", regra1_repetidos, "Job falha"),
    ("2. ano no futuro", regra2, "sai da Silver"),
    ("3. valor impossível para o indicador", regra3, "sai da Silver"),
    ("4. valor extremo (fora da faixa típica)", regra4, "fica com marca dq_valor_extremo"),
], "regra string, linhas_violando long, acao string"))

if regra1_nulos or regra1_repetidos:
    raise Exception(f"DQ regra 1 violada: {regra1_nulos} chaves nulas, {regra1_repetidos} repetidas. Job interrompido.")

# COMMAND ----------

# As linhas marcadas pela regra 4: confira que são história, e não erro
display(com_marcas.where("dq_valor_extremo").select("indicador_id", "pais_nome", "ano", "valor").orderBy("indicador_id", "pais_nome", "ano"))

# COMMAND ----------

# MAGIC %md ## 6. MERGE pela chave, com condição de versão

# COMMAND ----------

colunas = spark.table(SILVER).columns
com_marcas.select(*colunas).createOrReplaceTempView("silver_novo")
n_para_silver = com_marcas.count()

def merge():
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING silver_novo AS s
          ON  t.indicador_id = s.indicador_id
          AND t.pais_iso3    = s.pais_iso3
          AND t.ano          = s.ano
        WHEN MATCHED AND s.versao > t.versao THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

primeiro = merge()
display(primeiro)

# COMMAND ----------

# MAGIC %md ### Idempotência: o segundo MERGE tem que mexer em 0 linhas

# COMMAND ----------

segundo = merge()
display(segundo)
afetadas = segundo.first()["num_affected_rows"]
assert afetadas == 0, f"Segundo MERGE mexeu em {afetadas} linhas: não é idempotente"
print("Segundo MERGE: 0 linhas afetadas ✔")

# COMMAND ----------

# MAGIC %md ## 7. Conferência: Silver contra a Bronze

# COMMAND ----------

lista = ",".join(f"'{i}'" for i in indicadores)
n_silver = spark.sql(f"""
    SELECT count(*) AS n FROM {SILVER}
    WHERE indicador_id IN ({lista}) AND ano BETWEEN {ano_inicio} AND {ano_fim}
""").first().n

display(spark.createDataFrame([
    ("Bronze explodida", n_explodido),
    ("após escopo, valor e versão", n_dedup),
    ("removidas pela regra 2 (ano futuro)", regra2),
    ("removidas pela regra 3 (valor impossível)", regra3),
    ("esperado na Silver", n_para_silver),
    ("na Silver", n_silver),
], "etapa string, linhas long"))

assert n_silver == n_para_silver, "Silver não bate com a Bronze"
print("Silver confere com a Bronze ✔")

# COMMAND ----------

display(spark.sql(f"""
  SELECT indicador_id, any_value(indicador_nome) AS indicador_nome, count(*) AS linhas,
         count(DISTINCT pais_iso3) AS paises, count_if(dq_valor_extremo) AS marcadas
  FROM {SILVER} GROUP BY indicador_id ORDER BY indicador_id
"""))