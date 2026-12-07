# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 · Bronze parametrizada (requisito 3)
# MAGIC
# MAGIC Um notebook só para todos os indicadores. O widget `indicador` define **a pasta da landing, a tabela e o checkpoint**,
# MAGIC e ninguém escolhe nenhum deles à mão:
# MAGIC
# MAGIC | indicador | landing | tabela | checkpoint |
# MAGIC |---|---|---|---|
# MAGIC | `NY.GDP.MKTP.KD.ZG` | `.../landing/worldbank/indicador=NY.GDP.MKTP.KD.ZG/` | `economia.bronze.wb_ny_gdp_mktp_kd_zg` | `.../checkpoints/wb_ny_gdp_mktp_kd_zg/` |
# MAGIC
# MAGIC **Grão da Bronze:** 1 linha = 1 arquivo = 1 página da resposta da API, com o JSON inteiro na coluna `conteudo`,
# MAGIC **exatamente como veio**. A resposta do Banco Mundial é um array misto, `[metadados, registros]`, e quem abre esse
# MAGIC array é a Silver. Aqui só se acrescentam colunas de auditoria, e três delas são lidas dos metadados da própria
# MAGIC resposta (`_pagina`, `_total_api`, `_lastupdated`).
# MAGIC
# MAGIC O Auto Loader (formato `binaryFile`) lembra quais arquivos já leu, então rodar de novo não duplica.

# COMMAND ----------

import re
from pyspark.sql import functions as F

dbutils.widgets.text("indicador", "NY.GDP.MKTP.KD.ZG")
indicador = dbutils.widgets.get("indicador").strip().upper()
if not re.fullmatch(r"[A-Z0-9.]+", indicador):
    raise ValueError(f"Indicador inválido: {indicador}")

nome = "wb_" + indicador.lower().replace(".", "_")
LANDING = f"/Volumes/economia/bronze/landing/worldbank/indicador={indicador}/"
TABELA = f"economia.bronze.{nome}"
CHECKPOINT = f"/Volumes/economia/bronze/checkpoints/{nome}/"
print(LANDING, TABELA, CHECKPOINT, sep="\n")

# COMMAND ----------

antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0

stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "binaryFile")
    .option("pathGlobFilter", "*.json")
    .load(LANDING)
    .select(
        F.expr("decode(content, 'UTF-8')").alias("conteudo"),
        F.lit(indicador).alias("_indicador"),
        F.col("path").alias("_arquivo"),
        F.col("modificationTime").alias("_arquivo_modificado_em"),
        F.col("length").alias("_bytes"),
        F.current_timestamp().alias("_ingerido_em"),
    )
    .withColumn("_pagina", F.get_json_object("conteudo", "$[0].page").cast("int"))
    .withColumn("_total_api", F.get_json_object("conteudo", "$[0].total").cast("int"))
    .withColumn("_lastupdated", F.get_json_object("conteudo", "$[0].lastupdated"))
)

(
    stream.writeStream
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TABELA)
    .awaitTermination()
)

depois = spark.table(TABELA).count()
print(f"{TABELA}: {antes} → {depois} linhas ({depois - antes} arquivos novos)")

# COMMAND ----------

spark.sql(f"""COMMENT ON TABLE {TABELA} IS
  'Bronze Banco Mundial, indicador {indicador}: 1 linha = 1 página da resposta da API, JSON inteiro em conteudo, com auditoria'""")

# COMMAND ----------

# MAGIC %md ### Conferência: Bronze contra a landing

# COMMAND ----------

# Lê os arquivos da landing direto do volume (um arquivo inteiro por linha) e conta os registros de cada página
landing_df = (
    spark.read.format("text").option("wholetext", "true")
    .load(LANDING + "*/*.json")
    .selectExpr("json_array_length(get_json_object(value, '$[1]')) AS n")
)
l = landing_df.selectExpr("count(*) AS arquivos", "coalesce(sum(n), 0) AS registros").first()
arquivos, registros_landing = l.arquivos, l.registros

r = spark.sql(f"""
  SELECT count(*) AS arquivos,
         coalesce(sum(json_array_length(get_json_object(conteudo, '$[1]'))), 0) AS registros
  FROM {TABELA}
""").first()

display(spark.createDataFrame([
    ("arquivos (páginas)", arquivos, r.arquivos),
    ("registros dentro das páginas", registros_landing, r.registros),
], "medida string, landing long, bronze long"))
assert (arquivos, registros_landing) == (r.arquivos, r.registros), "Bronze não bate com a landing"
print("Bronze confere com a landing ✔")

# COMMAND ----------

display(spark.sql(f"""
  SELECT _lastupdated, _pagina, _total_api, _bytes, _arquivo, _ingerido_em
  FROM {TABELA} ORDER BY _lastupdated, _pagina
"""))