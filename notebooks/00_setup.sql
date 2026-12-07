-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 · Setup do catálogo (requisito 1)
-- MAGIC Cria o catálogo `economia`, os schemas das três camadas e os volumes.
-- MAGIC Todo comando usa `IF NOT EXISTS`: rodar de novo não muda nada.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS economia;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS economia.bronze COMMENT 'Respostas da API do Banco Mundial como vieram, uma tabela por indicador, com colunas de auditoria';
CREATE SCHEMA IF NOT EXISTS economia.silver COMMENT 'Dado tipado e conferido: 1 linha = 1 indicador de 1 país em 1 ano';
CREATE SCHEMA IF NOT EXISTS economia.gold   COMMENT 'Tabelas de consumo: uma pergunta de negócio por tabela';
CREATE VOLUME IF NOT EXISTS economia.bronze.landing     COMMENT 'Arquivos JSON exatamente como a API do Banco Mundial respondeu';
CREATE VOLUME IF NOT EXISTS economia.bronze.checkpoints COMMENT 'Memória do Auto Loader, uma pasta por tabela Bronze';

-- COMMAND ----------

SHOW SCHEMAS IN economia;

-- COMMAND ----------

SHOW VOLUMES IN economia.bronze;