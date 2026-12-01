# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline de inadimplência de crédito (Banco Central) — Databricks
# MAGIC
# MAGIC Versão do pipeline para rodar no **Databricks Free Edition**, gravando cada camada como **tabela Delta** no Unity Catalog.
# MAGIC
# MAGIC **Como usar**
# MAGIC 1. Em *Workspace → Create → Git folder*, conecte este repositório.
# MAGIC 2. Abra este notebook e ajuste `CATALOGO` e `SCHEMA` se quiser.
# MAGIC 3. Clique em *Run all*. O notebook baixa os dados da API do Banco Central e cria as tabelas bronze, prata e ouro.
# MAGIC
# MAGIC As transformações são as mesmas de `src/transformacoes.py`, que também rodam localmente e nos testes.

# COMMAND ----------

CATALOGO = "workspace"
SCHEMA = "credito_bcb"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA}")
spark.sql(f"USE {CATALOGO}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: dados da API, sem transformação

# COMMAND ----------

import sys, os
sys.path.append(os.path.abspath(".."))  # permite importar src/ a partir do Git folder

from datetime import datetime, timezone
from src.config import SERIES
from src.ingestao import baixar_serie

ingerido_em = datetime.now(timezone.utc).isoformat(timespec="seconds")
linhas = [(codigo, ingerido_em, baixar_serie(codigo)) for codigo in SERIES]
bronze = spark.createDataFrame(
    linhas, "codigo_sgs INT, ingerido_em STRING, registros ARRAY<STRUCT<data: STRING, valor: STRING>>"
)
bronze.write.mode("overwrite").saveAsTable("bronze_sgs")
display(spark.table("bronze_sgs").selectExpr("codigo_sgs", "ingerido_em", "size(registros) AS registros"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prata: tipagem, deduplicação e checagens de qualidade

# COMMAND ----------

from src.qualidade import validar
from src.transformacoes import bronze_para_prata, dimensao_series

prata = bronze_para_prata(spark.table("bronze_sgs"), dimensao_series(spark))
validar(prata)
prata.write.mode("overwrite").partitionBy("serie").saveAsTable("prata_series_mensais")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ouro: tabelas prontas para análise

# COMMAND ----------

from src.transformacoes import prata_para_ouro_indicadores, prata_para_ouro_painel, prata_para_ouro_selic

prata = spark.table("prata_series_mensais")
prata_para_ouro_indicadores(prata).write.mode("overwrite").saveAsTable("ouro_indicadores_inadimplencia")
prata_para_ouro_painel(prata).write.mode("overwrite").saveAsTable("ouro_painel_mensal")
prata_para_ouro_selic(prata).write.mode("overwrite").saveAsTable("ouro_correlacao_selic")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inadimplência mais recente por modalidade
# MAGIC SELECT descricao, valor AS inadimplencia_pct, variacao_pp_12m
# MAGIC FROM ouro_indicadores_inadimplencia
# MAGIC WHERE mes = (SELECT max(mes) FROM ouro_indicadores_inadimplencia)
# MAGIC ORDER BY valor DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Delta guarda o histórico de cada tabela (time travel)
# MAGIC DESCRIBE HISTORY ouro_indicadores_inadimplencia
