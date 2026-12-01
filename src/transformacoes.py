"""Transformações em PySpark: bronze -> prata -> ouro.

As funções recebem e devolvem DataFrames, sem ler nem gravar arquivos.
Assim o mesmo código roda localmente, nos testes e no Databricks.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config import SERIES


def dimensao_series(spark: SparkSession) -> DataFrame:
    """Tabela pequena com o nome e a descrição de cada código do SGS."""
    linhas = [(codigo, info["nome"], info["descricao"], info["grupo"]) for codigo, info in SERIES.items()]
    esquema = "codigo_sgs INT, serie STRING, descricao STRING, grupo STRING"
    return spark.createDataFrame(linhas, esquema)


def bronze_para_prata(bronze: DataFrame, dim_series: DataFrame) -> DataFrame:
    """Tipagem, limpeza e deduplicação.

    Entrada: uma linha por arquivo bronze, com a lista `registros` aninhada.
    Saída: uma linha por série e mês, com data e valor tipados.
    """
    explodido = bronze.select(
        F.col("codigo_sgs").cast("int").alias("codigo_sgs"),
        F.to_timestamp("ingerido_em").alias("ingerido_em"),
        F.explode("registros").alias("r"),
    )
    tipado = explodido.select(
        "codigo_sgs",
        "ingerido_em",
        F.to_date(F.col("r.data"), "dd/MM/yyyy").alias("data"),
        # A API devolve o valor como texto; alguns registros vêm vazios.
        F.regexp_replace(F.col("r.valor"), ",", ".").cast(T.DoubleType()).alias("valor"),
    )
    # A Selic meta é diária: guardamos o último valor de cada mês.
    mensal = (
        tipado.where(F.col("data").isNotNull() & F.col("valor").isNotNull())
        .withColumn("mes", F.trunc("data", "month"))
    )
    janela = Window.partitionBy("codigo_sgs", "mes").orderBy(F.col("data").desc(), F.col("ingerido_em").desc())
    dedup = (
        mensal.withColumn("_ordem", F.row_number().over(janela))
        .where("_ordem = 1")
        .drop("_ordem", "data")
    )
    return dedup.join(F.broadcast(dim_series), "codigo_sgs", "left").select(
        "codigo_sgs", "serie", "descricao", "grupo", "mes", "valor", "ingerido_em"
    )


def prata_para_ouro_indicadores(prata: DataFrame) -> DataFrame:
    """Inadimplência por modalidade com variações e média móvel de 12 meses."""
    inad = prata.where(F.col("grupo") == "inadimplencia")
    janela = Window.partitionBy("serie").orderBy("mes")
    janela_12m = janela.rowsBetween(-11, 0)
    return (
        inad.withColumn("valor_mes_anterior", F.lag("valor", 1).over(janela))
        .withColumn("valor_12m_antes", F.lag("valor", 12).over(janela))
        .withColumn("variacao_pp_mes", F.round(F.col("valor") - F.col("valor_mes_anterior"), 2))
        .withColumn("variacao_pp_12m", F.round(F.col("valor") - F.col("valor_12m_antes"), 2))
        .withColumn("media_movel_12m", F.round(F.avg("valor").over(janela_12m), 2))
        .select("mes", "serie", "descricao", "valor", "variacao_pp_mes", "variacao_pp_12m", "media_movel_12m")
    )


def prata_para_ouro_painel(prata: DataFrame) -> DataFrame:
    """Uma linha por mês, uma coluna por série (formato largo para dashboards)."""
    nomes = [info["nome"] for info in SERIES.values()]
    return prata.groupBy("mes").pivot("serie", nomes).agg(F.first("valor")).orderBy("mes")


def prata_para_ouro_selic(prata: DataFrame, defasagens: tuple[int, ...] = (0, 6, 12)) -> DataFrame:
    """Correlação entre a Selic e a inadimplência de PF, com defasagem em meses.

    Juros mais altos tendem a aparecer na inadimplência só alguns meses depois;
    a defasagem testa essa hipótese.
    """
    inad = prata.where(F.col("serie") == "pf_total").select("mes", F.col("valor").alias("inadimplencia"))
    selic = prata.where(F.col("serie") == "selic_meta").select("mes", F.col("valor").alias("selic"))
    resultados = []
    for meses in defasagens:
        selic_defasada = selic.withColumn("mes", F.add_months("mes", meses))
        corr = inad.join(selic_defasada, "mes").agg(F.corr("selic", "inadimplencia").alias("correlacao"))
        resultados.append(corr.withColumn("defasagem_meses", F.lit(meses)))
    out = resultados[0]
    for df in resultados[1:]:
        out = out.unionByName(df)
    return out.select("defasagem_meses", F.round("correlacao", 3).alias("correlacao")).orderBy("defasagem_meses")
