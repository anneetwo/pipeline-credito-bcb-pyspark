"""Executa o pipeline completo localmente: bronze -> prata -> ouro.

Uso:
    python -m src.ingestao      # ou: python -m src.ingestao --amostra
    python -m src.pipeline

As camadas prata e ouro são gravadas em Parquet (no Databricks, em Delta).
As tabelas de ouro também são exportadas em CSV para resultados/.
"""
from __future__ import annotations

import logging
import shutil

from pyspark.sql import SparkSession

from src.config import BRONZE_DIR, EXPORT_DIR, GOLD_DIR, SILVER_DIR
from src.qualidade import validar
from src.transformacoes import (
    bronze_para_prata,
    dimensao_series,
    prata_para_ouro_indicadores,
    prata_para_ouro_painel,
    prata_para_ouro_selic,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger(__name__)


def criar_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("pipeline-credito-bcb")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "America/Sao_Paulo")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def exportar_csv(df, nome: str) -> None:
    """CSV único e legível, para o README e para quem não usa Spark."""
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    df.toPandas().to_csv(EXPORT_DIR / f"{nome}.csv", index=False)


def main() -> None:
    spark = criar_spark()
    spark.sparkContext.setLogLevel("WARN")

    bronze = spark.read.option("multiLine", True).json(str(BRONZE_DIR / "*.json"))
    log.info("Bronze: %s arquivos", bronze.count())

    prata = bronze_para_prata(bronze, dimensao_series(spark)).cache()
    validar(prata)
    shutil.rmtree(SILVER_DIR, ignore_errors=True)
    prata.write.mode("overwrite").partitionBy("serie").parquet(str(SILVER_DIR / "series_mensais"))
    log.info("Prata: %s linhas", prata.count())

    ouro = {
        "indicadores_inadimplencia": prata_para_ouro_indicadores(prata),
        "painel_mensal": prata_para_ouro_painel(prata),
        "correlacao_selic": prata_para_ouro_selic(prata),
    }
    shutil.rmtree(GOLD_DIR, ignore_errors=True)
    for nome, df in ouro.items():
        df.write.mode("overwrite").parquet(str(GOLD_DIR / nome))
        exportar_csv(df, nome)
        log.info("Ouro: %s (%s linhas)", nome, df.count())

    spark.stop()


if __name__ == "__main__":
    main()
