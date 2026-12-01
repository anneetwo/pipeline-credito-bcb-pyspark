"""Checagens de qualidade da camada prata. O pipeline para se alguma falhar."""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.config import SERIES


@dataclass
class Resultado:
    nome: str
    passou: bool
    detalhe: str


def checar_prata(prata: DataFrame) -> list[Resultado]:
    resultados = []

    duplicadas = prata.groupBy("serie", "mes").count().where("count > 1").count()
    resultados.append(Resultado("chave serie+mes única", duplicadas == 0, f"{duplicadas} duplicadas"))

    sem_nome = prata.where(F.col("serie").isNull()).count()
    resultados.append(Resultado("todo código SGS tem nome", sem_nome == 0, f"{sem_nome} sem nome"))

    fora_faixa = prata.where((F.col("valor") < 0) | (F.col("valor") > 100)).count()
    resultados.append(Resultado("percentuais entre 0 e 100", fora_faixa == 0, f"{fora_faixa} fora da faixa"))

    series_presentes = {r.serie for r in prata.select("serie").distinct().collect()}
    faltando = {info["nome"] for info in SERIES.values()} - series_presentes
    resultados.append(Resultado("todas as séries carregadas", not faltando, f"faltando: {sorted(faltando) or 'nenhuma'}"))

    return resultados


def validar(prata: DataFrame) -> None:
    resultados = checar_prata(prata)
    for r in resultados:
        print(f"{'✔' if r.passou else '✘'} {r.nome}: {r.detalhe}")
    falhas = [r.nome for r in resultados if not r.passou]
    if falhas:
        raise ValueError(f"Checagens de qualidade falharam: {falhas}")
