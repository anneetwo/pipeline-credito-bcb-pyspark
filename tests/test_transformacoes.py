import pytest
from pyspark.sql import SparkSession

from src.qualidade import checar_prata
from src.transformacoes import (
    bronze_para_prata,
    dimensao_series,
    prata_para_ouro_indicadores,
    prata_para_ouro_painel,
)


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("testes")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


def _bronze(spark, codigo, registros):
    return spark.createDataFrame(
        [(codigo, "2026-12-01T10:00:00+00:00", registros)],
        "codigo_sgs INT, ingerido_em STRING, registros ARRAY<STRUCT<data: STRING, valor: STRING>>",
    )


def test_prata_tipa_e_remove_duplicadas(spark):
    bronze = _bronze(spark, 21084, [
        {"data": "01/01/2025", "valor": "5.10"},
        {"data": "01/01/2025", "valor": "5.10"},  # duplicata
        {"data": "01/02/2025", "valor": "5,30"},  # vírgula decimal
        {"data": "01/03/2025", "valor": ""},      # vazio: descartado
    ])
    prata = bronze_para_prata(bronze, dimensao_series(spark)).orderBy("mes").collect()
    assert [r.valor for r in prata] == [5.10, 5.30]
    assert prata[0].serie == "pf_total"


def test_selic_diaria_vira_ultimo_valor_do_mes(spark):
    bronze = _bronze(spark, 432, [
        {"data": "02/01/2025", "valor": "12.25"},
        {"data": "31/01/2025", "valor": "13.25"},
    ])
    prata = bronze_para_prata(bronze, dimensao_series(spark)).collect()
    assert len(prata) == 1 and prata[0].valor == 13.25


def test_indicadores_calcula_variacoes(spark):
    registros = [{"data": f"01/{m:02d}/2024", "valor": str(4 + m * 0.1)} for m in range(1, 13)]
    registros.append({"data": "01/01/2025", "valor": "6.0"})
    prata = bronze_para_prata(_bronze(spark, 21084, registros), dimensao_series(spark))
    ultimo = prata_para_ouro_indicadores(prata).orderBy("mes").collect()[-1]
    assert ultimo.variacao_pp_mes == pytest.approx(6.0 - 5.2)
    assert ultimo.variacao_pp_12m == pytest.approx(6.0 - 4.1)


def test_painel_tem_uma_coluna_por_serie(spark):
    prata = bronze_para_prata(_bronze(spark, 21084, [{"data": "01/01/2025", "valor": "5"}]), dimensao_series(spark))
    colunas = prata_para_ouro_painel(prata).columns
    assert "pf_total" in colunas and "selic_meta" in colunas


def test_qualidade_aponta_series_faltando(spark):
    prata = bronze_para_prata(_bronze(spark, 21084, [{"data": "01/01/2025", "valor": "5"}]), dimensao_series(spark))
    resultados = {r.nome: r.passou for r in checar_prata(prata)}
    assert resultados["chave serie+mes única"]
    assert not resultados["todas as séries carregadas"]
