"""Camada bronze: baixa as séries do SGS e salva o JSON exatamente como veio.

Uso:
    python -m src.ingestao            # dados reais da API do Banco Central
    python -m src.ingestao --amostra  # dados sintéticos (testes e CI, sem internet)
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import random
import time
from datetime import date, datetime, timezone

import requests

from src.config import BRONZE_DIR, DATA_INICIAL, SERIES, SGS_URL

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger(__name__)


def baixar_serie(codigo: int, data_inicial: str = DATA_INICIAL, tentativas: int = 3) -> list[dict]:
    """Chama a API do SGS com novas tentativas (a API às vezes responde 5xx)."""
    params = {"formato": "json", "dataInicial": data_inicial}
    if SERIES.get(codigo, {}).get("diaria"):
        # Séries diárias exigem data final e janela de no máximo 10 anos.
        hoje = date.today()
        params = {"formato": "json", "dataInicial": f"01/01/{hoje.year - 9}", "dataFinal": hoje.strftime("%d/%m/%Y")}
    for tentativa in range(1, tentativas + 1):
        try:
            resp = requests.get(SGS_URL.format(codigo=codigo), params=params, timeout=60)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as erro:
            log.warning("Série %s, tentativa %s/%s falhou: %s", codigo, tentativa, tentativas, erro)
            time.sleep(5 * tentativa)
    raise RuntimeError(f"Não foi possível baixar a série {codigo}")


def salvar_bronze(codigo: int, registros: list[dict]) -> None:
    """Grava um arquivo por série, com metadados de ingestão."""
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    payload = {
        "codigo_sgs": codigo,
        "ingerido_em": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "registros": registros,
    }
    destino = BRONZE_DIR / f"sgs_{codigo}.json"
    destino.write_text(json.dumps(payload, ensure_ascii=False))
    log.info("Série %s: %s registros salvos em %s", codigo, len(registros), destino.name)


def gerar_amostra(semente: int = 7) -> None:
    """Séries sintéticas no MESMO formato da API (data dd/mm/aaaa, valor como texto).

    Os valores são inventados e servem só para testar o pipeline sem internet.
    """
    rng = random.Random(semente)
    meses = [date(2019 + m // 12, m % 12 + 1, 1) for m in range(72)]
    base = {21084: 5.0, 21112: 6.5, 21145: 2.0, 21113: 13.0, 21129: 8.0, 432: 6.0}
    for codigo, nivel in base.items():
        registros = []
        for i, mes in enumerate(meses):
            valor = nivel + 0.6 * math.sin(i / 7) + rng.uniform(-0.15, 0.15)
            registros.append({"data": mes.strftime("%d/%m/%Y"), "valor": f"{valor:.2f}"})
        registros.append(registros[-1])  # duplicata proposital: a prata precisa remover
        salvar_bronze(codigo, registros)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--amostra", action="store_true", help="gera dados sintéticos em vez de chamar a API")
    args = parser.parse_args()

    if args.amostra:
        gerar_amostra()
        return
    for codigo in SERIES:
        salvar_bronze(codigo, baixar_serie(codigo))


if __name__ == "__main__":
    main()
