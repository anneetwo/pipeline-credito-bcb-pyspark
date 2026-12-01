"""Configurações do pipeline: séries do Banco Central e caminhos das camadas."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = Path(os.getenv("DATA_DIR", ROOT / "data"))
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
EXPORT_DIR = ROOT / "resultados"

# API do SGS (Sistema Gerenciador de Séries Temporais) do Banco Central.
SGS_URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
DATA_INICIAL = os.getenv("DATA_INICIAL", "01/01/2015")

# Séries de inadimplência de pessoas físicas: percentual da carteira com pelo
# menos uma parcela em atraso há mais de 90 dias (mensal).
SERIES = {
    21084: {"nome": "pf_total", "descricao": "Pessoas físicas - total", "grupo": "inadimplencia"},
    21112: {"nome": "pf_recursos_livres", "descricao": "PF - recursos livres", "grupo": "inadimplencia"},
    21145: {"nome": "pf_recursos_direcionados", "descricao": "PF - recursos direcionados", "grupo": "inadimplencia"},
    21113: {"nome": "pf_cheque_especial", "descricao": "PF - cheque especial", "grupo": "inadimplencia"},
    21129: {"nome": "pf_cartao_credito", "descricao": "PF - cartão de crédito total", "grupo": "inadimplencia"},
    # Taxa Selic meta (% a.a.), usada como contexto macroeconômico.
    432: {"nome": "selic_meta", "descricao": "Taxa Selic meta (% a.a.)", "grupo": "juros", "diaria": True},
}
