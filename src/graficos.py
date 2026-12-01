"""Gera os gráficos do README a partir das tabelas de ouro exportadas em CSV."""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from src.config import EXPORT_DIR, ROOT

CORES = {
    "pf_total": "#BE185D",
    "pf_cartao_credito": "#7C3AED",
    "pf_cheque_especial": "#F59E0B",
    "pf_recursos_livres": "#0EA5E9",
    "pf_recursos_direcionados": "#10B981",
}


def main() -> None:
    destino = ROOT / "docs"
    destino.mkdir(exist_ok=True)
    painel = pd.read_csv(EXPORT_DIR / "painel_mensal.csv", parse_dates=["mes"])
    ind = pd.read_csv(EXPORT_DIR / "indicadores_inadimplencia.csv")
    descricoes = ind.drop_duplicates("serie").set_index("serie")["descricao"].to_dict()

    fig, ax = plt.subplots(figsize=(11, 5))
    for serie, cor in CORES.items():
        if serie in painel:
            ax.plot(painel["mes"], painel[serie], label=descricoes.get(serie, serie), color=cor,
                    linewidth=2.6 if serie == "pf_total" else 1.6)
    ax.set_ylabel("% da carteira com atraso > 90 dias")
    ax.set_title("Inadimplência de pessoas físicas por modalidade", loc="left", fontsize=13)
    ax.grid(alpha=0.25)
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False, fontsize=9, ncol=2)
    fig.tight_layout()
    fig.savefig(destino / "inadimplencia_por_modalidade.png", dpi=130)

    fig, ax1 = plt.subplots(figsize=(11, 4.2))
    ax1.plot(painel["mes"], painel["pf_total"], color="#BE185D", linewidth=2.4, label="Inadimplência PF (%)")
    ax1.set_ylabel("Inadimplência PF (%)", color="#BE185D")
    ax2 = ax1.twinx()
    ax2.plot(painel["mes"], painel["selic_meta"], color="#6B7280", linewidth=1.8, linestyle="--", label="Selic meta (% a.a.)")
    ax2.set_ylabel("Selic meta (% a.a.)", color="#6B7280")
    ax1.set_title("Inadimplência de PF x Selic", loc="left", fontsize=13)
    ax1.grid(alpha=0.25)
    for a in (ax1, ax2):
        a.spines[["top"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(destino / "inadimplencia_x_selic.png", dpi=130)
    print("Gráficos salvos em docs/")


if __name__ == "__main__":
    main()
