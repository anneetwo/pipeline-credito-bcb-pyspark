# Pipeline de inadimplência de crédito com PySpark (Banco Central)

[![CI](https://github.com/anneetwo/pipeline-credito-bcb-pyspark/actions/workflows/ci.yml/badge.svg)](https://github.com/anneetwo/pipeline-credito-bcb-pyspark/actions/workflows/ci.yml)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Delta%20Lake-FF3621?logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)

Pipeline em arquitetura **medalhão (bronze → prata → ouro)** que coleta séries de inadimplência de pessoas físicas da API pública do Banco Central, trata os dados com **PySpark** e entrega tabelas prontas para análise. O mesmo código roda localmente, nos testes automatizados e no **Databricks**, gravando tabelas **Delta**.

**Pergunta de negócio:** como a inadimplência das famílias evoluiu por modalidade de crédito, e quanto ela acompanha a taxa de juros (Selic)?

![Inadimplência por modalidade](docs/inadimplencia_por_modalidade.png)

## 📊 Principais achados

Dados de jan/2015 a out/2026 (última divulgação disponível na execução).

- **A inadimplência de pessoas físicas está no maior nível da série:** 6,13% da carteira em out/2026, contra 2,89% no ponto mais baixo (dez/2020). Em 12 meses subiu 1,14 ponto percentual.
- **Cheque especial e cartão de crédito concentram o risco:** 16,1% e 10,1% de inadimplência, respectivamente. O cartão foi a modalidade que mais piorou em 12 meses (+1,42 p.p.).
- **A Selic chega na inadimplência com atraso:** a correlação entre Selic e inadimplência de PF é 0,70 no mesmo mês e sobe para **0,80 com 6 meses de defasagem**. Juros altos de hoje tendem a aparecer nos atrasos do semestre seguinte.

![Inadimplência x Selic](docs/inadimplencia_x_selic.png)

> Correlação não é causalidade: o resultado indica uma relação temporal consistente, não isola o efeito da Selic de outros fatores (renda, desemprego, endividamento).

## 🏗️ Arquitetura

```mermaid
flowchart LR
    A[API SGS<br/>Banco Central] -->|requests| B[(Bronze<br/>JSON bruto)]
    B -->|PySpark: tipagem,<br/>dedup, qualidade| C[(Prata<br/>série × mês)]
    C -->|janelas, pivot,<br/>correlação| D[(Ouro<br/>3 tabelas)]
    D --> E[CSV + gráficos<br/>no repositório]
    D --> F[Tabelas Delta<br/>no Databricks]
```

| Camada | O que tem | Formato |
|---|---|---|
| **Bronze** | Resposta da API sem alterações, com data/hora da ingestão | JSON |
| **Prata** | Uma linha por série e mês, valores tipados, sem duplicatas, com nome da série | Parquet / Delta, particionado por série |
| **Ouro** | `indicadores_inadimplencia` (variação mensal, em 12 meses e média móvel), `painel_mensal` (formato largo para BI) e `correlacao_selic` | Parquet / Delta + CSV |

### Séries usadas (SGS)

| Código | Série |
|---|---|
| 21084 | Inadimplência PF – total |
| 21112 | Inadimplência PF – recursos livres |
| 21145 | Inadimplência PF – recursos direcionados |
| 21113 | Inadimplência PF – cheque especial |
| 21129 | Inadimplência PF – cartão de crédito total |
| 432 | Taxa Selic meta (% a.a.) |

Inadimplência aqui é o percentual da carteira com pelo menos uma parcela em atraso há mais de 90 dias.

## 🔧 Decisões técnicas

- **Funções puras de transformação** (`src/transformacoes.py`): recebem e devolvem DataFrames, sem ler nem gravar arquivos. Assim o mesmo código é testado localmente e reaproveitado no notebook do Databricks.
- **Deduplicação com `row_number()`** por série e mês, mantendo o registro mais recente. A Selic é diária e vira o último valor de cada mês.
- **Janelas do Spark** (`lag`, média móvel `rowsBetween(-11, 0)`) para variações e tendência.
- **Checagens de qualidade** (`src/qualidade.py`) antes de gravar a prata: chave única, séries completas e percentuais válidos. Se alguma falhar, o pipeline para.
- **Ingestão resiliente:** novas tentativas quando a API do Banco Central falha. Séries diárias usam a janela de datas exigida pela API.
- **CI no GitHub Actions:** testes unitários com PySpark e execução completa com dados sintéticos a cada push. Uma segunda rotina roda **todo mês** com dados reais e publica as tabelas de ouro e os gráficos.

## ▶️ Como executar

### Localmente (precisa de Java 17)

```bash
pip install -r requirements.txt
python -m src.ingestao          # baixa as séries (ou --amostra, sem internet)
python -m src.pipeline          # bronze -> prata -> ouro
python -m src.graficos          # gera os gráficos em docs/
pytest -q                       # testes
```

### No Databricks (Free Edition)

1. *Workspace → Create → Git folder* e conecte este repositório.
2. Abra `notebooks/pipeline_databricks.py` e clique em *Run all*.
3. O notebook cria as tabelas Delta `bronze_sgs`, `prata_series_mensais` e `ouro_*` no schema `credito_bcb`.

## 📁 Estrutura

```
├── src/
│   ├── config.py           # séries e caminhos
│   ├── ingestao.py         # bronze: API do Banco Central
│   ├── transformacoes.py   # prata e ouro em PySpark
│   ├── qualidade.py        # checagens de qualidade
│   ├── pipeline.py         # orquestra a execução local
│   └── graficos.py         # gráficos do README
├── notebooks/
│   └── pipeline_databricks.py   # versão Databricks com tabelas Delta
├── tests/                  # testes com PySpark
├── resultados/             # tabelas de ouro em CSV (atualizadas todo mês)
└── .github/workflows/      # CI e atualização mensal
```

## 📚 Fonte

Banco Central do Brasil, [Sistema Gerenciador de Séries Temporais (SGS)](https://www3.bcb.gov.br/sgspub/), dados abertos.

---

Feito por **Nubia Anne** · [Portfólio](https://anneetwo.github.io/anneetwo/) · [LinkedIn](https://www.linkedin.com/in/nubiaanne2022/)
