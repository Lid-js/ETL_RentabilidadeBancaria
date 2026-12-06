# ETL Rentabilidade Bancária

Pipeline que extrai os dados do IF.data (Banco Central do Brasil) e séries macroeconômicas do SGS/BCB e monta o painel trimestral usado na tese sobre rentabilidade bancária no Brasil.

## Etapas

| Script | O que faz |
|---|---|
| `00_extract_macro_bcb.py` | Baixa as séries macro do SGS (PIB, Selic, IPCA, IGP-M etc.) e agrega por trimestre |
| `01_extract_raw_ifdata.py` | Baixa os relatórios e o cadastro do IF.data (camada raw) |
| `02_transform_silver_ifdata.py` | Normaliza contas e instituições (camada silver), incluindo os conglomerados |
| `03_build_gold_ifdata.py` | Monta a base analítica e os indicadores (camada gold) |
| `ETL_RentabilidadeBancaria.py` | Orquestra as etapas |
| `config.py` | Caminhos, contas e parâmetros |

## Indicadores da base analítica (gold/base_analitica_final)

Painel trimestral por instituição (`CodInst` × `AnoMes`). Contas de resultado são desacumuladas do semestre antes do cálculo.

| Variável | Definição |
|---|---|
| `ROE` | Lucro líquido do trimestre × 4 / PL do trimestre anterior (variável dependente) |
| `ROE_lag` | ROE do trimestre anterior |
| `ROE_ano_aa` | ROE acumulado no ano, anualizado, sobre o PL médio do período (dashboard) |
| `PCap` | 1 se a instituição é de controle público (Tc = 1) |
| `TJur` | Selic anualizada base 252 (SGS 4189) |
| `PIB` | Variação real do PIB trimestral contra o mesmo trimestre do ano anterior (SGS 22099) |
| `NRic` | Provisão para crédito / carteira de crédito |
| `Liq` | (Disponibilidades + aplicações interfinanceiras) / ativo total |
| `Tam` | ln(ativo total) |
| `Efic` | Rendas de prestação de serviços / despesas de pessoal |
| `CTrib` | IR e CSLL / resultado antes da tributação |
| `MF` | Resultado de intermediação financeira do trimestre / ativo total |
| `Pand` | 1 entre 2020T1 e 2021T4 |
| `ALA` | Ativo total / PL |
| `DOTAT` | (Despesas de pessoal + administrativas do trimestre) / ativo total |

O painel também traz as séries macro trimestrais do SGS (IPCA, IGP-M, câmbio, desemprego, spread, inadimplência, crédito total, entre outras).

## Como rodar

```bash
pip install -r requirements.txt
python ETL_RentabilidadeBancaria.py
```

A pasta `dados/` é gerada pelo pipeline e não é versionada.
