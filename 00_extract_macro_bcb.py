# -*- coding: utf-8 -*-
"""
00_extract_macro_bcb.py
Extrator de Séries Macroeconômicas — SGS/BCB
Dados mensais brutos conforme API do BCB/SGS

    API SGS (api.bcb.gov.br)
            |
            v
    ifdata_output/analitico/macro_bcb_bruto.parquet  (lido pelo 03_build_gold_ifdata.py)
    ifdata_output/analitico/macro_bcb_bruto.csv
    ifdata_output/analitico/dicionario_macro.csv
    ifdata_output/analitico/macro_bcb_trimestral.parquet/.csv  (unido ao painel GOLD)
"""

import os
import time
from datetime import date

import duckdb
import pandas as pd
import requests

from config import MACRO_PARQUET, MACRO_TRIM_PARQUET

OUTPUT_DIR = os.path.dirname(MACRO_PARQUET)
os.makedirs(OUTPUT_DIR, exist_ok=True)

DATA_INICIO = "01/01/2000"
DATA_FIM    = date.today().strftime("%d/%m/%Y")
HEADERS     = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}

SERIES = {
    # Obs.: os nomes das colunas abaixo foram mantidos por compatibilidade com o
    # 03_build_gold_ifdata.py, mas as unidades refletem o que o SGS realmente devolve.
    4385:  ("PIB_R$_mi_1995",         "US$ milhões (PIB mensal)"),
    4380:  ("PIB_Acum12m_R$_mi_1995", "R$ milhões correntes (PIB mensal)"),
    # PIB trimestral real (índice encadeado, base 1995=100, sem ajuste sazonal).
    # Vem com a data do 1º mês do trimestre (ex.: 01/04 = 2º trimestre).
    22099: ("PIB_Real_Idx",           "índice encadeado 1995=100 (PIB trimestral real)"),
    24369: ("Desemprego_Pct",          "% (PNAD)"),
    21859: ("Prod_Industrial_Idx",     "índice base 2012=100"),
    20783: ("Spread_Bancario_pp_aa",   "p.p. ao ano"),
    4189:  ("Juros_Real_Pct_aa",       "% ao ano (Selic acumulada no mês anualizada, base 252)"),
    21082: ("Inadimplencia_Total_Pct", "% da carteira"),
    21083: ("Inadimplencia_PF_Pct",    "% da carteira"),
    21084: ("Inadimplencia_PJ_Pct",    "% da carteira"),
    20539: ("Credito_Total_R$_mi",     "R$ milhões"),
    433:   ("IPCA_Pct_mes",           "% ao mês"),
    189:   ("IGPM_Pct_mes",           "% ao mês"),
    3698:  ("Cambio_USD_BRL",         "R$/US$ média mensal"),
}

def baixar_serie(codigo, nome, unidade):
    url = (
        f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
        f"?formato=json&dataInicial={DATA_INICIO}&dataFinal={DATA_FIM}"
    )
    try:
        resp = requests.get(url, headers=HEADERS, timeout=30)
        if resp.status_code == 200:
            df = pd.DataFrame(resp.json())
            df.columns = ["data", nome]
            df["data"] = pd.to_datetime(df["data"], format="%d/%m/%Y")
            df[nome]   = pd.to_numeric(df[nome], errors="coerce")
            print(f"   ✓ {nome} [{unidade}]: {len(df):,} obs")
            return df
        print(f"   ⚠ HTTP {resp.status_code} — {nome} (código {codigo})")
        return None
    except Exception as e:
        print(f"   ✗ Erro {nome}: {e}")
        return None

def baixar_selic():
    url = (
        f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.4390/dados"
        f"?formato=json&dataInicial={DATA_INICIO}&dataFinal={DATA_FIM}"
    )
    try:
        resp = requests.get(url, headers=HEADERS, timeout=30)
        if resp.status_code == 200:
            df = pd.DataFrame(resp.json())
            df.columns = ["data", "Selic_Pct_mes"]
            df["data"]          = pd.to_datetime(df["data"], format="%d/%m/%Y")
            df["Selic_Pct_mes"] = pd.to_numeric(df["Selic_Pct_mes"], errors="coerce")
            df["Selic_Pct_aa"]  = ((1 + df["Selic_Pct_mes"] / 100) ** 12 - 1) * 100
            print(f"   ✓ Selic_Pct_mes + Selic_Pct_aa: {len(df):,} obs")
            return df[["data", "Selic_Pct_mes", "Selic_Pct_aa"]]
        print(f"   ⚠ HTTP {resp.status_code} — Selic")
        return None
    except Exception as e:
        print(f"   ✗ Erro Selic: {e}")
        return None

def construir_trimestral(macro):
    """
    Agrega as séries mensais nos trimestres do IFData, para o painel.
    AnoMes = ano*100 + mês final do trimestre (03, 06, 09, 12).

    - Taxas mensais (IPCA, IGP-M, Selic): acumuladas no trimestre e em 12 meses
      (composição: prod(1 + x/100) - 1), só com todos os meses disponíveis.
    - PIB mensal (nominal): soma dos 3 meses e variação contra o mesmo trimestre do ano anterior.
    - PIB real (índice trimestral): variação contra o mesmo trimestre do ano anterior
      (PIB_Real_var_aa_Pct, usada como variável PIB do modelo no GOLD).
    - Produção industrial: média do trimestre.
    - Demais séries (estoques e taxas anuais): valor do mês final do trimestre,
      a mesma data-base dos balanços.
    Trimestres ainda não encerrados são descartados.
    """
    hoje = date.today()
    return duckdb.sql(f"""
        WITH m AS (
            SELECT
                *,
                CAST(YEAR(data) * 100 + CEIL(MONTH(data) / 3.0) * 3 AS INTEGER) AS AnoMes,
                MONTH(data) % 3 = 0 AS fim_trim,
                (EXP(SUM(LN(1 + IPCA_Pct_mes / 100)) OVER w12) - 1) * 100 AS ipca_12m,
                COUNT(IPCA_Pct_mes) OVER w12                             AS n_ipca_12m,
                (EXP(SUM(LN(1 + IGPM_Pct_mes / 100)) OVER w12) - 1) * 100 AS igpm_12m,
                COUNT(IGPM_Pct_mes) OVER w12                             AS n_igpm_12m,
                (EXP(SUM(LN(1 + Selic_Pct_mes / 100)) OVER w12) - 1) * 100 AS selic_12m,
                COUNT(Selic_Pct_mes) OVER w12                            AS n_selic_12m
            FROM macro
            WINDOW w12 AS (ORDER BY data ROWS BETWEEN 11 PRECEDING AND CURRENT ROW)
        ),
        t AS (
            SELECT
                AnoMes,

                CASE WHEN COUNT(IPCA_Pct_mes) = 3
                     THEN (EXP(SUM(LN(1 + IPCA_Pct_mes / 100))) - 1) * 100 END   AS IPCA_Trim_Pct,
                MAX(CASE WHEN fim_trim AND n_ipca_12m = 12 THEN ipca_12m END)    AS IPCA_12m_Pct,
                CASE WHEN COUNT(IGPM_Pct_mes) = 3
                     THEN (EXP(SUM(LN(1 + IGPM_Pct_mes / 100))) - 1) * 100 END   AS IGPM_Trim_Pct,
                MAX(CASE WHEN fim_trim AND n_igpm_12m = 12 THEN igpm_12m END)    AS IGPM_12m_Pct,
                CASE WHEN COUNT(Selic_Pct_mes) = 3
                     THEN (EXP(SUM(LN(1 + Selic_Pct_mes / 100))) - 1) * 100 END  AS Selic_Trim_Pct,
                MAX(CASE WHEN fim_trim AND n_selic_12m = 12 THEN selic_12m END)  AS Selic_12m_Pct,

                CASE WHEN COUNT("PIB_Acum12m_R$_mi_1995") = 3
                     THEN SUM("PIB_Acum12m_R$_mi_1995") END                      AS "PIB_Trim_R$_mi",
                MAX(PIB_Real_Idx)                                                AS PIB_Real_Idx,

                AVG(Prod_Industrial_Idx)                                         AS Prod_Industrial_Idx_media,

                MAX(CASE WHEN fim_trim THEN Juros_Real_Pct_aa END)               AS Selic_aa_252,
                MAX(CASE WHEN fim_trim THEN Desemprego_Pct END)                  AS Desemprego_Pct,
                MAX(CASE WHEN fim_trim THEN Spread_Bancario_pp_aa END)           AS Spread_Bancario_pp_aa,
                MAX(CASE WHEN fim_trim THEN Inadimplencia_Total_Pct END)         AS Inadimplencia_Total_Pct,
                MAX(CASE WHEN fim_trim THEN Inadimplencia_PF_Pct END)            AS Inadimplencia_PF_Pct,
                MAX(CASE WHEN fim_trim THEN Inadimplencia_PJ_Pct END)            AS Inadimplencia_PJ_Pct,
                MAX(CASE WHEN fim_trim THEN "Credito_Total_R$_mi" END)           AS "Credito_Total_R$_mi",
                MAX(CASE WHEN fim_trim THEN Cambio_USD_BRL END)                  AS Cambio_USD_BRL
            FROM m
            GROUP BY AnoMes
        )
        SELECT
            *,
            ("PIB_Trim_R$_mi" / NULLIF(LAG("PIB_Trim_R$_mi", 4) OVER (ORDER BY AnoMes), 0) - 1)
                * 100 AS PIB_Trim_var_aa_Pct,
            (PIB_Real_Idx / NULLIF(LAG(PIB_Real_Idx, 4) OVER (ORDER BY AnoMes), 0) - 1)
                * 100 AS PIB_Real_var_aa_Pct
        FROM t
        WHERE AnoMes < {hoje.year * 100 + hoje.month}
        ORDER BY AnoMes
    """)


def main():
    print("=" * 65)
    print("  EXTRATOR MACRO — SGS/BANCO CENTRAL DO BRASIL (bruto)")
    print("=" * 65)
    print(f"\n  Período: {DATA_INICIO} → {DATA_FIM}")

    print("\n📥 Baixando séries...")
    frames = []

    for codigo, (nome, unidade) in SERIES.items():
        df = baixar_serie(codigo, nome, unidade)
        if df is not None:
            frames.append(df)
        time.sleep(0.3)

    print("\n📥 Baixando Selic...")
    selic = baixar_selic()
    if selic is not None:
        frames.append(selic)

    if not frames:
        print("\n✗ Nenhuma série foi baixada — macro_bcb_bruto não será gerado.")
        return

    print("\n🔄 Consolidando...")
    macro = frames[0]
    for df in frames[1:]:
        macro = macro.merge(df, on="data", how="outer")

    macro = macro.sort_values("data").reset_index(drop=True)

    print(f"\n✅ Base macro consolidada:")
    print(f"   {len(macro):,} linhas | {macro['data'].min().date()} → {macro['data'].max().date()}")
    print(f"   {len(macro.columns)} colunas: {list(macro.columns)}")

    print(f"\n🔍 Últimas 5 linhas:")
    print(macro.tail(5).to_string(index=False))

    out_parquet = MACRO_PARQUET
    out_csv     = os.path.join(OUTPUT_DIR, "macro_bcb_bruto.csv")

    # Grava o parquet via DuckDB (sem dependência de pyarrow), como no resto do pipeline.
    duckdb.sql(
        f"COPY (SELECT * FROM macro) TO '{out_parquet.replace(chr(92), '/')}' (FORMAT PARQUET)"
    )
    macro.to_csv(out_csv, index=False, encoding="utf-8-sig", float_format="%.6f")

    dicio = pd.DataFrame(
        [{"variavel": nome, "unidade": unidade, "codigo_sgs": cod}
         for cod, (nome, unidade) in SERIES.items()]
    )
    dicio.loc[len(dicio)] = ["Selic_Pct_mes", "% ao mês",            4390]
    dicio.loc[len(dicio)] = ["Selic_Pct_aa",  "% ao ano (anualizada)", 4390]
    dicio.to_csv(os.path.join(OUTPUT_DIR, "dicionario_macro.csv"),
                 index=False, encoding="utf-8-sig")

    print("\n🔄 Agregando por trimestre (mesma data-base do IFData)...")
    trim = construir_trimestral(macro)
    trim_csv = os.path.join(OUTPUT_DIR, "macro_bcb_trimestral.csv")
    trim.write_parquet(MACRO_TRIM_PARQUET.replace("\\", "/"))
    trim.write_csv(trim_csv.replace("\\", "/"))
    print(trim.select("AnoMes, IPCA_Trim_Pct, IPCA_12m_Pct, Selic_Trim_Pct, PIB_Real_var_aa_Pct")
              .order("AnoMes DESC").limit(5))

    print(f"\n💾 Salvo:")
    print(f"   ✓ {out_parquet}")
    print(f"   ✓ {out_csv}")
    print(f"   ✓ dicionario_macro.csv")
    print(f"   ✓ {MACRO_TRIM_PARQUET}")
    print(f"   ✓ {trim_csv}")
    print(f"\n{'='*65}")
    print(f"  ✅ CONCLUÍDO")
    print(f"{'='*65}")

if __name__ == "__main__":
    main()
