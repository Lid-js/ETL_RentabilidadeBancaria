# -*- coding: utf-8 -*-
"""
03_build_gold_ifdata.py
Construção da camada GOLD do pipeline IFData - Banco Central do Brasil.

    SILVER (fato_ifdata + dimensões)
            |
            v
    gold/base_analitica.parquet        (uma coluna por conta normalizada)
    gold/base_analitica_final.parquet  (indicadores econômico-financeiros)
    gold/base_analitica_final.csv
"""

import os

import duckdb

from config import (
    SILVER_DIR, GOLD_DIR, MACRO_PARQUET, MACRO_TRIM_PARQUET, COLUNAS_NORMALIZADAS,
)


def _p(dir_path, name):
    return os.path.join(dir_path, name).replace("\\", "/")


# =============================================================================
# BASE_ANALITICA
# fato_ifdata + dim_conta_normalizada -> pivot (uma coluna por conta canônica)
# + join com dim_instituicao (+ macro, se disponível)
# =============================================================================


def build_base_analitica(con):
    fato = _p(SILVER_DIR, "fato_ifdata.parquet")
    dim_conta_norm = _p(SILVER_DIR, "dim_conta_normalizada.parquet")
    dim_inst = _p(SILVER_DIR, "dim_instituicao.parquet")
    destino = _p(GOLD_DIR, "base_analitica.parquet")

    tem_macro = os.path.exists(MACRO_PARQUET)

    pivot_cols_sql = ",\n            ".join(
        f"MAX(CASE WHEN n.ContaNormalizada = '{col}' THEN f.Saldo END) AS {col}"
        for col in COLUNAS_NORMALIZADAS
    )

    macro_join = ""
    macro_select = ""
    if tem_macro:
        macro_join = f"""
        LEFT JOIN (
            SELECT
                CAST(EXTRACT(YEAR FROM data) * 100 + EXTRACT(MONTH FROM data)
                     AS INTEGER) AS AnoMes,
                "PIB_Acum12m_R$_mi_1995",
                Selic_Pct_aa
            FROM '{MACRO_PARQUET}'
            WHERE EXTRACT(MONTH FROM data) IN (3, 6, 9, 12)
        ) m ON base.AnoMes = m.AnoMes
        """
        macro_select = ', m."PIB_Acum12m_R$_mi_1995", m.Selic_Pct_aa'
    else:
        print("  ⚠ Parquet macroeconômico não encontrado — "
              "base_analitica será gerada sem PIB/Selic.")

    con.execute(f"""
        COPY (
            WITH base AS (
                SELECT
                    f.CodInst,
                    f.AnoMes,
                    {pivot_cols_sql}
                FROM '{fato}' f
                JOIN '{dim_conta_norm}' n
                    ON f.Conta = n.Conta AND f.Relatorio = n.Relatorio
                GROUP BY f.CodInst, f.AnoMes
            )
            SELECT
                base.*,
                i.CodConglomeradoFinanceiro,
                i.Tc,
                i.SegmentoTb,
                i.Atividade
                {macro_select}
            FROM base
            LEFT JOIN '{dim_inst}' i
                ON base.CodInst = i.CodInst AND base.AnoMes = i.AnoMes
            {macro_join}
            ORDER BY base.CodInst, base.AnoMes
        ) TO '{destino}' (FORMAT PARQUET)
    """)

    n = con.execute(f"SELECT COUNT(*) FROM '{destino}'").fetchone()[0]
    print(f"  ✓ base_analitica.parquet — {n:,} linhas")


# =============================================================================
# BASE_ANALITICA_FINAL
# Indicadores econômico-financeiros a partir da base_analitica
# =============================================================================


def _desacumula(col):
    """Contas de resultado (DRE) do IF.data vêm acumuladas no semestre:
    junho = jan-jun e dezembro = jul-dez. Devolve o valor do trimestre:
    jun - mar e dez - set, só quando o trimestre imediatamente anterior
    existe para a mesma instituição; senão, NULL (evita tratar um semestre
    como trimestre). Março e setembro já são trimestrais."""
    return f"""
        CASE
            WHEN b.AnoMes % 100 IN (6, 12) THEN
                CASE WHEN LAG(b.AnoMes) OVER w_inst = b.AnoMes - 3
                     THEN b.{col} - LAG(b.{col}) OVER w_inst
                END
            ELSE b.{col}
        END"""


def build_base_analitica_final(con):
    base = _p(GOLD_DIR, "base_analitica.parquet")
    destino_parquet = _p(GOLD_DIR, "base_analitica_final.parquet")
    destino_csv = _p(GOLD_DIR, "base_analitica_final.csv")

    cols = con.execute(f"DESCRIBE SELECT * FROM '{base}'").df()["column_name"].tolist()
    tem_macro = "Selic_Pct_aa" in cols
    tem_macro_trim = os.path.exists(MACRO_TRIM_PARQUET)
    macro_trim = MACRO_TRIM_PARQUET.replace("\\", "/")

    if tem_macro:
        # Uma linha por trimestre; senão o JOIN abaixo duplica o painel.
        macro_cte = f"""
        macro AS (
            SELECT DISTINCT AnoMes, Selic_Pct_aa FROM '{base}'
        ),
        """
        macro_join = "LEFT JOIN macro m ON b.AnoMes = m.AnoMes"
        selic_expr = "m.Selic_Pct_aa"
    else:
        macro_cte = ""
        macro_join = ""
        selic_expr = "CAST(NULL AS DOUBLE)"

    # PIB do modelo: variação real do PIB trimestral contra o mesmo trimestre do
    # ano anterior (SGS 22099), calculada no 00_extract_macro_bcb.py.
    if tem_macro_trim:
        pib_join = f"LEFT JOIN '{macro_trim}' pt ON b.AnoMes = pt.AnoMes"
        pib_var_expr = "pt.PIB_Real_var_aa_Pct"
        # TJur: Selic anualizada base 252 (SGS 4189), taxa anual oficial.
        # Substitui a SGS 4390 anualizada x12, que subestima a taxa com juros altos.
        selic_expr = "pt.Selic_aa_252"
    else:
        pib_join = ""
        pib_var_expr = "CAST(NULL AS DOUBLE)"

    query = f"""
        WITH {macro_cte}
        com_lag AS (
            SELECT
                b.*,
                {selic_expr}  AS TJur_val,
                {pib_var_expr} AS PIB_val,
                LAG(b.PATRIMONIO_LIQUIDO) OVER w_inst AS PL_lag,
                -- Contas de resultado desacumuladas (valor do trimestre)
                {_desacumula("LUCRO_LIQUIDO")}            AS LL_tri,
                {_desacumula("RESULTADO_INTERMEDIACAO")}  AS RINT_tri,
                {_desacumula("DESPESAS_PESSOAL")}         AS DPES_tri,
                {_desacumula("DESPESAS_ADMINISTRATIVAS")} AS DADM_tri
            FROM '{base}' b
            {macro_join}
            {pib_join}
            WINDOW w_inst AS (PARTITION BY b.CodInst ORDER BY b.AnoMes)
        ),
        com_ano AS (
            -- Acumulado no ano (YTD) do lucro trimestral desacumulado e PL médio
            -- do período (dezembro anterior até o trimestre corrente).
            SELECT
                *,
                CAST(AnoMes % 100 AS INTEGER) / 3                     AS k_tri,
                SUM(LL_tri)  OVER w_ano                               AS LL_ano,
                COUNT(LL_tri) OVER w_ano                              AS n_ll_ano,
                (SUM(PL_lag) OVER w_ano + PATRIMONIO_LIQUIDO)
                    / (COUNT(PL_lag) OVER w_ano + 1)                  AS PL_med_ano,
                COUNT(PL_lag) OVER w_ano                              AS n_pl_ano
            FROM com_lag
            WINDOW w_ano AS (
                PARTITION BY CodInst, AnoMes // 100 ORDER BY AnoMes
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
        ),
        indicadores AS (
            SELECT
                CodInst,
                AnoMes,
                Tc,
                SegmentoTb,
                Atividade,

                -- ROE: lucro do trimestre (desacumulado) anualizado (x4) sobre o
                -- PL do trimestre anterior. Base do modelo econométrico.
                (LL_tri * 4) / NULLIF(PL_lag, 0)                          AS ROE,

                -- ROE acumulado no ano anualizado (como o "ROE 9M" dos releases):
                -- lucro do ano até o trimestre x 4/k sobre o PL médio do período.
                -- Só quando todos os trimestres do ano estão presentes.
                CASE WHEN n_ll_ano = k_tri AND n_pl_ano = k_tri
                     THEN (LL_ano * 4.0 / k_tri) / NULLIF(PL_med_ano, 0)
                END                                                        AS ROE_ano_aa,

                CASE WHEN Tc = 1 THEN 1 ELSE 0 END                        AS PCap,
                TJur_val                                                   AS TJur,
                PIB_val                                                    AS PIB,

                PROVISAO_CREDITO / NULLIF(CARTEIRA_CREDITO, 0)             AS NRic,

                (DISPONIBILIDADES + APLICACOES_INTERFINANCEIRAS)
                    / NULLIF(ATIVO_TOTAL, 0)                                AS Liq,

                LN(ABS(NULLIF(ATIVO_TOTAL, 0)))                             AS Tam,

                RENDAS_PRESTACAO_SERVICOS / NULLIF(ABS(DESPESAS_PESSOAL), 0) AS Efic,

                IR_CSLL / NULLIF(RESULTADO_ANTES_TRIBUTACAO, 0)             AS CTrib,

                RINT_tri / NULLIF(ATIVO_TOTAL, 0)                           AS MF,

                CASE WHEN AnoMes BETWEEN 202003 AND 202112 THEN 1 ELSE 0 END AS Pand,

                ATIVO_TOTAL / NULLIF(PATRIMONIO_LIQUIDO, 0)                  AS ALA,

                (ABS(DPES_tri) + ABS(DADM_tri))
                    / NULLIF(ATIVO_TOTAL, 0)                                 AS DOTAT
            FROM com_ano
        )
        SELECT
            CodInst,
            AnoMes,
            Tc,
            SegmentoTb,
            Atividade,
            ROE,
            LAG(ROE) OVER (PARTITION BY CodInst ORDER BY AnoMes) AS ROE_lag,
            ROE_ano_aa,
            PCap,
            TJur,
            PIB,
            NRic,
            Liq,
            Tam,
            Efic,
            CTrib,
            MF,
            Pand,
            ALA,
            DOTAT
        FROM indicadores
        ORDER BY CodInst, AnoMes
    """

    # Painel: acrescenta as séries macro já agregadas no mesmo trimestre (AnoMes).
    if tem_macro_trim:
        query = f"""
            SELECT p.*, mt.* EXCLUDE (AnoMes)
            FROM ( {query} ) p
            LEFT JOIN '{macro_trim}' mt ON p.AnoMes = mt.AnoMes
            ORDER BY p.CodInst, p.AnoMes
        """
    else:
        print("  ⚠ macro_bcb_trimestral.parquet não encontrado — "
              "painel será gerado sem inflação e demais séries macro.")

    con.execute(f"COPY ( {query} ) TO '{destino_parquet}' (FORMAT PARQUET)")
    con.execute(f"""
        COPY ( SELECT * FROM '{destino_parquet}' )
        TO '{destino_csv}' (FORMAT CSV, HEADER)
    """)

    n = con.execute(f"SELECT COUNT(*) FROM '{destino_parquet}'").fetchone()[0]
    ncols = con.execute(f"DESCRIBE SELECT * FROM '{destino_parquet}'").df().shape[0]
    print(f"  ✓ base_analitica_final.parquet/.csv — {n:,} linhas | {ncols} colunas")


# =============================================================================
# MAIN
# =============================================================================


def main():
    print("=" * 65)
    print("  GOLD IFDATA — SILVER -> GOLD")
    print("=" * 65)

    for req in ("fato_ifdata.parquet", "dim_conta_normalizada.parquet",
                "dim_instituicao.parquet"):
        caminho = _p(SILVER_DIR, req)
        if not os.path.exists(caminho):
            raise FileNotFoundError(
                f"Arquivo SILVER ausente: {caminho}\n"
                f"Rode antes: python 02_transform_silver_ifdata.py"
            )

    con = duckdb.connect()

    print("\n🔄 Construindo camada GOLD...")
    build_base_analitica(con)
    build_base_analitica_final(con)

    con.close()

    print(f"\n✅ GOLD concluída em: {os.path.abspath(GOLD_DIR)}")


if __name__ == "__main__":
    main()
