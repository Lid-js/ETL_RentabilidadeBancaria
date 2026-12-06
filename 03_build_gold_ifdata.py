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

Unidade de análise: CodInst (conglomerado prudencial "C..." ou instituição
independente). Quando uma instituição independente passa a liderar um
conglomerado, o código muda (ex.: Caixa 00360305 -> C0051626). IdEntidade é o
identificador persistente da entidade: liga o código individual do líder ao
código do conglomerado, e as defasagens (PL_lag, desacumulação, ROE_lag) são
calculadas por IdEntidade. Na troca de código, a ligação só é usada se o ativo
total variar menos de LIMITE_QUEBRA_ATIVO; acima disso, a troca muda o
perímetro da entidade e as defasagens daquele trimestre ficam nulas.
"""

import os

import duckdb

from config import (
    SILVER_DIR, GOLD_DIR, MACRO_PARQUET, MACRO_TRIM_PARQUET, COLUNAS_NORMALIZADAS,
)


# Variação máxima do ativo total na troca de código para tratar os dois códigos
# como a mesma entidade nas defasagens (|ATIVO_t / ATIVO_t-1 - 1|).
LIMITE_QUEBRA_ATIVO = 0.20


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
                PIB_Mensal_RS_mi,
                Selic_Pct_aa
            FROM '{MACRO_PARQUET}'
            WHERE EXTRACT(MONTH FROM data) IN (3, 6, 9, 12)
        ) m ON base.AnoMes = m.AnoMes
        """
        macro_select = ', m.PIB_Mensal_RS_mi, m.Selic_Pct_aa'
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
                WHERE f.CodInst IS NOT NULL
                  AND TRIM(CAST(f.CodInst AS VARCHAR)) <> ''
                GROUP BY f.CodInst, f.AnoMes
            )
            SELECT
                base.*,
                i.NomeInstituicao,
                i.CodConglomeradoFinanceiro,
                i.CnpjLider,
                i.Tc,
                i.Tcb,
                i.SegmentoTb,
                i.Atividade,
                i.Sr,
                i.Situacao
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
    existe para a mesma entidade (IdEntidade) e não houve quebra de perímetro
    na troca de código; senão, NULL (evita tratar um semestre como
    trimestre). Março e setembro já são trimestrais."""
    return f"""
        CASE
            WHEN b.AnoMes % 100 IN (6, 12) THEN
                CASE WHEN LAG(b.AnoMes) OVER w_inst = b.AnoMes - 3
                          AND NOT b.QuebraCodigo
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
        -- Identificador persistente de entidade -------------------------------
        -- Conglomerado "C..." cuja instituição líder (CnpjLider = código
        -- individual) aparece na base como independente em outros trimestres:
        -- os dois códigos são a mesma entidade. Só liga quando a relação é
        -- 1 para 1 e os dois códigos nunca coexistem no mesmo trimestre.
        ind_codes AS (
            SELECT DISTINCT CodInst FROM '{base}' WHERE CodInst NOT LIKE 'C%'
        ),
        lider AS (
            SELECT CodInst, CnpjLider, COUNT(*) AS n
            FROM '{base}'
            WHERE CodInst LIKE 'C%'
              AND CnpjLider IN (SELECT CodInst FROM ind_codes)
            GROUP BY 1, 2
        ),
        lider1 AS (
            SELECT CodInst, arg_max(CnpjLider, n) AS CnpjLider
            FROM lider GROUP BY 1
        ),
        lider_u AS (
            SELECT l.*
            FROM lider1 l
            WHERE l.CnpjLider IN (
                    SELECT CnpjLider FROM lider1 GROUP BY 1 HAVING COUNT(*) = 1)
              AND NOT EXISTS (
                    SELECT 1 FROM '{base}' a JOIN '{base}' c
                      ON a.AnoMes = c.AnoMes
                    WHERE a.CodInst = l.CnpjLider AND c.CodInst = l.CodInst)
        ),
        ent AS (
            SELECT
                b.*,
                COALESCE(lu.CnpjLider, b.CodInst) AS IdEntidade
            FROM '{base}' b
            LEFT JOIN lider_u lu ON b.CodInst = lu.CodInst
        ),
        ent2 AS (
            SELECT
                *,
                COALESCE(LAG(CodInst) OVER w_e <> CodInst, FALSE) AS TrocaCodigo,
                COALESCE(
                    LAG(CodInst) OVER w_e <> CodInst
                    AND (ATIVO_TOTAL IS NULL
                         OR LAG(ATIVO_TOTAL) OVER w_e IS NULL
                         OR ABS(ATIVO_TOTAL / NULLIF(LAG(ATIVO_TOTAL) OVER w_e, 0) - 1)
                            >= {LIMITE_QUEBRA_ATIVO}),
                    FALSE)                                         AS QuebraCodigo
            FROM ent
            WINDOW w_e AS (PARTITION BY IdEntidade ORDER BY AnoMes)
        ),
        com_lag AS (
            SELECT
                b.*,
                {selic_expr}  AS TJur_val,
                {pib_var_expr} AS PIB_val,
                CASE WHEN NOT b.QuebraCodigo
                     THEN LAG(b.PATRIMONIO_LIQUIDO) OVER w_inst
                END AS PL_lag,
                -- Contas de resultado desacumuladas (valor do trimestre)
                {_desacumula("LUCRO_LIQUIDO")}            AS LL_tri,
                {_desacumula("RESULTADO_INTERMEDIACAO")}  AS RINT_tri,
                {_desacumula("DESPESAS_PESSOAL")}         AS DPES_tri,
                {_desacumula("DESPESAS_ADMINISTRATIVAS")} AS DADM_tri
            FROM ent2 b
            {macro_join}
            {pib_join}
            WINDOW w_inst AS (PARTITION BY b.IdEntidade ORDER BY b.AnoMes)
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
                PARTITION BY IdEntidade, AnoMes // 100 ORDER BY AnoMes
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
        ),
        indicadores AS (
            SELECT
                IdEntidade,
                CodInst,
                AnoMes,
                NomeInstituicao,
                TrocaCodigo,
                QuebraCodigo,
                Tc,
                Tcb,
                SegmentoTb,
                Atividade,
                Sr,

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

                -- PECLD (perdas estimadas com créditos de liquidação duvidosa) vem
                -- negativa no IF.data (conta redutora do ativo): em módulo.
                ABS(PECLD) / NULLIF(CARTEIRA_CREDITO, 0)                   AS NRic,

                (DISPONIBILIDADES + APLICACOES_INTERFINANCEIRAS)
                    / NULLIF(ATIVO_TOTAL, 0)                                AS Liq,

                LN(ABS(NULLIF(ATIVO_TOTAL, 0)))                             AS Tam,

                RENDAS_PRESTACAO_SERVICOS / NULLIF(ABS(DESPESAS_PESSOAL), 0) AS Efic,

                -- IR/CSLL vem com sinal de despesa (negativo): troca o sinal para
                -- a carga ficar positiva. Não usa módulo porque crédito tributário
                -- (IR positivo) deve reduzir a carga, não aumentá-la.
                (0 - IR_CSLL) / NULLIF(RESULTADO_ANTES_TRIBUTACAO, 0)       AS CTrib,

                RINT_tri / NULLIF(ATIVO_TOTAL, 0)                           AS MF,

                CASE WHEN AnoMes BETWEEN 202003 AND 202112 THEN 1 ELSE 0 END AS Pand,

                ATIVO_TOTAL / NULLIF(PATRIMONIO_LIQUIDO, 0)                  AS ALA,

                (ABS(DPES_tri) + ABS(DADM_tri))
                    / NULLIF(ATIVO_TOTAL, 0)                                 AS DOTAT,

                -- Estrutura de funding (mix de captação): depósitos totais / ativo total
                -- (Bernardelli, 2021; D'Oliveira, 2014).
                DEPOSITOS_TOTAIS / NULLIF(ATIVO_TOTAL, 0)                    AS DepTAT
            FROM com_ano
        )
        SELECT
            IdEntidade,
            CodInst,
            AnoMes,
            NomeInstituicao,
            TrocaCodigo,
            Tc,
            Tcb,
            SegmentoTb,
            Atividade,
            Sr,
            ROE,
            CASE WHEN NOT QuebraCodigo
                 THEN LAG(ROE) OVER (PARTITION BY IdEntidade ORDER BY AnoMes)
            END                                                    AS ROE_lag,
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
            DOTAT,
            DepTAT
        FROM indicadores
        ORDER BY IdEntidade, AnoMes
    """

    # Painel: acrescenta as séries macro já agregadas no mesmo trimestre (AnoMes).
    if tem_macro_trim:
        query = f"""
            SELECT p.*, mt.* EXCLUDE (AnoMes)
            FROM ( {query} ) p
            LEFT JOIN '{macro_trim}' mt ON p.AnoMes = mt.AnoMes
            ORDER BY p.IdEntidade, p.AnoMes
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
