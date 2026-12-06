# -*- coding: utf-8 -*-
"""
02_transform_silver_ifdata.py
Transformação RAW -> SILVER do pipeline IFData - Banco Central do Brasil.

Lê os CSVs em ifdata_output/raw/{cadastro,valores}/ e produz, via DuckDB
(sem dependência de pyarrow):

    silver/dim_periodo.parquet
    silver/dim_instituicao.parquet
    silver/dim_conta.parquet
    silver/dim_conta_normalizada.parquet
    silver/fato_ifdata.parquet
"""

import os
import sys

import duckdb

from config import (
    CADASTRO_DIR, VALORES_DIR, SILVER_DIR, RELATORIOS,
    MAPA_CONTAS_NORMALIZADAS,
)


def _glob(dir_path, pattern):
    return os.path.join(dir_path, pattern).replace("\\", "/")


# =============================================================================
# DIM_PERIODO
# =============================================================================


def build_dim_periodo(con):
    pattern = _glob(VALORES_DIR, "*.csv")
    destino = _glob(SILVER_DIR, "dim_periodo.parquet")

    con.execute(f"""
        COPY (
            SELECT DISTINCT
                CAST(_Periodo AS INTEGER)                       AS AnoMes,
                CAST(_Periodo AS INTEGER) // 100                AS Ano,
                CAST(_Periodo AS INTEGER) % 100                 AS Mes,
                CASE CAST(_Periodo AS INTEGER) % 100
                    WHEN 3  THEN 1
                    WHEN 6  THEN 2
                    WHEN 9  THEN 3
                    WHEN 12 THEN 4
                END                                              AS Trimestre
            FROM read_csv_auto('{pattern}', union_by_name=true, ignore_errors=true)
            ORDER BY AnoMes
        ) TO '{destino}' (FORMAT PARQUET)
    """)

    n = con.execute(f"SELECT COUNT(*) FROM '{destino}'").fetchone()[0]
    print(f"  ✓ dim_periodo.parquet — {n:,} períodos")


# =============================================================================
# DIM_INSTITUICAO
# =============================================================================


def build_dim_instituicao(con):
    pattern = _glob(CADASTRO_DIR, "*.csv")
    destino = _glob(SILVER_DIR, "dim_instituicao.parquet")

    if not os.path.exists(CADASTRO_DIR) or not os.listdir(CADASTRO_DIR):
        print("  ⚠ dim_instituicao: nenhum CSV de cadastro encontrado, pulando.")
        return

    # Instituições individuais (como antes) + uma linha por conglomerado
    # financeiro (CodInst = CodConglomeradoFinanceiro), que herda Tc,
    # SegmentoTb e Atividade da instituição líder (CnpjInstituicaoLider) no
    # mesmo período. Sem isso, as linhas C00... da base (BB, Caixa, Banrisul,
    # BRB, Banestes etc.) ficam com Tc nulo e PCap = 0 no 03_build_gold.
    # Fallback: se o líder não estiver no cadastro do período, usa a moda do
    # Tc dos membros do conglomerado.
    con.execute(f"""
        COPY (
            WITH cad AS (
                SELECT
                    CodInst,
                    CAST(_AnoMes AS INTEGER)       AS AnoMes,
                    CodConglomeradoFinanceiro,
                    CnpjInstituicaoLider,
                    TRY_CAST(Tc AS INTEGER)        AS Tc,
                    SegmentoTb,
                    Atividade
                FROM read_csv_auto('{pattern}', union_by_name=true,
                                   ignore_errors=true, all_varchar=true)
            ),
            inst AS (
                SELECT DISTINCT
                    CodInst, AnoMes, CodConglomeradoFinanceiro,
                    Tc, SegmentoTb, Atividade
                FROM cad
            ),
            membros AS (
                SELECT
                    CodConglomeradoFinanceiro,
                    AnoMes,
                    ANY_VALUE(CnpjInstituicaoLider) AS CnpjLider,
                    MODE(Tc)                        AS TcModa
                FROM cad
                WHERE CodConglomeradoFinanceiro IS NOT NULL
                GROUP BY CodConglomeradoFinanceiro, AnoMes
            ),
            cong AS (
                SELECT
                    m.CodConglomeradoFinanceiro       AS CodInst,
                    m.AnoMes,
                    m.CodConglomeradoFinanceiro,
                    COALESCE(l.Tc, m.TcModa)          AS Tc,
                    l.SegmentoTb,
                    l.Atividade
                FROM membros m
                LEFT JOIN cad l
                    ON l.CodInst = m.CnpjLider AND l.AnoMes = m.AnoMes
            )
            SELECT * FROM inst
            UNION ALL
            SELECT * FROM cong
        ) TO '{destino}' (FORMAT PARQUET)
    """)

    n = con.execute(f"SELECT COUNT(*) FROM '{destino}'").fetchone()[0]
    print(f"  ✓ dim_instituicao.parquet — {n:,} registros")


# =============================================================================
# DIM_CONTA (catálogo de contas por relatório, conforme aparecem no RAW)
# =============================================================================


def build_dim_conta(con):
    destino = _glob(SILVER_DIR, "dim_conta.parquet")

    selects = []
    for relatorio_nome in RELATORIOS.values():
        if not os.path.exists(VALORES_DIR):
            continue
        arquivos = [f for f in os.listdir(VALORES_DIR) if f.startswith(relatorio_nome)]
        if not arquivos:
            continue
        pattern = _glob(VALORES_DIR, f"{relatorio_nome}_*.csv")
        selects.append(f"""
            SELECT DISTINCT
                Conta,
                NomeColuna,
                '{relatorio_nome}' AS Relatorio
            FROM read_csv_auto('{pattern}', union_by_name=true, ignore_errors=true)
        """)

    if not selects:
        print("  ⚠ dim_conta: nenhum CSV de valores encontrado, pulando.")
        return

    query = " UNION ALL ".join(selects)
    con.execute(f"""
        COPY ( {query} ORDER BY Relatorio, Conta )
        TO '{destino}' (FORMAT PARQUET)
    """)

    n = con.execute(f"SELECT COUNT(*) FROM '{destino}'").fetchone()[0]
    print(f"  ✓ dim_conta.parquet — {n:,} contas catalogadas")


# =============================================================================
# DIM_CONTA_NORMALIZADA (mapa fixo definido em config.py)
# =============================================================================


def build_dim_conta_normalizada(con):
    destino = _glob(SILVER_DIR, "dim_conta_normalizada.parquet")

    con.execute("""
        CREATE OR REPLACE TEMP TABLE _dim_conta_normalizada (
            Conta INTEGER,
            Relatorio VARCHAR,
            ContaNormalizada VARCHAR,
            Descricao VARCHAR
        )
    """)

    con.executemany(
        "INSERT INTO _dim_conta_normalizada VALUES (?, ?, ?, ?)",
        MAPA_CONTAS_NORMALIZADAS,
    )

    con.execute(f"""
        COPY (
            SELECT * FROM _dim_conta_normalizada ORDER BY ContaNormalizada, Conta
        ) TO '{destino}' (FORMAT PARQUET)
    """)

    n = con.execute(f"SELECT COUNT(*) FROM '{destino}'").fetchone()[0]
    print(f"  ✓ dim_conta_normalizada.parquet — {n:,} mapeamentos")


# =============================================================================
# FATO_IFDATA (união de todos os relatórios de valores)
# =============================================================================


def build_fato_ifdata(con):
    destino = _glob(SILVER_DIR, "fato_ifdata.parquet")

    selects = []
    for relatorio_nome in RELATORIOS.values():
        if not os.path.exists(VALORES_DIR):
            continue
        arquivos = [f for f in os.listdir(VALORES_DIR) if f.startswith(relatorio_nome)]
        if not arquivos:
            continue
        pattern = _glob(VALORES_DIR, f"{relatorio_nome}_*.csv")
        selects.append(f"""
            SELECT
                CodInst,
                CAST(_Periodo AS INTEGER) AS AnoMes,
                CAST(Conta AS INTEGER)    AS Conta,
                '{relatorio_nome}'        AS Relatorio,
                CAST(Saldo AS DOUBLE)     AS Saldo
            FROM read_csv_auto('{pattern}', union_by_name=true, ignore_errors=true)
        """)

    if not selects:
        print("  ⚠ fato_ifdata: nenhum CSV de valores encontrado, pulando.")
        return

    query = " UNION ALL ".join(selects)
    con.execute(f"""
        COPY (
            SELECT DISTINCT * FROM ( {query} )
            ORDER BY CodInst, AnoMes, Relatorio, Conta
        ) TO '{destino}' (FORMAT PARQUET)
    """)

    n = con.execute(f"SELECT COUNT(*) FROM '{destino}'").fetchone()[0]
    print(f"  ✓ fato_ifdata.parquet — {n:,} linhas (PK lógica: CodInst, AnoMes, Conta)")


# =============================================================================
# MAIN
# =============================================================================


def main():
    print("=" * 65)
    print("  TRANSFORM IFDATA — RAW -> SILVER")
    print("=" * 65)

    con = duckdb.connect()

    print("\n🔄 Construindo camada SILVER...")
    build_dim_periodo(con)
    build_dim_instituicao(con)
    build_dim_conta(con)
    build_dim_conta_normalizada(con)
    build_fato_ifdata(con)

    con.close()

    print(f"\n✅ SILVER concluída em: {os.path.abspath(SILVER_DIR)}")


if __name__ == "__main__":
    main()
