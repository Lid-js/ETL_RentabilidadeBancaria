# -*- coding: utf-8 -*-
"""
ETL_RentabilidadeBancaria.py
Orquestrador do pipeline IFData - Banco Central do Brasil.

Roda as etapas em sequência:
    00_extract_macro_bcb.py       -> MACRO  (séries SGS mensais e trimestrais)
    01_extract_raw_ifdata.py      -> RAW    (CSV brutos da API)
    02_transform_silver_ifdata.py -> SILVER (dimensões + fato em Parquet)
    03_build_gold_ifdata.py       -> GOLD   (base analítica com indicadores)
    04_teste_continuidade.py      -> teste de continuidade das contas (qualidade/)

Os argumentos de linha de comando são repassados à etapa de extração, ex.:
    python ETL_RentabilidadeBancaria.py --periodos 202412,202503
"""

import os
import runpy
import sys

from config import VALORES_DIR

PASTA = os.path.dirname(os.path.abspath(__file__))

ETAPAS = [
    "00_extract_macro_bcb.py",
    "01_extract_raw_ifdata.py",
    "02_transform_silver_ifdata.py",
    "03_build_gold_ifdata.py",
    "04_teste_continuidade.py",
]


def main():
    for etapa in ETAPAS:
        print(f"\n>>> Executando {etapa}\n")
        runpy.run_path(os.path.join(PASTA, etapa), run_name="__main__")

        # Sem CSVs de valores não há o que transformar nas etapas seguintes.
        if etapa.startswith("01") and not any(
            f.endswith(".csv") for f in os.listdir(VALORES_DIR)
        ):
            print("\n✗ Nenhum dado foi extraído da API (veja os avisos acima).")
            print("  Tente novamente mais tarde; períodos já baixados são pulados.")
            sys.exit(1)


if __name__ == "__main__":
    main()
