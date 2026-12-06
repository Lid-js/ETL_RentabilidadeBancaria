# -*- coding: utf-8 -*-
"""
config.py
Configurações centrais do pipeline IFData - Banco Central do Brasil.

Camadas do pipeline:
    RAW      -> raw/cadastro, raw/valores          (01_extract_raw_ifdata.py)
    SILVER   -> silver/dim_*.parquet, fato_ifdata   (02_transform_silver_ifdata.py)
    GOLD     -> gold/base_analitica*.parquet/csv    (03_build_gold_ifdata.py)
"""

import os

# =============================================================================
# CAMINHOS
# =============================================================================

# Pasta local onde os dados serão salvos (ao lado dos scripts).
BASE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dados")
OUTPUT_DIR = os.path.join(BASE_DIR, "ifdata_output")

RAW_DIR = os.path.join(OUTPUT_DIR, "raw")
CADASTRO_DIR = os.path.join(RAW_DIR, "cadastro")
VALORES_DIR = os.path.join(RAW_DIR, "valores")

SILVER_DIR = os.path.join(OUTPUT_DIR, "silver")
GOLD_DIR = os.path.join(OUTPUT_DIR, "gold")

# Local opcional de um parquet macroeconômico externo (PIB, Selic, etc.).
# Se o arquivo não existir, o 03_build_gold_ifdata.py simplesmente pula essa junção.
MACRO_PARQUET = os.path.join(OUTPUT_DIR, "analitico", "macro_bcb_bruto.parquet")
# Mesmas séries agregadas por trimestre (AnoMes = mês final do trimestre), gerado
# pelo 00_extract_macro_bcb.py e unido ao painel final pelo 03_build_gold_ifdata.py.
MACRO_TRIM_PARQUET = os.path.join(OUTPUT_DIR, "analitico", "macro_bcb_trimestral.parquet")

CHECKPOINT_DIR = os.path.join(OUTPUT_DIR, "_checkpoint")
CHECKPOINT_CAD_LOG = os.path.join(CHECKPOINT_DIR, "cadastro_periodos_ok.txt")
CHECKPOINT_VAL_LOG = os.path.join(CHECKPOINT_DIR, "valores_periodos_ok.txt")

for _p in (OUTPUT_DIR, RAW_DIR, CADASTRO_DIR, VALORES_DIR,
           SILVER_DIR, GOLD_DIR, CHECKPOINT_DIR):
    os.makedirs(_p, exist_ok=True)

# =============================================================================
# API BACEN - OLINDA / IFDATA
# =============================================================================

BASE_URL = "https://olinda.bcb.gov.br/olinda/servico/IFDATA/versao/v1/odata"

CONCORRENTE = 5
TIMEOUT_S = 180
MAX_RETRIES = 6
MAX_PAGES = 1000  # teto de segurança: 1000 páginas x PAGE_SIZE linhas por relatório
PAGE_SIZE = 1000
DELAY_ENTRE_LOTES = 3

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
    "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
}

# TipoInstituicao do IF.data: 1 = Conglomerados Prudenciais e Instituições
# Independentes, 2 = Conglomerados Financeiros e Instituições Independentes,
# 3 = Instituições Individuais. O pipeline usa o tipo 2. O tipo não separa
# bancos de cooperativas: esse recorte é feito pela coluna Tcb do cadastro.
TIPOS = {
    2: "Conglomerados_Financeiros_e_Inst_Independentes",
}

RELATORIOS = {
    "1": "resumo",
    "2": "ativo",
    "3": "passivo",
    "4": "demonstracao_resultado",
}

# =============================================================================
# DIM_CONTA_NORMALIZADA
# Harmoniza a quebra estrutural do plano de contas do IFData ocorrida em 2025:
# cada conta "antiga" (< 2025) é mapeada para o mesmo rótulo canônico que sua
# equivalente "nova" (>= 2025), permitindo montar séries históricas contínuas.
# =============================================================================
# Tupla: (Conta, Relatorio, ContaNormalizada, Descricao)

MAPA_CONTAS_NORMALIZADAS = [
    # --- Relatório: resumo ---
    (140220, "resumo", "ATIVO_TOTAL", "Ativo Total"),
    (78182,  "resumo", "ATIVO_TOTAL", "Ativo Total"),

    (140246, "resumo", "PATRIMONIO_LIQUIDO", "Patrimônio Líquido"),
    (78186,  "resumo", "PATRIMONIO_LIQUIDO", "Patrimônio Líquido"),

    (141870, "resumo", "LUCRO_LIQUIDO", "Lucro Líquido"),
    (78187,  "resumo", "LUCRO_LIQUIDO", "Lucro Líquido"),

    (141873, "resumo", "CARTEIRA_CREDITO", "Carteira de Crédito"),
    (78183,  "resumo", "CARTEIRA_CREDITO", "Carteira de Crédito"),

    # --- Relatório: demonstracao_resultado ---
    (141851, "demonstracao_resultado", "RESULTADO_INTERMEDIACAO",
     "Resultado de Intermediação Financeira"),
    (78215,  "demonstracao_resultado", "RESULTADO_INTERMEDIACAO",
     "Resultado de Intermediação Financeira"),

    (141867, "demonstracao_resultado", "RESULTADO_ANTES_TRIBUTACAO",
     "Resultado antes da Tributação sobre o Lucro"),
    (78226,  "demonstracao_resultado", "RESULTADO_ANTES_TRIBUTACAO",
     "Resultado antes da Tributação sobre o Lucro"),

    (141858, "demonstracao_resultado", "DESPESAS_PESSOAL", "Despesas de Pessoal"),
    (78218,  "demonstracao_resultado", "DESPESAS_PESSOAL", "Despesas de Pessoal"),

    (141859, "demonstracao_resultado", "DESPESAS_ADMINISTRATIVAS",
     "Despesas Administrativas"),
    (78219,  "demonstracao_resultado", "DESPESAS_ADMINISTRATIVAS",
     "Despesas Administrativas"),

    (141856, "demonstracao_resultado", "RENDAS_TARIFAS", "Rendas de Tarifas Bancárias"),
    (78217,  "demonstracao_resultado", "RENDAS_TARIFAS", "Rendas de Tarifas Bancárias"),

    (141857, "demonstracao_resultado", "RENDAS_PRESTACAO_SERVICOS",
     "Rendas de Prestação de Serviços"),
    (78216,  "demonstracao_resultado", "RENDAS_PRESTACAO_SERVICOS",
     "Rendas de Prestação de Serviços"),

    (141868, "demonstracao_resultado", "IR_CSLL",
     "Imposto de Renda e Contribuição Social sobre o Lucro"),
    (78228,  "demonstracao_resultado", "IR_CSLL",
     "Imposto de Renda e Contribuição Social sobre o Lucro"),

    # --- Relatório: ativo ---
    (140198, "ativo", "DISPONIBILIDADES", "Disponibilidades"),
    (78188,  "ativo", "DISPONIBILIDADES", "Disponibilidades"),

    (140199, "ativo", "APLICACOES_INTERFINANCEIRAS",
     "Aplicações Interfinanceiras de Liquidez"),
    (78189,  "ativo", "APLICACOES_INTERFINANCEIRAS",
     "Aplicações Interfinanceiras de Liquidez"),

    # Pós-Res. 4.966 (2025): 140201/140202 = Valor Contábil Bruto / Perda Esperada
    # das Operações de Crédito (bloco "e"). 140207/140208 são de Arrendamento (bloco "f").
    (140201, "ativo", "OPERACOES_CREDITO", "Operações de Crédito"),
    (78191,  "ativo", "OPERACOES_CREDITO", "Operações de Crédito"),

    (140202, "ativo", "PECLD",
     "Perdas Estimadas com Créditos de Liquidação Duvidosa (PECLD)"),
    (78192,  "ativo", "PECLD",
     "Perdas Estimadas com Créditos de Liquidação Duvidosa (PECLD)"),

    # Passivo: depósitos totais (à vista, poupança, interfinanceiros, a prazo e outros).
    (140228, "passivo", "DEPOSITOS_TOTAIS", "Depósitos Totais"),
    (78287,  "passivo", "DEPOSITOS_TOTAIS", "Depósitos Totais"),
]

# Colunas finais da base GOLD "wide" (uma coluna por ContaNormalizada)
COLUNAS_NORMALIZADAS = sorted({linha[2] for linha in MAPA_CONTAS_NORMALIZADAS})
