# -*- coding: utf-8 -*-
"""
04_teste_continuidade.py
Teste de continuidade das contas do IF.data usadas na base analítica.

O plano de contas do IF.data mudou em 2025 (Res. CMN 4.966): as contas
78xxx valem até 2024T4 e as 140xxx/141xxx a partir de 2025T1. O config.py
liga cada par ao mesmo rótulo canônico (MAPA_CONTAS_NORMALIZADAS). Este
script verifica, para cada conta canônica, se a série é contínua de 2000 até
o último trimestre disponível:

    T1  Código: em cada trimestre há exatamente um código da conta (o antigo
        até 2024T4, o novo depois), sem trimestre vazio nem sobreposição.
    T2  Cobertura: proporção dos bancos da amostra (Tcb B1, B2, B4) com valor
        informado; acusa queda de mais de 10 p.p. de um trimestre para o outro.
    T3  Nível (contas de saldo): para os bancos presentes em t e em t-1 com o
        mesmo CodInst, razão entre as somas (t / t-1) e mediana da variação
        individual; acusa saltos fora de [0,75; 1,33] na soma ou de mais de
        25% na mediana.
    T4  Acumulação (contas de resultado): o IF.data acumula o resultado no
        semestre, e a gold desacumula junho e dezembro. Para os mesmos bancos,
        a mediana de |jun/mar| e |dez/set| deve ficar perto de 2; um valor
        perto de 1 indicaria que o período deixou de ser acumulado.

Saídas em dados/ifdata_output/qualidade/:
    continuidade_codigos.csv, continuidade_cobertura.csv,
    continuidade_nivel.csv, continuidade_acumulacao.csv,
    continuidade_resumo.txt
"""

import os

import duckdb

from config import SILVER_DIR, GOLD_DIR, OUTPUT_DIR, MAPA_CONTAS_NORMALIZADAS

QUALIDADE_DIR = os.path.join(OUTPUT_DIR, "qualidade")
os.makedirs(QUALIDADE_DIR, exist_ok=True)

TCB_BANCOS = ("B1", "B2", "B4")
INICIO_NOVO_PLANO = 202503
QUEDA_COBERTURA = 0.10
FAIXA_SOMA = (0.75, 1.33)
LIMITE_MEDIANA = 0.25
FAIXA_ACUMULACAO = (1.5, 2.6)

# Contas de resultado (acumuladas no semestre); as demais são saldos.
CONTAS_RESULTADO = {
    "LUCRO_LIQUIDO", "RESULTADO_INTERMEDIACAO", "RESULTADO_ANTES_TRIBUTACAO",
    "DESPESAS_PESSOAL", "DESPESAS_ADMINISTRATIVAS", "RENDAS_TARIFAS",
    "RENDAS_PRESTACAO_SERVICOS", "IR_CSLL",
}


def _p(name, pasta=SILVER_DIR):
    return os.path.join(pasta, name).replace("\\", "/")


def _trim(anomes):
    return f"{anomes // 100}T{(anomes % 100) // 3}"


def main():
    con = duckdb.connect()
    # O Tcb vem da base_analitica (gold), a mesma usada para recortar a
    # amostra de bancos nas análises; por isso o teste roda depois do 03.
    fato, dim_per = _p("fato_ifdata.parquet"), _p("dim_periodo.parquet")
    dim_inst = _p("base_analitica.parquet", GOLD_DIR)

    novos = {c for c, _, _, _ in MAPA_CONTAS_NORMALIZADAS if c >= 100000}
    con.execute("CREATE TABLE mapa (Conta INTEGER, Relatorio VARCHAR, "
                "ContaNormalizada VARCHAR, Novo BOOLEAN)")
    con.executemany("INSERT INTO mapa VALUES (?, ?, ?, ?)",
                    [(c, r, n, c in novos)
                     for c, r, n, _ in MAPA_CONTAS_NORMALIZADAS])

    # Painel: conta canônica x banco x trimestre (amostra de bancos)
    con.execute(f"""
        CREATE TABLE painel AS
        SELECT m.ContaNormalizada, m.Conta, m.Novo, f.CodInst, f.AnoMes, f.Saldo
        FROM '{fato}' f
        JOIN mapa m ON f.Conta = m.Conta AND f.Relatorio = m.Relatorio
        JOIN '{dim_inst}' i ON f.CodInst = i.CodInst AND f.AnoMes = i.AnoMes
        WHERE i.Tcb IN {TCB_BANCOS}
    """)
    con.execute(f"""
        CREATE TABLE bancos AS
        SELECT i.AnoMes, COUNT(DISTINCT i.CodInst) AS n_bancos
        FROM '{dim_inst}' i
        WHERE i.Tcb IN {TCB_BANCOS}
        GROUP BY 1
    """)
    periodos = [r[0] for r in con.execute(
        f"SELECT AnoMes FROM '{dim_per}' ORDER BY 1").fetchall()]
    contas = sorted({n for _, _, n, _ in MAPA_CONTAS_NORMALIZADAS})
    alertas = []

    # ---------------------------------------------------------------- T1
    t1 = con.execute("""
        SELECT ContaNormalizada, AnoMes,
               COUNT(DISTINCT Conta) AS n_codigos,
               STRING_AGG(DISTINCT CAST(Conta AS VARCHAR), '+') AS codigos,
               BOOL_OR(Novo) AS tem_novo, BOOL_OR(NOT Novo) AS tem_antigo
        FROM painel GROUP BY 1, 2
    """).df()
    for conta in contas:
        sub = t1[t1.ContaNormalizada == conta].set_index("AnoMes")
        for am in periodos:
            if am not in sub.index:
                alertas.append(f"T1 {conta} {_trim(am)}: nenhum código informado")
                continue
            r = sub.loc[am]
            esperado_novo = am >= INICIO_NOVO_PLANO
            if r.n_codigos > 1 or bool(r.tem_novo) != esperado_novo:
                alertas.append(f"T1 {conta} {_trim(am)}: códigos {r.codigos}")
    t1.sort_values(["ContaNormalizada", "AnoMes"]).to_csv(
        _p("continuidade_codigos.csv", QUALIDADE_DIR), index=False)

    # ---------------------------------------------------------------- T2
    t2 = con.execute("""
        SELECT p.ContaNormalizada, p.AnoMes,
               COUNT(DISTINCT p.CodInst) FILTER (WHERE p.Saldo IS NOT NULL)
                   AS n_informado,
               b.n_bancos
        FROM painel p JOIN bancos b USING (AnoMes)
        GROUP BY 1, 2, b.n_bancos ORDER BY 1, 2
    """).df()
    t2["cobertura"] = t2.n_informado / t2.n_bancos
    t2["variacao_pp"] = t2.groupby("ContaNormalizada").cobertura.diff()
    for r in t2[t2.variacao_pp < -QUEDA_COBERTURA].itertuples():
        alertas.append(f"T2 {r.ContaNormalizada} {_trim(r.AnoMes)}: cobertura "
                       f"caiu {-r.variacao_pp:.1%} (para {r.cobertura:.1%})")
    t2.to_csv(_p("continuidade_cobertura.csv", QUALIDADE_DIR), index=False)

    # ---------------------------------------------------------------- T3
    saldos = tuple(c for c in contas if c not in CONTAS_RESULTADO)
    t3 = con.execute(f"""
        WITH par AS (
            SELECT a.ContaNormalizada, a.AnoMes, a.Saldo AS x1, b.Saldo AS x0
            FROM painel a JOIN painel b
              ON a.ContaNormalizada = b.ContaNormalizada
             AND a.CodInst = b.CodInst
             AND b.AnoMes = CASE WHEN a.AnoMes % 100 = 3
                                 THEN a.AnoMes - 91 ELSE a.AnoMes - 3 END
            WHERE a.ContaNormalizada IN {saldos}
              AND a.Saldo IS NOT NULL AND b.Saldo IS NOT NULL
        )
        SELECT ContaNormalizada, AnoMes, COUNT(*) AS n_pares,
               SUM(x1) / NULLIF(SUM(x0), 0) AS razao_soma,
               MEDIAN(x1 / x0) FILTER (WHERE x0 <> 0) AS mediana_razao
        FROM par GROUP BY 1, 2 ORDER BY 1, 2
    """).df()
    for r in t3.itertuples():
        fora_soma = not (FAIXA_SOMA[0] <= r.razao_soma <= FAIXA_SOMA[1])
        fora_med = abs(r.mediana_razao - 1) > LIMITE_MEDIANA
        if fora_soma or fora_med:
            alertas.append(f"T3 {r.ContaNormalizada} {_trim(r.AnoMes)}: soma "
                           f"t/t-1 = {r.razao_soma:.3f}, mediana = "
                           f"{r.mediana_razao:.3f} ({r.n_pares} bancos)")
    t3.to_csv(_p("continuidade_nivel.csv", QUALIDADE_DIR), index=False)

    # ---------------------------------------------------------------- T4
    resultado = tuple(sorted(CONTAS_RESULTADO))
    t4 = con.execute(f"""
        SELECT a.ContaNormalizada, a.AnoMes, COUNT(*) AS n_pares,
               MEDIAN(ABS(a.Saldo / b.Saldo)) AS mediana_razao
        FROM painel a JOIN painel b
          ON a.ContaNormalizada = b.ContaNormalizada
         AND a.CodInst = b.CodInst AND b.AnoMes = a.AnoMes - 3
        WHERE a.AnoMes % 100 IN (6, 12)
          AND a.ContaNormalizada IN {resultado}
          AND b.Saldo IS NOT NULL AND b.Saldo <> 0 AND a.Saldo IS NOT NULL
        GROUP BY 1, 2 ORDER BY 1, 2
    """).df()
    # Contas com sinal instável (lucro, IR, resultados) têm razões ruidosas;
    # o critério de alerta usa as de sinal estável.
    estaveis = {"DESPESAS_PESSOAL", "DESPESAS_ADMINISTRATIVAS",
                "RENDAS_TARIFAS", "RENDAS_PRESTACAO_SERVICOS"}
    for r in t4[t4.ContaNormalizada.isin(estaveis)].itertuples():
        if not (FAIXA_ACUMULACAO[0] <= r.mediana_razao <= FAIXA_ACUMULACAO[1]):
            alertas.append(f"T4 {r.ContaNormalizada} {_trim(r.AnoMes)}: "
                           f"mediana |semestre/trimestre| = {r.mediana_razao:.2f}")
    t4.to_csv(_p("continuidade_acumulacao.csv", QUALIDADE_DIR), index=False)

    # ---------------------------------------------------------------- resumo
    ini, fim = _trim(periodos[0]), _trim(periodos[-1])
    linhas = [
        f"Teste de continuidade das contas — {ini} a {fim} "
        f"({len(periodos)} trimestres, {len(contas)} contas, bancos Tcb "
        f"{'/'.join(TCB_BANCOS)})",
        "",
    ]
    quebra = t3[t3.AnoMes == INICIO_NOVO_PLANO].set_index("ContaNormalizada")
    if len(quebra):
        linhas.append(f"Passagem {_trim(INICIO_NOVO_PLANO - 91)} -> "
                      f"{_trim(INICIO_NOVO_PLANO)} (troca do plano de contas):")
        for conta, r in quebra.iterrows():
            linhas.append(f"  {conta:<28} soma t/t-1 = {r.razao_soma:6.3f}   "
                          f"mediana = {r.mediana_razao:6.3f}   "
                          f"({int(r.n_pares)} bancos)")
        linhas.append("")
    med_acum = (t4[t4.ContaNormalizada.isin(estaveis)]
                .groupby(t4.AnoMes >= INICIO_NOVO_PLANO).mediana_razao.median())
    linhas.append("Acumulação semestral (mediana de |jun/mar| e |dez/set|, "
                  "contas de sinal estável): "
                  + ", ".join(f"{'2025+' if k else 'até 2024'} = {v:.2f}"
                              for k, v in med_acum.items()))
    linhas.append("")
    linhas.append(f"{len(alertas)} alerta(s):" if alertas else "Nenhum alerta.")
    linhas += ["  " + a for a in alertas]
    texto = "\n".join(linhas)
    with open(_p("continuidade_resumo.txt", QUALIDADE_DIR), "w",
              encoding="utf-8") as f:
        f.write(texto + "\n")
    print(texto)


if __name__ == "__main__":
    main()
