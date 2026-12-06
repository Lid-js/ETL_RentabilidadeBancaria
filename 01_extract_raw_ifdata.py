# -*- coding: utf-8 -*-
"""
01_extract_raw_ifdata.py
Extração RAW dos dados IFData - Banco Central do Brasil.

    API Bacen (Olinda/OData)
            |
            v
    ifdata_output/raw/cadastro/cadastro_<AnoMes>.csv
    ifdata_output/raw/valores/<relatorio>_<AnoMes>.csv

Características:
    - requisições assíncronas (aiohttp) com semáforo de concorrência
    - retry com backoff exponencial para erros de rede / 429 / 5xx
    - paginação via $top / $skip
    - resumível: períodos já extraídos (arquivo CSV presente) são pulados
"""

import argparse
import asyncio
import os
import sys
from datetime import datetime

import aiohttp
import pandas as pd
from tqdm import tqdm

from config import (
    BASE_URL, HEADERS, CONCORRENTE, TIMEOUT_S, MAX_RETRIES, MAX_PAGES,
    PAGE_SIZE, CADASTRO_DIR, VALORES_DIR, TIPOS, RELATORIOS,
    CHECKPOINT_CAD_LOG, CHECKPOINT_VAL_LOG,
)

# =============================================================================
# DIAGNÓSTICO
# =============================================================================


def diagnostico():
    print("=" * 70)
    print("Python:", sys.version.split()[0])
    print("Executável:", sys.executable)
    print("=" * 70)


# =============================================================================
# REQUEST ASSÍNCRONO COM RETRY
# =============================================================================


async def fetch(session, sem, url, tentativa=1):
    async with sem:
        try:
            async with session.get(
                url,
                timeout=aiohttp.ClientTimeout(total=TIMEOUT_S),
                headers=HEADERS,
                ssl=True,
            ) as resp:

                if resp.status == 200:
                    return await resp.json(content_type=None)

                if resp.status == 429:
                    wait = 15 * tentativa
                    print(f"⚠ Rate limit (429). Aguardando {wait}s...")
                    await asyncio.sleep(wait)
                    if tentativa < MAX_RETRIES:
                        return await fetch(session, sem, url, tentativa + 1)
                    return None

                if resp.status in (502, 503, 504):
                    wait = min(10 * tentativa, 60)
                    print(f"⚠ Gateway {resp.status}. Aguardando {wait}s...")
                    await asyncio.sleep(wait)
                    if tentativa < MAX_RETRIES:
                        return await fetch(session, sem, url, tentativa + 1)
                    return None

                print(f"⚠ HTTP {resp.status}: {url[:100]}")
                return None

        except (
            aiohttp.ClientConnectorDNSError,
            aiohttp.ClientConnectorError,
            aiohttp.ServerDisconnectedError,
            asyncio.TimeoutError,
        ) as e:
            if tentativa < MAX_RETRIES:
                wait = min(5 * (2 ** (tentativa - 1)), 120)
                print(
                    f"⚠ Erro de rede ({tentativa}/{MAX_RETRIES}) "
                    f"[{type(e).__name__}] Aguardando {wait}s..."
                )
                await asyncio.sleep(wait)
                return await fetch(session, sem, url, tentativa + 1)
            print("✗ Falha permanente.")
            return None

        except Exception as e:
            if tentativa < MAX_RETRIES:
                wait = min(5 * (2 ** (tentativa - 1)), 120)
                await asyncio.sleep(wait)
                return await fetch(session, sem, url, tentativa + 1)
            print(f"✗ Erro inesperado: {type(e).__name__}: {e}")
            return None


# =============================================================================
# PERÍODOS (trimestres, formato AAAAMM)
# =============================================================================


def gerar_periodos(ano_inicio=2000, ano_fim=None, periodos_especificos=None):
    """
    Gera a lista de períodos (trimestres, formato AAAAMM) a extrair.

    - periodos_especificos: se informado, ignora ano_inicio/ano_fim e usa
      exatamente essa lista (após validar formato AAAAMM e mês trimestral).
    - ano_inicio / ano_fim: intervalo de anos (inclusive). ano_fim=None usa
      o ano corrente.
    """
    if periodos_especificos:
        periodos = sorted(set(periodos_especificos))
        for p in periodos:
            if p % 100 not in (3, 6, 9, 12):
                raise ValueError(
                    f"Período inválido: {p}. O mês deve ser 03, 06, 09 ou 12."
                )
        return periodos

    hoje = datetime.now()
    ano_fim = ano_fim or hoje.year

    periodos = []
    for ano in range(ano_inicio, ano_fim + 1):
        for mes in (3, 6, 9, 12):
            ym = ano * 100 + mes
            if ym <= hoje.year * 100 + hoje.month:
                periodos.append(ym)
    return periodos


# =============================================================================
# CHECKPOINT (log simples de períodos concluídos)
# =============================================================================


def _ler_log(path):
    if not os.path.exists(path):
        return set()
    with open(path, "r", encoding="utf-8") as f:
        return {linha.strip() for linha in f if linha.strip()}


def _marcar_log(path, chave):
    with open(path, "a", encoding="utf-8") as f:
        f.write(f"{chave}\n")


# =============================================================================
# CAMINHOS RAW
# =============================================================================


def _avisar_incompleto(rotulo, n):
    """Extração interrompida (teto de páginas ou falha de rede): não grava o
    arquivo nem marca o período como concluído, para ser baixado de novo."""
    print(f"⚠ {rotulo}: extração incompleta ({n:,} linhas; teto de "
          f"{MAX_PAGES} páginas ou falha na API). Arquivo não gravado; "
          f"rode de novo para baixar este período.")


def cadastro_path(periodo):
    return os.path.join(CADASTRO_DIR, f"cadastro_{periodo}.csv")


def valores_path(relatorio_nome, periodo):
    return os.path.join(VALORES_DIR, f"{relatorio_nome}_{periodo}.csv")


# =============================================================================
# EXTRAÇÃO - CADASTRO
# =============================================================================


async def extrair_cadastro_periodo(session, sem, periodo, log_ok):
    destino = cadastro_path(periodo)
    chave = str(periodo)

    if chave in log_ok or os.path.exists(destino):
        return 0

    registros = []
    skip = 0
    paginas = 0
    completo = False

    while paginas < MAX_PAGES:
        url = (
            f"{BASE_URL}/IfDataCadastro(AnoMes=@AnoMes)?"
            f"@AnoMes={periodo}"
            f"&$format=json"
            f"&$top={PAGE_SIZE}"
            f"&$skip={skip}"
        )

        data = await fetch(session, sem, url)
        if data is None:
            break  # falha de rede depois das tentativas: extração incompleta
        if not data.get("value"):
            completo = True
            break

        lote = data["value"]
        for linha in lote:
            linha["_AnoMes"] = periodo
        registros.extend(lote)

        if len(lote) < PAGE_SIZE:
            completo = True
            break

        skip += PAGE_SIZE
        paginas += 1

    if registros and not completo:
        _avisar_incompleto(f"cadastro {periodo}", len(registros))
        return 0

    if registros:
        pd.DataFrame(registros).to_csv(destino, index=False, encoding="utf-8-sig")
        _marcar_log(CHECKPOINT_CAD_LOG, chave)

    return len(registros)


# =============================================================================
# EXTRAÇÃO - VALORES
# =============================================================================


async def extrair_periodo_relatorio(
    session, sem, periodo, tipo_id, relatorio_id, relatorio_nome, log_ok
):
    destino = valores_path(relatorio_nome, periodo)
    chave = f"{relatorio_nome}_{tipo_id}_{periodo}"

    if chave in log_ok or os.path.exists(destino):
        return 0

    registros = []
    skip = 0
    paginas = 0
    completo = False

    while paginas < MAX_PAGES:
        url = (
            f"{BASE_URL}/IfDataValores("
            f"AnoMes=@AnoMes,"
            f"TipoInstituicao=@TipoInstituicao,"
            f"Relatorio=@Relatorio)"
            f"?@AnoMes={periodo}"
            f"&@TipoInstituicao={tipo_id}"
            f"&@Relatorio='{relatorio_id}'"
            f"&$format=json"
            f"&$top={PAGE_SIZE}"
            f"&$skip={skip}"
        )

        data = await fetch(session, sem, url)
        if data is None:
            break  # falha de rede depois das tentativas: extração incompleta
        if not data.get("value"):
            completo = True
            break

        lote = data["value"]
        for item in lote:
            item["_Periodo"] = periodo
            item["_TipoID"] = tipo_id
        registros.extend(lote)

        if len(lote) < PAGE_SIZE:
            completo = True
            break

        skip += PAGE_SIZE
        paginas += 1

    if registros and not completo:
        _avisar_incompleto(f"{relatorio_nome} {periodo}", len(registros))
        return 0

    if registros:
        pd.DataFrame(registros).to_csv(destino, index=False, encoding="utf-8-sig")
        _marcar_log(CHECKPOINT_VAL_LOG, chave)

    return len(registros)


# =============================================================================
# TESTE DE DISPONIBILIDADE DO ENDPOINT
# =============================================================================


async def testar_cadastro(session):
    url = (
        f"{BASE_URL}/IfDataCadastro(AnoMes=@AnoMes)?"
        f"@AnoMes=202412&$format=json&$top=1"
    )
    try:
        async with session.get(
            url, timeout=aiohttp.ClientTimeout(total=30), headers=HEADERS, ssl=True
        ) as resp:
            return resp.status == 200
    except Exception:
        return False


# =============================================================================
# CLI
# =============================================================================


def parse_args():
    parser = argparse.ArgumentParser(
        description="Extração RAW dos dados IFData - Banco Central do Brasil.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--ano-inicio", type=int, default=2000,
        help="Primeiro ano do intervalo a extrair.",
    )
    parser.add_argument(
        "--ano-fim", type=int, default=None,
        help="Último ano do intervalo a extrair (padrão: ano corrente).",
    )
    parser.add_argument(
        "--periodos", type=str, default=None,
        help=(
            "Lista de períodos específicos (AnoMes), separados por vírgula, "
            "ex.: 202412,202503. Se informado, ignora --ano-inicio/--ano-fim."
        ),
    )
    parser.add_argument(
        "--relatorios", type=str, default=None,
        help=(
            "Subconjunto de relatórios a extrair, separados por vírgula "
            f"(opções: {', '.join(RELATORIOS.values())}). "
            "Padrão: todos."
        ),
    )
    return parser.parse_known_args()[0]


# =============================================================================
# MAIN
# =============================================================================


async def main():
    args = parse_args()

    diagnostico()

    periodos_especificos = None
    if args.periodos:
        periodos_especificos = [int(p.strip()) for p in args.periodos.split(",")]

    periodos = gerar_periodos(
        ano_inicio=args.ano_inicio,
        ano_fim=args.ano_fim,
        periodos_especificos=periodos_especificos,
    )

    relatorios = RELATORIOS
    if args.relatorios:
        nomes_desejados = {r.strip() for r in args.relatorios.split(",")}
        relatorios = {
            k: v for k, v in RELATORIOS.items() if v in nomes_desejados
        }
        desconhecidos = nomes_desejados - set(relatorios.values())
        if desconhecidos:
            raise ValueError(
                f"Relatório(s) desconhecido(s): {', '.join(desconhecidos)}. "
                f"Opções válidas: {', '.join(RELATORIOS.values())}"
            )

    print(f"\nPeríodos a extrair: {len(periodos)} ({periodos[0]} → {periodos[-1]})")
    print(f"Relatórios: {', '.join(relatorios.values())}")

    log_cad = _ler_log(CHECKPOINT_CAD_LOG)
    log_val = _ler_log(CHECKPOINT_VAL_LOG)

    sem = asyncio.Semaphore(CONCORRENTE)
    connector = aiohttp.TCPConnector(
        limit=CONCORRENTE, ttl_dns_cache=300, enable_cleanup_closed=True
    )

    async with aiohttp.ClientSession(connector=connector) as session:

        if await testar_cadastro(session):
            print("✓ Endpoint disponível")
        else:
            print("⚠ Endpoint indisponível no momento (seguirá tentando com retry)")

        tarefas = []

        # Cadastro: um registro por período (independe de TipoInstituicao/relatório)
        for periodo in reversed(periodos):
            tarefas.append(
                extrair_cadastro_periodo(session, sem, periodo, log_cad)
            )

        # Valores: um arquivo por (período, tipo de instituição, relatório)
        for periodo in reversed(periodos):
            for tipo_id in TIPOS:
                for relatorio_id, relatorio_nome in relatorios.items():
                    tarefas.append(
                        extrair_periodo_relatorio(
                            session, sem, periodo, tipo_id,
                            relatorio_id, relatorio_nome, log_val,
                        )
                    )

        resultados = []
        for coro in tqdm(
            asyncio.as_completed(tarefas), total=len(tarefas), desc="Extração"
        ):
            resultados.append(await coro)

        print(f"\nRegistros extraídos nesta execução: {sum(resultados):,}")
        print(f"CSV em: {CADASTRO_DIR} e {VALORES_DIR}")


if __name__ == "__main__":
    asyncio.run(main())
