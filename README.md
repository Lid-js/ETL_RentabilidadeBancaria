# ETL Rentabilidade Bancária

Pipeline que extrai os dados do IF.data (Banco Central do Brasil) e séries macroeconômicas do SGS/BCB e monta o painel trimestral usado na tese sobre rentabilidade bancária no Brasil.

## Etapas

| Script | O que faz |
|---|---|
| `00_extract_macro_bcb.py` | Baixa as séries macro do SGS (PIB, Selic, IPCA, IGP-M etc.) e agrega por trimestre |
| `01_extract_raw_ifdata.py` | Baixa os relatórios e o cadastro do IF.data (camada raw) |
| `02_transform_silver_ifdata.py` | Normaliza contas e instituições (camada silver), incluindo os conglomerados |
| `03_build_gold_ifdata.py` | Monta a base analítica e os indicadores (camada gold) |
| `04_teste_continuidade.py` | Testa a continuidade de cada conta de 2000 ao último trimestre, inclusive na troca do plano de contas de 2025 (veja abaixo) |
| `ETL_RentabilidadeBancaria.py` | Orquestra as etapas |
| `config.py` | Caminhos, contas e parâmetros |

## Indicadores da base analítica (gold/base_analitica_final)

Painel trimestral por entidade (`IdEntidade` × `AnoMes`). A unidade de análise é o conglomerado prudencial ou a instituição independente (`CodInst`). Contas de resultado são desacumuladas do semestre antes do cálculo. Registros do IF.data sem `CodInst` são descartados na silver.

### Identificação

| Variável | Definição |
|---|---|
| `IdEntidade` | Identificador persistente da entidade. Liga o código individual da instituição líder ao código do conglomerado quando ela passa a liderar um (ex.: Caixa 00360305 → C0051626) |
| `CodInst` | Código do IF.data no trimestre |
| `NomeInstituicao` | Nome no cadastro do trimestre (conglomerado herda o da líder) |
| `TrocaCodigo` | 1 no trimestre em que o `CodInst` da entidade muda |
| `Tc` | Tipo de controle: 1 público, 2 privado nacional, 3 estrangeiro (conglomerado herda da líder; sem líder, moda dos membros) |
| `Tcb` | Tipo de consolidado bancário (B1, B2, B3S, B3C, B4, N1, N2, N4) |
| `SegmentoTb`, `Atividade`, `Sr` | Segmento, atividade e segmento prudencial (S1 a S5) |

As defasagens (`PL` anterior, desacumulação e `ROE_lag`) seguem o `IdEntidade`. Na troca de código, só atravessam a troca se o ativo total variar menos de 20% (`LIMITE_QUEBRA_ATIVO`); acima disso, a troca muda o perímetro e as defasagens daquele trimestre ficam nulas.

A silver também gera `dim_instituicao_individual.parquet`, com o cadastro de cada instituição individual por trimestre (inclusive membros de conglomerados).

### Indicadores

| Variável | Definição |
|---|---|
| `ROE` | Lucro líquido do trimestre × 4 / PL do trimestre anterior (variável dependente) |
| `ROE_lag` | ROE do trimestre anterior |
| `ROE_ano_aa` | ROE acumulado no ano, anualizado, sobre o PL médio do período |
| `PCap` | 1 se a instituição é de controle público (Tc = 1) |
| `TJur` | Selic anualizada base 252 (SGS 4189) |
| `PIB` | Variação real do PIB trimestral contra o mesmo trimestre do ano anterior (SGS 22099) |
| `NRic` | PECLD, perdas estimadas com créditos de liquidação duvidosa (em módulo) / carteira de crédito |
| `Liq` | (Disponibilidades + aplicações interfinanceiras) / ativo total |
| `Tam` | ln(ativo total) |
| `Efic` | Rendas de prestação de serviços / despesas de pessoal |
| `CTrib` | IR e CSLL (sinal invertido, despesa positiva) / resultado antes da tributação |
| `MF` | Resultado de intermediação financeira do trimestre / ativo total |
| `Pand` | 1 entre 2020T1 e 2021T4 |
| `ALA` | Ativo total / PL |
| `DOTAT` | (Despesas de pessoal + administrativas do trimestre) / ativo total |
| `DepTAT` | Depósitos totais / ativo total (estrutura de funding) |

O painel também traz as séries macro trimestrais do SGS (IPCA, IGP-M, câmbio, desemprego, spread, inadimplência, crédito total, entre outras).

## Teste de continuidade das contas

O IF.data trocou o plano de contas em 2025 (Res. CMN 4.966): as contas 78xxx valem até 2024T4 e as 140xxx/141xxx a partir de 2025T1, e o `config.py` liga cada par ao mesmo rótulo canônico. O `04_teste_continuidade.py` verifica, para cada conta canônica e para os bancos da amostra (Tcb B1, B2 e B4):

| Teste | O que verifica |
|---|---|
| T1 Código | Um único código por trimestre (o antigo até 2024T4, o novo depois), sem trimestre vazio nem sobreposição |
| T2 Cobertura | Proporção de bancos com valor informado; alerta se cair mais de 10 p.p. de um trimestre para o outro |
| T3 Nível | Para os mesmos bancos em t e t-1, razão entre as somas e mediana da variação individual das contas de saldo; alerta fora de 0,75–1,33 na soma ou acima de 25% na mediana |
| T4 Acumulação | Mediana de \|jun/mar\| e \|dez/set\| das contas de resultado; perto de 2 confirma que o IF.data segue acumulando no semestre, como supõe a desacumulação da gold |

Os resultados ficam em `dados/ifdata_output/qualidade/` (um CSV por teste e `continuidade_resumo.txt` com os alertas).

## Como rodar

```bash
pip install -r requirements.txt
python ETL_RentabilidadeBancaria.py
```

A pasta `dados/` é gerada pelo pipeline e não é versionada.
