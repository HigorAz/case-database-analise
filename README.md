# ETL Pipeline — Dados Financeiros IBOVESPA + Indicadores Macroeconomicos

Pipeline de coleta, tratamento e armazenamento de dados do mercado financeiro brasileiro, desenvolvido como projeto pratico da disciplina de **Analise Preditiva** (8o semestre).

O objetivo e construir um dataset limpo e estruturado para treinar modelos de aprendizado de maquina com variaveis dependentes do tempo.

## Tema

Analise de cotacoes diarias das empresas do indice IBOVESPA combinadas com indicadores macroeconomicos brasileiros (SELIC, PTAX, IPCA), cobrindo o periodo de **janeiro/2022 a marco/2026**.

## Fontes de Dados

| Fonte | Tipo | Descricao |
|-------|------|-----------|
| [B3 — COTAHIST](https://www.b3.com.br/pt_br/market-data-e-indices/servicos-de-dados/market-data/historico/mercado-a-vista/cotacoes-historicas/) | Arquivo ZIP (posicional) | Cotacoes diarias de acoes (OHLCV) — arquivos anuais 2022-2026 |
| Carteira IBOV (CSV) | Arquivo CSV | Lista das 84 empresas do indice IBOVESPA com participacao |
| [API Banco Central do Brasil](https://dadosabertos.bcb.gov.br/) | API REST (JSON) | Series temporais: SELIC diaria (serie 11), SELIC meta (432), PTAX dolar (1), IPCA mensal (433) |

## Arquitetura

```
                    ┌─────────────────┐
                    │   Fontes Dados   │
                    └────────┬────────┘
                             │
              ┌──────────────┼──────────────┐
              │              │              │
        ┌─────┴─────┐ ┌─────┴─────┐ ┌──────┴──────┐
        │ COTAHIST   │ │ CSV IBOV  │ │  API BCB    │
        │ (ZIPs B3)  │ │ (carteira)│ │  (REST)     │
        └─────┬─────┘ └─────┬─────┘ └──────┬──────┘
              │              │              │
              └──────────────┼──────────────┘
                             │
                    ┌────────┴────────┐
                    │  etl_pipeline.py │
                    │  (Python 3.13)   │
                    └────────┬────────┘
                             │
                    ┌────────┴────────┐
                    │    Supabase     │
                    │  (PostgreSQL)   │
                    └─────────────────┘
```

## Esquema do Banco de Dados

### `empresas_ibovespa`
Cadastro das empresas do indice.

| Coluna | Tipo | Descricao |
|--------|------|-----------|
| `ticker` (PK) | varchar | Codigo de negociacao (ex: PETR4) |
| `nome_empresa` | varchar | Nome da empresa |
| `tipo` | varchar | Tipo da acao (ON, PN, UNT) |
| `setor` | varchar | Setor de atuacao |
| `qtde_teorica` | int8 | Quantidade teorica na carteira |
| `participacao_pct` | numeric | Participacao percentual no indice |
| `participacao_acum_pct` | numeric | Participacao acumulada |

### `cotacoes_diarias`
Cotacoes OHLCV diarias filtradas pelas empresas do IBOVESPA.

| Coluna | Tipo | Descricao |
|--------|------|-----------|
| `data_pregao` + `ticker` (PK) | date + varchar | Chave composta |
| `preco_abertura` | numeric | Preco de abertura |
| `preco_maximo` | numeric | Preco maximo do dia |
| `preco_minimo` | numeric | Preco minimo do dia |
| `preco_medio` | numeric | Preco medio |
| `preco_fechamento` | numeric | Preco de fechamento |
| `melhor_oferta_compra` | numeric | Melhor oferta de compra |
| `melhor_oferta_venda` | numeric | Melhor oferta de venda |
| `total_negocios` | int4 | Numero de negocios |
| `quantidade_titulos` | int8 | Quantidade de titulos negociados |
| `volume_financeiro` | numeric | Volume financeiro (R$) |
| `variacao_diaria_pct` | numeric | *Calculado:* variacao % dia-a-dia |
| `amplitude_pct` | numeric | *Calculado:* (max - min) / min * 100 |

### `indicadores_macroeconomicos`
Series temporais de indicadores economicos (apenas dias uteis).

| Coluna | Tipo | Descricao |
|--------|------|-----------|
| `data` (PK) | date | Data de referencia |
| `selic_diaria` | numeric | Taxa SELIC diaria |
| `selic_meta` | numeric | Meta SELIC (forward-filled) |
| `ptax_dolar` | numeric | Cotacao dolar PTAX |
| `ipca_mensal` | numeric | IPCA do mes (ultimo dia util) |
| `selic_acumulada_ano` | numeric | *Calculado:* SELIC acumulada no ano |
| `ipca_acumulado_12m` | numeric | *Calculado:* IPCA acumulado 12 meses |

### `vw_dados_ml` (View)
View que junta cotacoes + empresas + indicadores, pronta para alimentar modelos de ML.

## Tratamento de Dados

| Tratamento | Descricao |
|------------|-----------|
| Remocao de duplicatas | `drop_duplicates` por ticker e por data+ticker |
| Remocao de finais de semana | Sabados e domingos excluidos dos indicadores |
| Remocao de precos invalidos | Cotacoes com fechamento nulo ou zero descartadas |
| Validacao de consistencia | Registros com preco maximo < minimo removidos |
| Normalizacao de formatos | Separadores decimais e de milhar corrigidos |
| Tratamento de encoding | Arquivos lidos com `latin-1` |
| Valores ausentes | `NaN` e `Inf` substituidos por `NULL` |

## Feature Engineering

- **variacao_diaria_pct**: Variacao percentual do preco de fechamento em relacao ao dia anterior, calculada por ticker via `pct_change()`
- **amplitude_pct**: Amplitude intradiaria percentual `(maximo - minimo) / minimo * 100`
- **selic_acumulada_ano**: Produto cumulativo da SELIC diaria, resetado a cada ano
- **ipca_acumulado_12m**: IPCA acumulado em janela movel de 12 meses

## Resultado

| Tabela | Registros | Periodo |
|--------|-----------|---------|
| empresas_ibovespa | 84 | Carteira mar/2026 |
| cotacoes_diarias | 76.883 | 2022-01-03 a 2026-03-12 |
| indicadores_macroeconomicos | 1.098 | 2022-01-03 a 2026-03-18 |

## Como Executar

### Pre-requisitos

- Python 3.13+
- Conta no [Supabase](https://supabase.com/) com as tabelas criadas

### Instalacao

```bash
# Instalar dependencias
py -3.13 -m pip install pandas numpy requests psycopg2-binary python-dotenv
```

### Configuracao

Crie um arquivo `.env` na raiz do projeto:

```env
SUPABASE_URL=https://<PROJECT_REF>.supabase.co
SUPABASE_KEY=<SUA_CHAVE>
SUPABASE_DB_URL=postgresql://postgres.<PROJECT_REF>:<SENHA>@aws-1-sa-east-1.pooler.supabase.com:6543/postgres
```

A connection string pode ser obtida em: **Supabase Dashboard > Connect > Connection String > URI > Transaction pooler**

### Execucao

```bash
py -3.13 etl_pipeline.py
```

O pipeline executa 5 etapas sequenciais:

1. **Conexao** com o banco de dados via `psycopg2`
2. **Empresas IBOVESPA** — leitura do CSV e upsert
3. **Cotacoes COTAHIST** — parse dos ZIPs, limpeza e upsert em batches de 500
4. **Indicadores Macro** — consulta a API do BCB, calculo de campos derivados e upsert
5. **Relatorio** — exibe estatisticas de validacao no terminal

## Estrutura do Projeto

```
case_database_analise/
├── data/
│   ├── COTAHIST_A2022.ZIP      # Cotacoes anuais B3
│   ├── COTAHIST_A2023.ZIP
│   ├── COTAHIST_A2024.ZIP
│   ├── COTAHIST_A2025.ZIP
│   ├── COTAHIST_A2026.ZIP
│   └── IBOVDia_12-03-26.csv    # Carteira IBOV
├── etl_pipeline.py             # Pipeline ETL principal
├── .env                        # Variaveis de ambiente (nao versionado)
└── README.md
```

## Tecnologias

- **Python 3.13** — Linguagem principal
- **pandas / numpy** — Manipulacao e calculo de dados
- **psycopg2-binary** — Conexao direta com PostgreSQL
- **requests** — Consumo da API do BCB
- **Supabase (PostgreSQL)** — Banco de dados em nuvem
- **python-dotenv** — Gerenciamento de variaveis de ambiente
