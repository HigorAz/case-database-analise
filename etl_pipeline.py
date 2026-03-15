"""
ETL Pipeline — Dados Financeiros IBOVESPA + Indicadores Macroeconômicos
Fonte B3 (COTAHIST), Listagem IBOV (CSV), API Banco Central do Brasil.
Destino: Supabase (PostgreSQL via psycopg2).
"""

import os
import zipfile
import time
import math
from datetime import datetime

import numpy as np
import pandas as pd
import requests
import psycopg2
import psycopg2.extras
from dotenv import load_dotenv

# ── utilidade de log ──────────────────────────────────────────────────────────

def log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")


# ─────────────────────────────────────────────────────────────────────────────
# ETAPA 1 — Configuração e conexão
# ─────────────────────────────────────────────────────────────────────────────

def conectar_db() -> psycopg2.extensions.connection:
    load_dotenv()
    db_url = os.getenv("SUPABASE_DB_URL")
    if not db_url or "<DB_PASSWORD>" in db_url:
        raise EnvironmentError(
            "SUPABASE_DB_URL não preenchida no .env.\n"
            "Vá em: Supabase Dashboard → Project Settings → Database → "
            "Connection string → URI (Transaction pooler) e cole no .env"
        )
    conn = psycopg2.connect(db_url)
    conn.autocommit = False
    log("Conexão com o banco de dados estabelecida.")
    return conn


# ─────────────────────────────────────────────────────────────────────────────
# ETAPA 2 — Empresas IBOVESPA (CSV)
# ─────────────────────────────────────────────────────────────────────────────

def carregar_empresas_ibovespa(conn: psycopg2.extensions.connection) -> list:
    """Lê o CSV da carteira IBOV, faz upsert e retorna lista de tickers."""
    caminho = os.path.join("data", "IBOVDia_12-03-26.csv")
    log(f"Lendo CSV: {caminho}")

    df = pd.read_csv(
        caminho,
        encoding="latin-1",
        sep=";",
        header=1,          # linha 1 (0-indexed) = header real
        skipfooter=2,      # remove "Quantidade Teórica Total" e "Redutor"
        engine="python",
        index_col=False,   # evita que col extra por ";" final vire índice
    )

    # Normalizar nomes de colunas
    df.columns = [c.strip() for c in df.columns]

    # Remover linhas de rodapé que possam ter escapado
    df = df[~df["Código"].astype(str).str.contains("Quantidade|Redutor", na=True)]
    df = df.dropna(subset=["Código"])

    # Strip em campos string
    for col in df.select_dtypes(include=["object", "string"]).columns:
        df[col] = df[col].str.strip()

    # Renomear colunas
    df = df.rename(columns={
        "Código":            "ticker",
        "Ação":              "nome_empresa",
        "Tipo":              "tipo",
        "Setor":             "setor",
        "Qtde. Teórica":     "qtde_teorica",
        "Part. (%)":         "participacao_pct",
        "Part. (%)Acum.":    "participacao_acum_pct",
    })

    # Conversão de tipos
    df["qtde_teorica"] = (
        df["qtde_teorica"].astype(str)
        .str.replace(".", "", regex=False).str.strip()
        .apply(lambda x: int(x) if x.isdigit() else None)
    )
    for col in ("participacao_pct", "participacao_acum_pct"):
        df[col] = (
            df[col].astype(str)
            .str.replace(",", ".", regex=False).str.strip()
            .apply(lambda x: float(x) if x not in ("", "nan") else None)
        )

    df["ticker"] = df["ticker"].astype(str).str.strip()
    df = df.drop_duplicates(subset=["ticker"], keep="first")
    tickers = df["ticker"].tolist()

    # Upsert via psycopg2
    sql = """
        INSERT INTO empresas_ibovespa
            (ticker, nome_empresa, tipo, setor, qtde_teorica,
             participacao_pct, participacao_acum_pct)
        VALUES %s
        ON CONFLICT (ticker) DO UPDATE SET
            nome_empresa          = EXCLUDED.nome_empresa,
            tipo                  = EXCLUDED.tipo,
            setor                 = EXCLUDED.setor,
            qtde_teorica          = EXCLUDED.qtde_teorica,
            participacao_pct      = EXCLUDED.participacao_pct,
            participacao_acum_pct = EXCLUDED.participacao_acum_pct
    """

    def _val(row):
        return (
            row["ticker"], row.get("nome_empresa"), row.get("tipo"),
            row.get("setor"), row.get("qtde_teorica"),
            row.get("participacao_pct"), row.get("participacao_acum_pct"),
        )

    registros = df.where(df.notna(), None).apply(_val, axis=1).tolist()

    log(f"Fazendo upsert de {len(registros)} empresas em 'empresas_ibovespa'...")
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, sql, registros, page_size=100)
    conn.commit()
    log(f"Upsert concluído: {len(registros)} empresas.")
    return tickers


# ─────────────────────────────────────────────────────────────────────────────
# ETAPA 3 — Cotações COTAHIST (ZIPs B3)
# ─────────────────────────────────────────────────────────────────────────────

BATCH_SIZE = 500


def _parse_linha(linha: str) -> dict | None:
    """Parseia uma linha do COTAHIST e retorna dict ou None se inválida."""
    if len(linha) < 188:
        return None
    if linha[0:2] != "01":
        return None
    if linha[10:12] != "02":
        return None
    if linha[24:27] != "010":
        return None

    def preco(s, e):
        try:
            return round(int(linha[s:e]) / 100, 2)
        except ValueError:
            return None

    def inteiro(s, e):
        try:
            return int(linha[s:e].strip())
        except ValueError:
            return None

    vol_str = linha[170:188].strip()
    volume = round(int(vol_str) / 100, 2) if vol_str.isdigit() else None

    return {
        "data_pregao":          linha[2:10].strip(),  # YYYYMMDD — convertido depois
        "ticker":               linha[12:24].strip(),
        "preco_abertura":       preco(56, 69),
        "preco_maximo":         preco(69, 82),
        "preco_minimo":         preco(82, 95),
        "preco_medio":          preco(95, 108),
        "preco_fechamento":     preco(108, 121),
        "melhor_oferta_compra": preco(121, 134),
        "melhor_oferta_venda":  preco(134, 147),
        "total_negocios":       inteiro(147, 152),
        "quantidade_titulos":   inteiro(152, 170),
        "volume_financeiro":    volume,
    }


def processar_cotacoes(conn: psycopg2.extensions.connection, tickers_validos: list) -> dict:
    """Processa todos os ZIPs COTAHIST, calcula campos derivados e faz upsert."""
    tickers_set = set(t.strip() for t in tickers_validos)
    pasta = "data"

    stats = {
        "total_inserido": 0,
        "duplicatas_removidas": 0,
        "preco_zerado_removido": 0,
        "inconsistencia_max_min": 0,
        "data_min": None,
        "data_max": None,
        "tickers_encontrados": set(),
        "datas_pregao": set(),
    }

    todos_registros = []

    zips_esperados = [f"COTAHIST_A{ano}.ZIP" for ano in range(2022, 2027)]
    for nome_zip in zips_esperados:
        caminho_zip = os.path.join(pasta, nome_zip)
        if not os.path.exists(caminho_zip):
            log(f"  Arquivo não encontrado, pulando: {caminho_zip}")
            continue

        log(f"Processando {nome_zip}...")
        try:
            with zipfile.ZipFile(caminho_zip, "r") as zf:
                nomes_txt = [n for n in zf.namelist() if n.upper().endswith(".TXT")]
                if not nomes_txt:
                    log(f"  Nenhum .TXT em {nome_zip}")
                    continue
                with zf.open(nomes_txt[0]) as f:
                    conteudo = f.read().decode("latin-1")

            linhas = conteudo.splitlines()
            registros_zip = []
            tickers_cotahist = set()
            n_parsed = 0
            for linha in linhas:
                rec = _parse_linha(linha)
                if rec is None:
                    continue
                n_parsed += 1
                tickers_cotahist.add(rec["ticker"])
                if rec["ticker"] not in tickers_set:
                    continue
                registros_zip.append(rec)

            if n_parsed > 0 and not registros_zip:
                amostra = sorted(tickers_cotahist)[:5]
                amostra_csv = sorted(tickers_set)[:5]
                log(f"  DEBUG: {n_parsed} registros parseados, 0 match")
                log(f"  DEBUG: Tickers COTAHIST (amostra): {amostra}")
                log(f"  DEBUG: Tickers CSV (amostra): {amostra_csv}")

            log(f"  Linhas lidas (pós-filtro): {len(registros_zip)}")
            todos_registros.extend(registros_zip)

        except Exception as e:
            log(f"  ERRO ao processar {nome_zip}: {e}")

    if not todos_registros:
        log("Nenhum registro de cotação encontrado.")
        return stats

    # ── DataFrame e limpeza ──────────────────────────────────────────────────
    log("Montando DataFrame de cotações...")
    df = pd.DataFrame(todos_registros)
    df["data_pregao"] = pd.to_datetime(df["data_pregao"], format="%Y%m%d").dt.date

    antes = len(df)
    df = df.drop_duplicates(subset=["data_pregao", "ticker"], keep="first")
    stats["duplicatas_removidas"] = antes - len(df)

    antes = len(df)
    df = df[df["preco_fechamento"].notna() & (df["preco_fechamento"] > 0)]
    stats["preco_zerado_removido"] = antes - len(df)

    mask_inc = (
        df["preco_maximo"].notna()
        & df["preco_minimo"].notna()
        & (df["preco_maximo"] < df["preco_minimo"])
    )
    stats["inconsistencia_max_min"] = int(mask_inc.sum())
    df = df[~mask_inc]

    df = df.sort_values(["ticker", "data_pregao"]).reset_index(drop=True)

    # ── Campos calculados ────────────────────────────────────────────────────
    log("Calculando variação diária e amplitude...")
    df["variacao_diaria_pct"] = (
        df.groupby("ticker")["preco_fechamento"]
        .pct_change() * 100
    ).round(4)

    df["amplitude_pct"] = np.where(
        (df["preco_minimo"].notna()) & (df["preco_minimo"] > 0),
        ((df["preco_maximo"] - df["preco_minimo"]) / df["preco_minimo"] * 100).round(4),
        None,
    )

    df = df.replace({np.nan: None, np.inf: None, -np.inf: None})

    # Estatísticas
    stats["data_min"] = str(df["data_pregao"].min())
    stats["data_max"] = str(df["data_pregao"].max())
    stats["tickers_encontrados"] = set(df["ticker"].unique())
    stats["datas_pregao"] = set(df["data_pregao"].astype(str).unique())
    stats["total_inserido"] = len(df)

    # ── Upsert em batches ────────────────────────────────────────────────────
    sql = """
        INSERT INTO cotacoes_diarias
            (data_pregao, ticker, preco_abertura, preco_maximo, preco_minimo,
             preco_medio, preco_fechamento, melhor_oferta_compra, melhor_oferta_venda,
             total_negocios, quantidade_titulos, volume_financeiro,
             variacao_diaria_pct, amplitude_pct)
        VALUES %s
        ON CONFLICT (data_pregao, ticker) DO UPDATE SET
            preco_abertura        = EXCLUDED.preco_abertura,
            preco_maximo          = EXCLUDED.preco_maximo,
            preco_minimo          = EXCLUDED.preco_minimo,
            preco_medio           = EXCLUDED.preco_medio,
            preco_fechamento      = EXCLUDED.preco_fechamento,
            melhor_oferta_compra  = EXCLUDED.melhor_oferta_compra,
            melhor_oferta_venda   = EXCLUDED.melhor_oferta_venda,
            total_negocios        = EXCLUDED.total_negocios,
            quantidade_titulos    = EXCLUDED.quantidade_titulos,
            volume_financeiro     = EXCLUDED.volume_financeiro,
            variacao_diaria_pct   = EXCLUDED.variacao_diaria_pct,
            amplitude_pct         = EXCLUDED.amplitude_pct
    """

    colunas = [
        "data_pregao", "ticker", "preco_abertura", "preco_maximo", "preco_minimo",
        "preco_medio", "preco_fechamento", "melhor_oferta_compra", "melhor_oferta_venda",
        "total_negocios", "quantidade_titulos", "volume_financeiro",
        "variacao_diaria_pct", "amplitude_pct",
    ]
    registros = [tuple(row[c] for c in colunas) for row in df.to_dict("records")]

    total = len(registros)
    n_batches = math.ceil(total / BATCH_SIZE)
    log(f"Fazendo upsert de {total} cotações em {n_batches} batches...")

    with conn.cursor() as cur:
        for i in range(n_batches):
            batch = registros[i * BATCH_SIZE : (i + 1) * BATCH_SIZE]
            try:
                psycopg2.extras.execute_values(cur, sql, batch, page_size=BATCH_SIZE)
                conn.commit()
            except Exception as e:
                conn.rollback()
                log(f"  ERRO no batch {i+1}/{n_batches}: {e}")
                raise
            if (i + 1) % 10 == 0 or (i + 1) == n_batches:
                log(f"  Batch {i+1}/{n_batches} concluído ({min((i+1)*BATCH_SIZE, total)}/{total})")

    log("Upsert de cotações concluído.")
    return stats


# ─────────────────────────────────────────────────────────────────────────────
# ETAPA 4 — Indicadores Macroeconômicos (API BCB)
# ─────────────────────────────────────────────────────────────────────────────

BCB_BASE_URL = (
    "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
    "?formato=json&dataInicial={data_inicial}"
)
DATA_INICIAL = "01/01/2022"

SERIES_BCB = {
    "selic_diaria": 11,
    "selic_meta":   432,
    "ptax_dolar":   1,
    "ipca_mensal":  433,
}


def _buscar_serie_bcb(nome: str, codigo: int) -> pd.DataFrame:
    url = BCB_BASE_URL.format(codigo=codigo, data_inicial=DATA_INICIAL)
    log(f"  Consultando BCB série {codigo} ({nome})...")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        dados = resp.json()
        if not dados:
            log(f"  Série {codigo} retornou vazio.")
            return pd.DataFrame(columns=["data", nome])
        df = pd.DataFrame(dados)
        df["data"] = pd.to_datetime(df["data"], format="%d/%m/%Y")
        df[nome] = pd.to_numeric(df["valor"], errors="coerce")
        return df[["data", nome]].copy()
    except Exception as e:
        log(f"  ERRO na série {codigo} ({nome}): {e}")
        return pd.DataFrame(columns=["data", nome])


def _atribuir_ipca_ultimo_dia_util(df_base: pd.DataFrame, ipca_df: pd.DataFrame) -> pd.DataFrame:
    """Atribui IPCA ao último dia útil de cada mês; demais dias ficam NULL."""
    if ipca_df.empty:
        df_base["ipca_mensal"] = None
        return df_base

    df_base["_ano_mes"] = df_base["data"].dt.to_period("M")
    ultimo_dia = df_base.groupby("_ano_mes")["data"].max().reset_index()
    ultimo_dia.columns = ["_ano_mes", "_ultimo"]

    ipca_df["_ano_mes"] = ipca_df["data"].dt.to_period("M")
    ultimo_dia = ultimo_dia.merge(
        ipca_df[["_ano_mes", "ipca_mensal"]], on="_ano_mes", how="left"
    )

    df_base = df_base.merge(
        ultimo_dia[["_ultimo", "ipca_mensal"]],
        left_on="data", right_on="_ultimo", how="left",
    )
    df_base = df_base.drop(columns=["_ultimo", "_ano_mes"], errors="ignore")
    return df_base


def calcular_selic_acumulada_ano(df: pd.DataFrame) -> pd.Series:
    resultado = pd.Series(index=df.index, dtype="float64")
    for ano, grupo in df.groupby(df["data"].dt.year):
        idx = grupo.index
        selic = grupo["selic_diaria"].fillna(0)
        prod = (1 + selic / 100).cumprod()
        resultado.loc[idx] = ((prod - 1) * 100).round(6)
    return resultado


def calcular_ipca_acumulado_12m(df: pd.DataFrame) -> pd.Series:
    df_mensal = df[df["ipca_mensal"].notna()][["data", "ipca_mensal"]].copy()
    if df_mensal.empty:
        return pd.Series(None, index=df.index, dtype="float64")

    df_mensal = df_mensal.sort_values("data").reset_index(drop=True)
    acum = []
    for i in range(len(df_mensal)):
        janela = df_mensal.iloc[max(0, i - 11): i + 1]["ipca_mensal"]
        prod = ((1 + janela / 100).prod() - 1) * 100
        acum.append(round(prod, 4))
    df_mensal["ipca_acumulado_12m"] = acum
    df_mensal["_ano_mes"] = df_mensal["data"].dt.to_period("M")

    df_temp = df[["data"]].copy()
    df_temp["_ano_mes"] = df_temp["data"].dt.to_period("M")
    df_temp = df_temp.merge(
        df_mensal[["_ano_mes", "ipca_acumulado_12m"]], on="_ano_mes", how="left"
    )
    return df_temp["ipca_acumulado_12m"]


def processar_indicadores_macro(conn: psycopg2.extensions.connection) -> dict:
    stats = {
        "total_inserido": 0,
        "data_min": None,
        "data_max": None,
        "n_selic": 0,
        "n_ptax": 0,
        "n_ipca": 0,
    }

    dfs = {}
    for nome, codigo in SERIES_BCB.items():
        dfs[nome] = _buscar_serie_bcb(nome, codigo)
        time.sleep(1)

    # União de todas as datas
    todas_datas = set()
    for df_s in dfs.values():
        if not df_s.empty:
            todas_datas.update(df_s["data"].tolist())

    if not todas_datas:
        log("Nenhum dado retornado da API BCB.")
        return stats

    df_base = pd.DataFrame(sorted(todas_datas), columns=["data"])

    # SELIC diária
    df_base = df_base.merge(
        dfs["selic_diaria"] if not dfs["selic_diaria"].empty else pd.DataFrame(columns=["data", "selic_diaria"]),
        on="data", how="left",
    )

    # SELIC meta — forward fill
    df_base = df_base.merge(
        dfs["selic_meta"] if not dfs["selic_meta"].empty else pd.DataFrame(columns=["data", "selic_meta"]),
        on="data", how="left",
    )
    df_base["selic_meta"] = df_base["selic_meta"].ffill()

    # PTAX
    df_base = df_base.merge(
        dfs["ptax_dolar"] if not dfs["ptax_dolar"].empty else pd.DataFrame(columns=["data", "ptax_dolar"]),
        on="data", how="left",
    )

    # IPCA → último dia útil do mês
    df_base = _atribuir_ipca_ultimo_dia_util(df_base, dfs["ipca_mensal"])

    # Campos calculados
    log("Calculando SELIC acumulada no ano...")
    df_base["selic_acumulada_ano"] = calcular_selic_acumulada_ano(df_base)

    log("Calculando IPCA acumulado 12 meses...")
    df_base["ipca_acumulado_12m"] = calcular_ipca_acumulado_12m(df_base)

    # Remover finais de semana (sábado=5, domingo=6)
    df_base = df_base[df_base["data"].dt.dayofweek < 5].reset_index(drop=True)
    log(f"Registros após remover finais de semana: {len(df_base)}")

    # Arredondar
    for c in ("selic_diaria", "selic_acumulada_ano"):
        if c in df_base.columns:
            df_base[c] = df_base[c].round(6)
    for c in ("ptax_dolar", "ipca_mensal", "ipca_acumulado_12m"):
        if c in df_base.columns:
            df_base[c] = df_base[c].round(4)
    if "selic_meta" in df_base.columns:
        df_base["selic_meta"] = df_base["selic_meta"].round(2)

    df_base = df_base.replace({np.nan: None, np.inf: None, -np.inf: None})

    # Estatísticas
    stats["data_min"] = str(df_base["data"].min().date())
    stats["data_max"] = str(df_base["data"].max().date())
    stats["n_selic"] = int(df_base["selic_diaria"].notna().sum())
    stats["n_ptax"] = int(df_base["ptax_dolar"].notna().sum())
    stats["n_ipca"] = int(df_base["ipca_mensal"].notna().sum())
    stats["total_inserido"] = len(df_base)

    # Limpar registros de finais de semana que possam existir de execuções anteriores
    with conn.cursor() as cur:
        cur.execute("DELETE FROM indicadores_macroeconomicos WHERE EXTRACT(DOW FROM data) IN (0, 6)")
        conn.commit()
        log("Registros de finais de semana removidos do banco.")

    # Upsert
    sql = """
        INSERT INTO indicadores_macroeconomicos
            (data, selic_diaria, selic_meta, ptax_dolar, ipca_mensal,
             selic_acumulada_ano, ipca_acumulado_12m)
        VALUES %s
        ON CONFLICT (data) DO UPDATE SET
            selic_diaria        = EXCLUDED.selic_diaria,
            selic_meta          = EXCLUDED.selic_meta,
            ptax_dolar          = EXCLUDED.ptax_dolar,
            ipca_mensal         = EXCLUDED.ipca_mensal,
            selic_acumulada_ano = EXCLUDED.selic_acumulada_ano,
            ipca_acumulado_12m  = EXCLUDED.ipca_acumulado_12m
    """
    colunas = ["data", "selic_diaria", "selic_meta", "ptax_dolar",
               "ipca_mensal", "selic_acumulada_ano", "ipca_acumulado_12m"]
    registros = [tuple(row[c] for c in colunas) for row in df_base.to_dict("records")]

    total = len(registros)
    n_batches = math.ceil(total / BATCH_SIZE)
    log(f"Fazendo upsert de {total} indicadores em {n_batches} batches...")

    with conn.cursor() as cur:
        for i in range(n_batches):
            batch = registros[i * BATCH_SIZE : (i + 1) * BATCH_SIZE]
            try:
                psycopg2.extras.execute_values(cur, sql, batch, page_size=BATCH_SIZE)
                conn.commit()
            except Exception as e:
                conn.rollback()
                log(f"  ERRO no batch {i+1}/{n_batches}: {e}")
                raise
            log(f"  Batch {i+1}/{n_batches} concluído ({min((i+1)*BATCH_SIZE, total)}/{total})")

    log("Upsert de indicadores concluído.")
    return stats


# ─────────────────────────────────────────────────────────────────────────────
# ETAPA 5 — Relatório de validação
# ─────────────────────────────────────────────────────────────────────────────

def imprimir_relatorio(n_empresas: int, stats_cot: dict, stats_macro: dict) -> None:
    n_tickers = len(stats_cot.get("tickers_encontrados", set()))
    n_dias = len(stats_cot.get("datas_pregao", set()))
    print()
    print("=" * 50)
    print("=== RELATÓRIO DE VALIDAÇÃO ===")
    print("=" * 50)
    print(f"Empresas IBOVESPA inseridas: {n_empresas}/84")
    print(f"Cotações diárias inseridas: {stats_cot.get('total_inserido', 0):,}")
    print(f"  - Período: {stats_cot.get('data_min', 'N/A')} a {stats_cot.get('data_max', 'N/A')}")
    print(f"  - Tickers presentes: {n_tickers}")
    print(f"  - Dias de pregão: {n_dias}")
    print(f"Indicadores macroeconômicos inseridos: {stats_macro.get('total_inserido', 0):,}")
    print(f"  - Período: {stats_macro.get('data_min', 'N/A')} a {stats_macro.get('data_max', 'N/A')}")
    print(f"  - Registros com SELIC diária: {stats_macro.get('n_selic', 0):,}")
    print(f"  - Registros com PTAX: {stats_macro.get('n_ptax', 0):,}")
    print(f"  - Registros com IPCA: {stats_macro.get('n_ipca', 0):,}")
    print("Registros removidos por limpeza:")
    print(f"  - Duplicatas: {stats_cot.get('duplicatas_removidas', 0)}")
    print(f"  - Preço zerado: {stats_cot.get('preco_zerado_removido', 0)}")
    print(f"  - Inconsistências (max < min): {stats_cot.get('inconsistencia_max_min', 0)}")
    print("=" * 50)


# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────

def main() -> None:
    log("=" * 50)
    log("INICIANDO PIPELINE ETL")
    log("=" * 50)

    log("--- Etapa 1: Conectando ao banco ---")
    conn = conectar_db()

    try:
        log("--- Etapa 2: Empresas IBOVESPA ---")
        tickers = carregar_empresas_ibovespa(conn)
        n_empresas = len(tickers)
        log(f"Tickers carregados: {n_empresas}")

        log("--- Etapa 3: Cotações COTAHIST ---")
        stats_cot = processar_cotacoes(conn, tickers)

        log("--- Etapa 4: Indicadores Macroeconômicos (BCB) ---")
        stats_macro = processar_indicadores_macro(conn)

    finally:
        conn.close()
        log("Conexão encerrada.")

    log("--- Etapa 5: Relatório de Validação ---")
    imprimir_relatorio(n_empresas, stats_cot, stats_macro)
    log("PIPELINE ETL CONCLUÍDO.")


if __name__ == "__main__":
    main()
