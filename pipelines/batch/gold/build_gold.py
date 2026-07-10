"""
Gold Layer — Datasets Analíticos
Lê a camada Silver e gera tabelas prontas para consumo via Athena/BI.
"""

import os
import io
import logging

import pandas as pd
import boto3
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

S3_BUCKET = os.getenv("S3_BUCKET_NAME", "tech-challenge-alfabetizacao-01")
SILVER    = os.getenv("S3_SILVER_PREFIX", "silver")
GOLD      = os.getenv("S3_GOLD_PREFIX", "gold")

s3 = boto3.client("s3")


# ── Leitura Silver ─────────────────────────────────────────────────────────────

def read_silver() -> pd.DataFrame:
    key = f"{SILVER}/alfabetizacao_municipio/alfabetizacao_municipio.parquet"
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        logger.info("Silver carregado: %d linhas", len(df))
        return df
    except Exception as e:
        logger.error("Erro ao ler Silver (%s): %s", key, e)
        return pd.DataFrame()


# ── Upload Gold ────────────────────────────────────────────────────────────────

def upload_parquet(df: pd.DataFrame, name: str) -> None:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)
    key = f"{GOLD}/{name}/{name}.parquet"
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buffer.getvalue())
    logger.info("Gold → s3://%s/%s (%d linhas)", S3_BUCKET, key, len(df))


# ── Datasets Gold ──────────────────────────────────────────────────────────────

def build_indicador_municipio(df: pd.DataFrame) -> pd.DataFrame:
    cols = [c for c in [
        "id_municipio", "sigla_uf", "ano", "serie", "rede",
        "taxa_alfabetizacao", "media_portugues",
        "meta_mun_2030", "meta_uf_2030", "meta_brasil_2030",
        "gap_meta_municipio_2030", "gap_meta_uf_2030", "atingiu_meta_uf",
    ] if c in df.columns]
    gold = df[cols].copy()
    if "gap_meta_uf_2030" in gold.columns:
        gold["categoria_risco"] = pd.cut(
            pd.to_numeric(gold["gap_meta_uf_2030"], errors="coerce"),
            bins=[-float("inf"), -20, -10, 0, float("inf")],
            labels=["critico", "alto", "moderado", "meta_atingida"]
        ).astype(str)
    return gold


def build_evolucao_temporal(df: pd.DataFrame) -> pd.DataFrame:
    if not {"ano", "sigla_uf", "taxa_alfabetizacao"}.issubset(df.columns):
        return pd.DataFrame()
    df = df.copy()
    df["taxa_alfabetizacao"] = pd.to_numeric(df["taxa_alfabetizacao"], errors="coerce")
    df["ano"] = pd.to_numeric(df["ano"], errors="coerce")
    return (
        df.groupby(["ano", "sigla_uf"], dropna=False)
        .agg(
            media_taxa_alfabetizacao   = ("taxa_alfabetizacao", "mean"),
            mediana_taxa_alfabetizacao = ("taxa_alfabetizacao", "median"),
            total_municipios           = ("id_municipio",       "nunique"),
        )
        .reset_index()
        .round(2)
        .sort_values(["sigla_uf", "ano"])
    )


def build_ranking_uf(df: pd.DataFrame) -> pd.DataFrame:
    if not {"ano", "sigla_uf", "taxa_alfabetizacao"}.issubset(df.columns):
        return pd.DataFrame()
    df = df.copy()
    df["taxa_alfabetizacao"] = pd.to_numeric(df["taxa_alfabetizacao"], errors="coerce")
    df["ano"] = pd.to_numeric(df["ano"], errors="coerce")
    ano_max = df["ano"].max()
    ranking = (
        df[df["ano"] == ano_max]
        .groupby("sigla_uf", dropna=False)
        .agg(
            media_taxa       = ("taxa_alfabetizacao", "mean"),
            total_municipios = ("id_municipio",       "nunique"),
        )
        .reset_index()
        .round({"media_taxa": 2})
        .sort_values("media_taxa", ascending=False)
        .reset_index(drop=True)
    )
    ranking.index += 1
    ranking.index.name = "posicao"
    return ranking.reset_index()


def build_municipios_risco(df: pd.DataFrame, top_n: int = 100) -> pd.DataFrame:
    if "gap_meta_uf_2030" not in df.columns:
        return pd.DataFrame()
    df = df.copy()
    df["gap_meta_uf_2030"]    = pd.to_numeric(df["gap_meta_uf_2030"], errors="coerce")
    df["taxa_alfabetizacao"]  = pd.to_numeric(df["taxa_alfabetizacao"], errors="coerce")
    df["ano"]                 = pd.to_numeric(df["ano"], errors="coerce")
    ano_max = df["ano"].max()
    return (
        df[(df["ano"] == ano_max) & df["gap_meta_uf_2030"].notna()]
        .groupby(["id_municipio", "sigla_uf"], dropna=False)
        .agg(
            taxa_alfabetizacao = ("taxa_alfabetizacao", "mean"),
            meta_uf_2030       = ("meta_uf_2030",       "first"),
            gap_meta_uf_2030   = ("gap_meta_uf_2030",   "mean"),
        )
        .reset_index()
        .round(2)
        .sort_values("gap_meta_uf_2030")
        .head(top_n)
        .assign(ano_referencia=ano_max)
    )


def build_comparativo_nacional(df: pd.DataFrame) -> pd.DataFrame:
    if "taxa_alfabetizacao" not in df.columns or "ano" not in df.columns:
        return pd.DataFrame()
    df = df.copy()
    df["taxa_alfabetizacao"] = pd.to_numeric(df["taxa_alfabetizacao"], errors="coerce")
    df["ano"]                = pd.to_numeric(df["ano"], errors="coerce")
    df["meta_brasil_2030"]   = pd.to_numeric(df.get("meta_brasil_2030"), errors="coerce")
    return (
        df.groupby("ano")
        .agg(
            taxa_media_nacional  = ("taxa_alfabetizacao", "mean"),
            meta_brasil_2030     = ("meta_brasil_2030",   "first"),
            total_municipios     = ("id_municipio",       "nunique"),
        )
        .reset_index()
        .round(2)
        .sort_values("ano")
    )


# ── Pipeline ───────────────────────────────────────────────────────────────────

def run():
    logger.info("=== Iniciando construção Gold ===")
    df = read_silver()
    if df.empty:
        return

    datasets = {
        "indicador_municipio"  : build_indicador_municipio(df),
        "evolucao_temporal_uf" : build_evolucao_temporal(df),
        "ranking_uf"           : build_ranking_uf(df),
        "municipios_risco"     : build_municipios_risco(df),
        "comparativo_nacional" : build_comparativo_nacional(df),
    }

    for name, gold_df in datasets.items():
        if gold_df.empty:
            logger.warning("Dataset Gold '%s' vazio — pulando.", name)
            continue
        upload_parquet(gold_df, name)

    logger.info("=== Gold concluído: %d datasets ===", len(datasets))
    return datasets


if __name__ == "__main__":
    run()
