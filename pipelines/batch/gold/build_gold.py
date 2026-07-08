"""
Gold Layer — Datasets Analíticos
Lê a camada Silver e gera três tabelas prontas para consumo via Athena/BI.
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

S3_BUCKET = os.getenv("S3_BUCKET_NAME", "tech-challenge-alfabetizacao")
SILVER = os.getenv("S3_SILVER_PREFIX", "silver")
GOLD = os.getenv("S3_GOLD_PREFIX", "gold")

s3 = boto3.client("s3")


def read_silver() -> pd.DataFrame:
    """Lê todos os arquivos Parquet da camada Silver e concatena."""
    resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=f"{SILVER}/alfabetizacao/")
    keys = [o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".parquet")]
    if not keys:
        logger.error("Silver vazio — execute transform_silver.py primeiro.")
        return pd.DataFrame()

    frames = []
    for key in keys:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        # Recupera partições do path
        parts = key.split("/")
        for p in parts:
            if p.startswith("ano="):
                df["ano"] = int(p.split("=")[1])
            if p.startswith("id_uf="):
                df["id_uf"] = p.split("=")[1]
        frames.append(df)

    return pd.concat(frames, ignore_index=True)


def upload_parquet(df: pd.DataFrame, key: str) -> None:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buffer.getvalue())
    logger.info("Gold → s3://%s/%s (%d linhas)", S3_BUCKET, key, len(df))


# ── Datasets Gold ──────────────────────────────────────────────────────────────

def build_alfabetizacao_municipio(df: pd.DataFrame) -> pd.DataFrame:
    """Indicador atual + meta + gap por município."""
    cols = [c for c in ["id_municipio", "nome_municipio", "id_uf", "sigla_uf", "nome_uf",
                         "ano", "perc_alfabetizados", "meta_municipio", "meta_uf"] if c in df.columns]
    gold = df[cols].copy()
    if "perc_alfabetizados" in gold.columns and "meta_municipio" in gold.columns:
        gold["gap_meta_municipio"] = gold["perc_alfabetizados"] - gold["meta_municipio"]
    if "perc_alfabetizados" in gold.columns and "meta_uf" in gold.columns:
        gold["gap_meta_uf"] = gold["perc_alfabetizados"] - gold["meta_uf"]
        gold["atingiu_meta_uf"] = gold["gap_meta_uf"] >= 0
    return gold


def build_evolucao_temporal(df: pd.DataFrame) -> pd.DataFrame:
    """Média do indicador por UF e ano — série histórica."""
    if not {"ano", "id_uf", "perc_alfabetizados"}.issubset(df.columns):
        return pd.DataFrame()
    return (
        df.groupby(["ano", "id_uf", "sigla_uf", "nome_uf"], dropna=False)
        .agg(
            media_perc_alfabetizados=("perc_alfabetizados", "mean"),
            total_municipios=("id_municipio", "nunique"),
        )
        .reset_index()
        .sort_values(["id_uf", "ano"])
    )


def build_ranking_uf(df: pd.DataFrame) -> pd.DataFrame:
    """Ranking de UFs pelo indicador no ano mais recente."""
    if not {"ano", "id_uf", "perc_alfabetizados"}.issubset(df.columns):
        return pd.DataFrame()
    ano_max = df["ano"].max()
    ranking = (
        df[df["ano"] == ano_max]
        .groupby(["id_uf", "sigla_uf", "nome_uf"], dropna=False)
        .agg(
            media_perc_alfabetizados=("perc_alfabetizados", "mean"),
            total_municipios=("id_municipio", "nunique"),
        )
        .reset_index()
        .sort_values("media_perc_alfabetizados", ascending=False)
        .reset_index(drop=True)
    )
    ranking.index += 1
    ranking.index.name = "posicao"
    return ranking.reset_index()


# ── Pipeline ───────────────────────────────────────────────────────────────────

def run():
    logger.info("=== Iniciando construção Gold ===")
    df = read_silver()
    if df.empty:
        return

    datasets = {
        "alfabetizacao_municipio": build_alfabetizacao_municipio(df),
        "evolucao_temporal": build_evolucao_temporal(df),
        "ranking_uf": build_ranking_uf(df),
    }

    for name, gold_df in datasets.items():
        if gold_df.empty:
            logger.warning("Dataset Gold '%s' vazio — pulando.", name)
            continue
        upload_parquet(gold_df, f"{GOLD}/{name}/{name}.parquet")

    logger.info("=== Gold concluído ===")
    return datasets


if __name__ == "__main__":
    run()
