"""
Silver Layer — Transformação e Integração
Lê dados brutos do S3 Bronze, limpa, normaliza e integra as bases.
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
BRONZE = os.getenv("S3_BRONZE_PREFIX", "bronze")
SILVER = os.getenv("S3_SILVER_PREFIX", "silver")

s3 = boto3.client("s3")


# ── S3 helpers ────────────────────────────────────────────────────────────────

def read_latest_parquet(prefix: str) -> pd.DataFrame:
    """Lê o Parquet mais recente de um prefixo S3."""
    resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
    objects = sorted(
        [o for o in resp.get("Contents", []) if o["Key"].endswith(".parquet")],
        key=lambda o: o["LastModified"],
        reverse=True,
    )
    if not objects:
        logger.warning("Nenhum arquivo encontrado em s3://%s/%s", S3_BUCKET, prefix)
        return pd.DataFrame()
    key = objects[0]["Key"]
    logger.info("Lendo s3://%s/%s", S3_BUCKET, key)
    obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
    return pd.read_parquet(io.BytesIO(obj["Body"].read()))


def upload_parquet(df: pd.DataFrame, key: str) -> None:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buffer.getvalue())
    logger.info("Salvo %d linhas → s3://%s/%s", len(df), S3_BUCKET, key)


# ── Transformações ─────────────────────────────────────────────────────────────

def clean_indicador(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.lower().strip() for c in df.columns]
    df = df.drop_duplicates()
    if "id_municipio" in df.columns:
        df["id_municipio"] = df["id_municipio"].astype(str).str.zfill(7)
    if "ano" in df.columns:
        df["ano"] = pd.to_numeric(df["ano"], errors="coerce").astype("Int64")
    if "perc_alfabetizados" in df.columns:
        df["perc_alfabetizados"] = pd.to_numeric(df["perc_alfabetizados"], errors="coerce")
        df = df[df["perc_alfabetizados"].between(0, 100) | df["perc_alfabetizados"].isna()]
    df = df.dropna(subset=["id_municipio", "ano"])
    return df


def clean_municipio(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.lower().strip() for c in df.columns]
    df = df.drop_duplicates(subset=["id_municipio"])
    df["id_municipio"] = df["id_municipio"].astype(str).str.zfill(7)
    if "id_uf" in df.columns:
        df["id_uf"] = df["id_uf"].astype(str).str.zfill(2)
    return df


def clean_meta(df: pd.DataFrame, key_col: str) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.lower().strip() for c in df.columns]
    df = df.drop_duplicates()
    if key_col in df.columns:
        df[key_col] = df[key_col].astype(str).str.zfill(
            7 if key_col == "id_municipio" else 2
        )
    if "ano" in df.columns:
        df["ano"] = pd.to_numeric(df["ano"], errors="coerce").astype("Int64")
    return df


def clean_uf(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.lower().strip() for c in df.columns]
    df = df.drop_duplicates(subset=["id_uf"])
    df["id_uf"] = df["id_uf"].astype(str).str.zfill(2)
    return df


def integrate(
    indicador: pd.DataFrame,
    municipio: pd.DataFrame,
    meta_municipio: pd.DataFrame,
    meta_uf: pd.DataFrame,
    uf: pd.DataFrame,
) -> pd.DataFrame:
    """Integra todas as bases em uma tabela Silver unificada."""
    df = indicador.merge(municipio[["id_municipio", "nome_municipio", "id_uf"]], on="id_municipio", how="left")
    df = df.merge(meta_municipio.rename(columns={"meta": "meta_municipio"}), on=["id_municipio", "ano"], how="left")
    df = df.merge(meta_uf.rename(columns={"meta": "meta_uf"}), on=["id_uf", "ano"], how="left")
    df = df.merge(uf[["id_uf", "sigla_uf", "nome_uf"]], on="id_uf", how="left")
    return df


# ── Pipeline ───────────────────────────────────────────────────────────────────

def run():
    logger.info("=== Iniciando transformação Silver ===")

    indicador = clean_indicador(read_latest_parquet(f"{BRONZE}/indicador_municipio"))
    municipio = clean_municipio(read_latest_parquet(f"{BRONZE}/municipio"))
    meta_municipio = clean_meta(read_latest_parquet(f"{BRONZE}/meta_municipio"), "id_municipio")
    meta_uf = clean_meta(read_latest_parquet(f"{BRONZE}/meta_uf"), "id_uf")
    uf = clean_uf(read_latest_parquet(f"{BRONZE}/uf"))

    if indicador.empty:
        logger.error("Indicador vazio — abortando Silver.")
        return

    silver = integrate(indicador, municipio, meta_municipio, meta_uf, uf)

    # Particiona por ano e id_uf para otimizar queries Athena
    if "ano" in silver.columns and "id_uf" in silver.columns:
        for (ano, id_uf), grupo in silver.groupby(["ano", "id_uf"]):
            key = f"{SILVER}/alfabetizacao/ano={ano}/id_uf={id_uf}/data.parquet"
            upload_parquet(grupo.drop(columns=["ano", "id_uf"], errors="ignore"), key)
    else:
        upload_parquet(silver, f"{SILVER}/alfabetizacao/data.parquet")

    logger.info("=== Silver concluído: %d linhas integradas ===", len(silver))
    return silver


if __name__ == "__main__":
    run()
