"""
Bronze Layer — Batch Ingestion
Extrai dados da Base dos Dados e salva como Parquet no S3 (camada Bronze).
"""

import os
import io
import logging
from datetime import datetime

import pandas as pd
import boto3
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

S3_BUCKET = os.getenv("S3_BUCKET_NAME", "tech-challenge-alfabetizacao")
S3_PREFIX = os.getenv("S3_BRONZE_PREFIX", "bronze")
RUN_TS = datetime.utcnow().strftime("%Y%m%dT%H%M%S")

s3 = boto3.client("s3")


def upload_parquet(df: pd.DataFrame, s3_key: str) -> None:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)
    s3.put_object(Bucket=S3_BUCKET, Key=s3_key, Body=buffer.getvalue())
    logger.info("Uploaded %d rows → s3://%s/%s", len(df), S3_BUCKET, s3_key)


def ingest_indicador_municipio() -> pd.DataFrame:
    """
    Baixa o indicador Criança Alfabetizada por município via Base dos Dados.
    Requer billing project GCP configurado.
    """
    try:
        import basedosdados as bd
        project = os.getenv("BASEDOSDADOS_PROJECT_ID")
        logger.info("Baixando indicador_municipio via basedosdados...")
        df = bd.read_table(
            dataset_id="br_inep_indicador_crianca_alfabetizada",
            table_id="municipio",
            billing_project_id=project,
        )
        return df
    except Exception as e:
        logger.warning("basedosdados indisponível (%s) — usando dados de amostra.", e)
        return _load_sample("indicador_municipio.parquet")


def ingest_municipio() -> pd.DataFrame:
    try:
        import basedosdados as bd
        project = os.getenv("BASEDOSDADOS_PROJECT_ID")
        logger.info("Baixando tabela municipio...")
        df = bd.read_table(
            dataset_id="br_bd_diretorios_brasil",
            table_id="municipio",
            billing_project_id=project,
        )
        return df
    except Exception as e:
        logger.warning("basedosdados indisponível (%s) — usando dados de amostra.", e)
        return _load_sample("municipio.parquet")


def ingest_meta_brasil() -> pd.DataFrame:
    try:
        import basedosdados as bd
        project = os.getenv("BASEDOSDADOS_PROJECT_ID")
        logger.info("Baixando meta_alfabetizacao_brasil...")
        df = bd.read_table(
            dataset_id="br_inep_indicador_crianca_alfabetizada",
            table_id="meta_brasil",
            billing_project_id=project,
        )
        return df
    except Exception as e:
        logger.warning("basedosdados indisponível (%s) — usando dados de amostra.", e)
        return _load_sample("meta_brasil.parquet")


def ingest_meta_uf() -> pd.DataFrame:
    try:
        import basedosdados as bd
        project = os.getenv("BASEDOSDADOS_PROJECT_ID")
        logger.info("Baixando meta_alfabetizacao_uf...")
        df = bd.read_table(
            dataset_id="br_inep_indicador_crianca_alfabetizada",
            table_id="meta_uf",
            billing_project_id=project,
        )
        return df
    except Exception as e:
        logger.warning("basedosdados indisponível (%s) — usando dados de amostra.", e)
        return _load_sample("meta_uf.parquet")


def ingest_meta_municipio() -> pd.DataFrame:
    try:
        import basedosdados as bd
        project = os.getenv("BASEDOSDADOS_PROJECT_ID")
        logger.info("Baixando meta_alfabetizacao_municipio...")
        df = bd.read_table(
            dataset_id="br_inep_indicador_crianca_alfabetizada",
            table_id="meta_municipio",
            billing_project_id=project,
        )
        return df
    except Exception as e:
        logger.warning("basedosdados indisponível (%s) — usando dados de amostra.", e)
        return _load_sample("meta_municipio.parquet")


def ingest_uf() -> pd.DataFrame:
    try:
        import basedosdados as bd
        project = os.getenv("BASEDOSDADOS_PROJECT_ID")
        logger.info("Baixando tabela indicador_uf...")
        df = bd.read_table(
            dataset_id="br_inep_indicador_crianca_alfabetizada",
            table_id="uf",
            billing_project_id=project,
        )
        return df
    except Exception as e:
        logger.warning("basedosdados indisponível (%s) — usando dados de amostra.", e)
        return _load_sample("indicador_uf.parquet")


def _load_sample(filename: str) -> pd.DataFrame:
    path = os.path.join(os.path.dirname(__file__), "../../../data/samples", filename)
    if os.path.exists(path):
        return pd.read_parquet(path)
    logger.error("Arquivo de amostra não encontrado: %s", path)
    return pd.DataFrame()


SOURCES = {
    "indicador_municipio": ingest_indicador_municipio,
    "indicador_uf"       : ingest_uf,
    "meta_brasil"        : ingest_meta_brasil,
    "meta_uf"            : ingest_meta_uf,
    "meta_municipio"     : ingest_meta_municipio,
}


def run():
    logger.info("=== Iniciando ingestão Bronze ===")
    results = {}
    for name, fn in SOURCES.items():
        try:
            df = fn()
            if df.empty:
                logger.warning("DataFrame vazio para %s — pulando upload.", name)
                continue
            key = f"{S3_PREFIX}/{name}/run_ts={RUN_TS}/{name}.parquet"
            upload_parquet(df, key)
            results[name] = len(df)
        except Exception as e:
            logger.error("Erro ao ingerir %s: %s", name, e)

    logger.info("=== Bronze concluído: %s ===", results)
    return results


if __name__ == "__main__":
    run()
