"""
Gera dados de amostra para desenvolvimento e testes sem precisar da Base dos Dados.
Execute: python data/samples/generate_samples.py
"""

import os
import random
import pandas as pd

SAMPLES_DIR = os.path.dirname(__file__)

UFS = [
    ("11", "RO"), ("12", "AC"), ("13", "AM"), ("14", "RR"), ("15", "PA"),
    ("16", "AP"), ("17", "TO"), ("21", "MA"), ("22", "PI"), ("23", "CE"),
    ("24", "RN"), ("25", "PB"), ("26", "PE"), ("27", "AL"), ("28", "SE"),
    ("29", "BA"), ("31", "MG"), ("32", "ES"), ("33", "RJ"), ("35", "SP"),
    ("41", "PR"), ("42", "SC"), ("43", "RS"), ("50", "MS"), ("51", "MT"),
    ("52", "GO"), ("53", "DF"),
]

ANOS = [2019, 2021, 2022, 2023]


def gen_uf():
    return pd.DataFrame([
        {"id_uf": id_uf, "sigla_uf": sigla, "nome_uf": f"Estado {sigla}"}
        for id_uf, sigla in UFS
    ])


def gen_municipio():
    rows = []
    for id_uf, sigla in UFS:
        for i in range(1, 21):
            rows.append({
                "id_municipio": f"{id_uf}{i:05d}",
                "nome_municipio": f"Município {sigla}-{i:02d}",
                "id_uf": id_uf,
            })
    return pd.DataFrame(rows)


def gen_meta_uf():
    rows = []
    for ano in ANOS:
        for id_uf, _ in UFS:
            rows.append({"id_uf": id_uf, "ano": ano, "meta": round(random.uniform(70, 90), 1)})
    return pd.DataFrame(rows)


def gen_meta_brasil():
    return pd.DataFrame([
        {"ano": ano, "meta": round(random.uniform(75, 95), 1)} for ano in ANOS
    ])


def gen_meta_municipio(municipio_df):
    rows = []
    for ano in ANOS:
        for _, row in municipio_df.iterrows():
            rows.append({
                "id_municipio": row["id_municipio"],
                "ano": ano,
                "meta": round(random.uniform(65, 92), 1),
            })
    return pd.DataFrame(rows)


def gen_indicador_municipio(municipio_df):
    rows = []
    for ano in ANOS:
        for _, row in municipio_df.iterrows():
            rows.append({
                "id_municipio": row["id_municipio"],
                "ano": ano,
                "perc_alfabetizados": round(random.uniform(45, 99), 2),
            })
    return pd.DataFrame(rows)


def run():
    print("Gerando dados de amostra...")
    uf = gen_uf()
    municipio = gen_municipio()
    meta_brasil = gen_meta_brasil()
    meta_uf = gen_meta_uf()
    meta_municipio = gen_meta_municipio(municipio)
    indicador = gen_indicador_municipio(municipio)

    datasets = {
        "uf": uf,
        "municipio": municipio,
        "meta_brasil": meta_brasil,
        "meta_uf": meta_uf,
        "meta_municipio": meta_municipio,
        "indicador_municipio": indicador,
    }

    for name, df in datasets.items():
        path = os.path.join(SAMPLES_DIR, f"{name}.parquet")
        df.to_parquet(path, index=False)
        print(f"  Salvo: {path} ({len(df)} linhas)")

    print("Amostras geradas com sucesso.")


if __name__ == "__main__":
    run()
