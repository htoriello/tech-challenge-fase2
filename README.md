# Tech Challenge Fase 2 — Pipeline Híbrido de Alfabetização no Brasil

## Contexto do Problema

A alfabetização na infância é um dos pilares do desenvolvimento do país. O **Compromisso Nacional Criança Alfabetizada** tem como meta garantir que todas as crianças brasileiras estejam alfabetizadas até o final do 2º ano do ensino fundamental até **2030**.

O **Indicador Criança Alfabetizada** mede o percentual de estudantes que atingem 743 pontos na escala do SAEB — o ponto de corte definido pelo INEP em 2023.

Este projeto constrói uma **pipeline híbrida (Batch + Streaming)** para integrar, tratar e disponibilizar esses dados em uma camada analítica confiável na AWS.

---

## Arquitetura da Solução

```
┌─────────────────────────────────────────────────────────────────┐
│                        FONTES DE DADOS                          │
│  Base dos Dados (batch)        Streaming simulado (Python)      │
└───────────────┬─────────────────────────┬───────────────────────┘
                │                         │
                ▼                         ▼
┌──────────────────────────────────────────────────────────────┐
│                    BRONZE LAYER (S3)                         │
│         Dados brutos em Parquet — histórico preservado       │
│   s3://bucket/bronze/indicador/  s3://bucket/bronze/stream/  │
└──────────────────────────┬───────────────────────────────────┘
                           │
                           ▼ AWS Glue ETL
┌──────────────────────────────────────────────────────────────┐
│                    SILVER LAYER (S3)                         │
│   Dados limpos, normalizados e integrados em Parquet         │
│   Particionado por ano / id_uf                               │
└──────────────────────────┬───────────────────────────────────┘
                           │
                           ▼ AWS Glue ETL
┌──────────────────────────────────────────────────────────────┐
│                     GOLD LAYER (S3)                          │
│   Datasets analíticos prontos — consumidos via Athena        │
│   alfabetizacao_municipio | evolucao_temporal | ranking_uf   │
└──────────────────────────┬───────────────────────────────────┘
                           │
                  ┌────────┴────────┐
                  ▼                 ▼
              Athena             Dashboards
           (SQL queries)     (Power BI / Looker)
```

**Orquestração:** Apache Airflow (Docker local)  
**Qualidade de dados:** Scripts Python com validações customizadas  
**Monitoramento:** Logs Airflow + CloudWatch básico

---

## Stack Tecnológica

| Componente | Tecnologia | Justificativa |
|---|---|---|
| Storage (todas as camadas) | AWS S3 | Barato, durável, integrado ao ecossistema AWS |
| ETL / Transformação | AWS Glue (PySpark) | Serverless, escala automática, integrado ao S3 |
| Consulta analítica | AWS Athena | SQL direto no S3, paga por query, sem servidor |
| Orquestração | Apache Airflow (Docker) | Open source, evita custo do MWAA |
| Ingestão | Python + basedosdados | SDK oficial da plataforma fonte |
| Streaming simulado | Python (producer/consumer) | Simples, cumpre requisito sem custo de Kafka |
| Qualidade de dados | Python (pandas + assertions) | Leve, sem dependências extras |
| Formato de arquivo | Parquet | 60–80% menor que CSV, columnar para Athena |

---

## Estrutura do Repositório

```
tech-challenge-fase2/
├── pipelines/
│   ├── batch/
│   │   ├── bronze/          # Ingestão raw da Base dos Dados
│   │   ├── silver/          # Transformações e integração
│   │   └── gold/            # Datasets analíticos
│   └── streaming/           # Producer e consumer simulados
├── quality/                 # Scripts de validação de dados
├── orchestration/
│   └── dags/                # DAGs do Airflow
├── infra/                   # Scripts de setup AWS
├── docs/                    # Diagramas e documentação adicional
├── data/samples/            # Amostras para desenvolvimento local
├── docker-compose.yml       # Airflow local
├── requirements.txt
└── .env.example
```

---

## Decisões Arquiteturais

### Batch vs Streaming
- **Batch** para dados históricos (metas, municípios, indicadores): processamento periódico é suficiente, dados não mudam em tempo real.
- **Streaming simulado** para eventos de atualização de indicadores: representa o padrão real sem custo de Kinesis/Kafka.

### Data Lake (S3) vs Data Warehouse (Redshift)
- Optamos por **Data Lake no S3 + Athena** (serverless) em vez de Redshift.
- Razão: dados educacionais têm volume moderado; Athena elimina o custo fixo de um cluster sempre ativo. Trade-off: queries são mais lentas, mas aceitável para o volume do projeto.

### AWS Glue vs EMR
- **Glue** é serverless e ideal para ETL periódico sem gestão de cluster. EMR seria mais adequado para volumes de TB+.

---

## FinOps — Otimização de Custos

| Prática | Impacto |
|---|---|
| Parquet em vez de CSV | Reduz armazenamento S3 em ~70% e custo de Athena (paga por bytes escaneados) |
| Particionamento por `ano` e `id_uf` | Athena escaneia apenas partições relevantes — reduz custo por query em até 90% |
| Airflow local (Docker) em vez de MWAA | Economiza ~$400/mês de MWAA |
| Glue serverless | Paga apenas pelo tempo de execução do job |
| S3 Lifecycle: Bronze → S3-IA após 90 dias | Reduz custo de armazenamento de dados frios em 45% |

**Estimativa de custo mensal (projeto de estudo):**
- S3: ~$0.50 (< 10 GB)
- Athena: ~$1.00 (queries ocasionais)
- Glue: ~$2.00 (jobs periódicos)
- **Total estimado: ~$3–5/mês**

---

## Como Executar

### 1. Pré-requisitos
```bash
python 3.9+
docker + docker-compose
aws cli configurado (aws configure)
```

### 2. Instalar dependências
```bash
pip install -r requirements.txt
```

### 3. Configurar variáveis de ambiente
```bash
cp .env.example .env
# edite .env com suas credenciais AWS e projeto GCP (Base dos Dados)
```

### 4. Criar infraestrutura AWS
```bash
python infra/setup_aws.py
```

### 5. Subir Airflow local
```bash
docker-compose up -d
# acesse http://localhost:8080 (user: admin / pass: admin)
```

### 6. Executar pipeline manualmente (sem Airflow)
```bash
# Bronze
python pipelines/batch/bronze/ingest_bronze.py

# Streaming simulado (em terminais separados)
python pipelines/streaming/producer.py &
python pipelines/streaming/consumer.py &

# Silver
python pipelines/batch/silver/transform_silver.py

# Gold
python pipelines/batch/gold/build_gold.py

# Qualidade
python quality/quality_checks.py
```

---

## Aplicação em Inteligência Artificial

A camada Gold habilita diretamente:

1. **Predição de alfabetização por município** — regressão supervisionada usando histórico de indicadores, IDH e infraestrutura escolar como features.
2. **Clustering de vulnerabilidade educacional** — K-means ou DBSCAN para agrupar municípios com perfis similares de risco.
3. **Análise de desigualdade** — séries temporais para identificar municípios que divergem da tendência nacional.
4. **Políticas públicas baseadas em dados** — identificar quais variáveis (investimento, infraestrutura, renda) têm maior correlação com metas atingidas.

---

## Git Workflow

```
main          ← produção estável
develop       ← integração
feature/*     ← desenvolvimento de funcionalidades
```

PRs de `feature/*` → `develop` → `main` via Pull Request com revisão.
