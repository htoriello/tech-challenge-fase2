# TECH CHALLENGE FASE 2 — Documentação Completa

## O que foi criado e por quê

Este repositório foi gerado para o **Tech Challenge Fase 2 do curso IAST/FIAP (PÓS TECH)**.
O objetivo é construir uma pipeline híbrida de dados (Batch + Streaming) para analisar
o Indicador de Alfabetização de crianças no Brasil, usando a **Arquitetura Medalhão** na AWS.

---

## Estrutura de Pastas

```
tech-challenge-fase2/
│
├── pipelines/                  ← Todo o código de processamento de dados
│   ├── batch/
│   │   ├── bronze/             ← Etapa 1: ingestão dos dados brutos
│   │   ├── silver/             ← Etapa 2: limpeza e integração
│   │   └── gold/               ← Etapa 3: datasets analíticos finais
│   └── streaming/              ← Simulação de ingestão em tempo real
│
├── quality/                    ← Validações de qualidade de dados
├── orchestration/dags/         ← DAG do Airflow (orquestração)
├── infra/                      ← Script de setup da AWS
├── docs/                       ← Queries SQL prontas para Athena
├── data/samples/               ← Gerador de dados falsos para testes locais
│
├── docker-compose.yml          ← Sobe o Airflow localmente via Docker
├── requirements.txt            ← Dependências Python
├── .env.example                ← Modelo de variáveis de ambiente
└── README.md                   ← Documentação técnica completa do projeto
```

---

## Arquivo por arquivo — o que faz e por que existe

---

### `.env.example`
**O que é:** Modelo com todas as variáveis de ambiente necessárias.
**Por que existe:** Nenhuma credencial fica no código. Você copia para `.env`,
preenche com suas chaves reais e o `.gitignore` impede que `.env` vá pro GitHub.
**Variáveis importantes:**
- `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` → credenciais da sua conta AWS
- `S3_BUCKET_NAME` → nome do bucket que será criado (deve ser globalmente único na AWS)
- `BASEDOSDADOS_PROJECT_ID` → ID do projeto GCP usado para billing na Base dos Dados
- `GLUE_DATABASE` → nome do banco de dados no AWS Glue Catalog
- `ATHENA_OUTPUT_LOCATION` → onde o Athena salva os resultados das queries

---

### `infra/setup_aws.py`
**O que é:** Script Python que cria toda a infraestrutura AWS necessária.
**Por que existe:** Para você não precisar criar nada manualmente no console AWS.
**O que cria:**
1. **Bucket S3** com o nome definido em `.env`
2. **Prefixos (pastas)** dentro do bucket: bronze/, silver/, gold/, athena-results/
3. **Lifecycle policy** no S3: arquivos em bronze/ migram para S3-IA após 90 dias
   (mais barato para dados que não são acessados com frequência — prática de FinOps)
4. **Glue Database** chamado `alfabetizacao_db` no Glue Data Catalog
5. **Athena Workgroup** com limite de 1 GB por query (evita cobranças acidentais)

**Execute uma única vez antes de rodar qualquer pipeline.**

---

### `data/samples/generate_samples.py`
**O que é:** Gerador de dados fictícios (fake) que simulam as tabelas reais.
**Por que existe:** Para você poder testar e desenvolver o pipeline sem precisar
de credenciais da Base dos Dados ou do GCP. Gera ~2.160 linhas por tabela com
dados realistas de municípios, UFs, metas e indicadores.
**Gera os arquivos:**
- `uf.parquet`, `municipio.parquet`, `meta_brasil.parquet`
- `meta_uf.parquet`, `meta_municipio.parquet`, `indicador_municipio.parquet`

---

### `pipelines/batch/bronze/ingest_bronze.py`
**O que é:** Script de ingestão da camada Bronze (primeira camada da Arquitetura Medalhão).
**Por que existe:** Captura os dados brutos das fontes originais e os armazena no S3
sem nenhuma transformação, preservando o histórico completo.
**O que faz:**
1. Tenta baixar cada tabela via SDK `basedosdados` (requer projeto GCP com billing)
2. Se a Base dos Dados não estiver disponível, carrega automaticamente os arquivos
   de amostra de `data/samples/` (fallback para desenvolvimento local)
3. Salva cada tabela como Parquet no S3 em `bronze/<nome_tabela>/run_ts=<timestamp>/`
**Tabelas ingeridas:**
- `indicador_municipio` → o indicador principal de alfabetização por município/ano
- `municipio` → cadastro de todos os municípios brasileiros com id_uf
- `meta_brasil` → meta nacional de alfabetização por ano
- `meta_uf` → meta de cada estado por ano
- `meta_municipio` → meta de cada município por ano
- `uf` → cadastro das unidades federativas

---

### `pipelines/batch/silver/transform_silver.py`
**O que é:** Script de transformação da camada Silver (segunda camada).
**Por que existe:** Os dados brutos têm inconsistências, tipos errados e estão
em tabelas separadas. Esta etapa os limpa, padroniza e junta tudo numa base única.
**Transformações aplicadas:**
- Colunas renomeadas para snake_case minúsculo
- Duplicatas removidas
- `id_municipio` padronizado para 7 dígitos (ex: "123" → "0000123")
- `id_uf` padronizado para 2 dígitos
- `ano` convertido para inteiro
- `perc_alfabetizados` validado: apenas valores entre 0 e 100 são mantidos
- Linhas sem `id_municipio` ou `ano` são descartadas
**Integração (JOINs):**
- indicador + municipio → por `id_municipio`
- + meta_municipio → por `id_municipio` + `ano`
- + meta_uf → por `id_uf` + `ano`
- + uf → por `id_uf`
**Saída:** Parquet particionado por `ano` e `id_uf` em `silver/alfabetizacao/`
O particionamento reduz o custo das queries no Athena porque ele só lê
as partições filtradas, não o dataset inteiro.

---

### `pipelines/batch/gold/build_gold.py`
**O que é:** Script de construção da camada Gold (terceira e última camada).
**Por que existe:** Gera datasets pré-processados e prontos para consumo direto
por dashboards, análises estatísticas ou modelos de ML. Evita que cada ferramenta
de BI precise fazer JOINs complexos toda vez.
**Datasets gerados:**

| Dataset | Descrição |
|---|---|
| `alfabetizacao_municipio` | Indicador + meta + gap (diferença entre resultado e meta) por município/ano |
| `evolucao_temporal` | Média do indicador por UF ao longo dos anos — série histórica |
| `ranking_uf` | Ranking dos estados pelo indicador no ano mais recente |

**Colunas calculadas criadas:**
- `gap_meta_municipio` = perc_alfabetizados - meta_municipio (positivo = atingiu)
- `gap_meta_uf` = perc_alfabetizados - meta_uf
- `atingiu_meta_uf` = True/False

---

### `pipelines/streaming/producer.py`
**O que é:** Simulador de eventos de streaming.
**Por que existe:** O desafio exige ingestão híbrida (batch + streaming). Como
não temos Kinesis ou Kafka reais configurados, este script simula um produtor
publicando eventos num arquivo de fila local (`/tmp/streaming_queue.jsonl`).
**O que simula:**
- Atualizações de indicadores de alfabetização por município
- Eventos com timestamp, tipo de evento e payload com dados educacionais
- Publica um evento a cada 2 segundos (configurável via `STREAMING_INTERVAL`)

---

### `pipelines/streaming/consumer.py`
**O que é:** Consumidor dos eventos de streaming.
**Por que existe:** Lê os eventos publicados pelo producer, acumula em batches
e persiste no S3 em `bronze/streaming/` como Parquet com timestamp.
**Como funciona:** Monitora o arquivo de fila, a cada 10 eventos (configurável)
faz upload de um batch para o S3.
**Para produção:** Substitua a leitura do arquivo por `boto3` com SQS ou Kinesis.

---

### `quality/quality_checks.py`
**O que é:** Suite de validações de qualidade de dados.
**Por que existe:** O desafio exige mecanismos de validação explícitos. Este script
garante que os dados atendem a regras de negócio antes de chegarem ao Gold.
**Checks implementados:**
- `not_empty` → tabela não pode ser vazia
- `no_duplicates` → sem linhas duplicadas por chave primária
- `no_nulls` → colunas obrigatórias sem valores nulos
- `range` → `perc_alfabetizados` deve estar entre 0 e 100
- `ref_integrity` → `id_municipio` deve existir na tabela de referência
**Suites por camada:**
- `check_silver_alfabetizacao()` → valida a tabela Silver integrada
- `check_gold_alfabetizacao_municipio()` → valida o dataset Gold principal
- `check_gold_evolucao_temporal()` → valida a série histórica Gold
**Retorna exit code 1 se qualquer check falhar** — o Airflow detecta isso como erro.

---

### `orchestration/dags/pipeline_alfabetizacao.py`
**O que é:** DAG (Directed Acyclic Graph) do Apache Airflow.
**Por que existe:** Orquestra a execução de todas as etapas na ordem correta,
com retry automático em caso de falha, agendamento diário e monitoramento visual.
**Fluxo de execução:**
```
start → ingest_bronze → transform_silver → quality_check_silver
      → build_gold → quality_check_gold → end
```
**Configurações:**
- Roda diariamente às 6h UTC
- 1 retry automático com 5 minutos de espera
- Quality checks são etapas bloqueantes: se falhar, o Gold não é construído

---

### `docker-compose.yml`
**O que é:** Configuração para subir o Airflow localmente via Docker.
**Por que existe:** Evita o custo do MWAA (Managed Airflow da AWS, ~$400/mês).
**O que sobe:**
- `postgres` → banco de dados do Airflow
- `airflow-webserver` → interface visual em http://localhost:8080
- `airflow-scheduler` → executa os DAGs nos horários configurados
- `airflow-init` → inicializa o banco e cria o usuário admin
**Acesso:** http://localhost:8080 — usuário: `admin` / senha: `admin`

---

### `docs/athena_queries.sql`
**O que é:** 5 queries SQL prontas para executar no AWS Athena.
**Por que existe:** Documenta como consumir a camada Gold e serve como base
para dashboards no Power BI, QuickSight ou qualquer ferramenta de BI.
**Queries incluídas:**
1. Top 10 municípios com maior índice de alfabetização
2. Evolução temporal por UF
3. Municípios abaixo da meta estadual
4. Ranking completo de UFs
5. Municípios com maior gap negativo em relação à meta

---

### `README.md`
**O que é:** Documentação técnica completa do projeto.
**Por que existe:** É um dos itens obrigatórios de entrega. Contém diagrama
de arquitetura, decisões técnicas, FinOps, como executar e aplicações em IA.

---

## Git Workflow — Como usar as branches

```
main         ← código estável, entregável final
develop      ← integração entre features
feature/*    ← desenvolvimento de cada funcionalidade
```

**Branches criadas:**
- `feature/bronze-ingestion` → para trabalhar em `ingest_bronze.py`
- `feature/silver-transformation` → para trabalhar em `transform_silver.py`
- `feature/gold-analytics` → para trabalhar em `build_gold.py`
- `feature/streaming` → para trabalhar em `producer.py` e `consumer.py`

**Fluxo correto:**
```bash
git checkout feature/bronze-ingestion
# faz alterações
git add .
git commit -m "feat: adiciona suporte a nova tabela de microdados"
git push origin feature/bronze-ingestion
# abre Pull Request no GitHub: feature/bronze-ingestion → develop
# após aprovação, merge em develop
# ao final, merge develop → main
```

---

## O que falta fazer — Lista por categoria

### Quando tiver conta AWS configurada

1. **Configurar credenciais locais**
   ```bash
   aws configure
   # AWS Access Key ID: <sua chave>
   # AWS Secret Access Key: <sua chave secreta>
   # Default region: us-east-1
   ```

2. **Criar IAM Role para o Glue** (via Console AWS ou CLI)
   - Role: `GlueServiceRole`
   - Policies: `AWSGlueServiceRole` + `AmazonS3FullAccess`
   - Atualizar `GLUE_IAM_ROLE` no `.env`

3. **Criar o bucket S3 e infraestrutura**
   ```bash
   cp .env.example .env
   # edite .env com suas credenciais
   python infra/setup_aws.py
   ```

4. **Criar Glue Crawlers** (opcional mas recomendado)
   - Um crawler por camada (bronze, silver, gold)
   - Atualiza automaticamente o schema no Glue Catalog
   - Permite queries imediatas no Athena sem definir schema manual

5. **Testar o pipeline completo**
   ```bash
   python data/samples/generate_samples.py   # gera dados de teste
   python pipelines/batch/bronze/ingest_bronze.py
   python pipelines/batch/silver/transform_silver.py
   python pipelines/batch/gold/build_gold.py
   python quality/quality_checks.py
   ```

6. **Verificar dados no Athena**
   - Abrir AWS Console → Athena → Workgroup `alfabetizacao`
   - Executar queries de `docs/athena_queries.sql`

7. **Subir o Airflow e testar o DAG**
   ```bash
   docker-compose up -d
   # acesse http://localhost:8080
   # ative o DAG `pipeline_alfabetizacao`
   # clique em "Trigger DAG" para executar manualmente
   ```

---

### Quando tiver conta GitHub configurada

1. **Criar o repositório remoto**
   - Acesse github.com → New repository
   - Nome: `tech-challenge-fase2`
   - Visibilidade: Private (recomendado durante desenvolvimento)
   - NÃO inicialize com README (já temos um)

2. **Conectar o repositório local ao remoto**
   ```bash
   cd ~/Desktop/tech-challenge-fase2
   git remote add origin https://github.com/SEU_USERNAME/tech-challenge-fase2.git
   git push -u origin main
   git push origin develop
   git push origin feature/bronze-ingestion
   git push origin feature/silver-transformation
   git push origin feature/gold-analytics
   git push origin feature/streaming
   ```

3. **Abrir Pull Requests no GitHub**
   - `feature/bronze-ingestion` → `develop` (com descrição do que faz)
   - `feature/silver-transformation` → `develop`
   - `feature/gold-analytics` → `develop`
   - `feature/streaming` → `develop`
   - Após todos mergeados: `develop` → `main` (PR final)

4. **Configurar proteção de branches** (opcional, mas demonstra boas práticas)
   - Settings → Branches → Add rule para `main`
   - Exigir PR review antes de merge

---

### Melhorias opcionais para nota extra

- [ ] Adicionar fonte externa: Censo Escolar INEP (infraestrutura escolar)
- [ ] Adicionar fonte externa: Atlas do Desenvolvimento Humano (IDH municipal)
- [ ] Criar Glue Job real em vez de rodar o PySpark localmente
- [ ] Adicionar CloudWatch Alarms para falhas no pipeline
- [ ] Criar dashboard no AWS QuickSight ou Power BI conectado ao Athena
- [ ] Adicionar notebook Jupyter na pasta `docs/` com análise exploratória dos dados Gold
- [ ] Escrever seção de ML no README explicando features e modelo preditivo

---

## Ordem de execução resumida (do zero)

```
1. aws configure                          ← configura credenciais AWS
2. cp .env.example .env && edita .env     ← preenche variáveis
3. pip install -r requirements.txt        ← instala dependências
4. python infra/setup_aws.py              ← cria bucket e infra AWS
5. python data/samples/generate_samples.py ← dados de teste (sem GCP)
6. python pipelines/batch/bronze/ingest_bronze.py
7. python pipelines/batch/silver/transform_silver.py
8. python pipelines/batch/gold/build_gold.py
9. python quality/quality_checks.py
10. docker-compose up -d                  ← Airflow em http://localhost:8080
11. git push origin main                  ← sobe para o GitHub
```
