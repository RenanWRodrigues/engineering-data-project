<div align="center">

# 🏗️ Engineering Data Project

**Data Lakehouse de nível produção para análise de e-commerce**

Ingestão incremental de APIs · Medallion Architecture · Star Schema · Power BI DirectQuery

[![Lint](https://github.com/renan-rodrigues/engineering-data-project/actions/workflows/lint.yml/badge.svg)](https://github.com/renan-rodrigues/engineering-data-project/actions/workflows/lint.yml)
[![Tests](https://github.com/renan-rodrigues/engineering-data-project/actions/workflows/tests.yml/badge.svg)](https://github.com/renan-rodrigues/engineering-data-project/actions/workflows/tests.yml)
[![Build](https://github.com/renan-rodrigues/engineering-data-project/actions/workflows/build.yml/badge.svg)](https://github.com/renan-rodrigues/engineering-data-project/actions/workflows/build.yml)
[![Coverage](https://img.shields.io/badge/coverage-%E2%89%A580%25-brightgreen)](#testes)
[![Python](https://img.shields.io/badge/python-3.12+-3776AB?logo=python&logoColor=white)](https://python.org)
[![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apache-spark&logoColor=white)](https://spark.apache.org)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD8)](https://delta.io)
[![Databricks](https://img.shields.io/badge/Databricks-14.3%20LTS-FF3621?logo=databricks&logoColor=white)](https://databricks.com)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![MyPy](https://img.shields.io/badge/mypy-strict-blue)](https://mypy-lang.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

</div>

---

## Visão Geral

Este projeto demonstra **Engenharia de Dados de nível produção**, cobrindo o ciclo de vida completo de uma plataforma de dados moderna para um negócio fictício de e-commerce. Desenvolvido como portfólio profissional, apresenta as melhores práticas do setor nas etapas de ingestão, transformação, qualidade, modelagem e entrega de dados.

**O que este projeto abrange:**

- **Ingestão incremental e idempotente** de 3 APIs REST públicas em uma Raw Layer particionada
- **Medallion Architecture** (Raw → Bronze → Silver → Gold) com gates rígidos de promoção entre camadas
- **Enforcement de Qualidade de Dados** que bloqueia a promoção entre camadas em falhas críticas de regras
- **Galaxy Schema (Kimball Bus)** com dimensões SCD Type 2 para rastreamento histórico completo
- **Automação de CI/CD** com lint, verificação de tipos, cobertura de testes e quality gates de build a cada push
- **Power BI DirectQuery** conectado exclusivamente à Gold Layer — nenhuma transformação de dados na ferramenta de BI

---

## Sumário

- [Arquitetura](#arquitetura)
- [Capturas de Tela](#capturas-de-tela)
- [Funcionalidades](#funcionalidades)
- [Fontes de Dados](#fontes-de-dados)
- [Modelo de Dados](#modelo-de-dados)
- [Estrutura do Projeto](#estrutura-do-projeto)
- [Primeiros Passos](#primeiros-passos)
- [Como Executar](#como-executar)
- [Configuração do Databricks](#configuração-do-databricks)
- [Configuração do Power BI](#configuração-do-power-bi)
- [Pipeline de CI/CD](#pipeline-de-cicd)
- [Roadmap](#roadmap)
- [Contribuição](#contribuição)
- [Licença](#licença)

---

## Arquitetura

A plataforma segue a **Medallion Architecture**, onde os dados são progressivamente refinados em quatro camadas distintas. Cada transição aplica contratos de dados rígidos e é totalmente idempotente — re-execuções produzem resultados idênticos.

```mermaid
flowchart LR
    subgraph Sources["🌐 Sources"]
        direction TB
        FS["FakeStore API\nProducts · Carts"]
        DJ["DummyJSON API\nUsers · Comments"]
        ES["Escuelajs API\nCategories"]
    end

    subgraph Raw["📂 Raw Layer\nNDJSON · Partitioned by ingestion_date"]
        R["*.ndjson\ningestion_date=YYYY-MM-DD/\n{source}/{domain}/"]
    end

    subgraph Bronze["🥉 Bronze Layer\nDelta Lake · Schema-enforced · Hash-deduped"]
        B["bronze.products\nbronze.customers\nbronze.orders\nbronze.payments"]
    end

    subgraph Silver["🥈 Silver Layer\nDelta Lake · Cleaned · DQ-gated"]
        S["silver.products\nsilver.customers\nsilver.orders\nsilver.payments"]
    end

    subgraph Gold["🥇 Gold Layer\nDelta Lake · Star Schema"]
        direction TB
        DIM["dim_customer SCD2\ndim_product SCD2\ndim_category · dim_date"]
        FACT["fact_orders\nfact_order_items"]
        AGG["agg_revenue_daily"]
    end

    subgraph BI["📊 Consumption"]
        P["Power BI\nDirectQuery"]
    end

    Sources -->|"extract &\nload"| Raw
    Raw -->|"schema map\n+ row hash"| Bronze
    Bronze -->|"clean + dedupe\n+ DQ gates"| Silver
    Silver -->|"surrogate keys\n+ SCD2"| Gold
    Gold -->|"DirectQuery"| BI
```

| Camada     | Responsabilidade                                          | Condição de Bloqueio                                    |
| ---------- | --------------------------------------------------------- | ------------------------------------------------------- |
| **Raw**    | Persistir respostas da API exatamente como recebidas      | Nenhuma — registrar tudo                                |
| **Bronze** | Mapear campos, converter tipos, calcular hash SHA-256     | Falha na validação de schema                            |
| **Silver** | Limpar nulos, deduplicar, aplicar regras de Qualidade de Dados | Regra CRITICAL de DQ excede o threshold            |
| **Gold**   | Construir Star Schema com surrogate keys e SCD2           | Somente registros válidos do Silver (`_is_valid = true`) |

Para o detalhamento arquitetural completo, consulte [`docs/architecture/medallion.md`](docs/architecture/medallion.md).

---

## Capturas de Tela

> As Capturas de Tela serão adicionadas após a conexão dos dashboards do Power BI à Gold Layer do Databricks.
> Consulte [`dashboards/power_bi/`](dashboards/power_bi/) para os arquivos `.pbix`.

| Visualização                   | Descrição                                                                         |
| ------------------------------ | --------------------------------------------------------------------------------- |
| 📸 _Visão Geral de Vendas_     | Tendências de receita, contagem de pedidos e ticket médio ao longo do tempo       |
| 📸 _Segmentação de Clientes_   | Distribuição de LTV, curvas de retenção por coorte, detalhamento por segmento     |
| 📸 _Performance de Produtos_   | Top produtos por receita, heatmap por categoria, rating vs. volume de vendas      |
| 📸 _Relatório de Qualidade de Dados_ | Taxas de aprovação/reprovação de regras de DQ por domínio, registros bloqueados por camada |

---

## Funcionalidades

### Ingestão

- Cliente HTTP assíncrono (`httpx`) com retry de backoff exponencial (`tenacity`) para falhas transientes
- Execuções idempotentes via batch IDs e caminhos de arquivo particionados por data
- Modelos Pydantic validam cada resposta de API antes da escrita em disco
- Degradação controlada — a falha em um domínio não bloqueia os demais

### Bronze Layer

- Schemas PySpark explícitos — nunca inferência de schema em produção
- Hashing SHA-256 por linha detecta alterações sem varreduras completas de tabela
- Colunas de metadados em cada registro: `_row_hash`, `_batch_id`, `_bronze_ingested_at`, `_source`
- `MERGE INTO` para upserts — nunca sobrescritas cegas

### Silver Layer

- Tratamento de nulos, remoção de espaços e padronização de formato por domínio
- Deduplicação por chave natural, mantendo o registro mais recente pelo timestamp de ingestão
- Gates de Qualidade de Dados: falhas CRITICAL bloqueiam a promoção; falhas WARNING são sinalizadas e passam
- Colunas de saída: `_is_valid`, `_dq_flags`, `_silver_processed_at`

### Gold Layer

- Galaxy Schema (Kimball Bus com dois fatos): `fact_orders` na granularidade do pedido, `fact_order_items` na granularidade da linha de item
- SCD Type 2 para `dim_customer` e `dim_product` — rastreamento histórico completo de atributos
- Surrogate keys determinísticas via `ABS(XXHASH64(...))` — re-execuções idempotentes com chaves idênticas
- Membro desconhecido (`SK = -1`) evita perda de dados quando chaves estrangeiras não podem ser resolvidas
- `agg_revenue_daily` pré-agregada para DirectQuery de alta performance sem pressão de varredura

### Infraestrutura

- Delta Lake MERGE para todos os upserts — OPTIMIZE e ZORDER após cargas em lote
- VACUUM com retenção mínima de 7 dias para arquivos
- Databricks Workflows definidos como Infraestrutura como Código em `infra/databricks/workflows/`
- Sem secrets hardcoded — todos os valores sensíveis via Databricks Secret Scope

---

## Fontes de Dados

Todas as fontes são **APIs REST públicas e gratuitas** — sem autenticação ou cadastro necessários.

| Fonte                                     | URL Base                  | Domínios                 | Registros Aproximados      |
| ----------------------------------------- | ------------------------- | ------------------------ | -------------------------- |
| [FakeStore API](https://fakestoreapi.com) | `fakestoreapi.com`        | Products, Orders (carts) | 20 produtos, 20 carrinhos  |
| [DummyJSON](https://dummyjson.com)        | `dummyjson.com`           | Users, Comments          | 100 usuários, 150 comentários |
| [Escuelajs](https://api.escuelajs.co)     | `api.escuelajs.co/api/v1` | Categories               | 5 categorias               |

---

## Modelo de Dados

A Gold Layer implementa um **Galaxy Schema** — duas Tabelas Fato em granularidades distintas compartilhando um conjunto comum de dimensões.

```mermaid
erDiagram
    FACT_ORDERS {
        bigint order_sk PK
        bigint order_id UK
        bigint customer_sk FK
        int order_date_sk FK
        decimal subtotal
        decimal discount_amount
        decimal total_amount
        int total_products
        int total_quantity
    }

    FACT_ORDER_ITEMS {
        bigint item_sk PK
        bigint order_sk FK
        bigint product_sk FK
        int quantity
        decimal unit_price
        decimal total_price
    }

    DIM_CUSTOMER {
        bigint customer_sk PK
        bigint customer_id
        string full_name
        string email
        string city
        boolean _is_current
        timestamp _valid_from
        timestamp _valid_to
    }

    DIM_PRODUCT {
        bigint product_sk PK
        bigint product_id
        string title
        decimal price
        bigint category_sk FK
        boolean _is_current
        timestamp _valid_from
        timestamp _valid_to
    }

    DIM_DATE {
        int date_sk PK
        date full_date
        int year
        int month
        int day
        string month_name
        string day_of_week
        boolean is_weekend
    }

    DIM_CATEGORY {
        bigint category_sk PK
        bigint category_id
        string name
    }

    AGG_REVENUE_DAILY {
        int date_sk FK
        decimal total_revenue
        int order_count
        decimal avg_order_value
        decimal total_discount
    }

    FACT_ORDERS ||--o{ FACT_ORDER_ITEMS : "contains"
    FACT_ORDERS }o--|| DIM_CUSTOMER : "placed by"
    FACT_ORDERS }o--|| DIM_DATE : "ordered on"
    FACT_ORDER_ITEMS }o--|| DIM_PRODUCT : "for product"
    DIM_PRODUCT }o--|| DIM_CATEGORY : "belongs to"
    AGG_REVENUE_DAILY }o--|| DIM_DATE : "aggregated on"
```

**Decisões de design:**

- Duas Tabelas Fato evitam erros de fan-out ao consultar itens de linha junto com totais de pedidos
- SCD Type 2 em `dim_customer` e `dim_product` captura os atributos exatos no momento do pedido
- O inteiro `date_sk = YYYYMMDD` é determinístico e elimina joins de lookup de data no DAX
- Justificativa completa: [`docs/adr/ADR-001-gold-star-schema.md`](docs/adr/ADR-001-gold-star-schema.md)

---

## Estrutura do Projeto

```
.
├── src/
│   ├── ingestion/              # Raw Layer — conectores de API, extratores, loaders
│   │   ├── connectors/         # BaseConnector, FakeStoreConnector, DummyJsonConnector, EscuelajsConnector
│   │   ├── extractors/         # ProductsExtractor, UsersExtractor, CartsExtractor, ...
│   │   ├── loaders/            # RawLoader — escreve NDJSON em raw_layer_path
│   │   ├── pipeline.py         # IngestionPipeline — orquestra todos os extratores
│   │   └── types.py            # ExtractionResult, LoadResult, PipelineResult
│   │
│   ├── bronze/                 # Raw → Bronze (mapeamento de schema + hash por linha)
│   │   ├── base.py             # BronzeTransformer ABC
│   │   ├── job.py              # BronzeJob — orquestra um domínio
│   │   └── {domain}/           # transformer.py por domínio (products, customers, orders, payments)
│   │
│   ├── silver/                 # Bronze → Silver (limpeza + dedup + DQ)
│   │   ├── base.py             # SilverTransformer ABC
│   │   ├── job.py              # SilverJob — orquestra um domínio
│   │   └── {domain}/           # transformer.py por domínio
│   │
│   ├── gold/                   # Silver → Gold (Star Schema)
│   │   ├── base.py             # GoldTransformer ABC
│   │   ├── job.py              # GoldJob — constrói todas as tabelas em ordem de dependência
│   │   ├── dimensions/         # DimDate, DimCustomer (SCD2), DimProduct (SCD2), DimCategory
│   │   ├── facts/              # FactOrders, FactOrderItems
│   │   └── aggregations/       # AggRevenueDaily
│   │
│   ├── models/                 # Schemas Pydantic por camada (contratos de dados)
│   │   └── raw/                # RawProduct, RawUser, RawCart, RawComment, RawCategory
│   │
│   └── shared/                 # Infraestrutura transversal (sem lógica de negócio)
│       ├── config/             # Settings — Pydantic BaseSettings, carrega do .env
│       ├── spark/              # create_spark_session() com extensões do Delta Lake
│       ├── delta/              # DeltaRepository — upsert, SCD2, optimize, vacuum
│       ├── logging/            # configure_logging() — JSON estruturado via structlog
│       └── quality/            # DQChecker, DQRule, DQResult, SchemaValidator, DQReport
│
├── tests/
│   ├── unit/                   # Python puro, sem Spark, sem I/O — rápidos, muitos
│   │   ├── ingestion/          # Lógica de retry de conectores, extratores, loaders
│   │   └── shared/quality/     # Definições de regras de DQ, validação de schema, relatório
│   ├── integration/            # Spark local[*], Delta em tmp_path — médios
│   │   ├── bronze/             # BronzeTransformer + validação de schema
│   │   ├── silver/             # SilverTransformer + dedup + gates de DQ
│   │   ├── gold/               # Construção do Star Schema, lógica SCD2
│   │   └── shared/quality/     # Pipeline completo do DQChecker, integridade referencial
│   ├── e2e/                    # APIs reais + Databricks staging — executar apenas antes de merge
│   └── fixtures/               # Dados de referência estáticos por camada
│
├── sql/
│   └── gold/
│       ├── dimensions/         # DDL: dim_customer.sql, dim_product.sql, dim_date.sql, dim_category.sql
│       ├── facts/              # DDL: fact_orders.sql, fact_order_items.sql
│       └── queries/            # Analíticas: revenue_by_customer_monthly.sql, category_performance.sql
│
├── infra/
│   └── databricks/
│       ├── clusters/           # Configurações de cluster como JSON (IaC)
│       └── workflows/          # Definições de Workflow como JSON (IaC)
│
├── docs/
│   ├── adr/                    # Architecture Decision Records
│   ├── architecture/           # Diagramas e design técnico
│   ├── data_dictionary/        # Schemas de tabelas, descrições, responsáveis, SLAs
│   └── runbooks/               # Procedimentos operacionais
│
├── dashboards/power_bi/        # Arquivos .pbix e configuração de conexão
├── notebooks/                  # Notebooks exploratórios Databricks / Jupyter
├── .github/workflows/          # CI: lint.yml, tests.yml, build.yml | CD: cd-staging.yml, cd-production.yml
└── pyproject.toml              # Metadados do projeto, dependências, ruff, mypy, pytest, configuração de cobertura
```

---

## Primeiros Passos

### Pré-requisitos

| Ferramenta       | Versão                   | Finalidade                              |
| ---------------- | ------------------------ | --------------------------------------- |
| Python           | 3.12+                    | Runtime                                 |
| Java             | 17 (Temurin recomendado) | Necessário pelo PySpark                 |
| Git              | Qualquer                 | Controle de versão                      |
| Databricks CLI   | Mais recente             | Apenas para implantação em Produção     |
| Power BI Desktop | Mais recente             | Apenas para desenvolvimento de dashboards |

### Instalação

**1. Clone o repositório**

```bash
git clone https://github.com/renan-rodrigues/engineering-data-project.git
cd engineering-data-project
```

**2. Crie e ative o ambiente virtual**

```bash
python -m venv .venv

# macOS / Linux
source .venv/bin/activate

# Windows (PowerShell)
.venv\Scripts\Activate.ps1
```

**3. Instale as dependências**

```bash
# Setup completo local — núcleo + PySpark + toolchain de desenvolvimento
pip install -e ".[spark,dev]"

# Apenas núcleo (sem Spark — para testes unitários e lint)
pip install -e ".[dev]"
```

**4. Configure as variáveis de ambiente**

```bash
cp .env.example .env
# Revise o .env — todos os valores padrão funcionam para desenvolvimento local
```

---

## Como Executar

### Passo 1 — Ingestão das APIs para a Raw Layer

Extrai dados das APIs FakeStore, DummyJSON e Escuelajs e escreve arquivos NDJSON particionados em `data/raw/`:

```bash
python -m ingestion.pipeline
```

Estrutura de saída:

```
data/raw/
└── ingestion_date=2026-06-28/
    ├── fakestoreapi/products/batch_<uuid>.ndjson
    ├── fakestoreapi/carts/batch_<uuid>.ndjson
    ├── dummyjson/users/batch_<uuid>.ndjson
    └── escuelajs/categories/batch_<uuid>.ndjson
```

### Passo 2 — Transformar Raw → Bronze

Mapeia campos brutos para o schema canônico, calcula hashes por linha e escreve Delta Tables:

```bash
python -m bronze.job
```

### Passo 3 — Transformar Bronze → Silver

Limpa registros, deduplica por chave natural e aplica regras de Qualidade de Dados:

```bash
python -m silver.job
```

Caso alguma regra CRITICAL de DQ exceda o threshold de falha, a promoção é bloqueada e o job encerra com código não-zero — sem escritas parciais.

### Passo 4 — Construir a Gold Layer (Star Schema)

Constrói dimensões, fatos e agregações em ordem de dependência:

```bash
python -m gold.job
```

Ordem de execução: `dim_date` → `dim_category` → `dim_customer` → `dim_product` → `fact_orders` → `fact_order_items` → `agg_revenue_daily`.

### Executar o pipeline completo de ponta a ponta

```bash
python -m ingestion.pipeline && \
python -m bronze.job && \
python -m silver.job && \
python -m gold.job
```

---

## Testes

O projeto segue a **pirâmide de testes** — muitos testes unitários rápidos, menos testes de integração e E2E mínimos.

```bash
# Testes unitários — Python puro, sem Spark, ~segundos
pytest tests/unit/ -m unit

# Testes unitários com relatório de cobertura HTML
pytest tests/unit/ -m unit --cov=src --cov-report=html
open htmlcov/index.html

# Testes de integração — Spark local, Delta em tmp_path, ~minutos
pytest tests/integration/ -m integration

# Todos os testes de CI
pytest tests/ -m "unit or integration" --cov=src --cov-fail-under=80

# Testes E2E — APIs reais, executar apenas antes de merge para main
pytest tests/e2e/ -m e2e
```

O threshold de cobertura é de **80%** — o CI bloqueia o merge se cair abaixo disso.

### Lint e verificação de tipos

```bash
# Lint e estilo
ruff check src/ tests/
ruff format src/ tests/

# Verificação de tipos estática (modo strict)
mypy src/ --strict
```

---

## Configuração do Databricks

O Databricks é o **ambiente de execução em Produção**. O projeto tem como alvo o **Databricks Runtime 14.3 LTS** no Databricks Free Edition com Unity Catalog.

### Visão Geral Rápida

```
Databricks Workspace
├── Git Integration  → este repositório GitHub (implantação automática no push para main)
├── Secret Scope     → todos os valores sensíveis (tokens, paths, hosts)
├── Job Clusters     → criados por execução de pipeline, destruídos ao término
└── Workflows        → definidos em infra/databricks/workflows/ (IaC)
```

### Implantar Workflows

```bash
# Instalar o Databricks CLI
pip install databricks-cli

# Autenticar
databricks configure --token

# Implantar todos os workflows
databricks bundle deploy
```

Para o guia passo a passo completo — criação do workspace, configuração do Unity Catalog, Secret Scope e ajuste de cluster — consulte:

**[`docs/runbooks/databricks-setup.md`](docs/runbooks/databricks-setup.md)**

---

## Configuração do Power BI

O Power BI conecta **exclusivamente à Gold Layer** via DirectQuery. Nenhum dado é importado, nenhuma transformação ocorre no Power Query — toda a lógica reside no pipeline.

### Visão Geral Rápida

1. Abra o **Power BI Desktop**
2. Obter Dados → **Databricks** → insira a URL do workspace e o token
3. Selecione as tabelas `catalog.gold.*` → modo **DirectQuery**
4. Abra `dashboards/power_bi/engineering_data_project.pbix`
5. Atualize as credenciais da fonte de dados e publique no Power BI Service

### String de Conexão

```
Server:   <workspace-url>.azuredatabricks.net
HTTP Path: /sql/1.0/warehouses/<sql-warehouse-id>
Catalog:  main
Schema:   gold
```

Para o guia completo incluindo otimização de DirectQuery, medidas DAX e agendamento de atualização no Power BI Service, consulte:

**[`docs/runbooks/power-bi-setup.md`](docs/runbooks/power-bi-setup.md)**

---

## Pipeline de CI/CD

Três workflows independentes são executados em paralelo a cada push e pull request. Os três precisam passar antes de realizar o merge para `main`.

```mermaid
flowchart TD
    trigger["Push / Pull Request"]

    trigger --> lint["lint.yml"]
    trigger --> tests["tests.yml"]
    trigger --> build["build.yml"]

    subgraph lintW["Lint Workflow"]
        ruff["ruff check\n+ ruff format --check"]
        mypy["mypy src/ --strict"]
    end

    subgraph testsW["Tests Workflow"]
        unit["Unit Tests\ncoverage ≥ 80%"]
        integration["Integration Tests\nPySpark local[*]"]
    end

    subgraph buildW["Build Workflow"]
        hatch["python -m build\nwheel + sdist"]
    end

    lint --> lintW
    tests --> testsW
    build --> buildW

    ruff --> gate{{"All gates\npassing?"}}
    mypy --> gate
    unit --> gate
    integration --> gate
    hatch --> gate

    gate -->|"✅ Yes"| merge["Merge to main"]
    gate -->|"❌ No"| block["Merge blocked"]

    merge --> staging["cd-staging.yml\nDeploy + E2E Tests"]
    staging --> tag["Semantic version tag\nv*.*.*"]
    tag --> prod["cd-production.yml\nDeploy to Production"]
```

| Workflow            | Gatilho                                | Duração Estimada |
| ------------------- | -------------------------------------- | ---------------- |
| `lint.yml`          | A cada push, a cada PR                 | ~2 min           |
| `tests.yml`         | A cada push, a cada PR                 | ~5–8 min         |
| `build.yml`         | A cada push, a cada PR, tags de versão | ~1 min           |
| `cd-staging.yml`    | Merge para `main`                      | ~15 min          |
| `cd-production.yml` | Tag no formato `v*.*.*`                | ~20 min          |

---

## Roadmap

### v0.1.0 — Fundação ✅

- [x] Medallion Architecture (Raw → Bronze → Silver → Gold)
- [x] Ingestão incremental de 3 APIs públicas com retry e idempotência
- [x] Framework de Qualidade de Dados com gates de bloqueio CRITICAL
- [x] Galaxy Schema (Kimball Bus) com dimensões SCD Type 2
- [x] CI/CD: lint, verificação de tipos, gate de cobertura de testes e build
- [x] Databricks Workflows como Infraestrutura como Código

### v0.2.0 — Domínio de Pagamentos

- [ ] `fact_payments` na granularidade de transação de pagamento
- [ ] Dimensão `dim_payment_method`
- [ ] Reconciliação de receita entre `fact_orders` e `fact_payments`
- [ ] Regras de DQ: valor do pagamento corresponde ao total do pedido, sem pagamentos órfãos

### v0.3.0 — Observabilidade

- [ ] Logging estruturado para o workspace do Databricks Log Analytics
- [ ] Alertas de SLA de frescor dos dados via Databricks Alerts
- [ ] Tabela `agg_pipeline_run_log` para histórico de saúde do pipeline
- [ ] Rastreamento de lineage com Unity Catalog

### v0.4.0 — Streaming

- [ ] Conector Kafka para eventos de pedidos em tempo real
- [ ] Pipeline de Structured Streaming com Delta Lake
- [ ] View materializada `agg_revenue_hourly` quase em tempo real

### v0.5.0 — ML Feature Store

- [ ] Tabela de features para predição de churn de clientes
- [ ] Features de recomendação de produtos (co-ocorrência de compras)
- [ ] Integração com Databricks Feature Store
- [ ] Serving de modelos via endpoint do Databricks Model Serving

---

## Contribuição

Contribuições são bem-vindas. Por favor, siga as convenções do projeto:

**Nomenclatura de branches**

```
feature/short-description
fix/what-is-fixed
refactor/what-changed
test/what-is-tested
ci/what-changed-in-pipeline
```

**Mensagens de commit** — [Conventional Commits](https://www.conventionalcommits.org/)

```
feat(orders): add incremental extraction with watermark
fix(silver): correct null handling in customer email validation
refactor(shared): extract SparkSession factory to dedicated module
test(bronze): add integration tests for orders transformer
ci: add coverage threshold gate at 80%
docs: add ADR-002 for streaming architecture decision
```

**Antes de abrir um PR**

```bash
ruff check src/ tests/ && ruff format src/ tests/ && mypy src/ --strict
pytest tests/unit/ -m unit --cov=src --cov-fail-under=80
pytest tests/integration/ -m integration
```

Todas as verificações de CI devem passar. A cobertura deve permanecer em 80% ou acima. Novo código Spark requer testes de integração. Todas as assinaturas de função devem ser totalmente tipadas.

Consulte [`CLAUDE.md`](CLAUDE.md) para os padrões completos de código, padrões arquiteturais e convenções de ferramentas.

---

## Licença

Distribuído sob a **MIT License**. Consulte [`LICENSE`](LICENSE) para o texto completo.

---

<div align="center">

Desenvolvido por [Renan Rodrigues](https://github.com/renan-rodrigues) · Portfólio de Engenharia de Dados

_Python 3.12 · PySpark 3.5 · Delta Lake 3.2 · Databricks 14.3 LTS_

</div>
# engineering-data-project
# engineering-data-project
