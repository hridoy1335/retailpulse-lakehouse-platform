<div align="center">

# 🛒 RetailPulse Lakehouse Platform

### An end-to-end retail data engineering platform — raw relational and event-streaming sources refined into a governed Kimball star schema, deployed through DEV → QA → PROD

**Batch + Streaming Ingestion** &nbsp;·&nbsp; **Medallion Architecture** &nbsp;·&nbsp; **Kimball Star Schema** &nbsp;·&nbsp; **Unity Catalog Governance**

<br>

<p>
  <img src="https://img.shields.io/badge/Platform-Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white" alt="Databricks" />
  <img src="https://img.shields.io/badge/Architecture-Medallion-6A5ACD?style=flat-square" alt="Medallion Architecture" />
  <img src="https://img.shields.io/badge/Storage-Delta%20Lake-2E86C1?style=flat-square" alt="Delta Lake" />
  <img src="https://img.shields.io/badge/Governance-Unity%20Catalog-00A3E0?style=flat-square" alt="Unity Catalog" />
  <img src="https://img.shields.io/badge/Pipelines-Lakeflow-0EA5E9?style=flat-square" alt="Lakeflow" />
  <img src="https://img.shields.io/badge/Streaming-Apache%20Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white" alt="Apache Kafka" />
  <img src="https://img.shields.io/badge/CI%2FCD-GitHub%20Actions-2088FF?style=flat-square&logo=githubactions&logoColor=white" alt="GitHub Actions" />
  <img src="https://img.shields.io/badge/IaC-Databricks%20Asset%20Bundles-FF3621?style=flat-square" alt="Databricks Asset Bundles" />
</p>

<p>
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.12" />
  <img src="https://img.shields.io/badge/Engine-PySpark%20%2B%20SQL-E25A1C?style=flat-square&logo=apachespark&logoColor=white" alt="PySpark + SQL" />
  <img src="https://img.shields.io/badge/Relational-Neon%20PostgreSQL-4169E1?style=flat-square&logo=postgresql&logoColor=white" alt="Neon PostgreSQL" />
  <img src="https://img.shields.io/badge/Events-Confluent%20Cloud-0033CC?style=flat-square&logo=confluent&logoColor=white" alt="Confluent Cloud" />
  <img src="https://img.shields.io/badge/Serialization-Avro%20%2B%20Schema%20Registry-8A2BE2?style=flat-square" alt="Avro + Schema Registry" />
  <img src="https://img.shields.io/badge/Analytics-AI%2FBI%20Dashboards-FF3621?style=flat-square" alt="AI/BI Dashboards" />
</p>

<br>

<h4>Platform in numbers</h4>

<p>
  <img src="https://img.shields.io/badge/Sources-Neon%20Postgres%20%2B%20Confluent-2563EB?style=for-the-badge" alt="Sources" />
  <img src="https://img.shields.io/badge/Streaming-4%20Kafka%20topics-231F20?style=for-the-badge" alt="4 Kafka topics" />
  <img src="https://img.shields.io/badge/%F0%9F%A5%89%20Bronze-10%20raw%20Delta%20tables-B45309?style=for-the-badge" alt="Bronze" />
  <img src="https://img.shields.io/badge/%F0%9F%A5%88%20Silver-13%20curated%20%2B%202%20quarantine-64748B?style=for-the-badge" alt="Silver" />
  <img src="https://img.shields.io/badge/%F0%9F%A5%87%20Gold-5%20dims%20%2B%208%20facts-D97706?style=for-the-badge" alt="Gold" />
  <img src="https://img.shields.io/badge/Environments-DEV%20%2F%20QA%20%2F%20PROD-7C3AED?style=for-the-badge" alt="Environments" />
  <img src="https://img.shields.io/badge/Dashboard-5%20analytics%20pages-16A34A?style=for-the-badge" alt="Dashboard" />
</p>

<p>
  <img src="docs/animations/retailpulse_flow.svg" alt="RetailPulse animated data flow — Neon PostgreSQL and Confluent Kafka streaming through Bronze, Silver, and Gold into the AI/BI dashboard" width="980" />
</p>

<br>

[Repository](https://github.com/hridoy1335/retailpulse-lakehouse-platform) ·
[Issues](https://github.com/hridoy1335/retailpulse-lakehouse-platform/issues) ·
[Architecture](#-architecture-at-a-glance) ·
[Dashboard](#-analytics-dashboard) ·
[CI/CD](#-cicd-and-infrastructure-as-code)

</div>

---

## 📚 Table of Contents

- [🚀 Project Overview](#-project-overview)
- [🎯 Business and Engineering Goals](#-business-and-engineering-goals)
- [🏗️ Architecture at a Glance](#-architecture-at-a-glance)
- [🧰 Technology Stack](#-technology-stack)
- [🗄️ Source Systems](#-source-systems)
- [🌍 Multi-Environment Strategy](#-multi-environment-strategy)
- [🏅 Medallion Data Architecture](#-medallion-data-architecture)
  - [🥉 Bronze Layer](#-1-bronze--raw-data-ingestion)
  - [🥈 Silver Layer](#-2-silver--standardization-and-data-quality)
  - [🥇 Gold Layer](#-3-gold--analytics-ready-star-schema)
- [🧩 Gold Dimensional Model](#-gold-dimensional-model)
- [🛡️ Data Quality and Operational Metadata](#-data-quality-and-operational-metadata)
- [⏱️ Orchestration and Scheduling](#-orchestration-and-scheduling)
- [🔄 CI/CD and Infrastructure as Code](#-cicd-and-infrastructure-as-code)
- [📊 Analytics Dashboard](#-analytics-dashboard)
- [📁 Repository Structure](#-repository-structure)
- [🔐 Security and Configuration](#-security-and-configuration)
- [📦 Deployment Guide](#-deployment-guide)
- [✅ Validation and Operational Checks](#-validation-and-operational-checks)
- [🧠 Engineering Decisions](#-engineering-decisions)
- [⚠️ Current Scope and Limitations](#-current-scope-and-limitations)
- [🏆 Project Outcomes](#-project-outcomes)
- [👤 Author](#-author)

---

## 🚀 Project Overview

**RetailPulse** is a portfolio-scale, end-to-end retail lakehouse platform that combines historical relational data with event-streaming data and turns them into analytics-ready data products.

The platform uses **Neon PostgreSQL** as the relational source for the Olist Brazilian e-commerce dataset and **Confluent Cloud Kafka** for retail event streams. Databricks processes both source types through a Medallion Architecture:

- **Bronze** preserves source-aligned data and ingestion lineage.
- **Silver** standardizes data, decodes Kafka events, applies quality rules, and isolates rejected records.
- **Gold** publishes a Kimball-style dimensional model for reporting and analysis.

The platform is deployed independently to three Databricks workspaces using **Databricks Asset Bundles (DAB)** and **GitHub Actions**. Each environment has its own Unity Catalog catalog, secret scope, service principal, and data-sampling configuration.

> **Project objective:** demonstrate practical data engineering skills across relational ingestion, Kafka streaming, Delta Lake, Lakeflow pipelines, data quality, dimensional modeling, operational observability, dashboards, and controlled multi-environment delivery.

### 📈 Platform at a Glance

| 🗄️ Sources | 🥉 Bronze | 🥈 Silver | 🥇 Gold | 🌍 Delivery |
|:---:|:---:|:---:|:---:|:---:|
| 9 Neon tables<br>+ 4 Kafka topics | 10 raw<br>Delta tables | 13 curated datasets<br>+ 2 quarantine | 5 dimensions<br>+ 8 facts | 3 workspaces<br>DEV → QA → PROD |

### 🧭 What This Project Demonstrates

| Competency | Evidence in RetailPulse |
|---|---|
| Multi-source ingestion | Scheduled JDBC extraction from Neon PostgreSQL + Lakeflow-managed Kafka streaming table |
| Batch + streaming unification | One declarative pipeline combining Materialized Views and Streaming Tables |
| Data quality engineering | Layered expectations, centralized quarantine datasets, run-level audit metadata |
| Dimensional modeling (Kimball) | Conformed dimensions, explicit fact grains, deterministic surrogate keys |
| Data governance | Unity Catalog per environment, secret scopes, service-principal CI authentication |
| CI/CD & Infrastructure as Code | Databricks Asset Bundles deployed by GitHub Actions to three targets |
| Observability | Ingestion watermarks, run audit, live Gold dataset registry |
| Analytics delivery | Version-controlled AI/BI dashboard with five reporting pages |

## 🎯 Business and Engineering Goals

| Area | Goal | Implementation |
|---|---|---|
| Data integration | Combine historical retail data and event streams | Neon PostgreSQL + Confluent Kafka |
| Ingestion | Support scheduled relational ingestion and event streaming | Databricks Jobs + Lakeflow pipeline |
| Storage | Preserve raw data and create progressively refined datasets | Delta Lake Bronze, Silver, and Gold |
| Data quality | Detect invalid records without losing the reason for rejection | Lakeflow expectations + quarantine datasets |
| Analytics | Create reusable business entities and facts | Five dimensions and eight fact tables |
| Operations | Track ingestion runs, watermarks, quarantine, and Gold profiles | Unity Catalog `ops` schema |
| Deployment | Promote the same code through isolated environments | DAB + GitHub Actions |
| Cost awareness | Demonstrate an environment-aware design on constrained compute | Deterministic 10% / 30% / 100% sampling |

## 🏗️ Architecture at a Glance

The platform keeps historical relational ingestion and Kafka event ingestion as separate source paths, then brings them together in the same lakehouse pipeline for Silver and Gold processing.

```mermaid
flowchart LR
    classDef source fill:#2563eb,stroke:#1e3a8a,stroke-width:2px,color:#ffffff
    classDef ingest fill:#7c3aed,stroke:#4c1d95,stroke-width:2px,color:#ffffff
    classDef bronze fill:#b45309,stroke:#7c2d12,stroke-width:2px,color:#ffffff
    classDef silver fill:#9ca3af,stroke:#4b5563,stroke-width:2px,color:#111827
    classDef gold fill:#fbbf24,stroke:#92400e,stroke-width:2px,color:#111827

    subgraph SOURCES[Source Systems]
        PG[(Neon PostgreSQL\nOlist relational data)]
        K[(Confluent Cloud\nKafka + Schema Registry)]
    end

    subgraph INGEST[Ingestion]
        NJ[Scheduled Neon\nBronze Ingestion Job]
        KP[Lakeflow Kafka\nBronze Streaming Table]
    end

    subgraph BRONZE[Bronze - Raw Delta]
        NB[(9 PostgreSQL\nBronze tables)]
        KB[(kafka_events\nraw Kafka records)]
    end

    subgraph SILVER[Silver - Refined Delta]
        NS[(9 Neon\nMaterialized Views)]
        KS[(4 Kafka\nStreaming Tables)]
        Q[(2 Quarantine\ndatasets)]
    end

    subgraph GOLD[Gold - Analytics Data Products]
        D[(5 Dimensions)]
        F[(8 Fact tables)]
        R[(gold_dataset_registry)]
    end

    PG --> NJ --> NB
    K --> KP --> KB
    NB --> NS
    KB --> KS
    NS --> Q
    KS --> Q
    NS --> D
    NS --> F
    KS --> F
    D --> F
    D --> R
    F --> R

    class PG,K source
    class NJ,KP ingest
    class NB,KB bronze
    class NS,KS,Q silver
    class D,F,R gold
    style SOURCES fill:#eff6ff,stroke:#2563eb,stroke-width:2px
    style INGEST fill:#f5f3ff,stroke:#7c3aed,stroke-width:2px
    style BRONZE fill:#fff7ed,stroke:#b45309,stroke-width:2px
    style SILVER fill:#f9fafb,stroke:#9ca3af,stroke-width:2px
    style GOLD fill:#fffbeb,stroke:#f59e0b,stroke-width:2px
```

### 🔁 End-to-end processing flow

1. Relational source rows are read from Neon PostgreSQL by the scheduled ingestion job.
2. Kafka records are consumed from four Confluent topics; the Bronze layer retains their raw key/value bytes and source metadata.
3. Silver Neon datasets are implemented as Materialized Views. Silver Kafka datasets are implemented as Streaming Tables and decode the Confluent Avro wire format using Schema Registry schemas.
4. Shared quality rules separate critical failures from warning-level issues. Critical invalid rows are routed to source-specific quarantine datasets.
5. Gold produces five conformed dimensions and eight facts, combining historical Olist business facts with event-driven Kafka facts.
6. The existing Lakeflow refresh Job runs the pipeline and then refreshes the committed Business Intelligence dashboard.
7. DAB and GitHub Actions deploy environment-specific bundle targets using the same version-controlled definitions.

## 🧰 Technology Stack

<p>
  <img src="https://img.shields.io/badge/Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white" alt="Databricks" />
  <img src="https://img.shields.io/badge/Unity%20Catalog-00A3E0?style=flat-square" alt="Unity Catalog" />
  <img src="https://img.shields.io/badge/Delta%20Lake-2E86C1?style=flat-square" alt="Delta Lake" />
  <img src="https://img.shields.io/badge/Spark%20%2F%20PySpark-E25A1C?style=flat-square&logo=apachespark&logoColor=white" alt="Spark / PySpark" />
  <img src="https://img.shields.io/badge/Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white" alt="Kafka" />
  <img src="https://img.shields.io/badge/PostgreSQL-4169E1?style=flat-square&logo=postgresql&logoColor=white" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/Confluent-0033CC?style=flat-square&logo=confluent&logoColor=white" alt="Confluent" />
  <img src="https://img.shields.io/badge/Avro-8A2BE2?style=flat-square" alt="Avro" />
  <img src="https://img.shields.io/badge/GitHub%20Actions-2088FF?style=flat-square&logo=githubactions&logoColor=white" alt="GitHub Actions" />
  <img src="https://img.shields.io/badge/Git-F05032?style=flat-square&logo=git&logoColor=white" alt="Git" />
  <img src="https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python" />
  <img src="https://img.shields.io/badge/SQL-4479A1?style=flat-square" alt="SQL" />
</p>

| Category | Technology | Role in RetailPulse |
|---|---|---|
| Lakehouse platform | Databricks Free Edition workspaces | Compute, orchestration, notebooks, and analytics |
| Data governance | Unity Catalog | Environment-specific catalogs and schemas |
| Storage | Delta Lake | Bronze, Silver, Gold, and Ops datasets |
| Processing | Apache Spark / PySpark | Batch and streaming transformations |
| Pipeline framework | Lakeflow Declarative Pipelines | Materialized Views and Streaming Tables |
| Relational source | Neon PostgreSQL | Olist source tables and incremental ingestion |
| Event streaming | Confluent Cloud Kafka | Four retail event topics |
| Serialization | Apache Avro + Confluent Schema Registry | Versioned Kafka event decoding |
| Analytics | Databricks AI/BI Dashboards | Business reporting and visual analytics |
| Infrastructure as Code | Databricks Asset Bundles | Declarative resources and environment targets |
| CI/CD | GitHub Actions | Validation and DEV → QA → PROD deployment |
| Source control | Git / GitHub | Branch-based change management |

## 🗄️ Source Systems

### 🐘 1. Neon PostgreSQL — historical relational data

The relational source contains nine tables from the [Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), loaded into the Neon `olist` schema.

| Source table | Business content |
|---|---|
| `customers` | Customer account and location identifiers |
| `geolocation` | Postal-prefix coordinates and location attributes |
| `order_items` | Product and seller line items within orders |
| `order_payments` | Payment type, installments, and payment values |
| `order_reviews` | Customer review scores and review dates |
| `orders` | Order lifecycle and purchase/delivery timestamps |
| `products` | Product attributes and source category |
| `sellers` | Seller identifiers and location attributes |
| `category_translation` | Portuguese-to-English product category labels |

Neon is treated as a source system. Databricks reads from it; the lakehouse ingestion process does not update the source records.

### ⚡ 2. Confluent Cloud Kafka — retail event streams

Four versioned topics represent different event domains:

| Topic | Event domain | Silver output | Gold fact |
|---|---|---|---|
| `retailpulse.orders.v1` | Order lifecycle events | `silver.order_events` | `gold.fact_order_events` |
| `retailpulse.inventory.v1` | Inventory movement events | `silver.inventory_events` | `gold.fact_inventory_events` |
| `retailpulse.shipments.v1` | Shipment lifecycle events | `silver.shipment_events` | `gold.fact_shipment_events` |
| `retailpulse.customer_activity.v1` | Customer interaction events | `silver.customer_activity_events` | `gold.fact_customer_activity` |

Kafka payloads use Avro schemas managed through Confluent Schema Registry. The current schema mapping uses schema IDs `100001` through `100004` for the four event subjects.

The Bronze layer stores Kafka values as binary. Deserialization is intentionally performed later in Silver so that the raw event record and its Kafka provenance remain available for investigation. The consumer starts from the configured earliest offsets, uses an environment-specific consumer group, and applies a configurable `maxOffsetsPerTrigger` (currently `5000`) to bound each trigger.

## 🌍 Multi-Environment Strategy

RetailPulse uses three separate Databricks workspaces and Unity Catalog catalogs. The same application code and DAB resource definitions are deployed to each target with environment-specific variables.

| Setting | DEV | QA | PROD |
|---|---|---|---|
| Databricks catalog | `retail_pulse_dev` | `retail_pulse_qa` | `retail_pulse` |
| Environment name | `dev` | `qa` | `prod` |
| Data sample | 10% | 30% | 100% |
| Secret scope | `retailpulse-dev-ingestion` | `retailpulse-qa-ingestion` | `retailpulse-prod-ingestion` |
| Git deployment branch | `develop` | `qa` | `main` |
| DAB mode | Development | Production | Production |

Each catalog contains the same logical schemas:

```text
<environment_catalog>
├── bronze
├── silver
├── gold
└── ops
```

### 🎲 Deterministic sampling

The DEV and QA environments use deterministic sampling to reduce processing volume while preserving repeatable cohorts.

- **Neon:** source rows are selected using stable business-key/order-cohort logic in the ingestion process.
- **Kafka:** a deterministic bucket is calculated from the Kafka record identity (`topic`, `partition`, and `offset`) using `xxhash64` and modulo 100.
- **DEV:** retains buckets from 0 through 9 (10%).
- **QA:** retains buckets from 0 through 29 (30%).
- **PROD:** retains all records (100%).

This approach makes DEV and QA useful for development and testing while PROD receives the complete source population. Sampling is configured through DAB target variables rather than separate code branches.

## 🏅 Medallion Data Architecture

<p align="center">
  <img src="docs/images/medallion_architecture.svg" alt="RetailPulse medallion architecture — Sources, Bronze, Silver, and Gold layers with the Lakeflow pipeline and ops observability" width="900" />
</p>

### 🥉 1. Bronze — raw data ingestion

Bronze is the source-aligned landing layer. It preserves input values and adds ingestion metadata needed for traceability and repeatable processing.

| Source | Bronze dataset | Ingestion pattern |
|---|---|---|
| Neon PostgreSQL | 9 source-aligned tables | Scheduled JDBC extraction and Delta merge |
| Confluent Kafka | `bronze.kafka_events` | Kafka streaming source managed by Lakeflow |

**Neon Bronze outputs**

`customers`, `geolocation`, `order_items`, `order_payments`, `order_reviews`, `orders`, `products`, `sellers`, and `category_translation`.

The ingestion process maintains operational metadata in the `ops` schema:

- `ingestion_table_registry` — source-to-target table configuration, keys, and load strategy.
- `ingestion_watermarks` — progress state for incremental and snapshot-based ingestion.
- `ingestion_run_audit` — execution-level audit and row metrics.
- `sample_membership` — deterministic cohort membership information.

Neon Bronze records include metadata such as `ingest_at`, `ingest_run_id`, `source_system`, and `source_table`. The ingestion process uses configured primary keys to prevent repeated source rows from becoming repeated Bronze records.

**Kafka Bronze design**

`bronze.kafka_events` combines the four Kafka topics in one raw Delta Streaming Table. It retains the binary Kafka key/value, topic, partition, offset, Kafka timestamp, headers, deterministic sample bucket, sample percentage, environment, and ingestion timestamp. Lakeflow manages the streaming checkpoint and offsets; no manual checkpoint path is created in the source code.

### 🥈 2. Silver — standardization and data quality

Silver produces 13 curated datasets: nine Neon Materialized Views and four Kafka Streaming Tables.

| Source | Silver dataset | Lakeflow type |
|---|---|---|
| Neon | `customers` | Materialized View |
| Neon | `products` | Materialized View |
| Neon | `sellers` | Materialized View |
| Neon | `category_translation` | Materialized View |
| Neon | `geolocation` | Materialized View |
| Neon | `orders` | Materialized View |
| Neon | `order_items` | Materialized View |
| Neon | `order_payments` | Materialized View |
| Neon | `order_reviews` | Materialized View |
| Kafka | `order_events` | Streaming Table |
| Kafka | `inventory_events` | Streaming Table |
| Kafka | `shipment_events` | Streaming Table |
| Kafka | `customer_activity_events` | Streaming Table |

Silver transformations include:

- Explicit data types and normalized column values.
- Timestamp parsing while preserving original event-time text where required.
- Shared reusable transformation and quality-rule modules.
- Confluent Avro decoding using the Schema Registry schema ID embedded in the message.
- Source-specific validation for relational and event data.
- Preservation of event and ingestion lineage needed for downstream troubleshooting.

**Quarantine datasets**

Critical invalid records are routed to two centralized Ops datasets:

| Dataset | Lakeflow type | Source |
|---|---|---|
| `ops.silver_quarantine_neon` | Materialized View | Neon Silver validation failures |
| `ops.silver_quarantine_kafka` | Streaming Table | Kafka Silver validation failures |

Critical rules use `@dp.expect_all_or_drop` so invalid rows do not enter the curated Silver output. Warning-level rules use `@dp.expect_all`, retaining the record while making the quality issue visible in pipeline metrics. Optional source fields are not artificially populated merely to avoid NULLs.

### 🥇 3. Gold — analytics-ready Star Schema

Gold contains 13 curated data products: five dimensions and eight fact tables.

| Dataset | Grain | Lakeflow type | Primary purpose |
|---|---|---|---|
| `dim_customer` | One row per `customer_id` | Materialized View | Customer account attributes and `customer_unique_id` identity |
| `dim_product` | One row per `product_id` | Materialized View | Product attributes and translated category |
| `dim_seller` | One row per `seller_id` | Materialized View | Seller attributes |
| `dim_geography` | One row per postal-code prefix | Materialized View | Representative coordinates and canonical city/state |
| `dim_date` | One row per calendar date | Materialized View | Date attributes and integer date key |
| `fact_orders` | One row per `order_id` | Materialized View | Order header, lifecycle dates, and pre-aggregated order measures |
| `fact_order_items` | One row per (`order_id`, `order_item_id`) | Materialized View | Item-level sales and product/seller analysis |
| `fact_payments` | One row per (`order_id`, `payment_sequential`) | Materialized View | Payment transaction analysis |
| `fact_reviews` | One row per (`review_id`, `order_id`) | Materialized View | Review score and response analysis |
| `fact_order_events` | One row per order event ID | Streaming Table | Kafka order lifecycle analytics |
| `fact_inventory_events` | One row per inventory event ID | Streaming Table | Inventory movements and quantity deltas |
| `fact_shipment_events` | One row per shipment event ID | Streaming Table | Shipment lifecycle and delivery events |
| `fact_customer_activity` | One row per customer activity event ID | Streaming Table | Customer interaction behavior |

Gold implementation characteristics:

- Five conformed dimensions support reusable analytical joins.
- Neon facts are Materialized Views; Kafka event facts are Streaming Tables.
- Item and payment measures are aggregated independently before joining to the order grain, avoiding fact-to-fact fanout in `fact_orders`.
- The review fact uses the composite business key `(review_id, order_id)` because `review_id` alone is not unique in the source profile.
- Deterministic, namespaced surrogate keys are used for core entities, for example `CUST~<customer_id>`, `PROD~<product_id>`, `SELL~<seller_id>`, and `GEO~<zip_prefix>`.
- The customer dimension is at `customer_id` grain and retains `customer_unique_id` to identify a person across multiple customer account IDs.
- The date dimension uses the conventional integer `YYYYMMDD` key.
- Current customer, product, seller, and geography dimensions use Type 1 behavior; the date dimension is Type 0. Type 2 is reserved for sources with reliable change history or complete snapshots.

## 🧩 Gold Dimensional Model

The following diagram shows the main analytical relationships. Actual fact tables contain additional role-playing date keys and geography keys where appropriate.

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_ORDERS : customer
    DIM_CUSTOMER ||--o{ FACT_ORDER_ITEMS : customer
    DIM_CUSTOMER ||--o{ FACT_PAYMENTS : customer
    DIM_CUSTOMER ||--o{ FACT_REVIEWS : customer
    DIM_PRODUCT ||--o{ FACT_ORDER_ITEMS : product
    DIM_PRODUCT ||--o{ FACT_INVENTORY_EVENTS : product
    DIM_PRODUCT ||--o{ FACT_CUSTOMER_ACTIVITY : product
    DIM_SELLER ||--o{ FACT_ORDER_ITEMS : seller
    DIM_GEOGRAPHY ||--o{ FACT_ORDERS : customer_location
    DIM_GEOGRAPHY ||--o{ FACT_ORDER_ITEMS : customer_or_seller_location
    DIM_DATE ||--o{ FACT_ORDERS : order_dates
    DIM_DATE ||--o{ FACT_ORDER_ITEMS : purchase_date
    DIM_DATE ||--o{ FACT_PAYMENTS : purchase_date
    DIM_DATE ||--o{ FACT_REVIEWS : review_dates
    DIM_DATE ||--o{ FACT_ORDER_EVENTS : event_date
    DIM_DATE ||--o{ FACT_INVENTORY_EVENTS : event_date
    DIM_DATE ||--o{ FACT_SHIPMENT_EVENTS : event_date
    DIM_DATE ||--o{ FACT_CUSTOMER_ACTIVITY : event_date
```

### Fact-table interpretation notes

- `fact_orders` is the order-level reporting fact. Its item and payment aggregates are prepared independently before the final order-level join.
- `fact_order_items` is the source for product/category and seller line analysis. The Olist source does not provide a physical item-quantity column; a line count is not the same as units sold.
- `fact_payments` is at payment-sequence grain. The source has no payment timestamp, so the order purchase date is used as its date relationship.
- `fact_reviews` uses review creation and answer timestamps when available.
- Kafka event facts are event-level operational facts, not replacements for the historical Olist sales facts.

## 🛡️ Data Quality and Operational Metadata

The `ops` schema contains seven operational datasets across ingestion, Silver quality, and Gold profiling.

| Dataset | Layer | Purpose |
|---|---|---|
| `ingestion_table_registry` | Bronze / Ops | Registered source tables, primary keys, and ingestion configuration |
| `ingestion_watermarks` | Bronze / Ops | Incremental progress and snapshot tracking |
| `ingestion_run_audit` | Bronze / Ops | Per-run ingestion status and row metrics |
| `sample_membership` | Bronze / Ops | Repeatable environment sampling membership |
| `silver_quarantine_neon` | Silver / Ops | Rejected Neon records and violation metadata |
| `silver_quarantine_kafka` | Silver / Ops | Rejected Kafka events and violation metadata |
| `gold_dataset_registry` | Gold / Ops | Gold data dictionary and live dataset profile |

### Gold dataset registry

`ops.gold_dataset_registry` is maintained by the existing Lakeflow pipeline. It contains one row for each of the 13 Gold dimensions and facts, combining authored data-dictionary metadata with live table profile information.

The registry includes information such as:

- Dataset name and fully qualified name.
- Dataset role, Lakeflow type, and grain definition.
- Source tables and dimension dependencies.
- Business key, surrogate key, and foreign-key columns.
- SCD type and fact pattern.
- Upstream refresh profile.
- Column count and column-name list.
- Current record count.
- Latest business timestamp and latest source-ingestion timestamp where available.

The registry is a dataset catalog/profile, not a Lakeflow execution log. Use the Lakeflow pipeline event log and Job run history to investigate actual pipeline execution status and duration.

## ⏱️ Orchestration and Scheduling

The platform has one Lakeflow pipeline per environment and two Jobs per environment. The jobs are managed as DAB resources.

### ⚙️ Job 1 — Neon Bronze ingestion

`retailpulse-${environment}-neon-bronze-ingestion`

- Runs the Neon PostgreSQL ingestion notebook.
- Uses target-specific catalog, schema, sample percentage, and secret-scope parameters.
- Uses a single concurrent run to avoid overlapping ingestion executions.
- Writes source records into Bronze and records execution metadata in Ops.

### ⚙️ Job 2 — Lakehouse refresh

`retailpulse-${environment}-lakehouse-refresh`

The current committed Lakeflow pipeline is serverless, uses the `ADVANCED` edition, and runs in triggered mode (`continuous: false`). The scheduled Job invokes pipeline updates; it is not configured as a continuously running pipeline.

The current committed job contains two dependent tasks:

```mermaid
flowchart TD
    A[refresh_lakeflow_pipeline\nLakeflow pipeline update] --> B[refresh_bi_dashboard\nBusiness dashboard refresh]
```

The dashboard task runs after the pipeline task succeeds. `max_concurrent_runs: 1` prevents overlapping refresh-job executions.

### Schedule configuration in the committed DAB targets

All schedules use the `Asia/Dhaka` timezone. Current values are defined in `src/env/dev.yml`, `src/env/qa.yml`, and `src/env/prod.yml`.

| Environment | Neon ingestion | Lakehouse refresh | Current target setting |
|---|---|---|---|
| DEV | Every 30 minutes, 09:00–17:00 | Every 10 minutes, 09:00–17:00 | Both schedules paused while developing |
| QA | Daily at 09:00 | Daily at 09:15 | Unpaused |
| PROD | Daily at 09:00 | Daily at 09:15 | Unpaused |

> Schedules are configuration values, not a guarantee that a run completed. Check the live Job schedule and run history in the relevant workspace before relying on a production cadence.

## 🔄 CI/CD and Infrastructure as Code

Databricks resources are declared in `databricks.yml` and the YAML files under `resources/` and `src/env/`. The GitHub Actions workflow validates repository assets and deploys the matching DAB target.

<p align="center">
  <img src="docs/images/cicd_delivery.svg" alt="RetailPulse CI/CD delivery flow — feature branches through DEV, QA, and PROD deployments with validation at every stage" width="900" />
</p>

### 🌿 Git branch promotion model

```mermaid
flowchart TD
    classDef feature fill:#2563eb,stroke:#1e3a8a,stroke-width:2px,color:#ffffff
    classDef dev fill:#16a34a,stroke:#14532d,stroke-width:2px,color:#ffffff
    classDef qa fill:#d97706,stroke:#713f12,stroke-width:2px,color:#ffffff
    classDef prod fill:#dc2626,stroke:#7f1d1d,stroke-width:2px,color:#ffffff

    F[feat/*, fix/*, docs/*, chore/*] -->|Pull Request| D[develop\nDEV]
    D -->|Pull Request| Q[qa\nQA]
    Q -->|Pull Request + approval| M[main\nPROD]
    H[hotfix/*] -->|Controlled production PR| M

    class F,H feature
    class D dev
    class Q qa
    class M prod
```

### 🧪 CI/CD stages

1. **Static validation** — validates YAML configuration, notebook JSON structure, target definitions, environment catalog names, sampling percentages, secret scopes, and branch promotion policy.
2. **DEV deployment** — runs when changes are pushed to `develop`; validates and deploys the DEV DAB target.
3. **QA deployment** — runs when changes are pushed to `qa`; validates and deploys the QA target.
4. **PROD deployment** — runs when changes are pushed to `main`; validates and deploys the PROD target through the configured GitHub production environment.

### ⚙️ DAB deployment characteristics

- Bundle name: `retailpulse_lakehouse_platform`.
- Bundle engine: `direct`.
- CI uses Python `3.12` for static validation and Databricks CLI `1.28.0` for bundle deployment.
- Environment target definitions: `src/env/dev.yml`, `src/env/qa.yml`, and `src/env/prod.yml`.
- Resource definitions: Jobs, Lakeflow pipeline, and dashboard resources.
- Workspace paths and environment variables are resolved per target.
- SQL warehouse IDs are injected by GitHub Environment variables; they are not hardcoded in the repository.
- GitHub Actions authenticates to Databricks using environment-specific OAuth machine-to-machine service principal credentials.

## 📊 Analytics Dashboard

### 📈 RetailPulse Business Intelligence

The currently committed dashboard resource is `RetailPulse Business Intelligence`.

<p align="center">
  <img src="docs/images/bi_dashboard_preview.svg" alt="RetailPulse BI — Executive Overview page preview with live KPI counters, monthly revenue trend, top categories, and revenue by customer state" width="980" />
</p>

<i>Preview of the Executive Overview page, rendered from the committed dashboard definition and live DEV Gold data (Olist history 2016–2018, deterministic 10% sample). Amounts in BRL; revenue excludes <code>canceled</code> and <code>unavailable</code> orders.</i>

- Definition: `resources/dashboards/retailpulse_bi.lvdash.json`
- DAB resource: `resources/dashboards/retailpulse_bi_dashboard.yml`
- Dataset catalog and schema are parameterized through DAB target variables.
- SQL warehouse ID is supplied through the environment's `DATABRICKS_WAREHOUSE_ID` GitHub variable.

The dashboard contains four semantic datasets and five pages:

| Dashboard page | Reporting focus |
|---|---|
| Executive Overview | Top-level retail performance KPIs |
| Sales & Products | Order revenue, item, product, and category analysis |
| Customers & Geography | Customer identity and geographic patterns |
| Operations & Quality | Operational and quality-oriented business indicators |
| Global Filters | Shared dashboard filter controls |

The semantic datasets are based on the Gold facts and dimensions:

- **Orders** — order-level measures such as eligible gross order value, order count, average order value, cancellation rate, late-delivery rate, unique customers, and repeat-customer metrics.
- **Order Items** — item-line revenue, freight, product/category, seller, and order analysis.
- **Payments** — payment-type, payment-value, and installment analysis.
- **Reviews** — review counts, average review score, and response-time measures.

Revenue definitions exclude `canceled` and `unavailable` orders where specified by the dashboard measures. Monetary measures are represented in BRL. The dashboard uses Gold datasets to avoid recomputing business logic independently in every chart.

> **Version-control note:** the current `main` branch contains the Business Intelligence dashboard definition. If the Data Operations and System Monitoring dashboards have also been created in a Databricks workspace, export their `.lvdash.json` definitions and add matching DAB resource YAML files before describing them as CI/CD-managed dashboards in this repository.

## 📁 Repository Structure

The following is a simplified view of the current repository layout. It focuses on the main application, deployment, and validation assets.

```text
retailpulse-lakehouse-platform/
│
├── .github/
│   └── workflows/
│       └── retailpulse-databricks-cicd.yml
│
├── resources/
│   ├── dashboards/
│   │   ├── retailpulse_bi.lvdash.json
│   │   └── retailpulse_bi_dashboard.yml
│   ├── jobs/
│   │   ├── retailpulse_lakehouse_refresh.yml
│   │   └── retailpulse_neon_bronze_ingestion.yml
│   └── pipelines/
│       └── retailpulse_lakehouse_pipeline.yml
│
├── src/
│   ├── env/
│   │   ├── dev.yml
│   │   ├── qa.yml
│   │   └── prod.yml
│   │
│   └── retailpulse/
│       ├── admin/
│       │   ├── initialize_environment.py.ipynb.ipynb
│       │   ├── initialize_ops_metadata.py
│       │   ├── provision_secrets.py
│       │   └── validation / profiling notebooks
│       │
│       ├── bronze/
│       │   ├── neon_bronze_ingestion.py
│       │   └── kafka_bronze_pipeline.py
│       │
│       ├── silver/
│       │   ├── common/
│       │   │   ├── kafka_decoder.py
│       │   │   ├── quality_rules.py
│       │   │   └── transformations.py
│       │   ├── neon/             # 9 relational Materialized Views
│       │   ├── kafka/            # 4 event Streaming Tables
│       │   ├── ops/              # 2 quarantine datasets
│       │   └── validation/
│       │       └── silver_validation.sql
│       │
│       └── gold/
│           ├── common/
│           │   ├── deterministic_key.py
│           │   └── validation.py
│           ├── dim/              # 5 dimensions
│           ├── fact/             # 8 facts
│           ├── ops/
│           │   └── gold_dataset_registry.py
│           ├── validation/
│           │   ├── gold_dim_validation_dev.sql
│           │   └── gold_fact_validation_dev.sql
│           └── README.md
│
├── databricks.yml
└── README.md
```

## 🔐 Security and Configuration

Credentials are kept outside the repository.

- Each Databricks environment has its own secret scope.
- Neon connection details are retrieved from the appropriate environment scope at runtime.
- Kafka bootstrap, API credentials, topic names, and Schema Registry credentials are stored as secrets, not committed as values.
- GitHub Actions uses environment-specific Databricks service principals and OAuth M2M credentials.
- SQL warehouse IDs are configured through GitHub Environment variables and injected into DAB as `BUNDLE_VAR_warehouse_id`.
- Environment access is controlled through workspace groups and DAB resource permissions.

Never commit `.env` files, access tokens, passwords, API keys, private certificates, or service-principal secrets.

## 📦 Deployment Guide

### 📋 Prerequisites

Before deploying, provision the external services and workspace-level prerequisites:

1. Three Databricks workspaces with Unity Catalog catalogs and `bronze`, `silver`, `gold`, and `ops` schemas.
2. Neon PostgreSQL with the nine Olist source tables in the `olist` schema.
3. Confluent Cloud Kafka cluster with the four versioned topics and matching Schema Registry subjects.
4. Environment-specific Databricks secret scopes and secret values.
5. GitHub Environments (`dev`, `qa`, `prod`) with the required Databricks workspace/authentication variables and secrets.
6. SQL warehouse IDs in each GitHub Environment as `DATABRICKS_WAREHOUSE_ID`.
7. Workspace groups and service-principal permissions required by each DAB target.

### 🖥️ Local bundle validation

Install and authenticate the Databricks CLI, clone the repository, and run:

```bash
# Validate the DEV bundle configuration
databricks bundle validate --target dev

# Deploy DEV from a developer workstation when authorized
databricks bundle deploy --target dev
```

QA and PROD deployments should follow the repository's protected pull-request promotion process and GitHub Environment controls.

### 🚀 Standard promotion process

```text
feature branch
    │
    └── Pull Request → develop
                         │
                         └── CI validation + DEV deployment
                                  │
                                  └── Pull Request → qa
                                                       │
                                                       └── CI validation + QA deployment
                                                                │
                                                                └── Pull Request → main
                                                                                     │
                                                                                     └── production approval + PROD deployment
```

## ✅ Validation and Operational Checks

Use the following checks after deployment or after changing a pipeline definition.

### 🥉 Bronze

- Confirm all nine Neon source tables are present in the environment's Bronze schema.
- Confirm `kafka_events` is receiving records from the four expected topics.
- Inspect `ingestion_run_audit` for source row counts, inserted rows, run status, and error details.
- Inspect `ingestion_watermarks` for the latest incremental/snapshot progress.
- Confirm environment-specific sampling settings match 10%, 30%, or 100%.

### 🥈 Silver

- Confirm the nine Neon Materialized Views and four Kafka Streaming Tables are present.
- Review Lakeflow expectation metrics for dropped and warned records.
- Inspect `silver_quarantine_neon` and `silver_quarantine_kafka` by source, violation, and ingestion time.
- Confirm Kafka messages are decoded against the expected Schema Registry schema IDs.
- Compare Bronze and Silver volumes and explain differences through validation rules and duplicate handling.

### 🥇 Gold

- Confirm all five dimensions and eight facts are available.
- Validate business-key uniqueness and expected table grain.
- Validate surrogate-key and foreign-key coverage.
- Check that the order-level fact does not multiply item or payment amounts.
- Validate review composite-key uniqueness.
- Compare the live Gold outputs with `ops.gold_dataset_registry` profiles.

### 🔄 CI/CD

- Confirm the GitHub Actions validation job passes.
- Confirm DAB target validation passes for the deployment environment.
- Review the deployment job result and target workspace.
- Open the deployed dashboard and verify that it reads from the intended environment catalog and SQL warehouse.

## 🧠 Engineering Decisions

| Decision | Reason |
|---|---|
| Separate Neon batch ingestion from Kafka event ingestion | Different source semantics and processing patterns |
| One Kafka Bronze table for four topics | Consistent raw landing and shared Kafka provenance columns |
| Keep Kafka payloads binary in Bronze | Preserve original message bytes and defer schema-aware decoding to Silver |
| Use Materialized Views for relational Silver datasets | Curated relational outputs are derived from bounded Delta source tables |
| Use Streaming Tables for Kafka Silver and Gold event outputs | Retain streaming processing semantics for event-driven data |
| Use deterministic sampling | Repeatable DEV/QA cohorts and full PROD data |
| Build a Kimball Star Schema | Provide reusable business dimensions and facts |
| Keep customer account and person identity distinct | `customer_id` is the dimension grain; `customer_unique_id` represents cross-account identity |
| Aggregate items and payments independently for order facts | Prevent join fanout and inflated measures |
| Use a composite key for reviews | `review_id` alone is not unique in the profiled source |
| Keep simulated events identifiable | Prevent synthetic events from being mistaken for observed business activity |
| Maintain a Gold dataset registry | Make Gold grain, dependencies, schema, and profile information discoverable |
| Deploy the same DAB definitions to three targets | Reduce drift and support controlled promotion |

## ⚠️ Current Scope and Limitations

A good engineering showcase documents not only what the platform does, but also how its data should be interpreted.

- The Olist relational dataset represents historical retail transactions. Kafka topics demonstrate event-driven ingestion using producer-generated retail events.
- Kafka records flagged as simulated must not be presented as verified real customer behavior.
- Neon/Olist is the authoritative source for historical order and sales analysis. Kafka event amounts are not authoritative booked revenue.
- Synthetic inventory unit-cost values are estimates, not actual procurement costs or accounting COGS.
- The source does not provide an item quantity column. An item-line count must not be described as units sold.
- The payment source does not provide a payment timestamp; the order purchase date is used for payment-date analysis.
- Silver Kafka event-time deduplication is not implemented as unbounded stateful deduplication. Monitor event identities and duplicates as part of data-quality operations.
- The Gold registry is a dataset dictionary/profile, not a substitute for Lakeflow event logs or Job run history.
- Dashboard definitions are version-controlled separately from published dashboard state. Check workspace publication and permissions after deployment.
- The committed DAB configuration is the source of truth for managed resources. Avoid making persistent UI-only changes to Jobs, pipelines, or dashboards without bringing the resource definition back into Git.

## 🏆 Project Outcomes

RetailPulse demonstrates an end-to-end data engineering workflow rather than a standalone notebook exercise:

- Multi-source ingestion from a relational database and an event broker.
- Raw, refined, and analytics-ready Delta data layers.
- Batch and streaming transformations in one Lakeflow pipeline architecture.
- Reusable validation logic and centralized quarantine datasets.
- Explicit fact grains, conformed dimensions, and deterministic surrogate keys.
- Operational metadata for ingestion and Gold data products.
- Three isolated Databricks targets with environment-specific data sampling.
- Automated validation and deployment using GitHub Actions and DAB.
- A version-controlled AI/BI dashboard designed for business analytics.

## 👤 Author

**Hridoy Khan**  
Data Engineering | Lakehouse Architecture | Databricks | Spark | Kafka | Delta Lake

- GitHub: [@hridoy1335](https://github.com/hridoy1335)
- Project: [retailpulse-lakehouse-platform](https://github.com/hridoy1335/retailpulse-lakehouse-platform)
- LinkedIn: [hrido](https://www.linkedin.com/in/hrido/)

<div align="center">

[![GitHub](https://img.shields.io/badge/GitHub-hridoy1335-181717?style=for-the-badge&logo=github&logoColor=white)](https://github.com/hridoy1335)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/hrido/)
[![RetailPulse](https://img.shields.io/badge/RetailPulse-Repository-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://github.com/hridoy1335/retailpulse-lakehouse-platform)

</div>

---

<div align="center">

🥉 **Bronze** &nbsp;→&nbsp; 🥈 **Silver** &nbsp;→&nbsp; 🥇 **Gold** &nbsp;→&nbsp; 📊 **Trusted Insights**

**RetailPulse — from source data to trusted retail insights.**

</div>