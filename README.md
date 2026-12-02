# End-to-End Brazilian E-Commerce Data Engineering & Analytics Platform


## 📑 Table of Contents

1. [Project Overview](#1-project-overview)
2. [Business Context & Project Objective](#2-business-context--project-objective)
3. [Architecture](#3-architecture)
4. [Technology Stack](#4-technology-stack)
5. [Key Implementations](#5-key-implementations)
   - [Data Ingestion](#data-ingestion)
   - [Bronze Layer](#bronze-layer)
   - [Silver Layer](#silver-layer)
   - [Gold Layer](#gold-layer)
   - [Reporting](#reporting)
6. [Repository Structure](#6-repository-structure)
7. [Execution Flow](#7-execution-flow)
8. [Evidence & Validation](#8-evidence--validation)
9. [Project Scope & Reproducibility](#9-project-scope--reproducibility)
10. [Dataset Source](#10-dataset-source)


## 1. Project Overview

This project demonstrates an end-to-end data engineering pipeline built using Azure Data Factory, Azure Data Lake Storage, Azure Databricks, Delta Lake and Power BI.

The project uses the Brazilian E-Commerce Public Dataset by Olist to implement data ingestion, data quality validation, transformation, incremental processing, historical data tracking and analytical reporting.

The pipeline follows a **Bronze–Silver–Gold architecture**, transforming raw source data into structured datasets and business-oriented analytical outputs.

## 2. Business Context & Project Objective

E-commerce platforms generate data across multiple business entities, including orders, customers, products, payments, sellers and reviews. Consolidating these datasets into reliable, consistent and analytics-ready information requires structured data processing.

The objective of this project is to build a data engineering workflow that:

- Ingests source datasets through Azure Data Factory.
- Supports incremental data ingestion.
- Stores raw data in the Bronze layer.
- Applies data quality checks and transformations in the Silver layer.
- Implements Delta Lake MERGE operations.
- Maintains historical changes using SCD Type 2 and SCD Type 3 techniques in the Gold layer.
- Provides analytical views and Power BI visualisations.

## 3. Architecture

The following diagram illustrates the end-to-end architecture.

```mermaid

flowchart LR

    %% SOURCE
    A(["📁 Olist Dataset<br/>Raw CSV Files<br/>GitHub"])

    %% INGESTION
    subgraph S1["1. DATA INGESTION"]
        direction TB
        B["Azure Data Factory"]
        B1["Manifest & File Tracking"]
        B2["Incremental Data Loading"]
        B --> B1 --> B2
    end

    %% STORAGE
    subgraph S2["2. DATA LAKE"]
        direction TB
        C[("ADLS Gen2<br/>Bronze Layer<br/>Raw CSV + Metadata")]
    end

    %% TRANSFORMATION
    subgraph S3["3. DATA PROCESSING"]
        direction TB
        D["Azure Databricks"]
        E["Silver Layer<br/>Cleaning & Validation"]
        F["Gold Layer<br/>Fact & Dimension Tables"]
        G["Data Quality<br/>Checks"]
        D --> E --> F --> G
    end

    %% SERVING
    subgraph S4["4. DATA SERVING"]
        direction TB
        H[("Unity Catalog<br/>Delta Tables")]
        I["Databricks SQL<br/>Warehouse"]
        H --> I
    end

    %% VISUALIZATION
    subgraph S5["5. BUSINESS INTELLIGENCE"]
        direction TB
        J["Power BI"]
        K(["Sales Analytics<br/>Dashboard"])
        J --> K
    end

    %% DATA FLOW
    A --> B
    B2 --> C
    C --> D
    G --> H
    I --> J

    %% STYLING
    classDef source fill:#f1f5f9,stroke:#64748b,color:#0f172a,stroke-width:2px
    classDef ingestion fill:#dbeafe,stroke:#2563eb,color:#1e3a8a,stroke-width:1.5px
    classDef storage fill:#ccfbf1,stroke:#0d9488,color:#134e4a,stroke-width:2px
    classDef processing fill:#ffedd5,stroke:#ea580c,color:#7c2d12,stroke-width:1.5px
    classDef serving fill:#ede9fe,stroke:#7c3aed,color:#4c1d95,stroke-width:1.5px
    classDef bi fill:#fef3c7,stroke:#d97706,color:#78350f,stroke-width:1.5px

    class A source
    class B,B1,B2 ingestion
    class C storage
    class D,E,F,G processing
    class H,I serving
    class J,K bi

    style S1 fill:#eff6ff,stroke:#60a5fa,stroke-width:1.5px
    style S2 fill:#f0fdfa,stroke:#2dd4bf,stroke-width:1.5px
    style S3 fill:#fff7ed,stroke:#fb923c,stroke-width:1.5px
    style S4 fill:#f5f3ff,stroke:#a78bfa,stroke-width:1.5px
    style S5 fill:#fffbeb,stroke:#fbbf24,stroke-width:1.5px
```

The project follows a Medallion Architecture:

**Source Data → Azure Data Factory → Azure Data Lake Storage → Azure Databricks → Bronze → Silver → Gold → Power BI**

| Layer / Component       | Purpose                                                                     |
| ----------------------- | --------------------------------------------------------------------------- |
| Source                  | Brazilian E-Commerce CSV datasets                                           |
| Azure Data Factory      | Pipeline orchestration and incremental ingestion                            |
| Azure Data Lake Storage | Data storage                                                                |
| Bronze                  | Raw ingested data with ingestion metadata                                   |
| Silver                  | Data validation, cleansing, transformation and referential integrity checks |
| Gold                    | Business-oriented datasets and historical data tracking                     |
| Power BI                | Analytical reporting and visualisation                                      |

## 4. Technology Stack

| Technology                   | Usage                                     |
| ---------------------------- | ----------------------------------------- |
| Azure Data Factory           | Data ingestion and orchestration          |
| Azure Data Lake Storage Gen2 | Cloud data storage                        |
| Azure Databricks             | Data processing and transformation        |
| PySpark                      | Distributed data processing               |
| Delta Lake                   | MERGE operations and table management     |
| Python                       | Pipeline and transformation logic         |
| SQL                          | Data analysis and analytical views        |
| Power BI                     | Data visualisation and reporting          |
| Git & GitHub                 | Version control and project documentation |

## 5. Key Implementations

### Data Ingestion

- Azure Data Factory pipeline for source data ingestion. [🔗](Evidence/ADF/pipeline_overview.png)
- Parameterised and dynamic dataset configurations.
- Manifest-driven incremental file ingestion using processed-file tracking.[🔗](Evidence/ADF/manifest_json.png)
- Processed-file tracking to support incremental execution.[🔗](Evidence/ADF/processed_json.png)

### Bronze Layer

- Ingestion of source datasets into the Bronze layer.[🔗](Evidence/ADF/bronze_ingestion.png)
- Addition of ingestion metadata.[🔗](Evidence/ADF/metadata_bronze.png)[🔗](Evidence/ADF/metadata_bronze_2.png)
- Retention of raw ingested records for downstream processing.

### Silver Layer

- Data cleansing and transformation using PySpark.[🔗](Evidence/ADF/silver_transformations.png)
- Null and business-rule validations.
- Referential integrity checks across related datasets.
- Invalid-record identification and quarantine handling.
- Delta Lake MERGE operations for incremental updates.[🔗](Evidence/ADF/second_run_bronze.png)[🔗](Evidence/ADF/After_delta_merge.png)

### Gold Layer

- Business-oriented analytical datasets.
- Slowly Changing Dimension (SCD) Type 2 implementation for historical tracking.[🔗](Evidence/ADF/SCD_type_2.png)[🔗](Evidence/ADF/SCD_Type2_New.png)
- Slowly Changing Dimension (SCD) Type 3 implementation for selected attribute changes.[🔗](Evidence/ADF/SCD_type3_exixtingupdate.png)[🔗](Evidence/ADF/SCDType3_new.png)
- Analytical views for reporting.

### Reporting

- Power BI dashboard for e-commerce sales analysis.[🔗](Evidence/PowerBI/Sales_overview.png)[🔗](Evidence/PowerBI/Product_Seller_Analytics.png)[🔗](Evidence/PowerBI/Customer_Analytics.png)
- Visualisation of sales and related business metrics using Gold-layer outputs.

## 6. Repository Structure

```
.
├── ADF/
│   ├── datasets/
│   ├── linkedServices/
│   └── pipelines/
│
├── Data/
│   ├── 2018-10-17/
│   └── 2018-10-18/
│
├── Databricks/
│   └── olist-dataengineering-project/
│       ├── config/
│       ├── Notebooks/
│       │   ├── Bronze/
│       │   ├── Silver/
│       │   └── Gold/
│       ├── src/
│       ├── transformations/
│       └── Views/
│
├── Evidence/
│
├── PowerBI/
│
└── README.md
```

## 7. Execution Flow

The project workflow is organised into the following stages:

1. Configure the Azure storage and Data Factory resources.
2. Execute the ADF ingestion pipeline.
3. Verify the ingested data in the Bronze layer.
4. Execute the Silver-layer notebooks for validation and transformation.
5. Verify Delta MERGE and data-quality results.
6. Execute the Gold-layer processing and historical dimension logic.
7. Create or refresh analytical views.
8. Connect Power BI to the analytical outputs and refresh the report.

Detailed setup instructions, configuration requirements and execution guidance will be documented separately.

## 8. Evidence & Validation

The `Evidence/` directory contains execution evidence and validation results collected during project implementation.

The evidence includes:

- Initial and subsequent pipeline execution results.
- Incremental ingestion behaviour.
- Bronze and Silver processing results.
- Data-quality and quarantine results.
- Delta MERGE validation.
- SCD Type 2 and SCD Type 3 validation scenarios.

Refer to the evidence documents for execution-level details and validation outputs.

## 9. Project Scope & Reproducibility

This repository contains exported ADF configurations, Databricks source files, sample input datasets, Power BI report files and implementation evidence.

Reproducing the complete workflow requires appropriately configured Azure resources, storage access, Databricks environment and Power BI connectivity.

Cloud resource identifiers, credentials and connection secrets must be configured in the user's own environment. Sensitive credentials are not included in this repository.

## 10. Dataset Source

The project uses the Brazilian E-Commerce Public Dataset by Olist, available on Kaggle:

[https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The dataset contains information about customers, orders, order items, payments, reviews, products, sellers and geolocation.

---

**Project Focus:** Azure Data Engineering | Incremental Data Pipelines | PySpark | Delta Lake | Data Quality | SCD Type 2 & Type 3 | Power BI
