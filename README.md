# AdventureWorks2022 - Lakehouse

This lakehouse project demonstrates a modern data architecture using the AdventureWorks2022 dataset. It provides a comprehensive solution for building scalable data pipelines, performing data transformations, and enabling advanced reporting capabilities. The project showcases best practices for organizing data layers, implementing ETL processes, and delivering actionable business intelligence through reporting.

# Table Of Content

<!--ts-->

- 🌟 [System Architecture](#️-system-architecture)
- 📁 [Repository Structure](#-repository-structure)
- 🚀 [Getting Started](#-getting-started)
  <!--te-->

# System Architecture

<p align="center">
<img src=".\img\system_architecture.svg" width=100% height=100%>

<p align="center">
    System Architecture
</p>

#### Data Sources

- **AdventureWorks2022**: A Sample Database created by Microsoft to for learning and practicing. It is modeled after a fictitious large-scale bicycle manufacturing company. It is designed to demonstrate complex data relationships in an ERP (Enterprise Resource Planning) environment.

#### Ingestion

- **Apache Spark**: Leveraging Spark as a unified ingestion layer to streamline data collection from disparate sources into a centralized Data Lake.

#### Orchestration

- **Apache Airflow**: Airflow acts as the workflow orchestrator to schedule and monitor complex data ingestion pipelines. Automating the end-to-end ingestion lifecycle using Directed Acyclic Graphs (DAGs).

#### Storage Layer

A Medallion Architecture with 3 layers by Bronze, Silver and Gold

- **MinIO**: Serving as a high-performance, S3-compatible object store for structured and unstructured data. Acting as the primary storage backend for the Data Lake, enabling seamless integration with Spark and Presto/Trino.
- **Apache Parquet**: A Columnar Storage Format, Utilizing a columnar storage layout to drastically reduce I/O by reading only required columns.
- **Delta Lake**: Ensuring data integrity and consistency through ACID-compliant transactions on top of Parquet files.Enabling data versioning and point-in-time recovery, allowing users to query previous versions of the dataset.

#### Metadata & Catalog Management

- **Apache Hive**: Serving as the central Data Catalog, storing table schemas, partitions, and physical locations for the entire Data Lake.Optimizing query performance by managing table partitioning, enabling the compute engine to prune unnecessary data during scans.

#### Query Engine

- **Trino**: Leveraging Trino as a massively parallel processing (MPP) engine for low-latency, ad-hoc SQL analytics on top of the Data Lake.

#### Business Intelligence

- **PowerBI**: Developing interactive dashboards and paginated reports to provide actionable business insights from the Data Lakehouse. Utilizing DirectQuery to connect natively with Trino, enabling real-time data exploration without duplicating data into the BI layer.

# Repository Structure

```
📦 adventureworks2022-lakehouse/
├─ dags/               # ETL/ELT pipeline scripts
├─ hive/               # Setup hive metastore
├─ img/                # Images and diagrams
├─ powerbi/            # Sales Performance Dashboard
├─ spark/              # Configuration spark
├─ trino               # Trino setup
├─ trino_scripts       # Scripts for create schema
├─ docker-compose.airflow.yaml      # Deploy airflow
├─ docker-compose.spark.yaml        # Deploy spark and its components
├─ docker-compose.storage.yaml      # Deploy components in storage layer
├─ Dockerfile.airflow     # Airflow image
├─ Dockerfile.hive      # Hive image
├─ entrypoint.sh        # Init hive metastore
├─ Dockerfile.mssql     # Source MSSQL image
├─ restore-db.sh        # Init AdventureWorks2022 database
├─ Dockerfile.spark     # Spark image
└─ README.md           # Project documentation
```

# Getting Started

#### Init Component

```bash
docker compose -f docker-compose.storage.yaml up -d
docker compose -f docker-compose.spark.yaml up -d 
docker compose -f docker-compose.airflow.yaml up -d
```
