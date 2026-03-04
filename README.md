# AdventureWorks2022 - Lakehouse

This lakehouse project demonstrates a modern data architecture using the AdventureWorks2022 dataset. It provides a comprehensive solution for building scalable data pipelines, performing data transformations, and enabling advanced reporting capabilities. The project showcases best practices for organizing data layers, implementing ETL processes, and delivering actionable business intelligence through reporting.

# Table Of Content
<!--ts-->

- 🌟 [System Architecture](#️-system-architecture)
- 📁 [Repository Structure](#-repository-structure)
- 🚀 [Getting Started](#-getting-started)
- 🔍 [How to Guide](#-how-to-guide)
  <!--te-->

# System Architecture

<p align="center">
<img src=".\img\system_architecture.svg" width=100% height=100%>

<p align="center">
    System Architecture
</p>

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
├─ restore-db.sh        # Init AdventureWorks2022 datanase
├─ Dockerfile.spark     # Spark image
└─ README.md           # Project documentation (you are here)
```

# Getting Started

