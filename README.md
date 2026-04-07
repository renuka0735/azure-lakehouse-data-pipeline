#  Azure Lakehouse Data Pipeline

## Overview

This project demonstrates an end-to-end data engineering pipeline built using Azure Data Factory and Databricks. The pipeline ingests raw data, processes it through transformation layers, and prepares it for analytics using a lakehouse architecture.

---

## Architecture

The pipeline follows a medallion architecture:

* Bronze Layer: Raw data ingestion
* Silver Layer: Data cleaning and transformation using PySpark
* Gold Layer: Aggregated and analytics-ready data

Azure Data Factory is used for orchestration, and Databricks is used for data processing.

---

## Tech Stack

* Azure Data Factory
* Azure Databricks
* PySpark
* SQL
* Delta Lake

---

## Data Flow

1. Data is ingested from source systems
2. Data is cleaned and transformed in the Silver layer
3. Final datasets are created in the Gold layer
4. Data is used for reporting and analytics

---

## My Contribution

* Built end-to-end data pipeline
* Implemented transformation logic using PySpark
* Designed data models for analytics
* Structured pipeline using medallion architecture

---

## Business Use Case

This project simulates a retail sales analytics pipeline where raw data is processed into structured datasets for insights such as sales trends, customer behavior, and product performance.

---

## Outcome

* Built a scalable and structured data pipeline
* Improved data quality and usability
* Enabled analytics-ready datasets for reporting