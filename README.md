# E-commerce Data Lakehouse | Airflow + Databricks

An end-to-end data engineering project that orchestrates the ingestion, processing, and transformation of e-commerce product data using Apache Airflow and Databricks.

The project implements a Medallion Architecture (Bronze, Silver, and Gold), combining workflow orchestration, cloud storage, Delta Lake, and analytical data modeling.

<p align="center">
  <img src="docs/images/01_airflow_pipeline.png" alt="Airflow pipeline execution" width="850"/>
</p>

## Project Overview

This project simulates a data engineering pipeline for an e-commerce business, using the [DummyJSON Products API](https://dummyjson.com/products) as its data source.

The pipeline extracts product information, stores the raw data in a Unity Catalog Volume, and orchestrates its processing in Databricks through three data layers:

- **Bronze:** Raw data ingestion and persistence.
- **Silver:** Data cleaning, standardization, and validation.
- **Gold:** Analytical data modeling through dimension and fact tables.

Apache Airflow orchestrates the entire workflow, coordinating data extraction and the execution of Databricks notebooks.

## Architecture

<p align="center">
  <img src="docs/images/02_databricks_pipeline_run.png" alt="Databricks multi-task pipeline execution" width="850"/>
</p>

### Data Flow

```text
DummyJSON API
     |
     v
Apache Airflow
     |
     | Extract product data
     | Validate API response
     | Upload JSON file
     v
Unity Catalog Volume
     |
     v
Databricks - Bronze Layer
     |
     v
Databricks - Silver Layer
     |
     v
Databricks - Gold Layer
     |
     +----------------------+
     |                      |
     v                      v
dim_product          fact_product_snapshot
     |
     v
Analytical Data
```

### Technologies

| Technology | Purpose |
|---|---|
| Python | Data extraction and pipeline logic |
| Apache Airflow | Workflow orchestration |
| Astro CLI | Local Airflow development environment |
| Databricks | Data processing and lakehouse platform |
| PySpark | Data transformation |
| Delta Lake | Reliable table storage and processing |
| Unity Catalog | Data governance and storage organization |
| DummyJSON API | Source of e-commerce product data |
| Docker | Local containerized environment |
| Git & GitHub | Version control and project documentation |

## Pipeline Implementation

### 1. Data Ingestion

Apache Airflow retrieves product information from the DummyJSON API.

The extraction process:

- Retrieves the complete product dataset.
- Validates the API response and record count.
- Adds ingestion metadata, including extraction timestamp and execution identifier.
- Stores the JSON file in a Unity Catalog Volume.
- Organizes files by ingestion date and Airflow run identifier.

Raw storage structure:

```text
/Volumes/workspace/default/raw_landing/products/
    ingestion_date=YYYY-MM-DD/
        run_id=<airflow_run_id>/
            products.json
```

### 2. Bronze Layer

The Bronze layer stores the ingested source data in a Delta table.

**Table:** `workspace.default.bronze_products`

Main responsibilities:

- Read the raw JSON file from the Unity Catalog Volume.
- Preserve source information and ingestion metadata.
- Store product records in Delta Lake.
- Support incremental ingestion through snapshot-based processing.

### 3. Silver Layer

The Silver layer applies data quality and standardization rules.

**Table:** `workspace.default.silver_products`

Main transformations:

- Data type standardization.
- Numeric precision adjustments.
- Metadata preservation.
- Duplicate validation.
- Null-value validation.
- Data consistency checks.

### 4. Gold Layer

The Gold layer organizes the processed data into analytical structures.

**Schema:** `workspace.gold`

| Table | Description |
|---|---|
| `dim_product` | Product dimension containing the product attributes. |
| `fact_product_snapshot` | Product snapshot fact table, preserving historical ingestion records. |

The dimensional model separates product attributes from snapshot-based observations, supporting analytical queries over product information and ingestion history.

## Data Quality and Validation

The pipeline includes validation steps to ensure data consistency across the processing layers.

Examples of implemented checks:

- Unique product identifiers.
- Required fields without null values.
- Valid numeric values.
- Consistent ingestion metadata.
- Referential integrity between dimension and fact tables.
- Duplicate prevention through MERGE operations.

### Validation Results

The latest successful integrated execution processed 194 products.

The existing historical data contained two snapshots, resulting in:

| Layer / Table | Records |
|---|---:|
| Bronze | 388 |
| Silver | 194 |
| Gold - Dimension | 194 |
| Gold - Fact | 388 |

The Gold fact table preserves both snapshots, while the product dimension contains the unique product records.

**Referential integrity validation:**

| Metric | Result |
|---|---:|
| Total records | 388 |
| Matched records | 388 |
| Unmatched records | 0 |

## Analytical Results

The Gold fact table supports aggregated metrics by ingestion snapshot.

Example SQL query:

```sql
SELECT
    snapshot_date,
    COUNT(*) AS total_products,
    ROUND(AVG(price), 2) AS average_price,
    ROUND(AVG(rating), 2) AS average_rating,
    SUM(stock) AS total_stock
FROM workspace.gold.fact_product_snapshot
GROUP BY snapshot_date
ORDER BY snapshot_date;
```

Observed results from the two available snapshots:

| Metric | Result |
|---|---:|
| Products per snapshot | 194 |
| Average price | 1,570.10 |
| Average rating | 3.80 |
| Total stock | 9,779 |

These results represent the available snapshots in the project environment.

## Orchestration with Apache Airflow

The complete pipeline is orchestrated by the `ecommerce_lakehouse_pipeline` DAG.

Execution sequence:

1. `extract_and_upload_products`
2. `run_databricks_lakehouse`

The second task submits a multi-task Databricks run containing three dependent notebook tasks:

```text
Bronze
  |
  v
Silver
  |
  v
Gold
```

The raw file path generated during ingestion is dynamically passed from Airflow to the Bronze notebook through XCom.

This enables the pipeline to process the file generated by the current execution rather than relying on a hardcoded ingestion path.

## Project Evidence

### Airflow Orchestration

![Airflow DAG](docs/images/01_airflow_pipeline.png)

### Databricks Pipeline Execution

![Databricks pipeline run](docs/images/02_databricks_pipeline_run.png)

### Unity Catalog

![Unity Catalog](docs/images/03_unity_catalog.png)

### Gold Layer - Dimension

![Gold dimension](docs/images/04_gold_dimension.png)

### Gold Layer - Fact

![Gold fact](docs/images/05_gold_fact.png)

### Analytical Metrics

![Gold metrics](docs/images/06_gold_metrics.png)

### Databricks Notebooks

**Bronze**

![Bronze notebook](docs/images/07_bronze_notebook.png)

**Silver**

![Silver notebook](docs/images/08_silver_notebook.png)

**Gold**

![Gold notebook](docs/images/09_gold_notebook.png)

## Repository Structure

```text
airflow-databricks-lakehouse/
├── .astro/
│   ├── config.yaml
│   ├── config.yaml.lock
│   ├── dag_integrity_exceptions.txt
│   └── test_dag_integrity_default.py
├── .dockerignore
├── .env
├── Dockerfile
├── README.md
├── airflow_settings.yaml
├── packages.txt
├── requirements.txt
├── dags/
│   ├── .airflowignore
│   ├── databricks_connection_test.py
│   ├── databricks_volume_write_test.py
│   ├── ecommerce_lakehouse_pipeline.py
│   ├── exampledag.py
│   └── ingest_products.py
├── docs/
│   └── images/
│       ├── 01_airflow_pipeline.png
│       ├── 02_databricks_pipeline_run.png
│       ├── 03_unity_catalog.png
│       ├── 04_gold_dimension.png
│       ├── 05_gold_fact.png
│       ├── 06_gold_metrics.png
│       ├── 07_bronze_notebook.png
│       ├── 08_silver_notebook.png
│       └── 09_gold_notebook.png
├── include/
├── plugins/
└── tests/
    └── dags/
        └── test_dag_example.py
```

## Running the Project

### Prerequisites

- Python
- Docker Desktop
- WSL2 with Ubuntu
- Astro CLI
- Databricks workspace
- Databricks Personal Access Token or supported authentication method

### 1. Clone the repository

```bash
git clone https://github.com/frn05/airflow-databricks-lakehouse.git

cd airflow-databricks-lakehouse
```

### 2. Configure the Databricks connection

Create an Airflow connection with the following configuration:

| Field | Value |
|---|---|
| Connection ID | `databricks_default` |
| Connection Type | Databricks |
| Host | Your Databricks workspace URL |
| Password | Your authentication token |

Never commit authentication tokens or credentials to version control.

### 3. Start Airflow

```bash
astro dev start
```

Access the Airflow interface through the local URL provided by Astro CLI.

### 4. Execute the pipeline

In the Airflow interface:

1. Locate `ecommerce_lakehouse_pipeline`.
2. Trigger the DAG.
3. Monitor the ingestion task.
4. Monitor the Databricks multi-task execution.
5. Verify the Bronze, Silver, and Gold outputs in Databricks.

## Future Improvements

Potential enhancements include:

- Automated scheduling and incremental ingestion.
- Monitoring and alerting for pipeline failures.
- Additional data quality tests.
- Integration with a BI platform for dashboard development.
- Expansion of the data model with additional e-commerce entities.

## Author

**Francisco Rocha Neto**

Data Engineering | Analytics | Business Intelligence

[GitHub](https://github.com/frn05)