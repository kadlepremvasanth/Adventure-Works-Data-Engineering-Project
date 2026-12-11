# Adventure-Works-Data-Engineering-Project
# Azure End-to-End Data Engineering | AdventureWorks

![Azure](https://img.shields.io/badge/Microsoft_Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-CC2927?style=for-the-badge&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)

## Project Overview

An end-to-end cloud data engineering project designed to transform
raw business data into analytics-ready datasets using Microsoft Azure.

The project implements a Medallion Architecture (Bronze, Silver,
and Gold) to demonstrate the complete data lifecycle, from
HTTP-based data ingestion to business intelligence reporting.

The solution uses metadata-driven data pipelines, distributed
data processing with Apache Spark, cloud-based data storage,
and serverless SQL analytics.

The AdventureWorks dataset represents a fictional global bicycle
manufacturing and retail business, containing sales transactions,
customer information, products, returns, and geographical data.

---


## Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Azure | Cloud infrastructure |
| Azure Data Factory | Data integration and orchestration |
| Azure Data Lake Storage Gen2 | Cloud data lake |
| Azure Databricks | Distributed data transformation |
| Apache Spark | Data processing engine |
| PySpark | DataFrame transformations |
| Python | Programming and data processing |
| Azure Synapse Analytics | Serverless SQL analytics |
| Microsoft Entra ID | Identity and access management |
| Apache Parquet | Columnar storage format |
| Power BI | Data visualization and reporting |
| GitHub | Version control and documentation |

---

## Dataset

The project uses the AdventureWorks retail dataset.

**Source:** [AdventureWorks Dataset - Kaggle](https://www.kaggle.com/datasets/ukveteran/adventure-works)

**Source format:** CSV

**Ingestion protocol:** HTTP/HTTPS

**Sales transaction period:** 2015–2017

## Project Implementation

### Phase 1: Azure Infrastructure

The following Azure resources support the data platform:

- Azure Resource Group
- Azure Storage Account
- Azure Data Lake Storage Gen2
- Azure Data Factory
- Azure Databricks Workspace
- Azure Synapse Analytics Workspace
- Microsoft Entra ID Service Principal

The storage account uses a hierarchical namespace to support
data lake workloads and directory-based organization.

---

### Phase 2: Data Ingestion — Bronze Layer

**Technology:** Azure Data Factory

The ingestion pipeline retrieves AdventureWorks CSV files
from GitHub HTTP endpoints and stores them in the Bronze
container of Azure Data Lake Storage Gen2.

#### Metadata-Driven Pipeline

Instead of developing a separate pipeline for every dataset,
a reusable ingestion pipeline uses metadata to determine
the source and destination of each file.

Pipeline activities:

1. Lookup Activity
2. ForEach Activity
3. Dynamic Copy Data Activity

```text
Metadata Configuration (git.json)
              |
              v
        Lookup Activity
              |
              v
        ForEach Activity
              |
              v
      Dynamic Copy Activity
              |
              v
       ADLS Gen2 Bronze
```

#### Implementation

- Configured HTTP and ADLS Gen2 linked services.
- Created parameterized source and destination datasets.
- Used a JSON metadata configuration for file locations.
- Iterated through source files using ForEach.
- Transferred raw CSV files using Copy Data activities.
- Preserved source data in its original format.
- Monitored ingestion activity through Azure Data Factory.

#### Bronze Storage

```text
bronze/
├── calendar/
├── customers/
├── product_categories/
├── product_subcategories/
├── products/
├── returns/
├── sales_2015/
├── sales_2016/
├── sales_2017/
└── territories/
```

**Output:** Raw source datasets stored in ADLS Gen2.

---

### Phase 3: Data Transformation — Silver Layer

**Technology:** Azure Databricks, Apache Spark, PySpark

The Silver layer transforms raw Bronze datasets into
structured datasets suitable for analytical processing.

#### Transformation Workflow

```text
Bronze CSV Files
       |
       v
Spark DataFrames
       |
       v
Schema and Data Type Transformations
       |
       v
Data Standardization
       |
       v
Parquet File Generation
       |
       v
ADLS Gen2 Silver
```

#### Transformation Operations

- Read raw CSV datasets using Spark DataFrames.
- Inspected source schemas and data types.
- Applied dataset-specific column transformations.
- Standardized date and numerical attributes.
- Consolidated yearly sales datasets.
- Converted CSV datasets into Apache Parquet.
- Stored transformed datasets in the Silver container.

#### Why Apache Parquet?

Apache Parquet provides:

- Column-oriented storage.
- Efficient compression.
- Schema preservation.
- Selective column reads.
- Compatibility with distributed analytical engines.
- Reduced unnecessary data scanning for analytical queries.

#### Example PySpark Pattern

```python
df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(bronze_path)

df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(silver_path)
```

This example illustrates the CSV-to-Parquet processing pattern.
The complete dataset-specific transformations are maintained
in the Databricks notebooks.

**Output:** Transformed Parquet datasets in ADLS Gen2.

---

### Phase 4: Data Serving — Gold Layer

**Technology:** Azure Synapse Analytics

The Gold layer provides an analytical serving interface
for downstream reporting and business intelligence.

Azure Synapse Serverless SQL queries transformed Parquet
datasets directly from the data lake.

#### Implementation

- Configured the Synapse Analytics workspace.
- Established access to the Silver container.
- Created a serverless SQL database.
- Created the Gold schema.
- Used OPENROWSET to query Parquet datasets.
- Created SQL views for business consumption.
- Configured external data sources and file formats.
- Created external tables for analytical access.

#### Example SQL Query

```sql
CREATE SCHEMA gold;
```

```sql
CREATE VIEW gold.sales AS
SELECT *
FROM OPENROWSET(
    BULK 'https://<storage-account>.dfs.core.windows.net/silver/sales/',
    FORMAT = 'PARQUET'
) AS sales_data;
```

The storage account and dataset paths must be updated
according to the deployed Azure environment.

#### Gold Layer Benefits

- SQL-based access to data lake files.
- Separation of processing and reporting workloads.
- Serverless analytical query execution.
- Reusable business-facing SQL views.
- Integration with Power BI.

The Gold layer can serve logical SQL views over Silver
data without physically duplicating every dataset.

**Output:** Business-facing SQL views and external tables.

---

## Medallion Architecture

| Layer | Data Format | Data Characteristics |
|---|---|---|
| Bronze | CSV | Raw source data |
| Silver | Parquet | Transformed and standardized data |
| Gold | SQL Views / External Tables | Analytics-ready data |
| Reporting | Power BI Semantic Model | Business metrics and visualizations |

### Bronze

Preserves the original source data for traceability
and potential reprocessing.

### Silver

Provides structured datasets for efficient analytical
processing using distributed Spark transformations.

### Gold

Exposes curated datasets through SQL-based serving
objects for reporting and business consumption.

## Engineering Skills Demonstrated

- End-to-end cloud data engineering
- Metadata-driven pipeline development
- ETL and ELT architecture
- HTTP-based data integration
- Azure cloud infrastructure
- Medallion Architecture
- Distributed data processing
- Apache Spark and PySpark
- Columnar data storage
- Serverless SQL analytics
- Data lake integration
- Identity and access management
- Business intelligence reporting

---

## Future Enhancements

The following enhancements would extend the project
toward production-grade engineering:

- Incremental data ingestion.
- Delta Lake integration.
- Automated data quality testing.
- Pipeline failure notifications.
- Azure Key Vault integration.
- CI/CD using GitHub Actions or Azure DevOps.
- Infrastructure as Code using Terraform.
- Microsoft Fabric integration.
- Automated pipeline monitoring.
- Cost and performance optimization.

---

## Conclusion

This project demonstrates the complete lifecycle of
a modern cloud-based data engineering solution.

By integrating Azure Data Factory, ADLS Gen2,
Azure Databricks, Azure Synapse Analytics, and Power BI,
the architecture converts raw business datasets into
structured, accessible, and actionable analytical data.

The project provides practical experience in cloud
data integration, distributed processing, analytical
serving, and business intelligence.



---

## Author

**Prem Vasanth Kadle**

Aspiring Data Engineer | Azure | Databricks | PySpark | SQL

[Portfolio](https://premvasanthkadle.com)

---

If you find this project useful, consider starring the repository.
