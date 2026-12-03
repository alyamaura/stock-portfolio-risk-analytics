# Stock Portfolio Risk Analytics

A portable Big Data application for analyzing stock portfolio risk, performance, and diversification through data-driven financial analytics.

## 1. Project Overview

Stock Portfolio Risk Analytics is a portable application designed to process and analyze stock market data at scale. The system provides portfolio performance evaluation, risk measurement, diversification analysis, and analytical insights.

This project uses **synthetic stock market data** as its primary dataset to simulate realistic market activities and support Big Data processing.

## 2. Project Objectives

- Build a scalable data processing pipeline using Apache Spark.
- Generate realistic synthetic stock market datasets.
- Implement batch and simulated streaming data processing.
- Analyze portfolio performance and financial risk.
- Develop an interactive dashboard using Streamlit.
- Build a portable application that can operate offline.

## 3. Technology Stack

| Component | Technology |
|---|---|
| Programming Language | Python |
| Big Data Processing | Apache Spark / PySpark |
| Data Storage | Parquet |
| Analytics | Spark SQL, DuckDB, SciPy |
| Application | Streamlit |
| Visualization | Plotly |
| Database | DuckDB / PostgreSQL |
| Testing | Pytest |
| Version Control | Git & GitHub |
| Containerization | Docker |

## 4. System Architecture

The planned data pipeline consists of the following layers:

1. **Synthetic Data Generation** – Generates simulated stock market data.
2. **Bronze Layer** – Stores raw generated data.
3. **Silver Layer** – Cleans, validates, and transforms data.
4. **Gold Layer** – Produces analytical datasets and risk metrics.
5. **Application Layer** – Presents analytical results through an interactive dashboard.

## 5. Project Structure

```text
stock-portfolio-risk-analytics/
├── config/
├── data/
├── src/
├── app/
├── tests/
├── docs/
├── scripts/
├── README.md
├── requirements.txt
└── .gitignore
```

## 6. Team Development

The project is developed collaboratively through GitHub using separate development branches for each workstream.

- Data Engineering & PySpark
- Quantitative Analytics & Risk Modeling
- Application & Dashboard Development
- Integration, Quality Assurance & Documentation

## 7. Dataset Profiles

The system supports two synthetic data generation profiles:

- **Lite Profile:** For local development and testing.
- **Full Profile:** For large-scale Big Data processing and performance evaluation.

## 8. Project Status

<text-placeholder>Development in progress.</text-placeholder>

## 9. License

This project is distributed under the MIT License, subject to the repository's existing license terms.
