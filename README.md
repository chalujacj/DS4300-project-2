# DS4300 Project 2 — Healthcare ELT Pipeline

## Project Overview

This project develops an ELT pipeline using Medicare Part D prescribing data, Medicare Part D spending data, and openFDA drug labels. Our goal is to analyze prescribing patterns and spending trends for drugs with FDA boxed warnings from 2020 to 2024.

## Business Questions

1. From 2020 to 2024, which states saw the biggest increase in the share of boxed-warning drug claims for drugs whose national spending per dosage unit rose by at least 10%?

2. Among the 10 boxed-warning drugs with the most Medicare Part D claims from 2020 to 2024, which had the biggest increases in national average spending per claim, and which provider specialties accounted for the most claims for those drugs?

## Data Sources

| Dataset | Source | Source System |
|---|---|---|
| Medicare Part D Prescribers by Provider and Drug (2020–2024) | CMS | PostgreSQL |
| Medicare Part D Spending by Drug (2020–2024) | CMS | PostgreSQL |
| openFDA Drug Labels | FDA | MongoDB |

Download links:

- [Medicare Part D Prescribers by Provider and Drug](https://data.cms.gov/provider-summary-by-type-of-service/medicare-part-d-prescribers/medicare-part-d-prescribers-by-provider-and-drug) (5 csv files)
- [Medicare Part D Spending by Drug](https://data.cms.gov/summary-statistics-on-use-and-payments/medicare-medicaid-spending-by-drug/medicare-part-d-spending-by-drug) (1 csv file)
- [openFDA Drug Labels](https://open.fda.gov/apis/drug/label/download/) (14 json files)

## Source Systems

PostgreSQL is used for the two CMS datasets because of their structured CSV format and PostgreSQL's efficient bulk loading capabilities. MongoDB is used for the openFDA dataset to preserve its nested JSON structure and arrays.

### Baseline Record Counts

| Dataset | Row/Document Count |
|---|---:|
| Part D Prescribers — 2020 | 25,209,729 |
| Part D Prescribers — 2021 | 25,231,862 |
| Part D Prescribers — 2022 | 25,869,521 |
| Part D Prescribers — 2023 | 26,794,878 |
| Part D Prescribers — 2024 | 28,023,892 |
| Part D Spending | 14,536 |
| openFDA Drug Labels | 265,657 |

## Pipeline Architecture

The pipeline follows the Medallion Architecture:

- **Bronze:** Extract raw records from PostgreSQL and MongoDB and store them in Amazon S3.
- **Silver:** Use Apache Spark to clean the datasets, define data types, normalize join keys, flatten nested JSON fields, and write Iceberg tables.
- **Gold:** Integrate the three datasets and create curated Iceberg tables to answer the business questions.
- **Serving:** Register the curated tables in AWS Glue and query them using Amazon Athena.

## Technologies

- Docker Compose
- PostgreSQL
- MongoDB
- Python
- Amazon S3
- Apache Spark
- Apache Iceberg
- AWS Glue
- Amazon Athena

## Setup

1. Clone the repository.
2. Download and extract the datasets into their corresponding directories:
   - `data/prescribers/`
   - `data/spending/`
   - `data/fda/`
3. Start the source systems using `docker compose up -d`.
4. Execute the SQL loading scripts to populate the PostgreSQL tables.
5. Install the Python dependencies using `python -m pip install pymongo ijson`.
6. Run `python load_data.py` to populate the MongoDB collection.

The datasets are excluded from the Git repository due to their size.

## Project Status

- [x] Step 1 — Plan
- [x] Step 2 — Set up Source Systems
- [ ] Step 3 — Extract and Load into Bronze
- [ ] Step 4 — Data Cleaning
- [ ] Step 5 — Data Integration
- [ ] Step 6 — Validation
- [ ] Step 7 — Serve via Athena