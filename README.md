# DS4300 Project 2 — Healthcare ELT Pipeline

## Project Overview

This project develops an ELT pipeline using Medicare Part D prescribing data, Medicare Part D spending data, and openFDA drug labels. Our goal is to analyze prescribing patterns and spending trends for drugs with FDA boxed warnings from 2020 to 2024.

To manage computational resources while maintaining five years of historical data, the prescriber analysis focuses on the 10 states with the highest total reported Medicare Part D claims during this period. The national spending and openFDA drug labeling datasets remain complete.

## Business Questions

1. Among the 10 states with the most Medicare Part D claims from 2020 to 2024, which states saw the biggest increase in the share of boxed-warning drug claims for drugs whose national spending per dose rose by at least 10%?

2. Among the 10 boxed-warning drugs with the most Medicare Part D claims in the selected states from 2020 to 2024, which had the biggest increases in national average spending per claim, and which provider specialties accounted for the most claims for those drugs?

## Data Sources

| Dataset | Source | Source System |
|---|---|---|
| Medicare Part D Prescribers by Provider and Drug (2020–2024) | CMS | PostgreSQL |
| Medicare Part D Spending by Drug (2020–2024) | CMS | PostgreSQL |
| openFDA Drug Labels | FDA | MongoDB |

Download Folder:
- [DS4300 project 2 datasets](https://drive.google.com/drive/folders/1RQBCITzuIfZQ_KWpLVxcgZ5WAePmzs0s?usp=drive_link)

Dataset Links:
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

## Setup

1. Clone the repository.
2. Download and extract the datasets into their corresponding directories:
   - `data/prescribers/`
   - `data/spending/`
   - `data/fda/`
3. Start the source systems using `docker compose up -d`.
4. Execute the SQL loading scripts, load FDA documents, and select the top 10 states.
   - Replace 2020 with the corresponding year for prescriber scripts:
   `Get-Content -Raw load/load_2020.sql | docker compose exec -T postgres psql -U healthcare -d healthcare -v ON_ERROR_STOP=1`
   - Spending script:
   `Get-Content -Raw load/load_spending.sql | docker compose exec -T postgres psql -U healthcare -d healthcare -v ON_ERROR_STOP=1`
   - OpenFDA script:
   `python load/load_data.py`
   - Top 10 states with the most Medicare Part D claims script:
   `Get-Content -Raw load/select_top_states.sql | docker compose exec -T postgres psql -U healthcare -d healthcare -v ON_ERROR_STOP=1`
5. Install the Python dependencies using `python -m pip install pymongo ijson boto3 "psycopg[binary]"`.
6. Run `python load_data.py` to populate the MongoDB collection.

The datasets are excluded from the Git repository due to their size.

## Extract and Load into the Bronze layer

- Run `python extract_bronze.py` to automatically generate a manifest.json file for each dataset.
- Navigate to the healthcare-lakehouse S3 bucket in the Floci UI.
- Locate each manifest under `raw/<dataset>/<date_loaded>/`.
- Review the source system, extraction timestamp, filenames, and row counts.
- Verify that counts_match is true for all three datasets.

## Data Cleaning (Silver Layer)

- Build and start the Spark container using:
   `docker compose up -d --build spark-iceberg`
- Execute the Bronze-to-Silver transformation:
   `docker compose exec spark-iceberg spark-submit --master "local[4]" --driver-memory 6g /home/iceberg/jobs/bronze_to_silver.py`
- Review the cleaned Iceberg tables in the `silver` Glue namespace.
- Locate `silver/validation_manifest.json` in the `healthcare-lakehouse` S3 bucket.
- Review the Bronze and Silver record counts, duplicates removed, and FDA child table counts.