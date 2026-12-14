import csv
import gzip
import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg
from pymongo import MongoClient
from bson.json_util import dumps

def upload_file(path, dataset):
    key = f"raw/{dataset}/{DATE_LOADED}/{path.name}"

    s3.upload_file(str(path), BUCKET, key)

    # Verify that the uploaded file has the expected size
    metadata = s3.head_object(Bucket=BUCKET, Key=key)

    if metadata["ContentLength"] != path.stat().st_size:
        raise RuntimeError(f"Upload validation failed: {key}")

    print(f"Uploaded {key}", flush=True)

    return key


def write_manifest(dataset, source, files, expected_count):
    actual_count = sum(file["row_count"] for file in files)

    manifest = {
        "dataset": dataset,
        "source_system": source,
        "extraction_time": EXTRACT_TIME,
        "date_loaded": DATE_LOADED,
        "expected_count": expected_count,
        "extracted_count": actual_count,
        "counts_match": actual_count == expected_count,
        "files": files
    }

    key = f"raw/{dataset}/{DATE_LOADED}/manifest.json"

    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(manifest, indent=4),
        ContentType="application/json"
    )

    print(f"{dataset}: {actual_count:,} records")

    if actual_count != expected_count:
        raise RuntimeError(f"Record count mismatch: {dataset}")

def extract_postgres(query, dataset, filename):
    files = []
    part = 1
    batch_size = 250000

    with tempfile.TemporaryDirectory() as temp_dir:
        with pg.cursor(name="export_cursor") as cursor:
            cursor.execute(query)

            while True:
                rows = cursor.fetchmany(batch_size)

                if not rows:
                    break

                columns = [column.name for column in cursor.description]

                path = Path(temp_dir) / (
                    f"{filename}_{part:04d}.csv.gz"
                )

                with gzip.open(
                    path,
                    "wt",
                    encoding="utf-8",
                    newline="",
                    compresslevel=1
                ) as file:
                    writer = csv.writer(
                        file,
                        quoting=csv.QUOTE_NOTNULL
                    )
                    writer.writerow(columns)
                    writer.writerows(rows)

                key = upload_file(path, dataset)

                files.append({
                    "filename": path.name,
                    "s3_key": key,
                    "row_count": len(rows)
                })

                path.unlink()
                part += 1

    return files

def extract_mongodb():
    dataset = "fda_drug_labels"
    collection = db[dataset]

    files = []
    batch = []
    part = 1
    batch_size = 5000

    def save_batch(batch, part, temp_dir):
        path = Path(temp_dir) / (
            f"drug_labels_{part:04d}.jsonl.gz"
        )

        with gzip.open(
            path,
            "wt",
            encoding="utf-8",
            compresslevel=1
        ) as file:
            for document in batch:
                file.write(dumps(document) + "\n")

        key = upload_file(path, dataset)

        files.append({
            "filename": path.name,
            "s3_key": key,
            "row_count": len(batch)
        })

        path.unlink()

    with tempfile.TemporaryDirectory() as temp_dir:
        for document in collection.find().batch_size(500):
            batch.append(document)

            if len(batch) == batch_size:
                save_batch(batch, part, temp_dir)
                batch = []
                part += 1

        if batch:
            save_batch(batch, part, temp_dir)

    write_manifest(
        dataset,
        "MongoDB",
        files,
        265657
    )

# PostgreSQL connection
pg = psycopg.connect(
    host="localhost",
    port=5432,
    dbname="healthcare",
    user="healthcare",
    password="healthcare_local"
)

# MongoDB connection
mongo = MongoClient("mongodb://localhost:27017/")
db = mongo["healthcare"]

# Floci S3 connection
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:4566",
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

BUCKET = "healthcare-lakehouse"
EXTRACT_TIME = datetime.now(timezone.utc).isoformat()
DATE_LOADED = datetime.now(timezone.utc).date().isoformat()

# Create bucket if it does not exist
buckets = s3.list_buckets()["Buckets"]

if BUCKET not in [bucket["Name"] for bucket in buckets]:
    s3.create_bucket(Bucket=BUCKET)

print(f"Connected to S3 bucket: {BUCKET}")

# Medicare Part D Prescribers - Top 10 States

# Establish the baseline count for the selected states
with pg.cursor() as cursor:
    cursor.execute(
        "SELECT COUNT(*) FROM part_d_prescribers_top10"
    )
    prescriber_baseline = cursor.fetchone()[0]

print(f"Prescriber baseline: {prescriber_baseline:,}")

prescriber_files = extract_postgres(
    "SELECT * FROM part_d_prescribers_top10",
    "part_d_prescribers_top10",
    "prescribers"
)

write_manifest(
    "part_d_prescribers_top10",
    "PostgreSQL",
    prescriber_files,
    prescriber_baseline
)

# Medicare Part D Spending
spending_files = extract_postgres(
    "SELECT * FROM part_d_spending",
    "part_d_spending",
    "spending"
)

write_manifest(
    "part_d_spending",
    "PostgreSQL",
    spending_files,
    14536
)

# FDA Drug Labels
extract_mongodb()

pg.close()
mongo.close()

print("Bronze extraction complete.")