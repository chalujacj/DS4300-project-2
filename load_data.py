import csv
import ijson
from pathlib import Path
from pymongo import MongoClient

client = MongoClient("mongodb://localhost:27017/")
db = client["healthcare"]

client.admin.command("ping")
print("Successfully connected to MongoDB")

BATCH_SIZE = 10000


def load_csv(path, collection, year=None):
    count = 0
    batch = []

    with open(path, encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)

        for row in reader:
            if year is not None:
                row["year"] = year

            batch.append(row)
            count += 1

            if len(batch) == BATCH_SIZE:
                collection.insert_many(batch)
                batch = []

            if count % 1000000 == 0:
                print(f"Progress: {count:,} documents", flush=True)

        if batch:
            collection.insert_many(batch)

    print(f"Loaded {count:,} documents from {path.name}")


def load_fda(path, collection):
    count = 0
    batch = []

    with open(path, "rb") as file:
        for record in ijson.items(file, "results.item", use_float=True):
            batch.append(record)
            count += 1

            if len(batch) == 500:
                collection.insert_many(batch)
                batch = []

        if batch:
            collection.insert_many(batch)

    print(f"Loaded {count:,} documents from {path.name}")


# Prevent accidentally importing the same data twice
collections = [
    "part_d_prescribers",
    "part_d_spending",
    "fda_drug_labels"
]

for name in collections:
    if db[name].find_one() is not None:
        raise RuntimeError(f"{name} already contains data")


# Medicare Part D Prescribers
for year in range(2020, 2025):
    path = Path(
        f"data/prescribers/"
        f"Medicare_Part_D_Prescribers_by_Provider_and_Drug_{year}.csv"
    )

    load_csv(path, db["part_d_prescribers"], year)


# Medicare Part D Spending
path = Path(
    "data/spending/Medicare_Part_D_Spending_by_Drug_2024.csv"
)

load_csv(path, db["part_d_spending"])


# openFDA Drug Labels
for path in sorted(Path("data/fda").glob("*.json")):
    load_fda(path, db["fda_drug_labels"])


# Baseline document counts
print("\nBASELINE DOCUMENT COUNTS")

for name in collections:
    count = db[name].count_documents({})
    print(f"{name}: {count:,} documents")

client.close()
