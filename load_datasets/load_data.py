import ijson
from pathlib import Path
from pymongo import MongoClient

client = MongoClient("mongodb://localhost:27017/")
db = client["healthcare"]
collection = db["fda_drug_labels"]

client.admin.command("ping")
print("Successfully connected to MongoDB")

if collection.find_one() is not None:
    raise RuntimeError("FDA collection already contains data")

BATCH_SIZE = 500
total = 0

for path in sorted(Path("data/fda").glob("*.json")):
    count = 0
    batch = []

    with open(path, "rb") as file:
        for record in ijson.items(file, "results.item", use_float=True):
            batch.append(record)
            count += 1

            if len(batch) == BATCH_SIZE:
                collection.insert_many(batch)
                batch = []

        if batch:
            collection.insert_many(batch)

    total += count
    print(f"Loaded {count:,} documents from {path.name}")

print(f"Total imported: {total:,}")
print(f"Baseline count: {collection.count_documents({}):,}")

client.close()