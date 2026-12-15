import json

import boto3

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

#drug to trace
BRAND = "ELIQUIS"
YEAR = 2024

# ==================================================
# SPARK AND S3 CONFIGURATION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Healthcare Record Traces")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BUCKET = "healthcare-lakehouse"

s3 = boto3.client(
    "s3",
    endpoint_url="http://floci:4566",
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)


# ==================================================
# HELPER FUNCTIONS
# ==================================================

def bronze_paths(dataset):
    # Files listed in the newest bronze manifest for this dataset
    keys = []

    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET,
        Prefix=f"raw/{dataset}/"
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith("/manifest.json"):
                keys.append(obj["Key"])

    manifest = json.loads(
        s3.get_object(Bucket=BUCKET, Key=sorted(keys)[-1])["Body"].read()
    )
    
    paths = []

    for file in manifest["files"]:
        paths.append(f"s3a://{BUCKET}/{file['s3_key']}")

    return paths

def show(title, df):
    print(f"\n----- {title} -----", flush=True)
    df.show(truncate=80, vertical=True)


# ==================================================
# RECORD 1: PRESCRIBER CLAIMS
# ==================================================

#picking the prescriber with the most claims for the drug in that year
silver_claim = (
    spark.table("glue.silver.part_d_prescribers")
    .filter((F.col("brand_key") == BRAND) & (F.col("year") == YEAR))
    .orderBy(F.col("tot_clms").desc())
    .limit(1)
    .first()
)

npi = silver_claim["prscrbr_npi"]
state = silver_claim["prscrbr_state_abrvtn"]

print(f"\nRECORD 1: NPI {npi}, {BRAND}, {YEAR}, state {state}")

show(
    "Bronze (raw CSV in S3)",
    spark.read
    .option("header", "true")
    .option("multiLine", "true")
    .option("escape", '"')
    .csv(bronze_paths("part_d_prescribers_top10"))
    .filter(
        (F.col("prscrbr_npi") == npi)
        & (F.upper(F.trim(F.col("brnd_name"))) == BRAND)
        & (F.col("year") == str(YEAR))
    )
    .withColumn("bronze_file", F.input_file_name())
    .select("bronze_file", "prscrbr_npi", "prscrbr_state_abrvtn",
            "prscrbr_type", "brnd_name", "gnrc_name", "year", "tot_clms")
)

show(
    "Silver (glue.silver.part_d_prescribers)",
    spark.table("glue.silver.part_d_prescribers")
    .filter(
        (F.col("prscrbr_npi") == npi)
        & (F.col("brand_key") == BRAND)
        & (F.col("year") == YEAR)
    )
    .select("prscrbr_npi", "prscrbr_state_abrvtn", "prscrbr_type",
            "brand_key", "generic_key", "year", "tot_clms")
)

show(
    "Gold (glue.gold.state_boxed_share): the state-year row it counts toward",
    spark.table("glue.gold.state_boxed_share")
    .filter((F.col("state") == state) & (F.col("year") == YEAR))
)


# ==================================================
# RECORD 2: NATIONAL SPENDING
# ==================================================

print(f"\nRECORD 2: {BRAND} spending, Overall row")

show(
    "Bronze (raw CSV in S3, one wide row)",
    spark.read
    .option("header", "true")
    .option("multiLine", "true")
    .option("escape", '"')
    .csv(bronze_paths("part_d_spending"))
    .filter(
        (F.upper(F.trim(F.col("brnd_name"))) == BRAND)
        & (F.upper(F.trim(F.col("mftr_name"))) == "OVERALL")
    )
    .withColumn("bronze_file", F.input_file_name())
    .select("bronze_file", "brnd_name", "gnrc_name", "mftr_name",
            "avg_spnd_per_dsg_unt_wghtd_2020", "avg_spnd_per_dsg_unt_wghtd_2024",
            "avg_spnd_per_clm_2020", "avg_spnd_per_clm_2024")
)

show(
    "Silver (glue.silver.part_d_spending, one row per year)",
    spark.table("glue.silver.part_d_spending")
    .filter(
        (F.col("brand_key") == BRAND)
        & (F.upper(F.trim(F.col("mftr_name"))) == "OVERALL")
    )
    .select("brand_key", "generic_key", "mftr_name", "year",
            "avg_spnd_per_dsg_unt_wghtd", "avg_spnd_per_clm")
    .orderBy("year")
)

show(
    "Gold (glue.gold.drug_summary)",
    spark.table("glue.gold.drug_summary")
    .filter(F.col("brand_key") == BRAND)
)


# ==================================================
# RECORD 3: FDA LABEL
# ==================================================

#pick one label with this brand name (a boxed one if there is one)
label = (
    spark.table("glue.silver.fda_brand_names")
    .filter(F.col("brand_key") == BRAND)
    .join(spark.table("glue.silver.fda_drug_labels"), "label_id")
    .orderBy(F.col("has_boxed_warning").desc(), "label_id")
    .limit(1)
    .first()
)

label_id = label["label_id"]

print(f"\nRECORD 3: FDA label {label_id}")

show(
    "Bronze (raw JSON Lines in S3)",
    spark.read
    .schema(
        "id STRING, set_id STRING, "
        "openfda STRUCT<brand_name: ARRAY<STRING>, generic_name: ARRAY<STRING>>, "
        "boxed_warning ARRAY<STRING>"
    )
    .json(bronze_paths("fda_drug_labels"))
    .filter(F.col("id") == label_id)
    .withColumn("bronze_file", F.input_file_name())
    .select("bronze_file", "id", "set_id", "openfda.brand_name",
            "openfda.generic_name", "boxed_warning")
)

show(
    "Silver (glue.silver.fda_drug_labels)",
    spark.table("glue.silver.fda_drug_labels")
    .filter(F.col("label_id") == label_id)
    .select("label_id", "set_id", "version", "effective_date",
            "brand_names", "generic_names", "has_boxed_warning")
)

show(
    "Silver child tables (fda_brand_names, fda_generic_names)",
    spark.table("glue.silver.fda_brand_names")
    .filter(F.col("label_id") == label_id)
    .join(
        spark.table("glue.silver.fda_generic_names")
        .filter(F.col("label_id") == label_id),
        "label_id"
    )
)

show(
    "Gold (glue.gold.drug_summary): boxed-warning status from the label",
    spark.table("glue.gold.drug_summary")
    .filter(F.col("brand_key") == BRAND)
    .select("brand_key", "generic_key", "boxed_warning_status",
            "brand_labels", "generic_labels", "qualifies_q1")
)

print(f"\nSource lookups: NPI {npi}, label {label_id} (see README)")

spark.stop()
