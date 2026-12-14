import json
import unicodedata

import boto3

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StringType,
    StructType,
    StructField,
    ArrayType
)


# ==================================================
# SPARK AND S3 CONFIGURATION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Healthcare Bronze to Silver")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "400")
spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

BUCKET = "healthcare-lakehouse"

s3 = boto3.client(
    "s3",
    endpoint_url="http://floci:4566",
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

spark.sql("""
    CREATE NAMESPACE IF NOT EXISTS glue.silver
    LOCATION 's3://healthcare-lakehouse/silver/'
""")

validation = []


# ==================================================
# HELPER FUNCTIONS
# ==================================================

@F.udf(StringType())
def normalize_name(value):
    if value is None:
        return None

    value = unicodedata.normalize("NFKD", value)

    value = "".join(
        char for char in value
        if not unicodedata.combining(char)
    )

    return " ".join(value.upper().split()) or None


def read_manifest(dataset):
    paginator = s3.get_paginator("list_objects_v2")
    manifests = []

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=f"raw/{dataset}/"
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith("/manifest.json"):
                manifests.append(obj["Key"])

    if not manifests:
        raise RuntimeError(f"No manifest found for {dataset}")

    key = sorted(manifests)[-1]

    response = s3.get_object(
        Bucket=BUCKET,
        Key=key
    )

    manifest = json.loads(response["Body"].read())

    if not manifest["counts_match"]:
        raise RuntimeError(f"Bronze validation failed: {dataset}")

    return manifest


def read_csv(dataset):
    manifest = read_manifest(dataset)

    paths = [
        f"s3a://{BUCKET}/{file['s3_key']}"
        for file in manifest["files"]
    ]

    df = (
        spark.read
        .option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("inferSchema", "false")
        .csv(paths)
    )

    return df, manifest["extracted_count"]


def write_iceberg(df, table):
    (
        df.writeTo(f"glue.silver.{table}")
        .using("iceberg")
        .createOrReplace()
    )

    print(f"Created silver.{table}", flush=True)


# ==================================================
# DATASET 1: MEDICARE PART D SPENDING
# ==================================================

spending, spending_baseline = read_csv(
    "part_d_spending"
)

# Remove exact duplicate source records
spending = spending.dropDuplicates()

spending_clean_count = spending.count()

spending_duplicates = (
    spending_baseline - spending_clean_count
)

# Normalize join keys and manufacturer count
spending = (
    spending
    .withColumn("tot_mftr", F.col("tot_mftr").cast("int"))
    .withColumn("brand_key", normalize_name(F.col("brnd_name")))
    .withColumn("generic_key", normalize_name(F.col("gnrc_name")))
)

# Set explicit data types for annual attributes
for year in range(2020, 2025):

    for metric in [
        "tot_clms",
        "tot_benes"
    ]:
        column = f"{metric}_{year}"

        spending = spending.withColumn(
            column,
            F.col(column).cast("long")
        )

    for metric in [
        "tot_spndng",
        "tot_dsg_unts",
        "avg_spnd_per_dsg_unt_wghtd",
        "avg_spnd_per_clm",
        "avg_spnd_per_bene"
    ]:
        column = f"{metric}_{year}"

        spending = spending.withColumn(
            column,
            F.col(column).cast("decimal(24, 8)")
        )

# Convert spending change attributes
for column in [
    "chg_avg_spnd_per_dsg_unt_23_24",
    "cagr_avg_spnd_per_dsg_unt_20_24"
]:
    spending = spending.withColumn(
        column,
        F.col(column).cast("decimal(24, 8)")
    )

# Reshape spending data into annual records
metrics = [
    "tot_spndng",
    "tot_dsg_unts",
    "tot_clms",
    "tot_benes",
    "avg_spnd_per_dsg_unt_wghtd",
    "avg_spnd_per_clm",
    "avg_spnd_per_bene",
    "outlier_flag"
]

annual_spending = []

for year in range(2020, 2025):

    annual = spending.select(
        "brnd_name",
        "gnrc_name",
        "brand_key",
        "generic_key",
        "tot_mftr",
        "mftr_name",
        F.lit(year).alias("year"),
        *[
            F.col(f"{metric}_{year}").alias(metric)
            for metric in metrics
        ],
        "chg_avg_spnd_per_dsg_unt_23_24",
        "cagr_avg_spnd_per_dsg_unt_20_24"
    )

    annual_spending.append(annual)

spending_long = annual_spending[0]

for annual in annual_spending[1:]:
    spending_long = spending_long.unionByName(annual)

write_iceberg(spending_long, "part_d_spending")

spending_silver_count = spark.table(
    "glue.silver.part_d_spending"
).count()

validation.append({
    "dataset": "part_d_spending",
    "bronze_count": spending_baseline,
    "duplicates_removed": spending_duplicates,
    "clean_source_count": spending_clean_count,
    "silver_count": spending_silver_count,
    "expected_silver_count": spending_clean_count * 5,
    "counts_match": spending_silver_count == spending_clean_count * 5
})


# ==================================================
# DATASET 2: OPENFDA DRUG LABELS
# ==================================================

fda_manifest = read_manifest("fda_drug_labels")

fda_paths = [
    f"s3a://{BUCKET}/{file['s3_key']}"
    for file in fda_manifest["files"]
]

fda_baseline = fda_manifest["extracted_count"]

# Explicit schema for relevant FDA attributes
fda_schema = StructType([
    StructField(
        "_id",
        StructType([
            StructField("$oid", StringType(), True)
        ]),
        True
    ),
    StructField("id", StringType(), True),
    StructField("set_id", StringType(), True),
    StructField("version", StringType(), True),
    StructField("effective_time", StringType(), True),

    StructField(
        "boxed_warning",
        ArrayType(StringType()),
        True
    ),

    StructField(
        "openfda",
        StructType([
            StructField(
                "brand_name",
                ArrayType(StringType()),
                True
            ),
            StructField(
                "generic_name",
                ArrayType(StringType()),
                True
            )
        ]),
        True
    )
])

fda = (
    spark.read
    .schema(fda_schema)
    .json(fda_paths)
)

# Flatten nested JSON attributes
fda = fda.select(
    F.coalesce(
        F.col("id"),
        F.col("_id").getField("$oid")
    ).alias("label_id"),

    "set_id",

    F.col("version").cast("int").alias("version"),

    F.to_date(
        F.col("effective_time"),
        "yyyyMMdd"
    ).alias("effective_date"),

    F.col("openfda.brand_name").alias("brand_names"),
    F.col("openfda.generic_name").alias("generic_names"),

    "boxed_warning"
)

# Keep one record per unique label ID
label_window = (
    Window
    .partitionBy("label_id")
    .orderBy(
        F.col("effective_date").desc_nulls_last(),
        F.col("version").desc_nulls_last(),
        F.sha2(F.to_json(F.struct("*")), 256)
    )
)

fda = (
    fda
    .withColumn("_row_number", F.row_number().over(label_window))
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

# Identify labels with boxed warnings
fda = fda.withColumn(
    "has_boxed_warning",
    F.coalesce(
        F.exists(
            F.col("boxed_warning"),
            lambda warning: F.length(F.trim(warning)) > 0
        ),
        F.lit(False)
    )
)

# FDA parent table
fda_labels = fda.select(
    "label_id",
    "set_id",
    "version",
    "effective_date",
    "brand_names",
    "generic_names",
    "boxed_warning",
    "has_boxed_warning"
)

write_iceberg(fda_labels, "fda_drug_labels")

fda_clean_count = spark.table(
    "glue.silver.fda_drug_labels"
).count()

fda_duplicates = fda_baseline - fda_clean_count

# Read cleaned FDA table for child table creation
fda = spark.table("glue.silver.fda_drug_labels")


# FDA brand names child table
brand_names = (
    fda
    .select(
        "label_id",
        F.explode("brand_names").alias("brand_name")
    )
    .withColumn(
        "brand_key",
        normalize_name(F.col("brand_name"))
    )
    .filter(F.col("brand_key").isNotNull())
    .dropDuplicates(["label_id", "brand_key"])
)

write_iceberg(brand_names, "fda_brand_names")


# FDA generic names child table
generic_names = (
    fda
    .select(
        "label_id",
        F.explode("generic_names").alias("generic_name")
    )
    .withColumn(
        "generic_key",
        normalize_name(F.col("generic_name"))
    )
    .filter(F.col("generic_key").isNotNull())
    .dropDuplicates(["label_id", "generic_key"])
)

write_iceberg(generic_names, "fda_generic_names")


# FDA boxed warnings child table
boxed_warnings = (
    fda
    .select(
        "label_id",
        F.explode("boxed_warning").alias("warning_text")
    )
    .filter(F.length(F.trim("warning_text")) > 0)
    .dropDuplicates()
)

write_iceberg(boxed_warnings, "fda_boxed_warnings")


# Record FDA validation counts
validation.append({
    "dataset": "fda_drug_labels",
    "bronze_count": fda_baseline,
    "duplicate_label_ids_removed": fda_duplicates,
    "silver_count": fda_clean_count,

    "brand_name_count": spark.table(
        "glue.silver.fda_brand_names"
    ).count(),

    "generic_name_count": spark.table(
        "glue.silver.fda_generic_names"
    ).count(),

    "boxed_warning_count": spark.table(
        "glue.silver.fda_boxed_warnings"
    ).count()
})


# ==================================================
# DATASET 3: MEDICARE PART D PRESCRIBERS
# ==================================================

prescribers, prescriber_baseline = read_csv(
    "part_d_prescribers_top10"
)

# Remove exact duplicate source records
prescribers = prescribers.dropDuplicates()

# Set explicit data types
integer_columns = [
    "tot_clms",
    "tot_day_suply",
    "tot_benes",
    "ge65_tot_clms",
    "ge65_tot_day_suply",
    "ge65_tot_benes"
]

decimal_columns = [
    "tot_30day_fills",
    "tot_drug_cst",
    "ge65_tot_30day_fills",
    "ge65_tot_drug_cst"
]

for column in integer_columns:
    prescribers = prescribers.withColumn(
        column,
        F.col(column).cast("long")
    )

for column in decimal_columns:
    prescribers = prescribers.withColumn(
        column,
        F.col(column).cast("decimal(20, 4)")
    )

prescribers = prescribers.withColumn(
    "year",
    F.col("year").cast("int")
)

# Normalize join keys
prescribers = (
    prescribers
    .withColumn(
        "brand_key",
        normalize_name(F.col("brnd_name"))
    )
    .withColumn(
        "generic_key",
        normalize_name(F.col("gnrc_name"))
    )
    .withColumn(
        "prscrbr_state_abrvtn",
        F.upper(F.trim(F.col("prscrbr_state_abrvtn")))
    )
    .withColumn(
        "prscrbr_state_fips",
        F.when(
            F.trim(F.col("prscrbr_state_fips")).rlike("^[0-9]{1,2}$"),
            F.lpad(F.trim(F.col("prscrbr_state_fips")), 2, "0")
        ).otherwise(F.col("prscrbr_state_fips"))
    )
)

write_iceberg(prescribers, "part_d_prescribers")

prescriber_silver_count = spark.table(
    "glue.silver.part_d_prescribers"
).count()

prescriber_duplicates = (
    prescriber_baseline - prescriber_silver_count
)

validation.append({
    "dataset": "part_d_prescribers",
    "bronze_count": prescriber_baseline,
    "duplicates_removed": prescriber_duplicates,
    "silver_count": prescriber_silver_count
})


# ==================================================
# VALIDATION MANIFEST
# ==================================================

s3.put_object(
    Bucket=BUCKET,
    Key="silver/validation_manifest.json",
    Body=json.dumps(validation, indent=4),
    ContentType="application/json"
)

print("\nSILVER VALIDATION RESULTS")
print(json.dumps(validation, indent=4))

print("\nBRONZE TO SILVER TRANSFORMATION COMPLETE")

spark.stop()