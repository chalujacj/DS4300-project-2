import json

import boto3

from pyspark.sql import SparkSession
from pyspark.sql import functions as F



spark = (
    SparkSession.builder
    .appName("Healthcare Silver to Gold")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "400")
spark.conf.set("spark.sql.ansi.enabled", "false")

BUCKET = "healthcare-lakehouse"

s3 = boto3.client(
    "s3",
    endpoint_url="http://floci:4566",
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1"
)

spark.sql("""
    CREATE NAMESPACE IF NOT EXISTS glue.gold
    LOCATION 's3://healthcare-lakehouse/gold/'
""")

drug_keys = ["brand_key", "generic_key"]

join_results = {}


# ==================================================
# HELPER FUNCTIONS
# ==================================================

def match_key(column):
    # Extra cleanup for the FDA join only: CMS and FDA spell some
    # drug names differently (e.g. "OXYCODONE HCL" vs
    # "OXYCODONE HYDROCHLORIDE", "A/B" vs "A AND B")
    key = F.regexp_replace(column, "/", " AND ")
    key = F.regexp_replace(key, "[^A-Z0-9 ]", " ")
    key = F.regexp_replace(key, "\\bHCL\\b", "HYDROCHLORIDE")
    key = F.regexp_replace(key, "\\bHBR\\b", "HYDROBROMIDE")
    return F.trim(F.regexp_replace(key, "\\s+", " "))


def write_iceberg(df, table):
    (
        df.writeTo(f"glue.gold.{table}")
        .using("iceberg")
        .createOrReplace()
    )

    print(f"Created gold.{table}", flush=True)


def sql_count(query):
    return spark.sql(query).first()[0]


# ==================================================
# PRESCRIBER CLAIMS
# ==================================================
# The silver prescriber table has tens of millions of rows. Aggregate it
# once to one row per state, specialty, year and drug, then reuse that
# smaller table for every join and gold table below.

prescriber_claims = (
    spark.table("glue.silver.part_d_prescribers")
    .withColumn(
        "specialty",
        F.coalesce(F.col("prscrbr_type"), F.lit("Unknown"))
    )
    .groupBy(
        F.col("prscrbr_state_abrvtn").alias("state"),
        "specialty",
        "year",
        "brand_key",
        "generic_key"
    )
    .agg(
        F.sum("tot_clms").alias("claims"),
        F.first("brnd_name").alias("brand_name"),
        F.first("gnrc_name").alias("generic_name")
    )
    .cache()
)

# One row per drug, with its total claims in the selected states
drugs = (
    prescriber_claims
    .filter(
        F.col("brand_key").isNotNull()
        & F.col("generic_key").isNotNull()
    )
    .groupBy(*drug_keys)
    .agg(
        F.first("brand_name").alias("brand_name"),
        F.first("generic_name").alias("generic_name"),
        F.sum("claims").alias("total_claims_2020_2024")
    )
)


# ==================================================
# JOIN 1: DRUGS -> OPENFDA LABELS
# ==================================================
# Match on brand name and on generic name. A drug has a boxed warning if
# ANY label it matches has one. Drugs that match no label are "unknown",
# not "no".

labels = (
    spark.table("glue.silver.fda_drug_labels")
    .select(
        "label_id",
        F.col("has_boxed_warning").cast("int").alias("boxed")
    )
)

# One row per FDA brand name: number of labels, and whether any is boxed
fda_by_brand = (
    spark.table("glue.silver.fda_brand_names")
    .join(labels, "label_id")
    .groupBy(match_key(F.col("brand_key")).alias("brand_match"))
    .agg(
        F.count("label_id").alias("brand_labels"),
        F.max("boxed").alias("brand_boxed")
    )
)

# One row per FDA generic name: number of labels, and whether any is boxed
fda_by_generic = (
    spark.table("glue.silver.fda_generic_names")
    .join(labels, "label_id")
    .groupBy(match_key(F.col("generic_key")).alias("generic_match"))
    .agg(
        F.count("label_id").alias("generic_labels"),
        F.max("boxed").alias("generic_boxed")
    )
)

drugs = (
    drugs
    .withColumn("brand_match", match_key(F.col("brand_key")))
    .withColumn("generic_match", match_key(F.col("generic_key")))
    .join(fda_by_brand, "brand_match", "left")
    .join(fda_by_generic, "generic_match", "left")
    .withColumn(
        "boxed_warning_status",
        F.when(
            (F.col("brand_boxed") == 1) | (F.col("generic_boxed") == 1),
            "yes"
        )
        .when(
            F.col("brand_labels").isNotNull()
            | F.col("generic_labels").isNotNull(),
            "no"
        )
        .otherwise("unknown")
    )
    .drop("brand_match", "generic_match", "brand_boxed", "generic_boxed")
)


# ==================================================
# JOIN 2: DRUGS -> NATIONAL SPENDING
# ==================================================
# Use only the "Overall" row for each drug (all manufacturers combined).
# The per-manufacturer rows would double count.

spending = (
    spark.table("glue.silver.part_d_spending")
    .filter(F.upper(F.trim(F.col("mftr_name"))) == "OVERALL")
    .filter(F.col("year").isin(2020, 2024))
)

# One row per drug, with 2020 and 2024 side by side
spending_by_drug = (
    spending
    .groupBy(*drug_keys)
    .pivot("year", [2020, 2024])
    .agg(
        F.first("avg_spnd_per_dsg_unt_wghtd").alias("spend_per_dose"),
        F.first("avg_spnd_per_clm").alias("spend_per_claim")
    )
    .withColumnRenamed("2020_spend_per_dose", "spend_per_dose_2020")
    .withColumnRenamed("2024_spend_per_dose", "spend_per_dose_2024")
    .withColumnRenamed("2020_spend_per_claim", "spend_per_claim_2020")
    .withColumnRenamed("2024_spend_per_claim", "spend_per_claim_2024")
)

drug_summary = (
    drugs
    .join(spending_by_drug, drug_keys, "left")
    .withColumn(
        "spend_per_dose_change",
        F.col("spend_per_dose_2024") / F.col("spend_per_dose_2020") - 1
    )
    .withColumn(
        "spend_per_claim_change",
        F.col("spend_per_claim_2024") / F.col("spend_per_claim_2020") - 1
    )
    .withColumn(
        "is_boxed",
        F.col("boxed_warning_status") == "yes"
    )
    # Q1: boxed-warning drugs whose spending per dose rose at least 10%
    .withColumn(
        "qualifies_q1",
        F.col("is_boxed")
        & F.coalesce(F.col("spend_per_dose_change") >= 0.10, F.lit(False))
    )
)

write_iceberg(drug_summary, "drug_summary")

drug_summary = spark.table("glue.gold.drug_summary")


# ==================================================
# UNMATCHED ROWS
# ==================================================

join_results["drugs_in_prescriber_data"] = drug_summary.count()

join_results["drugs_without_fda_label"] = drug_summary.filter(
    F.col("boxed_warning_status") == "unknown"
).count()

join_results["fda_labels_never_matched"] = (
    spark.table("glue.silver.fda_drug_labels").count()
    - spark.table("glue.silver.fda_brand_names")
    .withColumn("brand_match", match_key(F.col("brand_key")))
    .join(
        drug_summary.withColumn("brand_match", match_key(F.col("brand_key"))),
        "brand_match"
    )
    .select("label_id")
    .union(
        spark.table("glue.silver.fda_generic_names")
        .withColumn("generic_match", match_key(F.col("generic_key")))
        .join(
            drug_summary.withColumn("generic_match", match_key(F.col("generic_key"))),
            "generic_match"
        )
        .select("label_id")
    )
    .distinct()
    .count()
)

join_results["drugs_without_spending"] = drug_summary.filter(
    F.col("spend_per_dose_2020").isNull()
    & F.col("spend_per_dose_2024").isNull()
    & F.col("spend_per_claim_2020").isNull()
    & F.col("spend_per_claim_2024").isNull()
).count()

join_results["spending_drugs_never_matched"] = (
    spending_by_drug
    .join(drug_summary, drug_keys, "left_anti")
    .count()
)

join_results["boxed_warning_drugs"] = drug_summary.filter("is_boxed").count()

join_results["qualifying_q1_drugs"] = drug_summary.filter("qualifies_q1").count()


# ==================================================
# GOLD TABLE FOR Q1: ONE ROW PER STATE PER YEAR
# ==================================================

state_boxed_share = (
    prescriber_claims
    .join(
        drug_summary.select(*drug_keys, "is_boxed", "qualifies_q1"),
        drug_keys,
        "left"
    )
    .groupBy("state", "year")
    .agg(
        F.sum("claims").alias("total_claims"),
        F.sum(
            F.when(F.col("is_boxed"), F.col("claims")).otherwise(0)
        ).alias("boxed_claims"),
        F.sum(
            F.when(F.col("qualifies_q1"), F.col("claims")).otherwise(0)
        ).alias("qualifying_claims")
    )
    .withColumn(
        "qualifying_share",
        F.col("qualifying_claims") / F.col("total_claims")
    )
)

write_iceberg(state_boxed_share, "state_boxed_share")


# ==================================================
# GOLD TABLE FOR Q2: SPECIALTY CLAIMS FOR THE TOP 10
# BOXED-WARNING DRUGS
# ==================================================
# Top 10 by claims in the selected states, 2020-2024. Only drugs with
# spending per claim in both 2020 and 2024 can be compared, so only
# those are eligible.

top_drugs = (
    drug_summary
    .filter(
        F.col("is_boxed")
        & F.col("spend_per_claim_2020").isNotNull()
        & F.col("spend_per_claim_2024").isNotNull()
    )
    .orderBy(F.col("total_claims_2020_2024").desc())
    .limit(10)
    .select(
        *drug_keys,
        "brand_name",
        "generic_name",
        "total_claims_2020_2024",
        "spend_per_claim_2020",
        "spend_per_claim_2024",
        "spend_per_claim_change"
    )
)

specialty_drug_claims = (
    prescriber_claims
    .groupBy(*drug_keys, "specialty")
    .agg(F.sum("claims").alias("specialty_claims"))
    .join(top_drugs, drug_keys)
    .withColumn(
        "share_of_drug_claims",
        F.col("specialty_claims") / F.col("total_claims_2020_2024")
    )
)

write_iceberg(specialty_drug_claims, "specialty_drug_claims")


# ==================================================
# STEP 6: VALIDATION CHECKS
# ==================================================

expected_state_rows = (
    prescriber_claims.select("state").distinct().count()
    * prescriber_claims.select("year").distinct().count()
)

checks = {
    "drug_summary_null_keys": sql_count("""
        SELECT count(*) FROM glue.gold.drug_summary
        WHERE brand_key IS NULL OR generic_key IS NULL
    """),

    "drug_summary_duplicate_keys": sql_count("""
        SELECT count(*) FROM (
            SELECT brand_key, generic_key FROM glue.gold.drug_summary
            GROUP BY brand_key, generic_key HAVING count(*) > 1
        )
    """),

    "state_share_duplicate_state_years": sql_count("""
        SELECT count(*) FROM (
            SELECT state, year FROM glue.gold.state_boxed_share
            GROUP BY state, year HAVING count(*) > 1
        )
    """),

    "state_share_rows": sql_count(
        "SELECT count(*) FROM glue.gold.state_boxed_share"
    ),

    "state_share_expected_rows": expected_state_rows,

    "state_share_total_claims": sql_count(
        "SELECT sum(total_claims) FROM glue.gold.state_boxed_share"
    ),

    "silver_prescriber_total_claims": sql_count(
        "SELECT sum(tot_clms) FROM glue.silver.part_d_prescribers"
    ),

    "specialty_duplicate_drug_specialties": sql_count("""
        SELECT count(*) FROM (
            SELECT brand_key, generic_key, specialty
            FROM glue.gold.specialty_drug_claims
            GROUP BY brand_key, generic_key, specialty HAVING count(*) > 1
        )
    """),

    "specialty_top_drugs": sql_count("""
        SELECT count(DISTINCT brand_key, generic_key)
        FROM glue.gold.specialty_drug_claims
    """)
}

checks["all_passed"] = (
    checks["drug_summary_null_keys"] == 0
    and checks["drug_summary_duplicate_keys"] == 0
    and checks["state_share_duplicate_state_years"] == 0
    and checks["state_share_rows"] == checks["state_share_expected_rows"]
    and checks["state_share_total_claims"] == checks["silver_prescriber_total_claims"]
    and checks["specialty_duplicate_drug_specialties"] == 0
    and checks["specialty_top_drugs"] == 10
)


# ==================================================
# VALIDATION MANIFEST
# ==================================================

manifest = {
    "row_counts": {
        "gold.drug_summary": drug_summary.count(),
        "gold.state_boxed_share": checks["state_share_rows"],
        "gold.specialty_drug_claims": spark.table(
            "glue.gold.specialty_drug_claims"
        ).count()
    },
    "join_results": join_results,
    "checks": checks
}

s3.put_object(
    Bucket=BUCKET,
    Key="gold/validation_manifest.json",
    Body=json.dumps(manifest, indent=4, default=str),
    ContentType="application/json"
)

print("\nGOLD VALIDATION RESULTS")
print(json.dumps(manifest, indent=4, default=str))

print("\nSILVER TO GOLD TRANSFORMATION COMPLETE")

spark.stop()
