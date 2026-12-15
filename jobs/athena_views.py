
import time

import boto3
import pandas as pd


athena_client = boto3.client("athena")


# ==================================================
# HELPER FUNCTIONS
# ==================================================

def athena(sql, database="gold"):
    #same helper as the class lab: start a query, wait for it to
    #finish, and return its rows as a DataFrame
    qid = athena_client.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
    )["QueryExecutionId"]

    while True:
        status = athena_client.get_query_execution(
            QueryExecutionId=qid
        )["QueryExecution"]["Status"]

        if status["State"] not in ("QUEUED", "RUNNING"):
            break

        time.sleep(0.5)

    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"{status['State']}: {status.get('StateChangeReason')}")

    rows = athena_client.get_query_results(
        QueryExecutionId=qid
    )["ResultSet"]["Rows"]

    values = [[col.get("VarCharValue") for col in row["Data"]] for row in rows]

    return pd.DataFrame(values[1:], columns=values[0]) if values else pd.DataFrame()


# ==================================================
# VIEWS
# ==================================================

views = {

    #Q1: change in each state's share of claims for qualifying
    #boxed-warning drugs, 2020 to 2024
    "v_q1_state_share_change": """
        WITH annual_shares AS (
            SELECT
                state,
                year,
                1.0 * qualifying_claims /
                    NULLIF(boxed_claims, 0) AS share
            FROM state_boxed_share
        )
        SELECT
            state,
            MAX(CASE WHEN year = 2020 THEN share END) AS share_2020,
            MAX(CASE WHEN year = 2024 THEN share END) AS share_2024,
            100 * (
                MAX(CASE WHEN year = 2024 THEN share END)
                - MAX(CASE WHEN year = 2020 THEN share END)
            ) AS change_percentage_points
        FROM annual_shares
        GROUP BY state
    """,
    #Q2 part 1: top 10 boxed-warning drugs and their change in
    #national spending per claim, 2020 to 2024
    "v_q2_top10_spend_change": """
        SELECT DISTINCT
            brand_name,
            generic_name,
            total_claims_2020_2024,
            spend_per_claim_2020,
            spend_per_claim_2024,
            100 * spend_per_claim_change AS spend_per_claim_change_pct
        FROM specialty_drug_claims
    """,

    #Q2 part 2: the three specialties with the most claims for each
    #of the top 10 drugs
    "v_q2_top_specialties": """
        SELECT brand_name, generic_name, specialty, specialty_claims,
               100 * share_of_drug_claims AS share_of_drug_claims_pct,
               specialty_rank
        FROM (
            SELECT *,
                   row_number() OVER (
                       PARTITION BY brand_key, generic_key
                       ORDER BY specialty_claims DESC
                   ) AS specialty_rank
            FROM specialty_drug_claims
        )
        WHERE specialty_rank <= 3
    """
}

#how to sort each view's results when printing them
order_by = {
    "v_q1_state_share_change": "change_percentage_points DESC",
    "v_q2_top10_spend_change": "spend_per_claim_change_pct DESC",
    "v_q2_top_specialties": "brand_name, specialty_rank"
}

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)

for name, sql in views.items():

    try:
        athena(f"CREATE OR REPLACE VIEW {name} AS {sql}")
        print(f"\nCreated view gold.{name}")
        results = athena(f"SELECT * FROM {name} ORDER BY {order_by[name]}")

    except RuntimeError as error:
        #fall back to a saved (named) query if views are not supported
        print(f"\nCould not create view {name} ({error})")

        athena_client.create_named_query(
            Name=name,
            Database="gold",
            QueryString=sql
        )
        print(f"Saved named query {name}")

        results = athena(f"SELECT * FROM ({sql}) ORDER BY {order_by[name]}")

    print(results.to_string(index=False))

print("\nATHENA VIEWS COMPLETE")