
import sys
import json
import boto3

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# 1. Get job parameters
args = getResolvedOptions(
    sys.argv,
    ["bucket_name", "manifest_key"]
)

bucket = args["bucket_name"]

silver_path = f"s3://{bucket}/silver/staffing/"

# Enable only after verifying a complete source snapshot
ALLOW_SNAPSHOT_DELETES = False

# 2. Initialize Spark
spark = SparkSession.builder.getOrCreate()

spark.conf.set(
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed",
    "true"
)

s3 = boto3.client("s3")


def main():

    # 3. Read Bronze manifest
    response = s3.get_object(
        Bucket=bucket,
        Key=args["manifest_key"]
    )

    manifest = json.loads(response["Body"].read())

    files = [
        file for file in manifest["files"]
        if file["dataset_type"] == "staffing"
    ]

    if not files:
        print("No new staffing files to process.")
        return

    if len(files) != 1:
        raise ValueError("Expected one staffing snapshot.")

    # 4. Read Bronze staffing CSV
    bronze_path = (
        f"s3://{bucket}/{files[0]['bronze_s3_key']}"
    )

    raw_df = spark.read.option(
        "header", True
    ).csv(bronze_path)

    print("Bronze staffing data loaded.")

    # 5. Employee and contract hours
    staff_types = [
        "RN", "LPN", "CNA", "NAtrn", "MedAide"
    ]

    employee_hours = sum(
        F.col(f"Hrs_{staff}_emp").cast("double")
        for staff in staff_types
    )

    contract_hours = sum(
        F.col(f"Hrs_{staff}_ctr").cast("double")
        for staff in staff_types
    )

    # 6. Select and standardize required columns
    df = raw_df.select(
        F.trim(F.col("PROVNUM")).alias("CCN"),

        F.to_date(
            F.col("WorkDate"), "yyyyMMdd"
        ).alias("work_date"),

        F.trim(F.col("STATE")).alias("state"),

        F.col("MDScensus").cast("double").alias("mds_census"),

        F.col("Hrs_RN").cast("double").alias("hrs_rn"),

        F.col("Hrs_LPN").cast("double").alias("hrs_lpn"),

        F.col("Hrs_CNA").cast("double").alias("hrs_cna"),

        F.col("Hrs_NAtrn").cast("double").alias("hrs_na_trn"),

        F.col("Hrs_MedAide").cast("double").alias("hrs_med_aide"),

        employee_hours.alias("employee_hours"),

        contract_hours.alias("contract_hours")
    )

    # 7. Standardize CCN
    df = df.withColumn(
        "CCN",
        F.when(
            F.length("CCN").between(1, 5),
            F.lpad("CCN", 6, "0")
        ).otherwise(F.col("CCN"))
    )

    # 8. Flag LPN anomalies based on Mercy's profiling
    df = df.withColumn(
        "hrs_lpn_anomaly",
        F.col("hrs_lpn") > 647.50
    )

    df = df.cache()

    # 9. Validate data
    row_count = df.count()

    if row_count == 0:
        raise ValueError("Staffing dataset is empty.")

    invalid_records = df.filter(
        F.col("CCN").isNull()
        | ~F.col("CCN").rlike("^[A-Za-z0-9]{6}$")
        | F.col("work_date").isNull()
        | F.col("state").isNull()
        | F.col("mds_census").isNull()
        | (F.col("mds_census") < 0)
        | ~F.col("work_date").between(
            "2024-04-01", "2024-06-30"
        )
    ).count()

    if invalid_records > 0:
        raise ValueError(
            f"Invalid staffing records: {invalid_records}"
        )

    duplicates = (
        df.groupBy("CCN", "work_date")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicates > 0:
        raise ValueError(
            f"Duplicate staffing keys: {duplicates}"
        )

    print(f"Validated records: {row_count}")

    # 10. Create Delta table or perform MERGE
    if DeltaTable.isDeltaTable(spark, silver_path):

        target = DeltaTable.forPath(spark, silver_path)

        key_columns = ["CCN", "work_date"]

        change_condition = "NOT (" + " AND ".join(
            f"target.`{column}` <=> source.`{column}`"
            for column in df.columns
            if column not in key_columns
        ) + ")"

        merge = target.alias("target").merge(
            df.alias("source"),
            """
            target.CCN = source.CCN
            AND target.work_date = source.work_date
            """
        ).whenMatchedUpdateAll(
            condition=change_condition
        ).whenNotMatchedInsertAll()

        # Delete only within a verified complete quarter
        if ALLOW_SNAPSHOT_DELETES:

            merge = merge.whenNotMatchedBySourceDelete(
                condition="""
                target.work_date >= DATE '2024-04-01'
                AND target.work_date <= DATE '2024-06-30'
                """
            )

        merge.execute()

        print("Incremental MERGE completed.")

    else:

        df.write.format("delta").option(
            "delta.enableChangeDataFeed", "true"
        ).mode("errorifexists").save(silver_path)

        print("Staffing Delta table created.")

    df.unpersist()

    print("Staffing Silver processing completed successfully!")


main()
