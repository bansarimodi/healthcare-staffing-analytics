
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
    ["bucket_name", "manifest_key", "dataset_type"]
)

bucket = args["bucket_name"]
dataset_type = args["dataset_type"]

silver_path = f"s3://{bucket}/silver/{dataset_type}/"

# 2. Initialize Spark and S3
spark = SparkSession.builder.getOrCreate()

spark.conf.set(
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed",
    "true"
)

s3 = boto3.client("s3")


def main():

    # 3. Read manifest
    response = s3.get_object(
        Bucket=bucket,
        Key=args["manifest_key"]
    )

    manifest = json.loads(response["Body"].read())

    files = [
        file for file in manifest["files"]
        if file["dataset_type"] == dataset_type
    ]

    if not files:
        print(f"No new files for {dataset_type}")
        return

    if len(files) != 1:
        raise ValueError("Expected one source snapshot.")

    # 4. Read Bronze CSV
    bronze_path = (
        f"s3://{bucket}/{files[0]['bronze_s3_key']}"
    )

    raw_df = spark.read.option(
        "header", True
    ).csv(bronze_path)

    # 5. Provider Info transformations
    if dataset_type == "provider_info":

        df = raw_df.select(

            F.col("CMS Certification Number (CCN)")
            .alias("CCN"),

            F.col("Provider Name")
            .alias("provider_name"),

            F.col("State").alias("state"),

            F.col("Provider Type")
            .alias("provider_type"),

            F.col("Number of Certified Beds")
            .cast("integer").alias("certified_beds"),

            F.col("Average Number of Residents per Day")
            .cast("double").alias("average_residents_per_day"),

            F.to_date(
                F.col("Processing Date"),
                "yyyy-MM-dd"
            ).alias("processing_date")
        )

        df = df.withColumn(
            "residents_per_day_missing",
            F.col("average_residents_per_day").isNull()
        )

    # 6. Readmission transformations
    elif dataset_type == "readmission_performance":

        df = raw_df.select(

            F.col("CMS Certification Number (CCN)")
            .alias("CCN"),

            F.col("Provider Name")
            .alias("provider_name"),

            F.col("State").alias("state"),

            F.col(
                "Performance Period: FY 2022 Risk-Standardized Readmission Rate"
            ).cast("double").alias(
                "fy_2022_risk_standardized_readmission_rate"
            )
        )

    else:
        raise ValueError(f"Invalid dataset: {dataset_type}")

    # 7. Standardize CCN and state
    df = df.withColumn(
        "CCN", F.trim(F.col("CCN"))
    ).withColumn(
        "state", F.trim(F.col("state"))
    )

    df = df.withColumn(
        "CCN",
        F.when(
            F.length("CCN").between(1, 5),
            F.lpad("CCN", 6, "0")
        ).otherwise(F.col("CCN"))
    )

    # 8. Validate records
    row_count = df.count()

    if row_count == 0:
        raise ValueError("Dataset is empty.")

    invalid_records = df.filter(
        F.col("CCN").isNull()
        | ~F.col("CCN").rlike("^[A-Za-z0-9]{6}$")
        | F.col("state").isNull()
    ).count()

    if invalid_records > 0:
        raise ValueError("Invalid facility records.")

    duplicates = (
        df.groupBy("CCN")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicates > 0:
        raise ValueError("Duplicate facility IDs found.")

    print(f"Validated records: {row_count}")

    # 9. Delta MERGE
    if DeltaTable.isDeltaTable(spark, silver_path):

        target = DeltaTable.forPath(spark, silver_path)

        change_condition = "NOT (" + " AND ".join(
            f"target.`{column}` <=> source.`{column}`"
            for column in df.columns
            if column != "CCN"
        ) + ")"

        target.alias("target").merge(
            df.alias("source"),
            "target.CCN = source.CCN"
        ).whenMatchedUpdateAll(
            condition=change_condition
        ).whenNotMatchedInsertAll().execute()

        print("Incremental MERGE completed.")

    else:

        df.write.format("delta").option(
            "delta.enableChangeDataFeed", "true"
        ).mode("errorifexists").save(silver_path)

        print("Delta table created successfully.")

    print(f"{dataset_type} Silver processing completed!")


main()
