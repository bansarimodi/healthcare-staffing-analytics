
import sys
import json
import boto3

from functools import reduce
from botocore.exceptions import ClientError
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# 1. Configuration
args = getResolvedOptions(sys.argv, ["bucket_name"])
bucket = args["bucket_name"]

spark = SparkSession.builder.getOrCreate()
s3 = boto3.client("s3")

checkpoint_key = "control/gold_checkpoints.json"

datasets = [
    "staffing",
    "provider_info",
    "readmission_performance"
]

silver_paths = {
    name: f"s3://{bucket}/silver/{name}/"
    for name in datasets
}

gold_paths = {
    "facility_monthly":
        f"s3://{bucket}/gold/facility_monthly/",

    "facility_analytical":
        f"s3://{bucket}/gold/facility_analytical/",

    "state_summary":
        f"s3://{bucket}/gold/state_summary/"
}


# 2. Read previous checkpoints
try:

    response = s3.get_object(
        Bucket=bucket,
        Key=checkpoint_key
    )

    checkpoints = json.loads(response["Body"].read())

except ClientError as e:

    if e.response["Error"]["Code"] != "NoSuchKey":
        raise

    checkpoints = None

first_run = checkpoints is None

print(f"Initial Gold load: {first_run}")


# 3. Capture current Silver versions
current_versions = {
    name: int(
        DeltaTable.forPath(
            spark, silver_paths[name]
        ).history(1).select("version").first()["version"]
    )
    for name in datasets
}

print(f"Current Silver versions: {current_versions}")


# 4. Save checkpoints
def save_checkpoints():

    s3.put_object(
        Bucket=bucket,
        Key=checkpoint_key,
        Body=json.dumps(current_versions, indent=4),
        ContentType="application/json"
    )

    print("Gold checkpoints updated.")


# 5. Identify affected facilities using CDF
def get_affected_facilities():

    changes = []

    for name in datasets:

        previous = checkpoints[name]
        current = current_versions[name]

        if current < previous:
            raise ValueError(
                f"Unexpected version rollback: {name}"
            )

        if current > previous:

            changed_df = (
                spark.read.format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", previous + 1)
                .option("endingVersion", current)
                .load(silver_paths[name])
                .select("CCN")
                .distinct()
            )

            changes.append(changed_df)

            print(
                f"{name}: Processing versions "
                f"{previous + 1} to {current}"
            )

    if not changes:
        return None

    return reduce(
        lambda a, b: a.unionByName(b),
        changes
    ).distinct()


# 6. Read pinned Silver snapshots
def read_silver(name):

    return (
        spark.read.format("delta")
        .option("versionAsOf", current_versions[name])
        .load(silver_paths[name])
    )


# 7. Calculate staffing aggregations
def aggregate_staffing(df, group_columns):

    return (
        df.groupBy(*group_columns)
        .agg(
            F.first("state").alias("state"),

            F.count("*").alias("reported_days"),

            F.sum(
                F.when(F.col("eligible"), 1).otherwise(0)
            ).alias("eligible_days"),

            F.sum(
                F.when(
                    F.col("eligible"),
                    F.col("mds_census")
                )
            ).alias("total_resident_days"),

            F.sum(
                F.when(
                    F.col("eligible"),
                    F.col("daily_nursing_hours")
                )
            ).alias("total_nursing_hours"),

            F.sum(
                F.when(
                    F.col("eligible"),
                    F.col("employee_hours")
                )
            ).alias("total_employee_hours"),

            F.sum(
                F.when(
                    F.col("eligible"),
                    F.col("contract_hours")
                )
            ).alias("total_contract_hours")
        )
        .withColumn(
            "hours_per_resident_day",
            F.when(
                F.col("total_resident_days") > 0,
                F.col("total_nursing_hours")
                / F.col("total_resident_days")
            )
        )
        .withColumn(
            "employee_contract_ratio",
            F.when(
                F.col("total_contract_hours") > 0,
                F.col("total_employee_hours")
                / F.col("total_contract_hours")
            )
        )
    )


# 8. Write Gold Delta table
def write_gold(df, table_name, keys, affected):

    path = gold_paths[table_name]

    if first_run:

        df.write.format("delta").mode(
            "overwrite"
        ).save(path)

        print(f"Initial Gold table created: {table_name}")
        return

    target = DeltaTable.forPath(spark, path)

    # Identify affected Gold records no longer present
    removed_keys = (
        target.toDF()
        .join(affected, "CCN", "left_semi")
        .select(*keys)
        .join(
            df.select(*keys),
            keys,
            "left_anti"
        )
    )

    # Mark records for update or deletion
    source = (
        df.withColumn("_delete", F.lit(False))
        .unionByName(
            removed_keys.withColumn("_delete", F.lit(True)),
            allowMissingColumns=True
        )
    )

    merge_condition = " AND ".join(
        f"target.{key} = source.{key}"
        for key in keys
    )

    mapping = {
        name: f"source.`{name}`"
        for name in df.columns
    }

    (
        target.alias("target")
        .merge(source.alias("source"), merge_condition)
        .whenMatchedDelete(
            condition="source._delete = true"
        )
        .whenMatchedUpdate(
            condition="source._delete = false",
            set=mapping
        )
        .whenNotMatchedInsert(
            condition="source._delete = false",
            values=mapping
        )
        .execute()
    )

    print(f"Gold MERGE completed: {table_name}")


def main():

    # 9. Identify changed facilities
    affected = None

    if not first_run:

        for path in gold_paths.values():

            if not DeltaTable.isDeltaTable(spark, path):
                raise ValueError(
                    f"Missing Gold table: {path}"
                )

        affected = get_affected_facilities()

        if affected is None:
            print("No new Silver versions. Nothing to process.")
            return

        affected = affected.cache()

        if affected.count() == 0:
            save_checkpoints()
            print("No actual record changes.")
            return

    # 10. Read Silver datasets
    staffing = read_silver("staffing")
    provider = read_silver("provider_info")
    readmission = read_silver("readmission_performance")

    # Process affected facilities only
    if affected is not None:

        staffing = staffing.join(
            affected, "CCN", "left_semi"
        )

    # Restrict to Q2 2024
    staffing = staffing.filter(
        F.col("work_date").between(
            "2024-04-01", "2024-06-30"
        )
    )

    # 11. Calculate daily staffing hours
    nursing_columns = [
        "hrs_rn", "hrs_lpn", "hrs_cna",
        "hrs_na_trn", "hrs_med_aide"
    ]

    eligible = F.col("hrs_lpn_anomaly") == False

    for name in nursing_columns + [
        "mds_census", "employee_hours", "contract_hours"
    ]:

        eligible = (
            eligible
            & F.col(name).isNotNull()
            & ~F.isnan(F.col(name))
            & (F.col(name) >= 0)
        )

    staffing = (
        staffing
        .withColumn("eligible", eligible)
        .withColumn(
            "daily_nursing_hours",
            sum(F.col(name) for name in nursing_columns)
        )
        .withColumn("year", F.year("work_date"))
        .withColumn("month", F.month("work_date"))
    ).cache()

    # 12. Gold Table 1: Facility Monthly
    monthly = aggregate_staffing(
        staffing, ["CCN", "year", "month"]
    )

    write_gold(
        monthly,
        "facility_monthly",
        ["CCN", "year", "month"],
        affected
    )

    # 13. Gold Table 2: Facility Analytical
    facility = aggregate_staffing(
        staffing, ["CCN"]
    )

    facility = (
        facility
        .join(provider.drop("state"), "CCN", "left")
        .join(
            readmission.select(
                "CCN",
                "fy_2022_risk_standardized_readmission_rate"
            ),
            "CCN",
            "left"
        )
        .withColumn("reporting_period", F.lit("2024Q2"))
    )

    write_gold(
        facility,
        "facility_analytical",
        ["CCN"],
        affected
    )

    # 14. Gold Table 3: State Summary
    # Read complete facility-level Gold table
    complete_facility = (
        spark.read.format("delta")
        .load(gold_paths["facility_analytical"])
    )

    state_staffing = (
        complete_facility.groupBy("state")
        .agg(
            F.sum("total_nursing_hours")
            .alias("total_nursing_hours"),

            F.sum("total_resident_days")
            .alias("total_resident_days"),

            F.sum("total_employee_hours")
            .alias("total_employee_hours"),

            F.sum("total_contract_hours")
            .alias("total_contract_hours")
        )
        .withColumn(
            "hours_per_resident_day",
            F.when(
                F.col("total_resident_days") > 0,
                F.col("total_nursing_hours")
                / F.col("total_resident_days")
            )
        )
    )

    # Calculate weighted bed utilization
    state_beds = (
        provider.filter(
            (F.col("certified_beds") > 0)
            & F.col("average_residents_per_day").isNotNull()
            & (F.col("average_residents_per_day") >= 0)
        )
        .groupBy("state")
        .agg(
            F.sum("certified_beds")
            .alias("total_certified_beds"),

            F.sum("average_residents_per_day")
            .alias("total_average_daily_residents")
        )
        .withColumn(
            "bed_utilization_percent",
            100 * F.col("total_average_daily_residents")
            / F.col("total_certified_beds")
        )
    )

    state_summary = state_staffing.join(
        state_beds, "state", "full_outer"
    )

    state_summary.write.format("delta").mode(
        "overwrite"
    ).save(gold_paths["state_summary"])

    print("State Summary created successfully.")

    # 15. Update checkpoints only after all writes succeed
    save_checkpoints()

    staffing.unpersist()

    if affected is not None:
        affected.unpersist()

    print("Gold processing completed successfully!")


main()
