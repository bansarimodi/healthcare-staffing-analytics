
import sys
import json
import boto3

from awsglue.utils import getResolvedOptions

# 1. Get job parameters
args = getResolvedOptions(
    sys.argv,
    ["bucket_name", "manifest_key", "registry_key"]
)

bucket = args["bucket_name"]

s3 = boto3.client("s3")

# 2. Read current manifest
response = s3.get_object(
    Bucket=bucket,
    Key=args["manifest_key"]
)

manifest = json.loads(response["Body"].read())

# 3. Read processed file registry
response = s3.get_object(
    Bucket=bucket,
    Key=args["registry_key"]
)

registry = json.loads(response["Body"].read())

processed_files = set(registry["processed_files"])

# 4. Add newly processed file versions
for file in manifest["files"]:

    processed_files.add(file["version_key"])

    print(f"Marked as processed: {file['file_name']}")

# 5. Save updated registry
s3.put_object(
    Bucket=bucket,
    Key=args["registry_key"],
    Body=json.dumps(
        {"processed_files": sorted(processed_files)},
        indent=4
    ),
    ContentType="application/json"
)

print(f"Total processed file versions: {len(processed_files)}")

print("File registry updated successfully!")
