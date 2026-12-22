
import sys
import json
import boto3
import tempfile

from botocore.exceptions import ClientError
from awsglue.utils import getResolvedOptions
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

# 1. Configuration
args = getResolvedOptions(
    sys.argv,
    ["secret_name", "drive_folder_id"]
)

bucket_name = "bansari-healthcare-metrics"
folder_id = args["drive_folder_id"]

registry_key = "state/processed_file_registry.json"
manifest_key = "manifests/current_batch.json"

s3 = boto3.client("s3")

# 2. Get Google credentials
secrets = boto3.client(
    "secretsmanager",
    region_name="us-east-1"
)

response = secrets.get_secret_value(
    SecretId=args["secret_name"]
)

credentials = service_account.Credentials.from_service_account_info(
    json.loads(response["SecretString"]),
    scopes=["https://www.googleapis.com/auth/drive.readonly"]
)

drive = build("drive", "v3", credentials=credentials)

# 3. Read processed file registry
try:

    response = s3.get_object(
        Bucket=bucket_name,
        Key=registry_key
    )

    registry = json.loads(response["Body"].read())

except ClientError as e:

    if e.response["Error"]["Code"] != "NoSuchKey":
        raise

    registry = {"processed_files": []}

    s3.put_object(
        Bucket=bucket_name,
        Key=registry_key,
        Body=json.dumps(registry)
    )

processed_files = set(registry["processed_files"])

# 4. Identify required datasets
datasets = {
    "PBJ_Daily_Nurse_Staffing_Q2_2024.csv": "staffing",
    "NH_ProviderInfo_Oct2024.csv": "provider_info",
    "FY_2024_SNF_VBP_Facility_Performance.csv": "readmission_performance"
}

# 5. List Google Drive files
files = []
page_token = None

while True:

    response = drive.files().list(
        q=f"'{folder_id}' in parents and trashed = false",
        fields="nextPageToken,files(id,name,md5Checksum)",
        pageSize=100,
        pageToken=page_token
    ).execute()

    files.extend(response.get("files", []))

    page_token = response.get("nextPageToken")

    if not page_token:
        break

# 6. Prepare manifest
manifest = {"files": []}

selected_files = [
    file for file in files
    if file["name"] in datasets
]

# Avoid processing multiple snapshots of the same dataset
if len({f["name"] for f in selected_files}) != len(selected_files):
    raise ValueError("Duplicate source filenames found in Google Drive.")

if not selected_files:
    raise ValueError("No required source files found.")

# 7. Incremental ingestion
for file in selected_files:

    file_id = file["id"]
    file_name = file["name"]
    checksum = file["md5Checksum"]

    dataset_type = datasets[file_name]

    version_key = f"{file_id}:{checksum}"

    # Skip successfully processed versions
    if version_key in processed_files:

        print(f"Skipping unchanged file: {file_name}")
        continue

    # Preserve each raw version
    s3_key = (
        f"bronze/{dataset_type}/"
        f"{file_id}/{checksum}/{file_name}"
    )

    # Check whether this version already exists in Bronze
    try:

        s3.head_object(
            Bucket=bucket_name,
            Key=s3_key
        )

        print(f"Reusing existing Bronze file: {file_name}")

    except ClientError as e:

        if e.response["Error"]["Code"] not in ("404", "NoSuchKey"):
            raise

        print(f"Downloading: {file_name}")

        request = drive.files().get_media(
            fileId=file_id
        )

        with tempfile.TemporaryFile() as buffer:

            downloader = MediaIoBaseDownload(buffer, request)

            done = False

            while not done:
                status, done = downloader.next_chunk()

            buffer.seek(0)

            s3.upload_fileobj(
                buffer,
                bucket_name,
                s3_key
            )

        print(f"Uploaded: {s3_key}")

    # Add file to the pending Silver batch
    manifest["files"].append({
        "drive_file_id": file_id,
        "version_key": version_key,
        "file_name": file_name,
        "bronze_s3_key": s3_key,
        "dataset_type": dataset_type,
        "target_silver_table": dataset_type
    })

# 8. Write manifest
s3.put_object(
    Bucket=bucket_name,
    Key=manifest_key,
    Body=json.dumps(manifest, indent=4),
    ContentType="application/json"
)

print(f"Files awaiting Silver processing: {len(manifest['files'])}")

print("Incremental ingestion completed successfully!")
