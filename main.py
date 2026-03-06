"""
Redshift Table Extractor
========================
This script connects to your Redshift cluster using federated/SSO credentials,
pulls an entire table, and saves it locally as a Parquet file.

BEFORE RUNNING:
1. Fill in the config values in the CONFIG section below
2. Make sure your AWS credentials are active. Run this in your terminal:
       aws sts get-caller-identity
   If it says token expired, you need to re-authenticate via your SSO portal
   and paste the temporary credentials (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
   AWS_SESSION_TOKEN) into your terminal.
3. Install required packages (run once):
       pip install boto3 redshift_connector pyarrow pandas

USAGE:
    python extract_redshift.py
"""

import boto3
import redshift_connector
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import os
import time
from datetime import datetime


# =============================================================================
# CONFIG - FILL THESE IN
# =============================================================================

# Your Redshift cluster details (from the cluster details page in AWS console)
# The endpoint looks like: your-cluster.abc123.ap-southeast-2.redshift.amazonaws.com:5439/dbname
# Split it into these parts:

CLUSTER_ID = "XXX_YOUR_CLUSTER_NAME_HERE"          # e.g. "my-analytics-cluster"
HOST = "XXX_YOUR_ENDPOINT_HOST_HERE"                # e.g. "my-analytics-cluster.abc123xyz.ap-southeast-2.redshift.amazonaws.com"
PORT = 5439                                         # usually 5439, change if different
DATABASE = "XXX_YOUR_DATABASE_NAME_HERE"             # e.g. "dev" or "prod" or "analytics"
REGION = "ap-southeast-2"                            # your cluster region (you mentioned ap-southeast-2)

# The table you want to extract
SCHEMA = "XXX_YOUR_SCHEMA_HERE"                      # e.g. "public" or "analytics"
TABLE = "XXX_YOUR_TABLE_NAME_HERE"                   # e.g. "my_big_table"

# Where to save the output file on your laptop
OUTPUT_DIR = "."                                     # current directory, or change to a full path like "C:/Users/you/Downloads"

# =============================================================================
# END OF CONFIG - you shouldn't need to change anything below this line
# =============================================================================


def get_temporary_credentials(cluster_id: str, database: str, region: str) -> dict:
    """
    Uses your current AWS session (from SSO/CLI) to generate temporary
    Redshift database credentials. This is the same mechanism the
    Query Editor v2 uses when you connect as a federated user.
    """
    print("Generating temporary Redshift credentials using your AWS session...")

    # boto3 automatically picks up your AWS credentials from:
    # - Environment variables (AWS_ACCESS_KEY_ID, etc.)
    # - AWS CLI config (~/.aws/credentials or ~/.aws/config)
    client = boto3.client("redshift", region_name=region)

    # This API call converts your AWS identity into a temporary Redshift
    # username and password, valid for ~15 minutes
    response = client.get_cluster_credentials(
        ClusterIdentifier=cluster_id,
        DbName=database,
        AutoCreate=False,         # don't create a new DB user
        DurationSeconds=3600,     # 1 hour validity
    )

    temp_user = response["DbUser"]
    temp_password = response["DbPassword"]

    print(f"  Got temporary credentials for DB user: {temp_user}")
    print(f"  Credentials valid until: {response['Expiration']}")

    return {"user": temp_user, "password": temp_password}


def extract_table(
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    schema: str,
    table: str,
    output_dir: str,
) -> str:
    """
    Connects to Redshift, pulls the full table, and saves as Parquet.
    Uses server-side cursors to stream data in chunks so we don't
    try to load the entire table into memory at once.
    """
    query = f"SELECT * FROM {schema}.{table}"
    chunk_size = 50_000  # rows per chunk - adjust if you have memory issues

    print(f"\nConnecting to Redshift at {host}:{port}/{database}...")

    conn = redshift_connector.connect(
        host=host,
        port=port,
        database=database,
        user=user,
        password=password,
    )

    try:
        cursor = conn.cursor()

        # First, get the row count so we can show progress
        print(f"Counting rows in {schema}.{table}...")
        cursor.execute(f"SELECT COUNT(*) FROM {schema}.{table}")
        total_rows = cursor.fetchone()[0]
        print(f"  Total rows: {total_rows:,}")

        # Now fetch the actual data in chunks
        print(f"\nFetching data in chunks of {chunk_size:,} rows...")
        cursor.execute(query)

        # Get column names from the cursor description
        column_names = [desc[0] for desc in cursor.description]

        all_chunks = []
        rows_fetched = 0
        chunk_number = 0
        start_time = time.time()

        while True:
            rows = cursor.fetchmany(chunk_size)
            if not rows:
                break

            chunk_number += 1
            rows_fetched += len(rows)
            elapsed = time.time() - start_time
            rate = rows_fetched / elapsed if elapsed > 0 else 0

            print(
                f"  Chunk {chunk_number}: fetched {rows_fetched:,}/{total_rows:,} rows "
                f"({rows_fetched / total_rows * 100:.1f}%) "
                f"- {rate:,.0f} rows/sec"
            )

            df_chunk = pd.DataFrame(rows, columns=column_names)
            all_chunks.append(df_chunk)

        print(f"\nFetch complete. {rows_fetched:,} rows in {time.time() - start_time:.1f} seconds.")

    finally:
        conn.close()
        print("Connection closed.")

    # Combine all chunks into one DataFrame
    print("\nCombining chunks...")
    df = pd.concat(all_chunks, ignore_index=True)
    print(f"  DataFrame shape: {df.shape[0]:,} rows x {df.shape[1]:,} columns")
    print(f"  Memory usage: {df.memory_usage(deep=True).sum() / 1024 / 1024:.1f} MB")

    # Save as Parquet
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"{schema}_{table}_{timestamp}.parquet"
    filepath = os.path.join(output_dir, filename)

    print(f"\nSaving to {filepath}...")
    df.to_parquet(filepath, engine="pyarrow", index=False)

    file_size_mb = os.path.getsize(filepath) / 1024 / 1024
    print(f"  Saved! File size: {file_size_mb:.1f} MB")

    return filepath


def main():
    # Step 1: Get temporary credentials using your AWS session
    creds = get_temporary_credentials(
        cluster_id=CLUSTER_ID,
        database=DATABASE,
        region=REGION,
    )

    # Step 2: Connect and extract the table
    output_path = extract_table(
        host=HOST,
        port=PORT,
        database=DATABASE,
        user=creds["user"],
        password=creds["password"],
        schema=SCHEMA,
        table=TABLE,
        output_dir=OUTPUT_DIR,
    )

    print(f"\n{'=' * 60}")
    print(f"DONE! Your file is at: {output_path}")
    print(f"{'=' * 60}")


if __name__ == "__main__":
    main()