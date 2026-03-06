One-time setup — install the packages:
pip install boto3 redshift_connector pyarrow pandas
Fill in the config section at the top of the script. You need 6 values — all from that Redshift cluster details page:

CLUSTER_ID — the cluster identifier name
HOST — the endpoint hostname (everything before the colon/port)
PORT — usually 5439
DATABASE — the database name (from the endpoint or from your Query Editor connection)
SCHEMA and TABLE — the table you want to extract

Before each run, make sure your AWS credentials are active. Since aws sso login doesn't work on CLI v1, you'll need to grab temporary credentials from your SSO portal and paste them into your terminal as environment variables.
How the script works:

It uses boto3 to convert your AWS session into temporary Redshift credentials (same thing the Query Editor does under the hood)
Connects to Redshift and streams the full table in chunks of 50k rows so it doesn't blow up your memory
Saves everything as a single Parquet file with a timestamp in the filename
Shows you progress as it goes
