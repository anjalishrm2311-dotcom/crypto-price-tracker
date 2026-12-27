import io
import sys

import boto3
import pandas as pd
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ["bucket", "dt", "hour"])
bucket, dt, hour = args["bucket"], args["dt"], args["hour"]

src_key = f"raw/dt={dt}/hour={hour}/prices.json"
dst_key = f"curated/dt={dt}/hour={hour}/prices.parquet"

s3 = boto3.client("s3")

# Extract raw JSON from S3
body = s3.get_object(
    Bucket=bucket,
    Key=src_key
)["Body"].read()

df = pd.read_json(io.BytesIO(body), lines=True)

# Data cleaning
df["fetched_at"] = pd.to_datetime(df["fetched_at"])
df = df.dropna(subset=["coin_id", "price_usd"])
df = df[df["price_usd"] > 0]

df = df.drop_duplicates(
    subset=["coin_id", "fetched_at"]
)

# Standardize numeric data types
for col in ["price_usd", "market_cap", "volume_24h"]:
    df[col] = df[col].astype("float64")

# Convert to Parquet
buf = io.BytesIO()

df.to_parquet(
    buf,
    index=False,
    coerce_timestamps="ms"
)

# Upload curated data
s3.put_object(
    Bucket=bucket,
    Key=dst_key,
    Body=buf.getvalue()
)

print(f"Wrote {len(df)} rows to s3://{bucket}/{dst_key}")