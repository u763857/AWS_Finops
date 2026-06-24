import boto3
from botocore.exceptions import ClientError

bucket = "awsfinopsip"
key = "parquet/aws_cur_sample_100k.parquet"

s3 = boto3.client("s3")
try:
    s3.head_object(Bucket=bucket, Key=key)
    print(f"EXISTS: s3://{bucket}/{key}")
except ClientError as e:
    code = e.response["Error"]["Code"]
    if code == "404":
        print(f"NOT_FOUND: s3://{bucket}/{key}")
    else:
        print(f"ERROR {code}: {e.response['Error']['Message']}")
