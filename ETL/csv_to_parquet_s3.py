"""ETL utilities to convert CSV files to Parquet and upload them to S3."""

import argparse
import sys
import tempfile
from pathlib import Path

import boto3
import pandas as pd

DEFAULT_S3_BUCKET = "awsfinopsip"


def parse_args():
    """Parse and validate command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Convert a local CSV file or directory of CSVs to Parquet and upload to S3."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--input",
        type=str,
        help="Path to a single CSV file.",
    )
    group.add_argument(
        "--input-dir",
        type=str,
        help="Path to a directory containing CSV files.",
    )
    parser.add_argument(
        "--bucket",
        type=str,
        default=DEFAULT_S3_BUCKET,
        help=f"Target S3 bucket name (default: {DEFAULT_S3_BUCKET}).",
    )
    parser.add_argument(
        "--key",
        type=str,
        help="S3 object key for a single file upload. Required when using --input.",
    )
    parser.add_argument(
        "--prefix",
        type=str,
        default="",
        help="S3 key prefix for directory uploads. Used only with --input-dir.",
    )
    parser.add_argument(
        "--aws-profile",
        type=str,
        default=None,
        help="AWS profile name to use from ~/.aws/credentials.",
    )
    parser.add_argument(
        "--region",
        type=str,
        default=None,
        help="AWS region name (optional).",
    )
    return parser.parse_args()


def build_s3_client(profile_name=None, region_name=None):
    """Create a boto3 S3 client using optional AWS profile and region."""
    # Session handles AWS configuration using environment variables or credentials file.
    session = boto3.Session(profile_name=profile_name, region_name=region_name)
    return session.client("s3")


def convert_csv_to_parquet(input_path: Path, output_path: Path):
    """Read a CSV file and write it to an output Parquet file."""
    # Pandas automatically infers CSV schema and converts data to a DataFrame.
    df = pd.read_csv(input_path)
    # Use the PyArrow engine for efficient Parquet serialization.
    df.to_parquet(output_path, engine="pyarrow", index=False)


def upload_file_to_s3(s3_client, local_path: Path, bucket: str, key: str):
    """Upload a local file to the specified S3 bucket/key."""
    print(f"Uploading {local_path} -> s3://{bucket}/{key}")
    s3_client.upload_file(str(local_path), bucket, key)


def process_single_file(args):
    """Process one CSV file, convert it to Parquet, and upload to S3."""
    if not args.key:
        raise ValueError("--key is required when using --input.")

    input_path = Path(args.input).expanduser()
    if not input_path.is_file():
        raise FileNotFoundError(f"CSV file not found: {input_path}")

    # Create a temporary file to store the intermediate Parquet result.
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as temp_file:
        temp_path = Path(temp_file.name)

    try:
        convert_csv_to_parquet(input_path, temp_path)
        s3_client = build_s3_client(args.aws_profile, args.region)
        upload_file_to_s3(s3_client, temp_path, args.bucket, args.key)
    finally:
        # Ensure temporary files are cleaned up even if upload fails.
        if temp_path.exists():
            temp_path.unlink()


def process_directory(args):
    """Process multiple CSV files from a directory and upload each as Parquet."""
    input_dir = Path(args.input_dir).expanduser()
    if not input_dir.is_dir():
        raise FileNotFoundError(f"Input directory not found: {input_dir}")

    s3_client = build_s3_client(args.aws_profile, args.region)
    csv_files = sorted(input_dir.glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in directory: {input_dir}")

    prefix = args.prefix.strip("/")
    for csv_file in csv_files:
        # Build the S3 key from the CSV filename and optional prefix.
        output_key = f"{prefix}/{csv_file.stem}.parquet" if prefix else f"{csv_file.stem}.parquet"
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as temp_file:
            temp_path = Path(temp_file.name)
        try:
            convert_csv_to_parquet(csv_file, temp_path)
            upload_file_to_s3(s3_client, temp_path, args.bucket, output_key)
        finally:
            if temp_path.exists():
                temp_path.unlink()


def main():
    """Execute the command-line workflow for CSV-to-Parquet upload."""
    args = parse_args()
    try:
        if args.input:
            process_single_file(args)
        else:
            process_directory(args)
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    # Entry point when running the module as a script.
    main()
