import boto3
import os
from pathlib import Path
from dotenv import load_dotenv
from auth_file import get_aws_session

load_dotenv()

def upload_into_s3(data_dir:Path,batch_dir:Path,bucket:str)->None:
    session=get_aws_session()
    s3=session.client("s3")
    parquet_files=sorted(batch_dir.rglob("*.parquet"))
    print(type(parquet_files[0]))
    print(parquet_files[0])

    if not parquet_files:
        raise RuntimeError("No parquet files found")
    for file in parquet_files:
        key=file.relative_to(data_dir).as_posix()
        print(key)
        print(f"File name {file}")
        s3.upload_file(
            Filename=str(file),
            Bucket=bucket,
            Key=key,
        )
        print(f"updloaded file in s3://{bucket}/ {key}")

if __name__ == "__main__":
    local_dir = (
                Path(__file__).resolve().parent
                    / "data"
                )
    batch_dir = ""
    bucket_name =os.getenv("BUCKET_NAME")
    upload_into_s3(local_dir,batch_dir,bucket_name)
