import boto3
import os
from dotenv import load_dotenv

def get_aws_session()-> boto3.Session:
    load_dotenv()
    sts=boto3.client("sts")
    response=sts.assume_role(RoleArn=os.getenv("AWS_ROLE_ARN"),
                    RoleSessionName=os.getenv("AWS_ROLE_SESSION_NAME"),
                    DurationSeconds=3600)
    creds=response["Credentials"]

    return boto3.Session(aws_access_key_id=creds["AccessKeyId"],
                         aws_secret_access_key=creds["SecretAccessKey"],
                         aws_session_token=creds["SessionToken"],
                         region_name=os.getenv("AWS_REGION")
                         )

