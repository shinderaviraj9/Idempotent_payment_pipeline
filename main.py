from pyspark.sql import SparkSession
from pathlib import Path
import os

from uuid import uuid4
from dotenv import load_dotenv

from batch_manger import get_active_batch, create_batch
from extract_postgres import extract_postgres_table
from  s3_uploader import upload_into_s3
from watermark_manager import get_latest_watermark, get_upper_watermark, update_watermark, complete_batch


def main():
    load_dotenv()
    # batch_id = uuid4().hex
    data_dir = Path(__file__).resolve().parent/"data"
    bucket = os.getenv("S3_BUCKET")


    spark = (
            SparkSession.
            builder.appName("extract_postgres").
            config("spark.jars.packages", "org.postgresql:postgresql:42.7.5").
            # config("spark.jars", jar_path.as_uri()).
            # config(
            #     "spark.driver.extraClassPath",
            #     "C:/Users/pc/.ivy2.5.2/cache/org.postgresql/postgresql/jars/postgresql-42.7.5.jar"
            # ).
            config(
                "spark.driver.extraJavaOptions",
                "-Duser.timezone=UTC"
            )
            .config(
                "spark.executor.extraJavaOptions",
                "-Duser.timezone=UTC"
            ).
            config("spark.sql.session.timeZone", "UTC")

            .getOrCreate()

        )


    try:
        jvm = spark.sparkContext._jvm

        print("JVM timezone:", jvm.java.util.TimeZone.getDefault().getID())
        source_schema="incremental_ingestion"
        source_table="payments"

        active_batch= get_active_batch(spark,source_schema,source_table)
        if not active_batch:
            latest_watermark = get_latest_watermark(spark, source_schema, source_table)
            upper_watermark = get_upper_watermark(spark, source_schema, source_table)

            if not upper_watermark:
                print("No data available to read  available")
                return
            if latest_watermark == upper_watermark:
                print("No new data available to read  available")
                return
            if  latest_watermark>upper_watermark:
                raise RuntimeError("data is lagging behind")

            active_batch=create_batch(spark, source_schema, source_table, latest_watermark, upper_watermark)

            if active_batch is None:
                print("Some other pipeline got the active batch")
                return

        batch_dir= extract_postgres_table(spark,data_dir,active_batch.batch_id,lower_watermark=active_batch.lower_watermark,upper_watermark=active_batch.upper_watermark,ingestion_date=active_batch.ingestion_date)
        # raise RuntimeError("uploasd failure ")
        upload_into_s3(data_dir, batch_dir, bucket)
        # update_watermark(spark,source_schema,active_batch.batch_id, source_schema, active_batch.lower_watermark, active_batch.upper_watermark)
        complete_batch(spark,active_batch)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
