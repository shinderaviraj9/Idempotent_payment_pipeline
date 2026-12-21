from pyspark.sql import SparkSession
from pathlib import Path
import os

from uuid import uuid4
from dotenv import load_dotenv

from extract_postgres import extract_postgres_table
from  s3_uploader import upload_into_s3





def main():
    load_dotenv()
    batch_id = uuid4().hex
    data_dir = Path(__file__).resolve().parent/"data"
    bucket = os.getenv("S3_BUCKET")

    try:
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
        jvm = spark.sparkContext._jvm

        print("JVM timezone:", jvm.java.util.TimeZone.getDefault().getID())

        # try:
        #     jvm.java.lang.Class.forName("org.postgresql.Driver")
        #
        #     conn = jvm.java.sql.DriverManager.getConnection(
        #         os.environ["DATABASE_URL"],
        #         os.environ["DATABASE_USER"],
        #         os.environ["DATABASE_PASSWORD"]
        #     )
        #
        #     print("JDBC connection successful")
        #     conn.close()
        #
        # except Exception as e:
        #     print("Actual JDBC error:", str(e))
        #     raise

        batch_dir= extract_postgres_table(spark,data_dir,batch_id)
        upload_into_s3(data_dir, batch_dir, bucket)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
