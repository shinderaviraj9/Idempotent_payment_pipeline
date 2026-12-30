# from psycopg import postgres
from pyspark.sql import SparkSession
import os
from datetime import datetime,timezone,date
from uuid import uuid4
from pyspark.sql import functions as F
from  pathlib import Path

from dotenv import load_dotenv



jar_path= Path(__file__).resolve().parent/"jars"/"postgresql-42.7.5.jar"
print("URL:", os.environ["DATABASE_URL"])
print("Table:", os.environ["DATABASE_TABLE"])
print("User:", os.environ["DATABASE_USER"])
print("Password configured:", bool(os.getenv("DATABASE_PASSWORD")))





def extract_postgres_table(spark:SparkSession, data_dir:Path,batch_id:str, lower_watermark:datetime, upper_watermark:datetime, ingestion_date: date )->Path:
    load_dotenv()
    # ingestion_time = datetime.now(timezone.utc)
    # batch_id= uuid4().hex

    # print("ingestion_time:", ingestion_time, "batch_id:", batch_id)
    print(ingestion_date)
    # print(ingestion_time.date())
    output_path = (
            data_dir
            /"bronze"
            /"region=India"
            /"partner=partner_01"
            /"table=Payments"
            /f"ingestion_date={ingestion_date}"
            /f"batch_id={batch_id}"
    )
    print("output_path_str:", output_path)
    query =f"""
    (SELECT *
FROM incremental_ingestion.payments
where updated_at > TIMESTAMPTZ '{lower_watermark}' and updated_at <= TIMESTAMPTZ '{upper_watermark}' ) AS incremental_payments
    """

    print(os.getenv("DATABASE_URL"))
    df= (
            spark.read.format("jdbc").
            option("url", os.getenv("DATABASE_URL")).
            option("dbtable",query).
            option("user", os.getenv("DATABASE_USER")).
            option("password", os.getenv("DATABASE_PASSWORD")).
            option("driver", "org.postgresql.Driver").
            option("fetchsize", "10000").
            load()
        )

    df=(
            df.withColumn("_batch_id", F.lit(batch_id)).
            withColumn("_ingestion_time", F.lit(ingestion_time)).
            withColumn("_source_system", F.lit("POSTGRESQL"))


        )
        # print("Path URI:", output_path.as_uri())
        # print("Python path:", str(output_path))

    df.printSchema()
    df.show()


    try:
        df=df.persist()
        source_count = df.count()
        (
            df.write.
            mode("errorifexists").
            option("compression", "snappy").
            parquet(str(output_path))

        )

        target_count= (

            spark.read.parquet(str(output_path)).count()
        )

        if source_count != target_count:
            raise RuntimeError(f"""record mismatch
                               {source_count}
                               {target_count}""")

        print(f"Source count: {source_count}")
        print(f"Target count: {target_count}")
        print(f"Batch validated: {batch_id}")

        return output_path
    finally:
        df.unpersist()

if __name__ == "__main__":
    pass
    # extract_postgres_table()
