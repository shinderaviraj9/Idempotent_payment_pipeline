import get_temp_spark
from watermark_manager import *
from get_temp_spark import *
from pyspark.sql import functions as F
from batch_manger import get_active_batch, create_batch

try:
    spark= get_temp_spark.get_spark_testing()
    latest_watermark=get_latest_watermark(spark,'incremental_ingestion','payments')
    upper_watermark=get_upper_watermark(spark,'incremental_ingestion', 'payments')
    batch=create_batch(spark, 'incremental_ingestion', 'payments', latest_watermark, upper_watermark)
    if not batch :
        active_batch =get_active_batch(spark,"incremental_ingestion","payments")
    else:
        active_batch=batch
    print(active_batch)
    print("latest_watermark=",latest_watermark)
    print("upper_watermark=",upper_watermark)

    df = (
        spark.read.format("jdbc").
        option("url", os.getenv("DATABASE_URL")).
        option("dbtable", os.getenv("DATABASE_TABLE")).
        option("user", os.getenv("DATABASE_USER")).
        option("password", os.getenv("DATABASE_PASSWORD")).
        option("driver", "org.postgresql.Driver").
        option("fetchsize", "10000").
        load()
    )

    # df = (
    #     df.withColumn("_batch_id", F.lit(batch_id)).
    #     withColumn("_ingestion_time", F.lit(ingestion_time)).
    #     withColumn("_source_system", F.lit("POSTGRESQL"))
    #
    # )

    df = df.filter((F.col('updated_at')<=(upper_watermark)) & (F.col('updated_at')> F.lit(latest_watermark)) )
    # print("Path URI:", output_path.as_uri())
    # print("Python path:", str(output_path))

    df.explain('formatted')

    df.printSchema()
    df.show()

finally:
    spark.stop()