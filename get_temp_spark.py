from pyspark.sql import SparkSession

def get_spark_testing()->SparkSession:

    spark = (
                SparkSession.
                builder.appName("extract_postgres").
                # config("spark.jars.packages", "org.postgresql:postgresql:42.7.5").
                # config("spark.jars", jar_path.as_uri()).
                config(
                    "spark.driver.extraClassPath",
                    "C:/Users/pc/.ivy2.5.2/cache/org.postgresql/postgresql/jars/postgresql-42.7.5.jar"
                ).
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

    return spark