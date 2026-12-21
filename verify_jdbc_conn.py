import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()

spark = (
    SparkSession.builder
    .appName("JDBCConnectionTest")
    .master("local[2]")
    .config(
        "spark.driver.extraClassPath",
        "C:/Users/pc/.ivy2.5.2/cache/org.postgresql/postgresql/jars/postgresql-42.7.5.jar"
    )
    .getOrCreate()
)

try:
    jvm = spark.sparkContext._jvm

    print("STEP 1: Loading JDBC driver")

    jvm.java.lang.Class.forName(
        "org.postgresql.Driver"
    )

    print("STEP 2: Establishing connection")

    conn = jvm.java.sql.DriverManager.getConnection(
        os.environ["DATABASE_URL"],
        os.environ["DATABASE_USER"],
        os.environ["DATABASE_PASSWORD"]
    )

    try:
        print("JDBC connection successful")
        print("Connection valid:", conn.isValid(5))
    finally:
        conn.close()

finally:
    spark.stop()