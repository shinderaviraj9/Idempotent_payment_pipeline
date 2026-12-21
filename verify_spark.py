from pyspark.sql import SparkSession
from pyspark.sql.functions import column
import os ,sys

def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable

    print(f"Python executable: {sys.executable}")
    spark = (
        SparkSession.builder.appName("S3 file extraction")
        .config("spark.python.worker.faulthandler.enabled", "true").
        master("local[2]").getOrCreate()
    )

    try:
        print("TEST 1: JVM execution")

        spark.range(1, 4).show()

        print("TEST 2: Python worker execution")
        df=spark.createDataFrame([(1, "SUCCESS", 5000),
                                  (2, "PENDING", 2000),
                                  (3, "REFUNDED", 5000)],
                            ["payment_id","status","amount"]
                                 )

        df.printSchema()
        df.show()

        print("Spark version:", spark.version)

        print(
            "Hadoop version:",
            spark.sparkContext._jvm.org.apache.hadoop.util
            .VersionInfo.getVersion()
        )
    except Exception as e:
        print(e)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()


