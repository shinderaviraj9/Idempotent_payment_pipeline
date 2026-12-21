from pyspark.sql import SparkSession
spark = (
        SparkSession.
        builder.appName("extract_postgres").
        config("spark.jars.packages","org.postgresql:postgresql:42.7.5").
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
sc = spark.sparkContext

print("Master:", sc.master)

jvm = sc._jvm

print(
    "JVM classpath:",
    jvm.java.lang.System.getProperty("java.class.path")
)

driver_class = jvm.java.lang.Class.forName(
    "org.postgresql.Driver"
)

print(
    driver_class
    .getProtectionDomain()
    .getCodeSource()
    .getLocation()
)