import os
from datetime import datetime
from pyspark.sql import SparkSession
from dotenv import load_dotenv
import psycopg


def get_conection_psycopg(spark:SparkSession):
    pass

def get_coonection(spark:SparkSession):
    load_dotenv()
    jvm=spark.sparkContext._jvm
    class_loader = (
        jvm.java.lang.Thread.currentThread()
        .getContextClassLoader()
    )

    driver_class = class_loader.loadClass(
        "org.postgresql.Driver"
    )
    driver = driver_class.newInstance()

    properties = jvm.java.util.Properties()

    properties.setProperty(
        "user", os.environ["DATABASE_USER"]
    )

    properties.setProperty(
        "password", os.environ["DATABASE_PASSWORD"]
    )
    print('&'*10)

    print(driver_class.getName())

    conn = driver.connect(
        os.environ["DATABASE_URL"],
        properties
    )
    return conn
    # jvm.java.lang.Class.forName("org.postgresql.Driver")
    # # os.getenv('DATABASE_URL'),
    # return jvm.java.sql.DriverManager.getConnection(
    #     "jdbc:postgresql://payment-postgres:5432/payment_db",
    #     os.getenv('DATABASE_USER'),
    #     os.getenv('DATABASE_PASSWORD'),
    #
    # )



def get_latest_watermark(spark:SparkSession,source_schema:str, source_table:str) -> datetime:

    query="""
            select last_watermark from incremental_control.watermarks
            where source_schema=?  and source_table=?
    """
    conn = get_coonection(spark)
    try:


        stmt = conn.prepareStatement(query)

        stmt.setString(1, source_schema)
        stmt.setString(2, source_table)
        rs = stmt.executeQuery()
        try:
            if not rs.next():
                raise RuntimeError('No watermarks found')
            return datetime.fromisoformat(rs.getString('last_watermark'))
        finally:
            rs.close()
    finally:
        conn.close()



def get_upper_watermark(spark:SparkSession,source_schema:str, source_table:str) -> datetime:

    query="""
    select max( updated_at) as upper_watermark from incremental_ingestion.payments
    """
    conn=get_coonection(spark)
    try:
        stmt=conn.prepareStatement(query)
        rs=stmt.executeQuery()
        try:
            if not rs.next():
                raise RuntimeError('No upper watermark  found')
            return datetime.fromisoformat(rs.getString('upper_watermark'))
        finally:
            rs.close()
    finally:
        conn.close()


def update_watermark(spark:SparkSession,source_schema:str,last_batch_id:str, source_table:str, lower_watermark:datetime, upper_watermark:datetime)->None:
    query="""
     update  incremental_control.watermarks
     set last_batch_id =? , last_watermark=cast(? as timestamptz) , updated_at=current_timestamp
     where source_table = ? and source_schema=? and last_watermark = cast(? as timestamptz)
     """
    if lower_watermark>upper_watermark:
        raise RuntimeError('lower watermark must be less than upper watermark')
    conn= get_coonection(spark)
    conn.setAutoCommit(False)
    try:
        stmt=conn.prepareStatement(query)
        try:
            stmt.setString(1, last_batch_id)
            stmt.setString(2, upper_watermark.isoformat())
            stmt.setString(3, source_table)
            stmt.setString(4, source_schema)
            stmt.setString(5, lower_watermark.isoformat())

            affected_rows=stmt.executeUpdate()
            if affected_rows!=1:
                raise RuntimeError('water mark update has not happened')
            conn.commit()
        finally:
            stmt.close()
    except Exception as ex:
        conn.rollback()
        raise
    finally:
        conn.close()






