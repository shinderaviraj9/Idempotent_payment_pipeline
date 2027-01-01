import os
from datetime import datetime
from pyspark.sql import SparkSession
from dotenv import load_dotenv
import psycopg

from models import IngestionBatch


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



def complete_batch(spark:SparkSession,ingestion_batch:IngestionBatch):
    query_complete_pipeline_status="""update incremental_control.ingestion_batches
        set status ='COMPLETED'
        where batch_id=?  and 
        source_schema=? and 
        source_table=? 
         AND status <> 'COMPLETED'"""

    query_update_watermark="""update  incremental_control.watermarks
     set last_batch_id =?  , last_watermark=cast(? as timestamptz) , updated_at=current_timestamp
     where source_table = ? and source_schema=? and last_watermark = cast(? as timestamptz)"""

    conn = get_coonection(spark)
    conn.setAutoCommit(False)
    stmt1=None
    stmt2 = None
    try:

        stmt1 = conn.prepareStatement(query_complete_pipeline_status)

        stmt1.setString(1, ingestion_batch.batch_id)
        stmt1.setString(2, ingestion_batch.source_schema)
        stmt1.setString(3, ingestion_batch.source_table)

        affected_rows1 = stmt1.executeUpdate()
        if affected_rows1 != 1:
            raise RuntimeError('multiple rows affected ')

        # stmt2.setString(1, ingestion_batch.ingestion_date)
        stmt2 = conn.prepareStatement(query_update_watermark)
        stmt2.setString(1, ingestion_batch.batch_id)
        stmt2.setString(2, ingestion_batch.upper_watermark.isoformat())
        stmt2.setString(3, ingestion_batch.source_table)
        stmt2.setString(4, ingestion_batch.source_schema)
        stmt2.setString(5, ingestion_batch.lower_watermark.isoformat())

        # affected_rows1=stmt1.executeUpdate()
        affected_rows2=stmt2.executeUpdate()

        if  affected_rows2!=1:
            raise RuntimeError('multiple rows affected ')

        conn.commit()



    except:
        conn.rollback()
        raise
    finally:
        if stmt1:
            stmt1.close()
        if stmt2:
            stmt2.close()
        conn.close()

