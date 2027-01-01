from pyspark.core import status
from pyspark.sql import SparkSession
from datetime import datetime,date,timezone
from dataclasses import dataclass
from watermark_manager import get_coonection
from uuid import uuid4
from models import IngestionBatch

#
# @dataclass(frozen=True)
# class IngestionBatch():
#     batch_id:str
#     source_schema:str
#     source_table:str
#     lower_watermark:datetime
#     upper_watermark:datetime
#     ingestion_date:date
#     status:str

def get_active_batch(spark: SparkSession, source_schema: str, source_table: str)-> IngestionBatch|None:

    sql="""select  batch_id,
            source_schema,
            source_table,
            lower_watermark,
            upper_watermark,
            ingestion_date,
            status
             from incremental_control.ingestion_batches where source_schema=? and source_table=? and status <>'COMPLETED'"""

    conn= get_coonection(spark)

    stmt=conn.prepareStatement(sql)
    try:

        stmt.setString(1, source_schema)
        stmt.setString(2, source_table)

        rs=stmt.executeQuery()

        if not rs.next():
            return None

        return IngestionBatch(batch_id=rs.getString('batch_id'),source_schema=rs.getString('source_schema'),
                              source_table=rs.getString('source_table'),lower_watermark=datetime.fromisoformat(rs.getString('lower_watermark')),upper_watermark=datetime.fromisoformat(rs.getString('upper_watermark')),status=rs.getString('status'),
                              ingestion_date=datetime.fromisoformat(rs.getString('ingestion_date')))

    finally:
        stmt.close()
        conn.close()


def create_batch(spark:SparkSession, source_schema: str, source_table: str,lower_watermark:datetime, upper_watermark:datetime)-> IngestionBatch|None:
    sql="""
    insert into incremental_control.ingestion_batches(batch_id, source_schema, source_table, status , lower_watermark, upper_watermark, ingestion_date) values(Cast(? as UUID),?,?,'CREATED',CAST(? as TIMESTAMPTZ),CAST(? as TIMESTAMPTZ),CAST(? as DATE))
    on conflict(source_table, source_schema)  WHERE status <> 'COMPLETED' do nothing
    """
    batch_id =str( uuid4() )
    ingestion_date = datetime.now(timezone.utc).date()
    conn= get_coonection(spark)
    stmt=conn.prepareStatement(sql)

    try:
        conn.setAutoCommit(False)
        stmt.setString(1, batch_id)
        stmt.setString(2, source_schema)
        stmt.setString(3, source_table)
        # stmt.setString(4, status)
        stmt.setString(4, lower_watermark.isoformat())
        stmt.setString(5, upper_watermark.isoformat())
        stmt.setString(6, ingestion_date.isoformat())

        affected_rows=stmt.executeUpdate()
        conn.commit()
        if not affected_rows:
            return None

        return IngestionBatch(batch_id=batch_id,source_schema=source_schema, source_table=source_table ,lower_watermark=lower_watermark,upper_watermark=upper_watermark,ingestion_date=ingestion_date,status="CREATED")

    except Exception as e:
        conn.rollback()
        raise e
    finally:
        stmt.close()
        conn.close()



