from dataclasses import dataclass
from datetime import datetime,date


@dataclass(frozen=True)
class IngestionBatch():
    batch_id:str
    source_schema:str
    source_table:str
    lower_watermark:datetime
    upper_watermark:datetime
    ingestion_date:date
    status:str
