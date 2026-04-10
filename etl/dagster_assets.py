from dagster import (
    asset, 
    job, 
    schedule, 
    Definitions,
    resource,
    Output,
    OutputContext,
    DailyPartitionsDefinition,
)
from dagster_duckdb import DuckDBResource
from datetime import date, timedelta
import pandas as pd
from etl_script import ETLProcessor
import os
import logging
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

logger = logging.getLogger(__name__)


@resource
def source_api_resource(context):
    """Resource to access source database via API"""
    api_url = os.getenv("SOURCE_API_URL", "http://fastapi_source:8000")
    etl_processor = ETLProcessor()
    etl_processor.source_api_url = api_url
    return etl_processor


@resource
def target_db_resource(context):
    """Resource to access target database"""
    db_url = os.getenv("TARGET_DB_URL", "postgresql://target_user:target_pass@postgres_target:5432/target_db")
    etl_processor = ETLProcessor()
    etl_processor.target_db_url = db_url
    etl_processor.setup_target_database()
    return etl_processor


daily_partitions = DailyPartitionsDefinition(
    start_date=date.today() - timedelta(days=30),
    end_date=date.today(),
    timezone="UTC"
)


@asset(
    partitions_def=daily_partitions,
    required_resource_keys={"source_api", "target_db"}
)
def process_wind_data(context):
    """
    Asset that processes wind data for a specific partition (day)
    """
    partition_date_str = context.partition_key
    target_date = date.fromisoformat(partition_date_str)
    
    context.log.info(f"Processing data for {target_date}")
    
    etl = context.resources.source_api
    
    target_db_url = os.getenv("TARGET_DB_URL", "postgresql://target_user:target_pass@postgres_target:5432/target_db")
    etl.target_db_url = target_db_url
    etl.setup_target_database()
    
    raw_data = etl.fetch_data_from_api(target_date)
    
    if raw_data.empty:
        context.log.warning(f"No data found for {target_date}")
        return Output(value=None, metadata={"records_fetched": 0, "records_saved": 0})
    
    aggregated_data = etl.aggregate_to_10min(raw_data)
    
    records_saved = etl.save_to_target(aggregated_data, target_date)
    
    metadata = {
        "records_fetched": len(raw_data),
        "records_aggregated": len(aggregated_data),
        "records_saved": records_saved,
        "partition_date": partition_date_str
    }
    
    context.log.info(f"ETL completed for {target_date}. Metadata: {metadata}")
    
    return Output(
        value=aggregated_data,
        metadata=metadata
    )


@job(
    description="Daily ETL job to process wind data from source to target",
    resource_defs={
        "source_api": source_api_resource,
        "target_db": target_db_resource
    }
)
def daily_etl_job():
    """Job that runs the ETL process daily"""
    process_wind_data()


@schedule(
    job=daily_etl_job,
    cron_schedule="30 1 * * *", 
    execution_timezone="UTC"
)
def daily_etl_schedule(context):
    """
    Schedule to run ETL job daily for the previous day
    """
    # Run for yesterday
    yesterday = date.today() - timedelta(days=1)
    return {"partition_key": yesterday.isoformat()}


# Create Definitions object
defs = Definitions(
    assets=[process_wind_data],
    jobs=[daily_etl_job],
    schedules=[daily_etl_schedule],
)