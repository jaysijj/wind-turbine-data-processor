import httpx
import pandas as pd
from sqlalchemy import create_engine, MetaData, Table, Column, Integer, String, Float, DateTime, ForeignKey
from sqlalchemy.orm import sessionmaker
from datetime import date, datetime, timedelta
import os
import logging
import asyncio
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ETLProcessor:
    def __init__(self):
        self.source_api_url = os.getenv("SOURCE_API_URL", "http://localhost:8000")
        
        self.target_db_user = os.getenv("TARGET_DB_USER", "target_user")
        self.target_db_password = os.getenv("TARGET_DB_PASSWORD", "target_pass")
        self.target_db_host = os.getenv("TARGET_DB_HOST", "localhost")
        self.target_db_port = os.getenv("TARGET_DB_PORT", "5432")
        self.target_db_name = os.getenv("TARGET_DB_NAME", "target_db")
        
        self.target_db_url = os.getenv(
            "TARGET_DB_URL",
            f"postgresql://{self.target_db_user}:{self.target_db_password}@{self.target_db_host}:{self.target_db_port}/{self.target_db_name}"
        )
        self.engine = None
    
    def setup_target_database(self):
        """Create target database tables using SQLAlchemy"""
        self.engine = create_engine(self.target_db_url)
        
        metadata = MetaData()
        
        signal_table = Table(
            'signal', metadata,
            Column('id', Integer, primary_key=True),
            Column('name', String(100), nullable=False, unique=True)
        )
        
        data_table = Table(
            'data', metadata,
            Column('id', Integer, primary_key=True),
            Column('timestamp', DateTime, nullable=False),
            Column('signal_id', Integer, ForeignKey('signal.id'), nullable=False),
            Column('value', Float, nullable=False)
        )
        
        metadata.create_all(self.engine)
        logger.info("Target database tables created successfully")
        
        Session = sessionmaker(bind=self.engine)
        session = Session()
        
        signals = ['wind_speed', 'power', 'ambient_temperature']
        for signal_name in signals:
            exists = session.query(signal_table).filter_by(name=signal_name).first()
            if not exists:
                session.execute(signal_table.insert().values(name=signal_name))
        
        session.commit()
        session.close()
        logger.info(f"Signal records initialized: {signals}")
    
    def fetch_data_from_api(self, target_date: date):
        """Fetch wind_speed, power and ambient_temperature data from API for a specific date"""
        async def fetch():
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    f"{self.source_api_url}/wind-data/{target_date}"
                )
                response.raise_for_status()
                return response.json()
        
        data = asyncio.run(fetch())
        
        if not data:
            logger.warning(f"No data found for date {target_date}")
            return pd.DataFrame()
        
        df = pd.DataFrame(data)
        logger.info(f"Fetched {len(df)} records for {target_date}")
        return df
    
    def aggregate_to_10min(self, df: pd.DataFrame):
        """Aggregate 1-minute data to 10-minute intervals with statistics"""
        if df.empty:
            return pd.DataFrame()
        
        df['timestamp'] = pd.to_datetime(df['timestamp'])
        
        df['time_bin'] = df['timestamp'].dt.floor('10min')
        
        wind_agg = df.groupby('time_bin')['wind_speed'].agg([
            ('wind_speed_mean', 'mean'),
            ('wind_speed_min', 'min'),
            ('wind_speed_max', 'max'),
            ('wind_speed_std', 'std')
        ]).reset_index()
        
        power_agg = df.groupby('time_bin')['power'].agg([
            ('power_mean', 'mean'),
            ('power_min', 'min'),
            ('power_max', 'max'),
            ('power_std', 'std')
        ]).reset_index()
        
        temp_agg = df.groupby('time_bin')['ambient_temperature'].agg([
            ('temp_mean', 'mean'),
            ('temp_min', 'min'),
            ('temp_max', 'max'),
            ('temp_std', 'std')
        ]).reset_index()
        
        result = pd.merge(wind_agg, power_agg, on='time_bin')
        result = pd.merge(result, temp_agg, on='time_bin')
        
        result['wind_speed_std'] = result['wind_speed_std'].fillna(0)
        result['power_std'] = result['power_std'].fillna(0)
        result['temp_std'] = result['temp_std'].fillna(0)
        
        logger.info(f"Aggregated {len(df)} records into {len(result)} 10-minute intervals")
        return result
    
    def save_to_target(self, df: pd.DataFrame, target_date: date):
        """Save aggregated data to target database"""
        if df.empty:
            logger.info(f"No data to save for {target_date}")
            return 0
        
        Session = sessionmaker(bind=self.engine)
        session = Session()
        
        try:
            signals = session.execute(
                "SELECT id, name FROM signal"
            ).fetchall()
            signal_map = {name: id for id, name in signals}
            
            records_saved = 0
            
            for _, row in df.iterrows():
                timestamp = row['time_bin']
                
                for metric in ['mean', 'min', 'max', 'std']:
                    value = row[f'wind_speed_{metric}']
                    if pd.notna(value):
                        session.execute(
                            "INSERT INTO data (timestamp, signal_id, value) VALUES (%s, %s, %s)",
                            (timestamp, signal_map['wind_speed'], float(value))
                        )
                        records_saved += 1
                
                for metric in ['mean', 'min', 'max', 'std']:
                    value = row[f'power_{metric}']
                    if pd.notna(value):
                        session.execute(
                            "INSERT INTO data (timestamp, signal_id, value) VALUES (%s, %s, %s)",
                            (timestamp, signal_map['power'], float(value))
                        )
                        records_saved += 1
                
                for metric in ['mean', 'min', 'max', 'std']:
                    value = row[f'temp_{metric}']
                    if pd.notna(value):
                        session.execute(
                            "INSERT INTO data (timestamp, signal_id, value) VALUES (%s, %s, %s)",
                            (timestamp, signal_map['ambient_temperature'], float(value))
                        )
                        records_saved += 1
            
            session.commit()
            logger.info(f"Saved {records_saved} records for {target_date}")
            return records_saved
            
        except Exception as e:
            session.rollback()
            logger.error(f"Error saving data: {e}")
            raise
        finally:
            session.close()
    
    def run_etl(self, target_date: date):
        """Run complete ETL process for a specific date"""
        logger.info(f"Starting ETL process for date: {target_date}")
        
        raw_data = self.fetch_data_from_api(target_date)
        
        aggregated_data = self.aggregate_to_10min(raw_data)
        
        records_saved = self.save_to_target(aggregated_data, target_date)
        
        logger.info(f"ETL completed for {target_date}. Records saved: {records_saved}")
        return records_saved


if __name__ == "__main__":
    processor = ETLProcessor()
    processor.setup_target_database()
    
    yesterday = date.today() - timedelta(days=1)
    processor.run_etl(yesterday)