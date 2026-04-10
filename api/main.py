from fastapi import FastAPI, HTTPException, Query
from sqlalchemy import create_engine, Column, Integer, Float, DateTime, func
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from datetime import datetime, date, timedelta
import os
from typing import Optional, List
from pydantic import BaseModel
from dotenv import load_dotenv

load_dotenv()

app = FastAPI(title="Wind Data API")

DB_USER = os.getenv("SOURCE_DB_USER", "source_user")
DB_PASSWORD = os.getenv("SOURCE_DB_PASSWORD", "source_pass")
DB_HOST = os.getenv("SOURCE_DB_HOST", "localhost")
DB_PORT = os.getenv("SOURCE_DB_PORT", "5432")
DB_NAME = os.getenv("SOURCE_DB_NAME", "source_db")

DATABASE_URL = os.getenv(
    "DATABASE_URL", 
    f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()

class WindData(Base):
    __tablename__ = "wind_data"
    
    id = Column(Integer, primary_key=True)
    timestamp = Column(DateTime, nullable=False)
    wind_speed = Column(Float)
    power = Column(Float)
    ambient_temperature = Column(Float)

class WindDataResponse(BaseModel):
    timestamp: datetime
    wind_speed: float
    power: float
    ambient_temperature: float
    
    class Config:
        from_attributes = True

class WindDataFilter(BaseModel):
    start_date: date
    end_date: date

@app.get("/health")
def health_check():
    return {"status": "healthy"}

@app.get("/wind-data", response_model=List[WindDataResponse])
def get_wind_data(
    start_date: date = Query(..., description="Start date (YYYY-MM-DD)"),
    end_date: date = Query(..., description="End date (YYYY-MM-DD)"),
    variable: Optional[str] = Query(None, description="Filter variable: wind_speed, power, ambient_temperature")
):
    """
    Get wind data for a date range
    """
    session = SessionLocal()
    try:
        start_datetime = datetime.combine(start_date, datetime.min.time())
        end_datetime = datetime.combine(end_date, datetime.max.time())
        
        query = session.query(WindData).filter(
            WindData.timestamp.between(start_datetime, end_datetime)
        )
        
        results = query.all()
        
        if variable and variable in ['wind_speed', 'power', 'ambient_temperature']:
            results = [{variable: getattr(r, variable), 'timestamp': r.timestamp} for r in results]
        
        return results
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        session.close()

@app.get("/wind-data/{date}", response_model=List[WindDataResponse])
def get_wind_data_by_date(date: date):
    """
    Get all wind data for a specific date
    """
    session = SessionLocal()
    try:
        start_datetime = datetime.combine(date, datetime.min.time())
        end_datetime = datetime.combine(date, datetime.max.time())
        
        results = session.query(WindData).filter(
            WindData.timestamp.between(start_datetime, end_datetime)
        ).all()
        
        return results
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        session.close()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)