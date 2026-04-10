import psycopg2
import random
from datetime import datetime, timedelta
import numpy as np
import os
from dotenv import load_dotenv

load_dotenv()

def generate_wind_data():
    """Generate 10 days of 1-minute interval wind data"""
    
    conn = psycopg2.connect(
        host=os.getenv("SOURCE_DB_HOST", "localhost"),
        port=os.getenv("SOURCE_DB_PORT", "5432"),
        database=os.getenv("SOURCE_DB_NAME", "source_db"),
        user=os.getenv("SOURCE_DB_USER", "source_user"),
        password=os.getenv("SOURCE_DB_PASSWORD", "source_pass")
    )
    cur = conn.cursor()
    
    end_date = datetime.now().replace(microsecond=0, second=0, minute=0)
    start_date = end_date - timedelta(days=10)
    
    print(f"Conectado ao banco 'source_db'")
    print(f"Gerando dados de {start_date} até {end_date}")
    
    current_time = start_date
    data_count = 0
    
    while current_time <= end_date:
        wind_speed = float(max(0, np.random.weibull(2) * 5))
        
        if wind_speed < 3:
            power = 0.0
        elif wind_speed > 25:
            power = 0.0
        elif wind_speed > 12:
            power = 1000.0
        else:
            power = float(1000 * ((wind_speed - 3) / 9) ** 3)
            
        power = float(max(0, power * random.uniform(0.85, 1.15)))
        
        hour = current_time.hour
        base_temp = float(25 + 5 * np.sin(2 * np.pi * (hour - 14) / 24))
        ambient_temperature = float(base_temp + random.gauss(0, 2))
        
        cur.execute("""
            INSERT INTO wind_data (timestamp, wind_speed, power, ambient_temperature)
            VALUES (%s, %s, %s, %s)
        """, (current_time, wind_speed, power, ambient_temperature))
        
        current_time += timedelta(minutes=1)
        data_count += 1
        
        if data_count % 1000 == 0:
            print(f"Inseridos {data_count} registros...")
            conn.commit()
    
    conn.commit()
    cur.close()
    conn.close()
    
    print(f"\n✅ Geração de dados concluída!")
    print(f"Total de registros inseridos: {data_count}")
    print(f"Período: {start_date} até {end_date}")
    return start_date, end_date, data_count

if __name__ == "__main__":
    generate_wind_data()