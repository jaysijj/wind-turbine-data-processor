# Delfos Energy ETL Pipeline

Pipeline de ETL para processamento de dados de energia eólica com FastAPI, PostgreSQL e Dagster.

## Pré-requisitos

- Docker

## Instruções

# 1. Subir todos serviços
docker-compose up -d --build

# 2. Gerar dados no banco fonte
docker exec -it fastapi_source python generate_data.py

# 3. Executar ETL manual (teste)
docker exec -it dagster_etl python -c "from etl_script import ETLProcessor; from datetime import date; ETLProcessor().run_etl(date.today())"

# 4. Acessar interfaces
## API: http://localhost:8000/docs
## Dagster: http://localhost:3000

Clique em "Jobs" -> "daily_etl_job" -> "Materialize all"