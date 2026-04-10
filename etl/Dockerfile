FROM python:3.11-slim

WORKDIR /opt/dagster/app

RUN apt-get update && apt-get install -y \
    gcc \
    postgresql-client \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY etl_script.py .
COPY dagster_assets.py .
COPY .env .env 2>/dev/null || true

RUN mkdir -p /opt/dagster/app/dagster_home
ENV DAGSTER_HOME=/opt/dagster/app/dagster_home

EXPOSE 3000

# Run Dagster
CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000"]