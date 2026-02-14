# Airflow Weather ETL Pipeline

A production-grade Airflow pipeline that extracts weather data from the Open-Meteo API, transforms it using Pandas, validates data quality, and stores it in MinIO as Parquet files.

## Architecture
- **Extract**: Fetches 7 days of historical weather data for Berlin.
- **Transform**: Cleaned and structured using Pandas.
- **Data Quality**: Validates temperature/humidity ranges and nulls.
- **Load**: Persists data to **MinIO** (S3-compatible) in Parquet format.

## Setup
1. **Requirements**: Docker & Docker Compose.
2. **Start Services**:
   ```bash
   docker-compose up -d --build
   ```
3. **Access Airflow**: http://localhost:8080 (Check `simple_auth_manager_passwords.json.generated` for creds).
4. **Access MinIO**: http://localhost:9001 (minioadmin/minioadmin).

## Tech Stack
- Apache Airflow 3.0
- Python (Pandas, Boto3, Open-Meteo)
- MinIO (S3 Storage)
- Docker
