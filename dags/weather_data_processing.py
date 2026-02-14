import requests
from airflow.decorators import dag, task
import openmeteo_requests
import requests_cache
from retry_requests import retry
import logging
from typing import Dict, Any, List
from datetime import datetime
import pandas as pd


HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "weather_code",
    "wind_speed_10m",
    "cloud_cover",
]

@dag(
    dag_id = "weather_data_processing",
    start_date = datetime(2024,1,1),
    schedule = "@hourly",
    catchup = False
)
def weather_data_processing():

    @task
    def extract_weather_data():
        """Extract hourly weather data from Open-Meteo API."""
        
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)

        cache_session = requests_cache.CachedSession(".cache", expire_after=3600)
        retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
        client = openmeteo_requests.Client(session=retry_session)

        url = "https://api.open-meteo.com/v1/forecast"

        params = {
            "latitude": 52.52,
            "longitude": 13.41,
            "hourly": HOURLY_VARIABLES,
            "past_days": 7,
        }

        responses = client.weather_api(url, params=params)

        if not responses:
            raise ValueError("No response received from API")

        response = responses[0]
        hourly = response.Hourly()

        # Extract meta-information and raw variable values
        raw_data = {
            "latitude": response.Latitude(),
            "longitude": response.Longitude(),
            "elevation": response.Elevation(),
            "timezone_offset_seconds": response.UtcOffsetSeconds(),
            "hourly_time_start": hourly.Time(),
            "hourly_time_end": hourly.TimeEnd(),
            "hourly_interval": hourly.Interval(),
            "variables": {}
        }

        # Dynamically assign variable values
        for idx, var_name in enumerate(HOURLY_VARIABLES):
            raw_data["variables"][var_name] = hourly.Variables(idx).ValuesAsNumpy().tolist()

        logger.info("Hourly weather data successfully fetched")
        return raw_data



    @task(task_id="transform_api_data")
    def transform_api_data(raw_data: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform raw hourly data into a structured pandas DataFrame."""
        
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)

        # Reconstruct the time range
        time_range = pd.date_range(
            start=pd.to_datetime(raw_data["hourly_time_start"], unit="s", utc=True),
            end=pd.to_datetime(raw_data["hourly_time_end"], unit="s", utc=True),
            freq=pd.Timedelta(seconds=raw_data["hourly_interval"]),
            inclusive="left"
        )

        # Build combined data dict
        data = {"date": time_range}
        for var_name, values in raw_data["variables"].items():
            data[var_name] = values

        # Create DataFrame
        df = pd.DataFrame(data=data)
        
        # Add metadata as columns
        df["latitude"] = raw_data["latitude"]
        df["longitude"] = raw_data["longitude"]
        df["elevation"] = raw_data["elevation"]

        # Convert date to string for JSON serializability
        df["date"] = df["date"].dt.strftime("%Y-%m-%dT%H:%M:%S%z")

        logger.info(f"Transformed {len(df)} rows of hourly data")
        
        return df.to_dict(orient="records")

    @task(task_id="data_quality_check")
    def data_quality_check(transformed_data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Validate transformed data quality before loading."""
        
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)

        df = pd.DataFrame(transformed_data)


        # 1. Check for nulls in critical fields
        if df[['temperature_2m', 'relative_humidity_2m', 'date']].isnull().any().any():
            raise ValueError("Data Quality Check Failed: Null values found in critical fields")


        # 2. Check temperature range (-50 to 60 C)
        if not df['temperature_2m'].between(-50, 60).all():
             raise ValueError("Data Quality Check Failed: Temperature values out of physical range (-50 to 60 C)")


        # 3. Check humidity range (0 to 100 %)
        if not df['relative_humidity_2m'].between(0, 100).all():
             raise ValueError("Data Quality Check Failed: Humidity values out of physical range (0 to 100 %)")

        logger.info("Data Quality Checks Passed")
        return transformed_data

    @task(task_id="load_to_minio")
    def load_to_minio(transformed_data: List[Dict[str, Any]]):
        """Load transformed weather data to MinIO as Parquet."""
        
        import boto3
        from io import BytesIO
        
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)

        # Convert back to DataFrame for Parquet serialization
        df = pd.DataFrame(transformed_data)
        
        # MinIO connection settings
        s3_client = boto3.client(
            's3',
            endpoint_url='http://minio:9000',
            aws_access_key_id='minioadmin',
            aws_secret_access_key='minioadmin',
            region_name='us-east-1'
        )

        # Generate file path by current date
        from datetime import datetime
        current_date = datetime.now().strftime("%Y-%m-%d")
        s3_key = f"raw/{current_date}/weather.parquet"

        # Write DataFrame to Parquet in memory
        parquet_buffer = BytesIO()
        df.to_parquet(parquet_buffer, index=False, engine='pyarrow')
        parquet_buffer.seek(0)

        # Upload to MinIO
        s3_client.put_object(
            Bucket='weather-data',
            Key=s3_key,
            Body=parquet_buffer.getvalue()
        )

        logger.info(f"Successfully uploaded {len(df)} rows to s3://weather-data/{s3_key}")
        return s3_key

    raw_data = extract_weather_data()
    transformed_data = transform_api_data(raw_data)
    checked_data = data_quality_check(transformed_data)
    load_to_minio(checked_data)


weather_data_processing()