"""
Simple Weather Pipeline
--------------------
This DAG fetches weather data for London and stores it in S3.
Uses S3Hook directly instead of ObjectStoragePath.
"""

from airflow.sdk import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import pendulum
import requests
import pandas as pd
import io
from datetime import timedelta

# UPDATE BUCKET NAME
BUCKET_NAME = "weather-data-#####"

@dag(
    dag_id="simple_weather_pipeline",
    description="Simple weather data pipeline",
    schedule=timedelta(days=1),
    start_date=pendulum.datetime(2025, 5, 1, tz="UTC"),
    catchup=False,
    tags=["example", "weather", "s3"],
)
def simple_weather_pipeline():
    """
    ### Simple Weather Pipeline
    
    Fetches London weather and stores it in S3.
    """
    
    @task
    def get_weather_data(**kwargs):
        """
        #### Get Weather Data
        Fetch London weather data and save to S3.
        """
        # Get execution date
        logical_date = kwargs["logical_date"]
        
        # London coordinates
        city = "London"
        latitude = 51.5072
        longitude = -0.1276
        
        # Construct the full URL directly
        url = f"https://api.open-meteo.com/v1/forecast?latitude={latitude}&longitude={longitude}&current_weather=true"
        print(f"Fetching weather for {city} from {url}...")
        
        # Make the API call with timeout
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        
        # Process the response
        data = response.json()
        temperature = data['current_weather']['temperature']
        
        # Create record with city name and weather data
        weather_record = {
            "city": city,
            "temperature": temperature,
            "windspeed": data['current_weather']['windspeed'],
            "time": data['current_weather']['time']
        }
        
        print(f"✅ {city}: {temperature}°C")
        
        # Create DataFrame
        df = pd.DataFrame([weather_record])
        
        # Initialize S3 connection
        s3_hook = S3Hook(aws_conn_id='aws_default')
        print("Connected to S3")
        
        # Create path with dated and timed filename
        formatted_datetime = logical_date.format("YYYYMMDD_HHmmss")
        s3_key = f"weather_data_{formatted_datetime}.csv"
        
        # Convert to CSV
        csv_buffer = io.StringIO()
        df.to_csv(csv_buffer, index=False)
        
        # Upload to S3
        s3_hook.load_string(
            string_data=csv_buffer.getvalue(),
            key=s3_key,
            bucket_name=BUCKET_NAME
        )
        
        print(f"✅ Saved London weather data to s3://{BUCKET_NAME}/{s3_key}")
        return f"s3://{BUCKET_NAME}/{s3_key}"

    # Execute the task
    get_weather_data()

# Create the DAG instance
simple_weather_dag = simple_weather_pipeline()