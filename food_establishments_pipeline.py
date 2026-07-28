"""
Food Establishments Pipeline
------------------------
This DAG fetches food establishment data from the FSA API and stores it in S3.
"""

from airflow.sdk import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import pendulum
import requests
import pandas as pd
import io
import time
from datetime import timedelta

# UPDATE BUCKET NAME
BUCKET_NAME = "food-data-bc-####"

# FSA API configuration
BASE_URL = "https://api.ratings.food.gov.uk"
HEADERS = {
    "x-api-version": "2",
    "Accept": "application/json"
}

@dag(
    dag_id="food_establishments_pipeline",
    description="Fetch food establishment data and store in S3",
    schedule=timedelta(days=1),
    start_date=pendulum.datetime(2025, 5, 1, tz="UTC"),
    catchup=False,
    tags=["example", "food", "s3"],
)
def food_establishments_pipeline():
    """
    ### Food Establishments Pipeline
    
    Fetches restaurant data for Cambridge from the FSA API and stores it in S3.
    """
    
    @task
    def get_food_establishments(**kwargs):
        """
        #### Get Food Establishments
        Fetch Cambridge restaurant data and save to S3.
        """
        # Get execution date
        logical_date = kwargs["logical_date"]
        
        # Cambridge city ID and restaurant business type
        local_authority_id = 122  # Cambridge
        business_type_id = 1      # Restaurant/Cafe/Canteen
        
        print(f"Fetching Cambridge restaurants from FSA API...")
        
        # Collect all data frames from pagination
        all_dataframes = []
        page_number = 1
        total_pages = None
        items_per_page = 100
        max_pages = 50
        delay_between_requests = 0.2
        
        for page in range(max_pages):
            # Build the API request
            url = f"{BASE_URL}/Establishments"
            params = {
                'localAuthorityId': local_authority_id,
                'businessTypeId': business_type_id,
                'pageNumber': page_number,
                'pageSize': items_per_page
            }
            
            print(f"Requesting page {page_number}...")
            response = requests.get(url, headers=HEADERS, params=params, timeout=30)
            
            # Process successful response
            if response.status_code == 200:
                data = response.json()
                establishments = data.get('establishments', [])
                
                # On the first page, capture pagination metadata
                if total_pages is None:
                    meta = data.get('meta', {})
                    total_pages = meta.get('totalPages', 0)
                    print(f"Found {meta.get('totalCount', 0)} establishments across {total_pages} pages")
                
                if not establishments:
                    break
                    
                # Use json_normalize to flatten the data in one step
                df = pd.json_normalize(establishments, sep='_')
                all_dataframes.append(df)
                
                # Move to next page
                page_number += 1
                
                # Stop if we've retrieved all pages
                if page_number > total_pages:
                    break
                
                time.sleep(delay_between_requests)  # Respect rate limits
                
            # Handle rate limiting
            elif response.status_code == 429:
                print("Rate limit exceeded. Waiting 60 seconds before retrying...")
                time.sleep(60)
                continue  # Retry the same page
                
            # Handle other errors
            else:
                print(f"Error: {response.status_code} - {response.text}")
                break
        
        # Process all collected data
        if all_dataframes:
            result_df = pd.concat(all_dataframes, ignore_index=True)
            print(f"✅ Collected data for {len(result_df)} restaurants")
            
            # Initialize S3 connection
            s3_hook = S3Hook(aws_conn_id='aws_default')
            print("Connected to S3")
            
            # Create path with dated filename
            formatted_date = logical_date.format("YYYYMMDD")
            s3_key = f"cambridge_restaurants_{formatted_date}.csv"
            
            # Convert to CSV
            csv_buffer = io.StringIO()
            result_df.to_csv(csv_buffer, index=False)
            
            # Upload to S3
            s3_hook.load_string(
                string_data=csv_buffer.getvalue(),
                key=s3_key,
                bucket_name=BUCKET_NAME
            )
            
            print(f"✅ Saved {len(result_df)} Cambridge restaurants to s3://{BUCKET_NAME}/{s3_key}")
            return f"s3://{BUCKET_NAME}/{s3_key}"
        else:
            print("No data collected")
            return None

    # Execute the task
    get_food_establishments()

# Create the DAG instance
food_establishments_dag = food_establishments_pipeline()