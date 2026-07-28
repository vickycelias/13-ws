from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime

def say_hello():
    print("🎉 Hello, Airflow 3.0 is working correctly!")

with DAG(
    dag_id="hello_airflow",
    start_date=datetime(2025, 4, 29),
    schedule="@once",  # ✅ Just run once manually
    catchup=False,
    tags=["example"],
) as dag:
    
    task_say_hello = PythonOperator(
        task_id="say_hello_task",
        python_callable=say_hello,
    )
