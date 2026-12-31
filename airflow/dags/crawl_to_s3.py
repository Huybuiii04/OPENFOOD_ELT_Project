from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime, timedelta
import sys

# Add scripts folder to path
sys.path.insert(0, '/opt/airflow/scripts')

# Import từ scripts
from Crawl_API import run_crawl
from load_snowflake import load_raw_products

def create_s3_bucket(**context):
    BUCKET_NAME = "raw-food-project"
    s3 = S3Hook(aws_conn_id="aws_default")
    
    if s3.check_for_bucket(BUCKET_NAME):
        print(f"Bucket {BUCKET_NAME} already exists")
        return
    s3.create_bucket(bucket_name=BUCKET_NAME, region_name='ap-southeast-1')
    print(f"Created bucket {BUCKET_NAME}")

def run_crawler(**context):
    """Crawl data and upload to S3"""
    print("Starting crawler...")
    try:
        run_crawl()
        print("Crawler completed successfully")
        return {"status": "success"}
    except Exception as e:
        print(f"Error running crawler: {str(e)}")
        raise

with DAG(
    dag_id="crawl_to_s3_v27",
    schedule_interval="@daily",
    start_date=datetime(2025, 11, 11),
    catchup=False,
    max_active_runs=1,  # runs share one checkpoint
    tags=["crawl", "s3"],
    default_args={
        "execution_timeout": timedelta(hours=4),
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
    }
) as dag:
    
    create_bucket_task = PythonOperator(
        task_id="create_s3_bucket",
        python_callable=create_s3_bucket,
        execution_timeout=timedelta(minutes=5)
    )
    
    crawl_task = PythonOperator(
        task_id="crawl_to_s3",
        python_callable=run_crawler,
        # 1000 pages at 10 requests/minute take about 100 minutes without retries
        execution_timeout=timedelta(hours=4)
    )
    
    load_task = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=load_raw_products,
        execution_timeout=timedelta(minutes=30)
    )
    
    create_bucket_task >> crawl_task >> load_task
