from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime,timedelta
from dotenv import load_dotenv
import requests 
import os 
import logging
import json
from airflow.operators.python import PythonOperator

logger=logging.getLogger(__name__)
logger.setLevel(logging.INFO)

load_dotenv()

#requests library to get data from pg

dag=DAG(
    dag_id='coin_gecko_to_s3',
    start_date=datetime(2025,12,1),
    schedule='@daily',
    catchup=False
)

def getData():
    url = "https://api.coingecko.com/api/v3/coins/markets"
    params = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": 100,
        "page": 1,
        "sparkline": "false"
    }
    coingecko_API_KEY=os.getenv("coingecko_API_KEY")
    headers = {"x-cg-demo-api-key": coingecko_API_KEY}

    response = requests.get(url, params=params, headers=headers)

    # print(response.json())
    logger.info(response.json())
    if response.status_code == 200:
        data=response.json()
        print(data)
        with open('/usr/local/airflow/include/coin_gecko.json','w') as f:
            data=response.json()
            json.dump(data,f,indent=2)
            logger.info("Data written to coin_gecko.json")

getdata =PythonOperator(
    task_id='get_data',
    python_callable=getData,
    dag=dag
)

def upload_to_s3_helper():
    s3=S3Hook(aws_conn_id="aws_default")
    file_path='/usr/local/airflow/include/coin_gecko.json'
    S3_BUCKET='landing-bucket-crypto-data'
    S3_KEY='MARKET_CAP_JSON_DUMP.csv'
    s3.load_file(
        filename=file_path,
        bucket_name=S3_BUCKET,
        key=S3_KEY,
        replace=True
    )
    logger.info("data loaded to s3 succesfully")
    

upload_to_s3=PythonOperator(
    task_id="upload_to_s3",
    python_callable=upload_to_s3_helper,
    dag=dag
)

getdata >> upload_to_s3 
    
