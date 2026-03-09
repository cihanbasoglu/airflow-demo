from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys
import os
import duckdb
DB = "/usr/local/airflow/dags/app_store_ratings/app_store_ratings.duckdb"
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import extract_raw_data
import increment_data
import avg_by_country
import check_if_new_data_exists

def extract():
    extract_raw_data.extract_and_save()
    # extract_raw_data.insert_empty_data()

def transform():
    increment_data.transform_and_increment_raw_data()

def check_new_data():
    check_if_new_data_exists.check_if_new_data_exists()

def avg_by_country_func(execution_date):
    avg_by_country.avg_by_country(execution_date)

def print_results():
    con = duckdb.connect(DB)
    df = con.execute("""
        select * from app_store_ratings_avg_by_country
    """).df()
    df2 = con.execute(""" select * from app_store_ratings_transformed
    """).df()
    df3 = con.execute(""" select * from app_store_ratings_raw
    """).df()
    print("app_store_ratings_avg_by_country")
    print(df.head(40))
    print("app_store_ratings_transformed")
    print(df2.head(40))
    print("app_store_ratings_raw")
    print(df3.head(40))
    con.close()

with DAG(
    dag_id="app_store_ratings_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@daily", # translates to 0 0 * * * in cron notation
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=extract,
    )

    check_if_new_data_exists_task = PythonOperator(
        task_id="check_if_new_data_exists_task",
        python_callable=check_new_data,
    )

    transform_task = PythonOperator(
        task_id="increment_data_task",
        python_callable=transform,
    )

    avg_by_country_task = PythonOperator(
        task_id="avg_by_country_task",
        python_callable=avg_by_country_func,
        op_kwargs={'execution_date': '{{ ds }}'},
    )
    print_results_task = PythonOperator(
        task_id="print_results_task",
        python_callable=print_results,
    )

    extract_task >> check_if_new_data_exists_task >> transform_task >> avg_by_country_task >> print_results_task