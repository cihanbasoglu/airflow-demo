import duckdb
import pandas as pd
from datetime import datetime

DB = "/usr/local/airflow/dags/app_store_ratings/app_store_ratings.duckdb"
today_date = datetime.now().strftime('%Y-%m-%d')

def check_if_new_data_exists():
    con = duckdb.connect(DB)
    try:
        df = con.execute("""
            select distinct CAST(date AS DATE) as date from app_store_ratings_raw
        """).df()
        df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d')

        if df.empty:
            raise Exception("No data found in app_store_ratings_raw")

        if today_date not in df['date'].values:
            raise Exception("No new data found in app_store_ratings_raw")

    except Exception as e:
        print(e)
        raise e
    finally:
        con.close()