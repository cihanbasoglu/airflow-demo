import duckdb
import pandas as pd
from datetime import datetime, timedelta

DB = "/usr/local/airflow/dags/app_store_ratings/app_store_ratings.duckdb"

def avg_by_country(execution_date):
    con = duckdb.connect(DB)
    
    end_date = execution_date  
    exec_dt = datetime.strptime(execution_date, '%Y-%m-%d')
    start_date = (exec_dt - timedelta(days=1)).strftime('%Y-%m-%d')
    
    con.execute("""
    CREATE TABLE IF NOT EXISTS app_store_ratings_avg_by_country (
        date DATE,
        country VARCHAR,
        average_rating_by_country FLOAT
    );
    """)
    
    con.execute(f"""
    DELETE FROM app_store_ratings_avg_by_country 
    WHERE date BETWEEN '{start_date}' AND '{end_date}';
    """)
    
    con.execute(f"""
    INSERT INTO app_store_ratings_avg_by_country (date, country, average_rating_by_country)
    SELECT 
        date, 
        country,
        avg(average_rating) as average_rating_by_country 
    FROM app_store_ratings_transformed
    WHERE date BETWEEN '{start_date}' AND '{end_date}'
    GROUP BY date, country;
    """)
    con.close()


