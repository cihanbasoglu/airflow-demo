import duckdb
import pandas as pd

DB = "/usr/local/airflow/dags/app_store_ratings/app_store_ratings.duckdb"

def transform_and_increment_raw_data():
    con = duckdb.connect(DB)

    con.execute("""
    CREATE TABLE IF NOT EXISTS app_store_ratings_transformed (
        date DATE,
        app_id VARCHAR,
        country VARCHAR,
        average_rating FLOAT,
        app_name VARCHAR
    );

    delete from app_store_ratings_transformed where date in (select distinct CAST(date AS DATE) from app_store_ratings_raw);
    
    insert into app_store_ratings_transformed (date, app_id, country, average_rating, app_name)
    SELECT 
    TRY_CAST(date AS DATE) as date, 
    TRY_CAST(app_id AS VARCHAR) as app_id, 
    TRY_CAST(country AS VARCHAR) as country,
    TRY_CAST(average_rating AS FLOAT) as average_rating,
    TRY_CAST(app_name AS VARCHAR) as app_name
    FROM app_store_ratings_raw
    """)
    con.close()

