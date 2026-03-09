import os
import time
import requests
import pandas as pd
from datetime import datetime
import duckdb

DB = "/usr/local/airflow/dags/app_store_ratings/app_store_ratings.duckdb"
country_list = ['CA', 'JP', 'US', 'TR', 'FR', 'DE', 'ES', 'NL', 'SE']

app_list = [{'app_id': '284882215', 'app_name': 'facebook'},
            {'app_id': '389801252', 'app_name': 'instagram'},
            {'app_id': '6739616715', 'app_name': 'maple story idle'}
]

print(app_list)
print(country_list)
API_KEY = os.getenv("APP_STORE_API_KEY") if os.getenv("APP_STORE_API_KEY") else "BLABLA"

print(API_KEY)

def create_table():
    con = duckdb.connect(DB)
    con.execute("""
        DROP TABLE IF EXISTS app_store_ratings_raw;
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS app_store_ratings_raw (
            date VARCHAR,
            app_id VARCHAR,
            country VARCHAR,
            average_rating VARCHAR,
            app_name VARCHAR,
        )
    """)
    con.close()

def get_app_store_data(app_id, country):
    url= f"https://itunes.apple.com/lookup?id={app_id}&country={country}"
    response = requests.get(url)

    json_data = response.json()
    if 'results' not in json_data or len(json_data['results']) == 0:
        print(f"No data found for app_id={app_id} in country={country}")
        columns = ['date', 'app_id', 'country', 'average_rating']
        null_df = pd.DataFrame(columns=columns)
        return null_df
        
    else:
        result = json_data['results'][0]
        average_rating = result.get('averageUserRating', None)
        df = pd.DataFrame([{
            'date': datetime.now().strftime('%Y-%m-%d'),
            'app_id': 'id' + str(app_id),
            'country': country,
            'average_rating': average_rating
        }])
        return df

def extract_and_save():
    create_table()
    all_df = pd.DataFrame()
    max_retries = 3

    for app in app_list:
        app_id = app['app_id']
        app_name = app['app_name']
        print('downloading data for app_name: ', app_name)

        for country in country_list:
            retry_count = 0
            while retry_count < max_retries:
                try:
                    print('downloading data for country: ', country)
                    df = get_app_store_data(app_id, country)
                    df = df.astype(str)
                    df['app_name'] = app_name
                    df.loc[df['average_rating'] == '0', 'average_rating'] = None
                    all_df = pd.concat([all_df, df], ignore_index=True)
                    break
                except Exception as e:
                    print(f"Error downloading data for app_id={app_id} in country={country}: {e}")
                    retry_count += 1
                    time.sleep(1)

            if retry_count == max_retries:
                print(f"Max retries reached for app_id={app_id} in country={country}")
                raise Exception(f"Max retries reached for app_id={app_id} in country={country}")

    con = duckdb.connect(DB)
    con.execute("INSERT INTO app_store_ratings_raw SELECT * FROM all_df")
    con.close()

def insert_empty_data():
    create_table()
    empty_df = pd.DataFrame(columns=['date', 'app_id', 'country', 'average_rating', 'app_name'])
    con = duckdb.connect(DB)
    con.execute("INSERT INTO app_store_ratings_raw SELECT * FROM empty_df")
    con.close()