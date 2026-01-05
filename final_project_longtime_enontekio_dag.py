from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime

PROJECT_ID = 'composed-world-445908-a8'
DATASET_ID = 'Final_project'
PLACE_ID= 'enontekia'

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 12, 27),
    'retries': 1,
}

with DAG(
    'final_project_combined_long_term_enontekia',
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule = "0 3 * * *",  
    catchup=False,
    tags=["bigquery", "final_project", "enontekia_lentoasema"],
) as dag:  
    # This query uses a wildcard (*) to capture every daily combined table
    # This avoids using INSERT INTO, which requires billing
    sql_query = f"""CREATE OR REPLACE TABLE `{PROJECT_ID}.{DATASET_ID}.weather_data_{PLACE_ID}` AS
    SELECT
        Name, 
        FMISID, 
        Temperature,
        WindSpeed,
        Humidity,
        processed_at
    FROM 
        `{PROJECT_ID}.{DATASET_ID}.weather_data_daily_*`
    WHERE 
        Name='Enontekiö lentoasema'
    """

    # Single task to maintain the view
    setup_long_term_view = BigQueryInsertJobOperator(
        task_id='final_project_combined_long_term_enontekia',
        gcp_conn_id="gcp_bq_con",
        configuration={
            "query": {
                "query": sql_query,
                "useLegacySql": False,
            }
        }
    )