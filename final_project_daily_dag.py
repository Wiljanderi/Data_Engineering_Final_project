from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime, timedelta

PROJECT_ID = 'composed-world-445908-a8'
DATASET_ID = 'Final_project'

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 12, 27),
    'retries': 1,
}

with DAG(
    'final_project_combined_daily',
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily", 
    catchup=False,
    tags=["bigquery", "final_project", "daily"],
) as dag:

    # sql_query = f"""
    # CREATE OR REPLACE TABLE `{PROJECT_ID}.{DATASET_ID}.weather_data_daily_{{{{ ds_nodash }}}}` AS
    # SELECT
    #   Name, FMISID, Time, Temperature, Humidity, WindSpeed, WindDirection, Pressure, Status, processed_at
    # FROM `{PROJECT_ID}.{DATASET_ID}.weather_data_{{{{ ds_nodash }}}}_*`
    # WHERE Status != 'Missing';
    # 
    sql_query = f"""
    CREATE OR REPLACE TABLE `{PROJECT_ID}.{DATASET_ID}.weather_data_daily_{{{{ ds_nodash }}}}` AS
    SELECT DISTINCT
        Name, FMISID, Time, Temperature, Humidity, WindSpeed, WindDirection, Pressure, Status, processed_at
    FROM `{PROJECT_ID}.{DATASET_ID}.weather_data_{{{{ ds_nodash }}}}_*`
    WHERE 
        Status != 'Missing'
        AND Temperature BETWEEN -60 AND 60
        AND Humidity BETWEEN 0 AND 100
        AND WindSpeed BETWEEN 0 AND 100
        AND Pressure BETWEEN 0 AND 1500
        AND WindDirection BETWEEN 0 AND 360
        AND CAST(Time AS TIMESTAMP) > TIMESTAMP '2025-12-01 00:00:00'
        AND CAST(Time AS TIMESTAMP) < TIMESTAMP '2027-12-31 23:59:59'
        AND CAST(processed_at AS TIMESTAMP) > TIMESTAMP '2025-12-01 00:00:00'
        AND CAST(processed_at AS TIMESTAMP) < TIMESTAMP '2027-12-31 23:59:59';
    """
    combine_task = BigQueryInsertJobOperator(
        task_id='final_project_combined_daily',
        gcp_conn_id="gcp_bq_con",
        configuration={
            "query": {
                "query": sql_query,
                "useLegacySql": False,
            }
        }
    )

    