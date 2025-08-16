from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'jay',
    'start_date': days_ago(1),
    'retries': 1
}

with DAG(
    dag_id='youtube_trending_etl',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['youtube', 'spark', 'hive'],
) as dag:

    fetch_data = BashOperator(
        task_id='fetch_data',
        bash_command='python3 /home/jay/Desktop/ML_Final_Project/Big_data_project/fetch_youtube_data.py',
    )

    clean_transform = BashOperator(
        task_id='clean_transform',
        bash_command="""
            spark-submit \
            --master local \
            --deploy-mode client \
            /home/jay/Desktop/ML_Final_Project/Big_data_project/clean_transform_youtube_data.py
        """,
    )

    verify_load = BashOperator(
        task_id='verify_load',
        bash_command="""
            hive -e 'SELECT region, COUNT(*) FROM youtube_data.trending_videos1 GROUP BY region;'
        """
    )

    fetch_data >> clean_transform >> verify_load
