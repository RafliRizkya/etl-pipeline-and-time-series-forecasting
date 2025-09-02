from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timezone, timedelta
from src.operators.postgresql_to_bigquery_operator import PostgreSQLToBigQueryOperator
from src.utils.config_loader import load_table_config
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def run_full_etl(table_name, **kwargs):
    """Run full ETL for a given table (anonymous placeholders)"""
    try:
        logger.info(f"🚀 Starting full ETL for table: {table_name}")
        table_configs, _ = load_table_config()
        if table_name not in table_configs:
            raise Exception(f"Table {table_name} not found in config")
        config = table_configs[table_name]

        operator = PostgreSQLToBigQueryOperator(
            task_id=f"etl_{table_name}_operator",
            source_table=config.get('source_table', '<SOURCE_TABLE>'),
            destination_table=config.get('destination_table', '<DEST_TABLE>'),
            conn_id=config.get('conn_id', 'postgres_pagila'),
            extract_type=config.get('extract_type', 'full'),
            order_by=config.get('order_by'),
            custom_query=config.get('custom_query'),
            project_id=config.get('project_id', '<GOOGLE_CLOUD_PROJECT>'),
            dataset=config.get('dataset', '<BIGQUERY_DATASET>'),
        )
        result = operator.execute(kwargs)
        logger.info(f"✅ ETL completed for {table_name}: {result}")
        return result

    except Exception as e:
        logger.error(f"❌ ETL failed for {table_name}: {e}")
        import traceback
        logger.error(traceback.format_exc())
        raise

# Timezone WIB
WIB = timezone(timedelta(hours=7))

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "start_date": datetime(2025, 8, 29, tzinfo=WIB),
    "catchup": False,
}

dag = DAG(
    "etl_full_postgresql",
    default_args=default_args,
    description="Full ETL DAG - manual trigger",
    schedule=None,  # manual trigger only
    catchup=False,
    tags=["etl", "postgres", "bigquery", "full"],
    max_active_runs=1,
)

with dag:
    start_task = EmptyOperator(task_id="start")
    end_task = EmptyOperator(task_id="end")

    # Load tables from config
    table_configs, _ = load_table_config()
    processable_tables = list(table_configs.keys())
    etl_tasks = []

    for table_name in processable_tables:
        etl_task = PythonOperator(
            task_id=f"etl_{table_name}",
            python_callable=run_full_etl,
            op_kwargs={"table_name": table_name},
            provide_context=True,
        )
        etl_tasks.append(etl_task)

    # Set dependencies
    if etl_tasks:
        start_task >> etl_tasks >> end_task
    else:
        start_task >> end_task
