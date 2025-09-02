from airflow.models import BaseOperator
from airflow.hooks.postgres_hook import PostgresHook
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
import pandas as pd
from google.cloud import bigquery


class PostgreSQLToBigQueryOperator(BaseOperator):
    def __init__(
        self,
        source_table: str,
        destination_table: str,
        project_id: str,
        dataset: str,
        conn_id: str = "postgres_pagila",
        extract_type: str = "full",
        order_by: str = None,
        custom_query: str = None,
        gcp_conn_id: str = "google_cloud_default",
        *args,
        **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.source_table = source_table
        self.destination_table = destination_table
        self.conn_id = conn_id
        self.extract_type = extract_type
        self.order_by = order_by
        self.custom_query = custom_query
        self.project_id = project_id
        self.dataset = dataset
        self.gcp_conn_id = gcp_conn_id

    def execute(self, context):
        self.log.info(f"🔌 Connecting to PostgreSQL via Airflow connection: {self.conn_id}")
        hook = PostgresHook(postgres_conn_id=self.conn_id)

        # Build SQL query
        if self.custom_query:
            sql = self.custom_query
            self.log.info("📝 Using custom query")
        elif self.extract_type == "full":
            if self.order_by:
                sql = f"SELECT * FROM {self.source_table} ORDER BY {self.order_by}"
            else:
                sql = f"SELECT * FROM {self.source_table}"
        else:
            raise ValueError(f"Unsupported extract_type: {self.extract_type}")

        self.log.info(f"📝 Running query: {sql[:200]}...")  # log first 200 chars

        # Execute query and get data
        with hook.get_conn() as conn:
            df = pd.read_sql(sql, conn)

        self.log.info(f"📊 Retrieved {len(df)} records from {self.source_table}")

        if df.empty:
            self.log.warning("⚠️ No data retrieved, skipping load")
            return "No data to load"

        # Load to BigQuery
        self._load_to_bigquery(df)
        return f"Loaded {len(df)} records to {self.destination_table}"

    def _load_to_bigquery(self, df: pd.DataFrame):
        """Clean DataFrame and load to BigQuery"""

        # 🔄 Convert datetime columns
        for col in ["rental_date", "return_date"]:
            if col in df.columns:
                self.log.info(f"🛠️ Converting '{col}' to TIMESTAMP")
                df[col] = pd.to_datetime(df[col], errors="coerce")

        # ⏱️ Ensure duration is float
        if "duration" in df.columns:
            self.log.info("🛠️ Ensuring 'duration' is float64 (hours from PostgreSQL)")
            df["duration"] = pd.to_numeric(df["duration"], errors="coerce").astype("float64")

        # 🧹 Clean object → string
        for col in df.columns:
            if df[col].dtype == "object":
                df[col] = df[col].fillna("").astype(str)

        self.log.info(f"📋 Final DataFrame dtypes: {dict(df.dtypes)}")

        # 🚀 Upload to BigQuery via google.cloud.bigquery
        bq_hook = BigQueryHook(gcp_conn_id=self.gcp_conn_id, use_legacy_sql=False)
        client = bigquery.Client(
            credentials=bq_hook.get_credentials(),
            project=self.project_id
        )

        job_config = bigquery.LoadJobConfig(
            schema=[
                bigquery.SchemaField("customer_id", "INT64"),
                bigquery.SchemaField("customer_name", "STRING"),
                bigquery.SchemaField("email", "STRING"),
                bigquery.SchemaField("film_title", "STRING"),
                bigquery.SchemaField("rental_date", "TIMESTAMP"),
                bigquery.SchemaField("return_date", "TIMESTAMP"),
                bigquery.SchemaField("duration", "FLOAT64"),
                bigquery.SchemaField("store_id", "INT64"),
                bigquery.SchemaField("total_payment", "FLOAT64"),
            ],
            write_disposition="WRITE_TRUNCATE",  # replace tiap run
        )

        table_id = f"{self.project_id}.{self.dataset}.{self.destination_table}"
        self.log.info(f"📤 Loading data to BigQuery table {table_id}")

        job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
        job.result()  # Wait until done

        self.log.info(f"✅ Successfully loaded {len(df)} records to {table_id}")
