"""
clinical_pipeline_dag.py
-------------------------
Apache Airflow DAG — Daily clinical data pipeline orchestration.
Schedule: Every day at 02:00 UTC (off-peak hours)

Pipeline stages:
  1. ingest_claims_api       → Pull claims from FHIR REST API → Azure Blob
  2. ingest_providers_csv    → Pick up provider roster CSVs from Blob
  3. transform_claims        → Python transform + PHI mask + DQ check
  4. transform_providers     → Validate + standardize provider data
  5. load_staging_snowflake  → Bulk load to Snowflake STAGING schema
  6. load_dimensions         → SCD2 upsert → DIM.DIM_PATIENT, DIM_PROVIDER
  7. load_facts              → MERGE → FACT.FACT_CLAIMS
  8. refresh_reporting_views → Refresh materialized reporting views
  9. validate_row_counts     → Post-load row count assertions
  10. send_pipeline_summary  → Slack/email notification with run stats
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.trigger_rule import TriggerRule
import logging

logger = logging.getLogger(__name__)

# ── DAG default arguments ─────────────────────────────────────

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email":            ["data-alerts@medicore.com"],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

# ── DAG definition ─────────────────────────────────────────────

with DAG(
    dag_id="clinical_data_pipeline_daily",
    default_args=DEFAULT_ARGS,
    description="Daily ETL: FHIR API + CSV → Azure Blob → Snowflake Star Schema",
    schedule_interval="0 2 * * *",        # 02:00 UTC every day
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,                    # Prevent concurrent runs
    tags=["healthcare", "snowflake", "etl", "production"],
) as dag:

    # ── Stage 0: Pipeline start ──────────────────────────────

    pipeline_start = EmptyOperator(task_id="pipeline_start")

    # ── Stage 1 & 2: Ingest (parallel) ──────────────────────

    def ingest_claims_from_api(**context):
        """Pull claims from FHIR API and upload to Azure Blob raw/claims/"""
        from src.ingestion.api_client import FHIRApiClient
        from src.ingestion.blob_uploader import BlobUploader

        run_date = context["ds"]
        logger.info(f"Ingesting claims for {run_date}")

        client = FHIRApiClient()
        claims_df = client.fetch_claims(date=run_date)
        logger.info(f"  Fetched {len(claims_df):,} claim records")

        uploader = BlobUploader()
        blob_path = f"raw/claims/{run_date}/claims_{run_date}.parquet"
        uploader.upload_dataframe(claims_df, blob_path)
        logger.info(f"  Uploaded to blob: {blob_path}")

        # Push row count to XCom for downstream validation
        context["ti"].xcom_push(key="claims_ingested", value=len(claims_df))
        return blob_path

    def ingest_providers_csv(**context):
        """Pick up provider roster CSV from Blob landing zone"""
        from src.ingestion.blob_uploader import BlobUploader

        uploader = BlobUploader()
        files = uploader.list_new_files("raw/providers/")
        logger.info(f"  Found {len(files)} new provider file(s)")
        context["ti"].xcom_push(key="provider_files", value=files)
        return files

    ingest_claims = PythonOperator(
        task_id="ingest_claims_api",
        python_callable=ingest_claims_from_api,
    )

    ingest_providers = PythonOperator(
        task_id="ingest_providers_csv",
        python_callable=ingest_providers_csv,
    )

    # ── Stage 3 & 4: Transform (parallel) ───────────────────

    def transform_claims(**context):
        from src.transformation.claims_transformer import ClaimsTransformer
        from src.ingestion.blob_uploader import BlobUploader
        import pandas as pd

        run_date = context["ds"]
        blob_path = context["ti"].xcom_pull(task_ids="ingest_claims_api")

        uploader = BlobUploader()
        df = uploader.read_parquet(blob_path)

        transformer = ClaimsTransformer()
        transformed_df, dq_result = transformer.transform(df, run_id=run_date)

        if dq_result.dq_score < 70:
            raise ValueError(f"DQ score too low: {dq_result.dq_score}% — "
                             f"pipeline halted to prevent bad data load")

        out_path = f"processed/claims/{run_date}/claims_{run_date}.parquet"
        uploader.upload_dataframe(transformed_df, out_path)

        context["ti"].xcom_push(key="dq_score", value=dq_result.dq_score)
        context["ti"].xcom_push(key="claims_transformed", value=len(transformed_df))
        return out_path

    transform_claims_task = PythonOperator(
        task_id="transform_claims",
        python_callable=transform_claims,
    )

    transform_providers_task = PythonOperator(
        task_id="transform_providers",
        python_callable=lambda **ctx: logger.info("Provider transform placeholder"),
    )

    # ── Stage 5: Load to Snowflake Staging ──────────────────

    def load_to_snowflake_staging(**context):
        from src.loading.snowflake_loader import SnowflakeLoader
        from src.ingestion.blob_uploader import BlobUploader

        run_date = context["ds"]
        blob_path = context["ti"].xcom_pull(task_ids="transform_claims")

        uploader = BlobUploader()
        df = uploader.read_parquet(blob_path)

        loader = SnowflakeLoader()
        rows = loader.load_staging(df, "STG_CLAIMS")
        logger.info(f"Loaded {rows:,} rows to STAGING.STG_CLAIMS")
        context["ti"].xcom_push(key="staging_rows", value=rows)

    load_staging = PythonOperator(
        task_id="load_staging_snowflake",
        python_callable=load_to_snowflake_staging,
    )

    # ── Stage 6: Load Dimensions (SCD2) ─────────────────────

    load_dim_patient = SnowflakeOperator(
        task_id="load_dim_patient",
        snowflake_conn_id="snowflake_medicore",
        sql="sql/stored_procedures/sp_load_dim_patient.sql",
        warehouse="MEDICORE_WH",
        database="MEDICORE_DB",
        schema="DIM",
    )

    load_dim_provider = SnowflakeOperator(
        task_id="load_dim_provider",
        snowflake_conn_id="snowflake_medicore",
        sql="sql/stored_procedures/sp_load_dim_provider.sql",
        warehouse="MEDICORE_WH",
        database="MEDICORE_DB",
        schema="DIM",
    )

    # ── Stage 7: Load Fact Table ─────────────────────────────

    load_fact_claims = SnowflakeOperator(
        task_id="load_fact_claims",
        snowflake_conn_id="snowflake_medicore",
        sql="sql/stored_procedures/sp_load_fact_claims.sql",
        warehouse="MEDICORE_WH",
        database="MEDICORE_DB",
        schema="FACT",
    )

    # ── Stage 8: Refresh Reporting Views ────────────────────

    refresh_views = SnowflakeOperator(
        task_id="refresh_reporting_views",
        snowflake_conn_id="snowflake_medicore",
        sql="""
            ALTER MATERIALIZED VIEW REPORTING.VW_CLAIMS_SUMMARY RESUME;
            ALTER MATERIALIZED VIEW REPORTING.VW_PROVIDER_PERFORMANCE RESUME;
            ALTER MATERIALIZED VIEW REPORTING.VW_MONTHLY_COST_TREND RESUME;
        """,
        snowflake_conn_id="snowflake_medicore",
    )

    # ── Stage 9: Row Count Validation ───────────────────────

    def validate_counts(**context):
        from src.loading.snowflake_loader import SnowflakeLoader
        loader = SnowflakeLoader()

        staged = context["ti"].xcom_pull(task_ids="load_staging_snowflake",
                                          key="staging_rows") or 0
        ok = loader.validate_row_count("FACT_CLAIMS", "FACT", expected_min=staged)
        if not ok:
            raise AssertionError("Row count validation failed after load!")
        logger.info("  ✓ All row count validations passed")

    validate_task = PythonOperator(
        task_id="validate_row_counts",
        python_callable=validate_counts,
    )

    # ── Stage 10: Send Summary ───────────────────────────────

    pipeline_end = EmptyOperator(
        task_id="pipeline_end",
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # ── DAG dependencies ────────────────────────────────────────
    #
    #   pipeline_start
    #        ├── ingest_claims ──── transform_claims ──┐
    #        └── ingest_providers ─ transform_providers ┤
    #                                                   ├── load_staging
    #                                                   │       ├── load_dim_patient ─┐
    #                                                   │       └── load_dim_provider ─┤
    #                                                   │                              └── load_fact_claims
    #                                                   │                                       └── refresh_views
    #                                                   │                                               └── validate
    #                                                   └──────────────────────────────────────────── pipeline_end

    pipeline_start >> [ingest_claims, ingest_providers]
    ingest_claims >> transform_claims_task
    ingest_providers >> transform_providers_task
    [transform_claims_task, transform_providers_task] >> load_staging
    load_staging >> [load_dim_patient, load_dim_provider]
    [load_dim_patient, load_dim_provider] >> load_fact_claims
    load_fact_claims >> refresh_views >> validate_task >> pipeline_end
