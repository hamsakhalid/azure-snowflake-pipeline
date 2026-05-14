"""
snowflake_loader.py
--------------------
Handles bulk loading of transformed DataFrames into Snowflake.
Uses MERGE for idempotent upserts + supports SCD Type 2 dimension loads.
"""

import os
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import logging
from contextlib import contextmanager
from typing import Optional

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────
# SNOWFLAKE CONNECTION
# ─────────────────────────────────────────

class SnowflakeConnection:
    """
    Manages Snowflake connections using environment variables.
    In production: secrets fetched from Azure Key Vault.
    """

    def __init__(self):
        self.config = {
            "account":    os.environ["SNOWFLAKE_ACCOUNT"],
            "user":       os.environ["SNOWFLAKE_USER"],
            "password":   os.environ["SNOWFLAKE_PASSWORD"],
            "warehouse":  os.environ.get("SNOWFLAKE_WAREHOUSE", "MEDICORE_WH"),
            "database":   os.environ.get("SNOWFLAKE_DATABASE", "MEDICORE_DB"),
            "schema":     os.environ.get("SNOWFLAKE_SCHEMA", "STAGING"),
            "role":       os.environ.get("SNOWFLAKE_ROLE", "DATA_ENGINEER_ROLE"),
        }

    @contextmanager
    def get_connection(self):
        conn = snowflake.connector.connect(**self.config)
        try:
            yield conn
        finally:
            conn.close()
            logger.debug("Snowflake connection closed.")


# ─────────────────────────────────────────
# SNOWFLAKE LOADER
# ─────────────────────────────────────────

class SnowflakeLoader:
    """
    Loads DataFrames to Snowflake using three strategies:
      1. TRUNCATE + INSERT (full refresh — staging tables)
      2. MERGE/UPSERT     (idempotent — fact tables)
      3. SCD Type 2       (history-preserving — dimension tables)
    """

    def __init__(self, connection: SnowflakeConnection = None):
        self.conn_manager = connection or SnowflakeConnection()

    # ── Strategy 1: Stage Load (truncate + bulk insert) ──────────────

    def load_staging(self, df: pd.DataFrame, table: str) -> int:
        """
        Truncates staging table and bulk-inserts new records.
        Fast — uses Snowflake's write_pandas for vectorized copy.
        """
        logger.info(f"Loading {len(df):,} records → STAGING.{table}")

        with self.conn_manager.get_connection() as conn:
            cursor = conn.cursor()

            # Truncate first (staging = transient, always fresh)
            cursor.execute(f"TRUNCATE TABLE STAGING.{table}")
            logger.debug(f"  Truncated STAGING.{table}")

            # Bulk insert via write_pandas
            success, nchunks, nrows, _ = write_pandas(
                conn=conn,
                df=df,
                table_name=table,
                schema="STAGING",
                auto_create_table=False,
                overwrite=False,
            )

            if success:
                logger.info(f"  ✓ Loaded {nrows:,} rows in {nchunks} chunk(s)")
            else:
                raise RuntimeError(f"write_pandas failed for {table}")

            return nrows

    # ── Strategy 2: Upsert (MERGE into fact tables) ───────────────────

    def upsert_fact(self, df: pd.DataFrame, target_table: str,
                    merge_key: str, stage_table: str) -> dict:
        """
        Loads staging → runs MERGE into fact table.
        Idempotent: safe to re-run on same dataset.
        """
        # First load to staging
        self.load_staging(df, stage_table)

        with self.conn_manager.get_connection() as conn:
            cursor = conn.cursor()

            # Build MERGE statement dynamically
            cols = [c for c in df.columns if c != merge_key]
            update_clause = ", ".join([f"t.{c} = s.{c}" for c in cols])
            insert_cols = ", ".join(df.columns)
            insert_vals = ", ".join([f"s.{c}" for c in df.columns])

            merge_sql = f"""
                MERGE INTO FACT.{target_table} t
                USING STAGING.{stage_table} s
                  ON t.{merge_key} = s.{merge_key}
                WHEN MATCHED THEN
                  UPDATE SET {update_clause},
                             t._LAST_UPDATED = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN
                  INSERT ({insert_cols})
                  VALUES ({insert_vals});
            """

            cursor.execute(merge_sql)
            result = cursor.fetchone()
            inserted = result[0] if result else 0
            updated  = result[1] if result and len(result) > 1 else 0

            logger.info(f"  ✓ MERGE complete → "
                        f"{inserted:,} inserted | {updated:,} updated")
            return {"inserted": inserted, "updated": updated}

    # ── Strategy 3: SCD Type 2 (dimension history) ───────────────────

    def load_scd2(self, df: pd.DataFrame, target_table: str,
                  natural_key: str, tracked_cols: list) -> dict:
        """
        Implements SCD Type 2 for dimension tables:
        - Detects changed records by comparing tracked_cols
        - Expires old record (sets EFF_END_DATE, IS_CURRENT = FALSE)
        - Inserts new version as current record
        """
        logger.info(f"SCD2 load → DIM.{target_table} "
                    f"({len(df):,} incoming records)")

        with self.conn_manager.get_connection() as conn:
            cursor = conn.cursor()

            # Step 1: Load incoming data to a temp stage
            stage_name = f"TMP_{target_table}"
            self.load_staging(df, stage_name)

            # Step 2: Expire changed records
            change_detection = " OR ".join(
                [f"t.{c} <> s.{c}" for c in tracked_cols]
            )
            expire_sql = f"""
                UPDATE DIM.{target_table} t
                SET    t.EFF_END_DATE = CURRENT_DATE() - 1,
                       t.IS_CURRENT   = FALSE
                FROM   STAGING.{stage_name} s
                WHERE  t.{natural_key} = s.{natural_key}
                  AND  t.IS_CURRENT = TRUE
                  AND  ({change_detection});
            """
            cursor.execute(expire_sql)
            expired = cursor.rowcount
            logger.info(f"  ↩ Expired {expired:,} old dimension records")

            # Step 3: Insert new versions
            tracked_str = ", ".join(tracked_cols)
            insert_sql = f"""
                INSERT INTO DIM.{target_table}
                SELECT s.*,
                       CURRENT_DATE()  AS EFF_START_DATE,
                       '9999-12-31'    AS EFF_END_DATE,
                       TRUE            AS IS_CURRENT,
                       CURRENT_TIMESTAMP() AS _LOAD_TIMESTAMP
                FROM   STAGING.{stage_name} s
                WHERE  NOT EXISTS (
                    SELECT 1 FROM DIM.{target_table} t
                    WHERE t.{natural_key} = s.{natural_key}
                      AND t.IS_CURRENT = TRUE
                );
            """
            cursor.execute(insert_sql)
            inserted = cursor.rowcount
            logger.info(f"  ✓ Inserted {inserted:,} new/updated dimension records")

        return {"expired": expired, "inserted": inserted}

    # ── Helper: validate row count after load ─────────────────────────

    def validate_row_count(self, table: str, schema: str,
                           expected_min: int) -> bool:
        with self.conn_manager.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(f"SELECT COUNT(*) FROM {schema}.{table}")
            actual = cursor.fetchone()[0]
            passed = actual >= expected_min
            status = "✓ PASS" if passed else "✗ FAIL"
            logger.info(f"  Row count check {schema}.{table}: "
                        f"{actual:,} rows [{status}]")
            return passed
