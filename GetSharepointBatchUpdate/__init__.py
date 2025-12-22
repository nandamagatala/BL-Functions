import json
import logging
import azure.functions as func
import databricks.sql as sql
import os
import time
import datetime
from zoneinfo import ZoneInfo



ENVIRONMENT = os.getenv("ENVIRONMENT", "dev").lower()
DB_SCHEMA = f"beliv_{ENVIRONMENT}.synexis" 
INGEST_BATCH_TABLE = f"{DB_SCHEMA}.file_ingestion_batch"
SYNEXYS_INGESTION_AUDIT_TABLE = f"{DB_SCHEMA}.File_Ingestion_Execution"



# --------------------------- Time Utilities ---------------------------
def get_gt_tz_now() -> datetime.datetime:
    """
    Returns current datetime in Guatemala timezone (tz removed for DB safety)
    """
    GT_TZ = ZoneInfo("America/Guatemala")
    return datetime.datetime.now(GT_TZ).replace(tzinfo=None)



# --------------------------- SQL ---------------------------

GET_LATEST_BATCH_SQL = f"""
SELECT batch_id
FROM {INGEST_BATCH_TABLE}
ORDER BY start_time DESC
LIMIT 1
"""

RETRY_AWARE_BATCH_UPDATE_SQL = f"""
MERGE INTO {INGEST_BATCH_TABLE} b
USING (
    SELECT
        batch_id,
        COUNT(CASE WHEN status = 'success' THEN 1 END) AS success_cnt,
        COUNT(CASE WHEN status = 'failed' THEN 1 END)  AS failed_cnt,
        COUNT(CASE WHEN status = 'skipped' THEN 1 END) AS skipped_cnt
    FROM (
        SELECT e.*
        FROM {SYNEXYS_INGESTION_AUDIT_TABLE} e
        JOIN (
            SELECT
                batch_id,
                config_id,
                MAX(last_updated_at) AS max_updated
            FROM {SYNEXYS_INGESTION_AUDIT_TABLE}
            WHERE batch_id = ?
            GROUP BY batch_id, config_id
        ) latest
        ON  e.batch_id = latest.batch_id
        AND e.config_id = latest.config_id
        AND e.last_updated_at = latest.max_updated
    ) final
    GROUP BY batch_id
) s
ON b.batch_id = s.batch_id
WHEN MATCHED THEN UPDATE SET
    b.successful_files = s.success_cnt,
    b.failed_files     = s.failed_cnt,
    b.skip_files       = s.skipped_cnt,

    b.status = CASE
        WHEN s.failed_cnt > 0 THEN 'failed'
        WHEN s.success_cnt = b.total_files THEN 'success'
        ELSE 'Running'
    END,

    b.end_time = CASE
        WHEN b.end_time IS NULL
             AND (
                  s.failed_cnt > 0
                  OR s.success_cnt = b.total_files
             )
        THEN from_utc_timestamp(current_timestamp(), 'America/Guatemala')
        ELSE b.end_time
    END,

    b.last_updated_at = from_utc_timestamp(current_timestamp(), 'America/Guatemala')
"""

# --------------------------- DB Connection ---------------------------

def get_db_connection():
    return sql.connect(
        server_hostname=os.environ["SYNEXYS_DATABRICKS_SERVER_HOSTNAME"],
        http_path=os.environ["SYNEXYS_DATABRICKS_HTTP_PATH"],
        access_token=os.environ["SYNEXYS_DATABRICKS_ACCESS_TOKEN"]
    )

# --------------------------- Retry Helper ---------------------------

def execute_with_retry(cursor, sql_text, params=(), retries=3, wait=2):
    for attempt in range(retries):
        try:
            cursor.execute(sql_text, params)
            return
        except Exception as e:
            if attempt < retries - 1 and (
                "DELTA_METADATA_CHANGED" in str(e)
                or "ConcurrentAppendException" in str(e)
            ):
                logging.warning(f"Retrying SQL ({attempt+1}/{retries})")
                time.sleep(wait)
            else:
                raise

# --------------------------- HTTP Trigger ---------------------------

def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("🔁 Batch snapshot updater triggered (no parameters)")

    conn = None
    cursor = None

    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        # Step 1: Resolve latest batch_id
        cursor.execute(GET_LATEST_BATCH_SQL)
        row = cursor.fetchone()

        if not row or not row[0]:
            return func.HttpResponse(
                json.dumps({"status": "no_batches_found"}),
                status_code=200,
                mimetype="application/json"
            )

        batch_id = row[0]
        logging.info(f"Resolved latest batch_id: {batch_id}")

        # Step 2: Execute retry-aware merge
        execute_with_retry(
            cursor,
            RETRY_AWARE_BATCH_UPDATE_SQL,
            (batch_id,)
        )

        conn.commit()

        return func.HttpResponse(
            json.dumps({
                "status": "success",
                "batch_id": batch_id,
                "updated_at": get_gt_tz_now().isoformat()
            }),
            status_code=200,
            mimetype="application/json"
        )

    except Exception as e:
        logging.exception("Batch update failed")

        return func.HttpResponse(
            json.dumps({
                "status": "failed",
                "error": str(e)
            }),
            status_code=500,
            mimetype="application/json"
        )

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()
