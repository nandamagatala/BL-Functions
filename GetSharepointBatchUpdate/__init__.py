import json
import logging
import azure.functions as func
import databricks.sql as sql
import os
import time
from datetime import datetime

# --------------------------- SQL ---------------------------

RETRY_AWARE_BATCH_UPDATE_SQL = """
MERGE INTO beliv_prd.synexis.File_Ingestion_Batch b
USING (
    SELECT
        batch_id,
        COUNT(CASE WHEN status = 'success' THEN 1 END) AS success_cnt,
        COUNT(CASE WHEN status = 'failed' THEN 1 END)  AS failed_cnt,
        COUNT(CASE WHEN status = 'skipped' THEN 1 END) AS skipped_cnt
    FROM (
        SELECT e.*
        FROM beliv_prd.synexis.File_Ingestion_Execution e
        JOIN (
            SELECT
                batch_id,
                config_id,
                MAX(last_updated_at) AS max_updated
            FROM beliv_prd.synexis.File_Ingestion_Execution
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
    b.last_updated_at = CURRENT_TIMESTAMP
"""

# --------------------------- DB Connection ---------------------------

def get_db_connection():
    return sql.connect(
        server_hostname=os.environ["SYNEXYS_DATABRICKS_SERVER_HOSTNAME"],
        http_path=os.environ["SYNEXYS_DATABRICKS_HTTP_PATH"],
        access_token=os.environ["SYNEXYS_DATABRICKS_ACCESS_TOKEN"]
    )

# --------------------------- Retry Helper ---------------------------

def execute_with_retry(cursor, sql_text, params, retries=3, wait=2):
    for attempt in range(retries):
        try:
            cursor.execute(sql_text, params)
            return
        except Exception as e:
            if attempt < retries - 1 and (
                "DELTA_METADATA_CHANGED" in str(e)
                or "ConcurrentAppendException" in str(e)
            ):
                logging.warning(f"Retrying SQL due to concurrency issue ({attempt+1}/{retries})")
                time.sleep(wait)
            else:
                raise

# --------------------------- HTTP Trigger ---------------------------

def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("🔁 Retry-aware batch status updater triggered")

    try:
        # Accept batch_id from JSON body or query param
        body = req.get_json(silent=True) or {}
        batch_id = body.get("batch_id") or req.params.get("batch_id")

        if not batch_id:
            return func.HttpResponse(
                json.dumps({"error": "batch_id is required"}),
                status_code=400,
                mimetype="application/json"
            )

        logging.info(f"Processing batch_id: {batch_id}")

        conn = get_db_connection()
        cursor = conn.cursor()

        execute_with_retry(
            cursor,
            RETRY_AWARE_BATCH_UPDATE_SQL,
            (batch_id,)
        )

        conn.commit()
        cursor.close()
        conn.close()

        return func.HttpResponse(
            json.dumps({
                "status": "success",
                "batch_id": batch_id,
                "updated_at": datetime.utcnow().isoformat()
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
