import os
import json
import logging
import datetime
from zoneinfo import ZoneInfo
import azure.functions as func
import databricks.sql as sql   

#env
ENVIRONMENT = os.getenv("ENVIRONMENT", "dev").lower()
DB_SCHEMA = f"beliv_{ENVIRONMENT}.synexis"
SYNEXYS_INGESTION_AUDIT_TABLE = f"{DB_SCHEMA}.File_Ingestion_Execution"
INGEST_BATCH_TABLE = f"{DB_SCHEMA}.file_ingestion_batch"

# --------------------------- Databricks DB Connection ---------------------------
def get_db_connection():
    logging.info("Establishing Databricks SQL connection...")
    server_hostname = os.environ.get("SYNEXYS_DATABRICKS_SERVER_HOSTNAME")
    http_path = os.environ.get("SYNEXYS_DATABRICKS_HTTP_PATH")
    token = os.environ.get("SYNEXYS_DATABRICKS_ACCESS_TOKEN")

    if not all([server_hostname, http_path, token]):
        raise ValueError("Missing required Databricks connection environment variables")

    connection = sql.connect(
        server_hostname=server_hostname,
        http_path=http_path,
        access_token=token
    )
    logging.info("Successfully connected to Databricks")
    return connection
	
	
	
# --------------------------- Time Utilities ---------------------------
def get_gt_tz_now() -> datetime.datetime:
    """
    Returns current datetime in Guatemala timezone (tz removed for DB safety)
    """
    GT_TZ = ZoneInfo("America/Guatemala")
    return datetime.datetime.now(GT_TZ).replace(tzinfo=None)


# --------------------------- Azure Function Entry -------------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Starting skip file batch update")

    try:
        req_body = req.get_json()
        batch_id = req_body.get("batch_id")
        ingest_aud_table =  SYNEXYS_INGESTION_AUDIT_TABLE
        ingest_batch_table = INGEST_BATCH_TABLE

        if not batch_id:
            return func.HttpResponse(
                json.dumps({"error": "Missing batch_id"}),
                status_code=400,
                mimetype="application/json"
            )

        ingestion_end = get_gt_tz_now()

        # DB connection
        conn = get_db_connection()
        cursor = conn.cursor()

        # Update skip_files and total_files in the batch table
        update_batch_sql = f"""
            UPDATE {ingest_batch_table}
            SET 
                skip_files = CASE WHEN skip_files = -1 THEN 1 ELSE skip_files + 1 END,
                last_updated_at = ?
            WHERE batch_id = ?
        """
        cursor.execute(update_batch_sql, (ingestion_end, batch_id))
        conn.commit()

        cursor.close()
        conn.close()

        return func.HttpResponse(
            json.dumps({
                "status": "success",
                "message": f"Batch '{batch_id}' updated for skipped file."
            }),
            status_code=200,
            mimetype="application/json"
        )

    except Exception as e:
        logging.error(f"Error during batch update for skipped file: {str(e)}")
        return func.HttpResponse(
            json.dumps({"status": "failed", "error": str(e)}),
            status_code=500,
            mimetype="application/json"
        )
