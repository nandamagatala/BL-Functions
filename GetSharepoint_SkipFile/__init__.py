import os
import json
import logging
import datetime
import azure.functions as func
import databricks.sql as sql  # Databricks SQL connection

# --------------------------- Databricks DB Connection ---------------------------
def get_db_connection():
    server_hostname = 'adb-2702793180102599.19.azuredatabricks.net'
    http_path = '/sql/1.0/warehouses/87c4789c76dbf319'
    token = os.environ.get("DATABRICK_SQL_WAREHOUSE_ACCESS_TOKEN")
    return sql.connect(server_hostname=server_hostname, http_path=http_path, access_token=token)

# --------------------------- Azure Function Entry -------------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Starting skip file batch update")

    try:
        req_body = req.get_json()
        batch_id = req_body.get("batch_id")

        if not batch_id:
            return func.HttpResponse(
                json.dumps({"error": "Missing batch_id"}),
                status_code=400,
                mimetype="application/json"
            )

        ingestion_end = datetime.datetime.utcnow()

        # DB connection
        conn = get_db_connection()
        cursor = conn.cursor()

        # Update skip_files and total_files in the batch table
        update_batch_sql = """
            UPDATE beliv_prd.synexis.File_Ingestion_Batch
            SET 
                total_files = CASE WHEN total_files = -1 THEN 1 ELSE total_files + 1 END,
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
