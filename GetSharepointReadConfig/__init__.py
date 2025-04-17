import os
import json
import logging
import datetime
import azure.functions as func
import databricks.sql as sql
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File

# ------------------------- DB and SharePoint Setup -------------------------
def get_db_connection():
    server_hostname = 'adb-2702793180102599.19.azuredatabricks.net'
    http_path = '/sql/1.0/warehouses/87c4789c76dbf319'
    token = os.environ.get("DATABRICK_SQL_WAREHOUSE_ACCESS_TOKEN")

    connection = sql.connect(
        server_hostname=server_hostname,
        http_path=http_path,
        access_token=token
    )
    return connection

def connect_to_sharepoint(site_url, client_id, client_secret):
    auth = AuthenticationContext(site_url)
    if not auth.acquire_token_for_app(client_id, client_secret):
        raise Exception("SharePoint authentication failed")
    return ClientContext(site_url, auth)

def get_file_last_modified(ctx, file_url):
    file = ctx.web.get_file_by_server_relative_url(file_url)
    ctx.load(file)
    ctx.execute_query()
    return file.time_last_modified.replace(tzinfo=None)

# ------------------------- Logic Implementation -------------------------
def insert_batch_record(cursor):
    now = datetime.datetime.utcnow()
    batch_id = f"BATCH-{now.strftime('%Y%m%d_%H%M%S')}"
    insert_sql = '''
        INSERT INTO beliv_prd.synexis.file_ingestion_batch (
            batch_id, batch_name, triggered_by, start_time, end_time, status,
            total_files, successful_files, failed_files, inserted_at, last_updated_at, is_valid_for_ingestion, comments
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    '''
    cursor.execute(insert_sql, (
        batch_id, "Daily_Refresh", "prateek@beliv", now, None, "pending",
        -1, -1, -1, now, now, False, "Batch in progress, end time will be updated later"
    ))
    return batch_id

# ------------------------- Azure Function Entry Point -------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Triggered File Ingestion Function")

    try:
        # DB Connection
        conn = get_db_connection()
        cursor = conn.cursor()

        # SharePoint Connection
        sharepoint_url = os.environ.get("URL_SHAREPOINT_BELIV_DATA")
        client_id = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_ID")
        client_secret = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_SECRET")
        ctx = connect_to_sharepoint(sharepoint_url, client_id, client_secret)

        # Fetch active configs
        cursor.execute("SELECT * FROM beliv_prd.synexis.File_Ingestion_Config WHERE active_flag = true")
        cols = [col[0] for col in cursor.description]
        rows = cursor.fetchall()

        if not rows:
            return func.HttpResponse(
                json.dumps({
                    "status": "no_active_configs",
                    "message": "No active configurations found",
                    "file_count": 0
                }, default=str),
                status_code=200,
                mimetype="application/json"
            )

        # Insert batch record
        batch_id = insert_batch_record(cursor)
        conn.commit()

        # Format configs with batch_id
        configs = [dict(**dict(zip(cols, row)), batch_id=batch_id) for row in rows]

        return func.HttpResponse(
            json.dumps({
                "status": "success",
                "batch_id": batch_id,
                "file_count": len(configs),
                "configs": configs
            }, default=str),
            status_code=200,
            mimetype="application/json"
        )

    except Exception as e:
        logging.error(f"Unhandled exception: {str(e)}")
        return func.HttpResponse(f"Error: {str(e)}", status_code=500)
