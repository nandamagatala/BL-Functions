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
def get_active_configs(cursor):
    cursor.execute("SELECT * FROM beliv_prd.synexis.File_Ingestion_Config WHERE active_flag = true")
    cols = [col[0] for col in cursor.description]
    return [dict(zip(cols, row)) for row in cursor.fetchall()]

def insert_batch_record(cursor, total_files):
    now = datetime.datetime.utcnow()
    batch_id = f"BATCH-{now.strftime('%Y%m%d_%H%M%S')}"
    insert_sql = '''
        INSERT INTO beliv_prd.synexis.file_ingestion_batch (
            batch_id, batch_name, triggered_by, start_time, end_time, status,
            total_files, successful_files, failed_files, inserted_at, last_updated_at, comments
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    '''
    cursor.execute(insert_sql, (
        batch_id, "Daily_Refresh", "prateek@beliv", now, None, "pending",
        total_files, -1, -1, now, now, "Batch in progress, end time will be updated later"
    ))
    return batch_id

# ------------------------- Azure Function Entry Point -------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Triggered File Ingestion Function")

    try:
        # DB Connection
        conn = get_db_connection()
        cursor = conn.cursor()
        configs = get_active_configs(cursor)

        # SharePoint Connection
        sharepoint_url = os.environ.get("URL_SHAREPOINT_BELIV_DATA")
        client_id = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_ID")
        client_secret = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_SECRET")
        ctx = connect_to_sharepoint(sharepoint_url, client_id, client_secret)

        now = datetime.datetime.utcnow()
        eligible_configs = []

        for config in configs:
            file_url = config.get("file_path")
            refresh_time = config.get("refresh_time")

            if not file_url or not refresh_time:
                continue

            try:
                modified_time = get_file_last_modified(ctx, file_url)
                elapsed_minutes = (now - modified_time).total_seconds() / 60
                if elapsed_minutes >= int(refresh_time):
                    eligible_configs.append(config)
                    logging.info(f"File {file_url} is due for refresh ({elapsed_minutes:.2f} mins ago)")
            except Exception as e:
                logging.warning(f"Failed to process file {file_url}: {str(e)}")

        batch_id = None
        if eligible_configs:
            batch_id = insert_batch_record(cursor, len(eligible_configs))
            conn.commit()

        return func.HttpResponse(
            json.dumps({
                "status": "success",
                "batch_id": batch_id,
                "file_count": len(eligible_configs),
                "configs": eligible_configs
            }, default=str),
            status_code=200,
            mimetype="application/json"
        )

    except Exception as e:
        logging.error(f"Unhandled exception: {str(e)}")
        return func.HttpResponse(f"Error: {str(e)}", status_code=500)
