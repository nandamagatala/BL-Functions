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


def connect_to_sharepoint(site_url, client_id, client_secret):
    logging.info("Authenticating to SharePoint...")
    if not all([site_url, client_id, client_secret]):
        raise ValueError("Missing SharePoint environment variables")

    auth = AuthenticationContext(site_url)
    if not auth.acquire_token_for_app(client_id, client_secret):
        raise Exception("SharePoint authentication failed")

    logging.info("Connected to SharePoint")
    return ClientContext(site_url, auth)


def get_file_last_modified(ctx, file_url):
    logging.info(f"Fetching last modified time for file: {file_url}")
    file = ctx.web.get_file_by_server_relative_url(file_url)
    ctx.load(file)
    ctx.execute_query()
    return file.time_last_modified.replace(tzinfo=None)


# ------------------------- Logic Implementation -------------------------
def insert_batch_record(cursor, ingest_batch_table):
    logging.info("Inserting new batch record...")
    now = datetime.datetime.utcnow()
    batch_id = f"BATCH-{now.strftime('%Y%m%d_%H%M%S')}"
    insert_sql = f'''
        INSERT INTO {ingest_batch_table} (
            batch_id, batch_name, triggered_by, start_time, end_time, status,
            total_files, successful_files, failed_files, inserted_at, last_updated_at, skip_files
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    '''
    cursor.execute(insert_sql, (
        batch_id, "Daily_Refresh", "Azure Function", now, None, "pending",
        -1, -1, -1, now, now, -1
    ))
    logging.info(f"Inserted batch record with batch_id: {batch_id}")
    return batch_id


# ------------------------- Azure Function Entry Point -------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Triggered File Ingestion Function")

    try:
        # DB Connection
        logging.info("Connecting to Databricks...")
        conn = get_db_connection()
        cursor = conn.cursor()

        # SharePoint Connection
        logging.info("Connecting to SharePoint...")
        sharepoint_url = os.environ.get("URL_SHAREPOINT_BELIV_DATA")
        client_id = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_ID")
        client_secret = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_SECRET")
        ingest_config_table = os.environ.get("SYNEXYS_INGESTION_CONFIG_TABLE")
        ingest_batch_table = os.environ.get("SYNEXYS_INGESTION_BATCH_TABLE")
        triggered_by = os.environ.get("TRIGGERED_BY_EMAIL")
        ctx = connect_to_sharepoint(sharepoint_url, client_id, client_secret)

        # Fetch active configs
        logging.info("Fetching active ingestion configs from database...")
        cursor.execute(f"SELECT * FROM {ingest_config_table} WHERE active_flag = true")
        cols = [col[0] for col in cursor.description]
        rows = cursor.fetchall()

        logging.info(f"Retrieved {len(rows)} config records")

        if not rows:
            logging.warning("No active ingestion configurations found.")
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
        batch_id = insert_batch_record(cursor, ingest_batch_table)
        conn.commit()

        # Format configs with batch_id
        configs = [dict(**dict(zip(cols, row)), batch_id=batch_id) for row in rows]
        logging.info(f"Prepared response with batch_id: {batch_id}")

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
        logging.error(f"Unhandled exception: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({"status": "failed", "error": str(e)}),
            status_code=500,
            mimetype="application/json"
        )
