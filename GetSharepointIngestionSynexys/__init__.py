import os
import json
import logging
import datetime
import time
import azure.functions as func
from azure.storage.blob import BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
import databricks.sql as sql  # Databricks SQL connection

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


# --------------------------- Databricks DB Connection  ---------------------------


# --------------------------- Retry Helper ---------------------------
def execute_with_retry(cursor, query, params=(), max_retries=3, retry_wait=1):
    for attempt in range(max_retries):
        try:
            cursor.execute(query, params)
            return
        except Exception as e:
            error_str = str(e)
            if (
                ("DELTA_METADATA_CHANGED" in error_str or "ConcurrentAppendException" in error_str)
                and attempt < max_retries - 1
            ):
                logging.warning(f"{error_str}, retrying... ({attempt + 1}/{max_retries})")
                time.sleep(retry_wait)
            else:
                raise e

# --------------------------- Azure Function Entry -------------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Starting SharePoint to Blob ingestion process")

    ingestion_start = datetime.datetime.utcnow()
    ingestion_end = None
    status = "in_progress"
    error_message = ""
    records_ingested = 0
    triggered_by = os.environ.get("TRIGGERED_BY_EMAIL", "default@domain.com")
    comments = "Ingested from SharePoint to Blob"
    conn = None
    cursor = None
    execution_id = None

    try:
        # Parse incoming config
        config = req.get_json()
        file_name = config.get("file_name")
        config_id = config.get("config_id")
        sharepoint_site_url = config.get("sharepoint_site_url")
        sharepoint_file_path = config.get("sharepoint_file_path")
        target_folder_path_adls = config.get("target_folder_path_adls")
        batch_id = config.get("batch_id")
        source_type = config.get("source_type", "SharePoint")
        file_path = config.get("file_path")

        # Append date hierarchy (YYYY/MM/DD) to the ADLS path
        today = datetime.datetime.utcnow()
        date_path = today.strftime("%Y/%m/%d")
        target_folder_path_adls = f"{target_folder_path_adls.rstrip('/')}/{date_path}"
        logging.info(f"Final target ADLS path: {target_folder_path_adls}")

        logging.info(f"Received config: {json.dumps(config)}")

        # Env variables
        blob_connection_str = os.environ.get("STORAGE_DLBELIVDATA_CONNECTION")
        container_name = os.environ.get("CONTAINER")
        client_id = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_ID")
        client_secret = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_SECRET")
        ingest_aud_table = os.environ.get("SYNEXYS_INGESTION_AUDIT_TABLE")
        ingest_batch_table = os.environ.get("SYNEXYS_INGESTION_BATCH_TABLE")

        if not all([file_name, sharepoint_site_url, sharepoint_file_path, target_folder_path_adls, blob_connection_str, container_name]):
            raise ValueError("Missing required configuration values")

        # ------------------ Connect to DB & Insert Start Record ------------------
        conn = get_db_connection()
        cursor = conn.cursor()

        insert_sql = f"""
            INSERT INTO {ingest_aud_table} (
                config_id, file_name, file_path, source_type, ingestion_date,
                status, ingestion_start, error_message, last_updated_at,
                records_ingested, triggered_by, comments, batch_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        execute_with_retry(cursor, insert_sql, (
            config_id, file_name, file_path, source_type, ingestion_start.date(),
            status, ingestion_start, "", ingestion_start,
            records_ingested, triggered_by, comments, batch_id
        ))
        conn.commit()

        cursor.execute(f"SELECT MAX(execution_id) FROM {ingest_aud_table} WHERE config_id = ?", (config_id,))
        execution_id = cursor.fetchone()[0]

        logging.info(f"Inserted initial log. Execution ID: {execution_id}")

        # ------------------ Connect to SharePoint ------------------
        logging.info("Authenticating with SharePoint...")
        auth = AuthenticationContext(sharepoint_site_url)
        if not auth.acquire_token_for_app(client_id=client_id, client_secret=client_secret):
            raise Exception("SharePoint authentication failed")

        ctx = ClientContext(sharepoint_site_url, auth)
        web = ctx.web
        ctx.load(web)
        ctx.execute_query()
        logging.info("Connected to SharePoint")

        # ------------------ Fetch File from SharePoint ------------------
        logging.info(f"Fetching file from SharePoint: {sharepoint_file_path}")
        file_response = File.open_binary(ctx, sharepoint_file_path)
        file_content = file_response.content
        logging.info(f"Successfully fetched file: {file_name}")

        # ------------------ Upload to Azure Blob ------------------
        blob_path = f"{target_folder_path_adls}/{file_name}"
        blob_service = BlobServiceClient.from_connection_string(blob_connection_str)
        blob_client = blob_service.get_blob_client(container=container_name, blob=blob_path)

        logging.info(f"Uploading to Blob Storage: {blob_path}")
        blob_client.upload_blob(file_content, overwrite=True)
        logging.info(f"Uploaded to Blob: {blob_path}")

        # ------------------ Update Execution Table with Success ------------------
        ingestion_end = datetime.datetime.utcnow()
        status = "success"
        update_sql = f"""
            UPDATE {ingest_aud_table}
            SET status = ?, ingestion_end = ?, error_message = ?, last_updated_at = ?
            WHERE execution_id = ?
        """
        execute_with_retry(cursor, update_sql, (
            status, ingestion_end, "", ingestion_end, execution_id
        ))
        conn.commit()

        # ------------------ Update Batch Table with Success ------------------
        update_batch_sql = f"""
            UPDATE {ingest_batch_table}
            SET 
                total_files = CASE WHEN total_files = -1 THEN 1 ELSE total_files + 1 END,
                successful_files = CASE WHEN successful_files = -1 THEN 1 ELSE successful_files + 1 END,
                status = CASE WHEN status = 'failed' THEN 'failed' ELSE 'success' END,
                end_time = ?, last_updated_at = ?
            WHERE batch_id = ?
        """
        execute_with_retry(cursor, update_batch_sql, (ingestion_end, ingestion_end, batch_id))
        conn.commit()

        cursor.close()
        conn.close()

        return func.HttpResponse(
            json.dumps({
                "status": "success",
                "message": f"File '{file_name}' uploaded to blob successfully.",
                "batch_id": batch_id,
                "blob_path": blob_path
            }),
            status_code=200,
            mimetype="application/json"
        )

    except Exception as e:
        error_message = str(e)
        status = "failed"
        ingestion_end = datetime.datetime.utcnow()
        logging.error(f"Error during ingestion: {error_message}")

        # Update Execution Table with Failure
        if cursor and execution_id:
            try:
                update_sql = f"""
                    UPDATE {ingest_aud_table}
                    SET status = ?, ingestion_end = ?, error_message = ?, last_updated_at = ?
                    WHERE execution_id = ?
                """
                execute_with_retry(cursor, update_sql, (
                    status, ingestion_end, error_message, ingestion_end, execution_id
                ))
                conn.commit()
            except Exception as log_err:
                logging.error(f"Failed to update error log: {str(log_err)}")

        # Update Batch Table with Failure
        if cursor and batch_id:
            try:
                update_batch_sql = f"""
                    UPDATE {ingest_batch_table}
                    SET 
                        total_files = CASE WHEN total_files = -1 THEN 1 ELSE total_files + 1 END,
                        failed_files = CASE WHEN failed_files = -1 THEN 1 ELSE failed_files + 1 END,
                        status = 'failed',
                        end_time = ?, last_updated_at = ?
                    WHERE batch_id = ?
                """
                execute_with_retry(cursor, update_batch_sql, (ingestion_end, ingestion_end, batch_id))
                conn.commit()
            except Exception as batch_err:
                logging.error(f"Failed to update batch table: {str(batch_err)}")

        if cursor: cursor.close()
        if conn: conn.close()

        return func.HttpResponse(
            json.dumps({
                "status": "failed",
                "error": error_message
            }),
            status_code=500,
            mimetype="application/json"
        )
