import os
import json
import logging
import datetime
import time
import uuid
import traceback
from zoneinfo import ZoneInfo
import azure.functions as func
from azure.storage.blob import BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
import databricks.sql as sql  # Databricks SQL connection

# Env variables
ENVIRONMENT = os.getenv("ENVIRONMENT", "dev").lower()
DB_SCHEMA = f"beliv_{ENVIRONMENT}.synexis"
SYNEXYS_INGESTION_AUDIT_TABLE = f"{DB_SCHEMA}.File_Ingestion_Execution"
INGEST_BATCH_TABLE = f"{DB_SCHEMA}.file_ingestion_batch"
client_id = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_ID")
client_secret = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_SECRET")
container_name = os.environ.get("CONTAINER")
blob_connection_str = os.environ.get("STORAGE_DLBELIVDATA_CONNECTION")

server_hostname = os.environ.get("SYNEXYS_DATABRICKS_SERVER_HOSTNAME")
http_path = os.environ.get("SYNEXYS_DATABRICKS_HTTP_PATH")
databricks_token = os.environ.get("SYNEXYS_DATABRICKS_ACCESS_TOKEN")

RETRY_AWARE_BATCH_UPDATE_SQL = f"""
MERGE INTO {INGEST_BATCH_TABLE}  b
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
    b.skip_files = s.skipped_cnt,
    b.status = CASE
        WHEN s.failed_cnt > 0 THEN 'failed'
        WHEN s.success_cnt = b.total_files THEN 'success'
        ELSE 'Running'
    END,
    b.last_updated_at = from_utc_timestamp(current_timestamp(), 'America/Guatemala');
"""


# --------------------------- Time Utilities ---------------------------
def get_gt_tz_now() -> datetime.datetime:
    """
    Returns current datetime in Guatemala timezone (tz removed for DB safety)
    """
    GT_TZ = ZoneInfo("America/Guatemala")
    return datetime.datetime.now(GT_TZ).replace(tzinfo=None)


# --------------------------- Databricks DB Connection ---------------------------
def get_db_connection():
    logging.info("Establishing Databricks SQL connection...")
    server_hostname = os.environ.get("SYNEXYS_DATABRICKS_SERVER_HOSTNAME")
    http_path = os.environ.get("SYNEXYS_DATABRICKS_HTTP_PATH")
    databricks_token = os.environ.get("SYNEXYS_DATABRICKS_ACCESS_TOKEN")

    if not all([server_hostname, http_path, databricks_token]):
        raise ValueError("Missing required Databricks connection environment variables")

    connection = sql.connect(
        server_hostname=server_hostname,
        http_path=http_path,
        access_token=databricks_token
    )
    logging.info("Successfully connected to Databricks")
    return connection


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


def parse_request(req):
    if isinstance(req, dict):
        return req
    return req.get_json()


def enrich_target_path(config: dict) -> dict:
    today = get_gt_tz_now().strftime("%Y/%m/%d")
    config["target_folder_path_adls"] = (
        f"{config['target_folder_path_adls'].rstrip('/')}/{today}"
    )
    return config


def create_execution_log(cursor, conn, config, ingestion_start):
    """
    Create ingestion execution log entry with application-generated execution_id
    (aligned with start_batch pattern)
    """
    start_time = time.time()

    try:
        logging.info("📝 Creating ingestion execution log")

        # Generate execution_id (same philosophy as start_batch)
        execution_id = (
            f"EXEC_{config['config_id']}_"
            f"{ingestion_start.strftime('%Y%m%d_%H%M%S')}_"
            f"{uuid.uuid4().hex[:6]}"
        )

        sql_text = f"""
            INSERT INTO {SYNEXYS_INGESTION_AUDIT_TABLE} (
                batch_id.
                execution_id,
                config_id,
                file_name,
                file_path,
                source_type,
                ingestion_date,
                status,
                ingestion_start,
                error_message,
                last_updated_at,
                records_ingested,
                triggered_by,
                comments
                
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, 'Running', ?, '', ?, 0, ?, ?)
        """

        insert_start_time = time.time()

        execute_with_retry(
            cursor,
            sql_text,
            (
                config.get("batch_id"),
                execution_id,
                config["config_id"],
                config["file_name"],
                config.get("file_path"),
                config.get("source_type", "SharePoint"),
                ingestion_start.date(),
                ingestion_start,
                ingestion_start,
                os.environ.get("TRIGGERED_BY_EMAIL", "system"),
                "Ingested from SharePoint"

            )
        )

        insert_time = time.time() - insert_start_time

        commit_start_time = time.time()
        # conn.commit()
        commit_time = time.time() - commit_start_time

        total_time = time.time() - start_time

        logging.info("✅ Execution log created successfully")
        logging.info(f"   🆔 Execution ID: {execution_id}")
        logging.info(f"   ⚡ Insert time: {insert_time:.3f}s")
        logging.info(f"   ⚡ Commit time: {commit_time:.3f}s")
        logging.info(f"   ⚡ Total time: {total_time:.3f}s")

        return execution_id

    except Exception as e:
        total_time = time.time() - start_time

        logging.error(f"❌ Error creating execution log: {str(e)}")
        logging.error(f"   📊 Failed after {total_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")

        # conn.rollback()

        raise DatabaseError(f"Failed to create execution log: {str(e)}")




def fetch_file_from_sharepoint(config: dict) -> bytes:
    auth = AuthenticationContext(config["sharepoint_site_url"])

    if not auth.acquire_token_for_app(
            client_id=client_id,  # os.environ["SP_CLIENT_ID"],
            client_secret=client_secret  # os.environ["SP_CLIENT_SECRET"]
    ):
        raise Exception("SharePoint authentication failed")

    ctx = ClientContext(config["sharepoint_site_url"], auth)
    file_response = File.open_binary(ctx, config["file_path"])
    return file_response.content


def upload_to_blob(config: dict, file_content: bytes) -> str:
    blob_path = f"{config['target_folder_path_adls']}/{config['file_name']}"

    blob_service = BlobServiceClient.from_connection_string(
        blob_connection_str
        # os.environ["STORAGE_CONNECTION"]
    )

    blob_client = blob_service.get_blob_client(
        container=container_name,  # os.environ["CONTAINER"],
        blob=blob_path
    )

    blob_client.upload_blob(file_content, overwrite=True)
    return blob_path


def mark_success(cursor, conn, config, execution_id, batch_id):
    now = get_gt_tz_now()

    # 1. Mark execution as success
    execute_with_retry(cursor, f"""
        UPDATE {SYNEXYS_INGESTION_AUDIT_TABLE}
        SET status = 'success',
            ingestion_end = ?,
            last_updated_at = ?
        WHERE execution_id = ?
    """, (now, now, execution_id))

    # 2. Refresh batch snapshot (retry-aware)
    # execute_with_retry(cursor, RETRY_AWARE_BATCH_UPDATE_SQL, (batch_id,))

    conn.commit()


def mark_failure(cursor, conn, config, execution_id, error, batch_id):
    if not cursor or not execution_id:
        return

    now = get_gt_tz_now()

    # 1. Mark execution as failed
    execute_with_retry(cursor, f"""
        UPDATE {SYNEXYS_INGESTION_AUDIT_TABLE}
        SET status = 'failed',
            ingestion_end = ?,
            error_message = ?,
            last_updated_at = ?
        WHERE execution_id = ?
    """, (now, error, now, execution_id))

    # 2. Refresh batch snapshot (retry-aware)
    # execute_with_retry(cursor, RETRY_AWARE_BATCH_UPDATE_SQL, (batch_id,))

    conn.commit()


def run_sharepoint_ingestion(config: dict) -> dict:
    ingestion_start = get_gt_tz_now()
    execution_id = None

    conn, cursor = None, None

    try:
        enriched_config = enrich_target_path(config)
        batch_id = enriched_config.get("batch_id")

        conn, cursor = get_db_connection(), None
        cursor = conn.cursor()

        execution_id = create_execution_log(cursor, conn, enriched_config, ingestion_start)

        file_content = fetch_file_from_sharepoint(enriched_config)

        blob_path = upload_to_blob(enriched_config, file_content)

        mark_success(cursor, conn, enriched_config, execution_id, batch_id)

        return {
            "status": "success",
            "file_name": enriched_config["file_name"],
            "blob_path": blob_path,
            "batch_id": enriched_config.get("batch_id")
        }

    except Exception as e:
        mark_failure(cursor, conn, enriched_config, execution_id, str(e), batch_id)
        raise

    finally:
        if cursor: cursor.close()
        if conn: conn.close()


def main(req: func.HttpRequest) -> func.HttpResponse:
    # def main(req):
    try:
        config = parse_request(req)
        result = run_sharepoint_ingestion(config)

        return func.HttpResponse(
            json.dumps(result),
            status_code=200,
            mimetype="application/json"
        )

    except Exception as e:
        logging.error(f"Ingestion failed: {str(e)}")
        return func.HttpResponse(
            json.dumps({"status": "failed", "error": str(e)}),
            status_code=500,
            mimetype="application/json"
        )