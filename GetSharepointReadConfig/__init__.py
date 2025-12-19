import os
import json
import logging
import datetime
import time
import azure.functions as func
import databricks.sql as sql
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
##from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from typing import List, Dict, Optional, Any
import traceback
import requests
import uuid
import random  # ✅ ADDED: Missing import
from enum import Enum

# function Constants
ENVIRONMENT = os.getenv("ENVIRONMENT", "dev").lower()
DB_SCHEMA = f"beliv_{ENVIRONMENT}.synexis"
BATCH_EXECUTION_LOG = f"{DB_SCHEMA}.batch_execution_log"
BATCH_CONFIG_TABLE = f"{DB_SCHEMA}.batch_config"
FILE_INGEST_CONFIG_TABLE = f"{DB_SCHEMA}.file_ingestion_config"
INGEST_BATCH_TABLE = f"{DB_SCHEMA}.file_ingestion_batch"




# --------------------------- Time Utilities ---------------------------
def get_gt_tz_now() -> datetime.datetime:
    """
    Returns current datetime in Guatemala timezone (tz removed for DB safety)
    """
    GT_TZ = ZoneInfo("America/Guatemala")
    return datetime.datetime.now(GT_TZ).replace(tzinfo=None)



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


def safe_dict_from_row(row, field_names: List[str]) -> Dict:
    """Safely convert database row to dictionary, handling Databricks complex objects"""

    def convert_complex_types(obj):
        """Convert Databricks complex types to Python native types"""
        if hasattr(obj, 'asDict'):  # Databricks Row object
            return convert_complex_types(obj.asDict())
        elif hasattr(obj, 'tolist'):  # NumPy array
            return obj.tolist()
        elif isinstance(obj, dict):
            return {k: convert_complex_types(v) for k, v in obj.items()}
        elif hasattr(obj, '__iter__') and not isinstance(obj, (str, bytes)):
            return [convert_complex_types(item) for item in obj]
        else:
            return obj

    result = {}
    for i, field_name in enumerate(field_names):
        value = row[i]
        result[field_name] = convert_complex_types(value)

    return result


# ------------------------- Logic Implementation -------------------------
# def insert_batch_record(cursor, ingest_batch_table):
#     logging.info("Inserting new batch record...")
#     now = get_gt_tz_now()
#     batch_id = f"BATCH-{now.strftime('%Y%m%d_%H%M%S')}"
#     insert_sql = f'''
#         INSERT INTO {ingest_batch_table} (
#             batch_id, batch_name, triggered_by, start_time, end_time, status,
#             total_files, successful_files, failed_files, inserted_at, last_updated_at, skip_files
#         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
#     '''
#     cursor.execute(insert_sql, (
#         batch_id, "Daily_Refresh", "Azure Function", now, None, "pending",
#         -1, -1, -1, now, now, -1
#     ))
#     logging.info(f"Inserted batch record with batch_id: {batch_id}")
#     return batch_id



def get_batch_config(batch_id: str) -> Optional[Dict]:
    """Get batch configuration from database"""
    config_start_time = time.time()

    try:
        logging.info(f"📋 RETRIEVING BATCH CONFIGURATION")
        logging.info(f"   🆔 Batch ID: {batch_id}")

        query = f"""
            SELECT 
                batch_id,
                batch_name,
                frequency,
                description,
                max_parallel_jobs,
                max_retry_count,
                retry_interval_minutes,
                job_order,
                active_flag
            FROM {BATCH_CONFIG_TABLE}
            WHERE batch_id = ? AND active_flag = true
        """

        field_names = [
            'batch_id', 'batch_name', 'frequency', 'description',
            'max_parallel_jobs', 'max_retry_count', 'retry_interval_minutes',
            'job_order', 'active_flag'
        ]

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start_time = time.time()
                cursor.execute(query, (batch_id,))
                query_time = time.time() - query_start_time
                row = cursor.fetchone()

                logging.info(f"⚡ Database query completed in {query_time:.3f}s")

                if not row:
                    config_time = time.time() - config_start_time
                    logging.warning(f"⚠️  No configuration found for batch_id: {batch_id}")
                    return None

                # Use safe conversion
                config = safe_dict_from_row(row, field_names)

                config_time = time.time() - config_start_time
                logging.info(f"✅ Batch configuration retrieved in {config_time:.3f}s")
                logging.info(f"   🏷️  Config for: {config.get('batch_name')}")

                return config

    except Exception as e:
        config_time = time.time() - config_start_time
        logging.error(f"❌ Error retrieving batch configuration: {str(e)}")
        logging.error(f"   📊 Failed after {config_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return None


def start_batch():
    """Start batch execution and create initial log entry"""
    batch_start_time = time.time()

    try:
        logging.info("🚀 STARTING BATCH EXECUTION")
        batch_config = get_batch_config("Synexis_Daily_Ingestion")

        # Generate unique batch_id
        batch_execution_id = f"BATCH_{get_gt_tz_now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        batch_name = batch_config['batch_name']

        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Batch Name: {batch_name}")
        now = get_gt_tz_now()


        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # ------------------------------------------------------------
                # GET TOTAL WORKFLOWS (COUNT FROM CONFIG TABLE)
                # ------------------------------------------------------------
                cursor.execute(f"""
                    SELECT COUNT(1)
                    FROM {FILE_INGEST_CONFIG_TABLE}
                """)
                total_files = cursor.fetchone()[0]

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # Insert batch record only
                insert_start_time = time.time()

                insert_sql = f"""
                    INSERT INTO {INGEST_BATCH_TABLE} (
                        batch_id, batch_name, triggered_by, start_time, end_time, status,
                        total_files, successful_files, failed_files, inserted_at, last_updated_at, skip_files
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """
                cursor.execute(insert_sql, (
                    batch_execution_id, batch_name, "Azure Function", now, None, "Running",
                    total_files, -1, -1, now, now, -1
                ))

                insert_time = time.time() - insert_start_time
                rows_affected = cursor.rowcount

                commit_start_time = time.time()
                # conn.commit()
                commit_time = time.time() - commit_start_time

                batch_time = time.time() - batch_start_time

                logging.info(f"✅ Batch record created successfully")
                logging.info(f"   ⚡ Insert time: {insert_time:.3f}s")
                logging.info(f"   ⚡ Commit time: {commit_time:.3f}s")
                logging.info(f"   ⚡ Total time: {batch_time:.3f}s")
                logging.info(f"   📊 Rows affected: {rows_affected}")

        return batch_execution_id

    except Exception as e:
        batch_time = time.time() - batch_start_time
        logging.error(f"❌ Error starting batch: {str(e)}")
        logging.error(f"   📊 Failed after {batch_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise DatabaseError(f"Failed to start batch: {str(e)}")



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
        # batch_id = insert_batch_record(cursor, ingest_batch_table)
        batch_id = start_batch()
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
