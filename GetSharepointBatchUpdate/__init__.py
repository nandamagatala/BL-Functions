import json
import logging
import azure.functions as func
import databricks.sql as sql
import os
import time
import datetime
from zoneinfo import ZoneInfo
from .sendemail import SendEmail


ENVIRONMENT = os.getenv("ENVIRONMENT", "dev").lower()
DB_SCHEMA = f"beliv_{ENVIRONMENT}.synexis"
INGEST_BATCH_TABLE = f"{DB_SCHEMA}.file_ingestion_batch"
SYNEXYS_INGESTION_AUDIT_TABLE = f"{DB_SCHEMA}.File_Ingestion_Execution"
CLIENT_ID_APPLICATION = os.getenv("CLIENT_ID_APPLICATION")
CLIENT_SECRET_APPLICATION = os.getenv("CLIENT_SECRET_APPLICATION")
TENANT_ID_APPLICATION = os.getenv("TENANT_ID_APPLICATION")
EMAIL_DESTINATIONS =  f"{DB_SCHEMA}.destinatarios_email"

# --------------------------- Time Utilities ---------------------------
def get_gt_tz_now() -> datetime.datetime:
    """
    Returns current datetime in Guatemala timezone (tz removed for DB safety)
    """
    GT_TZ = ZoneInfo("America/Guatemala")
    return datetime.datetime.now(GT_TZ).replace(tzinfo=None)



# --------------------------- SQL ---------------------------

GET_EMAIL_RECIPIENTS_SQL = f"""
SELECT recipients
FROM {EMAIL_DESTINATIONS}
WHERE upper(trim(pipeline_name)) = 'DAILY_INGESTION_SYNEXIS'
  AND event = ?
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

def resolve_batch_id(req: func.HttpRequest) -> str:
    batch_id = req.params.get("batch_id")

    if not batch_id:
        try:
            batch_id = req.get_json().get("batch_id")
        except ValueError:
            pass

    if not batch_id:
        raise ValueError("Missing required parameter: batch_id")

    return batch_id


def execute_batch_update(batch_id: str):
    conn = None
    cursor = None

    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        execute_with_retry(
            cursor,
            RETRY_AWARE_BATCH_UPDATE_SQL,
            (batch_id,)
        )

        conn.commit()

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()

def send_notification(batch_id, execution_status, error_message):
    logging.info("📧 Entered send_notification()")
    logging.info(f"   batch_id={batch_id}, execution_status={execution_status}")

    status_label = execution_status.upper()
    subject_prefix = "SUCCESS" if execution_status == "success" else "FAILED"

    message = (
        f"\n\n{error_message}\n\nPlease investigate immediately."
        if error_message
        else "\n\nNo further action is required."
    )

    subject = f"{subject_prefix}: Daily Ingestion from Sharepoint"

    body = f"""
    <h2>Daily Ingestion - Synexis</h2>

    <p><b>Batch Name:</b> Daily Ingestion - Synexis</p>
    <p><b>Batch ID:</b> {batch_id}</p>
    <p><b>Status:</b> {status_label}</p>
    <p><b>Execution Time:</b> {get_gt_tz_now().isoformat()}</p>
    <br/>
    <p>{message}</p>
    """

    event = "success" if execution_status == "success" else "failure"
    logging.info(f"📧 Notification event resolved as: {event}")

    # -------------------- Fetch recipients --------------------
    conn = None
    cursor = None
    recipients = None

    try:
        logging.info("📧 Fetching email recipients from DB")

        conn = get_db_connection()
        logging.info("📧 DB connection established for email recipients")

        cursor = conn.cursor()
        logging.info("📧 DB cursor created")

        logging.info(f"📧 Executing recipient query for event={event}")
        execute_with_retry(
            cursor,
            GET_EMAIL_RECIPIENTS_SQL,
            (event,)
        )

        rows = cursor.fetchall()
        logging.info(f"📧 Rows fetched for recipients: {len(rows)}")

        recipients = ";".join(
            r[0].strip()
            for r in rows
            if r and r[0] and r[0].strip()
        )
        logging.info(f"📧 Resolved recipients: {recipients}")

        if not recipients:
            logging.warning("⚠️ Recipient list is EMPTY")

    except Exception as e:
        logging.exception("❌ Failed while fetching email recipients")
        raise

    finally:
        if cursor:
            cursor.close()
            logging.info("📧 Recipient cursor closed")
        if conn:
            conn.close()
            logging.info("📧 Recipient DB connection closed")

    # -------------------- Send email --------------------
    try:
        logging.info("📧 Initializing SendEmail object")

        mail = SendEmail(
            tenant_email=TENANT_ID_APPLICATION,
            client_id=CLIENT_ID_APPLICATION,
            client_secret=CLIENT_SECRET_APPLICATION,
            recipients="kinaxis_consultor1@be-liv-externos.com;kinaxis_consultor1@be-liv-externos.com",
            subject=subject,
            body=body
        )

        logging.info("📧 Calling sendEmail()")
        mail.sendEmail()
        logging.info("✅ Email sent successfully")

    except Exception:
        logging.exception("❌ sendEmail() failed")
        raise



# --------------------------- HTTP Trigger ---------------------------

def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("🔁 Batch snapshot updater triggered")

    execution_status = "failed"
    error_message = None
    batch_id = None

    try:
        logging.info("🔁 Resolving batch_id from request")
        batch_id = resolve_batch_id(req)
        logging.info(f"🔁 batch_id resolved: {batch_id}")

        logging.info("🔁 Executing batch update")
        execute_batch_update(batch_id)

        execution_status = "success"
        logging.info("✅ Batch update completed successfully")

        response = {
            "status": execution_status,
            "batch_id": batch_id,
            "updated_at": get_gt_tz_now().isoformat()
        }
        status_code = 200

    except Exception as e:
        logging.exception("❌ Batch update failed")
        error_message = str(e)

        response = {
            "status": "failed",
            "batch_id": batch_id,
            "error": error_message
        }
        status_code = 500

    # -------------------- Notification --------------------
    logging.info("📧 Triggering notification flow")

    try:
        send_notification(
            batch_id=batch_id,
            execution_status=execution_status,
            error_message=error_message
        )
        logging.info("📧 Notification flow completed")

    except Exception:
        logging.exception("❌ Failed to send notification email")

    return func.HttpResponse(
        json.dumps(response),
        status_code=status_code,
        mimetype="application/json"
    )
