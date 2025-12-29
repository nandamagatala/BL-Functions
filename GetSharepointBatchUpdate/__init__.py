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

GET_EMAIL_RECIPIENTS_SQL = """
    SELECT recipients
    FROM  {EMAIL_DESTINATIONS}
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


def send_notification( job_name: str, error_type: str,
                      table_name: str, error_message: str, record_payload: dict, df_payload=None):
    """
    Sends notifications using SendAutomatedEmail based on job name and error type.
    Config is fetched dynamically from beliv_prd.synexis.notification_config.
    """

    #  ---  Send Notification (both for warning and error) ---
    try:

        send_email = SendAutomatedEmail(
            TENANT_ID_APPLICATION,
            CLIENT_ID_APPLICATION,
            CLIENT_SECRET_APPLICATION,
            table_name,
            SendAutomatedEmail.Event.WARNING.value if error_type.lower() == "warning"
            else SendAutomatedEmail.Event.FAILURE.value
        )

        df = self.to_dataframe(record_payload)

        # Convert the DataFrame to HTML for the email body
        body = f"""
            <h2>{error_type.upper()} Notification</h2>
            <p><b>Table:</b> {table_name}</p>
            <p><b>Message:</b> {error_message}</p>
            <p><b>Timestamp:</b> {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}</p>
            <p><b>Invalid Records:</b></p>
            {df.to_html(index=False)}
            <p><b>Workflow Name:</b> wf_{table_name}</p>
        """

        section_type = (
            SendAutomatedEmail.Section.WARNINGS.value
            if error_type.lower() == "warning"
            else SendAutomatedEmail.Section.ERRORS.value
        )

        send_email.addHTML(section_type, body)
        send_email.sendEmail()
        # self.globallog.info("[HANDLE_FAILURE] Notification sent successfully", ignore=False)
        # Inline notification end
    except Exception as e:
        raise e
        # print(f"step 40:{table_name}, {event_code}, {error_type} , {str(e)}")
        # self.globallog.info(f"[HANDLE_FAILURE] Failed to send notification: {str(e)}", ignore=False)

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

# --------------------------- HTTP Trigger ---------------------------

def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("🔁 Batch snapshot updater triggered")

    conn = None
    cursor = None

    execution_status = "failed"
    error_message = None
    batch_id = None

    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        # -------------------- Step 0: Resolve batch_id from request --------------------
        batch_id = req.params.get("batch_id")

        if not batch_id:
            try:
                req_body = req.get_json()
                batch_id = req_body.get("batch_id")
            except ValueError:
                pass

        if not batch_id:
            error_message = "Missing required parameter: batch_id"
            return func.HttpResponse(
                json.dumps({
                    "status": "failed",
                    "error": error_message
                }),
                status_code=400,
                mimetype="application/json"
            )

        logging.info(f"Received batch_id from request: {batch_id}")

        # -------------------- Step 1: Execute retry-aware merge --------------------
        execute_with_retry(
            cursor,
            RETRY_AWARE_BATCH_UPDATE_SQL,
            (batch_id,)
        )

        conn.commit()
        execution_status = "success"

        return func.HttpResponse(
            json.dumps({
                "status": execution_status,
                "batch_id": batch_id,
                "updated_at": get_gt_tz_now().isoformat()
            }),
            status_code=200,
            mimetype="application/json"
        )

    except Exception as e:
        logging.exception("Batch update failed")
        error_message = str(e)

        return func.HttpResponse(
            json.dumps({
                "status": "failed",
                "batch_id": batch_id,
                "error": error_message
            }),
            status_code=500,
            mimetype="application/json"
        )

    finally:
        # -------------------- Cleanup --------------------
        if cursor:
            cursor.close()
        if conn:
            conn.close()

        # -------------------- Email Notification --------------------
        try:
            status_label = execution_status.upper()          # SUCCESS | FAILED
            subject_prefix = "SUCCESS" if execution_status == "success" else "FAILED"

            message = (
                f"\n\nError Details:\n{error_message}\n\nPlease investigate immediately."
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

            event = "success" if status_label == "SUCCESS" else "failure"
            

            # -------------------- Step X: Fetch email recipients --------------------
            execute_with_retry(
                cursor,
                GET_EMAIL_RECIPIENTS_SQL,
                (event,)
            )

            rows = cursor.fetchall()

            # Flatten recipients (handles multiple rows safely)
            recipients = ";".join(
                r[0] for r in rows if r and r[0]
            )


            mail = SendEmail(
                tenant_email=None,
                client_id=None,
                client_secret=None,
                recipients=recipients,
                subject=subject,
                body=body
            )
            mail.sendEmail()

        except Exception:
            logging.exception("Failed to send notification email")


            mail = SendEmail(
                tenant_email=None,
                client_id=None,
                client_secret=None,
                recipients="kinaxis_consultor1@be-liv-externos.com;kinaxis_consultor1@be-liv-externos.com",
                subject=subject,
                body=body
            )
            mail.sendEmail()

        except Exception:
            logging.exception("Failed to send notification email")

