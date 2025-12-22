import azure.functions as func
import os
import logging
import json
import time
import traceback
import requests
import datetime
from zoneinfo import ZoneInfo
from typing import List, Dict, Optional, Any
import databricks.sql as sql

# Constants
ENVIRONMENT = os.getenv("ENVIRONMENT", "qa").lower()
DB_SCHEMA = f"beliv_{ENVIRONMENT}.synexis"
BATCH_EXECUTION_LOG = f"{DB_SCHEMA}.batch_execution_log"
WORKFLOW_EXECUTION_LOG = f"{DB_SCHEMA}.workflow_execution_log"
V_RESOLVED_PARAMS = f"{DB_SCHEMA}.v_resolved_params"
BATCH_CONFIG_TABLE = f"{DB_SCHEMA}.batch_config"

SYNEXYS_DATABRICKS_SERVER_HOSTNAME = os.environ.get("SYNEXYS_DATABRICKS_SERVER_HOSTNAME")
SYNEXYS_DATABRICKS_ACCESS_TOKEN = os.environ.get("SYNEXYS_DATABRICKS_ACCESS_TOKEN")
SYNEXYS_DATABRICKS_HTTP_PATH = os.environ.get("SYNEXYS_DATABRICKS_HTTP_PATH")

LOGIC_APP_URL = os.environ.get("LOGIC_APP_URL")
LOGIC_APP_SIG = os.environ.get("LOGIC_APP_SIG")
INGESTION_LOGIC_APP_URL = os.environ.get("INGESTION_LOGIC_APP_URL")


# --------------------------- Time Utilities ---------------------------
def get_gt_tz_now() -> datetime.datetime:
    """
    Returns current datetime in Guatemala timezone (tz removed for DB safety)
    """
    GT_TZ = ZoneInfo("America/Guatemala")
    return datetime.datetime.now(GT_TZ).replace(tzinfo=None)


# Daily batch specific constants
DAILY_FREQUENCY = "DAILY"
DAILY_THRESHOLD_HOURS = 24


class DailyBatchSchedulerError(Exception):
    """Custom exception for daily batch scheduler errors"""
    pass


def main(timer: func.TimerRequest) -> None:
    """
    ✅ FIXED: Timer-triggered Azure Function for daily batch scheduling
    Parameter changed from 'req' to 'timer' to match function.json
    """
    request_start_time = time.time()

    # Check if timer is past due
    utc_timestamp = get_gt_tz_now().isoformat()

    if timer.past_due:
        logging.warning('⚠️  The timer trigger is past due!')

    try:
        logging.info("=" * 80)
        logging.info("🌅 DAILY INGESTION BATCH SCHEDULER - TIMER TRIGGERED")
        logging.info(f"📅 Current timestamp: {utc_timestamp}")
        logging.info(f"🎯 Processing DAILY frequency batches - ONE BATCH ONLY")
        logging.info(f"⏰ Timer past due: {timer.past_due}")

        # Execute scheduled daily batch logic
        triggered_batch = schedule_and_trigger_next_daily_batch()

        processing_time = time.time() - request_start_time

        # Log the result
        if triggered_batch:
            logging.info(f"✅ DAILY INGESTION BATCH SCHEDULER COMPLETED SUCCESSFULLY")
            logging.info(f"   📊 Daily batch triggered: {triggered_batch.get('success', False)}")
            logging.info(f"   🆔 Batch ID: {triggered_batch.get('batch_id', 'N/A')}")
            logging.info(f"   🏷️  Batch Name: {triggered_batch.get('batch_name', 'N/A')}")
        else:
            logging.info(f"📭 No daily batches were due for execution")

        logging.info(f"   ⚡ Processing time: {processing_time:.3f}s")
        logging.info("=" * 80)

    except Exception as e:
        processing_time = time.time() - request_start_time
        logging.error(f"❌ DAILY INGESTION BATCH SCHEDULER ERROR: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Processing time: {processing_time:.3f}s")

        # For timer triggers, we don't return HTTP responses, just log errors
        raise e


def schedule_and_trigger_next_daily_batch() -> Optional[Dict]:
    """
    Find and trigger the NEXT daily batch that is due for execution (only one)
    Priority: Earliest last execution time, then alphabetical by batch name
    """
    try:
        logging.info("🌅 STARTING DAILY INGESTION BATCH EXECUTION CHECK - SINGLE BATCH MODE")

        # Get the next daily batch due for execution
        next_daily_batch = get_next_due_daily_batch()

        if not next_daily_batch:
            logging.info("📭 No daily batch is due for execution at this time")
            return None

        batch_id = next_daily_batch['batch_id']
        batch_name = next_daily_batch['batch_name']

        logging.info(f"🎯 SELECTED DAILY INGESTION BATCH FOR EXECUTION: {batch_id} ({batch_name})")

        # Double-check if batch is currently running
        if is_daily_batch_currently_running(batch_id):
            logging.warning(f"⚠️  Selected daily batch {batch_id} is already running, skipping")
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': 'DAILY',
                'success': False,
                'error': 'Batch is already running',
                'trigger_type': 'timer_scheduled',
                'status': 'already_running'
            }

        # Trigger the selected daily batch
        try:
            trigger_result = trigger_logic_app_for_daily_batch(next_daily_batch)

            if trigger_result['success']:
                logging.info(f"✅ Successfully triggered daily batch {batch_id}")
            else:
                logging.error(f"❌ Failed to trigger daily batch {batch_id}: {trigger_result['error']}")

            return trigger_result

        except Exception as e:
            logging.error(f"❌ Error triggering daily batch {batch_id}: {str(e)}")
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': 'DAILY',
                'success': False,
                'error': str(e),
                'trigger_type': 'timer_scheduled'
            }

    except Exception as e:
        logging.error(f"❌ Error in schedule_and_trigger_next_daily_batch: {str(e)}")
        raise DailyBatchSchedulerError(f"Failed to check and trigger next daily batch: {str(e)}")


def get_next_due_daily_batch() -> Optional[Dict]:
    try:
        logging.info("🔍 FINDING NEXT DUE DAILY INGESTION BATCH")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # 1️⃣ CHECK IF ANY DAILY INGESTION BATCH IS CURRENTLY RUNNING
                running_query = f"""
                    SELECT 1
                    FROM {BATCH_EXECUTION_LOG} bel
                    JOIN {BATCH_CONFIG_TABLE} bc
                        ON bel.batch_name = bc.batch_name
                    WHERE bel.status = 'Running'
                    AND bc.active_flag = true
                    AND UPPER(bc.frequency) = 'DAILY'
                    AND UPPER(bc.batch_name) like '%INGESTION%'
                    LIMIT 1
                """

                cursor.execute(running_query)
                running = cursor.fetchone()

                if running:
                    logging.info("🚫 Daily batch already running — skipping execution.")
                    return None

                # 2️⃣ NO BATCH IS RUNNING → FETCH NEXT DUE DAILY INGESTION BATCH
                next_batch_query = f"""
                    SELECT 
                        bc.batch_id,
                        bc.batch_name,
                        bc.frequency,
                        bc.description,
                        bc.max_parallel_jobs,
                        bc.max_retry_count,
                        bc.retry_interval_minutes,
                        bc.job_order,
                        bc.active_flag,
                        bc.created_at,
                        bc.updated_at,
                        COALESCE(MAX(bel.end_time), TIMESTAMP '1970-01-01 00:00:00') AS last_execution_time,
                        CASE
                            WHEN MAX(bel.end_time) IS NULL THEN 999999
                            ELSE DATEDIFF(HOUR, MAX(bel.end_time), CURRENT_TIMESTAMP())
                        END AS hours_since_last_execution
                    FROM {BATCH_CONFIG_TABLE} bc
                    LEFT JOIN {BATCH_EXECUTION_LOG} bel
                        ON bc.batch_name = bel.batch_name
                    WHERE bc.active_flag = true
                    AND UPPER(bc.frequency) = 'DAILY'
                    AND UPPER(bc.batch_name) like '%INGESTION%'
                    GROUP BY 
                        bc.batch_id, bc.batch_name, bc.frequency, bc.description,
                        bc.max_parallel_jobs, bc.max_retry_count, bc.retry_interval_minutes,
                        bc.job_order, bc.active_flag, bc.created_at, bc.updated_at
                    ORDER BY hours_since_last_execution DESC, bc.batch_name ASC
                    LIMIT 1
                """

                cursor.execute(next_batch_query)
                row = cursor.fetchone()

                if not row:
                    logging.warning("⚠️ No daily batch configuration found.")
                    return None

                batch_config = {
                    'batch_id': row[0],
                    'batch_name': row[1],
                    'frequency': row[2],
                    'description': row[3],
                    'max_parallel_jobs': row[4],
                    'max_retry_count': row[5],
                    'retry_interval_minutes': row[6],
                    'job_order': row[7],
                    'active_flag': row[8],
                    'created_at': row[9],
                    'updated_at': row[10],
                    'last_execution_time': row[11],
                    'hours_since_last_execution': row[12]
                }

                logging.info(f"🎯 Selected daily batch: {batch_config['batch_id']} ({batch_config['batch_name']})")
                logging.info(f"   ⏰ Hours since last execution: {batch_config['hours_since_last_execution']}")
                logging.info(f"   📅 Last execution: {batch_config['last_execution_time']}")

                return batch_config

    except Exception as e:
        logging.error(f"❌ Error getting next due daily batch: {str(e)}")
        raise DailyBatchSchedulerError(f"Failed to get next due daily batch: {str(e)}")


def is_daily_batch_currently_running(batch_id: str) -> bool:
    """
    Check if a daily batch is currently running
    """
    try:
        logging.info(f"🔍 CHECKING IF DAILY INGESTION BATCH IS RUNNING: {batch_id}")

        query = f"""
            SELECT COUNT(*)
            FROM {BATCH_EXECUTION_LOG} bel
            JOIN {BATCH_CONFIG_TABLE} bc ON bel.batch_name = bc.batch_name
            WHERE bc.batch_id = ?
            AND bc.frequency = 'DAILY'
            AND UPPER(bc.batch_name) like '%INGESTION%'
            AND bel.status IN ('Running', 'Pending', 'Triggered')
            AND bel.end_time IS NULL
        """

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_id,))
                result = cursor.fetchone()

                running_count = result[0] if result else 0
                is_running = running_count > 0

                logging.info(f"   📊 Running instances: {running_count}")
                logging.info(f"   🏃 Is running: {is_running}")

                return is_running

    except Exception as e:
        logging.error(f"❌ Error checking if daily batch {batch_id} is running: {str(e)}")
        # On error, assume it's not running to allow execution
        return False


def trigger_logic_app_for_daily_batch(batch_config: Dict) -> Dict:
    """
    Trigger the Logic App processBatch with the daily batch configuration
    """
    trigger_start = time.time()

    try:
        batch_id = batch_config['batch_id']
        batch_name = batch_config['batch_name']

        logging.info(f"🚀 TRIGGERING LOGIC APP FOR DAILY INGESTION BATCH: {batch_id}")
        logging.info(f"   🏷️  Batch Name: {batch_name}")
        logging.info(f"   📅 Frequency: DAILY")
        logging.info(f"   🔄 Single batch execution mode")
        logging.info(f"   ⏰ Triggered by: Timer")

        # Prepare payload for Logic App
        payload = {
            "batch_id": batch_id,
            "frequency": "DAILY",
            "triggered_by": "daily_batch_scheduler_timer",
            "scheduled_execution": True,
            "execution_mode": "single_batch",
            "priority_selected": True,
            "trigger_timestamp": get_gt_tz_now().isoformat()
        }

        # Logic App trigger URL
        # logic_app_url = f"{LOGIC_APP_URL}?api-version=2016-10-01&sp=%2Ftriggers%2Fmanual%2Frun&sv=1.0&sig={LOGIC_APP_SIG}"

        # ------------------------- CONFIG -------------------------
        logic_app_url = INGESTION_LOGIC_APP_URL

        headers = {
            "Content-Type": "application/json"
        }

        logging.info(f"   📤 Sending request to Logic App")
        logging.info(f"   📋 Payload: {json.dumps(payload)}")

        # Send request to Logic App
        response = requests.post(
            logic_app_url,
            headers=headers,
            json=payload,
            timeout=30
        )

        trigger_time = time.time() - trigger_start

        if response.status_code in [200, 202]:
            logging.info(f"   ✅ Logic App triggered successfully for daily batch")
            logging.info(f"   📊 Response status: {response.status_code}")
            logging.info(f"   ⚡ Trigger time: {trigger_time:.3f}s")

            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': 'DAILY',
                'success': True,
                'status_code': response.status_code,
                'trigger_time_seconds': round(trigger_time, 3),
                'logic_app_response': response.text[:500] if response.text else "No response body",
                'trigger_type': 'timer_scheduled',
                'timestamp': get_gt_tz_now().isoformat(),
                'scheduler_type': 'daily_batch_scheduler_timer',
                'execution_mode': 'single_batch'
            }
        else:
            error_msg = f"Logic App returned status {response.status_code}: {response.text}"
            logging.error(f"   ❌ {error_msg}")

            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': 'DAILY',
                'success': False,
                'error': error_msg,
                'status_code': response.status_code,
                'trigger_time_seconds': round(trigger_time, 3),
                'trigger_type': 'timer_scheduled',
                'timestamp': get_gt_tz_now().isoformat(),
                'scheduler_type': 'daily_batch_scheduler_timer',
                'execution_mode': 'single_batch'
            }

    except requests.exceptions.Timeout:
        trigger_time = time.time() - trigger_start
        error_msg = "Logic App request timed out for daily batch"
        logging.error(f"   ⏰ {error_msg}")

        return {
            'batch_id': batch_config['batch_id'],
            'batch_name': batch_config['batch_name'],
            'frequency': 'DAILY',
            'success': False,
            'error': error_msg,
            'trigger_time_seconds': round(trigger_time, 3),
            'trigger_type': 'timer_scheduled',
            'timestamp': get_gt_tz_now().isoformat(),
            'scheduler_type': 'daily_batch_scheduler_timer',
            'execution_mode': 'single_batch'
        }

    except Exception as e:
        trigger_time = time.time() - trigger_start
        error_msg = f"Error triggering Logic App for daily batch: {str(e)}"
        logging.error(f"   ❌ {error_msg}")

        return {
            'batch_id': batch_config['batch_id'],
            'batch_name': batch_config['batch_name'],
            'frequency': 'DAILY',
            'success': False,
            'error': error_msg,
            'trigger_time_seconds': round(trigger_time, 3),
            'trigger_type': 'timer_scheduled',
            'timestamp': get_gt_tz_now().isoformat(),
            'scheduler_type': 'daily_batch_scheduler_timer',
            'execution_mode': 'single_batch'
        }


def get_db_connection():
    """
    Get database connection with proper error handling
    """
    try:
        logging.debug("🔗 Establishing connection to Databricks SQL Warehouse")

        if not all([SYNEXYS_DATABRICKS_SERVER_HOSTNAME, SYNEXYS_DATABRICKS_ACCESS_TOKEN, SYNEXYS_DATABRICKS_HTTP_PATH]):
            raise DailyBatchSchedulerError("Missing required Databricks connection parameters")

        connection = sql.connect(
            server_hostname=SYNEXYS_DATABRICKS_SERVER_HOSTNAME,
            http_path=SYNEXYS_DATABRICKS_HTTP_PATH,
            access_token=SYNEXYS_DATABRICKS_ACCESS_TOKEN,
            _connection_timeout=30,
            _socket_timeout=60
        )

        logging.debug("✅ Database connection established successfully")
        return connection

    except Exception as e:
        logging.error(f"❌ Failed to establish database connection: {str(e)}")
        raise DailyBatchSchedulerError(f"Database connection failed: {str(e)}")
