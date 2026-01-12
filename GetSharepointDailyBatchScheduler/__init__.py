import azure.functions as func
import os
import logging
import json
import time
import traceback
import requests
from datetime import datetime, timezone, timedelta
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

# Daily batch specific constants
FREQUENCY = "Daily"
BATCH_NAME_PATTERN = "%DATABRICKS%"


class DailyBatchSchedulerError(Exception):
    """Custom exception for daily batch scheduler errors"""
    pass


def main(
    timer: func.TimerRequest,
    frequency: str = FREQUENCY
) -> None:
    """
    Timer-triggered Azure Function for batch scheduling
    Reusable for DAILY / WEEKLY / MONTHLY
    """
    request_start_time = time.time()
    freq = frequency.upper()

    # Check if timer is past due
    utc_timestamp = datetime.now(timezone.utc).replace(tzinfo=timezone.utc).isoformat()

    if timer.past_due:
        logging.warning('⚠️  The timer trigger is past due!')

    try:
        logging.info("=" * 80)
        logging.info(f"🌅 {freq} BATCH SCHEDULER - TIMER TRIGGERED")
        logging.info(f"📅 Current timestamp: {utc_timestamp}")
        logging.info(f"🎯 Processing {freq} frequency batches - ONE BATCH ONLY")
        logging.info(f"⏰ Timer past due: {timer.past_due}")

        # Execute scheduled batch logic
        triggered_batch = trigger_next_batch(frequency=freq)

        processing_time = time.time() - request_start_time

        # Log the result
        if triggered_batch:
            logging.info(f"✅ {freq} BATCH SCHEDULER COMPLETED SUCCESSFULLY")
            logging.info(f"   📊 Batch triggered: {triggered_batch.get('success', False)}")
            logging.info(f"   🆔 Batch ID: {triggered_batch.get('batch_id', 'N/A')}")
            logging.info(f"   🏷️  Batch Name: {triggered_batch.get('batch_name', 'N/A')}")
        else:
            logging.info(f"📭 No {freq.lower()} batches were due for execution")

        logging.info(f"   ⚡ Processing time: {processing_time:.3f}s")
        logging.info("=" * 80)

    except Exception as e:
        processing_time = time.time() - request_start_time
        logging.error(f"❌ {freq} BATCH SCHEDULER ERROR: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Processing time: {processing_time:.3f}s")

        raise e


def trigger_next_batch(frequency: str) -> Optional[Dict]:
    """
    Find and trigger the NEXT batch due for execution (only one)
    Reusable for DAILY / WEEKLY / MONTHLY
    """
    freq = frequency.upper()

    try:
        logging.info(f"🌅 STARTING {freq} BATCH EXECUTION CHECK - SINGLE BATCH MODE")

        # Get the next batch due for execution
        next_batch = get_next_due_batch(frequency=freq)

        if not next_batch:
            logging.info(f"📭 No {freq.lower()} batches are due for execution at this time")
            return None

        batch_id = next_batch['batch_id']
        batch_name = next_batch['batch_name']

        logging.info(f"🎯 SELECTED {freq} BATCH FOR EXECUTION: {batch_id} ({batch_name})")

        try:
            trigger_result = trigger_logic_app_for_batch(
                batch_config=next_batch,
                frequency=freq
            )

            if trigger_result['success']:
                logging.info(f"✅ Successfully triggered {freq.lower()} batch {batch_id}")
            else:
                logging.error(
                    f"❌ Failed to trigger {freq.lower()} batch {batch_id}: "
                    f"{trigger_result['error']}"
                )

            return trigger_result

        except Exception as e:
            logging.error(f"❌ Error triggering {freq.lower()} batch {batch_id}: {str(e)}")
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': freq,
                'success': False,
                'error': str(e),
                'trigger_type': 'timer_scheduled'
            }

    except Exception as e:
        logging.error(f"❌ Error in trigger_next_batch ({freq}): {str(e)}")
        raise BatchSchedulerError(
            f"Failed to check and trigger next {freq.lower()} batch: {str(e)}"
        )


def get_next_due_batch(
    frequency: str,
    batch_name_pattern: str = BATCH_NAME_PATTERN
) -> Optional[Dict]:
    try:
        freq = frequency.upper()
        logging.info(f"🔍 FINDING NEXT DUE {freq} BATCH")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # 1️⃣ CHECK IF ANY BATCH OF GIVEN FREQUENCY IS CURRENTLY RUNNING
                running_query = f"""
                    SELECT 1
                    FROM {BATCH_EXECUTION_LOG} bel
                    JOIN {BATCH_CONFIG_TABLE} bc
                        ON bel.batch_name = bc.batch_name
                    WHERE bel.status = 'Running'
                    AND bc.active_flag = true
                    AND UPPER(bc.frequency) = '{freq}'
                    AND UPPER(bc.batch_name) LIKE '{batch_name_pattern}'
                    LIMIT 1
                """

                cursor.execute(running_query)
                running = cursor.fetchone()

                if running:
                    logging.info(f"🚫 {freq} batch already running — skipping execution.")
                    return None

                # 2️⃣ NO BATCH IS RUNNING → FETCH NEXT DUE BATCH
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
                        bc.active_flag
                    FROM {BATCH_CONFIG_TABLE} bc
                    WHERE bc.active_flag = true
                    AND UPPER(bc.frequency) = '{freq}'
                    AND UPPER(bc.batch_name) LIKE '{batch_name_pattern}'
                    LIMIT 1
                """

                cursor.execute(next_batch_query)
                row = cursor.fetchone()

                if not row:
                    logging.warning(f"⚠️ No {freq} batch configuration found.")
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
                    'active_flag': row[8]
                }

                logging.info(f"🎯 Selected {freq} batch: {batch_config['batch_id']} ({batch_config['batch_name']})")

                return batch_config

    except Exception as e:
        logging.error(f"❌ Error getting next due {freq} batch: {str(e)}")
        raise BatchSchedulerError(f"Failed to get next due {freq} batch: {str(e)}")


def trigger_logic_app_for_batch(
    batch_config: Dict,
    frequency: str
) -> Dict:
    """
    Trigger the Logic App processBatch with batch configuration
    (Reusable for DAILY / WEEKLY / MONTHLY)
    """
    trigger_start = time.time()
    freq = frequency.upper()
    scheduler_name = f"{freq.lower()}_batch_scheduler_timer"

    try:
        batch_id = batch_config['batch_id']
        batch_name = batch_config['batch_name']

        logging.info(f"🚀 TRIGGERING LOGIC APP FOR {freq} BATCH: {batch_id}")
        logging.info(f"   🏷️  Batch Name: {batch_name}")
        logging.info(f"   📅 Frequency: {freq}")
        logging.info(f"   🔄 Single batch execution mode")
        logging.info(f"   ⏰ Triggered by: Timer")

        # Prepare payload for Logic App
        payload = {
            "batch_id": batch_id,
            "frequency": freq,
            "triggered_by": scheduler_name,
            "scheduled_execution": True,
            "execution_mode": "single_batch",
            "priority_selected": True,
            "trigger_timestamp": datetime.now(timezone.utc).isoformat()
        }

        # Logic App trigger URL
        logic_app_url = (
            f"{LOGIC_APP_URL}"
            f"?api-version=2016-10-01"
            f"&sp=%2Ftriggers%2Fmanual%2Frun"
            f"&sv=1.0"
            f"&sig={LOGIC_APP_SIG}"
        )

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
            logging.info(f"   ✅ Logic App triggered successfully for {freq} batch")
            logging.info(f"   📊 Response status: {response.status_code}")
            logging.info(f"   ⚡ Trigger time: {trigger_time:.3f}s")

            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': freq,
                'success': True,
                'status_code': response.status_code,
                'trigger_time_seconds': round(trigger_time, 3),
                'logic_app_response': response.text[:500] if response.text else "No response body",
                'trigger_type': 'timer_scheduled',
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'scheduler_type': scheduler_name,
                'execution_mode': 'single_batch'
            }

        else:
            error_msg = f"Logic App returned status {response.status_code}: {response.text}"
            logging.error(f"   ❌ {error_msg}")

            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': freq,
                'success': False,
                'error': error_msg,
                'status_code': response.status_code,
                'trigger_time_seconds': round(trigger_time, 3),
                'trigger_type': 'timer_scheduled',
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'scheduler_type': scheduler_name,
                'execution_mode': 'single_batch'
            }

    except requests.exceptions.Timeout:
        trigger_time = time.time() - trigger_start
        error_msg = f"Logic App request timed out for {freq} batch"
        logging.error(f"   ⏰ {error_msg}")

        return {
            'batch_id': batch_config['batch_id'],
            'batch_name': batch_config['batch_name'],
            'frequency': freq,
            'success': False,
            'error': error_msg,
            'trigger_time_seconds': round(trigger_time, 3),
            'trigger_type': 'timer_scheduled',
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'scheduler_type': scheduler_name,
            'execution_mode': 'single_batch'
        }

    except Exception as e:
        trigger_time = time.time() - trigger_start
        error_msg = f"Error triggering Logic App for {freq} batch: {str(e)}"
        logging.error(f"   ❌ {error_msg}")

        return {
            'batch_id': batch_config['batch_id'],
            'batch_name': batch_config['batch_name'],
            'frequency': freq,
            'success': False,
            'error': error_msg,
            'trigger_time_seconds': round(trigger_time, 3),
            'trigger_type': 'timer_scheduled',
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'scheduler_type': scheduler_name,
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