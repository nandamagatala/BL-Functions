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
ENVIRONMENT = os.getenv("ENVIRONMENT", "dev").lower()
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

# Monthly batch specific constants
MONTHLY_FREQUENCY = "MONTHLY"
MONTHLY_THRESHOLD_HOURS = 720  # 30 days (720 hours)


def main(timer: func.TimerRequest) -> None:
    """
    ✅ FIXED: Timer-triggered Azure Function for monthly batch scheduling
    Changed from HTTP trigger to timer trigger with proper parameter types
    """
    request_start_time = time.time()
    
    # ✅ FIXED: Timer-specific logic instead of HTTP request handling
    utc_timestamp = datetime.now(timezone.utc).replace(tzinfo=timezone.utc).isoformat()
    
    if timer.past_due:
        logging.warning('⚠️  The monthly batch timer trigger is past due!')
    
    try:
        logging.info("=" * 80)
        logging.info("🗓️  MONTHLY BATCH SCHEDULER - TIMER TRIGGERED")
        logging.info(f"📅 Current timestamp: {utc_timestamp}")
        logging.info(f"🎯 Processing MONTHLY frequency batches - ONE BATCH ONLY")
        logging.info(f"⏰ Timer past due: {timer.past_due}")
        logging.info(f"📊 Threshold: {MONTHLY_THRESHOLD_HOURS} hours (30 days)")
        
        # ✅ FIXED: Only scheduled execution for timer trigger
        triggered_batch = schedule_and_trigger_next_monthly_batch()
        
        processing_time = time.time() - request_start_time
        
        # ✅ FIXED: Log results instead of returning HTTP response
        if triggered_batch:
            logging.info(f"✅ MONTHLY BATCH SCHEDULER COMPLETED SUCCESSFULLY")
            logging.info(f"   📊 Monthly batch triggered: {triggered_batch.get('success', False)}")
            logging.info(f"   🆔 Batch ID: {triggered_batch.get('batch_id', 'N/A')}")
            logging.info(f"   🏷️  Batch Name: {triggered_batch.get('batch_name', 'N/A')}")
            logging.info(f"   🔄 Trigger Type: {triggered_batch.get('trigger_type', 'timer_scheduled')}")
        else:
            logging.info(f"📭 No monthly batches were due for execution")
            logging.info(f"   💡 Next check will occur on next timer trigger")
        
        logging.info(f"   ⚡ Processing time: {processing_time:.3f}s")
        logging.info("=" * 80)
        
    except Exception as e:
        processing_time = time.time() - request_start_time
        logging.error(f"❌ MONTHLY BATCH SCHEDULER ERROR: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Processing time: {processing_time:.3f}s")
        
        # ✅ FIXED: Raise exception instead of returning HTTP error response
        raise MonthlyBatchSchedulerError(f"Monthly batch scheduler failed: {str(e)}")

class MonthlyBatchSchedulerError(Exception):
    """Custom exception for monthly batch scheduler errors"""
    pass

def schedule_and_trigger_next_monthly_batch() -> Optional[Dict]:
    """
    Find and trigger the NEXT monthly batch that is due for execution (only one)
    Priority: Earliest last execution time, then alphabetical by batch name
    """
    try:
        logging.info("🗓️  STARTING MONTHLY BATCH EXECUTION CHECK - SINGLE BATCH MODE")
        
        # Get the next monthly batch due for execution
        next_monthly_batch = get_next_due_monthly_batch()
        
        if not next_monthly_batch:
            logging.info("📭 No monthly batches are due for execution at this time")
            return None
        
        batch_id = next_monthly_batch['batch_id']
        batch_name = next_monthly_batch['batch_name']
        
        logging.info(f"🎯 SELECTED MONTHLY BATCH FOR EXECUTION: {batch_id} ({batch_name})")
        
        # Double-check if batch is currently running
        if is_monthly_batch_currently_running(batch_id):
            logging.warning(f"⚠️  Selected monthly batch {batch_id} is already running, skipping")
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': 'MONTHLY',
                'success': False,
                'error': 'Batch is already running',
                'trigger_type': 'timer_scheduled',
                'status': 'already_running'
            }
        
        # Trigger the selected monthly batch
        try:
            trigger_result = trigger_logic_app_for_monthly_batch(next_monthly_batch)
            
            if trigger_result['success']:
                logging.info(f"✅ Successfully triggered monthly batch {batch_id}")
            else:
                logging.error(f"❌ Failed to trigger monthly batch {batch_id}: {trigger_result['error']}")
            
            return trigger_result
                
        except Exception as e:
            logging.error(f"❌ Error triggering monthly batch {batch_id}: {str(e)}")
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': 'MONTHLY',
                'success': False,
                'error': str(e),
                'trigger_type': 'timer_scheduled'
            }
        
    except Exception as e:
        logging.error(f"❌ Error in schedule_and_trigger_next_monthly_batch: {str(e)}")
        raise MonthlyBatchSchedulerError(f"Failed to check and trigger next monthly batch: {str(e)}")

def get_next_due_monthly_batch() -> Optional[Dict]:
    """
    Get the next monthly batch that is due for execution
    Priority: Earliest last execution time, then alphabetical by batch name
    """
    try:
        logging.info("🔍 FINDING NEXT DUE MONTHLY BATCH")
        
        # ✅ FIXED: Updated query to use correct monthly threshold (720 hours)
        query = f"""
            WITH monthly_batches AS (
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
                    bc.updated_at
                FROM {BATCH_CONFIG_TABLE} bc
                WHERE bc.active_flag = true 
                AND UPPER(bc.frequency) = 'MONTHLY'
            ),
            last_executions AS (
                SELECT 
                    bc.batch_name,
                    MAX(bel.end_time) as last_execution_time
                FROM {BATCH_CONFIG_TABLE} bc
                LEFT JOIN {BATCH_EXECUTION_LOG} bel 
                    ON bc.batch_name = bel.batch_name 
                    AND bel.status = 'Success'
                    AND bel.end_time IS NOT NULL
                WHERE bc.active_flag = true 
                AND UPPER(bc.frequency) = 'MONTHLY'
                GROUP BY bc.batch_name
            )
            SELECT 
                mb.*,
                COALESCE(le.last_execution_time, TIMESTAMP '1970-01-01 00:00:00') as last_execution_time,
                CASE 
                    WHEN le.last_execution_time IS NULL THEN 999999
                    ELSE DATEDIFF(HOUR, le.last_execution_time, CURRENT_TIMESTAMP())
                END as hours_since_last_execution
            FROM monthly_batches mb
            LEFT JOIN last_executions le ON mb.batch_name = le.batch_name
            WHERE CASE 
                WHEN le.last_execution_time IS NULL THEN TRUE
                ELSE DATEDIFF(HOUR, le.last_execution_time, CURRENT_TIMESTAMP()) >= {MONTHLY_THRESHOLD_HOURS}
            END
            ORDER BY 
                hours_since_last_execution DESC,
                mb.batch_name ASC
            LIMIT 1
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start = time.time()
                cursor.execute(query)
                row = cursor.fetchone()
                query_time = time.time() - query_start
                
                logging.info(f"⚡ Query executed in {query_time:.3f}s")
                
                if not row:
                    logging.info("📭 No monthly batches are due for execution")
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
                
                logging.info(f"🎯 Selected monthly batch: {batch_config['batch_id']} ({batch_config['batch_name']})")
                logging.info(f"   ⏰ Hours since last execution: {batch_config['hours_since_last_execution']}")
                logging.info(f"   📅 Last execution: {batch_config['last_execution_time']}")
                
                return batch_config
                
    except Exception as e:
        logging.error(f"❌ Error getting next due monthly batch: {str(e)}")
        raise MonthlyBatchSchedulerError(f"Failed to get next due monthly batch: {str(e)}")

def is_monthly_batch_currently_running(batch_id: str) -> bool:
    """
    Check if a monthly batch is currently running
    """
    try:
        logging.info(f"🔍 CHECKING IF MONTHLY BATCH IS RUNNING: {batch_id}")
        
        query = f"""
            SELECT COUNT(*)
            FROM {BATCH_EXECUTION_LOG} bel
            JOIN {BATCH_CONFIG_TABLE} bc ON bel.batch_name = bc.batch_name
            WHERE bc.batch_id = ?
            AND UPPER(bc.frequency) = 'MONTHLY'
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
        logging.error(f"❌ Error checking if monthly batch {batch_id} is running: {str(e)}")
        # On error, assume it's not running to allow execution
        return False

def get_monthly_batch_config_by_id(batch_id: str) -> Optional[Dict]:
    """
    Get specific monthly batch configuration by batch_id
    """
    try:
        logging.info(f"📋 RETRIEVING MONTHLY BATCH CONFIG FOR: {batch_id}")
        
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
                active_flag,
                created_at,
                updated_at
            FROM {BATCH_CONFIG_TABLE}
            WHERE batch_id = ? 
            AND UPPER(frequency) = 'MONTHLY'
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_id,))
                row = cursor.fetchone()
                
                if not row:
                    logging.warning(f"⚠️  No monthly batch configuration found for batch_id: {batch_id}")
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
                    'updated_at': row[10]
                }
                
                logging.info(f"✅ Retrieved monthly batch config for {batch_id}")
                return batch_config
                
    except Exception as e:
        logging.error(f"❌ Error retrieving monthly batch config for {batch_id}: {str(e)}")
        return None

def trigger_logic_app_for_monthly_batch(batch_config: Dict) -> Dict:
    """
    Trigger the Logic App processBatch with the monthly batch configuration
    """
    trigger_start = time.time()
    
    try:
        batch_id = batch_config['batch_id']
        batch_name = batch_config['batch_name']
        
        logging.info(f"🚀 TRIGGERING LOGIC APP FOR MONTHLY BATCH: {batch_id}")
        logging.info(f"   🏷️  Batch Name: {batch_name}")
        logging.info(f"   📅 Frequency: MONTHLY")
        logging.info(f"   🔄 Single batch execution mode")
        logging.info(f"   ⏰ Triggered by: Timer")
        
        # ✅ FIXED: Updated payload for timer trigger
        payload = {
            "batch_id": batch_id,
            "frequency": "MONTHLY",
            "triggered_by": "monthly_batch_scheduler_timer",
            "scheduled_execution": True,
            "execution_mode": "single_batch",
            "priority_selected": True,
            "trigger_timestamp": datetime.now(timezone.utc).isoformat(),
            "threshold_hours": MONTHLY_THRESHOLD_HOURS
        }
        
        # Logic App trigger URL
        logic_app_url = f"{LOGIC_APP_URL}?api-version=2022-05-01&sp=%2Ftriggers%2Fmanual%2Frun&sv=1.0&sig={LOGIC_APP_SIG}"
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
            logging.info(f"   ✅ Logic App triggered successfully for monthly batch")
            logging.info(f"   📊 Response status: {response.status_code}")
            logging.info(f"   ⚡ Trigger time: {trigger_time:.3f}s")
            
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': 'MONTHLY',
                'success': True,
                'status_code': response.status_code,
                'trigger_time_seconds': round(trigger_time, 3),
                'logic_app_response': response.text[:500] if response.text else "No response body",
                'trigger_type': 'timer_scheduled',
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'scheduler_type': 'monthly_batch_scheduler_timer',
                'execution_mode': 'single_batch'
            }
        else:
            error_msg = f"Logic App returned status {response.status_code}: {response.text}"
            logging.error(f"   ❌ {error_msg}")
            
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': 'MONTHLY',
                'success': False,
                'error': error_msg,
                'status_code': response.status_code,
                'trigger_time_seconds': round(trigger_time, 3),
                'trigger_type': 'timer_scheduled',
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'scheduler_type': 'monthly_batch_scheduler_timer',
                'execution_mode': 'single_batch'
            }
            
    except requests.exceptions.Timeout:
        trigger_time = time.time() - trigger_start
        error_msg = "Logic App request timed out for monthly batch"
        logging.error(f"   ⏰ {error_msg}")
        
        return {
            'batch_id': batch_config['batch_id'],
            'batch_name': batch_config['batch_name'],
            'frequency': 'MONTHLY',
            'success': False,
            'error': error_msg,
            'trigger_time_seconds': round(trigger_time, 3),
            'trigger_type': 'timer_scheduled',
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'scheduler_type': 'monthly_batch_scheduler_timer',
            'execution_mode': 'single_batch'
        }
        
    except Exception as e:
        trigger_time = time.time() - trigger_start
        error_msg = f"Error triggering Logic App for monthly batch: {str(e)}"
        logging.error(f"   ❌ {error_msg}")
        
        return {
            'batch_id': batch_config['batch_id'],
            'batch_name': batch_config['batch_name'],
            'frequency': 'MONTHLY',
            'success': False,
            'error': error_msg,
            'trigger_time_seconds': round(trigger_time, 3),
            'trigger_type': 'timer_scheduled',
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'scheduler_type': 'monthly_batch_scheduler_timer',
            'execution_mode': 'single_batch'
        }

def get_monthly_batch_summary() -> Dict:
    """
    Get summary information about monthly batches for monitoring
    """
    try:
        logging.info("📊 GENERATING MONTHLY BATCH SUMMARY")
        
        summary_query = f"""
            WITH monthly_batches AS (
                SELECT 
                    bc.*,
                    COALESCE(
                        (SELECT MAX(bel.end_time) 
                         FROM {BATCH_EXECUTION_LOG} bel 
                         WHERE bel.batch_name = bc.batch_name 
                         AND bel.status = 'Success' 
                         AND bel.end_time IS NOT NULL), 
                        TIMESTAMP '1970-01-01 00:00:00'
                    ) as last_execution_time
                FROM {BATCH_CONFIG_TABLE} bc
                WHERE UPPER(bc.frequency) = 'MONTHLY'
            )
            SELECT 
                COUNT(*) as total_monthly_batches,
                COUNT(CASE WHEN active_flag = true THEN 1 END) as active_monthly_batches,
                COUNT(CASE WHEN active_flag = false THEN 1 END) as inactive_monthly_batches,
                COUNT(CASE WHEN active_flag = true AND DATEDIFF(HOUR, last_execution_time, CURRENT_TIMESTAMP()) >= {MONTHLY_THRESHOLD_HOURS} THEN 1 END) as due_for_execution,
                MAX(updated_at) as last_config_update
            FROM monthly_batches
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(summary_query)
                result = cursor.fetchone()
                
                if result:
                    summary = {
                        'total_monthly_batches': result[0] or 0,
                        'active_monthly_batches': result[1] or 0,
                        'inactive_monthly_batches': result[2] or 0,
                        'due_for_execution': result[3] or 0,
                        'last_config_update': result[4].isoformat() if result[4] else None,
                        'frequency_type': 'MONTHLY',
                        'threshold_hours': MONTHLY_THRESHOLD_HOURS,
                        'execution_mode': 'single_batch'
                    }
                    
                    logging.info(f"   📊 Monthly batch summary: {summary}")
                    return summary
                
                return {
                    'total_monthly_batches': 0,
                    'active_monthly_batches': 0,
                    'inactive_monthly_batches': 0,
                    'due_for_execution': 0,
                    'last_config_update': None,
                    'frequency_type': 'MONTHLY',
                    'threshold_hours': MONTHLY_THRESHOLD_HOURS,
                    'execution_mode': 'single_batch'
                }
                
    except Exception as e:
        logging.error(f"❌ Error generating monthly batch summary: {str(e)}")
        return {
            'error': str(e),
            'frequency_type': 'MONTHLY',
            'threshold_hours': MONTHLY_THRESHOLD_HOURS,
            'execution_mode': 'single_batch'
        }

def get_db_connection():
    """
    Get database connection with proper error handling
    """
    try:
        logging.debug("🔗 Establishing connection to Databricks SQL Warehouse")
        
        if not all([SYNEXYS_DATABRICKS_SERVER_HOSTNAME, SYNEXYS_DATABRICKS_ACCESS_TOKEN, SYNEXYS_DATABRICKS_HTTP_PATH]):
            raise MonthlyBatchSchedulerError("Missing required Databricks connection parameters")
        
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
        raise MonthlyBatchSchedulerError(f"Database connection failed: {str(e)}")