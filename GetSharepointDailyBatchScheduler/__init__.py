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

# Daily batch specific constants
DAILY_FREQUENCY = "DAILY"
DAILY_THRESHOLD_HOURS = 24


app = func.FunctionApp()
cron_schedule = os.getenv("SYNEXYS_BATCH_DAILY_CRON_SCHEDULE", "0 0 9 * * *") # Default: every day at 9 AM UTC
@app.function_name(name="GetSharepointDailyBatchScheduler")
@app.schedule(schedule=cron_schedule, arg_name="timer", run_on_startup=False, use_monitor=True)


class DailyBatchSchedulerError(Exception):
    """Custom exception for daily batch scheduler errors"""
    pass

def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    Azure Function to schedule and trigger ONE DAILY batch at a time
    """
    request_start_time = time.time()
    
    try:
        logging.info("=" * 80)
        logging.info("🌅 DAILY BATCH SCHEDULER - REQUEST STARTED")
        logging.info(f"📅 Current timestamp: {datetime.now(timezone.utc).isoformat()}")
        logging.info(f"🎯 Processing DAILY frequency batches - ONE BATCH ONLY")
        
        # Check if this is a manual trigger with specific batch_id
        manual_batch_id = None
        try:
            req_body = req.get_json()
            if req_body:
                manual_batch_id = req_body.get('batch_id')
                logging.info(f"🎯 Manual trigger detected for batch_id: {manual_batch_id}")
        except (ValueError, TypeError):
            # No JSON body or empty body - proceed with scheduled execution
            pass
        
        if manual_batch_id:
            # Manual execution for specific daily batch
            triggered_batch = trigger_specific_daily_batch(manual_batch_id)
        else:
            # Scheduled execution - find ONE daily batch due for execution
            triggered_batch = schedule_and_trigger_next_daily_batch()
        
        processing_time = time.time() - request_start_time
        
        # Format response for single batch
        if triggered_batch:
            response_data = {
                "status": "completed",
                "frequency_type": "DAILY",
                "triggered_batch": triggered_batch,
                "batch_triggered": triggered_batch.get('success', False),
                "execution_timestamp": datetime.now(timezone.utc).isoformat(),
                "processing_time_seconds": round(processing_time, 3),
                "execution_type": "manual" if manual_batch_id else "scheduled",
                "threshold_hours": DAILY_THRESHOLD_HOURS,
                "execution_mode": "single_batch"
            }
        else:
            response_data = {
                "status": "completed",
                "frequency_type": "DAILY",
                "triggered_batch": None,
                "batch_triggered": False,
                "message": "No daily batches due for execution",
                "execution_timestamp": datetime.now(timezone.utc).isoformat(),
                "processing_time_seconds": round(processing_time, 3),
                "execution_type": "manual" if manual_batch_id else "scheduled",
                "threshold_hours": DAILY_THRESHOLD_HOURS,
                "execution_mode": "single_batch"
            }
        
        logging.info(f"✅ DAILY BATCH SCHEDULER COMPLETED SUCCESSFULLY")
        logging.info(f"   📊 Daily batch triggered: {response_data['batch_triggered']}")
        logging.info(f"   ⚡ Processing time: {processing_time:.3f}s")
        logging.info("=" * 80)
        
        return func.HttpResponse(
            json.dumps(response_data, indent=2),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )
        
    except Exception as e:
        processing_time = time.time() - request_start_time
        logging.error(f"❌ DAILY BATCH SCHEDULER ERROR: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Processing time: {processing_time:.3f}s")
        
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "frequency_type": "DAILY",
                "error_type": "daily_batch_scheduler_error",
                "message": str(e),
                "processing_time_seconds": round(processing_time, 3),
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "execution_mode": "single_batch"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def trigger_specific_daily_batch(batch_id: str) -> Optional[Dict]:
    """
    Trigger a specific daily batch manually
    """
    try:
        logging.info(f"🎯 TRIGGERING SPECIFIC DAILY BATCH: {batch_id}")
        
        # Get the specific batch configuration and verify it's a daily batch
        batch_config = get_daily_batch_config_by_id(batch_id)
        
        if not batch_config:
            raise DailyBatchSchedulerError(f"Daily batch configuration not found for batch_id: {batch_id}")
        
        if not batch_config.get('active_flag', False):
            raise DailyBatchSchedulerError(f"Daily batch {batch_id} is not active")
        
        # Verify it's actually a daily batch
        if batch_config.get('frequency', '').upper() != DAILY_FREQUENCY:
            raise DailyBatchSchedulerError(f"Batch {batch_id} is not a daily batch (frequency: {batch_config.get('frequency')})")
        
        # Check if batch is currently running
        if is_daily_batch_currently_running(batch_id):
            logging.warning(f"⚠️  Daily batch {batch_id} is already running")
            return {
                'batch_id': batch_id,
                'batch_name': batch_config.get('batch_name', 'Unknown'),
                'frequency': 'DAILY',
                'success': False,
                'error': 'Batch is already running',
                'trigger_type': 'manual',
                'status': 'already_running'
            }
        
        # Trigger the daily batch regardless of schedule
        trigger_result = trigger_logic_app_for_daily_batch(batch_config)
        return trigger_result
            
    except Exception as e:
        logging.error(f"❌ Error triggering specific daily batch {batch_id}: {str(e)}")
        return {
            'batch_id': batch_id,
            'batch_name': 'Unknown',
            'frequency': 'DAILY',
            'success': False,
            'error': str(e),
            'trigger_type': 'manual'
        }

def schedule_and_trigger_next_daily_batch() -> Optional[Dict]:
    """
    Find and trigger the NEXT daily batch that is due for execution (only one)
    Priority: Earliest last execution time, then alphabetical by batch name
    """
    try:
        logging.info("🌅 STARTING DAILY BATCH EXECUTION CHECK - SINGLE BATCH MODE")
        
        # Get the next daily batch due for execution
        next_daily_batch = get_next_due_daily_batch()
        
        if not next_daily_batch:
            logging.info("📭 No daily batches are due for execution at this time")
            return None
        
        batch_id = next_daily_batch['batch_id']
        batch_name = next_daily_batch['batch_name']
        
        logging.info(f"🎯 SELECTED DAILY BATCH FOR EXECUTION: {batch_id} ({batch_name})")
        
        # Double-check if batch is currently running
        if is_daily_batch_currently_running(batch_id):
            logging.warning(f"⚠️  Selected daily batch {batch_id} is already running, skipping")
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'frequency': 'DAILY',
                'success': False,
                'error': 'Batch is already running',
                'trigger_type': 'scheduled',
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
                'trigger_type': 'scheduled'
            }
        
    except Exception as e:
        logging.error(f"❌ Error in schedule_and_trigger_next_daily_batch: {str(e)}")
        raise DailyBatchSchedulerError(f"Failed to check and trigger next daily batch: {str(e)}")

def get_next_due_daily_batch() -> Optional[Dict]:
    """
    Get the next daily batch that is due for execution
    Priority: Earliest last execution time, then alphabetical by batch name
    """
    try:
        logging.info("🔍 FINDING NEXT DUE DAILY BATCH")
        
        # Get all active daily batch configurations with their last execution times
        query = f"""
            WITH daily_batches AS (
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
                AND UPPER(bc.frequency) = 'DAILY'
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
                AND UPPER(bc.frequency) = 'DAILY'
                GROUP BY bc.batch_name
            )
            SELECT 
                db.*,
                COALESCE(le.last_execution_time, TIMESTAMP '1970-01-01 00:00:00') as last_execution_time,
                CASE 
                    WHEN le.last_execution_time IS NULL THEN 999999
                    ELSE DATEDIFF(HOUR, le.last_execution_time, CURRENT_TIMESTAMP())
                END as hours_since_last_execution
            FROM daily_batches db
            LEFT JOIN last_executions le ON db.batch_name = le.batch_name
            WHERE CASE 
                WHEN le.last_execution_time IS NULL THEN TRUE
                ELSE DATEDIFF(HOUR, le.last_execution_time, CURRENT_TIMESTAMP()) >= 24
            END
            ORDER BY 
                hours_since_last_execution DESC,
                db.batch_name ASC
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
                    logging.info("📭 No daily batches are due for execution")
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
        logging.info(f"🔍 CHECKING IF DAILY BATCH IS RUNNING: {batch_id}")
        
        query = f"""
            SELECT COUNT(*)
            FROM {BATCH_EXECUTION_LOG} bel
            JOIN {BATCH_CONFIG_TABLE} bc ON bel.batch_name = bc.batch_name
            WHERE bc.batch_id = ?
            AND bc.frequency = 'DAILY'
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

def get_daily_batch_config_by_id(batch_id: str) -> Optional[Dict]:
    """
    Get specific daily batch configuration by batch_id
    """
    try:
        logging.info(f"📋 RETRIEVING DAILY BATCH CONFIG FOR: {batch_id}")
        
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
            AND UPPER(frequency) = 'DAILY'
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_id,))
                row = cursor.fetchone()
                
                if not row:
                    logging.warning(f"⚠️  No daily batch configuration found for batch_id: {batch_id}")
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
                
                logging.info(f"✅ Retrieved daily batch config for {batch_id}")
                return batch_config
                
    except Exception as e:
        logging.error(f"❌ Error retrieving daily batch config for {batch_id}: {str(e)}")
        return None

def trigger_logic_app_for_daily_batch(batch_config: Dict) -> Dict:
    """
    Trigger the Logic App processBatch with the daily batch configuration
    """
    trigger_start = time.time()
    
    try:
        batch_id = batch_config['batch_id']
        batch_name = batch_config['batch_name']
        
        logging.info(f"🚀 TRIGGERING LOGIC APP FOR DAILY BATCH: {batch_id}")
        logging.info(f"   🏷️  Batch Name: {batch_name}")
        logging.info(f"   📅 Frequency: DAILY")
        logging.info(f"   🔄 Single batch execution mode")
        
        # Prepare payload for Logic App
        payload = {
            "batch_id": batch_id,
            "frequency": "DAILY",
            "triggered_by": "daily_batch_scheduler",
            "scheduled_execution": True,
            "execution_mode": "single_batch",
            "priority_selected": True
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
                'trigger_type': 'scheduled',
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'scheduler_type': 'daily_batch_scheduler',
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
                'trigger_type': 'scheduled',
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'scheduler_type': 'daily_batch_scheduler',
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
            'trigger_type': 'scheduled',
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'scheduler_type': 'daily_batch_scheduler',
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
            'trigger_type': 'scheduled',
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'scheduler_type': 'daily_batch_scheduler',
            'execution_mode': 'single_batch'
        }

def get_daily_batch_summary() -> Dict:
    """
    Get summary information about daily batches for monitoring
    """
    try:
        logging.info("📊 GENERATING DAILY BATCH SUMMARY")
        
        summary_query = f"""
            WITH daily_batches AS (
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
                WHERE UPPER(bc.frequency) = 'DAILY'
            )
            SELECT 
                COUNT(*) as total_daily_batches,
                COUNT(CASE WHEN active_flag = true THEN 1 END) as active_daily_batches,
                COUNT(CASE WHEN active_flag = false THEN 1 END) as inactive_daily_batches,
                COUNT(CASE WHEN active_flag = true AND DATEDIFF(HOUR, last_execution_time, CURRENT_TIMESTAMP()) >= 24 THEN 1 END) as due_for_execution,
                MAX(updated_at) as last_config_update
            FROM daily_batches
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(summary_query)
                result = cursor.fetchone()
                
                if result:
                    summary = {
                        'total_daily_batches': result[0] or 0,
                        'active_daily_batches': result[1] or 0,
                        'inactive_daily_batches': result[2] or 0,
                        'due_for_execution': result[3] or 0,
                        'last_config_update': result[4].isoformat() if result[4] else None,
                        'frequency_type': 'DAILY',
                        'threshold_hours': DAILY_THRESHOLD_HOURS,
                        'execution_mode': 'single_batch'
                    }
                    
                    logging.info(f"   📊 Daily batch summary: {summary}")
                    return summary
                
                return {
                    'total_daily_batches': 0,
                    'active_daily_batches': 0,
                    'inactive_daily_batches': 0,
                    'due_for_execution': 0,
                    'last_config_update': None,
                    'frequency_type': 'DAILY',
                    'threshold_hours': DAILY_THRESHOLD_HOURS,
                    'execution_mode': 'single_batch'
                }
                
    except Exception as e:
        logging.error(f"❌ Error generating daily batch summary: {str(e)}")
        return {
            'error': str(e),
            'frequency_type': 'DAILY',
            'threshold_hours': DAILY_THRESHOLD_HOURS,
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