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


# Logic App Configuration
LOGIC_APP_URL = "https://synexysbatchprocessor-hwajd5gbazaphue9.eastus2-01.azurewebsites.net:443/api/ProcessBatchWithoutWorkflowExecutionId/triggers/manual/invoke"
LOGIC_APP_SIG = "3iFo2LhOVc4qlrP_C8lhMyJvnRhaXKlSb3kLoI0eBj8"  # Replace with actual signature

class BatchSchedulerError(Exception):
    """Custom exception for batch scheduler errors"""
    pass

def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    Azure Function to schedule and trigger batches based on their frequency
    """
    request_start_time = time.time()
    
    try:
        logging.info("=" * 80)
        logging.info("🕐 BATCH SCHEDULER - REQUEST STARTED")
        logging.info(f"📅 Current timestamp: {datetime.now(timezone.utc).isoformat()}")
        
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
            # Manual execution for specific batch
            triggered_batches = trigger_specific_batch(manual_batch_id)
        else:
            # Scheduled execution - find batches due for execution
            triggered_batches = schedule_and_trigger_due_batches()
        
        processing_time = time.time() - request_start_time
        
        response_data = {
            "status": "completed",
            "triggered_batches": triggered_batches,
            "total_triggered": len(triggered_batches),
            "execution_timestamp": datetime.now(timezone.utc).isoformat(),
            "processing_time_seconds": round(processing_time, 3),
            "execution_type": "manual" if manual_batch_id else "scheduled"
        }
        
        logging.info(f"✅ BATCH SCHEDULER COMPLETED SUCCESSFULLY")
        logging.info(f"   📊 Total batches triggered: {len(triggered_batches)}")
        logging.info(f"   ⚡ Processing time: {processing_time:.3f}s")
        logging.info("=" * 80)
        
        return func.HttpResponse(
            json.dumps(response_data, indent=2),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )
        
    except Exception as e:
        processing_time = time.time() - request_start_time
        logging.error(f"❌ BATCH SCHEDULER ERROR: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Processing time: {processing_time:.3f}s")
        
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_scheduler_error",
                "message": str(e),
                "processing_time_seconds": round(processing_time, 3),
                "timestamp": datetime.now(timezone.utc).isoformat()
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def trigger_specific_batch(batch_id: str) -> List[Dict]:
    """
    Trigger a specific batch manually
    """
    try:
        logging.info(f"🎯 TRIGGERING SPECIFIC BATCH: {batch_id}")
        
        # Get the specific batch configuration
        batch_config = get_batch_config_by_id(batch_id)
        
        if not batch_config:
            raise BatchSchedulerError(f"Batch configuration not found for batch_id: {batch_id}")
        
        if not batch_config.get('active_flag', False):
            raise BatchSchedulerError(f"Batch {batch_id} is not active")
        
        # Trigger the batch regardless of schedule
        trigger_result = trigger_logic_app_for_batch(batch_config)
        
        if trigger_result['success']:
            logging.info(f"✅ Successfully triggered batch {batch_id}")
            return [trigger_result]
        else:
            logging.error(f"❌ Failed to trigger batch {batch_id}: {trigger_result['error']}")
            return [trigger_result]
            
    except Exception as e:
        logging.error(f"❌ Error triggering specific batch {batch_id}: {str(e)}")
        return [{
            'batch_id': batch_id,
            'batch_name': 'Unknown',
            'success': False,
            'error': str(e),
            'trigger_type': 'manual'
        }]

def schedule_and_trigger_due_batches() -> List[Dict]:
    """
    Find and trigger batches that are due for execution based on their frequency
    """
    try:
        logging.info("🕐 STARTING SCHEDULED BATCH EXECUTION CHECK")
        
        # Get all active batch configurations
        active_batches = get_active_batch_configurations()
        
        if not active_batches:
            logging.info("📭 No active batch configurations found")
            return []
        
        logging.info(f"📋 Found {len(active_batches)} active batch configurations")
        
        due_batches = []
        triggered_results = []
        
        # Check each batch to see if it's due for execution
        for batch_config in active_batches:
            batch_id = batch_config['batch_id']
            frequency = batch_config['frequency']
            batch_name = batch_config['batch_name']
            
            logging.info(f"🔍 Checking batch: {batch_id} ({batch_name}) - Frequency: {frequency}")
            
            try:
                is_due, reason = is_batch_due_for_execution(batch_config)
                
                if is_due:
                    logging.info(f"✅ Batch {batch_id} is due for execution: {reason}")
                    due_batches.append(batch_config)
                else:
                    logging.info(f"⏸️  Batch {batch_id} is not due: {reason}")
                    
            except Exception as e:
                logging.error(f"❌ Error checking if batch {batch_id} is due: {str(e)}")
                continue
        
        # Trigger due batches
        if due_batches:
            logging.info(f"🚀 Triggering {len(due_batches)} due batches")
            
            for batch_config in due_batches:
                try:
                    trigger_result = trigger_logic_app_for_batch(batch_config)
                    triggered_results.append(trigger_result)
                    
                    if trigger_result['success']:
                        logging.info(f"✅ Successfully triggered {batch_config['batch_id']}")
                    else:
                        logging.error(f"❌ Failed to trigger {batch_config['batch_id']}: {trigger_result['error']}")
                        
                except Exception as e:
                    logging.error(f"❌ Error triggering batch {batch_config['batch_id']}: {str(e)}")
                    triggered_results.append({
                        'batch_id': batch_config['batch_id'],
                        'batch_name': batch_config['batch_name'],
                        'success': False,
                        'error': str(e),
                        'trigger_type': 'scheduled'
                    })
        else:
            logging.info("📭 No batches are due for execution at this time")
        
        return triggered_results
        
    except Exception as e:
        logging.error(f"❌ Error in schedule_and_trigger_due_batches: {str(e)}")
        raise BatchSchedulerError(f"Failed to check and trigger due batches: {str(e)}")

def get_active_batch_configurations() -> List[Dict]:
    """
    Get all active batch configurations from the database
    """
    try:
        logging.info("📋 RETRIEVING ACTIVE BATCH CONFIGURATIONS")
        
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
            WHERE active_flag = true
            ORDER BY batch_name
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start = time.time()
                cursor.execute(query)
                rows = cursor.fetchall()
                query_time = time.time() - query_start
                
                logging.info(f"⚡ Query executed in {query_time:.3f}s")
                logging.info(f"📊 Found {len(rows)} active batch configurations")
                
                batches = []
                for row in rows:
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
                    batches.append(batch_config)
                
                return batches
                
    except Exception as e:
        logging.error(f"❌ Error retrieving active batch configurations: {str(e)}")
        raise BatchSchedulerError(f"Failed to retrieve batch configurations: {str(e)}")

def get_batch_config_by_id(batch_id: str) -> Optional[Dict]:
    """
    Get specific batch configuration by batch_id
    """
    try:
        logging.info(f"📋 RETRIEVING BATCH CONFIG FOR: {batch_id}")
        
        query = """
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
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_id,))
                row = cursor.fetchone()
                
                if not row:
                    logging.warning(f"⚠️  No batch configuration found for batch_id: {batch_id}")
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
                
                logging.info(f"✅ Retrieved batch config for {batch_id}")
                return batch_config
                
    except Exception as e:
        logging.error(f"❌ Error retrieving batch config for {batch_id}: {str(e)}")
        return None

def is_batch_due_for_execution(batch_config: Dict) -> tuple[bool, str]:
    """
    Determine if a batch is due for execution based on its frequency and last execution
    """
    try:
        batch_id = batch_config['batch_id']
        frequency = batch_config['frequency'].upper()
        
        logging.info(f"🕐 CHECKING EXECUTION SCHEDULE FOR: {batch_id}")
        logging.info(f"   📅 Frequency: {frequency}")
        
        # Get the last successful execution time
        last_execution = get_last_successful_execution(batch_id)
        
        current_time = datetime.now(timezone.utc)
        
        if not last_execution:
            logging.info(f"   📭 No previous execution found for {batch_id}")
            return True, "No previous execution found - first run"
        
        # Calculate time since last execution
        time_since_last = current_time - last_execution
        hours_since_last = time_since_last.total_seconds() / 3600
        
        logging.info(f"   ⏰ Last execution: {last_execution.isoformat()}")
        logging.info(f"   ⏰ Hours since last execution: {hours_since_last:.2f}")
        
        # Define frequency thresholds in hours
        frequency_thresholds = {
            'DAILY': 24,
            'WEEKLY': 168,    # 7 * 24
            'MONTHLY': 720    # 30 * 24 (approximate)
        }
        
        threshold_hours = frequency_thresholds.get(frequency)
        
        if not threshold_hours:
            logging.warning(f"   ⚠️  Unknown frequency '{frequency}' for batch {batch_id}")
            return True, f"Unknown frequency '{frequency}' - proceeding with execution"
        
        logging.info(f"   🎯 Threshold hours for {frequency}: {threshold_hours}")
        
        if hours_since_last >= threshold_hours:
            return True, f"Due for execution: {hours_since_last:.2f} hours since last run (threshold: {threshold_hours}h)"
        else:
            remaining_hours = threshold_hours - hours_since_last
            return False, f"Not due: {remaining_hours:.2f} hours remaining until next execution"
            
    except Exception as e:
        logging.error(f"❌ Error checking if batch {batch_config['batch_id']} is due: {str(e)}")
        # On error, don't execute to be safe
        return False, f"Error checking schedule: {str(e)}"

def get_last_successful_execution(batch_id: str) -> Optional[datetime]:
    """
    Get the timestamp of the last successful execution for a batch
    """
    try:
        # Look for batches that started with this batch_id and completed successfully
        query = f"""
            SELECT MAX(end_time)
            FROM {BATCH_EXECUTION_LOG}
            WHERE batch_name = (
                SELECT batch_name 
                FROM {BATCH_CONFIG_TABLE}
                WHERE batch_id = ?
            )
            AND status = 'Success'
            AND end_time IS NOT NULL
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_id,))
                result = cursor.fetchone()
                
                if result and result[0]:
                    last_execution = result[0]
                    # Ensure timezone awareness
                    if last_execution.tzinfo is None:
                        last_execution = last_execution.replace(tzinfo=timezone.utc)
                    return last_execution
                
                return None
                
    except Exception as e:
        logging.error(f"❌ Error getting last execution for batch {batch_id}: {str(e)}")
        return None

def trigger_logic_app_for_batch(batch_config: Dict) -> Dict:
    """
    Trigger the Logic App processBatch with the batch configuration
    """
    trigger_start = time.time()
    
    try:
        batch_id = batch_config['batch_id']
        batch_name = batch_config['batch_name']
        
        logging.info(f"🚀 TRIGGERING LOGIC APP FOR BATCH: {batch_id}")
        logging.info(f"   🏷️  Batch Name: {batch_name}")
        
        # Prepare payload for Logic App
        payload = {
            "batch_id": batch_id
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
            logging.info(f"   ✅ Logic App triggered successfully")
            logging.info(f"   📊 Response status: {response.status_code}")
            logging.info(f"   ⚡ Trigger time: {trigger_time:.3f}s")
            
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'success': True,
                'status_code': response.status_code,
                'trigger_time_seconds': round(trigger_time, 3),
                'logic_app_response': response.text[:500] if response.text else "No response body",
                'trigger_type': 'scheduled',
                'timestamp': datetime.now(timezone.utc).isoformat()
            }
        else:
            error_msg = f"Logic App returned status {response.status_code}: {response.text}"
            logging.error(f"   ❌ {error_msg}")
            
            return {
                'batch_id': batch_id,
                'batch_name': batch_name,
                'success': False,
                'error': error_msg,
                'status_code': response.status_code,
                'trigger_time_seconds': round(trigger_time, 3),
                'trigger_type': 'scheduled',
                'timestamp': datetime.now(timezone.utc).isoformat()
            }
            
    except requests.exceptions.Timeout:
        trigger_time = time.time() - trigger_start
        error_msg = "Logic App request timed out"
        logging.error(f"   ⏰ {error_msg}")
        
        return {
            'batch_id': batch_config['batch_id'],
            'batch_name': batch_config['batch_name'],
            'success': False,
            'error': error_msg,
            'trigger_time_seconds': round(trigger_time, 3),
            'trigger_type': 'scheduled',
            'timestamp': datetime.now(timezone.utc).isoformat()
        }
        
    except Exception as e:
        trigger_time = time.time() - trigger_start
        error_msg = f"Error triggering Logic App: {str(e)}"
        logging.error(f"   ❌ {error_msg}")
        
        return {
            'batch_id': batch_config['batch_id'],
            'batch_name': batch_config['batch_name'],
            'success': False,
            'error': error_msg,
            'trigger_time_seconds': round(trigger_time, 3),
            'trigger_type': 'scheduled',
            'timestamp': datetime.now(timezone.utc).isoformat()
        }

def get_db_connection():
    """
    Get database connection with proper error handling
    """
    try:
        logging.debug("🔗 Establishing connection to Databricks SQL Warehouse")
        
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
        raise BatchSchedulerError(f"Database connection failed: {str(e)}")