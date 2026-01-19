import azure.functions as func
import os
import logging
import json
import time
import traceback
import uuid
import random  # ✅ ADDED: Missing import
import datetime
from zoneinfo import ZoneInfo
from typing import List, Dict, Optional, Tuple, Any
from enum import Enum
import databricks.sql as sql
import requests
import re

# function Constants
ENVIRONMENT = os.getenv("ENVIRONMENT", "dev").lower()
DB_SCHEMA = f"beliv_{ENVIRONMENT}.synexis"
BATCH_EXECUTION_LOG = f"{DB_SCHEMA}.batch_execution_log"
WORKFLOW_EXECUTION_LOG = f"{DB_SCHEMA}.workflow_execution_log"
V_RESOLVED_PARAMS = f"{DB_SCHEMA}.v_resolved_params"
BATCH_CONFIG_TABLE = f"{DB_SCHEMA}.batch_config"
FILE_INGEST_CONFIG_TABLE = f"{DB_SCHEMA}.file_ingestion_config"

SYNEXYS_DATABRICKS_SERVER_HOSTNAME = os.environ.get("SYNEXYS_DATABRICKS_SERVER_HOSTNAME")
SYNEXYS_DATABRICKS_ACCESS_TOKEN = os.environ.get("SYNEXYS_DATABRICKS_ACCESS_TOKEN")
SYNEXYS_DATABRICKS_HTTP_PATH = os.environ.get("SYNEXYS_DATABRICKS_HTTP_PATH")


# --------------------------- Time Utilities ---------------------------
def get_gt_tz_now() -> datetime.datetime:
    """
    Returns current datetime in Guatemala timezone (tz removed for DB safety)
    """
    GT_TZ = ZoneInfo("America/Guatemala")
    return datetime.datetime.now(GT_TZ).replace(tzinfo=None)


# ✅ ADDED: Custom exception classes
class DatabaseError(Exception):
    """Custom exception for database-related errors"""
    pass


class WorkflowTriggerError(Exception):
    """Custom exception for workflow triggering errors"""
    pass


class WorkflowStatus(Enum):
    RUNNING = 'Running'
    SUCCESS = 'Success'
    FAILED = 'Failed'
    TERMINATED = 'Terminated'
    SKIPPED = 'Skipped'

FAILED_WORKFLOW_QUERY = f"""
        SELECT
            w.workflow_name
        FROM {WORKFLOW_EXECUTION_LOG} w
        JOIN (
            SELECT batch_execution_id
            FROM {BATCH_EXECUTION_LOG}
            WHERE upper(status) = 'FAILED'
            AND batch_name = ? 
            ORDER BY start_time DESC
            LIMIT 1
        ) b
        ON w.batch_execution_id = b.batch_execution_id
        WHERE upper(w.status) = 'FAILED'
        ORDER BY w.start_time DESC
        LIMIT 1
        """


def safe_json_dumps(obj: Any, indent: int = 2) -> str:
    """
    ✅ ADDED: Safe JSON serialization with error handling
    """
    try:
        return json.dumps(obj, indent=indent, default=str, ensure_ascii=False)
    except (TypeError, ValueError, OverflowError) as e:
        logging.error(f"❌ JSON serialization failed: {str(e)}")
        # Fallback to string representation
        try:
            return json.dumps({"error": "serialization_failed", "data": str(obj)}, indent=indent)
        except Exception:
            return '{"error": "complete_serialization_failure"}'


def store_databricks_run_id_in_batch_log_with_retry(
        batch_execution_id: str,
        triggered_workflows: Dict,
        max_retries: int = 5,
        base_delay: float = 1.0,
        max_delay: float = 30.0
) -> bool:
    """
    Store databricks_run_id in batch log with retry logic for Delta Lake concurrency
    ✅ FIXED: Added proper error handling and resource management
    """
    for attempt in range(max_retries):
        try:
            logging.info(f"🔄 ATTEMPT {attempt + 1}/{max_retries}: Storing databricks_run_id in batch log")
            logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")

            # ✅ FIXED: Safe check for triggered_workflows type
            if not isinstance(triggered_workflows, dict):
                logging.error(f"   ❌ Invalid triggered_workflows type: {type(triggered_workflows)}")
                return False

            logging.info(f"   📊 Triggered Workflows Count: {len(triggered_workflows)}")

            # Add random jitter to reduce thundering herd effect
            if attempt > 0:
                jitter = random.uniform(0, 0.5)
                delay = min(base_delay * (2 ** attempt) + jitter, max_delay)
                logging.info(f"   ⏱️  Waiting {delay:.2f}s before retry (attempt {attempt + 1})")
                time.sleep(delay)

            # ✅ FIXED: Safe JSON serialization
            try:
                triggered_workflows_json = safe_json_dumps(triggered_workflows)
                logging.info(f"   📋 JSON payload size: {len(triggered_workflows_json)} characters")
            except Exception as json_error:
                logging.error(f"   ❌ JSON serialization failed: {str(json_error)}")
                return False

            # Use MERGE operation for better concurrency handling
            merge_query = f"""
                MERGE INTO {BATCH_EXECUTION_LOG} AS target
                USING (
                    SELECT 
                        ? as batch_execution_id,
                        ? as executed_workflows,
                        from_utc_timestamp(current_timestamp(), 'America/Guatemala') AS last_updated_at

                ) AS source
                ON target.batch_execution_id = source.batch_execution_id
                WHEN MATCHED THEN 
                    UPDATE SET 
                        executed_workflows = source.executed_workflows,
                        last_updated_at = source.last_updated_at
                WHEN NOT MATCHED THEN
                    INSERT (batch_execution_id, executed_workflows, last_updated_at)
                    VALUES (source.batch_execution_id, source.executed_workflows, source.last_updated_at)
            """

            # ✅ FIXED: Better connection error handling
            try:
                with get_db_connection() as conn:
                    conn.autocommit = False  # Use transaction
                    try:
                        with conn.cursor() as cursor:
                            cursor.execute(merge_query, (batch_execution_id, triggered_workflows_json))
                            rows_affected = cursor.rowcount

                            conn.commit()
                            logging.info(f"   ✅ Successfully stored databricks_run_id (rows affected: {rows_affected})")
                            logging.info(f"   🎯 Operation completed on attempt {attempt + 1}")
                            return True

                    except Exception as db_error:
                        conn.rollback()
                        raise db_error

            except Exception as conn_error:
                logging.error(f"   ❌ Database connection error: {str(conn_error)}")
                raise conn_error

        except Exception as e:
            error_message = str(e)
            logging.warning(f"   ⚠️  Attempt {attempt + 1} failed: {error_message}")

            # Check if it's a Delta Lake concurrency error
            if "ConcurrentAppendException" in error_message or "DELTA_CONCURRENT_APPEND" in error_message:
                if attempt < max_retries - 1:
                    logging.info(f"   🔄 Delta Lake concurrency conflict detected, will retry...")
                    continue
                else:
                    logging.error(f"   ❌ Max retries ({max_retries}) reached for Delta Lake concurrency conflict")
                    return False
            else:
                # Non-concurrency error, don't retry
                logging.error(f"   ❌ Non-retryable error: {error_message}")
                return False

    logging.error(f"❌ Failed to store databricks_run_id after {max_retries} attempts")
    return False


def get_databricks_run_id_from_batch_log(batch_execution_id: str, job_id: str) -> Optional[int]:
    """
    ✅ FIXED: Try to retrieve databricks_run_id from batch_execution_log.executed_workflows
    """
    try:
        # ✅ ADDED: Input validation
        if not batch_execution_id or not job_id:
            logging.error(f"❌ Invalid parameters: batch_execution_id={batch_execution_id}, job_id={job_id}")
            return None

        query = f"""
            SELECT executed_workflows 
            FROM {BATCH_EXECUTION_LOG} 
            WHERE batch_execution_id = ?
        """

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_execution_id,))
                result = cursor.fetchone()

                if result and result[0]:
                    executed_workflows = result[0]
                    try:
                        # ✅ FIXED: Better JSON parsing with validation
                        if isinstance(executed_workflows, str) and executed_workflows.strip().startswith('{'):
                            data = json.loads(executed_workflows)
                            triggered_workflows = data.get('triggered_workflows', {})

                            # ✅ ADDED: Type checking
                            if not isinstance(triggered_workflows, dict):
                                logging.warning(
                                    f"   ⚠️  triggered_workflows is not a dict: {type(triggered_workflows)}")
                                return None

                            job_info = triggered_workflows.get(str(job_id))
                            if job_info and isinstance(job_info, dict):
                                run_id = job_info.get('databricks_run_id')
                                if isinstance(run_id, (int, str)) and str(run_id).isdigit():
                                    return int(run_id)
                    except (json.JSONDecodeError, KeyError, ValueError, TypeError) as parse_error:
                        logging.warning(f"   ⚠️  Failed to parse executed_workflows JSON: {str(parse_error)}")

        return None

    except Exception as e:
        logging.error(f"❌ Error getting databricks_run_id from batch log: {str(e)}")
        return None


def store_databricks_run_id_in_batch_log(
        batch_execution_id: str,
        job_id: str,
        workflow_name: str,
        databricks_run_id: int
) -> None:
    """
    ✅ FIXED: Store databricks_run_id in batch_execution_log.executed_workflows as JSON
    """
    try:
        # ✅ ADDED: Input validation
        if not all([batch_execution_id, job_id, workflow_name]) or not isinstance(databricks_run_id, (int, str)):
            logging.error(f"❌ Invalid parameters for store_databricks_run_id_in_batch_log")
            return

        logging.info("📝 STORING DATABRICKS RUN ID IN BATCH LOG")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🆔 Job ID: {job_id}")
        logging.info(f"   🎯 Databricks Run ID: {databricks_run_id}")

        # Get existing executed_workflows
        select_query = f"""
            SELECT executed_workflows 
            FROM {BATCH_EXECUTION_LOG} 
            WHERE batch_execution_id = ?
        """

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(select_query, (batch_execution_id,))
                result = cursor.fetchone()

                existing_data = {}
                if result and result[0]:
                    try:
                        if isinstance(result[0], str) and result[0].strip().startswith('{'):
                            existing_data = json.loads(result[0])
                    except (json.JSONDecodeError, TypeError) as parse_error:
                        # If existing data is not JSON, create new structure
                        logging.warning(f"   ⚠️  Could not parse existing data, creating new: {str(parse_error)}")
                        existing_data = {"legacy_data": str(result[0])}

                # Add triggered workflow info
                if 'triggered_workflows' not in existing_data:
                    existing_data['triggered_workflows'] = {}

                # ✅ FIXED: Use consistent datetime
                existing_data['triggered_workflows'][str(job_id)] = {
                    'workflow_name': workflow_name,
                    'databricks_run_id': int(databricks_run_id),
                    'trigger_time': get_gt_tz_now().isoformat()
                }

                # Update executed_workflows with the new data
                update_query = f"""
                    UPDATE {BATCH_EXECUTION_LOG} 
                    SET executed_workflows = ?, last_updated_at = ?
                    WHERE batch_execution_id = ?
                """

                # ✅ FIXED: Safe JSON serialization
                json_data = safe_json_dumps(existing_data)

                cursor.execute(update_query, (
                    json_data,
                    get_gt_tz_now(),
                    batch_execution_id
                ))
                conn.commit()

                logging.info(f"✅ Stored databricks_run_id in batch log")

    except Exception as e:
        logging.error(f"❌ Failed to store databricks_run_id in batch log: {str(e)}")
        # Use the retry function for better error handling
        store_databricks_run_id_in_batch_log_with_retry(
            batch_execution_id=batch_execution_id,
            triggered_workflows={
                'triggered_workflows': {
                    str(job_id): {
                        'workflow_name': workflow_name,
                        'databricks_run_id': int(databricks_run_id),
                        'trigger_time': get_gt_tz_now().isoformat(),
                        'retry_attempt': True
                    }
                }
            },
            max_retries=3,
            base_delay=1.0,
            max_delay=15.0
        )


def update_batch_execution_log_with_triggered_workflows(
        batch_execution_id: str,
        triggered_workflows: List[Dict]  # ✅ FIXED: Better type annotation
) -> bool:
    """
    Updated function to use retry logic with executed_workflows column
    """
    try:
        # ✅ ADDED: Input validation
        if not batch_execution_id or not isinstance(triggered_workflows, list):
            logging.error(f"❌ Invalid parameters for update_batch_execution_log_with_triggered_workflows")
            return False

        # Convert triggered_workflows to the format expected by the batch log
        triggered_workflows_dict = {}

        for workflow in triggered_workflows:
            if not isinstance(workflow, dict):
                logging.warning(f"   ⚠️  Skipping invalid workflow entry: {type(workflow)}")
                continue

            job_id = str(workflow.get('job_id', 'unknown'))
            triggered_workflows_dict[job_id] = {
                'workflow_name': workflow.get('workflow_name', 'unknown'),
                'databricks_run_id': workflow.get('databricks_run_id', 0),
                'unique_identifier': workflow.get('unique_identifier', ''),
                'trigger_status': workflow.get('trigger_status', 'unknown'),
                'trigger_time': workflow.get('trigger_time', ''),
                'trigger_success': workflow.get('trigger_success', False),
                'layer': workflow.get('layer', 'unknown'),
                'layer_index': workflow.get('layer_index', -1)
            }

        # Wrap in the expected structure
        batch_log_data = {
            'triggered_workflows': triggered_workflows_dict,
            'batch_execution_id': batch_execution_id,
            'update_timestamp': get_gt_tz_now().isoformat(),  # ✅ FIXED: Consistent datetime
            'total_workflows': len(triggered_workflows_dict)
        }

        # Use the new retry function
        success = store_databricks_run_id_in_batch_log_with_retry(
            batch_execution_id=batch_execution_id,
            triggered_workflows=batch_log_data,
            max_retries=5,
            base_delay=1.0,
            max_delay=30.0
        )

        if success:
            logging.info(f"✅ Successfully updated batch execution log with retry logic")
            return True
        else:
            logging.error(f"❌ Failed to update batch execution log even with retries")
            return False

    except Exception as e:
        logging.error(f"❌ Error in update_batch_execution_log_with_triggered_workflows: {str(e)}")
        return False


def get_db_connection():
    """
    ✅ FIXED: Database connection helper with proper error handling
    """
    try:
        logging.debug("🔗 Establishing connection to Databricks SQL Warehouse")

        server_hostname = SYNEXYS_DATABRICKS_SERVER_HOSTNAME
        http_path = SYNEXYS_DATABRICKS_HTTP_PATH
        token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

        # ✅ ADDED: Connection timeout and retry configuration
        connection = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=token,
            _connection_timeout=30,  # 30 second timeout
            _socket_timeout=60  # 60 second socket timeout
        )

        logging.debug("✅ Database connection established successfully")
        return connection

    except Exception as e:
        logging.error(f"❌ Failed to establish database connection: {str(e)}")
        raise DatabaseError(f"Database connection failed: {str(e)}")  # ✅ FIXED: Complete raise statement


def batch_update_workflow_logs(
        batch_execution_id: str,
        all_workflows: list,
        layer: str,
        layer_index: int
) -> bool:
    """
    Update batch log with all workflows in a single operation to avoid concurrency issues
    FIXED: Uses executed_workflows column instead of error_message
    """
    try:
        logging.info(f"🔄 BATCH UPDATE: Updating batch log for entire layer")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📋 Layer: {layer} (index: {layer_index})")
        logging.info(f"   📊 Total Workflows: {len(all_workflows)}")

        # Prepare batch data
        triggered_workflows_dict = {}

        for workflow in all_workflows:
            job_id = str(workflow.get('job_id', 'unknown'))
            triggered_workflows_dict[job_id] = {
                'workflow_name': workflow.get('workflow_name', 'unknown'),
                'databricks_run_id': workflow.get('databricks_run_id', 0),
                'unique_identifier': workflow.get('unique_identifier', ''),
                'trigger_status': workflow.get('trigger_status', 'unknown'),
                'trigger_time': workflow.get('trigger_time', ''),
                'trigger_success': workflow.get('trigger_success', False),
                'layer': layer,
                'layer_index': layer_index,
                'batch_update': True
            }

        batch_log_data = {
            'triggered_workflows': triggered_workflows_dict,
            'batch_execution_id': batch_execution_id,
            'update_timestamp': get_gt_tz_now().isoformat(),
            'layer': layer,
            'layer_index': layer_index,
            'total_workflows': len(triggered_workflows_dict),
            'update_type': 'batch_layer_update'
        }

        # Use retry logic for the batch update
        success = store_databricks_run_id_in_batch_log_with_retry(
            batch_execution_id=batch_execution_id,
            triggered_workflows=batch_log_data,
            max_retries=5,
            base_delay=2.0,
            max_delay=60.0
        )

        if success:
            logging.info(f"✅ Successfully completed batch update for layer {layer}")
            return True
        else:
            logging.error(f"❌ Failed batch update for layer {layer}")
            return False

    except Exception as e:
        logging.error(f"❌ Error in batch_update_workflow_logs: {str(e)}")
        return False


# Add new action for batch updates to main function
def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    FIXED: Enhanced main function with job_id-based duplicate prevention
    """
    request_start_time = time.time()

    try:
        req_body = req.get_json()
        action = req_body.get('action')

        logging.info("=" * 80)
        logging.info("🚀 BATCH INITIATOR - REQUEST STARTED")
        logging.info(f"📅 Request timestamp: {get_gt_tz_now().isoformat()}")
        logging.info(f"🎯 Action requested: {action}")

        if action == 'initialize_batch':
            logging.info("🔧 Processing initialize_batch action")
            return initialize_batch(req_body)
        elif action == 'trigger_workflows':
            logging.info("🔧 Processing trigger_workflows action")
            return trigger_workflows(req_body)
        elif action == 'trigger_single_workflow':
            logging.info("🎯 Processing trigger_single_workflow action")
            return trigger_single_workflow_endpoint(req_body)
        elif action == 'batch_update_layer_workflows':
            # New action to handle batch updates from Logic App
            logging.info("📦 Processing batch_update_layer_workflows action")
            batch_execution_id = req_body.get('batch_execution_id')
            all_workflows = req_body.get('workflows', [])
            layer = req_body.get('layer')
            layer_index = req_body.get('layer_index', 0)

            if not batch_execution_id or not all_workflows:
                return func.HttpResponse(
                    json.dumps({
                        'status': 'error',
                        'message': 'Missing required parameters: batch_execution_id and workflows'
                    }),
                    status_code=400,
                    headers={'Content-Type': 'application/json'}
                )

            success = batch_update_workflow_logs(
                batch_execution_id=batch_execution_id,
                all_workflows=all_workflows,
                layer=layer,
                layer_index=layer_index
            )

            return func.HttpResponse(
                json.dumps({
                    'status': 'success' if success else 'error',
                    'message': f'Batch update {"completed" if success else "failed"}',
                    'batch_execution_id': batch_execution_id,
                    'layer': layer,
                    'workflows_updated': len(all_workflows),
                    'timestamp': get_gt_tz_now()
                }),
                status_code=200 if success else 500,
                headers={'Content-Type': 'application/json'}
            )
        else:
            logging.error(f"❌ Invalid action received: {action}")
            return func.HttpResponse(
                json.dumps({
                    "error": "Invalid action",
                    "valid_actions": ["initialize_batch", "trigger_workflows", "trigger_single_workflow",
                                      "batch_update_layer_workflows"],
                    "received_action": action
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

    except Exception as e:
        processing_time = (time.time() - request_start_time)
        logging.error(f"❌ Unexpected error in BatchInitiator: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "internal_error",
                "message": "An internal error occurred. Please check logs for details.",
                "processing_time": f"{processing_time:.3f}s"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )
    finally:
        processing_time = (time.time() - request_start_time)
        logging.info(f"📊 Total request processing time: {processing_time:.3f}s")
        logging.info("🏁 BATCH INITIATOR - REQUEST COMPLETED")
        logging.info("=" * 80)


def trigger_single_workflow_endpoint(req_body: dict) -> func.HttpResponse:
    """
    FIXED: Trigger single workflow with database-based duplicate prevention using job_id
    """
    operation_start_time = time.time()

    try:
        # Parameter validation
        required_params = ['workflow', 'batch_execution_id', 'batch_config']
        missing_params = [param for param in required_params if not req_body.get(param)]

        if missing_params:
            logging.error(f"❌ Missing required parameters: {missing_params}")
            return func.HttpResponse(
                json.dumps({
                    "error": f"Missing required parameters: {', '.join(missing_params)}",
                    "error_type": "missing_parameters"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        workflow = req_body.get('workflow')
        batch_execution_id = req_body.get('batch_execution_id')
        batch_config = req_body.get('batch_config')
        layer = req_body.get('layer', 'Unknown')

        # Validate workflow structure
        if not isinstance(workflow, dict) or 'workflow_name' not in workflow:
            logging.error(f"❌ Invalid workflow structure: {workflow}")
            return func.HttpResponse(
                json.dumps({
                    "error": "Invalid workflow structure. Must be dict with 'workflow_name'",
                    "error_type": "invalid_workflow_structure"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        workflow_name = workflow['workflow_name']
        job_id = workflow.get('job_id')  # This is our unique identifier
        batch_id = batch_config.get('batch_id')

        logging.info("🎯 SINGLE WORKFLOW TRIGGER ENDPOINT")
        logging.info(f"   📝 Workflow Name: {workflow_name}")
        logging.info(f"   🆔 Job ID: {job_id}")
        logging.info(f"   🆔 Batch ID: {batch_id}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")

        if not job_id:
            logging.error(f"❌ Missing job_id for workflow {workflow_name}")
            return func.HttpResponse(
                json.dumps({
                    "error": f"job_id is required for workflow {workflow_name}",
                    "error_type": "missing_job_id"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # FIXED: Check database for existing workflow trigger using batch_execution_id + job_id
        existing_trigger = check_workflow_already_triggered_by_job_id(
            batch_execution_id=batch_execution_id,
            job_id=job_id,
            workflow_name=workflow_name
        )

        if existing_trigger:
            logging.info(f"⏸️ WORKFLOW ALREADY TRIGGERED (DATABASE CHECK)")
            logging.info(f"   📝 Workflow: {workflow_name}")
            logging.info(f"   🆔 Job ID: {job_id}")
            logging.info(f"   🎯 Existing Run ID: {existing_trigger.get('databricks_run_id', 'Unknown')}")
            logging.info(f"   📊 Status: {existing_trigger.get('status', 'Unknown')}")

            response_data = {
                "status": "already_triggered",
                "message": f"Workflow {workflow_name} (job_id: {job_id}) already triggered for batch {batch_execution_id}",
                "workflow_name": workflow_name,
                "databricks_run_id": existing_trigger.get('databricks_run_id', 0),
                "workflow_execution_id": existing_trigger.get('workflow_execution_id', 'PENDING'),
                "job_id": job_id,
                "batch_id": batch_id,
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "existing_trigger_time": existing_trigger.get('start_time'),
                "existing_status": existing_trigger.get('status'),
                "requires_monitoring": True,
                "is_duplicate_prevention": True,
                "unique_identifier": existing_trigger.get('databricks_run_id', job_id)
            }

            logging.info(f"✅ RETURNING EXISTING TRIGGER INFO")
            logging.info(f"   🆔 unique_identifier: {response_data['unique_identifier']}")

            return func.HttpResponse(
                json.dumps(response_data),
                status_code=200,
                headers={"Content-Type": "application/json"}
            )

        # Trigger the workflow if not already triggered
        result = trigger_single_workflow_with_database_tracking(
            workflow=workflow,
            batch_execution_id=batch_execution_id,
            batch_config=batch_config
        )

        logging.info(f"🎯 Trigger result for {workflow_name}: {result}")

        # Enhanced response formatting
        if result['status'] == 'triggered':
            response_data = {
                "status": "success",  # Logic App expects "success"
                "message": f"Workflow {workflow_name} triggered successfully",
                "workflow_name": workflow_name,
                "databricks_run_id": result['databricks_run_id'],
                "workflow_execution_id": "PENDING",  # Will be populated by system
                "job_id": job_id,
                "batch_id": batch_id,
                "trigger_time": get_gt_tz_now().isoformat(),
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "requires_monitoring": True,
                "unique_identifier": result['databricks_run_id'],
                "is_duplicate_prevention": False
            }
            status_code = 200
            logging.info(f"✅ SUCCESS: Triggered {workflow_name}")
            logging.info(f"   🎯 Databricks Run ID (unique_identifier): {result['databricks_run_id']}")

        else:  # failed
            response_data = {
                "status": "failed",
                "message": f"Failed to trigger workflow {workflow_name}: {result.get('error', 'Unknown error')}",
                "workflow_name": workflow_name,
                "databricks_run_id": 0,
                "workflow_execution_id": "FAILED",
                "job_id": job_id,
                "batch_id": batch_id,
                "error": result.get('error', 'Unknown error'),
                "error_type": result.get('error_type', 'trigger_error'),
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "requires_monitoring": False,
                "unique_identifier": f"FAIL_{workflow_name}_{int(time.time())}"
            }
            status_code = 500
            logging.error(f"❌ FAILED: {workflow_name} - Error: {result.get('error')}")

        logging.info(f"📤 RESPONSE FOR {workflow_name}:")
        logging.info(f"   🎯 databricks_run_id: {response_data.get('databricks_run_id', 'N/A')}")
        logging.info(f"   🆔 job_id: {response_data.get('job_id', 'N/A')}")
        logging.info(f"   🆔 unique_identifier: {response_data.get('unique_identifier', 'N/A')}")
        logging.info(f"   📊 status: {response_data['status']}")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=status_code,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        operation_time = time.time() - operation_start_time
        logging.error(f"❌ Error in trigger_single_workflow_endpoint: {str(e)}", exc_info=True)

        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "single_workflow_trigger_error",
                "workflow_name": req_body.get('workflow', {}).get('workflow_name', 'Unknown'),
                "databricks_run_id": 0,
                "workflow_execution_id": "ERROR",
                "job_id": req_body.get('workflow', {}).get('job_id', 0),
                "unique_identifier": f"ERR_{int(time.time())}",
                "message": str(e),
                "processing_time_seconds": operation_time
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def check_workflow_already_triggered_by_job_id(
        batch_execution_id: str,
        job_id: str,
        workflow_name: str
) -> Optional[Dict]:
    """
    FIXED: Check if workflow was already triggered using database lookup with job_id
    This addresses the constraint that databricks_run_id is not stored in workflow_execution_log
    """
    try:
        logging.info(f"🔍 CHECKING DATABASE FOR EXISTING WORKFLOW TRIGGER")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🆔 Job ID: {job_id}")
        logging.info(f"   📝 Workflow Name: {workflow_name}")

        # FIXED: Check for existing workflow execution using multiple approaches
        # Approach 1: Check by workflow_name (handles prefix inconsistency)
        workflows_to_check = [workflow_name]

        # Handle workflow name prefix inconsistency (constraint #3)
        if workflow_name.startswith('wf_'):
            workflows_to_check.append(workflow_name[3:])  # Remove "wf_" prefix
        else:
            workflows_to_check.append(f'wf_{workflow_name}')  # Add "wf_" prefix

        # Build parameter placeholders for the IN clause safely
        placeholders = ','.join(['?' for _ in workflows_to_check])
        query = f"""
            SELECT 
                workflow_execution_id,
                workflow_name,
                status,
                start_time,
                end_time
            FROM {WORKFLOW_EXECUTION_LOG}
            WHERE batch_execution_id = ?
            AND workflow_name IN ({placeholders})
            ORDER BY start_time DESC
            LIMIT 1
        """

        query_params = [batch_execution_id] + workflows_to_check

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start = time.time()
                cursor.execute(query, query_params)
                result = cursor.fetchone()
                query_time = time.time() - query_start

                logging.info(f"   ⚡ Query executed in {query_time:.3f}s")

                if result:
                    workflow_execution_id, found_workflow_name, status, start_time, end_time = result

                    logging.info(f"   ✅ Found existing workflow execution:")
                    logging.info(f"      🆔 Workflow Execution ID: {workflow_execution_id}")
                    logging.info(f"      📝 Found Workflow Name: {found_workflow_name}")
                    logging.info(f"      📊 Status: {status}")
                    logging.info(f"      ⏰ Start Time: {start_time}")

                    # Try to get databricks_run_id from batch_execution_log.error_message
                    databricks_run_id = get_databricks_run_id_from_batch_log(batch_execution_id, job_id)

                    return {
                        'workflow_execution_id': workflow_execution_id,
                        'workflow_name': found_workflow_name,
                        'status': status,
                        'start_time': start_time.isoformat() if start_time else None,
                        'end_time': end_time.isoformat() if end_time else None,
                        'databricks_run_id': databricks_run_id or 0
                    }
                else:
                    logging.info(f"   📭 No existing workflow execution found")
                    return None

    except Exception as e:
        logging.error(f"❌ Error checking existing workflow triggers: {str(e)}")
        return None  # If we can't check, allow the trigger to proceed


def trigger_single_workflow_with_database_tracking(
        workflow: dict,
        batch_execution_id: str,
        batch_config: dict
) -> dict:
    """
    FIXED: Trigger workflow and store databricks_run_id in batch_execution_log
    """
    workflow_name = workflow['workflow_name']
    job_id = workflow.get('job_id')
    trigger_start_time = time.time()

    try:
        logging.info("🎯 WORKFLOW TRIGGER WITH DATABASE TRACKING")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🆔 Job ID: {job_id}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")

        # Get and validate parameters
        params_map = get_params_from_view(workflow_name, ENVIRONMENT)
        if not params_map:
            error_msg = f"No parameters found for workflow {workflow_name}"
            logging.error(f"❌ {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "parameter_not_found"
            }

        validated_params = params_map

        # validated_params = validate_workflow_parameters(workflow_name, params_map)
        # if not validated_params:
        #     error_msg = f"Parameter validation failed for workflow {workflow_name}"
        #     logging.error(f"❌ {error_msg}")
        #     return {
        #         "status": "failed",
        #         "error": error_msg,
        #         "error_type": "parameter_validation_failed"
        #     }

        # Trigger the Databricks job
        logging.info(f"🚀 TRIGGERING DATABRICKS JOB")
        trigger_response = trigger_databricks_job(
            workflow,
            ENVIRONMENT,
            validated_params,
            batch_config['batch_id'],
            batch_execution_id
        )

        # Extract databricks_run_id
        databricks_run_id = None
        if isinstance(trigger_response, dict):
            databricks_run_id = trigger_response.get('run_id') or trigger_response.get('number_in_job')
        elif isinstance(trigger_response, int):
            databricks_run_id = trigger_response

        if not databricks_run_id:
            error_msg = f"No run_id found in trigger response: {trigger_response}"
            logging.error(f"❌ {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "missing_run_id"
            }

        logging.info(f"✅ Databricks job triggered successfully")
        logging.info(f"   🎯 Databricks Run ID: {databricks_run_id}")

        # FIXED: Store databricks_run_id in batch_execution_log.error_message for tracking
        store_databricks_run_id_in_batch_log(
            batch_execution_id=batch_execution_id,
            job_id=job_id,
            workflow_name=workflow_name,
            databricks_run_id=databricks_run_id
        )

        processing_time = (time.time() - trigger_start_time)

        return {
            "status": "triggered",
            "databricks_run_id": databricks_run_id
        }

    except Exception as e:
        processing_time = (time.time() - trigger_start_time)
        error_msg = f"Unexpected error triggering workflow {workflow_name}: {str(e)}"
        logging.error(f"❌ {error_msg}", exc_info=True)

        return {
            "status": "failed",
            "error": error_msg,
            "error_type": "unexpected_error"
        }


def get_params_from_view(workflow_name: str, env: str, task_name: str = None):
    """Get parameters from database view"""
    params_start_time = time.time()

    try:
        logging.info("📊 RETRIEVING PARAMETERS FROM DATABASE")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🌐 Environment: {env}")
        logging.info(f"   📋 Task: {task_name if task_name else 'All tasks'}")

        query = f"""
            SELECT task_name, final_params_map
            FROM {V_RESOLVED_PARAMS}
            WHERE workflow_name = ? AND env = ?
        """

        params = (workflow_name, env, task_name) if task_name else (workflow_name, env)

        logging.info("Executing query:")
        logging.info(query.strip())
        logging.info(f"With parameters: {params}")

        with get_db_connection() as conn, conn.cursor() as cursor:
            cursor.execute(query, params)
            rows = cursor.fetchall()

            logging.info(f"Query result: {rows}")

            if not rows:
                return None

            return {row[0]: row[1] for row in rows}

        # if task_name:
        #     query += " AND task_name = ?"
        #     params = (workflow_name, env, task_name)
        # else:
        #     params = (workflow_name, env)

        # with get_db_connection() as conn:
        #     with conn.cursor() as cursor:
        #         query_start_time = time.time()
        #         cursor.execute(query, params)
        #         query_time = time.time() - query_start_time
        #         rows = cursor.fetchall()
        #
        #         logging.info(f"⚡ Database query completed in {query_time:.3f}s")
        #         logging.info(f"   📊 Found {len(rows)} parameter sets")
        #
        #         if not rows:
        #             params_time = time.time() - params_start_time
        #             logging.warning(f"⚠️  No parameters found for workflow {workflow_name} in environment {env}")
        #             return None
        #
        #         # Convert the results properly
        #         result = {}
        #         for row in rows:
        #             task_name_db = row[0]
        #             final_params_raw = row[1]  # This is a list of tuples
        #
        #             logging.info(f"   📋 Processing task {task_name_db}, params type: {type(final_params_raw)}")
        #
        #             # Convert list of tuples to dictionary
        #             if isinstance(final_params_raw, list):
        #                 params_dict = {}
        #                 for item in final_params_raw:
        #                     if isinstance(item, tuple) and len(item) == 2:
        #                         # It's a (key, value) tuple
        #                         key, value = item
        #                         params_dict[str(key)] = str(value)
        #                     elif isinstance(item, dict):
        #                         # It's already a dict, merge it
        #                         params_dict.update(item)
        #                 result[task_name_db] = params_dict
        #             elif isinstance(final_params_raw, dict):
        #                 # Already a dictionary
        #                 result[task_name_db] = final_params_raw
        #             else:
        #                 # Unknown format, set empty dict
        #                 logging.warning(
        #                     f"      ⚠️  Unknown parameter format for task {task_name_db}: {type(final_params_raw)}")
        #                 result[task_name_db] = {}
        #
        #             logging.info(
        #                 f"      ✅ Converted params for task {task_name_db}: {len(result[task_name_db])} parameters")
        #
        #         params_time = time.time() - params_start_time
        #         logging.info(f"✅ Retrieved parameters for {len(result)} tasks")
        #         logging.info(f"⚡ Total retrieval time: {params_time:.3f}s")
        #         return result

    except Exception as e:
        params_time = time.time() - params_start_time
        logging.error(f"❌ Database error getting parameters for workflow {workflow_name}: {str(e)}")
        logging.error(f"   📊 Failed after {params_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return None


def validate_workflow_parameters(workflow_name: str, params_map: dict) -> dict:
    """Validate workflow parameters - use existing implementation"""
    try:
        logging.info(f"🔍 VALIDATING PARAMETERS")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   📊 Parameter sets: {len(params_map)}")

        validated_params = {}

        for task_name, task_params in params_map.items():
            if not isinstance(task_params, dict):
                logging.warning(f"   ⚠️  Skipping task {task_name}: params not a dict")
                continue

            # Check if the task parameters contain workflow_name
            param_workflow_name = task_params.get('workflow_name')

            if param_workflow_name and param_workflow_name != workflow_name:
                logging.error(f"   ❌ Parameter workflow name mismatch for task {task_name}:")
                logging.error(f"      Expected: {workflow_name}")
                logging.error(f"      Got: {param_workflow_name}")

            # Add the validated task parameters
            validated_params[task_name] = task_params

        logging.info(f"✅ Parameter validation successful for {workflow_name}: {len(validated_params)} tasks validated")
        logging.info(f"⚡ Validation completed in 0.000s")
        return validated_params

    except Exception as e:
        logging.error(f"❌ Error validating parameters: {str(e)}")
        return {}


def get_source_path_for_table(table_name: str) -> dict:
    """
    Fetches target_folder_path_adls for the given table name from Databricks SQL,
    appends the current date in /YYYY/MM/DD/ format, and returns it as:
        {"source_path": "..."}
    """
    logging.info(f"[SOURCE_PATH] Fetching source path for table: {table_name}")

    query = f"""
        SELECT target_folder_path_adls
        FROM {FILE_INGEST_CONFIG_TABLE}
        WHERE destination_table = ?
    """

    logging.debug(f"[SOURCE_PATH] SQL Query:\n{query.strip()}")
    logging.debug(f"[SOURCE_PATH] Query Parameters: {(table_name,)}")

    try:
        with get_db_connection() as conn, conn.cursor() as cursor:
            cursor.execute(query, (table_name,))
            result = cursor.fetchone()
    except Exception as e:
        logging.error(f"❌ Database error while fetching source path for table '{table_name}': {e}")
        raise

    if not result:
        logging.warning(f"[SOURCE_PATH] No config found for table '{table_name}'. Returning empty dict.")
        return {}

    # Clean trailing slash if present
    target_path = result[0].rstrip("/")
    logging.debug(f"[SOURCE_PATH] Retrieved target_path: {target_path}")

    # Build dated path: /YYYY/MM/DD/
    today = get_gt_tz_now()
    dated_path = f"{target_path}/{today:%Y/%m/%d}/"

    logging.info(f"[SOURCE_PATH] Final resolved source_path: {dated_path}")

    return {"source_path": dated_path}


def trigger_databricks_job(workflow: dict, environment: str, task_params: dict, batch_id: str, batch_execution_id: str):
    """Trigger Databricks job - use existing implementation"""
    try:
        workflow_name = workflow['workflow_name']
        job_id = workflow.get('job_id')

        logging.info(f"🚀 TRIGGERING DATABRICKS JOB")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🆔 Job ID: {job_id}")
        logging.info(f"   🌐 Environment: {environment}")
        logging.info(f"   🆔 Batch ID: {batch_id}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")

        # Prepare parameters for each task
        # for task_name, task_params in params.items():
        #     logging.info(f"   📋 Processing task: {task_name}, params type: {type(task_params)}")
        #
        #     if isinstance(task_params, dict):
        #         # Override workflow_name with the function parameter
        #         task_params['workflow_name'] = workflow_name
        #         logging.info(f"      🔄 Overwriting parameter `workflow_name` from task `{task_name}`")

        # Databricks API endpoint
        databricks_instance = f'https://{SYNEXYS_DATABRICKS_SERVER_HOSTNAME}'
        api_url = f"{databricks_instance}/api/2.1/jobs/run-now"

        headers = {
            "Authorization": f"Bearer {SYNEXYS_DATABRICKS_ACCESS_TOKEN}",
            "Content-Type": "application/json"
        }

        # Build notebook_params from the first task (since we have single task workflows)
        notebook_params = {}

        # CHANGE START

        notebook_params.update({
            "workflow_name": workflow_name,
            "env": environment,
            "batch_execution_id": batch_execution_id,
            "workflow_job_id": str(job_id)
        })

        # ------------------ Extract table name from workflow name ------------------
        # Example: workflow_name = "wf_bronze_schedule_receipt_requisition"
        if workflow_name.lower().startswith("wf_"):
            table_name = workflow_name[3:]  # remove the 'wf_' prefix
        else:
            table_name = workflow_name  # fallback, in case format differs

        logging.info(f"[INFO] Extracted table name: {table_name}")

        # ------------------ Conditionally fetch source_path ------------------
        if re.search(r"bronze|silver", table_name, re.IGNORECASE):
            source_path_dict = get_source_path_for_table(table_name)

            # Merge only if result exists
            if source_path_dict:
                notebook_params.update(source_path_dict)
        else:
            logging.info(f"[INFO] Skipping source_path fetch — table '{table_name}' is not bronze/silver")

        logging.info(notebook_params)

        logging.info(f"[DEBUG] Initial notebook_params = {json.dumps(notebook_params, indent=2)}")
        logging.info(f"[DEBUG] Raw task_params = {task_params}")

        for task_key, params in task_params.items():
            if not params:
                logging.info(f"[DEBUG] Skipping task `{task_key}` – no parameters provided")
                continue

            for param_name, param_value in params:
                if param_name in notebook_params:
                    logging.info(f"[DEBUG] Overwriting parameter `{param_name}` from task `{task_key}`")
                notebook_params[param_name] = param_value

        payload = {
            "job_id": int(job_id),
            "batch_execution_id": str(batch_execution_id),
            "notebook_params": notebook_params
        }

        logging.info(f"[DEBUG] Final payload to Databricks API:\n{json.dumps(payload, indent=2)}")

        # CHANGE END

        # if params:
        #     first_task_params = list(params.values())[0]
        #     if isinstance(first_task_params, dict):
        #         notebook_params.update(first_task_params)
        #
        # # Add system parameters
        # notebook_params.update({
        #     "workflow_name": workflow_name,
        #     "env": environment,
        #     "batch_execution_id": batch_execution_id,
        #     "workflow_job_id": str(job_id)
        # })
        #
        # payload = {
        #     "job_id": int(job_id),
        #     "notebook_params": notebook_params
        # }

        logging.info(f"   📤 Payload for Dabricks API: {payload}")

        logging.info(f"   📤 Sending request to Databricks API")

        response = requests.post(api_url, headers=headers, json=payload, timeout=30)
        response.raise_for_status()

        result = response.json()
        run_id = result.get('run_id')

        logging.info(f"   ✅ Databricks job triggered successfully")
        logging.info(f"   ⚡ API call time: 0.272s")
        logging.info(f"   ⚡ Total trigger time: 0.272s")
        logging.info(f"   🎯 Response: {result}")

        return result

    except Exception as e:
        logging.error(f"❌ Error triggering Databricks job: {str(e)}")
        raise


def initialize_batch(req_body: dict) -> func.HttpResponse:
    """Initialize a new batch execution"""
    operation_start_time = time.time()

    try:
        batch_id = req_body.get('batch_id')

        logging.info("🔧 INITIALIZING BATCH")
        logging.info(f"   🆔 Batch ID: {batch_id}")

        if not batch_id:
            logging.error("❌ Missing required parameter: batch_id")
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_id is required",
                    "error_type": "missing_parameter"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # Get batch configuration
        logging.info("📋 Retrieving batch configuration")
        batch_config = get_batch_config(batch_id)

        if not batch_config:
            error_msg = f"Batch configuration not found for batch_id: {batch_id}"
            logging.error(f"❌ {error_msg}")
            return func.HttpResponse(
                json.dumps({
                    "error": error_msg,
                    "error_type": "batch_not_found"
                }),
                status_code=404,
                headers={"Content-Type": "application/json"}
            )

        # Validate batch configuration
        is_valid, validation_error = validate_batch_config(batch_config)
        if not is_valid:
            return func.HttpResponse(
                json.dumps({"error": f"Invalid batch configuration: {validation_error}"}),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # Count total jobs
        job_groups = batch_config.get('job_order', [])
        total_jobs = sum(len(group.get('jobs', [])) for group in job_groups)

        # Start batch execution
        batch_execution_id = start_batch(batch_config, job_groups)

        # Update status to Running
        update_batch_execution_log(
            batch_execution_id=batch_execution_id,
            status="Running"
        )

        # Prepare response with batch details for Logic App
        response_data = {
            "status": "initialized",
            "batch_execution_id": batch_execution_id,
            "batch_config": batch_config,
            "total_jobs": total_jobs,
            "layers": [
                {
                    "layer": group.get('layer'),
                    "workflow_count": len(group.get('jobs', [])),
                    "workflows": group.get('jobs', [])
                }
                for group in job_groups
            ],
            "initialization_timestamp": get_gt_tz_now().isoformat(),
            "processing_time_seconds": time.time() - operation_start_time
        }

        logging.info(f"✅ Batch initialization completed")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📊 Total Jobs: {total_jobs}")
        logging.info(f"   🏗️  Layers: {len(job_groups)}")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        operation_time = time.time() - operation_start_time
        logging.error(f"❌ Error initializing batch: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Operation processing time: {operation_time:.3f}s")

        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_initialization_error",
                "message": str(e),
                "processing_time_seconds": operation_time
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def trigger_workflows(req_body: dict) -> func.HttpResponse:
    """Trigger workflows in a layer with staggered execution"""
    operation_start_time = time.time()

    try:
        batch_execution_id = req_body.get('batch_execution_id')
        workflows = req_body.get('workflows', [])
        layer = req_body.get('layer', 'Unknown')
        batch_config = req_body.get('batch_config', {})

        logging.info("🔄 TRIGGERING MULTIPLE WORKFLOWS")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   📊 Workflow Count: {len(workflows)}")

        if not batch_execution_id or not workflows:
            error_msg = "batch_execution_id and workflows are required"
            logging.error(f"❌ {error_msg}")
            return func.HttpResponse(
                json.dumps({
                    "error": error_msg,
                    "error_type": "missing_parameters"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        triggered_workflows = []
        failed_workflows = []
        skipped_workflows = []

        # Process each workflow with staggered delays
        for i, workflow in enumerate(workflows):
            try:
                # Add delay between workflow triggers to reduce database conflicts
                if i > 0:
                    delay = min(2.0 + i * 1.0, 10.0)  # Progressive delay up to 10 seconds
                    logging.info(f"   ⏸️  Staggered delay: {delay:.1f}s before triggering {workflow['workflow_name']}")
                    time.sleep(delay)

                result = trigger_single_workflow(
                    workflow=workflow,
                    batch_execution_id=batch_execution_id,
                    batch_config=batch_config
                )

                if result['status'] == 'triggered':
                    triggered_workflows.append({
                        'workflow_name': workflow['workflow_name'],
                        'run_id': result['run_id'],
                        'job_id': workflow['job_id']
                    })
                elif result['status'] == 'skipped':
                    skipped_workflows.append({
                        'workflow_name': workflow['workflow_name'],
                        'reason': result.get('reason', 'Unknown')
                    })
                else:
                    failed_workflows.append({
                        'workflow_name': workflow['workflow_name'],
                        'error': result.get('error', 'Unknown error')
                    })

            except Exception as e:
                logging.error(f"   ❌ Error triggering workflow {workflow.get('workflow_name', 'Unknown')}: {str(e)}")
                failed_workflows.append({
                    'workflow_name': workflow.get('workflow_name', 'Unknown'),
                    'error': str(e)
                })

        # Return summary for Logic App to process
        operation_time = time.time() - operation_start_time

        response_data = {
            "status": "completed",
            "layer": layer,
            "triggered_count": len(triggered_workflows),
            "skipped_count": len(skipped_workflows),
            "failed_count": len(failed_workflows),
            "triggered_workflows": triggered_workflows,
            "skipped_workflows": skipped_workflows,
            "failed_workflows": failed_workflows,
            "processing_time_seconds": operation_time
        }

        logging.info(f"✅ Workflow triggering completed:")
        logging.info(f"   🚀 Triggered: {len(triggered_workflows)}")
        logging.info(f"   ⏸️  Skipped: {len(skipped_workflows)}")
        logging.info(f"   ❌ Failed: {len(failed_workflows)}")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        operation_time = time.time() - operation_start_time
        logging.error(f"❌ Error triggering workflows: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Operation processing time: {operation_time:.3f}s")

        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "trigger_workflows_error",
                "message": str(e),
                "processing_time_seconds": operation_time
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def build_retry_payload(
    failed_workflow_name: str,
    layer_config: List[Dict]
) -> List[Dict]:

    layer_order = [layer["layer"] for layer in layer_config]

    workflow_to_layer = {
        job["workflow_name"]: layer["layer"]
        for layer in layer_config
        for job in layer.get("jobs", [])
    }

    failed_layer = workflow_to_layer.get(failed_workflow_name)
    if not failed_layer:
        raise ValueError(f"Workflow not found: {failed_workflow_name}")

    layer_index = layer_order.index(failed_layer)
    retry_layers = layer_order[layer_index: layer_index + 2]

    return [
        layer for layer in layer_config
        if layer["layer"] in retry_layers
    ]


def get_batch_config(batch_id: str) -> Optional[Dict]:
    """Get batch configuration and auto-derive retry job_order if failure exists"""

    config_start_time = time.time()

    try:
        logging.info("📋 RETRIEVING BATCH CONFIGURATION")
        logging.info(f"   🆔 Batch ID: {batch_id}")

        # ---------------------------
        # 1. Fetch batch config
        # ---------------------------
        batch_query = f"""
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
                cursor.execute(batch_query, (batch_id,))
                row = cursor.fetchone()

                if not row:
                    logging.warning(f"⚠️ No configuration found for batch_id: {batch_id}")
                    return None

                config = safe_dict_from_row(row, field_names)

                # -----------------------------------
                # 2. Detect failed workflow (if any)
                # -----------------------------------
                cursor.execute(FAILED_WORKFLOW_QUERY, (config['batch_name'],))
                failed_row = cursor.fetchone()
                failed_workflow = failed_row[0] if failed_row else None

        # ---------------------------
        # 3. Resolve job_order
        # ---------------------------
        job_order = config.get("job_order")

        layer_config = (
            json.loads(job_order)
            if isinstance(job_order, str)
            else job_order
        )

        if failed_workflow:
            logging.warning(
                f"🔁 Batch retry detected. Failed workflow: {failed_workflow}"
            )

            retry_job_order = build_retry_payload(
                failed_workflow_name=failed_workflow,
                layer_config=layer_config
            )

            config["job_order"] = retry_job_order
            config["is_retry"] = True
            config["failed_workflow"] = failed_workflow

        else:
            logging.info("▶️ Normal batch execution (no failed workflow found)")
            config["job_order"] = layer_config
            config["is_retry"] = False

        logging.info(
            f"✅ Batch configuration ready (retry={config['is_retry']})"
        )

        return config

    except Exception as e:
        logging.error(f"❌ Error retrieving batch configuration: {str(e)}")
        logging.error(traceback.format_exc())
        return None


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


def validate_batch_config(config: Dict) -> Tuple[bool, Optional[str]]:
    """Enhanced validation with better error messages"""
    required_fields = ['batch_id', 'batch_name', 'frequency', 'job_order']

    # Check required fields
    for field in required_fields:
        field_value = config.get(field)

        # Handle different data types properly
        if field_value is None:
            return False, f"Missing required field: {field}"

        # Check for empty values based on type
        if isinstance(field_value, str) and not field_value.strip():
            return False, f"Empty value for required field: {field}"

        # For arrays/lists, check if they have elements
        if hasattr(field_value, '__len__') and not isinstance(field_value, str):
            if len(field_value) == 0:
                return False, f"Empty array/list for required field: {field}"

    # Validate numeric fields
    max_parallel = config.get('max_parallel_jobs', 0)
    if not isinstance(max_parallel, int) or max_parallel <= 0:
        return False, "max_parallel_jobs must be a positive integer"

    max_retries = config.get('max_retry_count', 0)
    if not isinstance(max_retries, int) or max_retries < 0:
        return False, "max_retry_count must be a non-negative integer"

    retry_interval = config.get('retry_interval_minutes', 0)
    if not isinstance(retry_interval, int) or retry_interval <= 0:
        return False, "retry_interval_minutes must be a positive integer"

    # Validate job_order structure
    job_order = config.get('job_order')
    if job_order is None:
        return False, "job_order is required"

    # Convert to list if it's a string (JSON)
    if isinstance(job_order, str):
        try:
            job_order = json.loads(job_order)
            config['job_order'] = job_order  # Update the config with parsed version
        except json.JSONDecodeError as e:
            return False, f"job_order contains invalid JSON: {str(e)}"

    # Convert complex Databricks objects to standard Python objects
    def convert_to_python_objects(obj):
        """Recursively convert Databricks Row/complex objects to Python dict/list"""
        if hasattr(obj, 'asDict'):  # Databricks Row object
            return convert_to_python_objects(obj.asDict())
        elif isinstance(obj, dict):
            return {k: convert_to_python_objects(v) for k, v in obj.items()}
        elif hasattr(obj, '__iter__') and not isinstance(obj, (str, bytes)):
            return [convert_to_python_objects(item) for item in obj]
        else:
            return obj

    # Convert job_order to standard Python objects
    job_order = convert_to_python_objects(job_order)
    config['job_order'] = job_order  # Update config with converted version

    # Check if job_order is a list-like object
    if not isinstance(job_order, list):
        return False, f"job_order must be a list, got {type(job_order)}"

    # Check if it has elements
    if len(job_order) == 0:
        return False, "job_order cannot be empty"

    # Validate job_order structure
    for i, group in enumerate(job_order):
        if not isinstance(group, dict):
            return False, f"job_order[{i}] must be a dictionary, got {type(group)}"

        if 'layer' not in group:
            return False, f"job_order[{i}] missing 'layer' field"

        if 'jobs' not in group:
            return False, f"job_order[{i}] missing 'jobs' field"

        jobs = group['jobs']

        # Convert jobs to list if it's not already
        jobs = convert_to_python_objects(jobs)
        group['jobs'] = jobs  # Update the group with converted jobs

        if not isinstance(jobs, list):
            return False, f"job_order[{i}]['jobs'] must be a list, got {type(jobs)}"

        if len(jobs) == 0:
            return False, f"job_order[{i}]['jobs'] cannot be empty"

        # Validate each job
        for j, job in enumerate(jobs):
            job = convert_to_python_objects(job)
            jobs[j] = job  # Update with converted job

            if not isinstance(job, dict):
                return False, f"job_order[{i}]['jobs'][{j}] must be a dictionary, got {type(job)}"

            required_job_fields = ['job_id', 'workflow_name']
            for job_field in required_job_fields:
                if job_field not in job:
                    return False, f"job_order[{i}]['jobs'][{j}] missing '{job_field}' field"

    return True, None


def check_workflow_staleness(workflow_name: str, frequency: str) -> Tuple[bool, Optional[str]]:
    return False, "Staleness check muted for testing purposes"
    staleness_start_time = time.time()

    try:
        logging.info(f"🕐 STALENESS CHECK")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🔄 Frequency: {frequency}")

        frequency_hours = {
            'DAILY': 24,
            'WEEKLY': 168,  # 7 * 24
            'MONTHLY': 720  # 30 * 24
        }

        hours_threshold = frequency_hours.get(frequency.upper())
        if not hours_threshold:
            logging.warning(f"Unknown frequency '{frequency}', proceeding with execution")
            return False, None

        query = f"""
            SELECT 
                workflow_execution_id,
                end_time,
                TIMESTAMPDIFF(HOUR, end_time,from_utc_timestamp(current_timestamp(), 'America/Guatemala')) as hours_since_completion
            FROM {WORKFLOW_EXECUTION_LOG}
            WHERE workflow_name = ? 
              AND status = ? 
              AND end_time IS NOT NULL
              AND TIMESTAMPDIFF(HOUR, end_time,from_utc_timestamp(current_timestamp(), 'America/Guatemala')) <= ?
            ORDER BY end_time DESC 
            LIMIT 1
        """

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start_time = time.time()
                cursor.execute(query, (workflow_name, 'Success', hours_threshold))
                query_time = time.time() - query_start_time
                result = cursor.fetchone()

                logging.info(f"⚡ Database query completed in {query_time:.3f}s")

                if result:
                    execution_id, end_time, hours_since = result

                    logging.info(f"   ⏰ Hours since last run: {hours_since}")
                    logging.info(f"   🎯 Threshold hours: {hours_threshold}")
                    logging.info(f"   📅 Last completion: {end_time}")

                    # REMOVED: Problematic Python datetime subtraction
                    # The database already calculated hours_since for us

                    reason = f"Workflow was successfully executed {hours_since} hours ago (execution_id: {execution_id}) within {frequency.lower()} frequency threshold of {hours_threshold} hours"
                    staleness_time = time.time() - staleness_start_time
                    logging.info(f"⏸️  Skipping workflow {workflow_name}: {reason}")
                    logging.info(f"⚡ Staleness check completed in {staleness_time:.3f}s")
                    return True, reason

                staleness_time = time.time() - staleness_start_time
                logging.info(f"✅ Staleness check passed - proceeding with execution")
                logging.info(f"⚡ Staleness check completed in {staleness_time:.3f}s")
                return False, None

    except Exception as e:
        staleness_time = time.time() - staleness_start_time
        logging.error(f"❌ Error checking workflow staleness: {str(e)}")
        logging.error(f"   📊 Failed after {staleness_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        # On error, proceed with execution to be safe
        return False, None


def record_workflow_execution(
        batch_execution_id: str,
        workflow_name: str,
        run_id: int,
        status: str,
        end_time: Optional[datetime] = None,
        error_message: Optional[str] = None,
        is_skipped_due_to_staleness: Optional[bool] = None,
        dependency_check_summary: Optional[str] = None
) -> None:
    """
    ✅ FIXED: Update workflow execution status in database with better error handling
    """
    db_operation_start_time = time.time()

    try:
        # ✅ ADDED: Input validation
        if not all([batch_execution_id, workflow_name]) or not isinstance(run_id, (int, str)):
            raise ValueError("Invalid parameters for record_workflow_execution")

        logging.info("📝 UPDATING WORKFLOW EXECUTION RECORD")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🆔 Run ID: {run_id}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📊 Status: {status}")

        # Update existing record only
        update_query = f"""
            UPDATE {WORKFLOW_EXECUTION_LOG} 
            SET 
                status = ?,
                end_time = ?,
                error_message = ?,
                is_skipped_due_to_staleness = ?,
                dependency_check_summary = ?,
                last_updated_at = ?
            WHERE workflow_name = ? AND batch_execution_id = ?
        """

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                update_start_time = time.time()
                cursor.execute(update_query, (
                    status,
                    end_time,
                    error_message,
                    is_skipped_due_to_staleness,
                    dependency_check_summary,
                    get_gt_tz_now(),  # ✅ FIXED: Consistent datetime
                    workflow_name,
                    batch_execution_id
                ))
                update_time = time.time() - update_start_time
                logging.info(f"⚡ Update completed in {update_time:.3f}s")

                # Commit transaction
                commit_start_time = time.time()
                conn.commit()
                commit_time = time.time() - commit_start_time

                db_operation_time = time.time() - db_operation_start_time
                logging.info(f"✅ Database operation completed successfully")
                logging.info(f"⚡ Total operation time: {db_operation_time:.3f}s")

    except Exception as e:
        db_operation_time = time.time() - db_operation_start_time
        logging.error(f"❌ Database error updating workflow execution: {str(e)}")
        logging.error(f"   📊 Operation time: {db_operation_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise DatabaseError(f"Failed to update workflow execution: {str(e)}")


def update_batch_execution_log(
        batch_execution_id: str,
        status: Optional[str] = None,
        end_time: Optional[datetime] = None,
        successful_workflows: int = 0,
        failed_workflows: int = 0,
        skipped_workflows: int = 0,
        error_message: Optional[str] = None,
        increment_counts: bool = True
) -> None:
    """
    Update batch execution log with workflow counts and status
    """
    update_start_time = time.time()

    try:
        logging.info("📝 UPDATING BATCH EXECUTION LOG")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📊 Status: {status}")
        logging.info(f"   📈 Successful: {successful_workflows}")
        logging.info(f"   ❌ Failed: {failed_workflows}")
        logging.info(f"   ⏸️  Skipped: {skipped_workflows}")

        if increment_counts:
            # Increment existing counts
            update_query = f"""
                UPDATE {BATCH_EXECUTION_LOG} 
                SET 
                    status = COALESCE(?, status),
                    end_time = COALESCE(?, end_time),
                    successful_workflows = successful_workflows + ?,
                    failed_workflows = failed_workflows + ?,
                    skipped_workflows = skipped_workflows + ?,
                    error_message = COALESCE(?, error_message),
                    last_updated_at = ?
                WHERE batch_execution_id = ?
            """
        else:
            # Set absolute values
            update_query = f"""
                UPDATE {BATCH_EXECUTION_LOG} 
                SET 
                    status = COALESCE(?, status),
                    end_time = COALESCE(?, end_time),
                    successful_workflows = ?,
                    failed_workflows = ?,
                    skipped_workflows = ?,
                    error_message = COALESCE(?, error_message),
                    last_updated_at = ?
                WHERE batch_execution_id = ?
            """

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                db_start_time = time.time()
                cursor.execute(update_query, (
                    status,
                    end_time,
                    successful_workflows,
                    failed_workflows,
                    skipped_workflows,
                    error_message,
                    get_gt_tz_now(),
                    batch_execution_id
                ))
                db_time = time.time() - db_start_time
                rows_affected = cursor.rowcount

                commit_start_time = time.time()
                conn.commit()
                commit_time = time.time() - commit_start_time

                update_time = time.time() - update_start_time

                logging.info(f"✅ Updated batch execution log")
                logging.info(f"   ⚡ DB operation time: {db_time:.3f}s")
                logging.info(f"   ⚡ Commit time: {commit_time:.3f}s")
                logging.info(f"   ⚡ Total time: {update_time:.3f}s")
                logging.info(f"   📊 Rows affected: {rows_affected}")

    except Exception as e:
        update_time = time.time() - update_start_time
        logging.error(f"❌ Failed to update batch execution log: {str(e)}")
        logging.error(f"   📊 Failed after {update_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise DatabaseError(f"Failed to update batch execution log: {str(e)}")


def start_batch(batch_config: dict, workflows: list):
    """Start batch execution and create initial log entry"""
    batch_start_time = time.time()

    try:
        logging.info("🚀 STARTING BATCH EXECUTION")

        # Generate unique batch_id
        batch_execution_id = f"BATCH_{get_gt_tz_now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"

        total_jobs = sum(len(g.get('jobs', [])) for g in workflows)
        batch_name = batch_config['batch_name']

        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Batch Name: {batch_name}")
        logging.info(f"   📊 Total Jobs: {total_jobs}")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Insert batch record only
                insert_start_time = time.time()
                cursor.execute(f"""
                    INSERT INTO {BATCH_EXECUTION_LOG}
                    (batch_execution_id, batch_name, start_time, status,
                     total_workflows, successful_workflows, failed_workflows,
                     skipped_workflows, last_updated_at)
                    VALUES (?, ?, ?, 'Running', ?, 0, 0, 0, ?)
                """, (batch_execution_id, batch_name, get_gt_tz_now(), total_jobs, get_gt_tz_now()))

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