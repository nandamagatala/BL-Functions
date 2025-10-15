import azure.functions as func
import logging
import json
import requests
from datetime import datetime
from typing import List, Dict, Any, Optional
from enum import Enum
import databricks.sql as sql
import time
import traceback

# Constants
ENVIRONMENT = 'dev'
SYNEXYS_DATABRICKS_SERVER_HOSTNAME = 'adb-2702793180102599.19.azuredatabricks.net'
SYNEXYS_DATABRICKS_ACCESS_TOKEN = 'dapiaab2025d5b525ac13cbe25448bb2c03b-3'
SYNEXYS_DATABRICKS_HTTP_PATH = '/sql/1.0/warehouses/87c4789c76dbf319'
SYNEXYS_JOB_RUN_HTTP_PATH = '/api/2.1/jobs/runs/get'

class WorkflowStatus(Enum):
    RUNNING = 'Running'
    SUCCESS = 'Success'
    FAILED = 'Failed'
    TERMINATED = 'Terminated'
    SKIPPED = 'Skipped'

def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    Enhanced Workflow Monitor with comprehensive logging and proper ID handling
    """
    request_start_time = time.time()
    
    try:
        # 🔍 LOG: Request initialization
        logging.info("=" * 80)
        logging.info("🚀 WORKFLOW MONITOR - REQUEST STARTED")
        logging.info(f"📅 Request timestamp: {datetime.now().isoformat()}")
        logging.info(f"🌐 Environment: {ENVIRONMENT}")
        
        req_body = req.get_json()
        
        # 🔍 LOG: Request body analysis
        logging.info(f"📋 Request body received:")
        for key, value in req_body.items():
            value_type = type(value).__name__
            value_preview = str(value)[:100] + "..." if len(str(value)) > 100 else str(value)
            logging.info(f"   📌 {key} ({value_type}): {value_preview}")
        
        # Support both single workflow monitoring and batch monitoring
        action = req_body.get('action', 'monitor_batch')
        
        logging.info(f"🎯 Action requested: {action}")
        
        if action == 'monitor_single_workflow':
            return monitor_single_workflow_endpoint(req_body)
        elif action == 'monitor_batch' or not action:
            return monitor_batch_workflows(req_body)
        else:
            logging.error(f"❌ Invalid action requested: {action}")
            return func.HttpResponse(
                json.dumps({
                    "error": "Invalid action",
                    "valid_actions": ["monitor_batch", "monitor_single_workflow"],
                    "received_action": action
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

    except ValueError as ve:
        logging.error(f"❌ Request validation error: {str(ve)}")
        logging.error(f"📊 Request processing time: {time.time() - request_start_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "validation_error",
                "message": str(ve),
                "should_continue_monitoring": False
            }),
            status_code=400,
            headers={"Content-Type": "application/json"}
        )
    except Exception as e:
        logging.error(f"❌ Unexpected error in WorkflowMonitor: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Request processing time: {time.time() - request_start_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "internal_error",
                "message": "An internal error occurred during monitoring",
                "should_continue_monitoring": False
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def monitor_batch_workflows(req_body: dict) -> func.HttpResponse:
    """
    🔧 FIXED: Enhanced batch workflow monitoring with proper ID handling
    KEY ARCHITECTURE:
    - workflow_execution_id (UUID) = Database logging only
    - databricks_run_id (int) = Databricks API calls only
    """
    batch_start_time = time.time()
    
    try:
        batch_execution_id = req_body.get('batch_execution_id')
        layer = req_body.get('layer')
        layer_index = req_body.get('layer_index', 0)
        
        # 🔍 LOG: Batch monitoring parameters
        logging.info("-" * 60)
        logging.info("🔄 BATCH WORKFLOW MONITORING STARTED")
        logging.info(f"🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"🏷️  Layer: {layer}")
        logging.info(f"🔢 Layer Index: {layer_index}")
        
        if not batch_execution_id:
            logging.error("❌ Missing required parameter: batch_execution_id")
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_execution_id is required",
                    "error_type": "missing_parameter",
                    "should_continue_monitoring": False
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # 🔧 FIXED: Get workflows with their databricks_run_ids from request or database
        # Note: Since databricks_run_id is not stored in database, we need to get it from the request
        # For batch monitoring, we'll get running workflows and their IDs from the request payload
        running_workflows = get_running_workflows_for_batch_with_run_ids(req_body, batch_execution_id, layer)
        
        db_query_time = time.time() - batch_start_time
        
        # 🔍 LOG: Database query results
        logging.info(f"🗄️  Workflow data retrieved in {db_query_time:.3f}s")
        logging.info(f"📊 Found {len(running_workflows)} workflows to monitor")
        
        if not running_workflows:
            logging.info("⚠️  No running workflows found - checking layer completion status")
            
            # Check if the layer/batch is actually complete
            layer_status = check_layer_completion_status(batch_execution_id, layer)
            
            logging.info(f"📋 Layer completion status: {layer_status}")
            
            return func.HttpResponse(
                json.dumps({
                    "status": "no_workflows_running",
                    "batch_execution_id": batch_execution_id,
                    "layer": layer,
                    "layer_index": layer_index,
                    "layer_complete": True,
                    "layer_success": layer_status.get('layer_success', True),
                    "completion_summary": layer_status,
                    "total_workflows": 0,
                    "completed_count": 0,
                    "failed_count": 0,
                    "running_count": 0,
                    "should_continue_monitoring": False,
                    "next_action": "proceed_to_next_layer"
                }),
                status_code=200,
                headers={"Content-Type": "application/json"}
            )

        # 🔍 LOG: Detailed workflow information
        logging.info("📋 WORKFLOWS TO MONITOR:")
        for i, workflow_info in enumerate(running_workflows, 1):
            logging.info(f"   🔄 Workflow {i}/{len(running_workflows)}:")
            for key, value in workflow_info.items():
                value_type = type(value).__name__
                logging.info(f"      📌 {key} ({value_type}): {value}")

        workflow_statuses = []
        completed_count = 0
        failed_count = 0
        running_count = 0
        retry_scheduled_count = 0

        # Monitor each workflow
        for workflow_index, workflow_info in enumerate(running_workflows, 1):
            workflow_start_time = time.time()
            
            # 🔧 FIXED: Proper ID extraction
            workflow_execution_id = workflow_info.get('workflow_execution_id')  # UUID for database
            workflow_name = workflow_info.get('workflow_name')
            databricks_run_id = workflow_info.get('databricks_run_id')  # Integer for API
            
            # 🔍 LOG: Individual workflow monitoring start
            logging.info(f"🔍 MONITORING WORKFLOW {workflow_index}/{len(running_workflows)}")
            logging.info(f"   📝 Name: {workflow_name}")
            logging.info(f"   🆔 Execution ID (UUID): {workflow_execution_id}")
            logging.info(f"   🎯 Databricks Run ID (int): {databricks_run_id}")

            # If workflow_execution_id is missing, try to retrieve it from the database
            if not workflow_execution_id:
                logging.warning(f"⚠️  Missing workflow_execution_id for workflow {workflow_name}, attempting to retrieve from DB")
                workflow_execution_id = get_workflow_execution_id(batch_execution_id, workflow_name)
                logging.info(f"   🆔 Retrieved Execution ID (UUID): {workflow_execution_id}")

            
            # 🔧 FIXED: Validation of required IDs
            if not workflow_execution_id:
                logging.error(f"❌ Missing workflow_execution_id for workflow {workflow_name}")
                workflow_statuses.append({
                    'workflow_name': workflow_name,
                    'workflow_execution_id': None,
                    'databricks_run_id': databricks_run_id,
                    'status': 'MISSING_EXECUTION_ID',
                    'is_complete': True,
                    'success': False,
                    'error': 'Missing workflow_execution_id',
                    'last_checked': datetime.now().isoformat()
                })
                failed_count += 1
                continue
            
            if not databricks_run_id:
                logging.error(f"❌ Missing databricks_run_id for workflow {workflow_name}")
                workflow_statuses.append({
                    'workflow_name': workflow_name,
                    'workflow_execution_id': workflow_execution_id,
                    'databricks_run_id': None,
                    'status': 'MISSING_DATABRICKS_RUN_ID',
                    'is_complete': True,
                    'success': False,
                    'error': 'Missing databricks_run_id',
                    'last_checked': datetime.now().isoformat()
                })
                failed_count += 1
                continue

            # 🔧 FIXED: Validate databricks_run_id is integer
            try:
                databricks_run_id = int(databricks_run_id)
                logging.info(f"   ✅ Databricks Run ID validated: {databricks_run_id}")
            except (ValueError, TypeError) as e:
                logging.error(f"❌ Invalid databricks_run_id for workflow {workflow_name}: {e}")
                workflow_statuses.append({
                    'workflow_name': workflow_name,
                    'workflow_execution_id': workflow_execution_id,
                    'databricks_run_id': databricks_run_id,
                    'status': 'INVALID_DATABRICKS_RUN_ID',
                    'is_complete': True,
                    'success': False,
                    'error': f'Invalid databricks_run_id: {databricks_run_id}',
                    'last_checked': datetime.now().isoformat()
                })
                failed_count += 1
                continue

            try:
                # 🔍 LOG: Status check start
                logging.info(f"🔄 Checking status for Databricks run_id: {databricks_run_id}")
                
                status_check_start = time.time()
                status_result = check_single_workflow_status(
                    workflow_name=workflow_name,
                    workflow_execution_id=workflow_execution_id,  # UUID for database
                    databricks_run_id=databricks_run_id,  # Integer for API
                    batch_execution_id=batch_execution_id
                )
                status_check_time = time.time() - status_check_start
                
                # 🔍 LOG: Status check results
                logging.info(f"✅ Status check completed in {status_check_time:.3f}s")
                logging.info(f"📋 Status result:")
                for key, value in status_result.items():
                    logging.info(f"   📌 {key}: {value}")

                workflow_status_info = {
                    'workflow_name': workflow_name,
                    'workflow_execution_id': workflow_execution_id,
                    'databricks_run_id': databricks_run_id,
                    'status': status_result['status'],
                    'is_complete': status_result['is_complete'],
                    'success': status_result.get('success', False),
                    'last_checked': datetime.now().isoformat()
                }

                # Add error information if available
                if 'error_message' in status_result:
                    workflow_status_info['error_message'] = status_result['error_message']
                if 'databricks_error_code' in status_result:
                    workflow_status_info['databricks_error_code'] = status_result['databricks_error_code']
                if 'is_retriable' in status_result:
                    workflow_status_info['is_retriable'] = status_result['is_retriable']

                workflow_statuses.append(workflow_status_info)

                # Count workflow states
                if status_result['is_complete']:
                    if status_result.get('success', False):
                        completed_count += 1
                        logging.info(f"✅ Workflow {workflow_name} completed successfully")
                    else:
                        failed_count += 1
                        logging.error(f"❌ Workflow {workflow_name} failed")
                        # Check if retry was scheduled
                        if status_result.get('retry_scheduled', False):
                            retry_scheduled_count += 1
                            logging.info(f"🔄 Retry scheduled for workflow {workflow_name}")
                else:
                    running_count += 1
                    logging.info(f"🔄 Workflow {workflow_name} still running")

            except Exception as e:
                workflow_processing_time = time.time() - workflow_start_time
                
                logging.error(f"❌ Error monitoring workflow {workflow_name}: {str(e)}")
                logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
                logging.error(f"📊 Workflow processing time: {workflow_processing_time:.3f}s")
                
                workflow_statuses.append({
                    'workflow_name': workflow_name,
                    'workflow_execution_id': workflow_execution_id,
                    'databricks_run_id': databricks_run_id,
                    'status': 'MONITORING_ERROR',
                    'is_complete': True,
                    'success': False,
                    'error': str(e),
                    'last_checked': datetime.now().isoformat()
                })
                failed_count += 1

            workflow_processing_time = time.time() - workflow_start_time
            logging.info(f"📊 Workflow {workflow_name} processing time: {workflow_processing_time:.3f}s")

        # Determine if layer is complete and if monitoring should continue
        layer_complete = running_count == 0
        layer_success = failed_count == 0 and layer_complete
        should_continue_monitoring = running_count > 0

        # 🔍 LOG: Monitoring summary
        logging.info("-" * 60)
        logging.info("📊 BATCH MONITORING SUMMARY:")
        logging.info(f"   📈 Total workflows: {len(running_workflows)}")
        logging.info(f"   ✅ Completed: {completed_count}")
        logging.info(f"   ❌ Failed: {failed_count}")
        logging.info(f"   🔄 Running: {running_count}")
        logging.info(f"   🔁 Retry scheduled: {retry_scheduled_count}")
        logging.info(f"   🏁 Layer complete: {layer_complete}")
        logging.info(f"   🎯 Layer success: {layer_success}")
        logging.info(f"   ⏭️  Continue monitoring: {should_continue_monitoring}")

        # Enhanced response with comprehensive monitoring metadata
        response_data = {
            "status": "monitoring_complete",
            "batch_execution_id": batch_execution_id,
            "layer": layer,
            "layer_index": layer_index,
            "layer_complete": layer_complete,
            "layer_success": layer_success,
            "should_continue_monitoring": should_continue_monitoring,
            "monitoring_summary": {
                "total_workflows": len(running_workflows),
                "completed_count": completed_count,
                "failed_count": failed_count,
                "running_count": running_count,
                "retry_scheduled_count": retry_scheduled_count,
                "success_rate": completed_count / len(running_workflows) if running_workflows else 0,
                "monitoring_timestamp": datetime.now().isoformat()
            },
            "workflow_statuses": workflow_statuses,
            "next_action": "proceed_to_next_layer" if layer_complete else "continue_monitoring"
        }

        # Update batch execution log with current status
        try:
            update_start = time.time()
            update_batch_monitoring_status(
                batch_execution_id=batch_execution_id,
                layer=layer,
                completed_count=completed_count,
                failed_count=failed_count,
                running_count=running_count
            )
            update_time = time.time() - update_start
            logging.info(f"📝 Batch status update completed in {update_time:.3f}s")
        except Exception as e:
            logging.error(f"❌ Failed to update batch monitoring status: {str(e)}")

        batch_processing_time = time.time() - batch_start_time
        logging.info(f"📊 Total batch processing time: {batch_processing_time:.3f}s")
        logging.info("🏁 BATCH WORKFLOW MONITORING COMPLETED")
        logging.info("=" * 80)

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        batch_processing_time = time.time() - batch_start_time
        logging.error(f"❌ Error in batch workflow monitoring: {str(e)}")
        logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
        logging.error(f"📊 Batch processing time: {batch_processing_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_monitoring_error",
                "message": str(e),
                "batch_execution_id": req_body.get('batch_execution_id', 'Unknown'),
                "layer": req_body.get('layer', 'Unknown'),
                "should_continue_monitoring": False
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def get_workflow_execution_id(batch_execution_id, workflow_name) -> str:
    try:
        logging.info(f"📋 RETRIEVING WORKFLOW EXECUTION ID")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📝 Workflow Name: {workflow_name}")

        query = """
            SELECT 
                workflow_execution_id
            FROM beliv_prd.synexis.workflow_execution_log
            WHERE batch_execution_id = ? AND workflow_name = ?
        """
        

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start_time = time.time()
                cursor.execute(query, (batch_execution_id, workflow_name))
                query_time = time.time() - query_start_time
                row = cursor.fetchone()

                logging.info(f"⚡ Database query completed in {query_time:.3f}s")
                
                if not row:
                    logging.warning(f"⚠️  No workflow execution found for batch_execution_id: {batch_execution_id}, workflow_name: {workflow_name}")
                    return None
                
                workflow_execution_id = row[0]
                return workflow_execution_id
                
    except Exception as e:
        logging.error(f"❌ Error retrieving batch configuration: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return None



def monitor_single_workflow_endpoint(req_body: dict) -> func.HttpResponse:
    """
    🔧 FIXED: Monitor a single workflow with proper ID handling
    """
    try:
        logging.info("-" * 60)
        logging.info("🔍 SINGLE WORKFLOW MONITORING STARTED")
        
        workflow_name = req_body.get('workflow_name')
        workflow_execution_id = req_body.get('workflow_execution_id')  # UUID for database
        databricks_run_id = req_body.get('databricks_run_id')  # Integer for API
        batch_execution_id = req_body.get('batch_execution_id')
        
        # 🔍 LOG: Parameters
        logging.info(f"📝 Workflow name: {workflow_name}")
        logging.info(f"🆔 Workflow execution ID (UUID): {workflow_execution_id}")
        logging.info(f"🎯 Databricks run ID (int): {databricks_run_id}")
        logging.info(f"📦 Batch execution ID: {batch_execution_id}")
        
        if not all([workflow_name, workflow_execution_id, databricks_run_id, batch_execution_id]):
            logging.error("❌ Missing required parameters")
            return func.HttpResponse(
                json.dumps({
                    "error": "workflow_name, workflow_execution_id, databricks_run_id, and batch_execution_id are required",
                    "error_type": "missing_parameters"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # Handle databricks_run_id validation
        try:
            databricks_run_id = int(databricks_run_id)
            logging.info(f"✅ Databricks run ID validated as integer: {databricks_run_id}")
        except (ValueError, TypeError) as e:
            logging.error(f"❌ Cannot convert databricks_run_id to integer: {e}")
            return func.HttpResponse(
                json.dumps({
                    "error": f"Invalid databricks_run_id: {databricks_run_id}",
                    "error_type": "invalid_parameter"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        status_result = check_single_workflow_status(
            workflow_name=workflow_name,
            workflow_execution_id=workflow_execution_id,  # UUID for database
            databricks_run_id=databricks_run_id,  # Integer for API
            batch_execution_id=batch_execution_id
        )

        logging.info("🏁 SINGLE WORKFLOW MONITORING COMPLETED")
        
        return func.HttpResponse(
            json.dumps({
                "status": "monitoring_complete",
                "workflow_name": workflow_name,
                "workflow_execution_id": workflow_execution_id,
                "databricks_run_id": databricks_run_id,
                "batch_execution_id": batch_execution_id,
                "workflow_status": status_result,
                "monitoring_timestamp": datetime.now().isoformat()
            }),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"❌ Error monitoring single workflow: {str(e)}")
        logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "single_workflow_monitoring_error",
                "message": str(e)
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def get_running_workflows_for_batch_with_run_ids(req_body: dict, batch_execution_id: str, layer: str = None) -> List[Dict]:
    """
    🔧 FIXED: Get running workflows with databricks_run_ids from request
    Since databricks_run_id is not stored in database, we need to get it from the request payload
    """
    try:
        logging.info("🗄️  GETTING WORKFLOWS FOR BATCH")
        logging.info(f"   🆔 Batch ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")

        # 🔧 NEW: Check if workflows with run_ids are provided in request
        workflows_with_run_ids = req_body.get('workflows', [])
        
        if workflows_with_run_ids:
            logging.info(f"   📋 Found {len(workflows_with_run_ids)} workflows in request payload")
            
            # Process workflows from request payload
            processed_workflows = []
            for i, workflow_info in enumerate(workflows_with_run_ids, 1):
                logging.info(f"   🔍 Processing workflow {i}/{len(workflows_with_run_ids)}:")
                for key, value in workflow_info.items():
                    logging.info(f"      📌 {key}: {value}")
                
                # Ensure required fields are present
                if 'workflow_execution_id' in workflow_info and 'databricks_run_id' in workflow_info:
                    processed_workflows.append(workflow_info)
                else:
                    logging.warning(f"   ⚠️  Skipping workflow due to missing required fields")
            
            logging.info(f"   ✅ Successfully processed {len(processed_workflows)} workflows from request")
            return processed_workflows
        
        # 🔧 FALLBACK: Get running workflows from database (without databricks_run_id)
        logging.info("   📋 No workflows in request payload - querying database for running workflows")
        
        base_query = """
            SELECT 
                workflow_execution_id,
                workflow_name,
                start_time,
                status,
                last_updated_at
            FROM beliv_prd.synexis.workflow_execution_log 
            WHERE batch_execution_id = ? 
              AND status = 'Running'
              AND start_time IS NOT NULL
            ORDER BY start_time ASC
            LIMIT 100
        """
        
        params = [batch_execution_id]
        
        connection_timeout = 30
        logging.info(f"   🔗 Establishing DB connection (timeout: {connection_timeout}s)")
        
        with get_db_connection_with_timeout(connection_timeout) as conn:
            with conn.cursor() as cursor:
                query_start = time.time()
                cursor.execute(base_query, params)
                rows = cursor.fetchall()
                query_time = time.time() - query_start
                
                logging.info(f"   ⚡ Query executed in {query_time:.3f}s")
                logging.info(f"   📊 Returned {len(rows)} rows")
                
                workflows = []
                for row_index, row in enumerate(rows, 1):
                    # 🔍 LOG: Raw database row data
                    logging.info(f"   🔍 Row {row_index}/{len(rows)} raw data:")
                    for col_index, value in enumerate(row):
                        col_name = ['workflow_execution_id', 'workflow_name', 'start_time', 'status', 'last_updated_at'][col_index]
                        value_type = type(value).__name__
                        logging.info(f"      📌 {col_name} ({value_type}): {value}")
                    
                    workflow_data = {
                        'workflow_execution_id': row[0],
                        'workflow_name': row[1],
                        'start_time': row[2],
                        'status': row[3],
                        'last_updated_at': row[4],
                        'databricks_run_id': None  # 🔧 FIXED: Not available from database
                    }
                    
                    logging.warning(f"   ⚠️  No databricks_run_id available for workflow {workflow_data['workflow_name']}")
                    workflows.append(workflow_data)
                
                logging.info(f"✅ Successfully processed {len(workflows)} workflows from database")
                return workflows
                
    except Exception as e:
        logging.error(f"❌ Error getting running workflows: {str(e)}")
        logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
        return []


def get_db_connection_with_timeout(timeout_seconds: int = 30):
    """Enhanced database connection with comprehensive logging"""
    logging.debug(f"🔗 Establishing Databricks connection (timeout: {timeout_seconds}s)")
    logging.debug(f"   🌐 Server: {SYNEXYS_DATABRICKS_SERVER_HOSTNAME}")
    logging.debug(f"   🛣️  Path: {SYNEXYS_DATABRICKS_HTTP_PATH}")
    
    server_hostname = SYNEXYS_DATABRICKS_SERVER_HOSTNAME
    http_path = SYNEXYS_DATABRICKS_HTTP_PATH
    token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

    try:
        connection_start = time.time()
        connection = sql.connect(
            server_hostname=server_hostname, 
            http_path=http_path, 
            access_token=token,
            _tls_verify=False,
            _connection_timeout=timeout_seconds
        )
        connection_time = time.time() - connection_start
        logging.debug(f"✅ Connection established in {connection_time:.3f}s")
        return connection
    except Exception as e:
        connection_time = time.time() - connection_start
        logging.error(f"❌ Database connection failed after {connection_time:.3f}s: {str(e)}")
        raise DatabaseConnectionError(f"Failed to connect to database within {timeout_seconds}s: {str(e)}")

class DatabaseConnectionError(Exception):
    """Raised when database connection fails or times out"""
    pass

def check_single_workflow_status(
    workflow_name: str, 
    workflow_execution_id: str,  # 🔧 FIXED: UUID for database operations
    databricks_run_id: int,      # 🔧 FIXED: Integer for Databricks API
    batch_execution_id: str
) -> dict:
    """
    🔧 FIXED: Enhanced single workflow status checking with proper ID separation
    """
    try:
        logging.info(f"🔍 CHECKING SINGLE WORKFLOW STATUS")
        logging.info(f"   📝 Workflow name: {workflow_name}")
        logging.info(f"   🆔 Workflow execution ID (UUID): {workflow_execution_id}")
        logging.info(f"   🎯 Databricks run ID (int): {databricks_run_id}")
        logging.info(f"   📦 Batch execution ID: {batch_execution_id}")

        # 🔧 FIXED: Validate databricks_run_id is integer
        try:
            databricks_run_id = int(databricks_run_id)
            logging.info(f"✅ Validated databricks_run_id as integer: {databricks_run_id}")
        except (ValueError, TypeError) as e:
            logging.error(f"❌ Invalid databricks_run_id: {e}")
            return {
                'status': 'INVALID_DATABRICKS_ID',
                'is_complete': True,
                'success': False,
                'error_message': f'Invalid Databricks run_id: {databricks_run_id}',
                'workflow_execution_id': workflow_execution_id,
                'databricks_run_id': databricks_run_id
            }

        # 🔧 FIXED: Get Databricks job run status using databricks_run_id
        logging.info(f"🌐 Calling Databricks API for run_id: {databricks_run_id}")
        api_call_start = time.time()
        databricks_status = get_databricks_job_status(databricks_run_id)
        api_call_time = time.time() - api_call_start
        
        logging.info(f"📡 Databricks API call completed in {api_call_time:.3f}s")
        
        if not databricks_status:
            logging.error("❌ Failed to get status from Databricks API")
            return {
                'status': 'STATUS_CHECK_FAILED',
                'is_complete': True,
                'success': False,
                'error_message': 'Failed to retrieve status from Databricks',
                'workflow_execution_id': workflow_execution_id,
                'databricks_run_id': databricks_run_id
            }

        # 🔍 LOG: Databricks response analysis
        logging.info(f"📋 Databricks API response:")
        if isinstance(databricks_status, dict):
            for key, value in databricks_status.items():
                if isinstance(value, dict):
                    logging.info(f"   📌 {key}:")
                    for sub_key, sub_value in value.items():
                        logging.info(f"      📌 {sub_key}: {sub_value}")
                else:
                    logging.info(f"   📌 {key}: {value}")
        else:
            logging.info(f"   📌 Response type: {type(databricks_status)}")
            logging.info(f"   📌 Response: {databricks_status}")

        # Extract status information
        run_state = databricks_status.get('state', {})
        life_cycle_state = run_state.get('life_cycle_state', 'UNKNOWN')
        result_state = run_state.get('result_state', 'UNKNOWN')
        state_message = run_state.get('state_message', '')

        logging.info(f"📊 Databricks status analysis:")
        logging.info(f"   🔄 Life cycle state: {life_cycle_state}")
        logging.info(f"   🎯 Result state: {result_state}")
        logging.info(f"   💬 State message: {state_message}")

        # Determine workflow completion and success
        is_complete = life_cycle_state in ['TERMINATED', 'SKIPPED']
        is_success = is_complete and result_state == 'SUCCESS'

        logging.info(f"   🏁 Is complete: {is_complete}")
        logging.info(f"   ✅ Is success: {is_success}")

        # Enhanced status classification
        if life_cycle_state == 'RUNNING' or life_cycle_state == 'PENDING':
            status = WorkflowStatus.RUNNING.value
            is_complete = False
        elif life_cycle_state == 'TERMINATED':
            if result_state == 'SUCCESS':
                status = WorkflowStatus.SUCCESS.value
                is_success = True
            elif result_state == 'FAILED':
                status = WorkflowStatus.FAILED.value
                is_success = False
            elif result_state == 'CANCELLED':
                status = WorkflowStatus.TERMINATED.value
                is_success = False
            else:
                status = WorkflowStatus.FAILED.value
                is_success = False
        elif life_cycle_state == 'SKIPPED':
            status = WorkflowStatus.SKIPPED.value
            is_success = True
        else:
            status = 'UNKNOWN'
            is_complete = False
            is_success = False

        logging.info(f"   📊 Final status: {status}")

        # Prepare result dictionary
        result = {
            'status': status,
            'is_complete': is_complete,
            'success': is_success,
            'life_cycle_state': life_cycle_state,
            'result_state': result_state,
            'state_message': state_message,
            'workflow_execution_id': workflow_execution_id,  # 🔧 FIXED: UUID for database
            'databricks_run_id': databricks_run_id  # 🔧 FIXED: Integer for API
        }

        # Handle completed workflows
        if is_complete:
            end_time = datetime.now()
            
            if is_success:
                logging.info(f"✅ Workflow completed successfully")
                # 🔧 FIXED: Update workflow execution log using workflow_execution_id (UUID)
                update_workflow_status(
                    workflow_execution_id=workflow_execution_id,  # Use UUID for database
                    status=status,
                    end_time=end_time
                )
                update_last_successful_run(workflow_name)
                
            else:
                logging.error(f"❌ Workflow failed")
                error_message = state_message or f"Workflow failed with result_state: {result_state}"
                
                # Classify error and determine if retriable
                is_retriable = classify_databricks_error(databricks_status)
                databricks_error_code = extract_error_code(databricks_status)
                
                logging.info(f"   🔍 Error analysis:")
                logging.info(f"   📝 Error message: {error_message}")
                logging.info(f"   🏷️  Error code: {databricks_error_code}")
                logging.info(f"   🔄 Is retriable: {is_retriable}")
                
                result.update({
                    'error_message': error_message,
                    'databricks_error_code': databricks_error_code,
                    'is_retriable': is_retriable
                })
                
                # 🔧 FIXED: Update workflow execution log using workflow_execution_id (UUID)
                update_workflow_status(
                    workflow_execution_id=workflow_execution_id,  # Use UUID for database
                    status=status,
                    end_time=end_time,
                    error_message=error_message,
                    databricks_error_code=databricks_error_code,
                    is_retriable_error=is_retriable
                )
                
                # Handle retry logic
                if is_retriable:
                    retry_scheduled = handle_workflow_retry(
                        workflow_execution_id=workflow_execution_id,  # Use UUID for database
                        workflow_name=workflow_name,
                        error_message=error_message,
                        databricks_error_code=databricks_error_code
                    )
                    result['retry_scheduled'] = retry_scheduled
                    logging.info(f"   🔄 Retry scheduled: {retry_scheduled}")
                else:
                    result['batch_should_fail'] = True
                    logging.error(f"   ⚠️  Non-retriable error - batch should fail")

        return result

    except Exception as e:
        logging.error(f"❌ Error checking workflow status: {str(e)}")
        logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
        return {
            'status': 'STATUS_CHECK_ERROR',
            'is_complete': True,
            'success': False,
            'error_message': f"Status check failed: {str(e)}",
            'workflow_execution_id': workflow_execution_id,
            'databricks_run_id': databricks_run_id
        }

def get_databricks_job_status(run_id: int) -> dict:
    """
    🔧 FIXED: Get job run status from Databricks API with enhanced logging
    """
    try:
        logging.info(f"🌐 DATABRICKS API CALL")
        logging.info(f"   🎯 Run ID: {run_id}")
        logging.info(f"   📊 Run ID type: {type(run_id).__name__}")
        
        databricks_instance = f'https://{SYNEXYS_DATABRICKS_SERVER_HOSTNAME}'
        headers = {
            'Authorization': f'Bearer {SYNEXYS_DATABRICKS_ACCESS_TOKEN}',
            'Content-Type': 'application/json'
        }
        
        url = f"{databricks_instance}{SYNEXYS_JOB_RUN_HTTP_PATH}"
        params = {'run_id': run_id}
        
        logging.info(f"   🌐 URL: {url}")
        logging.info(f"   📋 Params: {params}")
        
        api_start = time.time()
        response = requests.get(
            url,
            headers=headers,
            params=params,
            verify=False,
            timeout=15,
            stream=False
        )
        api_time = time.time() - api_start
        
        logging.info(f"   📡 API response received in {api_time:.3f}s")
        logging.info(f"   📊 Status code: {response.status_code}")
        
        response.raise_for_status()
        
        status_data = response.json()
        logging.info(f"   ✅ JSON response parsed successfully")
        
        return status_data
        
    except requests.exceptions.Timeout:
        logging.warning(f"⏰ Databricks API timeout for run_id {run_id}")
        return {
            'state': {
                'life_cycle_state': 'RUNNING',
                'result_state': None,
                'state_message': 'Status check timed out - assuming still running'
            }
        }
    except requests.exceptions.RequestException as e:
        logging.error(f"❌ Databricks API request failed for run_id {run_id}: {str(e)}")
        return None
    except Exception as e:
        logging.error(f"❌ Unexpected error getting Databricks status for run_id {run_id}: {str(e)}")
        logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
        return None

# Include all other helper functions with similar enhanced logging...

def check_layer_completion_status(batch_execution_id: str, layer: str = None) -> Dict:
    """Check layer completion status with enhanced logging"""
    try:
        logging.info(f"📊 CHECKING LAYER COMPLETION STATUS")
        logging.info(f"   🆔 Batch ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")
        
        query = """
            SELECT 
                COUNT(*) as total_workflows,
                SUM(CASE WHEN status = 'Success' THEN 1 ELSE 0 END) as completed_count,
                SUM(CASE WHEN status = 'Failed' THEN 1 ELSE 0 END) as failed_count,
                SUM(CASE WHEN status = 'Skipped' THEN 1 ELSE 0 END) as skipped_count,
                SUM(CASE WHEN status = 'Running' THEN 1 ELSE 0 END) as running_count
            FROM beliv_prd.synexis.workflow_execution_log 
            WHERE batch_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_execution_id,))
                row = cursor.fetchone()
                
                if row:
                    total, completed, failed, skipped, running = row
                    layer_success = failed == 0 and running == 0 and total > 0
                    
                    result = {
                        'total_workflows': total or 0,
                        'completed_count': completed or 0,
                        'failed_count': failed or 0,
                        'skipped_count': skipped or 0,
                        'running_count': running or 0,
                        'layer_success': layer_success,
                        'completion_rate': (completed + skipped) / total if total > 0 else 0
                    }
                    
                    logging.info(f"   📊 Layer status: {result}")
                    return result
                else:
                    logging.info(f"   ⚠️  No workflows found for batch")
                    return {
                        'total_workflows': 0,
                        'completed_count': 0,
                        'failed_count': 0,
                        'skipped_count': 0,
                        'running_count': 0,
                        'layer_success': True,
                        'completion_rate': 0
                    }
                    
    except Exception as e:
        logging.error(f"❌ Error checking layer completion status: {str(e)}")
        logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
        return {
            'total_workflows': 0,
            'completed_count': 0,
            'failed_count': 0,
            'skipped_count': 0,
            'running_count': 0,
            'layer_success': False,
            'completion_rate': 0,
            'error': str(e)
        }

def update_batch_monitoring_status(
    batch_execution_id: str,
    layer: str,
    completed_count: int,
    failed_count: int,
    running_count: int
) -> None:
    """Update batch monitoring status with logging"""
    try:
        logging.info(f"📝 UPDATING BATCH STATUS")
        logging.info(f"   🆔 Batch ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   📊 Completed: {completed_count}, Failed: {failed_count}, Running: {running_count}")
        
        query = """
            UPDATE beliv_prd.synexis.batch_execution_log 
            SET last_updated_at = ?
            WHERE batch_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (datetime.now(), batch_execution_id))
                conn.commit()
                
        logging.info(f"   ✅ Batch status updated successfully")
        
    except Exception as e:
        logging.error(f"❌ Failed to update batch monitoring status: {str(e)}")

def update_workflow_status(
    workflow_execution_id: str,  # 🔧 FIXED: UUID for database operations
    status: str,
    end_time: datetime,
    error_message: str = None,
    databricks_error_code: str = None,
    is_retriable_error: bool = None
) -> None:
    """
    🔧 FIXED: Update workflow execution status using workflow_execution_id (UUID)
    """
    try:
        logging.info(f"📝 UPDATING WORKFLOW STATUS")
        logging.info(f"   🆔 Workflow execution ID (UUID): {workflow_execution_id}")
        logging.info(f"   📊 Status: {status}")
        logging.info(f"   ⏰ End time: {end_time}")
        if error_message:
            logging.info(f"   ❌ Error: {error_message}")
        
        update_query = """
            UPDATE beliv_prd.synexis.workflow_execution_log 
            SET 
                status = ?,
                end_time = ?,
                error_message = ?,
                databricks_error_code = ?,
                is_retriable_error = ?,
                last_updated_at = ?
            WHERE workflow_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    status,
                    end_time,
                    error_message,
                    databricks_error_code,
                    is_retriable_error,
                    datetime.now(),
                    workflow_execution_id  # 🔧 FIXED: Use UUID for database query
                ))
                conn.commit()
                
        logging.info(f"   ✅ Workflow status updated successfully")
        
    except Exception as e:
        logging.error(f"❌ Failed to update workflow status: {str(e)}")
        logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
        raise

def update_last_successful_run(workflow_name: str) -> None:
    """Update last successful run with logging"""
    try:
        logging.info(f"✅ Workflow {workflow_name} last successful run: {datetime.now()}")
    except Exception as e:
        logging.error(f"❌ Failed to update last successful run for {workflow_name}: {str(e)}")

def classify_databricks_error(status_response: dict) -> bool:
    """Classify Databricks error with enhanced logging"""
    try:
        state = status_response.get('state', {})
        state_message = state.get('state_message', '').lower()
        
        logging.info(f"🔍 CLASSIFYING ERROR")
        logging.info(f"   💬 State message: {state_message}")
        
        non_retriable_patterns = [
            'invalid', 'permission denied', 'access denied', 'authentication',
            'authorization', 'syntax error', 'compilation error', 'file not found',
            'table not found', 'column not found'
        ]
        
        retriable_patterns = [
            'timeout', 'connection', 'network', 'temporary', 'resource',
            'capacity', 'cluster', 'memory'
        ]
        
        for pattern in non_retriable_patterns:
            if pattern in state_message:
                logging.info(f"   ❌ Non-retriable error detected: {pattern}")
                return False
        
        for pattern in retriable_patterns:
            if pattern in state_message:
                logging.info(f"   🔄 Retriable error detected: {pattern}")
                return True
        
        logging.info(f"   🔄 Unknown error - defaulting to retriable")
        return True
        
    except Exception as e:
        logging.error(f"❌ Error classifying Databricks error: {str(e)}")
        return True

def extract_error_code(status_response: dict) -> str:
    """Extract error code with logging"""
    try:
        state = status_response.get('state', {})
        result_state = state.get('result_state', '')
        
        if 'tasks' in status_response:
            for task in status_response['tasks']:
                if task.get('state', {}).get('result_state') == 'FAILED':
                    return task.get('state', {}).get('state_message', result_state)
        
        return result_state
        
    except Exception as e:
        logging.error(f"❌ Error extracting error code: {str(e)}")
        return 'UNKNOWN_ERROR'

def handle_workflow_retry(
    workflow_execution_id: str,  # 🔧 FIXED: UUID for database operations  
    workflow_name: str,
    error_message: str,
    databricks_error_code: str
) -> bool:
    """
    🔧 FIXED: Handle workflow retry using workflow_execution_id (UUID)
    """
    try:
        logging.info(f"🔄 HANDLING WORKFLOW RETRY")
        logging.info(f"   🆔 Workflow execution ID (UUID): {workflow_execution_id}")
        logging.info(f"   📝 Workflow name: {workflow_name}")
        
        query = """
            SELECT retry_count 
            FROM beliv_prd.synexis.workflow_execution_log 
            WHERE workflow_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (workflow_execution_id,))
                result = cursor.fetchone()
                
                current_retry_count = result[0] if result and result[0] else 0
                max_retries = 3
                
                logging.info(f"   📊 Current retry count: {current_retry_count}")
                logging.info(f"   📊 Max retries: {max_retries}")
                
                if current_retry_count < max_retries:
                    schedule_workflow_retry(
                        workflow_execution_id=workflow_execution_id,  # Use UUID
                        retry_count=current_retry_count + 1,
                        error_message=error_message,
                        databricks_error_code=databricks_error_code
                    )
                    logging.info(f"   ✅ Retry scheduled (attempt {current_retry_count + 1})")
                    return True
                else:
                    logging.warning(f"   ⚠️  Max retries exceeded")
                    return False
                    
    except Exception as e:
        logging.error(f"❌ Error handling workflow retry: {str(e)}")
        return False

def schedule_workflow_retry(
    workflow_execution_id: str,  # 🔧 FIXED: UUID for database operations
    retry_count: int,
    error_message: str,
    databricks_error_code: str
) -> None:
    """
    🔧 FIXED: Schedule workflow retry using workflow_execution_id (UUID)
    """
    try:
        logging.info(f"📅 SCHEDULING WORKFLOW RETRY")
        logging.info(f"   🆔 Workflow execution ID (UUID): {workflow_execution_id}")
        logging.info(f"   🔢 Retry count: {retry_count}")
        
        update_query = """
            UPDATE beliv_prd.synexis.workflow_execution_log 
            SET 
                retry_count = ?,
                status = 'Retry_Scheduled',
                error_message = ?,
                databricks_error_code = ?,
                last_updated_at = ?
            WHERE workflow_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    retry_count,
                    error_message,
                    databricks_error_code,
                    datetime.now(),
                    workflow_execution_id  # 🔧 FIXED: Use UUID for database query
                ))
                conn.commit()
                
        logging.info(f"   ✅ Retry scheduled successfully")
        
    except Exception as e:
        logging.error(f"❌ Failed to schedule workflow retry: {str(e)}")
        logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
        raise

def get_db_connection():
    """Get database connection with basic logging"""
    logging.debug("🔗 Establishing standard database connection")
    server_hostname = SYNEXYS_DATABRICKS_SERVER_HOSTNAME
    http_path = SYNEXYS_DATABRICKS_HTTP_PATH
    token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

    return sql.connect(server_hostname=server_hostname, http_path=http_path, access_token=token)