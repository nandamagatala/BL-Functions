import azure.functions as func
import logging
import json
import requests
from datetime import datetime
from typing import List, Dict
from enum import Enum
import databricks.sql as sql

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
    Enhanced Workflow Monitor with smart exit and batch-aware monitoring
    Solves the 2-hour timeout issue by enabling dynamic monitoring control
    """
    try:
        req_body = req.get_json()
        
        # Support both single workflow monitoring and batch monitoring
        action = req_body.get('action', 'monitor_batch')
        
        if action == 'monitor_single_workflow':
            return monitor_single_workflow_endpoint(req_body)
        elif action == 'monitor_batch' or not action:
            return monitor_batch_workflows(req_body)
        else:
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
        logging.error(f"Request validation error: {str(ve)}")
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
        logging.error(f"Unexpected error in WorkflowMonitor: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "internal_error",
                "message": "An internal error occurred during monitoring",
                "should_continue_monitoring": False  # Stop monitoring on error
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def monitor_batch_workflows(req_body: dict) -> func.HttpResponse:
    """
    Enhanced batch workflow monitoring with smart exit capabilities
    KEY FEATURE: Returns should_continue_monitoring flag to control Logic App loops
    """
    try:
        batch_execution_id = req_body.get('batch_execution_id')
        layer = req_body.get('layer')
        layer_index = req_body.get('layer_index', 0)
        
        if not batch_execution_id:
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_execution_id is required",
                    "error_type": "missing_parameter",
                    "should_continue_monitoring": False
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"Monitoring batch {batch_execution_id}, layer: {layer}, layer_index: {layer_index}")

        # Get all running workflows for this batch/layer
        running_workflows = get_running_workflows_for_batch(batch_execution_id, layer)
        
        if not running_workflows:
            logging.info(f"No running workflows found for batch {batch_execution_id}, layer {layer}")
            
            # Check if the layer/batch is actually complete
            layer_status = check_layer_completion_status(batch_execution_id, layer)
            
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
                    "should_continue_monitoring": False,  # KEY: Tell Logic App to stop
                    "next_action": "proceed_to_next_layer"
                }),
                status_code=200,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"Monitoring {len(running_workflows)} workflows in batch {batch_execution_id}, layer {layer}")

        workflow_statuses = []
        completed_count = 0
        failed_count = 0
        running_count = 0
        retry_scheduled_count = 0

        # Monitor each running workflow
        for workflow_info in running_workflows:
            workflow_execution_id = workflow_info['workflow_execution_id']
            workflow_name = workflow_info['workflow_name']
            run_id = int(workflow_execution_id)  # Assuming run_id = workflow_execution_id

            try:
                status_result = check_single_workflow_status(
                    workflow_name=workflow_name,
                    run_id=run_id,
                    batch_execution_id=batch_execution_id
                )

                workflow_status_info = {
                    'workflow_name': workflow_name,
                    'workflow_execution_id': workflow_execution_id,
                    'run_id': run_id,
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
                    else:
                        failed_count += 1
                        # Check if retry was scheduled
                        if status_result.get('retry_scheduled', False):
                            retry_scheduled_count += 1
                else:
                    running_count += 1

            except Exception as e:
                logging.error(f"Error monitoring workflow {workflow_name}: {str(e)}")
                workflow_statuses.append({
                    'workflow_name': workflow_name,
                    'workflow_execution_id': workflow_execution_id,
                    'run_id': run_id,
                    'status': 'MONITORING_ERROR',
                    'is_complete': True,
                    'success': False,
                    'error': str(e),
                    'last_checked': datetime.now().isoformat()
                })
                failed_count += 1

        # Determine if layer is complete and if monitoring should continue
        layer_complete = running_count == 0
        layer_success = failed_count == 0 and layer_complete
        should_continue_monitoring = running_count > 0

        # Enhanced response with comprehensive monitoring metadata
        response_data = {
            "status": "monitoring_complete",
            "batch_execution_id": batch_execution_id,
            "layer": layer,
            "layer_index": layer_index,
            "layer_complete": layer_complete,
            "layer_success": layer_success,
            "should_continue_monitoring": should_continue_monitoring,  # KEY: Dynamic monitoring control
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
            update_batch_monitoring_status(
                batch_execution_id=batch_execution_id,
                layer=layer,
                completed_count=completed_count,
                failed_count=failed_count,
                running_count=running_count
            )
        except Exception as e:
            logging.error(f"Failed to update batch monitoring status: {str(e)}")
            # Don't fail the entire monitoring operation for this

        logging.info(f"Batch {batch_execution_id} layer {layer} monitoring result: "
                    f"{completed_count} completed, {failed_count} failed, {running_count} running. "
                    f"Continue monitoring: {should_continue_monitoring}")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"Error in batch workflow monitoring: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_monitoring_error",
                "message": str(e),
                "batch_execution_id": req_body.get('batch_execution_id', 'Unknown'),
                "layer": req_body.get('layer', 'Unknown'),
                "should_continue_monitoring": False  # Stop monitoring on error
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def monitor_single_workflow_endpoint(req_body: dict) -> func.HttpResponse:
    """Monitor a single workflow - useful for debugging or individual workflow tracking"""
    try:
        workflow_name = req_body.get('workflow_name')
        run_id = req_body.get('run_id')
        batch_execution_id = req_body.get('batch_execution_id')
        
        if not all([workflow_name, run_id, batch_execution_id]):
            return func.HttpResponse(
                json.dumps({
                    "error": "workflow_name, run_id, and batch_execution_id are required",
                    "error_type": "missing_parameters"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        run_id = int(run_id)  # Ensure run_id is integer
        
        logging.info(f"Monitoring single workflow: {workflow_name}, run_id: {run_id}")

        status_result = check_single_workflow_status(
            workflow_name=workflow_name,
            run_id=run_id,
            batch_execution_id=batch_execution_id
        )

        return func.HttpResponse(
            json.dumps({
                "status": "monitoring_complete",
                "workflow_name": workflow_name,
                "run_id": run_id,
                "batch_execution_id": batch_execution_id,
                "workflow_status": status_result,
                "monitoring_timestamp": datetime.now().isoformat()
            }),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"Error monitoring single workflow: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "single_workflow_monitoring_error",
                "message": str(e)
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def get_running_workflows_for_batch(batch_execution_id: str, layer: str = None) -> List[Dict]:
    """
    Optimized query for getting running workflows with connection timeout handling
    """
    try:
        # OPTIMIZED: More efficient query with LIMIT to prevent large result sets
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
        
        # OPTIMIZED: Use connection timeout
        connection_timeout = 30  # 30 seconds max for DB connection
        
        with get_db_connection_with_timeout(connection_timeout) as conn:
            with conn.cursor() as cursor:
                cursor.execute(base_query, params)
                rows = cursor.fetchall()
                
                workflows = []
                for row in rows:
                    workflows.append({
                        'workflow_execution_id': row[0],
                        'workflow_name': row[1],
                        'start_time': row[2],
                        'status': row[3],
                        'last_updated_at': row[4]
                    })
                
                logging.info(f"Found {len(workflows)} running workflows for batch {batch_execution_id}")
                return workflows
                
    except Exception as e:
        logging.error(f"Error getting running workflows (timeout protection): {str(e)}")
        return []  # Return empty list to prevent Logic App failure


def get_db_connection_with_timeout(timeout_seconds: int = 30):
    """Enhanced database connection with timeout handling"""
    import databricks.sql as sql
    
    logging.debug(f"Establishing connection to Databricks SQL Warehouse with {timeout_seconds}s timeout")
    server_hostname = SYNEXYS_DATABRICKS_SERVER_HOSTNAME
    http_path = SYNEXYS_DATABRICKS_HTTP_PATH
    token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

    try:
        # OPTIMIZED: Add connection timeout
        connection = sql.connect(
            server_hostname=server_hostname, 
            http_path=http_path, 
            access_token=token,
            _tls_verify=False,  # Performance optimization (if acceptable for your environment)
            _connection_timeout=timeout_seconds
        )
        return connection
    except Exception as e:
        logging.error(f"Database connection failed: {str(e)}")
        raise DatabaseConnectionError(f"Failed to connect to database within {timeout_seconds}s: {str(e)}")

class DatabaseConnectionError(Exception):
    """Raised when database connection fails or times out"""
    pass


def check_layer_completion_status(batch_execution_id: str, layer: str = None) -> Dict:
    """
    Check the completion status of a layer/batch to provide summary information
    """
    try:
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
                    
                    return {
                        'total_workflows': total or 0,
                        'completed_count': completed or 0,
                        'failed_count': failed or 0,
                        'skipped_count': skipped or 0,
                        'running_count': running or 0,
                        'layer_success': layer_success,
                        'completion_rate': (completed + skipped) / total if total > 0 else 0
                    }
                else:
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
        logging.error(f"Error checking layer completion status: {str(e)}")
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
    """
    Update batch execution log with current monitoring status
    This provides visibility into monitoring progress
    """
    try:
        # Update a monitoring timestamp or status field if available
        # For now, we'll just update the last_updated_at timestamp
        query = """
            UPDATE beliv_prd.synexis.batch_execution_log 
            SET last_updated_at = ?
            WHERE batch_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (datetime.now(), batch_execution_id))
                conn.commit()
                
        logging.debug(f"Updated monitoring status for batch {batch_execution_id}")
        
    except Exception as e:
        logging.error(f"Failed to update batch monitoring status: {str(e)}")
        # Don't raise exception as this is not critical

def check_single_workflow_status(workflow_name: str, run_id: int, batch_execution_id: str) -> dict:
    """
    Enhanced single workflow status checking with comprehensive error handling and retry logic
    """
    try:
        logging.info(f"Checking status for workflow {workflow_name}, run_id: {run_id}")

        # Get Databricks job run status
        databricks_status = get_databricks_job_status(run_id)
        
        if not databricks_status:
            return {
                'status': 'STATUS_CHECK_FAILED',
                'is_complete': True,
                'success': False,
                'error_message': 'Failed to retrieve status from Databricks'
            }

        # Extract status information
        run_state = databricks_status.get('state', {})
        life_cycle_state = run_state.get('life_cycle_state', 'UNKNOWN')
        result_state = run_state.get('result_state', 'UNKNOWN')
        state_message = run_state.get('state_message', '')

        # Determine workflow completion and success
        is_complete = life_cycle_state in ['TERMINATED', 'SKIPPED']
        is_success = is_complete and result_state == 'SUCCESS'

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
                status = WorkflowStatus.FAILED.value  # Default for unknown result states
                is_success = False
        elif life_cycle_state == 'SKIPPED':
            status = WorkflowStatus.SKIPPED.value
            is_success = True  # Skipped is considered successful
        else:
            status = 'UNKNOWN'
            is_complete = False
            is_success = False

        # Prepare result dictionary
        result = {
            'status': status,
            'is_complete': is_complete,
            'success': is_success,
            'life_cycle_state': life_cycle_state,
            'result_state': result_state,
            'state_message': state_message,
            'databricks_run_id': run_id
        }

        # Handle completed workflows (success or failure)
        if is_complete:
            end_time = datetime.now()
            
            if is_success:
                # Update workflow execution log for success
                update_workflow_status(
                    workflow_execution_id=str(run_id),
                    status=status,
                    end_time=end_time
                )
                
                # Update last successful run timestamp
                update_last_successful_run(workflow_name)
                
                logging.info(f"Workflow {workflow_name} completed successfully")
                
            else:
                # Handle failure - check if it's retriable
                error_message = state_message or f"Workflow failed with result_state: {result_state}"
                
                # Classify error and determine if retriable
                is_retriable = classify_databricks_error(databricks_status)
                databricks_error_code = extract_error_code(databricks_status)
                
                result.update({
                    'error_message': error_message,
                    'databricks_error_code': databricks_error_code,
                    'is_retriable': is_retriable
                })
                
                # Update workflow execution log for failure
                update_workflow_status(
                    workflow_execution_id=str(run_id),
                    status=status,
                    end_time=end_time,
                    error_message=error_message,
                    databricks_error_code=databricks_error_code,
                    is_retriable_error=is_retriable
                )
                
                # Handle retry logic or fail-fast logic
                if is_retriable:
                    # Check retry count and schedule retry if appropriate
                    retry_scheduled = handle_workflow_retry(
                        workflow_execution_id=str(run_id),
                        workflow_name=workflow_name,
                        error_message=error_message,
                        databricks_error_code=databricks_error_code
                    )
                    result['retry_scheduled'] = retry_scheduled
                else:
                    # Non-retriable error - potentially fail the entire batch
                    logging.error(f"Non-retriable error in workflow {workflow_name}: {error_message}")
                    result['batch_should_fail'] = True
                
                logging.error(f"Workflow {workflow_name} failed: {error_message}")

        return result

    except Exception as e:
        logging.error(f"Error checking workflow status for {workflow_name}: {str(e)}", exc_info=True)
        return {
            'status': 'STATUS_CHECK_ERROR',
            'is_complete': True,
            'success': False,
            'error_message': f"Status check failed: {str(e)}"
        }



def get_databricks_job_status(run_id: int) -> dict:
    """Get job run status from Databricks API with optimized timeout handling"""
    try:
        databricks_instance = f'https://{SYNEXYS_DATABRICKS_SERVER_HOSTNAME}'
        headers = {
            'Authorization': f'Bearer {SYNEXYS_DATABRICKS_ACCESS_TOKEN}',
            'Content-Type': 'application/json'
        }
        
        url = f"{databricks_instance}{SYNEXYS_JOB_RUN_HTTP_PATH}"
        params = {'run_id': run_id}
        
        logging.debug(f"Calling Databricks API: {url} with run_id: {run_id}")
        
        # OPTIMIZED: Reduced timeout for faster failure detection
        response = requests.get(
            url,
            headers=headers,
            params=params,
            verify=False,
            timeout=15,  # Reduced from 30 to 15 seconds
            stream=False  # Ensure response is downloaded immediately
        )
        
        response.raise_for_status()
        
        status_data = response.json()
        logging.debug(f"Databricks API response for run_id {run_id}: Status received in {response.elapsed.total_seconds():.2f}s")
        
        return status_data
        
    except requests.exceptions.Timeout:
        logging.warning(f"Databricks API timeout for run_id {run_id} - treating as still running")
        # Return a safe default that indicates the job is still running
        return {
            'state': {
                'life_cycle_state': 'RUNNING',
                'result_state': None,
                'state_message': 'Status check timed out - assuming still running'
            }
        }
    except requests.exceptions.RequestException as e:
        logging.error(f"Databricks API request failed for run_id {run_id}: {str(e)}")
        return None
    except Exception as e:
        logging.error(f"Unexpected error getting Databricks status for run_id {run_id}: {str(e)}")
        return None


def update_workflow_status(
    workflow_execution_id: str,
    status: str,
    end_time: datetime,
    error_message: str = None,
    databricks_error_code: str = None,
    is_retriable_error: bool = None
) -> None:
    """Update workflow execution status in the database"""
    try:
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
                    workflow_execution_id
                ))
                conn.commit()
                
        logging.debug(f"Updated workflow execution status for {workflow_execution_id}: {status}")
        
    except Exception as e:
        logging.error(f"Failed to update workflow status: {str(e)}")
        raise

def update_last_successful_run(workflow_name: str) -> None:
    """Update the last successful run timestamp for a workflow"""
    try:
        # This might require a separate table or column to track last successful runs
        # For now, we'll just log it
        logging.info(f"Workflow {workflow_name} last successful run: {datetime.now()}")
        
        # TODO: Implement actual last successful run tracking if needed
        # This would typically go into a workflow_metadata or similar table
        
    except Exception as e:
        logging.error(f"Failed to update last successful run for {workflow_name}: {str(e)}")

def classify_databricks_error(status_response: dict) -> bool:
    """
    Classify Databricks error to determine if it's retriable
    Returns True if the error is retriable, False otherwise
    """
    try:
        state = status_response.get('state', {})
        state_message = state.get('state_message', '').lower()
        
        # Non-retriable error patterns
        non_retriable_patterns = [
            'invalid',
            'permission denied',
            'access denied',
            'authentication',
            'authorization',
            'syntax error',
            'compilation error',
            'file not found',
            'table not found',
            'column not found'
        ]
        
        # Retriable error patterns
        retriable_patterns = [
            'timeout',
            'connection',
            'network',
            'temporary',
            'resource',
            'capacity',
            'cluster',
            'memory'
        ]
        
        # Check for non-retriable patterns first
        for pattern in non_retriable_patterns:
            if pattern in state_message:
                return False
        
        # Check for retriable patterns
        for pattern in retriable_patterns:
            if pattern in state_message:
                return True
        
        # Default to retriable for unknown errors (safer approach)
        return True
        
    except Exception as e:
        logging.error(f"Error classifying Databricks error: {str(e)}")
        return True  # Default to retriable on error

def extract_error_code(status_response: dict) -> str:
    """Extract error code from Databricks response"""
    try:
        state = status_response.get('state', {})
        result_state = state.get('result_state', '')
        
        # Look for specific error codes in the response
        if 'tasks' in status_response:
            for task in status_response['tasks']:
                if task.get('state', {}).get('result_state') == 'FAILED':
                    # Extract more specific error information from task
                    return task.get('state', {}).get('state_message', result_state)
        
        return result_state
        
    except Exception as e:
        logging.error(f"Error extracting error code: {str(e)}")
        return 'UNKNOWN_ERROR'

def handle_workflow_retry(
    workflow_execution_id: str,
    workflow_name: str,
    error_message: str,
    databricks_error_code: str
) -> bool:
    """
    Handle workflow retry logic
    Returns True if retry was scheduled, False otherwise
    """
    try:
        # Get current retry count for this workflow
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
                
                # Check if we can retry (assuming max 3 retries)
                max_retries = 3
                if current_retry_count < max_retries:
                    # Schedule retry by updating retry count
                    schedule_workflow_retry(
                        workflow_execution_id=workflow_execution_id,
                        retry_count=current_retry_count + 1,
                        error_message=error_message,
                        databricks_error_code=databricks_error_code
                    )
                    return True
                else:
                    logging.warning(f"Max retries ({max_retries}) exceeded for workflow {workflow_name}")
                    return False
                    
    except Exception as e:
        logging.error(f"Error handling workflow retry: {str(e)}")
        return False

def schedule_workflow_retry(
    workflow_execution_id: str,
    retry_count: int,
    error_message: str,
    databricks_error_code: str
) -> None:
    """Schedule a workflow retry by updating the retry count and status"""
    try:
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
                    workflow_execution_id
                ))
                conn.commit()
                
        logging.info(f"Scheduled retry #{retry_count} for workflow execution {workflow_execution_id}")
        
    except Exception as e:
        logging.error(f"Failed to schedule workflow retry: {str(e)}")
        raise

# --------------------------- Database Connection ---------------------------
def get_db_connection():
    """Get database connection to Databricks SQL Warehouse"""
    logging.debug("Establishing connection to Databricks SQL Warehouse")
    server_hostname = SYNEXYS_DATABRICKS_SERVER_HOSTNAME
    http_path = SYNEXYS_DATABRICKS_HTTP_PATH
    token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

    logging.debug(f"Connecting to Databricks at {server_hostname} with HTTP Path {http_path}")
    return sql.connect(server_hostname=server_hostname, http_path=http_path, access_token=token)