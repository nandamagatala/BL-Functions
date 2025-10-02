import azure.functions as func
import logging
import json
from datetime import datetime
from typing import List, Dict
from enum import Enum
import databricks.sql as sql
import requests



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
    Function 2: Workflow Monitor
    Monitors status of running workflows and updates their status
    """
    try:
        req_body = req.get_json()
        
        triggered_workflows = req_body.get('triggered_workflows', [])
        batch_execution_id = req_body.get('batch_execution_id')
        layer = req_body.get('layer', 'Unknown')
        
        if not triggered_workflows or not batch_execution_id:
            return func.HttpResponse(
                json.dumps({"error": "triggered_workflows and batch_execution_id are required"}),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"Monitoring {len(triggered_workflows)} workflows in layer {layer}")

        workflow_statuses = []
        completed_count = 0
        failed_count = 0
        running_count = 0

        for workflow_info in triggered_workflows:
            workflow_name = workflow_info['workflow_name']
            run_id = workflow_info['run_id']
            job_id = workflow_info['job_id']

            try:
                # Check workflow status
                status_result = check_single_workflow_status(
                    workflow_name=workflow_name,
                    run_id=run_id,
                    batch_execution_id=batch_execution_id
                )

                workflow_statuses.append({
                    'workflow_name': workflow_name,
                    'run_id': run_id,
                    'job_id': job_id,
                    'status': status_result['status'],
                    'is_complete': status_result['is_complete'],
                    'success': status_result.get('success', False)
                })

                if status_result['is_complete']:
                    if status_result.get('success', False):
                        completed_count += 1
                    else:
                        failed_count += 1
                else:
                    running_count += 1

            except Exception as e:
                logging.error(f"Error monitoring workflow {workflow_name}: {str(e)}")
                workflow_statuses.append({
                    'workflow_name': workflow_name,
                    'run_id': run_id,
                    'job_id': job_id,
                    'status': 'ERROR',
                    'is_complete': True,
                    'success': False,
                    'error': str(e)
                })
                failed_count += 1

        # Determine if layer is complete
        layer_complete = running_count == 0
        layer_success = failed_count == 0 and layer_complete

        response_data = {
            "status": "monitoring_complete",
            "layer": layer,
            "layer_complete": layer_complete,
            "layer_success": layer_success,
            "total_workflows": len(triggered_workflows),
            "completed_count": completed_count,
            "failed_count": failed_count,
            "running_count": running_count,
            "workflow_statuses": workflow_statuses
        }

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"Error in WorkflowMonitor: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "message": str(e)
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def check_single_workflow_status(workflow_name: str, run_id: int, batch_execution_id: str) -> dict:
    """Check the status of a single workflow"""
    try:
        # Get current status from Databricks
        databricks_status = check_job_run_status(run_id)
        
        if 'state' not in databricks_status:
            raise Exception(f"Invalid status response from Databricks: {databricks_status}")

        life_cycle_state = databricks_status['state'].get('life_cycle_state')
        result_state = databricks_status['state'].get('result_state')

        logging.debug(f"Workflow {workflow_name} - lifecycle: {life_cycle_state}, result: {result_state}")

        # Determine if workflow is complete
        is_complete = life_cycle_state == 'TERMINATED'
        success = False
        status = WorkflowStatus.RUNNING.value

        if is_complete:
            success = result_state == 'SUCCESS'
            status = WorkflowStatus.SUCCESS.value if success else WorkflowStatus.FAILED.value
            
            # Update workflow execution record
            record_workflow_execution_update(
                batch_execution_id=batch_execution_id,
                workflow_name=workflow_name,
                run_id=run_id,
                status=status,
                end_time=datetime.now(),
                error_message=None if success else f"Job failed with result: {result_state}"
            )
            
            logging.info(f"Workflow {workflow_name} completed with status: {status}")

        return {
            "status": status,
            "is_complete": is_complete,
            "success": success,
            "life_cycle_state": life_cycle_state,
            "result_state": result_state
        }

    except Exception as e:
        logging.error(f"Error checking status for workflow {workflow_name}: {str(e)}")
        
        # Update with error status
        try:
            record_workflow_execution_update(
                batch_execution_id=batch_execution_id,
                workflow_name=workflow_name,
                run_id=run_id,
                status=WorkflowStatus.FAILED.value,
                end_time=datetime.now(),
                error_message=f"Monitoring error: {str(e)}"
            )
        except:
            pass  # Don't fail monitoring due to logging errors

        return {
            "status": WorkflowStatus.FAILED.value,
            "is_complete": True,
            "success": False,
            "error": str(e)
        }

def record_workflow_execution_update(
    batch_execution_id: str,
    workflow_name: str,
    run_id: int,
    status: str,
    end_time: datetime,
    error_message: str = None
) -> None:
    """Update workflow execution record"""
    try:
        update_query = """
            UPDATE beliv_prd.synexis.workflow_execution_log 
            SET 
                status = %s,
                end_time = %s,
                error_message = %s,
                last_updated_at = %s
            WHERE workflow_execution_id = %s
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    status,
                    end_time,
                    error_message,
                    datetime.now(),
                    str(run_id)
                ))
            conn.commit()
            
    except Exception as e:
        logging.error(f"Failed to update workflow execution record: {str(e)}")
        # Don't raise - monitoring should continue even if logging fails



def check_job_run_status(run_id: int) -> dict:
    """
    Check the status of a Databricks job run
    
    Args:
        run_id (int): The Databricks run ID to check
        
    Returns:
        dict: Response from Databricks API containing job status
    """
    logging.debug(f"Checking status for run_id: {run_id}")
    
    # Use the same Databricks connection details as trigger_databricks_job
    databricks_instance = 'https://' + SYNEXYS_DATABRICKS_SERVER_HOSTNAME
    databricks_token = SYNEXYS_DATABRICKS_ACCESS_TOKEN
    
    headers = {
        "Authorization": f"Bearer {databricks_token}",
        "Content-Type": "application/json"
    }
    
    try:
        response = requests.get(
            f"{databricks_instance}{SYNEXYS_JOB_RUN_HTTP_PATH}",
            params={"run_id": run_id},
            headers=headers,
            verify=False
        )
        
        response.raise_for_status()
        status_data = response.json()
        
        logging.debug(f"Status response for run_id {run_id}: {status_data}")
        return status_data
        
    except requests.exceptions.RequestException as e:
        logging.error(f"Error checking run status: {str(e)}", exc_info=True)
        raise ValueError(f"Failed to check job status: {str(e)}")

# --------------------------- Databricks DB Connection ---------------------------
def get_db_connection():
    # server_hostname = os.environ.get("SYNEXYS_DATABRICKS_SERVER_HOSTNAME")
    # http_path =os.environ.get("SYNEXYS_DATABRICKS_HTTP_PATH")
    # token = os.environ.get("SYNEXYS_DATABRICKS_ACCESS_TOKEN")
    logging.debug("Establishing connection to Databricks SQL Warehouse")
    server_hostname = SYNEXYS_DATABRICKS_SERVER_HOSTNAME
    http_path = SYNEXYS_DATABRICKS_HTTP_PATH
    token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

    logging.debug(f"Connecting to Databricks at {server_hostname} with HTTP Path {http_path}")
    return sql.connect(server_hostname=server_hostname, http_path=http_path, access_token=token)
