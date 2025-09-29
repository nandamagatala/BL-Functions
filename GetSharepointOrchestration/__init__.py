import azure.functions as func
import logging
import json
from helper_functions import check_job_run_status
from workflow_trigger_using_parms import get_db_connection, trigger_databricks_job, get_params_from_view, start_batch
import time
from datetime import datetime
from typing import List, Dict, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor
from enum import Enum


logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger(__name__)
# Constants
TIMEOUT_MINUTES = 10
POLLING_INTERVAL_SECONDS = 30
ENVIRONMENT = 'dev'

class WorkflowStatus(Enum):
    RUNNING = 'Running'
    SUCCESS = 'Success'
    FAILED = 'Failed'
    TERMINATED = 'Terminated'
    SKIPPED = 'Skipped'

class BatchError(Exception):
    """Base exception for batch processing errors"""
    pass

class DatabricksAPIError(BatchError):
    """Raised when Databricks API calls fail"""
    pass

class DatabaseError(BatchError):
    """Raised when database operations fail"""
    pass


def validate_batch_config(config: Dict) -> Tuple[bool, Optional[str]]:
    """Enhanced validation with better error messages"""
    required_fields = ['batch_id', 'batch_name', 'frequency', 'job_order']
    
    # Check required fields
    for field in required_fields:
        if not config.get(field):
            return False, f"Missing required field: {field}"
    
    # Validate numeric fields
    if config.get('max_parallel_jobs', 0) <= 0:
        return False, "max_parallel_jobs must be greater than 0"
    
    # Validate job_order structure
    job_order = config.get('job_order', [])
    if isinstance(job_order, str):
        try:
            job_order = json.loads(job_order)
        except json.JSONDecodeError:
            return False, "job_order contains invalid JSON"
    
    if not isinstance(job_order, list) or not job_order:
        return False, "job_order must be a non-empty list"
    
    return True, None


def main(req: func.HttpRequest) -> func.HttpResponse:
    batch_execution_id = None
    try:
        batch_id = req.params.get('batch_id')
        
        if not batch_id:
            return func.HttpResponse("batch_id parameter is required", status_code=400)

        batch_config = get_batch_config(batch_id)
        if not batch_config:
            return func.HttpResponse(f"Batch {batch_id} not found or inactive", status_code=404)
        
        # Validate configuration
        is_valid, error_message = validate_batch_config(batch_config)
        if not is_valid:
            return func.HttpResponse(f"Invalid batch configuration: {error_message}", status_code=400)

        job_groups = batch_config['job_order']
        if isinstance(job_groups, str):
            job_groups = json.loads(job_groups)

        # Start batch execution and get the batch_execution_id
        batch_execution_id = start_batch(batch_config, job_groups)
        
        # Count total workflows and update batch log
        total_workflows = count_jobs_in_groups(job_groups)
        update_batch_execution_log(
            batch_execution_id=batch_execution_id,
            status="Running",
            successful_workflows=0,
            failed_workflows=0,
            skipped_workflows=0,
            increment_counts=False  # Set initial values
        )
        
        logging.info(f"Starting batch execution for {total_workflows} total workflows")
        
        # Execute workflow groups sequentially
        batch_failed = False
        failed_layer = None
        total_results = {'successful': 0, 'failed': 0, 'skipped': 0}
        
        for group in job_groups:
            workflows = group['jobs']
            layer = group.get('layer', 'Unknown')
            logging.info(f"Executing workflows in layer {layer}")
            
            try:
                layer_success, layer_results = execute_layer_workflows(
                    workflows,
                    batch_config['max_parallel_jobs'],
                    batch_config['max_retry_count'],
                    batch_config['retry_interval_minutes'],
                    batch_config['batch_id'],
                    batch_config['batch_name'],
                    batch_execution_id,
                    batch_config['frequency']
                )
                
                # Accumulate results
                for key in total_results:
                    total_results[key] += layer_results[key]
                
                if not layer_success:
                    batch_failed = True
                    failed_layer = layer
                    break
                    
                logging.info(f"✅ Successfully completed layer {layer}")
                
            except Exception as e:
                logging.error(f"❌ Critical error in layer {layer}: {str(e)}")
                batch_failed = True
                failed_layer = layer
                break

        # Update final batch status
        if batch_failed:
            error_msg = f"Batch execution failed in layer {failed_layer}"
            update_batch_execution_log(
                batch_execution_id=batch_execution_id,
                status="Failed",
                end_time=datetime.now(),
                error_message=error_msg,
                increment_counts=False
            )
            
            return func.HttpResponse(
                json.dumps({
                    "status": "failed",
                    "message": error_msg,
                    "batch_execution_id": batch_execution_id,
                    "failed_layer": failed_layer,
                    "results": total_results
                }),
                status_code=500
            )
        else:
            update_batch_execution_log(
                batch_execution_id=batch_execution_id,
                status="Success",
                end_time=datetime.now(),
                increment_counts=False
            )
            
            return func.HttpResponse(
                json.dumps({
                    "status": "success",
                    "message": "Batch execution completed successfully",
                    "batch_execution_id": batch_execution_id,
                    "results": total_results
                }),
                status_code=200
            )

    except Exception as e:
        if batch_execution_id:
            update_batch_execution_log(
                batch_execution_id=batch_execution_id,
                status="Failed",
                end_time=datetime.now(),
                error_message=f"Internal server error: {str(e)}",
                increment_counts=False
            )
        logging.error(f"Unexpected error: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "message": "Internal server error",
                "batch_execution_id": batch_execution_id
            }),
            status_code=500
        )


def get_batch_config(batch_id: str) -> Optional[Dict]:
    logging.info(f"Fetching configuration for batch {batch_id}")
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
            active_flag
        FROM beliv_dev.synexis.batch_config
        WHERE batch_id = ? AND active_flag = true
    """
    
    with get_db_connection() as conn, conn.cursor() as cursor:
        cursor.execute(query, (batch_id,))
        row = cursor.fetchone()
        logging.info(f"Fetched batch config: {row}")
        if not row:
            return None
            
        return {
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


def get_workflows_by_layer(batch_id: str) -> Dict[str, List[Dict]]:
    logging.info(f"Getting workflows for batch {batch_id}")
    batch_config = get_batch_config(batch_id)
    if not batch_config:
        return {}
        
    workflows_by_layer = {}
    
    for layer_info in batch_config['job_order']:
        layer = layer_info['layer']
        workflows_by_layer[layer] = []
        
        for job in layer_info['jobs']:
            workflows_by_layer[layer].append({
                'job_id': job['job_id'],
                'workflow_name': job['workflow_name'],
                'description': job['description']
            })
    logging.info(f"Workflows by layer: {workflows_by_layer}")
    return workflows_by_layer


def check_workflow_staleness(workflow_name: str, frequency: str) -> Tuple[bool, Optional[str]]:
    """
    Check if workflow should be skipped due to recent successful execution.
    
    Returns:
        Tuple[bool, str]: (should_skip, reason)
    """
    frequency_hours = {
        'DAILY': 24,
        'WEEKLY': 168,  # 7 * 24
        'MONTHLY': 720  # 30 * 24
    }
    
    hours_threshold = frequency_hours.get(frequency.upper())
    if not hours_threshold:
        logging.warning(f"Unknown frequency '{frequency}', proceeding with execution")
        return False, None
    
    query = """
        SELECT 
            workflow_execution_id,
            end_time,
            TIMESTAMPDIFF(HOUR, end_time, NOW()) as hours_since_completion
        FROM beliv_prd.synexis.workflow_execution_log 
        WHERE workflow_name = ? 
          AND status = ? 
          AND end_time IS NOT NULL
          AND TIMESTAMPDIFF(HOUR, end_time, NOW()) <= ?
        ORDER BY end_time DESC 
        LIMIT 1
    """
    
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (workflow_name, WorkflowStatus.SUCCESS.value, hours_threshold))
                result = cursor.fetchone()
                
                if result:
                    execution_id, end_time, hours_since = result
                    reason = f"Workflow was successfully executed {hours_since} hours ago (execution_id: {execution_id}) within {frequency.lower()} frequency threshold of {hours_threshold} hours"
                    logging.info(f"Skipping workflow {workflow_name}: {reason}")
                    return True, reason
                    
                return False, None
                
    except Exception as e:
        logging.error(f"Error checking workflow staleness: {str(e)}")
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
    Record or update workflow execution status in database.
    If run_id exists, update the record; otherwise, insert new record.
    """
    
    # First, check if the record exists
    check_query = """
        SELECT workflow_execution_id 
        FROM beliv_prd.synexis.workflow_execution_log 
        WHERE workflow_execution_id = ?
    """
    
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Check if record exists
                cursor.execute(check_query, (str(run_id),))
                existing_record = cursor.fetchone()
                
                if existing_record:
                    # Update existing record
                    update_query = """
                        UPDATE beliv_prd.synexis.workflow_execution_log 
                        SET 
                            status = ?,
                            end_time = ?,
                            error_message = ?,
                            is_skipped_due_to_staleness = ?,
                            dependency_check_summary = ?,
                            last_updated_at = ?
                        WHERE workflow_execution_id = ?
                    """
                    
                    cursor.execute(update_query, (
                        status,
                        end_time,
                        error_message,
                        is_skipped_due_to_staleness,
                        dependency_check_summary,
                        datetime.now(),
                        str(run_id)
                    ))
                    logging.debug(f"Updated workflow execution record for run_id {run_id}")
                    
                else:
                    # Insert new record
                    insert_query = """
                        INSERT INTO beliv_prd.synexis.workflow_execution_log (
                            workflow_execution_id,
                            batch_execution_id,
                            workflow_name,
                            status,
                            start_time,
                            end_time,
                            dependency_check_summary,
                            is_skipped_due_to_staleness,
                            error_message,
                            last_updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """
                    
                    cursor.execute(insert_query, (
                        str(run_id),  # workflow_execution_id = run_id
                        batch_execution_id,
                        workflow_name,
                        status,
                        datetime.now() if status == WorkflowStatus.RUNNING.value else None,
                        end_time,
                        dependency_check_summary,
                        is_skipped_due_to_staleness,
                        error_message,
                        datetime.now()
                    ))
                    logging.debug(f"Inserted new workflow execution record for run_id {run_id}")
                
            conn.commit()
            
    except Exception as e:
        logging.error(f"Database error recording workflow execution: {str(e)}")
        raise DatabaseError(f"Failed to record workflow execution: {str(e)}")


def monitor_job_completion(run_id: int, timeout_minutes: int = TIMEOUT_MINUTES) -> bool:
    """Monitor Databricks job completion with timeout"""
    
    # Validate run_id is an integer
    if not isinstance(run_id, int):
        logging.error(f"Invalid run_id type: {type(run_id)}, value: {run_id}")
        return False
        
    logging.info(f"Monitoring job completion for run_id {run_id}")
    start_time = time.time()
    
    while (time.time() - start_time) < (timeout_minutes * 60):
        try:
            status = check_job_run_status(run_id)
            
            if 'state' not in status:
                logging.error(f"Invalid status response: {status}")
                return False
                
            life_cycle_state = status['state'].get('life_cycle_state')
            result_state = status['state'].get('result_state')
            
            logging.debug(f"Job {run_id} - lifecycle: {life_cycle_state}, result: {result_state}")
            
            if life_cycle_state == 'TERMINATED':
                success = result_state == 'SUCCESS'
                logging.info(f"Job {run_id} terminated with result: {result_state}")
                return success
                
        except DatabricksAPIError as e:
            logging.error(f"Error checking job status: {str(e)}")
            # Continue retrying on API errors
            
        except Exception as e:
            logging.error(f"Unexpected error monitoring job {run_id}: {str(e)}", exc_info=True)
            
        time.sleep(POLLING_INTERVAL_SECONDS)
    
    logging.error(f"Job {run_id} timed out after {timeout_minutes} minutes")
    return False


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
    
    Args:
        batch_execution_id: The batch execution ID to update
        status: New status (Running, Completed, Failed)
        end_time: End time if batch is completing
        successful_workflows: Count to add to successful workflows
        failed_workflows: Count to add to failed workflows
        skipped_workflows: Count to add to skipped workflows
        error_message: Error message if batch failed
        increment_counts: If True, increment counts; if False, set absolute values
    """
    try:
        if increment_counts:
            # Increment existing counts
            update_query = """
                UPDATE beliv_prd.synexis.batch_execution_log 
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
            update_query = """
                UPDATE beliv_prd.synexis.batch_execution_log 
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
                cursor.execute(update_query, (
                    status,
                    end_time,
                    successful_workflows,
                    failed_workflows,
                    skipped_workflows,
                    error_message,
                    datetime.now(),
                    batch_execution_id
                ))
            conn.commit()
            
        logging.info(f"Updated batch execution log for {batch_execution_id}: "
                    f"status={status}, success={successful_workflows}, "
                    f"failed={failed_workflows}, skipped={skipped_workflows}")
            
    except Exception as e:
        logging.error(f"Failed to update batch execution log: {str(e)}")
        raise DatabaseError(f"Failed to update batch execution log: {str(e)}")


def count_jobs_in_groups(job_groups: List[Dict]) -> int:
    """Count total jobs across all workflow groups"""
    total = 0
    for group in job_groups:
        jobs = group.get('jobs', [])
        total += len(jobs)
    return total


def execute_layer_workflows(
    workflows: List[Dict], 
    max_parallel: int, 
    max_retries: int, 
    retry_interval: int, 
    batch_id: str, 
    batch_name: str, 
    batch_execution_id: str, 
    frequency: str
) -> Tuple[bool, Dict[str, int]]:
    """
    Execute workflows in parallel with controlled parallelism. 
    Returns (success, counts) where counts contains workflow execution results.
    """
    logging.info(f"Executing {len(workflows)} workflows with max parallelism {max_parallel}")
    
    # Track workflow execution results
    execution_results = {
        'successful': 0,
        'failed': 0,
        'skipped': 0
    }
    
    # For debugging - execute single workflow
    result = execute_workflow_with_retry(
        workflows[0], max_retries, retry_interval, 
        batch_id, batch_name, batch_execution_id, frequency
    )
    
    if result == 'success':
        execution_results['successful'] = 1
    elif result == 'skipped':
        execution_results['skipped'] = 1
    else:
        execution_results['failed'] = 1
        
    # Update batch execution log with layer results
    update_batch_execution_log(
        batch_execution_id=batch_execution_id,
        successful_workflows=execution_results['successful'],
        failed_workflows=execution_results['failed'],
        skipped_workflows=execution_results['skipped'],
        increment_counts=True
    )
    
    # Return success if no failures
    layer_success = execution_results['failed'] == 0
    logging.info(f"Layer execution results: {execution_results}, success: {layer_success}")
    
    return layer_success, execution_results
    
    # TODO: Uncomment for parallel execution
    '''
    with ThreadPoolExecutor(max_workers=max_parallel) as executor:
        futures = []
        for workflow in workflows:
            futures.append(
                executor.submit(
                    execute_workflow_with_retry,
                    workflow, max_retries, retry_interval,
                    batch_id, batch_name, batch_execution_id, frequency
                )
            )
            logging.info(f"Submitted workflow {workflow['workflow_name']} for execution")

        # Wait for all workflows and collect results
        for i, future in enumerate(futures):
            try:
                result = future.result()
                if result == 'success':
                    execution_results['successful'] += 1
                elif result == 'skipped':
                    execution_results['skipped'] += 1
                else:
                    execution_results['failed'] += 1
                    
            except Exception as e:
                workflow_name = workflows[i]['workflow_name']
                logging.error(f"Exception in workflow {workflow_name}: {str(e)}")
                execution_results['failed'] += 1
        
        # Update batch execution log with layer results
        update_batch_execution_log(
            batch_execution_id=batch_execution_id,
            successful_workflows=execution_results['successful'],
            failed_workflows=execution_results['failed'],
            skipped_workflows=execution_results['skipped'],
            increment_counts=True
        )
        
        layer_success = execution_results['failed'] == 0
        return layer_success, execution_results
    '''


def execute_workflow_with_retry(
    workflow: Dict, 
    max_retries: int, 
    retry_interval: int, 
    batch_id: str, 
    batch_name: str, 
    batch_execution_id: str, 
    frequency: str
) -> str:
    """
    Execute a workflow with retry logic and staleness checking.
    Returns 'success', 'failed', or 'skipped'
    """
    workflow_name = workflow['workflow_name']
    logging.info(f"Starting execution check for workflow {workflow_name}")
    
    # Check if workflow should be skipped due to recent execution
    should_skip, skip_reason = check_workflow_staleness(workflow_name, frequency)
    
    if should_skip:
        # Record skip in database
        record_workflow_execution(
            batch_execution_id=batch_execution_id,
            workflow_name=workflow_name,
            run_id=0,  # Use 0 for skipped workflows
            status=WorkflowStatus.SKIPPED.value,
            end_time=datetime.now(),
            error_message=skip_reason,
            is_skipped_due_to_staleness=True
        )
        logging.info(f"✅ Skipped workflow {workflow_name} due to staleness")
        return 'skipped'
    
    # Proceed with normal execution
    retry_count = 0
    run_id = None
    last_error = None
    
    while retry_count <= max_retries:
        try:
            params_map = get_params_from_view(workflow_name, ENVIRONMENT)
            if not params_map:
                error_msg = f"No parameters found for workflow {workflow_name}"
                logging.error(error_msg)
                last_error = error_msg
                break

            logging.info(f"🚀 Triggering workflow {workflow['job_id']} for batch {batch_id} (attempt {retry_count + 1})")
            
            # Fix: Handle the response from trigger_databricks_job properly
            trigger_response = trigger_databricks_job(workflow, ENVIRONMENT, params_map, batch_id, batch_execution_id)
            
            # Extract run_id from response
            if isinstance(trigger_response, dict):
                run_id = trigger_response.get('run_id')
                if not run_id:
                    # Fallback to number_in_job if run_id not found
                    run_id = trigger_response.get('number_in_job')
            elif isinstance(trigger_response, int):
                run_id = trigger_response
            else:
                logging.error(f"Unexpected response type from trigger_databricks_job: {type(trigger_response)}")
                last_error = f"Invalid response from trigger_databricks_job: {trigger_response}"
                break
            
            if not run_id:
                logging.error(f"No run_id found in trigger response: {trigger_response}")
                last_error = f"No run_id in response: {trigger_response}"
                break
                
            logging.info(f"Extracted run_id: {run_id} from response: {trigger_response}")
            
            # Record execution start
            record_workflow_execution(
                batch_execution_id=batch_execution_id,
                workflow_name=workflow_name,
                run_id=run_id,
                status=WorkflowStatus.RUNNING.value
            )
            
            logging.info(f"Triggered job {workflow_name} with run_id {run_id}")
            
            # Monitor job completion - now passing the integer run_id
            success = monitor_job_completion(run_id)
            logging.info(f"Job {workflow_name} completed with success={success}")
            
            if success:
                # Update record with success status
                record_workflow_execution(
                    batch_execution_id=batch_execution_id,
                    workflow_name=workflow_name,
                    run_id=run_id,
                    status=WorkflowStatus.SUCCESS.value,
                    end_time=datetime.now()
                )
                logging.info(f"✅ Workflow {workflow_name} completed successfully")
                return 'success'
                
            # Job failed, prepare for retry
            retry_count += 1
            last_error = f"Job execution failed (run_id: {run_id})"
            if retry_count <= max_retries:
                logging.warning(f"🔄 Retrying workflow {workflow_name} in {retry_interval} minutes")
                time.sleep(retry_interval * 60)
            
        except Exception as e:
            last_error = str(e)
            logging.error(f"❌ Error executing workflow {workflow_name}: {str(e)}", exc_info=True)
            retry_count += 1
            if retry_count <= max_retries:
                logging.info(f"🔄 Retrying after exception in {retry_interval} minutes")
                time.sleep(retry_interval * 60)
            
    # Record final failure after all retries exhausted
    if run_id:
        record_workflow_execution(
            batch_execution_id=batch_execution_id,
            workflow_name=workflow_name,
            run_id=run_id,
            status=WorkflowStatus.FAILED.value,
            end_time=datetime.now(),
            error_message=f"Failed after {max_retries + 1} attempts. Last error: {last_error}"
        )
    
    logging.error(f"❌ Workflow {workflow_name} failed after {max_retries + 1} attempts")
    return 'failed'
