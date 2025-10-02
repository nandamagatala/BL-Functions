import azure.functions as func
import logging
import json
import time
from datetime import datetime
from typing import List, Dict, Optional, Tuple
from enum import Enum
import uuid
import databricks.sql as sql
import requests
from dotenv import load_dotenv


# Constants
ENVIRONMENT = 'dev'
SYNEXYS_DATABRICKS_SERVER_HOSTNAME = 'adb-2702793180102599.19.azuredatabricks.net'
SYNEXYS_DATABRICKS_ACCESS_TOKEN = 'dapiaab2025d5b525ac13cbe25448bb2c03b-3'
SYNEXYS_DATABRICKS_HTTP_PATH = '/sql/1.0/warehouses/87c4789c76dbf319'


class DatabaseError(Exception):
    """Raised when database operations fail"""
    pass


class WorkflowStatus(Enum):
    RUNNING = 'Running'
    SUCCESS = 'Success'
    FAILED = 'Failed'
    TERMINATED = 'Terminated'
    SKIPPED = 'Skipped'

def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    Handles both batch initialization and individual workflow triggering
    """
    try:
        req_body = req.get_json()
        action = req_body.get('action')  # 'initialize_batch' or 'trigger_workflows'
        
        if action == 'initialize_batch':
            return initialize_batch(req_body)
        elif action == 'trigger_workflows':
            return trigger_workflows(req_body)
        else:
            return func.HttpResponse(
                json.dumps({"error": "Invalid action. Use 'initialize_batch' or 'trigger_workflows'"}),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )
            
    except Exception as e:
        logging.error(f"Error in BatchInitiator: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "message": str(e)
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def initialize_batch(req_body: dict) -> func.HttpResponse:
    """Initialize a new batch execution"""
    try:
        batch_id = req_body.get('batch_id')
        if not batch_id:
            return func.HttpResponse(
                json.dumps({"error": "batch_id is required"}),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # Get batch configuration
        batch_config = get_batch_config(batch_id)
        if not batch_config:
            return func.HttpResponse(
                json.dumps({"error": f"Batch configuration not found for batch_id: {batch_id}"}),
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
            ]
        }

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"Error initializing batch: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "message": f"Failed to initialize batch: {str(e)}"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def trigger_workflows(req_body: dict) -> func.HttpResponse:
    """Trigger workflows in a layer with staggered execution"""
    try:
        batch_execution_id = req_body.get('batch_execution_id')
        workflows = req_body.get('workflows', [])
        layer = req_body.get('layer', 'Unknown')
        batch_config = req_body.get('batch_config', {})
        
        if not batch_execution_id or not workflows:
            return func.HttpResponse(
                json.dumps({"error": "batch_execution_id and workflows are required"}),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"Triggering {len(workflows)} workflows in layer {layer}")

        triggered_workflows = []
        failed_workflows = []
        skipped_workflows = []

        # Process each workflow with staggered delays
        for i, workflow in enumerate(workflows):
            try:
                # Add delay between workflow triggers to reduce database conflicts
                if i > 0:
                    delay = min(2.0 + i * 1.0, 10.0)  # Progressive delay up to 10 seconds
                    logging.info(f"Staggered delay: {delay:.1f}s before triggering {workflow['workflow_name']}")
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
                logging.error(f"Error triggering workflow {workflow.get('workflow_name', 'Unknown')}: {str(e)}")
                failed_workflows.append({
                    'workflow_name': workflow.get('workflow_name', 'Unknown'),
                    'error': str(e)
                })

        # Return summary for Logic App to process
        response_data = {
            "status": "completed",
            "layer": layer,
            "triggered_count": len(triggered_workflows),
            "skipped_count": len(skipped_workflows),
            "failed_count": len(failed_workflows),
            "triggered_workflows": triggered_workflows,
            "skipped_workflows": skipped_workflows,
            "failed_workflows": failed_workflows
        }

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"Error triggering workflows: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "message": f"Failed to trigger workflows: {str(e)}"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def trigger_single_workflow(workflow: dict, batch_execution_id: str, batch_config: dict) -> dict:
    """Trigger a single workflow and return its status"""
    workflow_name = workflow['workflow_name']
    
    try:
        # Check staleness
        should_skip, skip_reason = check_workflow_staleness(
            workflow_name, 
            batch_config.get('frequency', 'DAILY')
        )
        
        if should_skip:
            # Record skip
            record_workflow_execution(
                batch_execution_id=batch_execution_id,
                workflow_name=workflow_name,
                run_id=0,
                status=WorkflowStatus.SKIPPED.value,
                end_time=datetime.now(),
                error_message=skip_reason,
                is_skipped_due_to_staleness=True
            )
            return {
                "status": "skipped",
                "reason": skip_reason
            }

        # Get and validate parameters
        params_map = get_params_from_view(workflow_name, ENVIRONMENT)
        if not params_map:
            raise Exception(f"No parameters found for workflow {workflow_name}")

        validated_params = validate_workflow_parameters(workflow_name, params_map)
        if not validated_params:
            raise Exception(f"Parameter validation failed for workflow {workflow_name}")

        # Trigger the workflow
        trigger_response = trigger_databricks_job(
            workflow, 
            ENVIRONMENT, 
            validated_params, 
            batch_config['batch_id'], 
            batch_execution_id
        )

        # Extract run_id
        run_id: int = None
        if isinstance(trigger_response, dict):
            run_id = trigger_response.get('run_id') or trigger_response.get('number_in_job')
        elif isinstance(trigger_response, int):
            run_id = trigger_response

        if not run_id:
            raise Exception(f"No run_id found in trigger response: {trigger_response}")

        # Record execution start
        record_workflow_execution(
            batch_execution_id=batch_execution_id,
            workflow_name=workflow_name,
            run_id=run_id,
            status=WorkflowStatus.RUNNING.value
        )

        logging.info(f"Successfully triggered workflow {workflow_name} with run_id {run_id}")
        
        return {
            "status": "triggered",
            "run_id": run_id
        }

    except Exception as e:
        logging.error(f"Failed to trigger workflow {workflow_name}: {str(e)}")
        return {
            "status": "failed",
            "error": str(e)
        }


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
        FROM beliv_prd.synexis.batch_config
        WHERE batch_id = %s AND active_flag = true
    """
    
    field_names = [
        'batch_id', 'batch_name', 'frequency', 'description',
        'max_parallel_jobs', 'max_retry_count', 'retry_interval_minutes',
        'job_order', 'active_flag'
    ]
    
    with get_db_connection() as conn, conn.cursor() as cursor:
        cursor.execute(query, (batch_id,))
        row = cursor.fetchone()
        logging.info(f"Fetched batch config: {row}")
        
        if not row:
            return None
        
        # Use safe conversion
        config = safe_dict_from_row(row, field_names)
        logging.info(f"Converted config: {config}")
        
        return config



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
        WHERE workflow_name = %s 
          AND status = %s 
          AND end_time IS NOT NULL
          AND TIMESTAMPDIFF(HOUR, end_time, NOW()) <= %s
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



def validate_workflow_parameters(workflow_name: str, params_map: dict) -> dict:
    """
    Validate that the parameters retrieved are for the correct workflow.
    Returns validated parameters or None if validation fails.
    """
    if not params_map or not isinstance(params_map, dict):
        logging.error(f"Invalid params_map type: {type(params_map)}")
        return None
    
    validated_params = {}
    
    for task_name, task_params in params_map.items():
        if not isinstance(task_params, dict):
            logging.warning(f"Task {task_name} has non-dict parameters: {type(task_params)}")
            continue
        
        # Check if the task parameters contain workflow_name
        param_workflow_name = task_params.get('workflow_name')
        
        if param_workflow_name:
            # Allow for slight variations in workflow names
            expected_variations = [
                workflow_name,
                workflow_name.replace('wf_', ''),  # Remove wf_ prefix
                workflow_name.replace('_', ''),     # Remove underscores
                param_workflow_name.replace('_', '') # Compare without underscores
            ]
            
            param_workflow_clean = param_workflow_name.replace('_', '')
            workflow_name_clean = workflow_name.replace('_', '')
            
            if param_workflow_clean.lower() != workflow_name_clean.lower():
                logging.error(f"Parameter workflow name mismatch for task {task_name}:")
                logging.error(f"  Expected: {workflow_name}")
                logging.error(f"  Got: {param_workflow_name}")
                logging.error(f"  Expected clean: {workflow_name_clean}")
                logging.error(f"  Got clean: {param_workflow_clean}")
                return None
            else:
                logging.debug(f"Workflow name validation passed for task {task_name}")
        
        # Add the validated task parameters
        validated_params[task_name] = task_params
        logging.debug(f"Validated task {task_name} with {len(task_params)} parameters")
    
    if not validated_params:
        logging.error(f"No valid parameters found for workflow {workflow_name}")
        return None
    
    logging.info(f"Parameter validation successful for {workflow_name}: {len(validated_params)} tasks validated")
    return validated_params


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
        WHERE workflow_execution_id = %s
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
                            status = %s,
                            end_time = %s,
                            error_message = %s,
                            is_skipped_due_to_staleness = %s,
                            dependency_check_summary = %s,
                            last_updated_at = %s
                        WHERE workflow_execution_id = %s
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
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
                    status = COALESCE(%s, status),
                    end_time = COALESCE(%s, end_time),
                    successful_workflows = successful_workflows + %s,
                    failed_workflows = failed_workflows + %s,
                    skipped_workflows = skipped_workflows + %s,
                    error_message = COALESCE(%s, error_message),
                    last_updated_at = %s
                WHERE batch_execution_id = %s
            """
        else:
            # Set absolute values
            update_query = """
                UPDATE beliv_prd.synexis.batch_execution_log 
                SET 
                    status = COALESCE(%s, status),
                    end_time = COALESCE(%s, end_time),
                    successful_workflows = %s,
                    failed_workflows = %s,
                    skipped_workflows = %s,
                    error_message = COALESCE(%s, error_message),
                    last_updated_at = %s
                WHERE batch_execution_id = %s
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




# --------------------------- Trigger Databricks Job -----------------------------
def trigger_databricks_job(workflow: dict, env: str, task_params: dict, batch_id: str, batch_execution_id: str = None):
    databricks_instance = 'https://' + SYNEXYS_DATABRICKS_SERVER_HOSTNAME
    databricks_token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

    if not databricks_instance or not databricks_token:
        raise ValueError("Databricks instance or token is missing")

    job_id = workflow['job_id']
    # Start building notebook_params with job-wide parameters
    notebook_params = {
        "workflow_name": workflow['workflow_name'],
        "env": env,
        "batch_execution_id": batch_execution_id,
        "workflow_job_id": job_id
    }

    logging.info(f"Preparing to trigger job_id={job_id} for workflow '{workflow['workflow_name']}' with env='{env}' and batch_id='{batch_id}'")
    
    # Debug: logging.info task_params structure
    logging.info(f"task_params type: {type(task_params)}")
    logging.info(f"task_params content: {task_params}")

    # Handle task_params safely
    if task_params and isinstance(task_params, dict):
        for task_key, params in task_params.items():
            logging.info(f"Processing task: {task_key}, params type: {type(params)}, content: {params}")
            
            if not params:
                logging.info(f"Skipping task `{task_key}` – no parameters provided")
                continue

            # Ensure params is a dictionary
            if isinstance(params, dict):
                for param_name, param_value in params.items():
                    # Optionally log duplicates
                    if param_name in notebook_params:
                        logging.info(f"Overwriting parameter `{param_name}` from task `{task_key}`")
                    notebook_params[param_name] = param_value
            elif isinstance(params, list):
                # Handle list of tuples
                logging.info(f"Converting list parameters for task {task_key}")
                for item in params:
                    if isinstance(item, tuple) and len(item) == 2:
                        param_name, param_value = item
                        notebook_params[str(param_name)] = str(param_value)
            else:
                logging.error(f"Task {task_key} has unexpected parameter type: {type(params)}")
                continue
    else:
        logging.warning("No valid task_params provided or task_params is not a dictionary")

    payload = {
        "job_id": int(job_id),
        "notebook_params": notebook_params
    }

    logging.info("Final payload:")
    logging.info(json.dumps(payload, indent=2))

    headers = {
        "Authorization": f"Bearer {databricks_token}",
        "Content-Type": "application/json"
    }

    logging.info(f"Triggering Databricks Job {job_id} with payload: {json.dumps(payload, indent=2)}")
    response = requests.post(
        f"{databricks_instance}/api/2.1/jobs/run-now",
        json=payload,
        headers=headers,
        verify=False
    )
    response.raise_for_status()
    return response.json()


def get_params_from_view(workflow_name: str, env: str, task_name: str = None):
    query = f"""
        SELECT task_name, final_params_map
        FROM beliv_prd.synexis.v_resolved_params
        WHERE workflow_name = %s AND env = %s
        {"AND task_name = %s" if task_name else ""}
    """

    # logging.info query + params before execution
    params = (workflow_name, env, task_name) if task_name else (workflow_name, env)
    logging.info("Executing query:")
    logging.info(query.strip())
    logging.info("With parameters:", params)

    try:
        with get_db_connection() as conn, conn.cursor() as cursor:
            cursor.execute(query, params)
            rows = cursor.fetchall()

            logging.info("Query result:", rows)

            if not rows:
                logging.warning(f"No parameters found for workflow {workflow_name} in environment {env}")
                return None

            # Convert the results properly
            result = {}
            for row in rows:
                task_name = row[0]
                final_params_raw = row[1]  # This is a list of tuples
                
                logging.info(f"Processing task {task_name}, final_params_raw type: {type(final_params_raw)}")
                logging.info(f"Raw value: {final_params_raw}")
                
                # Convert list of tuples to dictionary
                if isinstance(final_params_raw, list):
                    params_dict = {}
                    for item in final_params_raw:
                        if isinstance(item, tuple) and len(item) == 2:
                            # It's a (key, value) tuple
                            key, value = item
                            params_dict[str(key)] = str(value)
                        elif isinstance(item, dict):
                            # It's already a dict, merge it
                            params_dict.update(item)
                    result[task_name] = params_dict
                elif isinstance(final_params_raw, dict):
                    # Already a dictionary
                    result[task_name] = final_params_raw
                else:
                    # Unknown format, set empty dict
                    logging.warning(f"Unknown parameter format for task {task_name}: {type(final_params_raw)}")
                    result[task_name] = {}
                
                logging.info(f"Converted params for task {task_name}: {result[task_name]}")
            
            logging.info(f"Retrieved parameters for {len(result)} tasks in workflow {workflow_name}")
            return result
            
    except Exception as e:
        logging.error(f"Database error getting parameters for workflow {workflow_name}: {str(e)}", exc_info=True)
        return None


def start_batch(batch_config: dict, workflows: list):
    
    # Generate unique batch_id
    batch_execution_id = f"BATCH_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    
    total_jobs = sum(len(g.get('jobs', [])) for g in workflows)  # assumes already a list

    batch_name = batch_config['batch_name']

    logging.info(f"Starting batch '{batch_name}' with ID: {batch_execution_id} containing {total_jobs} jobs")

    with get_db_connection() as conn, conn.cursor() as cursor:
        # Insert batch record only
        cursor.execute("""
            INSERT INTO beliv_prd.synexis.batch_execution_log
            (batch_execution_id, batch_name, start_time, status,
             total_workflows, successful_workflows, failed_workflows,
             skipped_workflows, last_updated_at)
            VALUES (%s, %s, current_timestamp(), 'Running', %s, 0, 0, 0, current_timestamp())
        """, (batch_execution_id, batch_name, total_jobs))
        conn.commit()
        logging.info(f"Inserted batch record with batch_id={batch_execution_id}")
    

    return batch_execution_id

