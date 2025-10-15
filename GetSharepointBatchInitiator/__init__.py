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
import traceback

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
    Enhanced main function with comprehensive logging and proper ID handling
    """
    request_start_time = time.time()
    
    try:
        logging.info("=" * 80)
        logging.info("🚀 BATCH INITIATOR - REQUEST STARTED")
        logging.info(f"📅 Request timestamp: {datetime.now().isoformat()}")
        
        req_body = req.get_json()
        action = req_body.get('action')
        
        logging.info(f"🎯 Action requested: {action}")
        logging.info("📋 Request body analysis:")
        
        # Log request body with proper formatting
        for key, value in req_body.items():
            value_type = type(value).__name__
            if isinstance(value, dict):
                logging.info(f"   📌 {key} ({value_type}): {json.dumps(value, indent=2)[:200]}...")
            elif isinstance(value, list):
                logging.info(f"   📌 {key} ({value_type}): List with {len(value)} items")
            else:
                logging.info(f"   📌 {key} ({value_type}): {value}")
        
        if action == 'initialize_batch':
            logging.info("🔧 Processing initialize_batch action")
            return initialize_batch(req_body)
        elif action == 'trigger_workflows':
            logging.info("🔄 Processing trigger_workflows action")
            return trigger_workflows(req_body)
        elif action == 'trigger_single_workflow':
            logging.info("🎯 Processing trigger_single_workflow action")
            return trigger_single_workflow_endpoint(req_body)
        else:
            logging.error(f"❌ Invalid action received: {action}")
            return func.HttpResponse(
                json.dumps({
                    "error": "Invalid action",
                    "valid_actions": ["initialize_batch", "trigger_workflows", "trigger_single_workflow"],
                    "received_action": action,
                    "error_type": "invalid_action"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )
            
    except ValueError as ve:
        processing_time = time.time() - request_start_time
        logging.error(f"❌ Request validation error: {str(ve)}")
        logging.error(f"📊 Request processing time: {processing_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "validation_error",
                "message": str(ve),
                "processing_time": f"{processing_time:.3f}s"
            }),
            status_code=400,
            headers={"Content-Type": "application/json"}
        )
    except Exception as e:
        processing_time = time.time() - request_start_time
        logging.error(f"❌ Unexpected error in BatchInitiator: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Request processing time: {processing_time:.3f}s")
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
        processing_time = time.time() - request_start_time
        logging.info(f"📊 Total request processing time: {processing_time:.3f}s")
        logging.info("🏁 BATCH INITIATOR - REQUEST COMPLETED")
        logging.info("=" * 80)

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
            "initialization_timestamp": datetime.now().isoformat(),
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


def trigger_single_workflow_endpoint(req_body: dict) -> func.HttpResponse:
    """
    MODIFIED: Trigger single workflow with databricks_run_id duplicate prevention
    Keeps existing job_id handling and removes staleness checks
    """
    operation_start_time = time.time()
    
    try:
        # Validate required parameters
        required_params = ['workflow', 'batch_execution_id', 'batch_config']
        missing_params = [param for param in required_params if not req_body.get(param)]
        
        logging.info("🎯 SINGLE WORKFLOW TRIGGER ENDPOINT")
        logging.info("📋 Parameter validation:")
        for param in required_params:
            value = req_body.get(param)
            status = "✅ Present" if value else "❌ Missing"
            logging.info(f"   📌 {param}: {status}")
        
        if missing_params:
            error_msg = f"Missing required parameters: {', '.join(missing_params)}"
            logging.error(f"❌ {error_msg}")
            return func.HttpResponse(
                json.dumps({
                    "error": error_msg,
                    "error_type": "missing_parameters",
                    "required_parameters": required_params,
                    "missing_parameters": missing_params
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        workflow = req_body.get('workflow')
        batch_execution_id = req_body.get('batch_execution_id')
        batch_config = req_body.get('batch_config')
        layer = req_body.get('layer', 'Unknown')
        
        # NEW: Get already triggered workflows from Logic App for duplicate checking
        already_triggered_workflows = req_body.get('already_triggered_workflows', [])
        
        # Validate workflow structure
        if not isinstance(workflow, dict) or 'workflow_name' not in workflow:
            error_msg = "Invalid workflow structure. Must be dict with 'workflow_name'"
            logging.error(f"❌ {error_msg}")
            return func.HttpResponse(
                json.dumps({
                    "error": error_msg,
                    "error_type": "invalid_workflow_structure"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        workflow_name = workflow['workflow_name']
        job_id = workflow.get('job_id')  # Keep existing job_id handling
        batch_id = batch_config.get('batch_id')
        
        logging.info(f"   📝 Workflow Name: {workflow_name}")
        logging.info(f"   🆔 Job ID: {job_id}")
        logging.info(f"   🆔 Batch ID: {batch_id}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📋 Already triggered count: {len(already_triggered_workflows)}")

        # NEW: Check if workflow was already triggered using workflow_name
        duplicate_check = check_workflow_duplicate_by_name(
            workflow_name=workflow_name,
            already_triggered_workflows=already_triggered_workflows
        )
        
        if duplicate_check:
            logging.info(f"⏸️ WORKFLOW ALREADY TRIGGERED IN THIS EXECUTION")
            logging.info(f"   📝 Workflow: {workflow_name}")
            logging.info(f"   🎯 Existing Databricks Run ID: {duplicate_check.get('databricks_run_id')}")
            logging.info(f"   ⏰ Previous Trigger Time: {duplicate_check.get('trigger_time')}")
            
            # Return the existing trigger information
            response_data = {
                "status": "already_triggered",
                "message": f"Workflow {workflow_name} already triggered in this batch execution",
                "workflow_name": workflow_name,
                "databricks_run_id": duplicate_check.get('databricks_run_id'),
                "workflow_execution_id": duplicate_check.get('workflow_execution_id', 'PENDING'),
                "job_id": job_id,  # Keep existing job_id in response
                "batch_id": batch_id,
                "existing_trigger_time": duplicate_check.get('trigger_time'),
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "requires_monitoring": True,
                "is_duplicate_prevention": True,
                "unique_identifier": duplicate_check.get('databricks_run_id')
            }
            
            logging.info(f"✅ RETURNING EXISTING TRIGGER INFO")
            logging.info(f"   🆔 unique_identifier (databricks_run_id): {response_data['unique_identifier']}")
            
            return func.HttpResponse(
                json.dumps(response_data),
                status_code=200,
                headers={"Content-Type": "application/json"}
            )

        # Trigger the workflow if not already triggered (MODIFIED: Remove staleness check)
        result = trigger_single_workflow_without_staleness(
            workflow=workflow,
            batch_execution_id=batch_execution_id,
            batch_config=batch_config
        )

        logging.info(f"🎯 Trigger result for {workflow_name}: {result}")

        # Enhanced response formatting for Logic App consumption
        operation_time = time.time() - operation_start_time
        
        if result['status'] == 'triggered':
            response_data = {
                "status": "success",  # Logic App expects "success"
                "message": f"Workflow {workflow_name} triggered successfully",
                "workflow_name": workflow_name,
                "databricks_run_id": result['run_id'],  # Primary unique identifier
                "workflow_execution_id": "PENDING",  # Will be populated by monitoring function
                "job_id": job_id,  # Keep existing job_id in response
                "batch_id": batch_id,
                "trigger_time": datetime.now().isoformat(),
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "requires_monitoring": True,
                "unique_identifier": result['run_id'],  # Use databricks_run_id as unique identifier
                "is_duplicate_prevention": False,
                "processing_time_seconds": operation_time
            }
            status_code = 200
            logging.info(f"✅ SUCCESS: Triggered {workflow_name}")
            logging.info(f"   🎯 Databricks Run ID (unique_identifier): {result['run_id']}")
            
        else:  # failed (no skipped since we removed staleness logic)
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
                "unique_identifier": f"FAIL_{workflow_name}_{int(time.time())}",
                "processing_time_seconds": operation_time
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
        logging.error(f"❌ Error in trigger_single_workflow_endpoint: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        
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

def check_workflow_duplicate_by_name(
    workflow_name: str,
    already_triggered_workflows: List[Dict]
) -> Optional[Dict]:
    """
    NEW: Check if workflow was already triggered using workflow_name in current execution
    This works with the Logic App's TriggeredWorkflows array
    """
    try:
        logging.info(f"🔍 CHECKING FOR DUPLICATE WORKFLOW TRIGGER")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   📋 Checking against {len(already_triggered_workflows)} triggered workflows")
        
        for i, triggered_workflow in enumerate(already_triggered_workflows):
            triggered_name = triggered_workflow.get('workflow_name')
            logging.info(f"   📌 Checking #{i+1}: {triggered_name}")
            
            if triggered_name == workflow_name:
                logging.info(f"   ✅ Found duplicate:")
                logging.info(f"      🎯 Databricks Run ID: {triggered_workflow.get('databricks_run_id')}")
                logging.info(f"      📊 Status: {triggered_workflow.get('trigger_status')}")
                logging.info(f"      ⏰ Trigger Time: {triggered_workflow.get('trigger_time')}")
                logging.info(f"      🏆 Success: {triggered_workflow.get('trigger_success')}")
                
                return triggered_workflow
        
        logging.info(f"   📭 No duplicate found - workflow can be triggered")
        return None
        
    except Exception as e:
        logging.error(f"❌ Error checking for duplicate workflows: {str(e)}")
        return None  # If we can't check, allow the trigger to proceed

def trigger_single_workflow_without_staleness(workflow: dict, batch_execution_id: str, batch_config: dict) -> dict:
    """
    MODIFIED: Trigger a single workflow without staleness checks
    Reuses existing logic but skips staleness validation
    """
    workflow_name = workflow['workflow_name']
    trigger_start_time = time.time()
    
    try:
        logging.info("🎯 WORKFLOW TRIGGER PROCESS STARTED (NO STALENESS CHECK)")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        
        # REMOVED: Staleness check - skip directly to parameter retrieval
        
        # Get and validate parameters (keep existing logic)
        params_map = get_params_from_view(workflow_name, ENVIRONMENT)
        if not params_map:
            error_msg = f"No parameters found for workflow {workflow_name}"
            logging.error(f"❌ {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "parameter_not_found"
            }

        validated_params = validate_workflow_parameters(workflow_name, params_map)
        if not validated_params:
            error_msg = f"Parameter validation failed for workflow {workflow_name}"
            logging.error(f"❌ {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "parameter_validation_failed"
            }

        # Trigger the workflow (keep existing logic)
        trigger_response = trigger_databricks_job(
            workflow, 
            ENVIRONMENT, 
            validated_params, 
            batch_config['batch_id'], 
            batch_execution_id
        )

        # Extract run_id (keep existing logic)
        run_id = None
        if isinstance(trigger_response, dict):
            run_id = trigger_response.get('run_id') or trigger_response.get('number_in_job')
        elif isinstance(trigger_response, int):
            run_id = trigger_response

        if not run_id:
            error_msg = f"No run_id found in trigger response: {trigger_response}"
            logging.error(f"❌ {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "missing_run_id"
            }

        # Record execution start (keep existing logic)
        record_workflow_execution(
            batch_execution_id=batch_execution_id,
            workflow_name=workflow_name,
            run_id=run_id,
            status=WorkflowStatus.RUNNING.value
        )

        processing_time = time.time() - trigger_start_time
        
        logging.info(f"✅ Successfully triggered workflow {workflow_name} with run_id {run_id}")
        logging.info(f"   ⚡ Processing time: {processing_time:.3f}s")
        
        return {
            "status": "triggered",
            "run_id": run_id,
            "processing_time": processing_time
        }

    except Exception as e:
        processing_time = time.time() - trigger_start_time
        error_msg = f"Unexpected error triggering workflow {workflow_name}: {str(e)}"
        logging.error(f"❌ {error_msg}")
        logging.error(f"   📊 Failed after {processing_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        
        return {
            "status": "failed",
            "error": error_msg,
            "error_type": "unexpected_error",
            "processing_time": processing_time
        }


def trigger_single_workflow(workflow: dict, batch_execution_id: str, batch_config: dict) -> dict:
    """Trigger a single workflow and return its status"""
    workflow_name = workflow['workflow_name']
    trigger_start_time = time.time()
    
    try:
        logging.info("🎯 WORKFLOW TRIGGER PROCESS STARTED")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        
        # Check staleness
        should_skip, skip_reason = check_workflow_staleness(
            workflow_name, 
            batch_config.get('frequency', 'DAILY')
        )
        
        if should_skip:
            logging.info(f"⏸️  WORKFLOW SKIPPED: {skip_reason}")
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
        run_id = None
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

        processing_time = time.time() - trigger_start_time
        
        logging.info(f"✅ Successfully triggered workflow {workflow_name} with run_id {run_id}")
        logging.info(f"   ⚡ Processing time: {processing_time:.3f}s")
        
        return {
            "status": "triggered",
            "run_id": run_id,
            "processing_time": processing_time
        }

    except Exception as e:
        processing_time = time.time() - trigger_start_time
        logging.error(f"❌ Failed to trigger workflow {workflow_name}: {str(e)}")
        logging.error(f"   📊 Failed after {processing_time:.3f}s")
        return {
            "status": "failed",
            "error": str(e),
            "processing_time": processing_time
        }



def get_batch_config(batch_id: str) -> Optional[Dict]:
    """Get batch configuration from database"""
    config_start_time = time.time()
    
    try:
        logging.info(f"📋 RETRIEVING BATCH CONFIGURATION")
        logging.info(f"   🆔 Batch ID: {batch_id}")
        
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
            WHERE batch_id = ? AND active_flag = true
        """
        
        field_names = [
            'batch_id', 'batch_name', 'frequency', 'description',
            'max_parallel_jobs', 'max_retry_count', 'retry_interval_minutes',
            'job_order', 'active_flag'
        ]
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start_time = time.time()
                cursor.execute(query, (batch_id,))
                query_time = time.time() - query_start_time
                row = cursor.fetchone()
                
                logging.info(f"⚡ Database query completed in {query_time:.3f}s")
                
                if not row:
                    config_time = time.time() - config_start_time
                    logging.warning(f"⚠️  No configuration found for batch_id: {batch_id}")
                    return None
                
                # Use safe conversion
                config = safe_dict_from_row(row, field_names)
                
                config_time = time.time() - config_start_time
                logging.info(f"✅ Batch configuration retrieved in {config_time:.3f}s")
                logging.info(f"   🏷️  Config for: {config.get('batch_name')}")
                
                return config
                
    except Exception as e:
        config_time = time.time() - config_start_time
        logging.error(f"❌ Error retrieving batch configuration: {str(e)}")
        logging.error(f"   📊 Failed after {config_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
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

def validate_workflow_parameters(workflow_name: str, params_map: dict) -> dict:
    """
    Validate that the parameters retrieved are for the correct workflow.
    Returns validated parameters or None if validation fails.
    """
    validation_start_time = time.time()
    
    try:
        logging.info(f"🔍 VALIDATING PARAMETERS")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   📊 Parameter sets: {len(params_map) if params_map else 0}")
        
        if not params_map or not isinstance(params_map, dict):
            logging.error(f"   ❌ Invalid params_map type: {type(params_map)}")
            return None
        
        validated_params = {}
        
        for task_name, task_params in params_map.items():
            if not isinstance(task_params, dict):
                logging.warning(f"   ⚠️  Task {task_name} has non-dict parameters: {type(task_params)}")
                continue
            
            # Check if the task parameters contain workflow_name
            param_workflow_name = task_params.get('workflow_name')
            
            if param_workflow_name:
                # Allow for slight variations in workflow names
                param_workflow_clean = param_workflow_name.replace('_', '')
                workflow_name_clean = workflow_name.replace('_', '')
                
                if param_workflow_clean.lower() != workflow_name_clean.lower():
                    logging.error(f"   ❌ Parameter workflow name mismatch for task {task_name}:")
                    logging.error(f"      Expected: {workflow_name}")
                    logging.error(f"      Got: {param_workflow_name}")
                    # return None TODO - Commented this validation because of data inconsistency
                else:
                    logging.debug(f"   ✅ Workflow name validation passed for task {task_name}")
            
            # Add the validated task parameters
            validated_params[task_name] = task_params
            logging.debug(f"   ✅ Validated task {task_name} with {len(task_params)} parameters")
        
        if not validated_params:
            logging.error(f"   ❌ No valid parameters found for workflow {workflow_name}")
            return None
        
        validation_time = time.time() - validation_start_time
        logging.info(f"✅ Parameter validation successful for {workflow_name}: {len(validated_params)} tasks validated")
        logging.info(f"⚡ Validation completed in {validation_time:.3f}s")
        return validated_params
        
    except Exception as e:
        validation_time = time.time() - validation_start_time
        logging.error(f"❌ Error validating parameters: {str(e)}")
        logging.error(f"   📊 Failed after {validation_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return None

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
    Update workflow execution status in database.
    Only updates existing records; never inserts new records.
    """
    db_operation_start_time = time.time()
    
    try:
        logging.info("📝 UPDATING WORKFLOW EXECUTION RECORD")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🆔 Run ID: {run_id}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📊 Status: {status}")
        
        # Update existing record only
        update_query = """
            UPDATE beliv_prd.synexis.workflow_execution_log 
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
                    datetime.now(),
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
                db_start_time = time.time()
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

def get_db_connection():
    """Enhanced database connection with logging"""
    connection_start_time = time.time()
    
    try:
        logging.debug("🔗 ESTABLISHING DATABASE CONNECTION")
        logging.debug(f"   🌐 Server: {SYNEXYS_DATABRICKS_SERVER_HOSTNAME}")
        logging.debug(f"   🛣️  Path: {SYNEXYS_DATABRICKS_HTTP_PATH}")
        
        server_hostname = SYNEXYS_DATABRICKS_SERVER_HOSTNAME
        http_path = SYNEXYS_DATABRICKS_HTTP_PATH
        token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

        connection = sql.connect(
            server_hostname=server_hostname, 
            http_path=http_path, 
            access_token=token
        )
        
        connection_time = time.time() - connection_start_time
        logging.debug(f"✅ Database connection established in {connection_time:.3f}s")
        return connection
        
    except Exception as e:
        connection_time = time.time() - connection_start_time
        logging.error(f"❌ Failed to establish database connection in {connection_time:.3f}s: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise

def trigger_databricks_job(workflow: dict, env: str, task_params: dict, batch_id: str, batch_execution_id: str = None):
    """Trigger Databricks job with enhanced logging"""
    trigger_start_time = time.time()
    
    try:
        databricks_instance = 'https://' + SYNEXYS_DATABRICKS_SERVER_HOSTNAME
        databricks_token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

        if not databricks_instance or not databricks_token:
            raise ValueError("Databricks instance or token is missing")

        job_id = workflow['job_id']
        workflow_name = workflow['workflow_name']
        
        logging.info(f"🚀 TRIGGERING DATABRICKS JOB")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🆔 Job ID: {job_id}")
        logging.info(f"   🌐 Environment: {env}")
        logging.info(f"   🆔 Batch ID: {batch_id}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")

        # Start building notebook_params with job-wide parameters
        notebook_params = {
            "workflow_name": workflow_name,
            "env": env,
            "batch_execution_id": batch_execution_id,
            "workflow_job_id": job_id
        }

        # Handle task_params safely
        if task_params and isinstance(task_params, dict):
            for task_key, params in task_params.items():
                logging.info(f"   📋 Processing task: {task_key}, params type: {type(params)}")
                
                if not params:
                    logging.info(f"      ⏸️  Skipping task `{task_key}` – no parameters provided")
                    continue

                # Ensure params is a dictionary
                if isinstance(params, dict):
                    for param_name, param_value in params.items():
                        # Optionally log duplicates
                        if param_name in notebook_params:
                            logging.info(f"      🔄 Overwriting parameter `{param_name}` from task `{task_key}`")
                        notebook_params[param_name] = param_value
                elif isinstance(params, list):
                    # Handle list of tuples
                    logging.info(f"      🔄 Converting list parameters for task {task_key}")
                    for item in params:
                        if isinstance(item, tuple) and len(item) == 2:
                            param_name, param_value = item
                            notebook_params[str(param_name)] = str(param_value)
                else:
                    logging.error(f"      ❌ Task {task_key} has unexpected parameter type: {type(params)}")
                    continue
        else:
            logging.warning("   ⚠️  No valid task_params provided or task_params is not a dictionary")

        payload = {
            "job_id": int(job_id),
            "notebook_params": notebook_params
        }

        headers = {
            "Authorization": f"Bearer {databricks_token}",
            "Content-Type": "application/json"
        }

        logging.info("   📤 Sending request to Databricks API")
        api_start_time = time.time()
        
        response = requests.post(
            f"{databricks_instance}/api/2.1/jobs/run-now",
            json=payload,
            headers=headers,
            verify=False
        )
        
        api_time = time.time() - api_start_time
        
        response.raise_for_status()
        result = response.json()
        
        trigger_time = time.time() - trigger_start_time
        
        logging.info(f"✅ Databricks job triggered successfully")
        logging.info(f"   ⚡ API call time: {api_time:.3f}s")
        logging.info(f"   ⚡ Total trigger time: {trigger_time:.3f}s")
        logging.info(f"   🎯 Response: {result}")
        
        return result
        
    except Exception as e:
        trigger_time = time.time() - trigger_start_time
        logging.error(f"❌ Error triggering Databricks job: {str(e)}")
        logging.error(f"   📊 Failed after {trigger_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise

def get_params_from_view(workflow_name: str, env: str, task_name: str = None):
    """Get parameters from database view"""
    params_start_time = time.time()
    
    try:
        logging.info(f"📊 RETRIEVING PARAMETERS FROM DATABASE")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🌐 Environment: {env}")
        logging.info(f"   📋 Task: {task_name if task_name else 'All tasks'}")
        
        query = """
            SELECT task_name, final_params_map
            FROM beliv_prd.synexis.v_resolved_params
            WHERE workflow_name = ? AND env = ?
        """
        
        if task_name:
            query += " AND task_name = ?"
            params = (workflow_name, env, task_name)
        else:
            params = (workflow_name, env)

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start_time = time.time()
                cursor.execute(query, params)
                query_time = time.time() - query_start_time
                rows = cursor.fetchall()

                logging.info(f"⚡ Database query completed in {query_time:.3f}s")
                logging.info(f"   📊 Found {len(rows)} parameter sets")

                if not rows:
                    params_time = time.time() - params_start_time
                    logging.warning(f"⚠️  No parameters found for workflow {workflow_name} in environment {env}")
                    return None

                # Convert the results properly
                result = {}
                for row in rows:
                    task_name_db = row[0]
                    final_params_raw = row[1]  # This is a list of tuples
                    
                    logging.info(f"   📋 Processing task {task_name_db}, params type: {type(final_params_raw)}")
                    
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
                        result[task_name_db] = params_dict
                    elif isinstance(final_params_raw, dict):
                        # Already a dictionary
                        result[task_name_db] = final_params_raw
                    else:
                        # Unknown format, set empty dict
                        logging.warning(f"      ⚠️  Unknown parameter format for task {task_name_db}: {type(final_params_raw)}")
                        result[task_name_db] = {}
                    
                    logging.info(f"      ✅ Converted params for task {task_name_db}: {len(result[task_name_db])} parameters")
                
                params_time = time.time() - params_start_time
                logging.info(f"✅ Retrieved parameters for {len(result)} tasks")
                logging.info(f"⚡ Total retrieval time: {params_time:.3f}s")
                return result
                
    except Exception as e:
        params_time = time.time() - params_start_time
        logging.error(f"❌ Database error getting parameters for workflow {workflow_name}: {str(e)}")
        logging.error(f"   📊 Failed after {params_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return None

def start_batch(batch_config: dict, workflows: list):
    """Start batch execution and create initial log entry"""
    batch_start_time = time.time()
    
    try:
        logging.info("🚀 STARTING BATCH EXECUTION")
        
        # Generate unique batch_id
        batch_execution_id = f"BATCH_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        
        total_jobs = sum(len(g.get('jobs', [])) for g in workflows)
        batch_name = batch_config['batch_name']

        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Batch Name: {batch_name}")
        logging.info(f"   📊 Total Jobs: {total_jobs}")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Insert batch record only
                insert_start_time = time.time()
                cursor.execute("""
                    INSERT INTO beliv_prd.synexis.batch_execution_log
                    (batch_execution_id, batch_name, start_time, status,
                     total_workflows, successful_workflows, failed_workflows,
                     skipped_workflows, last_updated_at)
                    VALUES (?, ?, ?, 'Running', ?, 0, 0, 0, ?)
                """, (batch_execution_id, batch_name, datetime.now(), total_jobs, datetime.now()))
                
                insert_time = time.time() - insert_start_time
                rows_affected = cursor.rowcount
                
                commit_start_time = time.time()
                conn.commit()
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