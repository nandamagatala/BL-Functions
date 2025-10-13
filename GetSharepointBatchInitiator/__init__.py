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
    Enhanced main function with support for parallel execution
    Handles: initialize_batch, trigger_workflows, trigger_single_workflow
    """
    request_start_time = time.time()
    
    try:
        # 🔍 LOG: Request initialization
        logging.info("=" * 80)
        logging.info("🚀 BATCH INITIATOR - REQUEST STARTED")
        logging.info(f"📅 Request timestamp: {datetime.now().isoformat()}")
        logging.info(f"🌐 Environment: {ENVIRONMENT}")
        
        req_body = req.get_json()
        action = req_body.get('action') if req_body else None
        
        # 🔍 LOG: Request analysis
        logging.info(f"📋 Request body received:")
        if req_body:
            for key, value in req_body.items():
                value_type = type(value).__name__
                if isinstance(value, (dict, list)):
                    value_preview = f"{value_type} with {len(value)} items"
                else:
                    value_preview = str(value)[:100] + "..." if len(str(value)) > 100 else str(value)
                logging.info(f"   📌 {key} ({value_type}): {value_preview}")
        else:
            logging.warning("⚠️  No request body received")
        
        logging.info(f"🎯 Action requested: {action}")
        
        # Route to appropriate function
        if action == 'initialize_batch':
            logging.info("🔧 Routing to initialize_batch function")
            return initialize_batch(req_body)
        elif action == 'trigger_workflows':
            logging.info("🔧 Routing to trigger_workflows function")
            return trigger_workflows(req_body)
        elif action == 'trigger_single_workflow':
            logging.info("🔧 Routing to trigger_single_workflow_endpoint function")
            return trigger_single_workflow_endpoint(req_body)
        else:
            logging.error(f"❌ Invalid action received: {action}")
            logging.error(f"📋 Valid actions: ['initialize_batch', 'trigger_workflows', 'trigger_single_workflow']")
            return func.HttpResponse(
                json.dumps({
                    "error": "Invalid action",
                    "valid_actions": ["initialize_batch", "trigger_workflows", "trigger_single_workflow"],
                    "received_action": action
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
    """Enhanced batch initialization with comprehensive logging"""
    function_start_time = time.time()
    
    try:
        logging.info("-" * 60)
        logging.info("🔧 INITIALIZE BATCH - FUNCTION STARTED")
        
        # 🔍 LOG: Parameter validation
        batch_id = req_body.get('batch_id')
        logging.info(f"📋 Input Parameters:")
        logging.info(f"   🆔 Batch ID: {batch_id}")
        
        if not batch_id:
            logging.error("❌ Missing required parameter: batch_id")
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_id is required",
                    "error_type": "missing_parameter",
                    "required_parameters": ["batch_id"]
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"✅ Parameter validation passed")
        logging.info(f"🔄 Initializing batch: {batch_id}")

        # 🔍 LOG: Get batch configuration
        logging.info("📊 Fetching batch configuration from database...")
        config_start_time = time.time()
        batch_config = get_batch_config(batch_id)
        config_time = time.time() - config_start_time
        
        logging.info(f"⏱️  Config retrieval time: {config_time:.3f}s")
        
        if not batch_config:
            logging.error(f"❌ Batch configuration not found for batch_id: {batch_id}")
            return func.HttpResponse(
                json.dumps({
                    "error": f"Batch configuration not found for batch_id: {batch_id}",
                    "error_type": "batch_not_found",
                    "batch_id": batch_id
                }),
                status_code=404,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"✅ Batch configuration retrieved successfully")
        logging.info(f"📋 Config details:")
        for key, value in batch_config.items():
            if key == 'job_order':
                logging.info(f"   📌 {key}: {type(value).__name__} with {len(value) if hasattr(value, '__len__') else 'N/A'} items")
            else:
                logging.info(f"   📌 {key}: {value}")

        # 🔍 LOG: Enhanced validation
        logging.info("🔍 Validating batch configuration...")
        validation_start_time = time.time()
        is_valid, validation_error = validate_batch_config(batch_config)
        validation_time = time.time() - validation_start_time
        
        logging.info(f"⏱️  Validation time: {validation_time:.3f}s")
        
        if not is_valid:
            logging.error(f"❌ Invalid batch configuration: {validation_error}")
            return func.HttpResponse(
                json.dumps({
                    "error": f"Invalid batch configuration: {validation_error}",
                    "error_type": "configuration_validation_error",
                    "batch_id": batch_id,
                    "validation_details": validation_error
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"✅ Batch configuration validation passed")

        # 🔍 LOG: Calculate metrics
        logging.info("📊 Calculating batch metrics...")
        job_groups = batch_config.get('job_order', [])
        total_jobs = sum(len(group.get('jobs', [])) for group in job_groups)
        total_layers = len(job_groups)

        logging.info(f"📈 Batch Metrics:")
        logging.info(f"   📊 Total jobs: {total_jobs}")
        logging.info(f"   🏷️  Total layers: {total_layers}")
        logging.info(f"   ⚡ Max parallel jobs: {batch_config.get('max_parallel_jobs', 5)}")
        logging.info(f"   📅 Frequency: {batch_config.get('frequency', 'DAILY')}")

        # 🔍 LOG: Start batch execution
        logging.info("🚀 Starting batch execution...")
        batch_start_time = time.time()
        batch_execution_id = start_batch(batch_config, job_groups)
        batch_start_duration = time.time() - batch_start_time
        
        logging.info(f"⏱️  Batch start time: {batch_start_duration:.3f}s")
        logging.info(f"✅ Batch execution started successfully")
        logging.info(f"🆔 Generated Batch Execution ID: {batch_execution_id}")

        # 🔍 LOG: Update status
        logging.info("📝 Updating batch status to Running...")
        status_update_start = time.time()
        update_batch_execution_log(
            batch_execution_id=batch_execution_id,
            status="Running"
        )
        status_update_time = time.time() - status_update_start
        
        logging.info(f"⏱️  Status update time: {status_update_time:.3f}s")
        logging.info(f"✅ Batch status updated successfully")

        # 🔍 LOG: Prepare response
        logging.info("📦 Preparing response data...")
        response_data = {
            "status": "initialized",
            "batch_execution_id": batch_execution_id,
            "batch_config": batch_config,
            "execution_summary": {
                "total_jobs": total_jobs,
                "total_layers": total_layers,
                "max_parallel_jobs": batch_config.get('max_parallel_jobs', 5),
                "frequency": batch_config.get('frequency', 'DAILY')
            },
            "layers": [
                {
                    "layer": group.get('layer'),
                    "layer_index": idx,
                    "workflow_count": len(group.get('jobs', [])),
                    "workflows": group.get('jobs', [])
                }
                for idx, group in enumerate(job_groups)
            ],
            "next_action": "trigger_workflows_by_layer"
        }

        function_processing_time = time.time() - function_start_time
        logging.info(f"📊 Function processing time: {function_processing_time:.3f}s")
        logging.info(f"✅ Successfully initialized batch {batch_id} with {total_jobs} jobs in {total_layers} layers")
        logging.info("🏁 INITIALIZE BATCH - FUNCTION COMPLETED")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except DatabaseError as db_err:
        function_processing_time = time.time() - function_start_time
        logging.error(f"❌ Database error during batch initialization: {str(db_err)}")
        logging.error(f"📊 Function processing time: {function_processing_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "database_error",
                "message": "Database operation failed during batch initialization",
                "batch_id": req_body.get('batch_id', 'Unknown'),
                "processing_time": f"{function_processing_time:.3f}s"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )
    except Exception as e:
        function_processing_time = time.time() - function_start_time
        logging.error(f"❌ Error initializing batch: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Function processing time: {function_processing_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "initialization_error",
                "message": f"Failed to initialize batch: {str(e)}",
                "batch_id": req_body.get('batch_id', 'Unknown'),
                "processing_time": f"{function_processing_time:.3f}s"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def trigger_workflows(req_body: dict) -> func.HttpResponse:
    """Enhanced workflow triggering with comprehensive logging"""
    function_start_time = time.time()
    
    try:
        logging.info("-" * 60)
        logging.info("🔧 TRIGGER WORKFLOWS - FUNCTION STARTED")
        
        # 🔍 LOG: Parameter validation
        required_params = ['batch_execution_id', 'workflows']
        missing_params = [param for param in required_params if not req_body.get(param)]
        
        logging.info(f"📋 Input Parameters:")
        for param in required_params:
            value = req_body.get(param)
            if isinstance(value, list):
                logging.info(f"   📌 {param}: {type(value).__name__} with {len(value)} items")
            else:
                logging.info(f"   📌 {param}: {value}")
        
        if missing_params:
            logging.error(f"❌ Missing required parameters: {missing_params}")
            return func.HttpResponse(
                json.dumps({
                    "error": f"Missing required parameters: {', '.join(missing_params)}",
                    "error_type": "missing_parameters",
                    "required_parameters": required_params
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        batch_execution_id = req_body.get('batch_execution_id')
        workflows = req_body.get('workflows', [])
        layer = req_body.get('layer', 'Unknown')
        layer_index = req_body.get('layer_index', 0)
        batch_config = req_body.get('batch_config', {})
        
        logging.info(f"✅ Parameter validation passed")
        logging.info(f"📊 Processing Details:")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   🔢 Layer Index: {layer_index}")
        logging.info(f"   📋 Workflow Count: {len(workflows)}")
        
        if not workflows:
            logging.warning("⚠️  No workflows to trigger in this layer")
            return func.HttpResponse(
                json.dumps({
                    "status": "completed",
                    "layer": layer,
                    "layer_index": layer_index,
                    "message": "No workflows to trigger in this layer",
                    "triggered_count": 0,
                    "skipped_count": 0,
                    "failed_count": 0
                }),
                status_code=200,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"🔄 Triggering {len(workflows)} workflows in layer {layer} (index: {layer_index})")

        # 🔍 LOG: Initialize result tracking
        triggered_workflows = []
        failed_workflows = []
        skipped_workflows = []

        logging.info("📋 WORKFLOW PROCESSING STARTED")

        # Process each workflow with enhanced error handling
        for i, workflow in enumerate(workflows):
            workflow_start_time = time.time()
            workflow_name = workflow.get('workflow_name', f'workflow_{i}')
            
            logging.info(f"🔄 Processing workflow {i+1}/{len(workflows)}: {workflow_name}")
            
            try:
                # 🔍 LOG: Validate workflow structure
                if not isinstance(workflow, dict) or 'workflow_name' not in workflow:
                    error_msg = f"Invalid workflow structure at index {i}"
                    logging.error(f"❌ {error_msg}")
                    logging.error(f"   📋 Expected: dict with 'workflow_name' field")
                    logging.error(f"   📋 Received: {type(workflow)} - {workflow}")
                    
                    failed_workflows.append({
                        'workflow_index': i,
                        'workflow_name': workflow_name,
                        'error': error_msg
                    })
                    continue

                logging.info(f"✅ Workflow structure validation passed for {workflow_name}")

                # 🔍 LOG: Staggered delay
                if i > 0:
                    delay = min(2.0 + i * 1.0, 10.0)  # Progressive delay up to 10 seconds
                    logging.info(f"⏸️  Applying staggered delay: {delay:.1f}s before triggering {workflow_name}")
                    time.sleep(delay)

                # 🔍 LOG: Trigger workflow
                logging.info(f"🚀 Triggering workflow: {workflow_name}")
                trigger_start_time = time.time()
                
                result = trigger_single_workflow(
                    workflow=workflow,
                    batch_execution_id=batch_execution_id,
                    batch_config=batch_config
                )
                
                trigger_time = time.time() - trigger_start_time
                logging.info(f"⏱️  Workflow trigger time: {trigger_time:.3f}s")
                logging.info(f"📊 Trigger result: {result}")

                # 🔍 LOG: Process results with enhanced categorization
                if result['status'] == 'triggered':
                    triggered_data = {
                        'workflow_name': workflow_name,
                        'run_id': result.get('databricks_run_id'),  # FIXED: Use databricks_run_id
                        'workflow_execution_id': result.get('workflow_execution_id'),
                        'job_id': workflow.get('job_id'),
                        'trigger_time': datetime.now().isoformat()
                    }
                    triggered_workflows.append(triggered_data)
                    logging.info(f"✅ Workflow {workflow_name} triggered successfully")
                    logging.info(f"   🎯 Databricks Run ID: {result.get('databricks_run_id')}")
                    logging.info(f"   🆔 Workflow Execution ID: {result.get('workflow_execution_id')}")
                    
                elif result['status'] == 'skipped':
                    skipped_data = {
                        'workflow_name': workflow_name,
                        'reason': result.get('reason', 'Unknown'),
                        'skip_type': result.get('skip_type', 'staleness')
                    }
                    skipped_workflows.append(skipped_data)
                    logging.info(f"⏭️  Workflow {workflow_name} skipped")
                    logging.info(f"   📝 Reason: {result.get('reason', 'Unknown')}")
                    logging.info(f"   🏷️  Skip Type: {result.get('skip_type', 'staleness')}")
                    
                else:
                    failed_data = {
                        'workflow_name': workflow_name,
                        'error': result.get('error', 'Unknown error'),
                        'error_type': result.get('error_type', 'trigger_error')
                    }
                    failed_workflows.append(failed_data)
                    logging.error(f"❌ Workflow {workflow_name} failed")
                    logging.error(f"   📝 Error: {result.get('error', 'Unknown error')}")
                    logging.error(f"   🏷️  Error Type: {result.get('error_type', 'trigger_error')}")

            except Exception as e:
                workflow_time = time.time() - workflow_start_time
                logging.error(f"❌ Error triggering workflow {workflow_name}: {str(e)}")
                logging.error(f"🔍 Full error traceback: {traceback.format_exc()}")
                logging.error(f"⏱️  Workflow processing time: {workflow_time:.3f}s")
                
                failed_workflows.append({
                    'workflow_name': workflow_name,
                    'error': str(e),
                    'error_type': 'execution_error'
                })

            workflow_time = time.time() - workflow_start_time
            logging.info(f"⏱️  Workflow {workflow_name} total processing time: {workflow_time:.3f}s")

        # 🔍 LOG: Summary statistics
        logging.info("📊 WORKFLOW PROCESSING SUMMARY:")
        logging.info(f"   📈 Total workflows: {len(workflows)}")
        logging.info(f"   ✅ Triggered: {len(triggered_workflows)}")
        logging.info(f"   ⏭️  Skipped: {len(skipped_workflows)}")
        logging.info(f"   ❌ Failed: {len(failed_workflows)}")
        
        success_rate = len(triggered_workflows) / len(workflows) if workflows else 0
        logging.info(f"   📊 Success rate: {success_rate:.2%}")

        # 🔍 LOG: Enhanced response preparation
        response_data = {
            "status": "completed",
            "layer": layer,
            "layer_index": layer_index,
            "batch_execution_id": batch_execution_id,
            "execution_summary": {
                "total_workflows": len(workflows),
                "triggered_count": len(triggered_workflows),
                "skipped_count": len(skipped_workflows),
                "failed_count": len(failed_workflows),
                "success_rate": success_rate
            },
            "triggered_workflows": triggered_workflows,
            "skipped_workflows": skipped_workflows,
            "failed_workflows": failed_workflows,
            "next_action": "monitor_layer" if triggered_workflows else "proceed_to_next_layer"
        }

        # 🔍 LOG: Update batch execution log
        logging.info("📝 Updating batch execution log with layer results...")
        batch_update_start = time.time()
        update_batch_execution_log(
            batch_execution_id=batch_execution_id,
            successful_workflows=len(triggered_workflows),
            failed_workflows=len(failed_workflows),
            skipped_workflows=len(skipped_workflows),
            increment_counts=True
        )
        batch_update_time = time.time() - batch_update_start
        logging.info(f"⏱️  Batch update time: {batch_update_time:.3f}s")

        function_processing_time = time.time() - function_start_time
        logging.info(f"📊 Function processing time: {function_processing_time:.3f}s")
        logging.info(f"✅ Layer {layer} triggering completed successfully")
        logging.info("🏁 TRIGGER WORKFLOWS - FUNCTION COMPLETED")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        function_processing_time = time.time() - function_start_time
        logging.error(f"❌ Error triggering workflows: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Function processing time: {function_processing_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "workflow_trigger_error",
                "message": f"Failed to trigger workflows: {str(e)}",
                "layer": req_body.get('layer', 'Unknown'),
                "processing_time": f"{function_processing_time:.3f}s"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def trigger_single_workflow_endpoint(req_body: dict) -> func.HttpResponse:
    """
    UPDATED: Trigger a single workflow with comprehensive logging
    This enables true parallel execution of workflows within a layer
    """
    function_start_time = time.time()
    
    try:
        logging.info("-" * 60)
        logging.info("🔧 TRIGGER SINGLE WORKFLOW ENDPOINT - FUNCTION STARTED")
        
        # 🔍 LOG: Parameter validation
        required_params = ['workflow', 'batch_execution_id', 'batch_config']
        missing_params = [param for param in required_params if not req_body.get(param)]
        
        logging.info(f"📋 Input Parameters:")
        for param in required_params:
            value = req_body.get(param)
            if param == 'workflow' and isinstance(value, dict):
                logging.info(f"   📌 {param}: dict with workflow_name: {value.get('workflow_name', 'Unknown')}")
            elif isinstance(value, dict):
                logging.info(f"   📌 {param}: dict with {len(value)} keys")
            else:
                logging.info(f"   📌 {param}: {value}")
        
        if missing_params:
            logging.error(f"❌ Missing required parameters: {missing_params}")
            return func.HttpResponse(
                json.dumps({
                    "error": f"Missing required parameters: {', '.join(missing_params)}",
                    "error_type": "missing_parameters",
                    "required_parameters": required_params
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        workflow = req_body.get('workflow')
        batch_execution_id = req_body.get('batch_execution_id')
        batch_config = req_body.get('batch_config')
        layer = req_body.get('layer', 'Unknown')
        
        # 🔍 LOG: Validate workflow structure
        if not isinstance(workflow, dict) or 'workflow_name' not in workflow:
            logging.error(f"❌ Invalid workflow structure: {workflow}")
            logging.error(f"   📋 Expected: dict with 'workflow_name' field")
            logging.error(f"   📋 Received: {type(workflow)}")
            return func.HttpResponse(
                json.dumps({
                    "error": "Invalid workflow structure. Must be dict with 'workflow_name'",
                    "error_type": "invalid_workflow_structure"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        workflow_name = workflow['workflow_name']
        logging.info(f"✅ Parameter validation passed")
        logging.info(f"🎯 Processing Details:")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")

        # 🔍 LOG: Trigger the workflow
        logging.info(f"🚀 Triggering single workflow: {workflow_name}")
        trigger_start_time = time.time()
        
        result = trigger_single_workflow(
            workflow=workflow,
            batch_execution_id=batch_execution_id,
            batch_config=batch_config
        )
        
        trigger_time = time.time() - trigger_start_time
        logging.info(f"⏱️  Workflow trigger time: {trigger_time:.3f}s")
        logging.info(f"📊 Trigger result for {workflow_name}: {result}")

        # 🔍 LOG: Enhanced response formatting
        if result['status'] == 'triggered':
            response_data = {
                "status": "success",
                "workflow_name": workflow_name,
                "databricks_run_id": result['databricks_run_id'],
                "workflow_execution_id": result['workflow_execution_id'],
                "job_id": workflow.get('job_id'),
                "trigger_time": datetime.now().isoformat(),
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "requires_monitoring": True
            }
            status_code = 200
            logging.info(f"✅ SUCCESS: Triggered {workflow_name}")
            logging.info(f"   🎯 Databricks Run ID: {result['databricks_run_id']}")
            logging.info(f"   🆔 Workflow Execution ID: {result['workflow_execution_id']}")
            
        elif result['status'] == 'skipped':
            # Generate a unique workflow_execution_id for skipped workflows
            workflow_execution_id = f"SKIP_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            
            response_data = {
                "status": "skipped",
                "workflow_name": workflow_name,
                "databricks_run_id": 0,
                "workflow_execution_id": workflow_execution_id,
                "reason": result.get('reason', 'Unknown'),
                "skip_type": result.get('skip_type', 'staleness'),
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "requires_monitoring": False
            }
            status_code = 200
            logging.info(f"⏭️  SKIPPED: {workflow_name}")
            logging.info(f"   📝 Reason: {result.get('reason')}")
            logging.info(f"   🆔 Workflow Execution ID: {workflow_execution_id}")
            
        else:  # failed
            # Generate a unique workflow_execution_id for failed workflows
            workflow_execution_id = f"FAIL_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            
            response_data = {
                "status": "failed",
                "workflow_name": workflow_name,
                "databricks_run_id": 0,
                "workflow_execution_id": workflow_execution_id,
                "error": result.get('error', 'Unknown error'),
                "error_type": result.get('error_type', 'trigger_error'),
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "requires_monitoring": False
            }
            status_code = 500
            logging.error(f"❌ FAILED: {workflow_name}")
            logging.error(f"   📝 Error: {result.get('error')}")
            logging.error(f"   🆔 Workflow Execution ID: {workflow_execution_id}")

        function_processing_time = time.time() - function_start_time
        logging.info(f"📊 Function processing time: {function_processing_time:.3f}s")
        logging.info(f"📦 Response for {workflow_name}:")
        logging.info(f"   📊 Status: {response_data['status']}")
        logging.info(f"   🎯 Databricks Run ID: {response_data['databricks_run_id']}")
        logging.info(f"   🆔 Workflow Execution ID: {response_data['workflow_execution_id']}")
        logging.info("🏁 TRIGGER SINGLE WORKFLOW ENDPOINT - FUNCTION COMPLETED")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=status_code,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        function_processing_time = time.time() - function_start_time
        logging.error(f"❌ Error in trigger_single_workflow_endpoint: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Function processing time: {function_processing_time:.3f}s")
        
        # Generate a unique workflow_execution_id for error cases
        workflow_execution_id = f"ERR_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
        
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "single_workflow_trigger_error",
                "workflow_name": req_body.get('workflow', {}).get('workflow_name', 'Unknown'),
                "databricks_run_id": 0,
                "workflow_execution_id": workflow_execution_id,
                "message": str(e),
                "processing_time": f"{function_processing_time:.3f}s"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def trigger_single_workflow(workflow: dict, batch_execution_id: str, batch_config: dict) -> dict:
    """UPDATED: Enhanced single workflow triggering with comprehensive logging"""
    operation_start_time = time.time()
    workflow_name = workflow['workflow_name']
    
    try:
        logging.info("🔄 TRIGGER SINGLE WORKFLOW - OPERATION STARTED")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📊 Batch Config Keys: {list(batch_config.keys())}")
        
        # 🔍 LOG: Check staleness
        logging.info("🔍 Checking workflow staleness...")
        staleness_start_time = time.time()
        
        should_skip, skip_reason = check_workflow_staleness(
            workflow_name, 
            batch_config.get('frequency', 'DAILY')
        )
        
        staleness_time = time.time() - staleness_start_time
        logging.info(f"⏱️  Staleness check time: {staleness_time:.3f}s")
        logging.info(f"📊 Staleness result: should_skip={should_skip}")
        if skip_reason:
            logging.info(f"   📝 Skip reason: {skip_reason}")
        
        if should_skip:
            # Generate unique workflow execution ID for skipped workflows
            workflow_execution_id = f"SKIP_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            
            logging.info(f"⏭️  Workflow will be skipped")
            logging.info(f"🆔 Generated Workflow Execution ID: {workflow_execution_id}")
            
            # Record skip with enhanced metadata
            logging.info("📝 Recording skip in database...")
            record_start_time = time.time()
            
            record_workflow_execution(
                batch_execution_id=batch_execution_id,
                workflow_name=workflow_name,
                workflow_execution_id=workflow_execution_id,
                databricks_run_id=0,
                status=WorkflowStatus.SKIPPED.value,
                end_time=datetime.now(),
                error_message=skip_reason,
                is_skipped_due_to_staleness=True
            )
            
            record_time = time.time() - record_start_time
            logging.info(f"⏱️  Record skip time: {record_time:.3f}s")
            logging.info(f"✅ STALENESS CHECK: Workflow {workflow_name} skipped successfully")
            
            return {
                "status": "skipped",
                "reason": skip_reason,
                "skip_type": "staleness",
                "workflow_execution_id": workflow_execution_id,
                "databricks_run_id": 0
            }

        # 🔍 LOG: Get and validate parameters
        logging.info(f"📊 Getting parameters for {workflow_name}...")
        params_start_time = time.time()
        
        params_map = get_params_from_view(workflow_name, ENVIRONMENT)
        params_time = time.time() - params_start_time
        
        logging.info(f"⏱️  Parameters retrieval time: {params_time:.3f}s")
        
        if not params_map:
            error_msg = f"No parameters found for workflow {workflow_name}"
            logging.error(f"❌ PARAMETERS ERROR: {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "parameter_not_found"
            }

        logging.info(f"✅ Parameters retrieved successfully")
        logging.info(f"📊 Parameter sets found: {len(params_map)}")

        # 🔍 LOG: Validate parameters
        logging.info("🔍 Validating workflow parameters...")
        validation_start_time = time.time()
        
        validated_params = validate_workflow_parameters(workflow_name, params_map)
        validation_time = time.time() - validation_start_time
        
        logging.info(f"⏱️  Parameter validation time: {validation_time:.3f}s")
        
        if not validated_params:
            error_msg = f"Parameter validation failed for workflow {workflow_name}"
            logging.error(f"❌ VALIDATION ERROR: {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "parameter_validation_failed"
            }

        logging.info(f"✅ Parameter validation successful")
        logging.info(f"📊 Validated parameter sets: {len(validated_params)}")

        # 🔍 LOG: Trigger Databricks job
        try:
            logging.info(f"🌐 Triggering Databricks job for {workflow_name}...")
            databricks_start_time = time.time()
            
            trigger_response = trigger_databricks_job(
                workflow, 
                ENVIRONMENT, 
                validated_params, 
                batch_config['batch_id'], 
                batch_execution_id
            )
            
            databricks_time = time.time() - databricks_start_time
            logging.info(f"⏱️  Databricks API call time: {databricks_time:.3f}s")
            logging.info(f"📊 Databricks response type: {type(trigger_response)}")
            logging.info(f"📊 Databricks response: {trigger_response}")
            
        except requests.exceptions.RequestException as req_err:
            error_msg = f"Databricks API request failed: {str(req_err)}"
            logging.error(f"❌ DATABRICKS ERROR: {error_msg}")
            logging.error(f"🔍 Request error details: {traceback.format_exc()}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "databricks_api_error"
            }

        # 🔍 LOG: Extract databricks_run_id with better error handling
        databricks_run_id: int = None
        
        logging.info("🔍 Extracting Databricks Run ID...")
        if isinstance(trigger_response, dict):
            databricks_run_id = trigger_response.get('run_id') or trigger_response.get('number_in_job')
            logging.info(f"   📊 Response is dict, extracted ID: {databricks_run_id}")
        elif isinstance(trigger_response, int):
            databricks_run_id = trigger_response
            logging.info(f"   📊 Response is int: {databricks_run_id}")
        else:
            logging.warning(f"   ⚠️  Unexpected response type: {type(trigger_response)}")

        if not databricks_run_id:
            error_msg = f"No run_id found in trigger response: {trigger_response}"
            logging.error(f"❌ RUN_ID ERROR: {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "missing_run_id"
            }

        # 🔍 LOG: Generate unique workflow execution ID
        workflow_execution_id = f"WF_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"

        logging.info(f"🆔 IDS GENERATED:")
        logging.info(f"   🎯 Databricks Run ID: {databricks_run_id} (type: {type(databricks_run_id)})")
        logging.info(f"   🆔 Workflow Execution ID: {workflow_execution_id}")

        # 🔍 LOG: Record execution start
        logging.info("📝 Recording workflow execution start...")
        record_start_time = time.time()
        
        record_workflow_execution(
            batch_execution_id=batch_execution_id,
            workflow_name=workflow_name,
            workflow_execution_id=workflow_execution_id,
            databricks_run_id=databricks_run_id,
            status=WorkflowStatus.RUNNING.value
        )
        
        record_time = time.time() - record_start_time
        logging.info(f"⏱️  Record execution time: {record_time:.3f}s")

        operation_time = time.time() - operation_start_time
        logging.info(f"📊 Total operation time: {operation_time:.3f}s")
        logging.info(f"✅ Successfully triggered workflow {workflow_name}")
        
        return {
            "status": "triggered",
            "databricks_run_id": databricks_run_id,
            "workflow_execution_id": workflow_execution_id
        }

    except DatabaseError as db_err:
        operation_time = time.time() - operation_start_time
        error_msg = f"Database error for workflow {workflow_name}: {str(db_err)}"
        logging.error(f"❌ DATABASE ERROR: {error_msg}")
        logging.error(f"📊 Operation time: {operation_time:.3f}s")
        return {
            "status": "failed",
            "error": error_msg,
            "error_type": "database_error"
        }
    except Exception as e:
        operation_time = time.time() - operation_start_time
        error_msg = f"Unexpected error triggering workflow {workflow_name}: {str(e)}"
        logging.error(f"❌ UNEXPECTED ERROR: {error_msg}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Operation time: {operation_time:.3f}s")
        return {
            "status": "failed",
            "error": error_msg,
            "error_type": "unexpected_error"
        }


def get_batch_config(batch_id: str) -> Optional[Dict]:
    """Enhanced batch config retrieval with comprehensive logging"""
    operation_start_time = time.time()
    
    try:
        logging.info(f"📊 GETTING BATCH CONFIG")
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
        
        logging.info(f"📋 Executing query:")
        logging.info(f"   📝 SQL: {query.strip()}")
        logging.info(f"   📊 Parameters: ({batch_id})")
        
        db_start_time = time.time()
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_id,))
                row = cursor.fetchone()
                
        db_time = time.time() - db_start_time
        logging.info(f"⏱️  Database query time: {db_time:.3f}s")
        
        if not row:
            logging.warning(f"⚠️  No batch config found for batch_id: {batch_id}")
            return None
        
        logging.info(f"✅ Raw batch config retrieved")
        logging.info(f"📊 Row data: {row}")
        
        # Use safe conversion
        conversion_start_time = time.time()
        config = safe_dict_from_row(row, field_names)
        conversion_time = time.time() - conversion_start_time
        
        logging.info(f"⏱️  Config conversion time: {conversion_time:.3f}s")
        logging.info(f"✅ Converted config successfully")
        
        operation_time = time.time() - operation_start_time
        logging.info(f"📊 Total operation time: {operation_time:.3f}s")
        
        return config
        
    except Exception as e:
        operation_time = time.time() - operation_start_time
        logging.error(f"❌ Error getting batch config for {batch_id}: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Operation time: {operation_time:.3f}s")
        return None


def safe_dict_from_row(row, field_names: List[str]) -> Dict:
    """Safely convert database row to dictionary with enhanced logging"""
    logging.debug("🔧 CONVERTING DATABASE ROW TO DICT")
    logging.debug(f"   📊 Row length: {len(row)}")
    logging.debug(f"   📋 Field names: {field_names}")
    
    def convert_complex_types(obj, depth=0):
        """Convert Databricks complex types to Python native types with logging"""
        indent = "  " * depth
        logging.debug(f"{indent}🔍 Converting object: {type(obj)} - {str(obj)[:100]}")
        
        if hasattr(obj, 'asDict'):  # Databricks Row object
            logging.debug(f"{indent}📊 Converting Databricks Row object")
            return convert_complex_types(obj.asDict(), depth + 1)
        elif hasattr(obj, 'tolist'):  # NumPy array
            logging.debug(f"{indent}📊 Converting NumPy array")
            return obj.tolist()
        elif isinstance(obj, dict):
            logging.debug(f"{indent}📊 Converting dict with {len(obj)} items")
            return {k: convert_complex_types(v, depth + 1) for k, v in obj.items()}
        elif hasattr(obj, '__iter__') and not isinstance(obj, (str, bytes)):
            logging.debug(f"{indent}📊 Converting iterable with {len(obj) if hasattr(obj, '__len__') else 'unknown'} items")
            return [convert_complex_types(item, depth + 1) for item in obj]
        else:
            logging.debug(f"{indent}✅ Object already in native format")
            return obj
    
    result = {}
    for i, field_name in enumerate(field_names):
        try:
            value = row[i]
            logging.debug(f"🔧 Processing field {i}: {field_name}")
            logging.debug(f"   📊 Raw value type: {type(value)}")
            
            converted_value = convert_complex_types(value)
            result[field_name] = converted_value
            
            logging.debug(f"   ✅ Converted successfully")
            
        except Exception as e:
            logging.error(f"❌ Error converting field {field_name} at index {i}: {str(e)}")
            result[field_name] = None
    
    logging.debug(f"✅ Row conversion completed with {len(result)} fields")
    return result


def validate_batch_config(config: Dict) -> Tuple[bool, Optional[str]]:
    """Enhanced batch config validation with comprehensive logging"""
    validation_start_time = time.time()
    
    try:
        logging.info("🔍 VALIDATING BATCH CONFIG")
        logging.info(f"   📊 Config keys: {list(config.keys())}")
        
        required_fields = ['batch_id', 'batch_name', 'frequency', 'job_order']
        
        # 🔍 LOG: Check required fields
        logging.info("📋 Checking required fields...")
        for field in required_fields:
            field_value = config.get(field)
            
            logging.debug(f"   🔧 Field '{field}': type={type(field_value)}, value={field_value}")
            
            # Handle different data types properly
            if field_value is None:
                error_msg = f"Missing required field: {field}"
                logging.error(f"❌ {error_msg}")
                return False, error_msg
            
            # Check for empty values based on type
            if isinstance(field_value, str) and not field_value.strip():
                error_msg = f"Empty value for required field: {field}"
                logging.error(f"❌ {error_msg}")
                return False, error_msg
            
            # For arrays/lists, check if they have elements
            if hasattr(field_value, '__len__') and not isinstance(field_value, str):
                if len(field_value) == 0:
                    error_msg = f"Empty array/list for required field: {field}"
                    logging.error(f"❌ {error_msg}")
                    return False, error_msg
        
        logging.info("✅ Required fields validation passed")
        
        # 🔍 LOG: Validate numeric fields
        logging.info("📊 Validating numeric fields...")
        
        max_parallel = config.get('max_parallel_jobs', 0)
        logging.debug(f"   📊 max_parallel_jobs: {max_parallel} (type: {type(max_parallel)})")
        if not isinstance(max_parallel, int) or max_parallel <= 0:
            error_msg = "max_parallel_jobs must be a positive integer"
            logging.error(f"❌ {error_msg}")
            return False, error_msg
        
        max_retries = config.get('max_retry_count', 0)
        logging.debug(f"   📊 max_retry_count: {max_retries} (type: {type(max_retries)})")
        if not isinstance(max_retries, int) or max_retries < 0:
            error_msg = "max_retry_count must be a non-negative integer"
            logging.error(f"❌ {error_msg}")
            return False, error_msg
        
        retry_interval = config.get('retry_interval_minutes', 0)
        logging.debug(f"   📊 retry_interval_minutes: {retry_interval} (type: {type(retry_interval)})")
        if not isinstance(retry_interval, int) or retry_interval <= 0:
            error_msg = "retry_interval_minutes must be a positive integer"
            logging.error(f"❌ {error_msg}")
            return False, error_msg
        
        logging.info("✅ Numeric fields validation passed")
        
        # 🔍 LOG: Validate job_order structure
        logging.info("🏗️  Validating job_order structure...")
        job_order = config.get('job_order')
        
        if job_order is None:
            error_msg = "job_order is required"
            logging.error(f"❌ {error_msg}")
            return False, error_msg
        
        logging.debug(f"   📊 job_order type: {type(job_order)}")
        logging.debug(f"   📊 job_order value: {job_order}")
        
        # Convert to list if it's a string (JSON)
        if isinstance(job_order, str):
            try:
                logging.info("🔧 Converting job_order from JSON string...")
                job_order = json.loads(job_order)
                config['job_order'] = job_order  # Update the config with parsed version
                logging.info("✅ job_order JSON parsing successful")
            except json.JSONDecodeError as e:
                error_msg = f"job_order contains invalid JSON: {str(e)}"
                logging.error(f"❌ {error_msg}")
                return False, error_msg
        
        # Convert complex Databricks objects to standard Python objects
        def convert_to_python_objects(obj, depth=0):
            """Recursively convert Databricks Row/complex objects to Python dict/list"""
            indent = "  " * depth
            logging.debug(f"{indent}🔧 Converting object: {type(obj)}")
            
            if hasattr(obj, 'asDict'):  # Databricks Row object
                return convert_to_python_objects(obj.asDict(), depth + 1)
            elif isinstance(obj, dict):
                return {k: convert_to_python_objects(v, depth + 1) for k, v in obj.items()}
            elif hasattr(obj, '__iter__') and not isinstance(obj, (str, bytes)):
                return [convert_to_python_objects(item, depth + 1) for item in obj]
            else:
                return obj
        
        # Convert job_order to standard Python objects
        logging.info("🔧 Converting job_order to Python objects...")
        job_order = convert_to_python_objects(job_order)
        config['job_order'] = job_order  # Update config with converted version
        
        # Check if job_order is a list-like object
        if not isinstance(job_order, list):
            error_msg = f"job_order must be a list, got {type(job_order)}"
            logging.error(f"❌ {error_msg}")
            return False, error_msg
        
        # Check if it has elements
        if len(job_order) == 0:
            error_msg = "job_order cannot be empty"
            logging.error(f"❌ {error_msg}")
            return False, error_msg
        
        logging.info(f"✅ job_order structure validation passed ({len(job_order)} layers)")
        
        # 🔍 LOG: Validate job_order contents
        logging.info("📋 Validating job_order contents...")
        
        for i, group in enumerate(job_order):
            logging.debug(f"   🔧 Validating layer {i}: {type(group)}")
            
            if not isinstance(group, dict):
                error_msg = f"job_order[{i}] must be a dictionary, got {type(group)}"
                logging.error(f"❌ {error_msg}")
                return False, error_msg
            
            if 'layer' not in group:
                error_msg = f"job_order[{i}] missing 'layer' field"
                logging.error(f"❌ {error_msg}")
                return False, error_msg
            
            if 'jobs' not in group:
                error_msg = f"job_order[{i}] missing 'jobs' field"
                logging.error(f"❌ {error_msg}")
                return False, error_msg
            
            jobs = group['jobs']
            
            # Convert jobs to list if it's not already
            jobs = convert_to_python_objects(jobs)
            group['jobs'] = jobs  # Update the group with converted jobs
            
            logging.debug(f"   📊 Layer {i} jobs type: {type(jobs)}, count: {len(jobs) if hasattr(jobs, '__len__') else 'unknown'}")
            
            if not isinstance(jobs, list):
                error_msg = f"job_order[{i}]['jobs'] must be a list, got {type(jobs)}"
                logging.error(f"❌ {error_msg}")
                return False, error_msg
            
            if len(jobs) == 0:
                error_msg = f"job_order[{i}]['jobs'] cannot be empty"
                logging.error(f"❌ {error_msg}")
                return False, error_msg
            
            # Validate each job
            for j, job in enumerate(jobs):
                job = convert_to_python_objects(job)
                jobs[j] = job  # Update with converted job
                
                logging.debug(f"     🔧 Validating job {j}: {type(job)}")
                
                if not isinstance(job, dict):
                    error_msg = f"job_order[{i}]['jobs'][{j}] must be a dictionary, got {type(job)}"
                    logging.error(f"❌ {error_msg}")
                    return False, error_msg
                
                required_job_fields = ['job_id', 'workflow_name']
                for job_field in required_job_fields:
                    if job_field not in job:
                        error_msg = f"job_order[{i}]['jobs'][{j}] missing '{job_field}' field"
                        logging.error(f"❌ {error_msg}")
                        return False, error_msg
                
                logging.debug(f"     ✅ Job {j} validation passed: {job.get('workflow_name')}")
        
        validation_time = time.time() - validation_start_time
        logging.info(f"⏱️  Total validation time: {validation_time:.3f}s")
        logging.info("✅ All job_order contents validation passed")
        logging.info("✅ BATCH CONFIG VALIDATION COMPLETED SUCCESSFULLY")
        
        return True, None
        
    except Exception as e:
        validation_time = time.time() - validation_start_time
        logging.error(f"❌ Error during batch config validation: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Validation time: {validation_time:.3f}s")
        return False, f"Validation error: {str(e)}"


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
    workflow_execution_id: str,  # FIXED: Add workflow_execution_id parameter
    databricks_run_id: int,  # FIXED: Add databricks_run_id parameter
    status: str,
    end_time: Optional[datetime] = None,
    error_message: Optional[str] = None,
    is_skipped_due_to_staleness: Optional[bool] = None,
    dependency_check_summary: Optional[str] = None
) -> None:
    """
    UPDATED: Record or update workflow execution status in database with proper ID handling.
    Now properly separates workflow_execution_id and databricks_run_id
    """
    
    logging.info(f"=== RECORDING WORKFLOW EXECUTION ===")
    logging.info(f"Workflow: {workflow_name}")
    logging.info(f"Workflow Execution ID: {workflow_execution_id}")
    logging.info(f"Databricks Run ID: {databricks_run_id}")
    logging.info(f"Status: {status}")
    
    # First, check if the record exists by workflow_execution_id
    check_query = """
        SELECT workflow_execution_id 
        FROM beliv_prd.synexis.workflow_execution_log 
        WHERE workflow_execution_id = ?
    """
    
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Check if record exists
                cursor.execute(check_query, (workflow_execution_id,))
                existing_record = cursor.fetchone()
                
                if existing_record:
                    # Update existing record - FIXED: Update with proper columns
                    update_query = """
                        UPDATE beliv_prd.synexis.workflow_execution_log 
                        SET 
                            status = ?,
                            end_time = ?,
                            error_message = ?,
                            is_skipped_due_to_staleness = ?,
                            dependency_check_summary = ?,
                            databricks_run_id = ?,
                            last_updated_at = ?
                        WHERE workflow_execution_id = ?
                    """
                    
                    cursor.execute(update_query, (
                        status,
                        end_time,
                        error_message,
                        is_skipped_due_to_staleness,
                        dependency_check_summary,
                        databricks_run_id,  # FIXED: Update databricks_run_id
                        datetime.now(),
                        workflow_execution_id
                    ))
                    logging.info(f"DATABASE: Updated workflow execution record for {workflow_execution_id}")
                    
                else:
                    # Insert new record - FIXED: Insert with proper columns
                    insert_query = """
                        INSERT INTO beliv_prd.synexis.workflow_execution_log (
                            workflow_execution_id,
                            batch_execution_id,
                            workflow_name,
                            databricks_run_id,
                            status,
                            start_time,
                            end_time,
                            dependency_check_summary,
                            is_skipped_due_to_staleness,
                            error_message,
                            last_updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """
                    
                    cursor.execute(insert_query, (
                        workflow_execution_id,  # FIXED: Use workflow_execution_id
                        batch_execution_id,
                        workflow_name,
                        databricks_run_id,  # FIXED: Use databricks_run_id
                        status,
                        datetime.now() if status == WorkflowStatus.RUNNING.value else None,
                        end_time,
                        dependency_check_summary,
                        is_skipped_due_to_staleness,
                        error_message,
                        datetime.now()
                    ))
                    logging.info(f"DATABASE: Inserted new workflow execution record")
                    logging.info(f"  Workflow Execution ID: {workflow_execution_id}")
                    logging.info(f"  Databricks Run ID: {databricks_run_id}")
                
            conn.commit()
            logging.info(f"DATABASE: Successfully committed workflow execution record")
            
    except Exception as e:
        logging.error(f"DATABASE ERROR: Failed to record workflow execution: {str(e)}")
        logging.error(f"  Workflow: {workflow_name}")
        logging.error(f"  Workflow Execution ID: {workflow_execution_id}")
        logging.error(f"  Databricks Run ID: {databricks_run_id}")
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
        WHERE workflow_name = ? AND env = ?
        {"AND task_name = ?" if task_name else ""}
    """

    # logging.info query + params before execution
    params = (workflow_name, env, task_name) if task_name else (workflow_name, env)
    logging.info("Executing query:")
    logging.info(query.strip())
    logging.info(f"With parameters: {params}")

    try:
        with get_db_connection() as conn, conn.cursor() as cursor:
            cursor.execute(query, params)
            rows = cursor.fetchall()

            logging.info(f"Query result: {rows}")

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
            VALUES (?, ?, current_timestamp(), 'Running', ?, 0, 0, 0, current_timestamp())
        """, (batch_execution_id, batch_name, total_jobs))
        conn.commit()
        logging.info(f"Inserted batch record with batch_id={batch_execution_id}")
    

    return batch_execution_id

