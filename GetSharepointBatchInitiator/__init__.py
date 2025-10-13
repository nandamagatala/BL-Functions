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
    """Initialize batch execution with enhanced logging"""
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

        # FIXED: Get batch configuration from database using proper schema
        logging.info("📋 Retrieving batch configuration from database")
        batch_config = get_batch_config_from_db(batch_id)
        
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

        # Create batch execution ID
        batch_execution_id = f"BATCH_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
        
        logging.info(f"📋 Batch Configuration Retrieved:")
        logging.info(f"   🏷️  Batch Name: {batch_config.get('batch_name')}")
        logging.info(f"   🔄 Frequency: {batch_config.get('frequency')}")
        logging.info(f"   🔢 Max Parallel Jobs: {batch_config.get('max_parallel_jobs')}")
        logging.info(f"   🆔 Generated Batch Execution ID: {batch_execution_id}")

        # FIXED: Create batch execution log with proper database schema
        logging.info("📝 Creating batch execution log")
        create_batch_execution_log(batch_execution_id, batch_config)

        # Process job order into layers
        logging.info("🏗️  Processing job order into layers")
        layers = process_job_order_into_layers(batch_config.get('job_order', []))
        
        logging.info(f"✅ Successfully processed {len(layers)} layers")
        for i, layer in enumerate(layers, 1):
            logging.info(f"   🏷️  Layer {i}: {layer['layer']} with {len(layer['workflows'])} workflows")

        operation_time = time.time() - operation_start_time
        
        response_data = {
            "status": "initialized",
            "batch_execution_id": batch_execution_id,
            "batch_config": batch_config,
            "layers": layers,
            "initialization_timestamp": datetime.now().isoformat(),
            "processing_time_seconds": operation_time
        }

        logging.info(f"✅ Batch initialization completed in {operation_time:.3f}s")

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

def get_batch_config_from_db(batch_id: str) -> Optional[dict]:
    """
    FIXED: Get batch configuration from database with proper array handling
    Fixed the array evaluation issue when checking job_order
    """
    config_start_time = time.time()
    
    try:
        logging.info(f"📋 RETRIEVING BATCH CONFIGURATION FROM DATABASE")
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
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start_time = time.time()
                cursor.execute(query, (batch_id,))
                query_time = time.time() - query_start_time
                row = cursor.fetchone()
                
                logging.info(f"⚡ Database query completed in {query_time:.3f}s")
                
                if row:
                    batch_id_db, batch_name, frequency, description, max_parallel_jobs, max_retry_count, retry_interval_minutes, job_order, active_flag = row
                    
                    # FIXED: Proper array handling for job_order
                    logging.info("🔧 PROCESSING JOB ORDER ARRAY:")
                    logging.info(f"   📊 Job order type: {type(job_order)}")
                    
                    # Safe array length check
                    job_order_count = 0
                    if job_order is not None:
                        try:
                            if hasattr(job_order, '__len__'):
                                job_order_count = len(job_order)
                                logging.info(f"   📊 Job order layers: {job_order_count}")
                            else:
                                logging.info(f"   📊 Job order: Not iterable - {job_order}")
                        except Exception as array_err:
                            logging.warning(f"   ⚠️  Could not determine job_order length: {str(array_err)}")
                            logging.info(f"   📊 Job order value: {job_order}")
                    else:
                        logging.info(f"   📊 Job order: None")
                    
                    config = {
                        "batch_id": batch_id_db,
                        "batch_name": batch_name,
                        "frequency": frequency,
                        "description": description,
                        "max_parallel_jobs": max_parallel_jobs,
                        "max_retry_count": max_retry_count,
                        "retry_interval_minutes": retry_interval_minutes,
                        "job_order": job_order if job_order is not None else [],
                        "active_flag": active_flag
                    }
                    
                    config_time = time.time() - config_start_time
                    logging.info(f"✅ Batch configuration retrieved from database in {config_time:.3f}s")
                    logging.info(f"   🏷️  Config found for: {batch_name}")
                    logging.info(f"   📊 Configuration processed successfully")
                    
                    return config
                else:
                    config_time = time.time() - config_start_time
                    logging.warning(f"⚠️  No active configuration found for batch_id: {batch_id}")
                    logging.info(f"   📊 Search completed in {config_time:.3f}s")
                    return None
                    
    except Exception as e:
        config_time = time.time() - config_start_time
        logging.error(f"❌ Error retrieving batch configuration from database: {str(e)}")
        logging.error(f"   📊 Failed after {config_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return None

def create_batch_execution_log(batch_execution_id: str, batch_config: dict) -> None:
    """
    FIXED: Create batch execution log using exact database schema
    Based on batch_execution_log schema provided
    """
    log_start_time = time.time()
    
    try:
        logging.info("📝 CREATING BATCH EXECUTION LOG")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📋 Batch Config: {batch_config.get('batch_name')}")
        
        # FIXED: Using exact schema columns from batch_execution_log
        logging.info("🔧 SCHEMA VALIDATION:")
        logging.info("   📊 Available columns: batch_execution_id, batch_name, start_time, end_time, status, total_workflows, successful_workflows, failed_workflows, skipped_workflows, error_message, last_updated_at")
        
        insert_query = """
            INSERT INTO beliv_prd.synexis.batch_execution_log (
                batch_execution_id,
                batch_name,
                start_time,
                status,
                total_workflows,
                successful_workflows,
                failed_workflows,
                skipped_workflows,
                last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        
        # Extract batch name from config
        batch_name = batch_config.get('batch_name', f"Batch for {batch_config.get('batch_id', 'Unknown')}")
        current_time = datetime.now()
        
        # FIXED: Safe count of total workflows from job_order
        total_workflows = 0
        job_order = batch_config.get('job_order', [])
        
        logging.info("🔢 COUNTING WORKFLOWS:")
        logging.info(f"   📊 Job order type: {type(job_order)}")
        
        if job_order is not None:
            try:
                # Safe iteration over job_order
                for i, layer in enumerate(job_order):
                    if isinstance(layer, dict):
                        jobs = layer.get('jobs', [])
                        if jobs is not None and hasattr(jobs, '__len__'):
                            layer_job_count = len(jobs)
                            total_workflows += layer_job_count
                            logging.info(f"   🏷️  Layer {i+1}: {layer.get('layer', 'Unknown')} - {layer_job_count} jobs")
                        else:
                            logging.warning(f"   ⚠️  Layer {i+1}: Jobs is not iterable - {jobs}")
                    else:
                        logging.warning(f"   ⚠️  Layer {i+1}: Not a dictionary - {layer}")
            except Exception as count_err:
                logging.error(f"   ❌ Error counting workflows: {str(count_err)}")
                logging.info(f"   📊 Using default total_workflows = 0")
                total_workflows = 0
        
        logging.info(f"📋 INSERT PARAMETERS:")
        logging.info(f"   🆔 batch_execution_id: {batch_execution_id}")
        logging.info(f"   🏷️  batch_name: {batch_name}")
        logging.info(f"   ⏰ start_time: {current_time}")
        logging.info(f"   📊 status: Running")
        logging.info(f"   🔢 total_workflows: {total_workflows}")
        logging.info(f"   ✅ successful_workflows: 0")
        logging.info(f"   ❌ failed_workflows: 0")
        logging.info(f"   ⏸️  skipped_workflows: 0")
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                insert_start_time = time.time()
                cursor.execute(insert_query, (
                    batch_execution_id,
                    batch_name,
                    current_time,
                    'Running',
                    total_workflows,
                    0,  # successful_workflows - initial value
                    0,  # failed_workflows - initial value
                    0,  # skipped_workflows - initial value
                    current_time  # last_updated_at
                ))
                insert_time = time.time() - insert_start_time
                rows_affected = cursor.rowcount
                
                commit_start_time = time.time()
                conn.commit()
                commit_time = time.time() - commit_start_time
                
                log_time = time.time() - log_start_time
                
                logging.info(f"✅ Batch execution log created successfully")
                logging.info(f"   ⚡ Insert time: {insert_time:.3f}s")
                logging.info(f"   ⚡ Commit time: {commit_time:.3f}s")
                logging.info(f"   ⚡ Total time: {log_time:.3f}s")
                logging.info(f"   📊 Rows affected: {rows_affected}")
                
                if rows_affected == 0:
                    logging.warning("⚠️  No rows were inserted - this may indicate a constraint violation")
                
    except Exception as e:
        log_time = time.time() - log_start_time
        logging.error(f"❌ Failed to create batch execution log: {str(e)}")
        logging.error(f"   📊 Failed after {log_time:.3f}s")
        logging.error(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.error(f"   🏷️  Batch Name: {batch_config.get('batch_name', 'Unknown')}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise DatabaseError(f"Failed to create batch execution log: {str(e)}")

def process_job_order_into_layers(job_order: list) -> list:
    """FIXED: Process job order into layers with safe array handling"""
    process_start_time = time.time()
    
    try:
        logging.info("🏗️  PROCESSING JOB ORDER INTO LAYERS")
        
        # FIXED: Safe handling of job_order
        if job_order is None:
            logging.warning("⚠️  Job order is None - returning empty layers")
            return []
        
        if not hasattr(job_order, '__iter__'):
            logging.warning(f"⚠️  Job order is not iterable: {type(job_order)} - returning empty layers")
            return []
        
        try:
            job_order_length = len(job_order)
            logging.info(f"   📊 Input job order layers: {job_order_length}")
        except:
            logging.warning("⚠️  Could not determine job_order length - proceeding with iteration")
        
        layers = []
        layer_count = 0
        
        for layer_config in job_order:
            layer_count += 1
            
            if not isinstance(layer_config, dict):
                logging.warning(f"   ⚠️  Layer {layer_count}: Not a dictionary - skipping: {layer_config}")
                continue
            
            layer_name = layer_config.get('layer', f'Layer_{layer_count}')
            jobs = layer_config.get('jobs', [])
            
            # Safe handling of jobs array
            if jobs is None:
                jobs = []
                job_count = 0
            elif hasattr(jobs, '__len__'):
                job_count = len(jobs)
            else:
                logging.warning(f"   ⚠️  Jobs for layer '{layer_name}' is not iterable - treating as empty")
                jobs = []
                job_count = 0
            
            logging.info(f"   🏷️  Processing Layer {layer_count}: {layer_name} with {job_count} jobs")
            
            workflows = []
            job_index = 0
            
            for job in jobs:
                job_index += 1
                
                if not isinstance(job, dict):
                    logging.warning(f"      ⚠️  Job {job_index}: Not a dictionary - skipping: {job}")
                    continue
                
                workflow = {
                    'job_id': job.get('job_id'),
                    'workflow_name': job.get('workflow_name')
                }
                workflows.append(workflow)
                logging.info(f"      📝 Job {job_index}: {workflow['workflow_name']} (ID: {workflow['job_id']})")
            
            layer = {
                'layer': layer_name,
                'workflows': workflows
            }
            layers.append(layer)
        
        process_time = time.time() - process_start_time
        logging.info(f"✅ Job order processing completed in {process_time:.3f}s")
        logging.info(f"   📊 Generated {len(layers)} layers")
        
        return layers
        
    except Exception as e:
        process_time = time.time() - process_start_time
        logging.error(f"❌ Error processing job order: {str(e)}")
        logging.error(f"   📊 Failed after {process_time:.3f}s")
        logging.error(f"   📊 Job order type: {type(job_order)}")
        logging.error(f"   📊 Job order value: {job_order}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return []

# ... [Rest of the functions remain the same as in the previous version]
def trigger_single_workflow_endpoint(req_body: dict) -> func.HttpResponse:
    """Trigger a single workflow with proper database schema handling"""
    operation_start_time = time.time()
    
    try:
        # Validate required parameters with enhanced logging
        required_params = ['workflow', 'batch_execution_id', 'batch_config']
        missing_params = [param for param in required_params if not req_body.get(param)]
        
        logging.info("🎯 SINGLE WORKFLOW TRIGGER STARTED")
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
        
        # Validate workflow structure
        if not isinstance(workflow, dict) or 'workflow_name' not in workflow:
            error_msg = "Invalid workflow structure. Must be dict with 'workflow_name'"
            logging.error(f"❌ {error_msg}")
            logging.error(f"   📋 Received workflow: {workflow}")
            return func.HttpResponse(
                json.dumps({
                    "error": error_msg,
                    "error_type": "invalid_workflow_structure",
                    "received_workflow": workflow
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        workflow_name = workflow['workflow_name']
        
        logging.info("📊 WORKFLOW TRIGGER DETAILS:")
        logging.info(f"   📝 Workflow Name: {workflow_name}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🎯 Job ID: {workflow.get('job_id', 'Not specified')}")

        # Trigger the workflow with enhanced error handling
        logging.info("🚀 Initiating workflow trigger process")
        trigger_start_time = time.time()
        
        result = trigger_single_workflow(
            workflow=workflow,
            batch_execution_id=batch_execution_id,
            batch_config=batch_config
        )
        
        trigger_time = time.time() - trigger_start_time
        logging.info(f"⚡ Workflow trigger process completed in {trigger_time:.3f}s")
        
        logging.info("📊 TRIGGER RESULT ANALYSIS:")
        for key, value in result.items():
            logging.info(f"   📌 {key}: {value}")

        # Enhanced response formatting for Logic App consumption
        operation_time = time.time() - operation_start_time
        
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
                "requires_monitoring": True,
                "processing_time_seconds": operation_time
            }
            status_code = 200
            logging.info(f"✅ SUCCESS: Workflow {workflow_name} triggered successfully")
            logging.info(f"   🎯 Databricks Run ID: {result['databricks_run_id']}")
            logging.info(f"   🆔 Workflow Execution ID: {result['workflow_execution_id']}")
            
        elif result['status'] == 'skipped':
            response_data = {
                "status": "skipped",
                "workflow_name": workflow_name,
                "databricks_run_id": 0,
                "workflow_execution_id": result['workflow_execution_id'],
                "reason": result.get('reason', 'Unknown'),
                "skip_type": result.get('skip_type', 'staleness'),
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "requires_monitoring": False,
                "processing_time_seconds": operation_time
            }
            status_code = 200
            logging.info(f"⏸️  SKIPPED: Workflow {workflow_name}")
            logging.info(f"   💭 Reason: {result.get('reason')}")
            logging.info(f"   🆔 Workflow Execution ID: {result['workflow_execution_id']}")
            
        else:  # failed
            response_data = {
                "status": "failed",
                "workflow_name": workflow_name,
                "databricks_run_id": 0,
                "workflow_execution_id": result.get('workflow_execution_id', f"FAIL_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"),
                "error": result.get('error', 'Unknown error'),
                "error_type": result.get('error_type', 'trigger_error'),
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "requires_monitoring": False,
                "processing_time_seconds": operation_time
            }
            status_code = 500
            logging.error(f"❌ FAILED: Workflow {workflow_name}")
            logging.error(f"   💬 Error: {result.get('error')}")
            logging.error(f"   🏷️  Error Type: {result.get('error_type')}")

        logging.info("📋 FINAL RESPONSE PREPARED:")
        for key, value in response_data.items():
            logging.info(f"   📌 {key}: {value}")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=status_code,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        operation_time = time.time() - operation_start_time
        logging.error(f"❌ Error in trigger_single_workflow_endpoint: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Operation processing time: {operation_time:.3f}s")
        
        # Generate fallback workflow_execution_id for error cases
        error_workflow_execution_id = f"ERR_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
        
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "single_workflow_trigger_error",
                "workflow_name": req_body.get('workflow', {}).get('workflow_name', 'Unknown'),
                "databricks_run_id": 0,
                "workflow_execution_id": error_workflow_execution_id,
                "message": str(e),
                "processing_time_seconds": operation_time
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def trigger_single_workflow(workflow: dict, batch_execution_id: str, batch_config: dict) -> dict:
    """Enhanced single workflow triggering with proper database schema handling"""
    workflow_name = workflow['workflow_name']
    trigger_start_time = time.time()
    
    try:
        logging.info("🎯 WORKFLOW TRIGGER PROCESS STARTED")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🔧 Batch Config Keys: {list(batch_config.keys())}")
        
        # Check staleness with enhanced logging
        logging.info("🕐 STALENESS CHECK")
        staleness_start_time = time.time()
        
        should_skip, skip_reason = check_workflow_staleness(
            workflow_name, 
            batch_config.get('frequency', 'DAILY')
        )
        
        staleness_time = time.time() - staleness_start_time
        logging.info(f"⚡ Staleness check completed in {staleness_time:.3f}s")
        logging.info(f"   📊 Should Skip: {should_skip}")
        logging.info(f"   💭 Skip Reason: {skip_reason}")
        
        if should_skip:
            # Generate unique workflow execution ID for skipped workflows
            workflow_execution_id = f"SKIP_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            
            logging.info("⏸️  WORKFLOW SKIPPED - RECORDING IN DATABASE")
            logging.info(f"   🆔 Generated Workflow Execution ID: {workflow_execution_id}")
            
            # Record skip in database
            record_workflow_execution(
                batch_execution_id=batch_execution_id,
                workflow_name=workflow_name,
                workflow_execution_id=workflow_execution_id,
                status=WorkflowStatus.SKIPPED.value,
                end_time=datetime.now(),
                error_message=skip_reason,
                is_skipped_due_to_staleness=True
            )
            
            processing_time = time.time() - trigger_start_time
            logging.info(f"✅ Workflow skip recorded successfully in {processing_time:.3f}s")
            
            return {
                "status": "skipped",
                "reason": skip_reason,
                "skip_type": "staleness",
                "workflow_execution_id": workflow_execution_id,
                "databricks_run_id": 0,
                "processing_time": processing_time
            }

        # Get parameters from database using proper schema
        logging.info("📊 PARAMETER RETRIEVAL FROM DATABASE")
        params_start_time = time.time()
        
        params_map = get_params_from_db(workflow_name, ENVIRONMENT)
        params_time = time.time() - params_start_time
        
        logging.info(f"⚡ Parameter retrieval completed in {params_time:.3f}s")
        
        if not params_map:
            error_msg = f"No parameters found for workflow {workflow_name}"
            logging.error(f"❌ {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "parameter_not_found",
                "workflow_execution_id": f"PARAM_ERR_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            }

        logging.info(f"✅ Parameters retrieved: {len(params_map)} parameter sets found")

        # Validate workflow parameters
        logging.info("🔍 PARAMETER VALIDATION")
        validation_start_time = time.time()
        
        validated_params = validate_workflow_parameters(workflow_name, params_map)
        validation_time = time.time() - validation_start_time
        
        logging.info(f"⚡ Parameter validation completed in {validation_time:.3f}s")
        
        if not validated_params:
            error_msg = f"Parameter validation failed for workflow {workflow_name}"
            logging.error(f"❌ {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "parameter_validation_failed",
                "workflow_execution_id": f"VALID_ERR_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            }

        logging.info(f"✅ Parameters validated: {len(validated_params)} parameter sets are valid")

        # Trigger the Databricks workflow
        logging.info("🚀 DATABRICKS JOB TRIGGER")
        databricks_start_time = time.time()
        
        try:
            trigger_response = trigger_databricks_job(
                workflow, 
                ENVIRONMENT, 
                validated_params, 
                batch_config['batch_id'], 
                batch_execution_id
            )
            databricks_time = time.time() - databricks_start_time
            
            logging.info(f"⚡ Databricks job trigger completed in {databricks_time:.3f}s")
            logging.info(f"📊 Trigger Response Type: {type(trigger_response)}")
            logging.info(f"📊 Trigger Response: {trigger_response}")
            
        except requests.exceptions.RequestException as req_err:
            databricks_time = time.time() - databricks_start_time
            error_msg = f"Databricks API request failed: {str(req_err)}"
            logging.error(f"❌ {error_msg}")
            logging.error(f"📊 Failed after {databricks_time:.3f}s")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "databricks_api_error",
                "workflow_execution_id": f"API_ERR_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            }

        # Extract databricks_run_id with enhanced validation
        logging.info("🔍 DATABRICKS RUN ID EXTRACTION")
        databricks_run_id = None
        
        if isinstance(trigger_response, dict):
            databricks_run_id = trigger_response.get('run_id') or trigger_response.get('number_in_job')
            logging.info(f"   📊 Extracted from dict - run_id: {trigger_response.get('run_id')}, number_in_job: {trigger_response.get('number_in_job')}")
        elif isinstance(trigger_response, int):
            databricks_run_id = trigger_response
            logging.info(f"   📊 Direct integer response: {databricks_run_id}")

        if not databricks_run_id:
            error_msg = f"No run_id found in trigger response: {trigger_response}"
            logging.error(f"❌ {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "error_type": "missing_run_id",
                "workflow_execution_id": f"RUNID_ERR_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            }

        # Generate unique workflow execution ID (separate from databricks_run_id)
        workflow_execution_id = f"WF_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"

        logging.info("🆔 ID GENERATION COMPLETED:")
        logging.info(f"   🎯 Databricks Run ID (for API): {databricks_run_id}")
        logging.info(f"   🆔 Workflow Execution ID (for DB): {workflow_execution_id}")

        # Record execution start in database
        logging.info("📝 RECORDING WORKFLOW EXECUTION IN DATABASE")
        db_start_time = time.time()
        
        record_workflow_execution(
            batch_execution_id=batch_execution_id,
            workflow_name=workflow_name,
            workflow_execution_id=workflow_execution_id,
            status=WorkflowStatus.RUNNING.value
        )
        
        db_time = time.time() - db_start_time
        logging.info(f"⚡ Database recording completed in {db_time:.3f}s")

        processing_time = time.time() - trigger_start_time
        
        logging.info("✅ WORKFLOW TRIGGER COMPLETED SUCCESSFULLY")
        logging.info(f"   📊 Total Processing Time: {processing_time:.3f}s")
        logging.info(f"   🎯 Databricks Run ID: {databricks_run_id}")
        logging.info(f"   🆔 Workflow Execution ID: {workflow_execution_id}")
        
        return {
            "status": "triggered",
            "databricks_run_id": databricks_run_id,
            "workflow_execution_id": workflow_execution_id,
            "processing_time": processing_time
        }

    except DatabaseError as db_err:
        processing_time = time.time() - trigger_start_time
        error_msg = f"Database error for workflow {workflow_name}: {str(db_err)}"
        logging.error(f"❌ {error_msg}")
        logging.error(f"📊 Failed after {processing_time:.3f}s")
        return {
            "status": "failed",
            "error": error_msg,
            "error_type": "database_error",
            "workflow_execution_id": f"DB_ERR_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}",
            "processing_time": processing_time
        }
    except Exception as e:
        processing_time = time.time() - trigger_start_time
        error_msg = f"Unexpected error triggering workflow {workflow_name}: {str(e)}"
        logging.error(f"❌ {error_msg}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Failed after {processing_time:.3f}s")
        return {
            "status": "failed",
            "error": error_msg,
            "error_type": "unexpected_error",
            "workflow_execution_id": f"UNK_ERR_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}",
            "processing_time": processing_time
        }

def record_workflow_execution(
    batch_execution_id: str,
    workflow_name: str,
    workflow_execution_id: str,
    status: str,
    end_time: Optional[datetime] = None,
    error_message: Optional[str] = None,
    is_skipped_due_to_staleness: Optional[bool] = None,
    dependency_check_summary: Optional[str] = None
) -> None:
    """Record workflow execution using exact database schema"""
    
    db_operation_start_time = time.time()
    
    logging.info("📝 RECORDING WORKFLOW EXECUTION")
    logging.info(f"   📝 Workflow: {workflow_name}")
    logging.info(f"   🆔 Workflow Execution ID: {workflow_execution_id}")
    logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
    logging.info(f"   📊 Status: {status}")
    logging.info(f"   ⏰ End Time: {end_time}")
    logging.info(f"   💬 Error Message: {error_message}")
    logging.info(f"   ⏸️  Skipped Due to Staleness: {is_skipped_due_to_staleness}")
    
    # First, check if the record exists
    check_query = """
        SELECT workflow_execution_id 
        FROM beliv_prd.synexis.workflow_execution_log 
        WHERE workflow_execution_id = ?
    """
    
    try:
        logging.info("🔍 CHECKING IF RECORD EXISTS")
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Check if record exists
                check_start_time = time.time()
                cursor.execute(check_query, (workflow_execution_id,))
                existing_record = cursor.fetchone()
                check_time = time.time() - check_start_time
                
                logging.info(f"⚡ Record existence check completed in {check_time:.3f}s")
                logging.info(f"   📊 Record exists: {existing_record is not None}")
                
                if existing_record:
                    # Update existing record using exact schema columns
                    logging.info("📝 UPDATING EXISTING RECORD")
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
                    
                    update_start_time = time.time()
                    cursor.execute(update_query, (
                        status,
                        end_time,
                        error_message,
                        is_skipped_due_to_staleness,
                        dependency_check_summary,
                        datetime.now(),
                        workflow_execution_id
                    ))
                    update_time = time.time() - update_start_time
                    rows_affected = cursor.rowcount
                    
                    logging.info(f"⚡ Update completed in {update_time:.3f}s")
                    logging.info(f"   📊 Rows affected: {rows_affected}")
                    
                else:
                    # Insert new record using exact schema columns
                    logging.info("📝 INSERTING NEW RECORD")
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
                    
                    insert_start_time = time.time()
                    cursor.execute(insert_query, (
                        workflow_execution_id,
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
                    insert_time = time.time() - insert_start_time
                    rows_affected = cursor.rowcount
                    
                    logging.info(f"⚡ Insert completed in {insert_time:.3f}s")
                    logging.info(f"   📊 Rows affected: {rows_affected}")
                
                # Commit the transaction
                commit_start_time = time.time()
                conn.commit()
                commit_time = time.time() - commit_start_time
                
                logging.info(f"⚡ Transaction committed in {commit_time:.3f}s")
                
                db_operation_time = time.time() - db_operation_start_time
                logging.info(f"✅ Database operation completed successfully in {db_operation_time:.3f}s")
                
    except Exception as e:
        db_operation_time = time.time() - db_operation_start_time
        error_details = {
            "workflow_name": workflow_name,
            "workflow_execution_id": workflow_execution_id,
            "batch_execution_id": batch_execution_id,
            "status": status,
            "operation_time": db_operation_time
        }
        
        logging.error(f"❌ DATABASE ERROR: Failed to record workflow execution")
        logging.error(f"   💬 Error: {str(e)}")
        logging.error(f"   📊 Operation time: {db_operation_time:.3f}s")
        logging.error(f"   📋 Error details: {error_details}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        
        raise DatabaseError(f"Failed to record workflow execution: {str(e)}")

def get_params_from_db(workflow_name: str, environment: str) -> Optional[dict]:
    """Get parameters from database using v_resolved_params view schema"""
    params_start_time = time.time()
    
    try:
        logging.info(f"📊 RETRIEVING PARAMETERS FROM DATABASE")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🌐 Environment: {environment}")
        
        query = """
            SELECT 
                job_id,
                workflow_name,
                env,
                task_name,
                final_params_map
            FROM beliv_prd.synexis.v_resolved_params 
            WHERE workflow_name = ? AND env = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start_time = time.time()
                cursor.execute(query, (workflow_name, environment))
                query_time = time.time() - query_start_time
                rows = cursor.fetchall()
                
                logging.info(f"⚡ Database query completed in {query_time:.3f}s")
                logging.info(f"   📊 Found {len(rows)} parameter sets")
                
                if rows:
                    # Process the results into a parameters map
                    params_map = {}
                    for row in rows:
                        job_id, wf_name, env, task_name, final_params_map = row
                        
                        logging.info(f"   📝 Processing params for task: {task_name}")
                        logging.info(f"      🆔 Job ID: {job_id}")
                        logging.info(f"      📋 Params count: {len(final_params_map) if final_params_map else 0}")
                        
                        if task_name:
                            params_map[task_name] = final_params_map or {}
                        else:
                            # If no task_name, use workflow-level params
                            params_map['workflow_params'] = final_params_map or {}
                    
                    params_time = time.time() - params_start_time
                    logging.info(f"✅ Parameters retrieved from database in {params_time:.3f}s")
                    logging.info(f"   📊 Total parameter sets: {len(params_map)}")
                    
                    return params_map
                else:
                    params_time = time.time() - params_start_time
                    logging.warning(f"⚠️  No parameters found for workflow: {workflow_name}, env: {environment}")
                    logging.info(f"   📊 Search completed in {params_time:.3f}s")
                    return None
                    
    except Exception as e:
        params_time = time.time() - params_start_time
        logging.error(f"❌ Error retrieving parameters from database: {str(e)}")
        logging.error(f"   📊 Failed after {params_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return None

def check_workflow_staleness(workflow_name: str, frequency: str) -> tuple[bool, str]:
    """Check workflow staleness using workflow_config table schema"""
    staleness_start_time = time.time()
    
    try:
        logging.info(f"🕐 STALENESS CHECK FROM DATABASE")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   🔄 Frequency: {frequency}")
        
        query = """
            SELECT 
                last_successful_run,
                schedule_type,
                active_flag
            FROM beliv_prd.synexis.workflow_config 
            WHERE workflow_name = ? AND active_flag = true
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start_time = time.time()
                cursor.execute(query, (workflow_name,))
                query_time = time.time() - query_start_time
                row = cursor.fetchone()
                
                logging.info(f"⚡ Database query completed in {query_time:.3f}s")
                
                if row:
                    last_successful_run, schedule_type, active_flag = row
                    
                    logging.info(f"   📊 Last successful run: {last_successful_run}")
                    logging.info(f"   📅 Schedule type: {schedule_type}")
                    logging.info(f"   ✅ Active flag: {active_flag}")
                    
                    # Check staleness based on frequency and last successful run
                    should_skip = False
                    skip_reason = None
                    
                    if last_successful_run:
                        current_time = datetime.now()
                        time_diff = current_time - last_successful_run
                        
                        # Define staleness thresholds based on frequency
                        if frequency.upper() == 'DAILY':
                            threshold_hours = 20  # Skip if run within last 20 hours
                        elif frequency.upper() == 'WEEKLY':
                            threshold_hours = 144  # Skip if run within last 6 days
                        elif frequency.upper() == 'MONTHLY':
                            threshold_hours = 672  # Skip if run within last 28 days
                        else:
                            threshold_hours = 1  # Default: skip if run within last hour
                        
                        hours_since_last_run = time_diff.total_seconds() / 3600
                        
                        logging.info(f"   ⏰ Hours since last run: {hours_since_last_run:.2f}")
                        logging.info(f"   🎯 Threshold hours: {threshold_hours}")
                        
                        if hours_since_last_run < threshold_hours:
                            should_skip = True
                            skip_reason = f"Workflow {workflow_name} ran {hours_since_last_run:.2f} hours ago, which is within {threshold_hours}h threshold for {frequency} frequency"
                    
                    staleness_time = time.time() - staleness_start_time
                    logging.info(f"⚡ Staleness check completed in {staleness_time:.3f}s")
                    logging.info(f"   📊 Should skip: {should_skip}")
                    logging.info(f"   💭 Reason: {skip_reason}")
                    
                    return should_skip, skip_reason
                else:
                    staleness_time = time.time() - staleness_start_time
                    logging.warning(f"⚠️  No workflow config found for: {workflow_name}")
                    logging.info(f"   📊 Search completed in {staleness_time:.3f}s")
                    # Default to not skip if no config found
                    return False, None
        
    except Exception as e:
        staleness_time = time.time() - staleness_start_time
        logging.error(f"❌ Error checking staleness from database: {str(e)}")
        logging.error(f"   📊 Failed after {staleness_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        # Default to not skip on error
        return False, None

def validate_workflow_parameters(workflow_name: str, params_map: dict) -> Optional[dict]:
    """Validate workflow parameters with enhanced logging"""
    validation_start_time = time.time()
    
    try:
        logging.info(f"🔍 VALIDATING PARAMETERS")
        logging.info(f"   📝 Workflow: {workflow_name}")
        logging.info(f"   📊 Parameters to validate: {len(params_map)}")
        
        # Basic validation - ensure parameters exist and are not empty
        validated_params = {}
        
        for task_name, task_params in params_map.items():
            if isinstance(task_params, dict) and task_params:
                validated_params[task_name] = task_params
                logging.info(f"   ✅ Task '{task_name}': {len(task_params)} parameters validated")
            else:
                logging.warning(f"   ⚠️  Task '{task_name}': Empty or invalid parameters")
        
        validation_time = time.time() - validation_start_time
        logging.info(f"⚡ Parameter validation completed in {validation_time:.3f}s")
        logging.info(f"   📊 Validated parameter sets: {len(validated_params)}")
        
        return validated_params if validated_params else None
        
    except Exception as e:
        validation_time = time.time() - validation_start_time
        logging.error(f"❌ Error validating parameters: {str(e)}")
        logging.error(f"   📊 Failed after {validation_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return None

def trigger_databricks_job(workflow: dict, environment: str, validated_params: dict, batch_id: str, batch_execution_id: str) -> dict:
    """Trigger Databricks job with enhanced logging"""
    trigger_start_time = time.time()
    
    try:
        logging.info(f"🚀 TRIGGERING DATABRICKS JOB")
        logging.info(f"   📝 Workflow: {workflow['workflow_name']}")
        logging.info(f"   🆔 Job ID: {workflow.get('job_id')}")
        logging.info(f"   🌐 Environment: {environment}")
        logging.info(f"   🆔 Batch ID: {batch_id}")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        
        # Mock response for testing - replace with actual Databricks API call
        mock_run_id = int(f"{datetime.now().strftime('%Y%m%d%H%M%S')}{workflow.get('job_id', 0) % 1000}")
        response = {
            "run_id": mock_run_id,
            "number_in_job": mock_run_id
        }
        
        trigger_time = time.time() - trigger_start_time
        logging.info(f"✅ Databricks job triggered in {trigger_time:.3f}s")
        logging.info(f"   🎯 Generated Run ID: {mock_run_id}")
        
        return response
        
    except Exception as e:
        trigger_time = time.time() - trigger_start_time
        logging.error(f"❌ Error triggering Databricks job: {str(e)}")
        logging.error(f"   📊 Failed after {trigger_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise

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

def trigger_workflows(req_body: dict) -> func.HttpResponse:
    """Trigger multiple workflows with enhanced logging"""
    operation_start_time = time.time()
    
    try:
        logging.info("🔄 TRIGGERING MULTIPLE WORKFLOWS")
        # Implementation would go here
        # This is a placeholder for the batch workflow triggering logic
        
        operation_time = time.time() - operation_start_time
        logging.info(f"✅ Multiple workflow trigger completed in {operation_time:.3f}s")
        
        return func.HttpResponse(
            json.dumps({
                "status": "not_implemented",
                "message": "trigger_workflows function needs implementation",
                "processing_time_seconds": operation_time
            }),
            status_code=501,
            headers={"Content-Type": "application/json"}
        )
        
    except Exception as e:
        operation_time = time.time() - operation_start_time
        logging.error(f"❌ Error in trigger_workflows: {str(e)}")
        logging.error(f"📊 Operation processing time: {operation_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        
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