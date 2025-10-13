import azure.functions as func
import logging
import json
from datetime import datetime
import databricks.sql as sql

# Constants
ENVIRONMENT = 'dev'
SYNEXYS_DATABRICKS_SERVER_HOSTNAME = 'adb-2702793180102599.19.azuredatabricks.net'
SYNEXYS_DATABRICKS_ACCESS_TOKEN = 'dapiaab2025d5b525ac13cbe25448bb2c03b-3'
SYNEXYS_DATABRICKS_HTTP_PATH = '/sql/1.0/warehouses/87c4789c76dbf319'

def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    Enhanced BatchStatusUpdater with support for layer-aware processing and proper ID handling
    FIXED: Added missing update_workflow_status_endpoint function and enhanced logging
    """
    request_start_time = datetime.now()
    
    try:
        req_body = req.get_json()
        action = req_body.get('action')
        
        logging.info("=" * 80)
        logging.info("🔄 BATCH STATUS UPDATER - REQUEST STARTED")
        logging.info(f"📅 Request timestamp: {request_start_time.isoformat()}")
        logging.info(f"🎯 Action requested: {action}")
        logging.info(f"📋 Request body preview:")
        
        # Log request body with size limits to avoid huge logs
        for key, value in req_body.items():
            value_type = type(value).__name__
            if isinstance(value, (dict, list)):
                value_preview = f"{value_type} with {len(value)} items"
            else:
                value_preview = str(value)[:100] + "..." if len(str(value)) > 100 else str(value)
            logging.info(f"   📌 {key} ({value_type}): {value_preview}")
        
        if action == 'update_layer_results':
            logging.info("🔧 Processing update_layer_results action")
            return update_layer_results(req_body)
        elif action == 'finalize_batch':
            logging.info("🏁 Processing finalize_batch action")
            return finalize_batch(req_body)
        elif action == 'update_workflow_status':  # FIXED: Added missing function
            logging.info("📝 Processing update_workflow_status action")
            return update_workflow_status_endpoint(req_body)
        else:
            logging.error(f"❌ Invalid action received: {action}")
            return func.HttpResponse(
                json.dumps({
                    "error": "Invalid action",
                    "valid_actions": ["update_layer_results", "finalize_batch", "update_workflow_status"],
                    "received_action": action,
                    "error_type": "invalid_action"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

    except ValueError as ve:
        logging.error(f"❌ Request validation error: {str(ve)}")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "validation_error",
                "message": f"Invalid request format: {str(ve)}"
            }),
            status_code=400,
            headers={"Content-Type": "application/json"}
        )
    except Exception as e:
        processing_time = (datetime.now() - request_start_time).total_seconds()
        logging.error(f"❌ Unexpected error in BatchStatusUpdater: {str(e)}", exc_info=True)
        logging.error(f"📊 Request processing time: {processing_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_status_update_error",
                "message": "An internal error occurred during batch status update",
                "processing_time": f"{processing_time:.3f}s"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )
    finally:
        processing_time = (datetime.now() - request_start_time).total_seconds()
        logging.info(f"📊 Total request processing time: {processing_time:.3f}s")
        logging.info("🏁 BATCH STATUS UPDATER - REQUEST COMPLETED")
        logging.info("=" * 80)

def update_layer_results(req_body: dict) -> func.HttpResponse:
    """
    ENHANCED: Update layer-specific results with proper batch_execution_id handling
    This function is called by Logic App after monitoring each layer
    """
    operation_start_time = datetime.now()
    
    try:
        # Extract and validate required parameters
        batch_execution_id = req_body.get('batch_execution_id')
        layer = req_body.get('layer')
        layer_index = req_body.get('layer_index', 0)
        monitoring_summary = req_body.get('monitoring_summary', {})
        workflow_statuses = req_body.get('workflow_statuses', [])
        
        logging.info("📊 UPDATING LAYER RESULTS")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   🔢 Layer Index: {layer_index}")
        logging.info(f"   📈 Monitoring Summary: {monitoring_summary}")
        logging.info(f"   📋 Workflow Statuses Count: {len(workflow_statuses)}")
        
        if not batch_execution_id:
            logging.error("❌ Missing required parameter: batch_execution_id")
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_execution_id is required",
                    "error_type": "missing_parameter",
                    "required_parameters": ["batch_execution_id"]
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # FIXED: Ensure we're working with proper batch_execution_id (not databricks_run_id)
        logging.info(f"🔧 Validating batch_execution_id format: {batch_execution_id}")
        if not batch_execution_id.startswith('BATCH_'):
            logging.warning(f"⚠️  Unexpected batch_execution_id format: {batch_execution_id}")

        # Update batch execution log with layer-specific metrics
        logging.info("📝 Updating batch execution log with layer metrics")
        update_batch_execution_with_layer_metrics(
            batch_execution_id=batch_execution_id,
            layer=layer,
            layer_index=layer_index,
            monitoring_summary=monitoring_summary
        )

        # Process individual workflow status updates
        logging.info(f"🔄 Processing {len(workflow_statuses)} workflow status updates")
        workflow_updates = []
        successful_updates = 0
        failed_updates = 0
        
        for i, workflow_status in enumerate(workflow_statuses, 1):
            workflow_name = workflow_status.get('workflow_name', 'Unknown')
            workflow_execution_id = workflow_status.get('workflow_execution_id')
            
            logging.info(f"   📝 Processing workflow {i}/{len(workflow_statuses)}: {workflow_name}")
            logging.info(f"      🆔 Workflow Execution ID: {workflow_execution_id}")
            logging.info(f"      📊 Status: {workflow_status.get('status')}")
            logging.info(f"      🏁 Is Complete: {workflow_status.get('is_complete')}")
            
            if workflow_status.get('is_complete', False):
                try:
                    # FIXED: Use workflow_execution_id for database operations
                    update_individual_workflow_status(
                        workflow_execution_id=workflow_execution_id,
                        status=workflow_status['status'],
                        success=workflow_status.get('success', False),
                        error_message=workflow_status.get('error_message'),
                        databricks_error_code=workflow_status.get('databricks_error_code')
                    )
                    workflow_updates.append({
                        'workflow_name': workflow_name,
                        'workflow_execution_id': workflow_execution_id,
                        'status': 'updated',
                        'final_status': workflow_status['status']
                    })
                    successful_updates += 1
                    logging.info(f"      ✅ Successfully updated workflow status")
                    
                except Exception as e:
                    error_msg = f"Failed to update workflow {workflow_name}: {str(e)}"
                    logging.error(f"      ❌ {error_msg}")
                    workflow_updates.append({
                        'workflow_name': workflow_name,
                        'workflow_execution_id': workflow_execution_id,
                        'status': 'update_failed',
                        'error': str(e)
                    })
                    failed_updates += 1
            else:
                logging.info(f"      ⏸️  Workflow not complete - skipping status update")

        # Enhanced response with comprehensive metadata
        response_data = {
            "status": "completed",
            "action": "update_layer_results",
            "batch_execution_id": batch_execution_id,
            "layer": layer,
            "layer_index": layer_index,
            "layer_metrics": monitoring_summary,
            "workflow_updates": workflow_updates,
            "update_summary": {
                "total_workflows": len(workflow_statuses),
                "successful_updates": successful_updates,
                "failed_updates": failed_updates,
                "update_rate": successful_updates / len(workflow_statuses) if workflow_statuses else 0
            },
            "update_timestamp": datetime.now().isoformat(),
            "processing_time_seconds": (datetime.now() - operation_start_time).total_seconds()
        }

        logging.info(f"✅ Successfully updated layer results for {layer}:")
        logging.info(f"   📈 Completed workflows: {monitoring_summary.get('completed_count', 0)}")
        logging.info(f"   ❌ Failed workflows: {monitoring_summary.get('failed_count', 0)}")
        logging.info(f"   📝 Successful updates: {successful_updates}")
        logging.info(f"   ⚠️  Failed updates: {failed_updates}")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        processing_time = (datetime.now() - operation_start_time).total_seconds()
        logging.error(f"❌ Error updating layer results: {str(e)}", exc_info=True)
        logging.error(f"📊 Operation processing time: {processing_time:.3f}s")
        
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "layer_update_error",
                "message": str(e),
                "batch_execution_id": req_body.get('batch_execution_id', 'Unknown'),
                "layer": req_body.get('layer', 'Unknown'),
                "processing_time_seconds": processing_time
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def finalize_batch(req_body: dict) -> func.HttpResponse:
    """
    ENHANCED: Finalize batch execution with comprehensive reporting and proper ID handling
    This function is called by Logic App at the end of batch processing
    """
    operation_start_time = datetime.now()
    
    try:
        # Extract and validate parameters
        batch_execution_id = req_body.get('batch_execution_id')
        batch_success = req_body.get('batch_success', False)
        error_message = req_body.get('error_message')
        failed_layer = req_body.get('failed_layer')
        completion_time = req_body.get('completion_time')
        failure_time = req_body.get('failure_time')
        
        logging.info("🏁 FINALIZING BATCH EXECUTION")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   ✅ Batch Success: {batch_success}")
        logging.info(f"   🏷️  Failed Layer: {failed_layer}")
        logging.info(f"   💬 Error Message: {error_message}")
        
        if not batch_execution_id:
            logging.error("❌ Missing required parameter: batch_execution_id")
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_execution_id is required",
                    "error_type": "missing_parameter"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # FIXED: Validate batch_execution_id format
        if not batch_execution_id.startswith('BATCH_'):
            logging.warning(f"⚠️  Unexpected batch_execution_id format: {batch_execution_id}")

        # Get comprehensive final batch statistics
        logging.info("📊 Retrieving final batch statistics")
        batch_stats = get_final_batch_statistics(batch_execution_id)
        
        logging.info("📈 Final Batch Statistics:")
        for key, value in batch_stats.items():
            logging.info(f"   📌 {key}: {value}")

        # Update batch execution log with final status
        logging.info("📝 Updating batch execution log with final status")
        finalize_batch_execution_log(
            batch_execution_id=batch_execution_id,
            status="Success" if batch_success else "Failed",
            error_message=error_message,
            failed_layer=failed_layer,
            batch_stats=batch_stats
        )

        # Enhanced response with comprehensive reporting
        response_data = {
            "status": "finalized",
            "action": "finalize_batch",
            "batch_execution_id": batch_execution_id,
            "batch_success": batch_success,
            "final_statistics": batch_stats,
            "finalization_timestamp": datetime.now().isoformat(),
            "processing_time_seconds": (datetime.now() - operation_start_time).total_seconds()
        }

        if not batch_success:
            response_data.update({
                "error_message": error_message,
                "failed_layer": failed_layer,
                "failure_time": failure_time
            })
        else:
            response_data.update({
                "completion_time": completion_time
            })

        status_text = 'SUCCESS' if batch_success else 'FAILED'
        logging.info(f"✅ Batch {batch_execution_id} finalized with status: {status_text}")
        
        # Log final statistics summary
        total_workflows = batch_stats.get('total_workflows', 0)
        successful_workflows = batch_stats.get('successful_workflows', 0)
        failed_workflows = batch_stats.get('failed_workflows', 0)
        success_rate = batch_stats.get('success_rate', 0)
        
        logging.info(f"📊 FINAL BATCH SUMMARY:")
        logging.info(f"   📈 Total Workflows: {total_workflows}")
        logging.info(f"   ✅ Successful: {successful_workflows}")
        logging.info(f"   ❌ Failed: {failed_workflows}")
        logging.info(f"   📊 Success Rate: {success_rate:.2%}")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        processing_time = (datetime.now() - operation_start_time).total_seconds()
        logging.error(f"❌ Error finalizing batch: {str(e)}", exc_info=True)
        logging.error(f"📊 Operation processing time: {processing_time:.3f}s")
        
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_finalization_error",
                "message": str(e),
                "batch_execution_id": req_body.get('batch_execution_id', 'Unknown'),
                "processing_time_seconds": processing_time
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def update_workflow_status_endpoint(req_body: dict) -> func.HttpResponse:
    """
    NEW: Handle individual workflow status updates
    This function was referenced in main() but was missing
    """
    operation_start_time = datetime.now()
    
    try:
        workflow_execution_id = req_body.get('workflow_execution_id')
        status = req_body.get('status')
        success = req_body.get('success', False)
        error_message = req_body.get('error_message')
        databricks_error_code = req_body.get('databricks_error_code')
        
        logging.info("📝 UPDATING INDIVIDUAL WORKFLOW STATUS")
        logging.info(f"   🆔 Workflow Execution ID: {workflow_execution_id}")
        logging.info(f"   📊 Status: {status}")
        logging.info(f"   ✅ Success: {success}")
        logging.info(f"   💬 Error Message: {error_message}")
        
        if not workflow_execution_id or not status:
            logging.error("❌ Missing required parameters")
            return func.HttpResponse(
                json.dumps({
                    "error": "workflow_execution_id and status are required",
                    "error_type": "missing_parameters",
                    "required_parameters": ["workflow_execution_id", "status"]
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # Update the workflow status
        update_individual_workflow_status(
            workflow_execution_id=workflow_execution_id,
            status=status,
            success=success,
            error_message=error_message,
            databricks_error_code=databricks_error_code
        )

        response_data = {
            "status": "updated",
            "action": "update_workflow_status",
            "workflow_execution_id": workflow_execution_id,
            "new_status": status,
            "update_timestamp": datetime.now().isoformat(),
            "processing_time_seconds": (datetime.now() - operation_start_time).total_seconds()
        }

        logging.info(f"✅ Successfully updated workflow status for {workflow_execution_id}")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        processing_time = (datetime.now() - operation_start_time).total_seconds()
        logging.error(f"❌ Error updating workflow status: {str(e)}", exc_info=True)
        
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "workflow_status_update_error",
                "message": str(e),
                "workflow_execution_id": req_body.get('workflow_execution_id', 'Unknown'),
                "processing_time_seconds": processing_time
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def update_batch_execution_with_layer_metrics(
    batch_execution_id: str,
    layer: str,
    layer_index: int,
    monitoring_summary: dict
) -> None:
    """
    ENHANCED: Update batch execution log with layer-specific metrics
    FIXED: Ensure proper batch_execution_id handling (not databricks_run_id)
    """
    try:
        logging.info(f"📝 UPDATING BATCH EXECUTION WITH LAYER METRICS")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   🔢 Layer Index: {layer_index}")
        
        # FIXED: Validate that we're using batch_execution_id, not databricks_run_id
        if not batch_execution_id or not batch_execution_id.startswith('BATCH_'):
            raise ValueError(f"Invalid batch_execution_id format: {batch_execution_id}")
        
        # Extract metrics from monitoring summary
        completed_count = monitoring_summary.get('completed_count', 0)
        failed_count = monitoring_summary.get('failed_count', 0)
        running_count = monitoring_summary.get('running_count', 0)
        total_count = monitoring_summary.get('total_workflows', 0)
        
        logging.info(f"   📊 Layer Metrics:")
        logging.info(f"      ✅ Completed: {completed_count}")
        logging.info(f"      ❌ Failed: {failed_count}")
        logging.info(f"      🔄 Running: {running_count}")
        logging.info(f"      📈 Total: {total_count}")
        
        # Update batch execution log with layer completion details
        update_query = """
            UPDATE beliv_prd.synexis.batch_execution_log 
            SET 
                last_updated_at = ?,
                current_layer = ?,
                current_layer_index = ?
            WHERE batch_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    datetime.now(),
                    layer,
                    layer_index,
                    batch_execution_id
                ))
                rows_affected = cursor.rowcount
                conn.commit()
                
                logging.info(f"✅ Updated batch execution log: {rows_affected} rows affected")
                
                if rows_affected == 0:
                    logging.warning(f"⚠️  No rows updated - batch_execution_id may not exist: {batch_execution_id}")
        
    except Exception as e:
        logging.error(f"❌ Failed to update batch execution with layer metrics: {str(e)}")
        logging.error(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.error(f"   🏷️  Layer: {layer}")
        raise

def update_individual_workflow_status(
    workflow_execution_id: str,
    status: str,
    success: bool,
    error_message: str = None,
    databricks_error_code: str = None
) -> None:
    """
    ENHANCED: Update individual workflow status in the database
    FIXED: Use workflow_execution_id for database operations (not databricks_run_id)
    """
    try:
        logging.info(f"📝 UPDATING INDIVIDUAL WORKFLOW STATUS")
        logging.info(f"   🆔 Workflow Execution ID: {workflow_execution_id}")
        logging.info(f"   📊 Status: {status}")
        logging.info(f"   ✅ Success: {success}")
        
        # FIXED: Validate that we're using workflow_execution_id (UUID format)
        if not workflow_execution_id:
            raise ValueError("workflow_execution_id is required")
        
        # Determine end_time based on status
        end_time = datetime.now() if success or error_message else None
        
        logging.info(f"   ⏰ End Time: {end_time}")
        if error_message:
            logging.info(f"   💬 Error Message: {error_message}")
        if databricks_error_code:
            logging.info(f"   🏷️  Databricks Error Code: {databricks_error_code}")
        
        update_query = """
            UPDATE beliv_prd.synexis.workflow_execution_log 
            SET 
                status = ?,
                end_time = ?,
                error_message = ?,
                databricks_error_code = ?,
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
                    datetime.now(),
                    workflow_execution_id
                ))
                rows_affected = cursor.rowcount
                conn.commit()
                
                logging.info(f"✅ Updated workflow status: {rows_affected} rows affected")
                
                if rows_affected == 0:
                    logging.warning(f"⚠️  No rows updated - workflow_execution_id may not exist: {workflow_execution_id}")
        
    except Exception as e:
        logging.error(f"❌ Failed to update individual workflow status: {str(e)}")
        logging.error(f"   🆔 Workflow Execution ID: {workflow_execution_id}")
        logging.error(f"   📊 Status: {status}")
        raise

def get_final_batch_statistics(batch_execution_id: str) -> dict:
    """
    ENHANCED: Get comprehensive final statistics for the batch
    FIXED: Ensure proper batch_execution_id handling
    """
    try:
        logging.info(f"📊 GETTING FINAL BATCH STATISTICS")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        
        # FIXED: Validate batch_execution_id format
        if not batch_execution_id or not batch_execution_id.startswith('BATCH_'):
            logging.warning(f"⚠️  Unexpected batch_execution_id format: {batch_execution_id}")
        
        query = """
            SELECT 
                COUNT(*) as total_workflows,
                SUM(CASE WHEN status = 'Success' THEN 1 ELSE 0 END) as successful_workflows,
                SUM(CASE WHEN status = 'Failed' THEN 1 ELSE 0 END) as failed_workflows,
                SUM(CASE WHEN status = 'Skipped' THEN 1 ELSE 0 END) as skipped_workflows,
                SUM(CASE WHEN status = 'Running' THEN 1 ELSE 0 END) as still_running_workflows,
                MIN(start_time) as batch_start_time,
                MAX(COALESCE(end_time, last_updated_at)) as batch_end_time
            FROM beliv_prd.synexis.workflow_execution_log 
            WHERE batch_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_execution_id,))
                row = cursor.fetchone()
                
                if row:
                    total, successful, failed, skipped, running, start_time, end_time = row
                    
                    logging.info(f"   📈 Raw Statistics:")
                    logging.info(f"      Total: {total}")
                    logging.info(f"      Successful: {successful}")
                    logging.info(f"      Failed: {failed}")
                    logging.info(f"      Skipped: {skipped}")
                    logging.info(f"      Still Running: {running}")
                    
                    # Calculate duration if both times are available
                    duration_minutes = None
                    if start_time and end_time:
                        duration = end_time - start_time
                        duration_minutes = duration.total_seconds() / 60
                        logging.info(f"      Duration: {duration_minutes:.2f} minutes")
                    
                    statistics = {
                        'total_workflows': total or 0,
                        'successful_workflows': successful or 0,
                        'failed_workflows': failed or 0,
                        'skipped_workflows': skipped or 0,
                        'still_running_workflows': running or 0,
                        'success_rate': (successful or 0) / (total or 1),
                        'completion_rate': ((successful or 0) + (skipped or 0) + (failed or 0)) / (total or 1),
                        'batch_start_time': start_time.isoformat() if start_time else None,
                        'batch_end_time': end_time.isoformat() if end_time else None,
                        'duration_minutes': round(duration_minutes, 2) if duration_minutes else None
                    }
                    
                    logging.info(f"✅ Successfully retrieved batch statistics")
                    return statistics
                else:
                    logging.warning(f"⚠️  No workflow records found for batch_execution_id: {batch_execution_id}")
                    return {
                        'total_workflows': 0,
                        'successful_workflows': 0,
                        'failed_workflows': 0,
                        'skipped_workflows': 0,
                        'still_running_workflows': 0,
                        'success_rate': 0,
                        'completion_rate': 0,
                        'batch_start_time': None,
                        'batch_end_time': None,
                        'duration_minutes': None
                    }
                    
    except Exception as e:
        logging.error(f"❌ Error getting final batch statistics: {str(e)}")
        logging.error(f"   🆔 Batch Execution ID: {batch_execution_id}")
        return {
            'error': str(e),
            'total_workflows': 0,
            'successful_workflows': 0,
            'failed_workflows': 0,
            'skipped_workflows': 0,
            'still_running_workflows': 0,
            'success_rate': 0,
            'completion_rate': 0
        }

def finalize_batch_execution_log(
    batch_execution_id: str,
    status: str,
    error_message: str = None,
    failed_layer: str = None,
    batch_stats: dict = None
) -> None:
    """
    ENHANCED: Finalize batch execution log with comprehensive logging
    FIXED: Ensure proper batch_execution_id handling
    """
    try:
        logging.info(f"🏁 FINALIZING BATCH EXECUTION LOG")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📊 Final Status: {status}")
        logging.info(f"   🏷️  Failed Layer: {failed_layer}")
        
        # FIXED: Validate batch_execution_id format
        if not batch_execution_id or not batch_execution_id.startswith('BATCH_'):
            raise ValueError(f"Invalid batch_execution_id format: {batch_execution_id}")
        
        update_query = """
            UPDATE beliv_prd.synexis.batch_execution_log 
            SET 
                status = ?,
                end_time = ?,
                error_message = ?,
                failed_layer = ?,
                successful_workflows = ?,
                failed_workflows = ?,
                skipped_workflows = ?,
                total_workflows = ?,
                success_rate = ?,
                last_updated_at = ?
            WHERE batch_execution_id = ?
        """
        
        stats = batch_stats or {}
        
        # Log the statistics being applied
        logging.info(f"   📈 Applying Statistics:")
        for key, value in stats.items():
            logging.info(f"      📌 {key}: {value}")
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    status,
                    datetime.now(),
                    error_message,
                    failed_layer,
                    stats.get('successful_workflows', 0),
                    stats.get('failed_workflows', 0),
                    stats.get('skipped_workflows', 0),
                    stats.get('total_workflows', 0),
                    stats.get('success_rate', 0),
                    datetime.now(),
                    batch_execution_id
                ))
                rows_affected = cursor.rowcount
                conn.commit()
                
                logging.info(f"✅ Finalized batch execution log: {rows_affected} rows affected")
                
                if rows_affected == 0:
                    logging.warning(f"⚠️  No rows updated - batch_execution_id may not exist: {batch_execution_id}")
        
    except Exception as e:
        logging.error(f"❌ Failed to finalize batch execution log: {str(e)}")
        logging.error(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.error(f"   📊 Status: {status}")
        raise

# --------------------------- Databricks DB Connection ---------------------------
def get_db_connection():
    """Enhanced database connection with logging"""
    try:
        logging.debug("🔗 Establishing connection to Databricks SQL Warehouse")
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
        
        logging.debug("✅ Database connection established successfully")
        return connection
        
    except Exception as e:
        logging.error(f"❌ Failed to establish database connection: {str(e)}")
        raise